package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
)

// S3 catch-up for low-rate telemetry.
//
// The broker archives every low-rate message the station publishes under the
// channel's prefix as ".../downlink/<FRAMING>/<millisecond timestamp>_…". The
// live MQTT path is the normal way in; the archive fills two kinds of hole:
//
//   - what was published before this stream subscribed (a stream opened
//     mid-pass, a station that started early): everything archived before the
//     connection time, read once;
//   - a message lost mid-pass (a reconnect, a dropped redelivery): the indexes
//     received so far show the hole, and its neighbours' receive times bound
//     where it sits in the archive, so only that window is listed and read.
//
// Nothing is read twice (keys are remembered), and the archive is never
// listed in full on every poll. Before this the catch-up parsed the archive's
// millisecond timestamps as nanoseconds, so its "before the connection" filter
// never applied: it re-read the whole archive on every poll, and whatever it
// read before the live path delivered was counted as read from S3.

const (
	// s3CatchUpGrace is how long a hole must have been open, counted from
	// the receipt of the message after it, before the archive is read for
	// it: the live path redelivers a dropped QoS 1 message within a couple
	// of seconds.
	s3CatchUpGrace = 5 * time.Second
	// s3CatchUpSkew widens a hole's archive window on both sides, for the
	// difference between the broker's clock and this host's receive times.
	s3CatchUpSkew = 5 * time.Second
	// s3CatchUpTailGrace is how long a channel must have been silent, before
	// its END, before the archive is read for what may have followed the
	// last message received.
	s3CatchUpTailGrace = 10 * time.Second
	// s3CatchUpLateArchive is how long after the connection the archive may
	// still receive an object stamped before it (the broker's S3 action
	// retries); until then the pre-connection listing is repeated.
	s3CatchUpLateArchive = 30 * time.Second
	// s3CatchUpRelist is how often a sequence's holes are listed again: a
	// hole the archive cannot fill, or a silent tail, would otherwise be
	// listed on every poll for the rest of the pass.
	s3CatchUpRelist = 10 * time.Second
)

// timeWindow is a closed interval of broker time.
type timeWindow struct {
	from, to time.Time
}

// catchUpLedger records, per (channel, framing) sequence, when each index
// arrived, so the holes in a sequence can be turned into archive windows,
// plus the archive keys already read and the channels already backfilled.
type catchUpLedger struct {
	mu         sync.Mutex
	receivedAt map[string]map[int]time.Time // channelKey -> index -> receipt time
	highest    map[string]int               // channelKey -> highest index received
	ended      map[string]bool              // channelKey -> END received
	processed  map[string]bool              // archive keys read
	backfilled map[string]bool              // channel scan prefixes listed in full once
	lastScan   map[string]time.Time         // channelKey -> when its holes were last listed
}

func newCatchUpLedger() *catchUpLedger {
	return &catchUpLedger{
		receivedAt: map[string]map[int]time.Time{},
		highest:    map[string]int{},
		ended:      map[string]bool{},
		processed:  map[string]bool{},
		backfilled: map[string]bool{},
		lastScan:   map[string]time.Time{},
	}
}

// noteReceived records that index of channelKey arrived at the given time,
// by either path.
func (l *catchUpLedger) noteReceived(channelKey string, index int, at time.Time, isEnd bool) {
	if l == nil || index <= 0 {
		return
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.receivedAt[channelKey] == nil {
		l.receivedAt[channelKey] = map[int]time.Time{}
	}
	l.receivedAt[channelKey][index] = at
	if index > l.highest[channelKey] {
		l.highest[channelKey] = index
	}
	if isEnd {
		l.ended[channelKey] = true
	}
}

// markProcessed records an archive key as read and reports whether it was
// new.
func (l *catchUpLedger) markProcessed(key string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.processed[key] {
		return false
	}
	l.processed[key] = true
	return true
}

// forgetProcessed lets an archive key that could not be read be read again.
func (l *catchUpLedger) forgetProcessed(key string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.processed, key)
}

// backfilled reports whether prefix has had its one full listing for what
// was archived before the connection; markBackfilled records that it has.
// A listing that failed is tried again on the next poll.
func (l *catchUpLedger) isBackfilled(prefix string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.backfilled[prefix]
}

func (l *catchUpLedger) markBackfilled(prefix string) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.backfilled[prefix] = true
}

// dueForScan reports whether channelKey's holes are due to be listed again
// at now, at most once per s3CatchUpRelist, and records the listing.
func (l *catchUpLedger) dueForScan(channelKey string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if last, ok := l.lastScan[channelKey]; ok && now.Sub(last) < s3CatchUpRelist {
		return false
	}
	l.lastScan[channelKey] = now
	return true
}

// sequencesOf lists the channel keys (channel|framing) of one channel.
func (l *catchUpLedger) sequencesOf(channelID string) []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	var keys []string
	for k := range l.receivedAt {
		if strings.HasPrefix(k, channelID+"|") {
			keys = append(keys, k)
		}
	}
	sort.Strings(keys)
	return keys
}

// gapWindows returns the archive windows to read for channelKey's holes at
// time now. A run of missing indexes a..b sits between index a-1 (received
// at t1) and index b+1 (received at t2), so its window is [t1-skew,
// t2+skew], taken only once t2 is at least grace old. A hole at the start
// of the sequence has no lower bound: what was archived before the
// connection may have reached the archive after the backfill listed it.
// When the sequence has not ended and nothing has arrived for tailGrace,
// the time since the last message is a window too, in case the end of the
// sequence was lost.
func (l *catchUpLedger) gapWindows(channelKey string, now time.Time) []timeWindow {
	l.mu.Lock()
	defer l.mu.Unlock()
	at := l.receivedAt[channelKey]
	highest := l.highest[channelKey]
	if len(at) == 0 {
		return nil
	}
	var windows []timeWindow
	var lowerAt time.Time // zero: from the start of the archive
	for i := 1; i <= highest; i++ {
		t, ok := at[i]
		if ok {
			lowerAt = t
			continue
		}
		// A run of holes starts at i; find its end.
		j := i
		for j+1 <= highest {
			if _, ok := at[j+1]; ok {
				break
			}
			j++
		}
		upperAt := at[j+1]
		if now.Sub(upperAt) >= s3CatchUpGrace {
			from := time.Time{}
			if !lowerAt.IsZero() {
				from = lowerAt.Add(-s3CatchUpSkew)
			}
			windows = append(windows, timeWindow{from: from, to: upperAt.Add(s3CatchUpSkew)})
		}
		i = j
	}
	if !l.ended[channelKey] {
		last := at[highest]
		if now.Sub(last) >= s3CatchUpTailGrace {
			windows = append(windows, timeWindow{from: last.Add(-s3CatchUpSkew), to: now.Add(-s3CatchUpGrace)})
		}
	}
	return windows
}

// archiveKeyTime is the broker's timestamp an archive key starts with.
func archiveKeyTime(key string) (time.Time, error) {
	ts, err := extractTimestampFromS3Key(key)
	if err != nil {
		return time.Time{}, err
	}
	return time.Unix(0, normalizeTimestamp(ts)), nil
}

// archiveKeyAt is the key an archive object archived at t would start
// with, for listing from that time on. Timestamps are 13 digits until 2286,
// so the keys sort by time.
func archiveKeyAt(dir string, t time.Time) string {
	return fmt.Sprintf("%s%013d", dir, t.UnixMilli())
}

// framingDir is the archive directory of one framing of a channel.
func framingDir(prefix, channelKey string) string {
	framing := channelKey[strings.LastIndex(channelKey, "|")+1:]
	return prefix + framing + "/"
}

// listArchiveWindow calls fn for every object under dir archived within
// window (from the start of the archive when window.from is zero), in key
// order. StartAfter is exclusive of the exact string, and every key with
// that timestamp is longer, so the window's first millisecond is included.
func listArchiveWindow(
	ctx context.Context,
	s3c *s3.Client,
	bucket, dir string,
	window timeWindow,
	fn func(obj *s3types.Object),
) error {
	input := &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(dir),
	}
	if !window.from.IsZero() {
		input.StartAfter = aws.String(archiveKeyAt(dir, window.from))
	}
	paginator := s3.NewListObjectsV2Paginator(s3c, input)
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("list %s: %w", dir, err)
		}
		for i := range page.Contents {
			obj := &page.Contents[i]
			t, err := archiveKeyTime(aws.ToString(obj.Key))
			if err != nil {
				continue
			}
			if t.After(window.to) {
				return nil
			}
			fn(obj)
		}
	}
	return nil
}

// listArchiveBefore calls fn for every object under prefix (every framing)
// archived before t.
func listArchiveBefore(
	ctx context.Context,
	s3c *s3.Client,
	bucket, prefix string,
	t time.Time,
	fn func(obj *s3types.Object),
) error {
	paginator := s3.NewListObjectsV2Paginator(s3c, &s3.ListObjectsV2Input{
		Bucket: aws.String(bucket),
		Prefix: aws.String(prefix),
	})
	for paginator.HasMorePages() {
		page, err := paginator.NextPage(ctx)
		if err != nil {
			return fmt.Errorf("list %s: %w", prefix, err)
		}
		for i := range page.Contents {
			obj := &page.Contents[i]
			at, err := archiveKeyTime(aws.ToString(obj.Key))
			if err != nil || !at.Before(t) {
				continue
			}
			fn(obj)
		}
	}
	return nil
}
