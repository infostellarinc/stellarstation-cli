package main

import (
	"reflect"
	"testing"
	"time"
)

// The ledger turns the holes in a sequence into archive windows bounded by
// the neighbours' receipt times, once the live path has had its chance.
func TestCatchUpLedgerGapWindows(t *testing.T) {
	conn := time.Date(2026, 11, 26, 0, 0, 0, 0, time.UTC)
	at := func(s int) time.Time { return conn.Add(time.Duration(s) * time.Second) }
	l := newCatchUpLedger()
	key := "ch-a|BITSTREAM"

	// Nothing received: nothing to look for.
	if got := l.gapWindows(key, at(60)); got != nil {
		t.Fatalf("windows before any receipt = %v", got)
	}

	// 1..3 arrived, 4 and 5 are missing, 6..7 arrived; 9 arrived with 8 missing.
	for i, s := range map[int]int{1: 10, 2: 11, 3: 12, 6: 20, 7: 21, 9: 30} {
		l.noteReceived(key, i, at(s), false)
	}
	// Index 9 arrived 2 s ago: its hole (8) is within the grace, the other
	// run (4..5) is not.
	got := l.gapWindows(key, at(32))
	want := []timeWindow{{from: at(12).Add(-s3CatchUpSkew), to: at(20).Add(s3CatchUpSkew)}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("windows at 32 s = %v, want %v", got, want)
	}
	// Later both runs are due, and the silence after 9 opens the tail window.
	got = l.gapWindows(key, at(50))
	want = []timeWindow{
		{from: at(12).Add(-s3CatchUpSkew), to: at(20).Add(s3CatchUpSkew)},
		{from: at(21).Add(-s3CatchUpSkew), to: at(30).Add(s3CatchUpSkew)},
		{from: at(30).Add(-s3CatchUpSkew), to: at(50).Add(-s3CatchUpGrace)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("windows at 50 s = %v, want %v", got, want)
	}

	// Filling the holes and receiving END leaves nothing to look for.
	for _, i := range []int{4, 5, 8} {
		l.noteReceived(key, i, at(51), false)
	}
	l.noteReceived(key, 10, at(52), true)
	if got = l.gapWindows(key, at(120)); got != nil {
		t.Errorf("windows of a complete sequence = %v", got)
	}

	// A hole at the start has no lower bound: the archive is listed from its
	// beginning up to the first index received.
	l2 := newCatchUpLedger()
	l2.noteReceived(key, 3, at(5), false)
	got = l2.gapWindows(key, at(11))
	want = []timeWindow{{to: at(5).Add(s3CatchUpSkew)}}
	if len(got) < 1 || !reflect.DeepEqual(got[0], want[0]) {
		t.Errorf("windows of a hole at the start = %v, want first %v", got, want[0])
	}
}

func TestCatchUpLedgerBookkeeping(t *testing.T) {
	l := newCatchUpLedger()
	if !l.markProcessed("k1") || l.markProcessed("k1") || !l.markProcessed("k2") {
		t.Error("an archive key is read once")
	}
	// ...unless reading it failed.
	l.forgetProcessed("k1")
	if !l.markProcessed("k1") {
		t.Error("a key that could not be read is read again")
	}
	// A prefix is backfilled once, and only once the listing succeeded.
	if l.isBackfilled("p/") {
		t.Error("nothing is backfilled to begin with")
	}
	l.markBackfilled("p/")
	if !l.isBackfilled("p/") {
		t.Error("a prefix stays backfilled")
	}
	// Holes are listed again at most every s3CatchUpRelist.
	now := time.Now()
	if !l.dueForScan("ch-a|IQ", now) || l.dueForScan("ch-a|IQ", now.Add(s3CatchUpRelist/2)) || !l.dueForScan("ch-a|IQ", now.Add(s3CatchUpRelist)) {
		t.Error("a sequence's holes are listed at most once per relist interval")
	}
	l.noteReceived("ch-a|IQ", 1, time.Now(), false)
	l.noteReceived("ch-a|BITSTREAM", 1, time.Now(), false)
	l.noteReceived("ch-b|IQ", 1, time.Now(), false)
	if got := l.sequencesOf("ch-a"); !reflect.DeepEqual(got, []string{"ch-a|BITSTREAM", "ch-a|IQ"}) {
		t.Errorf("sequences of ch-a = %v", got)
	}
	l.noteReceived("ch-a|IQ", 0, time.Now(), false) // no index: ignored
	if l.highest["ch-a|IQ"] != 1 {
		t.Error("an index of 0 must not count")
	}
}

// Archive keys start with the broker's millisecond timestamp; windows are
// listed from the key such a timestamp would start.
func TestArchiveKeyTime(t *testing.T) {
	got, err := archiveKeyTime("env/pass/p/channel/c/downlink/IQ/1795616700123_client_uuid")
	if err != nil || !got.Equal(time.UnixMilli(1795616700123)) {
		t.Fatalf("archiveKeyTime = %v, %v", got, err)
	}
	if _, err := archiveKeyTime("env/pass/p/channel/c/downlink/IQ/not-a-time"); err == nil {
		t.Error("a key without a timestamp must be rejected")
	}
	if got := archiveKeyAt("d/", time.UnixMilli(1795616700123)); got != "d/1795616700123" {
		t.Errorf("archiveKeyAt = %q", got)
	}
	if got := framingDir("env/pass/p/channel/c/downlink/", "c|IQ"); got != "env/pass/p/channel/c/downlink/IQ/" {
		t.Errorf("framingDir = %q", got)
	}
}

// Without an authorizer the archive directories follow the topic grammar
// the broker archives under; configuration state is "config_state".
func TestFallbackArchivePrefixes(t *testing.T) {
	if got := fallbackTelemetryPrefix("adam", "p1", "ch-1"); got != "adam/pass/p1/channel/ch-1/downlink/" {
		t.Errorf("telemetry prefix = %q", got)
	}
	for msgType, want := range map[string]string{
		msgTypeMonitoring: "adam/pass/p1/monitoring/",
		msgTypeConfig:     "adam/pass/p1/config_state/",
		msgTypeEvent:      "adam/pass/p1/event/",
	} {
		if got := fallbackArchivePrefix("adam", "p1", msgType); got != want {
			t.Errorf("%s prefix = %q, want %q", msgType, got, want)
		}
	}
	if got := fallbackArchivePrefix("", "p1", msgTypeEvent); got != "pass/p1/event/" {
		t.Errorf("prefix without an environment = %q", got)
	}
}
