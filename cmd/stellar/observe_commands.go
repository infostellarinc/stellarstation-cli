package main

import (
	"fmt"
	"log"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	streaming "github.com/infostellarinc/stellarstation-cli/gen/pb/stellarstation/satellitestreamer"
)

// Observing commanding (--receive-all-command-acks): the replies to every stream's
// commands on the pass arrive on the shared ack and status topics. This
// client's own commands are tracked as sent; another stream's command is
// recorded the first time one of its replies is seen, reported with its
// stream, and kept out of this client's counts.

// SetObserveCommands turns observation on and sets how every ack and status
// batch received is filed (nil files nothing).
func (s *statsTracker) SetObserveCommands(enabled bool, write func(msgType string, msg proto.Message)) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.observeCommands = enabled
	s.writeReply = write
}

// fileReply hands a reply to the writer, when there is one. Callers hold s.mu.
func (s *statsTracker) fileReply(msgType string, msg proto.Message) {
	if s.writeReply != nil {
		s.writeReply(msgType, msg)
	}
}

// commandFor returns the command a reply on baseTopic answers: this
// client's, or, when observing, another stream's, recorded on first sight.
// Callers hold s.mu.
func (s *statsTracker) commandFor(baseTopic, messageID, streamID string, index uint64) *sentCommand {
	if cmd := findCommand(s.sentCommands, baseTopic, messageID, streamID, index); cmd != nil {
		return cmd
	}
	if !s.observeCommands || streamID == "" || streamID == s.streamID || index == 0 {
		return nil
	}
	if cmd := findCommand(s.observedCommands, baseTopic, messageID, streamID, index); cmd != nil {
		return cmd
	}
	cmd := &sentCommand{
		topic:     baseTopic,
		cmdType:   cmdTypeOfTopic(baseTopic),
		index:     uint32(index),
		messageID: messageID,
		streamID:  streamID,
		observed:  true,
		timestamp: time.Now().UnixNano(),
		answered:  make(chan struct{}),
		finished:  make(chan struct{}),
	}
	s.observedCommands = append(s.observedCommands, cmd)
	return cmd
}

// observedSkippedLine describes a skipped range of another stream's
// commands, or "" when the range is not one to report.
func (s *statsTracker) observedSkippedLine(baseTopic string, r *streaming.SkippedRange) string {
	if !s.observeCommands || r.GetStreamId() == "" || r.GetStreamId() == s.streamID {
		return ""
	}
	return fmt.Sprintf("stream %s's %s", shortStreamID(r.GetStreamId()),
		skippedLine(commandNoun(cmdTypeOfTopic(baseTopic)), r.GetFirstIndex(), r.GetLastIndex()))
}

// observedSnapshots returns a copy of every observed command, in the order
// their first replies arrived.
func (s *statsTracker) observedSnapshots() []sentCommand {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]sentCommand, len(s.observedCommands))
	for i, cmd := range s.observedCommands {
		out[i] = *cmd
	}
	return out
}

// whose names the stream a command belongs to when it is not this client's.
func (c *sentCommand) whose() string {
	if !c.observed {
		return ""
	}
	return fmt.Sprintf("stream %s's ", shortStreamID(c.streamID))
}

// shortStreamID abbreviates a stream id to the first characters of its
// UUID, past the source prefix of a "<source>-<uuid>" id.
func shortStreamID(id string) string {
	if source, rest, ok := strings.Cut(id, "-"); ok && strings.Trim(source, "0123456789abcdefABCDEF") != "" {
		return shortID(rest)
	}
	return shortID(id)
}

// cmdTypeOfTopic reads the command kind off a publish topic.
func cmdTypeOfTopic(baseTopic string) string {
	if strings.HasSuffix(baseTopic, "/"+cmdTypeConfigRequest) {
		return cmdTypeConfigRequest
	}
	return cmdTypeUplink
}

// newStreamStats is the tracker of a stream run under cfg.
func newStreamStats(cfg Config) *statsTracker {
	stats := newStatsTracker(cfg.EnableDiagnostics)
	stats.SetObserveCommands(cfg.ReceiveAllCommandAcks, commandReplyWriter(cfg))
	return stats
}

// commandReplyWriter files every command ack and status batch under the
// pass directory, next to the monitoring and event messages, when the
// stream observes commanding; otherwise nothing is filed.
func commandReplyWriter(cfg Config) func(msgType string, msg proto.Message) {
	if !cfg.ReceiveAllCommandAcks {
		return nil
	}
	return func(msgType string, msg proto.Message) {
		data, err := messageJSON(msg)
		if err == nil {
			err = writeNonTelemetryMessage(data, cfg.DestDir, cfg.PassID, msgType)
		}
		if err != nil {
			log.Printf("ERROR: Failed to write %s message: %v", msgType, err)
		}
	}
}

// messageJSON renders a message as indented JSON for the files the CLI
// writes.
func messageJSON(msg proto.Message) ([]byte, error) {
	return protojson.MarshalOptions{Multiline: true, Indent: "  ", EmitUnpopulated: true}.Marshal(msg)
}
