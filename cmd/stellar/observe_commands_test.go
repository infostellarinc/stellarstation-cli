package main

import (
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	streaming "github.com/infostellarinc/stellarstation-cli/gen/pb/stellarstation/satellitestreamer"
)

const otherStream = "0f9d8c7b-6a5e-4d3c-2b1a-000000000002"

func ackPayload(t *testing.T, streamID string, index uint64, status streaming.Ack_Status, reason string) []byte {
	t.Helper()
	payload, err := proto.Marshal(&streaming.Ack{
		StreamId: streamID, Index: index, Status: status, Reason: reason, MessageId: "ack-" + streamID,
	})
	require.NoError(t, err)
	return payload
}

func observingTracker() *statsTracker {
	stats := newStatsTracker(false)
	stats.SetStreamID("stream-1")
	stats.SetObserveCommands(true, nil)
	return stats
}

func TestCommandReplyTopicsIncludeObservedChannels(t *testing.T) {
	streams := StreamsConfig{
		Uplink: []CommandConfig{{AckTopic: "a/uplink/ack", StatusTopic: "a/uplink/status"}},
		CommandAcks: []CommandReplyConfig{
			{AckTopic: "b/uplink/ack", StatusTopic: "b/uplink/status"},
			{AckTopic: "b/config_request/ack", StatusTopic: ""},
		},
	}
	assert.Equal(t, []string{
		"a/uplink/ack", "a/uplink/status", "b/uplink/ack", "b/uplink/status", "b/config_request/ack",
	}, commandReplyTopics(streams))
}

// Without observing, another stream's reply answers nothing, as before.
func TestForeignAckIgnoredUnlessObserving(t *testing.T) {
	stats := newStatsTracker(false)
	stats.SetStreamID("stream-1")
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, otherStream, 3, streaming.Ack_ACK, ""))
	assert.Empty(t, stats.observedSnapshots())
	assert.Equal(t, 0, stats.acksReceived)
}

func TestObservedAckIsReportedAndNotCounted(t *testing.T) {
	out := captureUI(t)
	stats := observingTracker()
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, otherStream, 3, streaming.Ack_ACK, ""))
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, otherStream, 4, streaming.Ack_NACK, "arrived late"))
	// A replay of the same ack changes nothing.
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, otherStream, 3, streaming.Ack_ACK, ""))

	observed := stats.observedSnapshots()
	require.Len(t, observed, 2)
	assert.True(t, observed[0].acked)
	assert.Equal(t, uint32(3), observed[0].index)
	assert.True(t, observed[1].rejected)
	assert.Equal(t, "arrived late", observed[1].nackReason)
	assert.Equal(t, 0, stats.acksReceived)
	assert.Equal(t, 0, stats.nacksReceived)
	assert.Contains(t, out.String(), "stream 0f9d8c7b's satellite command #3 acknowledged by the ground station")
	assert.Contains(t, out.String(), "stream 0f9d8c7b's satellite command #4 rejected by the ground station: arrived late")
}

// This client's own replies are never taken for observed ones.
func TestOwnAckStillCountsWhileObserving(t *testing.T) {
	stats, cmds := newStatusTracker(1)
	stats.SetStreamID("stream-1")
	stats.SetObserveCommands(true, nil)
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, "stream-1", 1, streaming.Ack_ACK, ""))
	assert.True(t, cmds[0].acked)
	assert.Equal(t, 1, stats.acksReceived)
	assert.Empty(t, stats.observedSnapshots())
}

func TestObservedStatusNamesTheStream(t *testing.T) {
	out := captureUI(t)
	stats := observingTracker()
	stats.AddStatusBatch(testUplinkTopic+"/status", statusBatch(t, &streaming.CommandStatus{
		StreamId: otherStream, Index: 7, Stage: streaming.CommandStage_COMMAND_STAGE_RADIATED,
		Outcome: streaming.CommandOutcome_COMMAND_OUTCOME_SUCCEEDED, MessageFinal: true,
		MessageOutcome: streaming.CommandOutcome_COMMAND_OUTCOME_SUCCEEDED,
	}))
	observed := stats.observedSnapshots()
	require.Len(t, observed, 1)
	assert.True(t, observed[0].delivery.final)
	assert.Equal(t, streaming.CommandStage_COMMAND_STAGE_RADIATED, observed[0].delivery.stage)
	assert.Contains(t, out.String(), "[Status] stream 0f9d8c7b's command #7 radiated")
	assert.Equal(t, 1, countDeliveries(observed).radiated)
}

func TestObservedSkippedRangeIsReported(t *testing.T) {
	out := captureUI(t)
	stats := observingTracker()
	stats.AddStatusBatch(testUplinkTopic+"/status", skippedBatch(t, otherStream, 2, 4))
	assert.Contains(t, out.String(),
		"stream 0f9d8c7b's commands #2 to #4 were not received by the ground station in time and were not transmitted")
	// Not when it is this client's own range, which applySkipped handles.
	out.Reset()
	stats.AddStatusBatch(testUplinkTopic+"/status", skippedBatch(t, "stream-1", 2, 4))
	assert.Empty(t, out.String())
}

func TestObservedConfigRequestNoun(t *testing.T) {
	out := captureUI(t)
	stats := observingTracker()
	topic := "dev/pass/p/channel/tc/config_request"
	stats.AddAckReceived(topic+"/ack", ackPayload(t, otherStream, 1, streaming.Ack_ACK, ""))
	assert.Equal(t, cmdTypeConfigRequest, stats.observedSnapshots()[0].cmdType)
	assert.Contains(t, out.String(), "stream 0f9d8c7b's config request #1 acknowledged")
}

// Every ack and status received is filed, this client's and others'.
func TestReplyWriterFilesEveryReply(t *testing.T) {
	var filed []string
	stats, _ := newStatusTracker(1)
	stats.SetStreamID("stream-1")
	stats.SetObserveCommands(true, func(msgType string, _ proto.Message) { filed = append(filed, msgType) })
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, "stream-1", 1, streaming.Ack_ACK, ""))
	stats.AddAckReceived(testUplinkTopic+"/ack", ackPayload(t, otherStream, 1, streaming.Ack_ACK, ""))
	stats.AddStatusBatch(testUplinkTopic+"/status", skippedBatch(t, otherStream, 2, 2))
	assert.Equal(t, []string{"command_ack", "command_ack", "command_status"}, filed)
}

func TestShortStreamID(t *testing.T) {
	assert.Equal(t, "0f9d8c7b", shortStreamID(otherStream))
	assert.Equal(t, "31a9c771", shortStreamID("streamer-31a9c771-da55-4784-8c94-5c2be592b5f5"))
	assert.Equal(t, "s2", shortStreamID("s2"))
}

func TestCommandReplyWriterOnlyWhenObserving(t *testing.T) {
	assert.Nil(t, commandReplyWriter(Config{}))
	cfg := Config{ReceiveAllCommandAcks: true, DestDir: t.TempDir(), PassID: "0f9d8c7b-6a5e-4d3c-2b1a-000000000001"}
	write := commandReplyWriter(cfg)
	require.NotNil(t, write)
	write("command_ack", &streaming.Ack{StreamId: otherStream, Index: 1})
	files, err := filepath.Glob(cfg.DestDir + "/pass/" + cfg.PassID + "/command_ack/*.json")
	require.NoError(t, err)
	require.Len(t, files, 1)
}
