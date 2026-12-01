package main

import (
	"context"
	"reflect"
	"testing"
)

// Each low-rate channel's telemetry leaves the shared subscription list for a
// connection of its own; monitoring, configuration state and events stay.
func TestLowRateChannelsSplitFromSharedTopics(t *testing.T) {
	streams := StreamsConfig{
		LowRate: []StreamConfig{
			{MqttTopic: "env1/pass/p1/channel/ch-a/downlink/+"},
			{MqttTopic: "env1/pass/p1/channel/ch-b/downlink/+"},
			{MqttTopic: "env1/pass/p1/channel/ch-a/downlink/+"}, // listed twice: one connection
			{S3Prefix: "env1/pass/p1/channel/ch-c/downlink/"},   // no topic: S3 only
			// The list also carries every channel's monitoring, configuration
			// state and event topics, high-rate and uplink channels included.
			{MqttTopic: "env1/pass/p1/channel/ch-a/monitoring"},
			{MqttTopic: "env1/pass/p1/channel/ch-a/config_state"},
			{MqttTopic: "env1/pass/p1/channel/ch-a/event"},
			{MqttTopic: "env1/pass/p1/channel/hr-1/monitoring"},
			{MqttTopic: "env1/pass/p1/channel/ul-1/event"},
		},
		Monitoring: &StreamConfig{MqttTopic: "env1/pass/p1/monitoring"},
	}
	channels := lowRateChannels(streams)
	want := []lowRateChannel{
		{channelID: "ch-a", topics: []string{"env1/pass/p1/channel/ch-a/downlink/+"}},
		{channelID: "ch-b", topics: []string{"env1/pass/p1/channel/ch-b/downlink/+"}},
	}
	if !reflect.DeepEqual(channels, want) {
		t.Fatalf("lowRateChannels = %+v, want %+v", channels, want)
	}

	// What collectMQTTTopics subscribes: the channel segment collapsed.
	shared := collectMQTTTopics(StreamsConfig{
		LowRate:    streams.LowRate,
		Monitoring: streams.Monitoring,
		Config:     &StreamConfig{MqttTopic: "env1/pass/p1/channel/ch-a/config"},
		Event:      &StreamConfig{MqttTopic: "env1/pass/p1/event"},
		Uplink:     []CommandConfig{{AckTopic: "env1/pass/p1/channel/ul/uplink/ack"}},
	})
	shared, acks := splitCommandAckTopics(shared)
	got := withoutLowRateTelemetry(shared, channels)
	wantShared := []string{
		"env1/pass/p1/channel/+/monitoring",
		"env1/pass/p1/channel/+/config_state",
		"env1/pass/p1/channel/+/event",
		"env1/pass/p1/monitoring",
		"env1/pass/p1/event",
	}
	if !reflect.DeepEqual(got, wantShared) {
		t.Errorf("shared topics = %v, want %v", got, wantShared)
	}
	if !reflect.DeepEqual(acks, []string{"env1/pass/p1/channel/+/uplink/ack"}) {
		t.Errorf("ack topics = %v", acks)
	}

	// No low-rate channels: nothing is taken away.
	if got := withoutLowRateTelemetry(shared, nil); !reflect.DeepEqual(got, shared) {
		t.Errorf("without channels the topics changed: %v", got)
	}
	// A channel that got no connection of its own goes back on the shared
	// connection, by its concrete topic.
	if got := fallbackTopics(channels[1:]); !reflect.DeepEqual(got, []string{"env1/pass/p1/channel/ch-b/downlink/+"}) {
		t.Errorf("fallback topics = %v", got)
	}
}

// Without authorizer credentials there is nothing to connect with: every
// channel falls back to the shared connection, and nothing blocks.
func TestConnectLowRateChannelClientsWithoutCredentials(t *testing.T) {
	channels := []lowRateChannel{{channelID: "ch-a", topics: []string{"t/a"}}}
	clients, fallback := connectLowRateChannelClients(context.Background(), Config{}, &mqttConnectionConfig{}, channels, 1, nil)
	if len(clients) != 0 || !reflect.DeepEqual(fallback, channels) {
		t.Fatalf("clients = %v, fallback = %v", clients, fallback)
	}
	clients, fallback = connectLowRateChannelClients(context.Background(), Config{}, nil, nil, 1, nil)
	if len(clients) != 0 || len(fallback) != 0 {
		t.Fatalf("clients = %v, fallback = %v", clients, fallback)
	}
}
