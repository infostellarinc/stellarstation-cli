package main

import (
	"reflect"
	"testing"
)

// A receive-only stream (no uplink, no configuration requests) on a pass
// whose only downlink is high-rate used to find no channel: high-rate
// telemetry has an S3 prefix but no MQTT topic, and only topics were read.
// The authorizer's channel metadata names every downlink channel.
func TestCollectChannelIDsFromAuthorizerStreams_HighRateDownlink(t *testing.T) {
	creds := &AuthorizerCredentials{
		Channels: []ChannelMetadata{
			{ChannelID: "hr-1", Direction: "downlink", RateClass: rateClassHighRate},
			{ChannelID: "ul-1", Direction: "uplink"},
		},
		Streams: StreamsConfig{HighRate: &StreamConfig{S3Prefix: "p1/"}},
	}
	if got := collectChannelIDsFromAuthorizerStreams(creds); !reflect.DeepEqual(got, []string{"hr-1"}) {
		t.Fatalf("channel ids = %v, want [hr-1]", got)
	}

	// With commanding enabled the uplink channel is added once, after the
	// downlink ones, and a low-rate downlink topic is not repeated.
	creds.Channels = append(creds.Channels, ChannelMetadata{ChannelID: "lr-1", Direction: "downlink", RateClass: "low_rate"})
	creds.Streams.LowRate = []StreamConfig{{MqttTopic: "adam/pass/p1/channel/lr-1/downlink/+"}}
	creds.Streams.Uplink = []CommandConfig{{PublishTopic: "adam/pass/p1/channel/ul-1/uplink"}}
	if got := collectChannelIDsFromAuthorizerStreams(creds); !reflect.DeepEqual(got, []string{"hr-1", "lr-1", "ul-1"}) {
		t.Fatalf("channel ids = %v", got)
	}
	if got := collectChannelIDsFromAuthorizerStreams(nil); len(got) != 0 {
		t.Fatalf("nil credentials gave %v", got)
	}
}
