package main

import (
	"context"
	"log"
	"strings"
	"sync"

	mqtt "github.com/eclipse/paho.mqtt.golang"
)

// One MQTT connection per low-rate downlink channel.
//
// AWS IoT Core delivers at most 512 KB/s (about 4.1 Mbit/s) on one MQTT
// connection and queues whatever exceeds it. The station publishes each
// low-rate channel on its own connection, so the broker takes 3 Mbit/s per
// channel in; a subscriber that took every channel on one connection shared
// that one budget across all of them, and a pass with three 3 Mbit/s channels
// arrived late and incomplete. With a connection per channel the limit is per
// channel on both sides, which is what the 3 Mbit/s cap on a low-rate
// channel's bitrate assumes (the terraform provider refuses more).
//
// Monitoring, configuration state and events stay on the shared connection,
// and command acks keep their own (connectCommandAckClient). A channel whose
// connection cannot be opened falls back to the shared connection: slower
// under load, but not lossy.

// lowRateChannel is one low-rate downlink channel and its telemetry
// subscriptions (one topic per framing wildcard, normally a single topic).
type lowRateChannel struct {
	channelID string
	topics    []string
}

// lowRateChannels groups the authorizer's low-rate telemetry topics by
// channel, in the order the authorizer listed them. The low-rate stream
// list also carries every channel's monitoring, configuration state and
// event topics (high-rate and uplink channels included); those stay on the
// shared connection, so only telemetry topics ("channel/<id>/downlink/…")
// are taken.
func lowRateChannels(streams StreamsConfig) []lowRateChannel {
	var channels []lowRateChannel
	index := map[string]int{}
	for _, stream := range streams.LowRate {
		if !isTelemetryTopic(stream.MqttTopic) {
			continue
		}
		id := ExtractChannelIDFromTopic(stream.MqttTopic)
		if id == "" {
			continue
		}
		i, ok := index[id]
		if !ok {
			i = len(channels)
			index[id] = i
			channels = append(channels, lowRateChannel{channelID: id})
		}
		channels[i].topics = appendUnique(channels[i].topics, stream.MqttTopic)
	}
	return channels
}

// isTelemetryTopic reports whether topic is a channel's downlink telemetry
// subscription rather than its monitoring, configuration state or event one.
func isTelemetryTopic(topic string) bool {
	return topic != "" && strings.Contains(topic, "/downlink/")
}

// withoutLowRateTelemetry removes from topics the subscriptions that the
// per-channel connections take over: every topic that collapses to the same
// channel wildcard as one of the channels' topics (collectMQTTTopics has
// already rewritten "channel/<id>/downlink/+" to "channel/+/downlink/+").
func withoutLowRateTelemetry(topics []string, channels []lowRateChannel) []string {
	taken := map[string]bool{}
	for _, ch := range channels {
		for _, t := range ch.topics {
			taken[channelWildcard(t)] = true
		}
	}
	if len(taken) == 0 {
		return topics
	}
	var out []string
	for _, t := range topics {
		if !taken[channelWildcard(t)] {
			out = append(out, t)
		}
	}
	return out
}

// fallbackTopics lists the topics of the channels that got no connection of
// their own, for the shared connection to subscribe instead.
func fallbackTopics(channels []lowRateChannel) []string {
	var topics []string
	for _, ch := range channels {
		topics = append(topics, ch.topics...)
	}
	return topics
}

// connectLowRateChannelClients opens one MQTT connection per channel, all at
// once, and subscribes each to its channel's telemetry with handler. It
// returns the connected clients, to disconnect when the stream closes, and
// the channels that got no connection or no subscription, for the caller to
// put on the shared connection.
func connectLowRateChannelClients(
	ctx context.Context,
	cfg Config,
	connCfg *mqttConnectionConfig,
	channels []lowRateChannel,
	qos byte,
	handler mqtt.MessageHandler,
) (clients []mqtt.Client, fallback []lowRateChannel) {
	if len(channels) == 0 || connCfg == nil || cfg.AuthorizerCreds == nil {
		return nil, channels
	}
	connected := make([]mqtt.Client, len(channels))
	var wg sync.WaitGroup
	for i, ch := range channels {
		wg.Add(1)
		go func(i int, ch lowRateChannel) {
			defer wg.Done()
			chCfg := *connCfg
			chCfg.topics = ch.topics
			chCfg.clientID = resolveMQTTClientID(cfg.AuthorizerCreds.ClientID)
			client, err := connectReaderClient(ctx, cfg, &chCfg)
			if err != nil {
				log.Printf("WARNING: Could not open an MQTT connection for low-rate channel %s (%v); it shares the telemetry connection", ch.channelID, err)
				return
			}
			if err := subscribeMQTT(client, ch.topics, qos, handler); err != nil {
				log.Printf("WARNING: Could not subscribe low-rate channel %s on its own MQTT connection (%v); it shares the telemetry connection", ch.channelID, err)
				client.Disconnect(mqttDisconnectQuiesce)
				return
			}
			vlogf("Low-rate channel %s uses its own MQTT connection (clientId=%s)", ch.channelID, chCfg.clientID)
			connected[i] = client
		}(i, ch)
	}
	wg.Wait()
	for i, client := range connected {
		if client == nil {
			fallback = append(fallback, channels[i])
			continue
		}
		clients = append(clients, client)
	}
	return clients, fallback
}

// disconnectClients closes every client, tolerating a nil slice.
func disconnectClients(clients []mqtt.Client) {
	for _, c := range clients {
		c.Disconnect(mqttDisconnectQuiesce)
	}
}

func appendUnique(list []string, s string) []string {
	for _, have := range list {
		if have == s {
			return list
		}
	}
	return append(list, s)
}
