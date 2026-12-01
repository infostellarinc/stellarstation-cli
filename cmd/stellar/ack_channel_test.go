package main

import "testing"

// The S3 catch-up path keys a channel as "<id>/downlink"; what it
// acknowledges must name the bare channel, like the live MQTT path, or the
// platform splits one channel's statistics across two entries.
func TestBareChannelID(t *testing.T) {
	cases := map[string]string{
		"2bc44cd0-aca8-487a-a301-18855d816192/downlink": "2bc44cd0-aca8-487a-a301-18855d816192",
		"2bc44cd0-aca8-487a-a301-18855d816192":          "2bc44cd0-aca8-487a-a301-18855d816192",
		"":                                              "",
	}
	for in, want := range cases {
		if got := bareChannelID(in); got != want {
			t.Errorf("bareChannelID(%q) = %q, want %q", in, got, want)
		}
	}
	if telemetryDedupKey("ch/downlink", "IQ") != telemetryDedupKey("ch", "IQ") {
		t.Error("dedup keys of the two paths differ")
	}
}
