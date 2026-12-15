package wire

import (
	"encoding/json"
	"testing"
)

func TestPeerProofRequiresNativeAttribution(t *testing.T) {
	envelope := "[herd-msg] id unique\nbody"
	row := map[string]any{"type": "user", "sessionId": "s", "origin": map[string]string{"kind": "peer"}, "message": map[string]string{"content": "Another Claude session sent a message:\n" + envelope}}
	raw, _ := json.Marshal(row)
	if !PeerRecord(raw, "s", envelope) {
		t.Fatal("valid proof rejected")
	}
	for _, mutate := range []func(){func() { row["type"] = "assistant" }, func() { row["sessionId"] = "other" }, func() { row["origin"] = map[string]string{"kind": "user"} }, func() { row["message"] = map[string]string{"content": envelope} }} {
		row["type"] = "user"
		row["sessionId"] = "s"
		row["origin"] = map[string]string{"kind": "peer"}
		row["message"] = map[string]string{"content": "Another Claude session sent a message:\n" + envelope}
		mutate()
		raw, _ = json.Marshal(row)
		if PeerRecord(raw, "s", envelope) {
			t.Fatal("forged proof accepted")
		}
	}
}
