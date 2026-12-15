//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func TestBridgeReadiness(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response string
		ready    bool
	}{
		{"current", `{"data":{"ready":true,"protocol":1}}`, true},
		{"legacy", `{"error":"no current SessionStart binding; launch the plugin and start a conversation"}`, true},
		{"wrong protocol", `{"data":{"ready":true,"protocol":2}}`, false},
		{"unready", `{"data":{"ready":false,"protocol":1}}`, false},
		{"other error", `{"error":"invalid binding fingerprint"}`, false},
		{"malformed", `no JSON`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			home := t.TempDir()
			listener, err := net.Listen("unix", filepath.Join(home, "windows.sock"))
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan error, 1)
			go func() {
				c, err := listener.Accept()
				if err != nil {
					done <- err
					return
				}
				defer c.Close()
				var q wire.Request
				if err = json.NewDecoder(c).Decode(&q); err == nil {
					if q.Verb != "health" || q.Binding != strings.Repeat("0", 64) {
						err = os.ErrInvalid
					} else {
						_, err = c.Write([]byte(tc.response + "\n"))
					}
				}
				done <- err
			}()
			if got := bridgeReady(context.Background(), home); got != tc.ready {
				t.Errorf("ready = %v, want %v", got, tc.ready)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
