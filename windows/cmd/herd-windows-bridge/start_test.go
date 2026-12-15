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
		version  string
	}{
		{"current", `{"data":{"ready":true,"protocol":1,"version":"0.3.1"}}`, true, "0.3.1"},
		{"no version", `{"data":{"ready":true,"protocol":1}}`, true, ""},
		{"legacy", `{"error":"no current SessionStart binding; launch the plugin and start a conversation"}`, true, ""},
		{"wrong protocol", `{"data":{"ready":true,"protocol":2}}`, false, ""},
		{"unready", `{"data":{"ready":false,"protocol":1}}`, false, ""},
		{"other error", `{"error":"invalid binding fingerprint"}`, false, ""},
		{"malformed", `no JSON`, false, ""},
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
			if got, version := bridgeReady(context.Background(), home); got != tc.ready || version != tc.version {
				t.Errorf("ready, version = %v, %q, want %v, %q", got, version, tc.ready, tc.version)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestOlder(t *testing.T) {
	for _, tc := range []struct {
		running string
		want    bool
	}{
		{"", true},
		{"0.3.0", true},
		{"0.2.9", true},
		{"0.3.1", false},
		{"0.3.2", false},
		{"1.0.0", false},
		{"garbage", false},
		{"0.3", false},
	} {
		if got := older(tc.running, "0.3.1"); got != tc.want {
			t.Errorf("older(%q) = %v, want %v", tc.running, got, tc.want)
		}
	}
}

func TestBrokerFor(t *testing.T) {
	if brokerFor(os.Getpid(), "/nowhere") {
		t.Fatal("the test process is not a broker")
	}
	if brokerFor(1<<30, "/nowhere") {
		t.Fatal("a missing process is not a broker")
	}
}
