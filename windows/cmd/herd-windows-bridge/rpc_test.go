//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"net"
	"path/filepath"
	"testing"

	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func TestLegacyReplyChecksParentOwnership(t *testing.T) {
	for _, tc := range []struct{ name, recipient, destination, sender string }{
		{"another recipient", "other", "local", "agent"},
		{"another machine", "mine", "remote", "agent"},
		{"operator message", "mine", "local", "operator"},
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
				for _, verb := range []string{"current", "read"} {
					c, err := listener.Accept()
					if err != nil {
						done <- err
						return
					}
					var q wire.Request
					err = json.NewDecoder(c).Decode(&q)
					if err != nil || q.Verb != verb {
						c.Close()
						done <- net.ErrClosed
						return
					}
					var value any = map[string]string{"session": "mine", "machine": "local", "address": "mine@local"}
					if verb == "read" {
						value = store.Message{Recipient: tc.recipient, Destination: tc.destination, SenderID: tc.sender}
					}
					err = json.NewEncoder(c).Encode(wire.Reply(value, nil))
					c.Close()
					if err != nil {
						done <- err
						return
					}
				}
				done <- nil
			}()
			_, err = legacyReply(context.Background(), home, wire.Request{Verb: "reply", Binding: "test", Parent: "parent"})
			if err == nil || err.Error() != "only this mailbox can reply to an agent message addressed to it" {
				t.Fatal(err)
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}
