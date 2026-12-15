//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/broker"
	"github.com/JeremiahChurch/herd-msg/internal/states"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func socketRPC(home string, q wire.Request) (wire.Response, error) {
	var result wire.Response
	c, err := net.DialTimeout("unix", filepath.Join(home, "windows.sock"), 3*time.Second)
	if err != nil {
		return result, err
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(15 * time.Second))
	if err = json.NewEncoder(c).Encode(q); err == nil {
		err = json.NewDecoder(c).Decode(&result)
	}
	return result, err
}

// Compatibility runs only after the existing bridge has validated the binding.
// It uses the old authorized read/send/ack operations and never changes links.
func receiverRPC(ctx context.Context, home string, q wire.Request) (wire.Response, error) {
	r, err := socketRPC(home, q)
	if err != nil {
		return r, err
	}
	if q.Verb == "reply" && r.Error == `unsupported client operation "reply"` {
		value, err := legacyReply(ctx, home, q)
		return wire.Reply(value, err), nil
	}
	if q.Verb != "current" || r.Error != "" {
		return r, nil
	}
	var current map[string]string
	if err = json.Unmarshal(r.Data, &current); err != nil {
		return r, err
	}
	if current["address"] != "" {
		return r, nil
	}
	// Snapshot is read only. Retain only diagnostics for the authorized session.
	snapshot, err := broker.Call(ctx, home, broker.Request{Verb: "snapshot", Caller: broker.Caller{ID: current["session"], Harness: "claude"}})
	if err != nil {
		return r, err
	}
	if snapshot.Error != "" {
		return r, errors.New(snapshot.Error)
	}
	var data broker.Snapshot
	if err = json.Unmarshal(snapshot.Data, &data); err != nil {
		return r, err
	}
	if data.Data == nil || data.Config.Machine == "" {
		return r, errors.New("legacy bridge diagnostics unavailable")
	}
	pending, held := 0, 0
	for _, m := range data.Data.Messages {
		if m.Recipient == current["session"] && !states.Terminal(m.State) {
			pending++
			if m.State == states.Held {
				held++
			}
		}
	}
	current["machine"] = data.Config.Machine
	current["address"] = current["session"] + "@" + data.Config.Machine
	current["pending"], current["held"] = fmt.Sprint(pending), fmt.Sprint(held)
	current["linked_peers"], current["killed"] = fmt.Sprint(len(data.Data.Links)), fmt.Sprint(data.Config.Killed)
	current["bridge_compatibility"] = "legacy"
	return wire.Reply(current, nil), nil
}

func legacyReply(ctx context.Context, home string, q wire.Request) (json.RawMessage, error) {
	currentRequest := q
	currentRequest.Verb = "current"
	current, err := receiverRPC(ctx, home, currentRequest)
	if err != nil {
		return nil, err
	}
	if current.Error != "" {
		return nil, errors.New(current.Error)
	}
	var status map[string]string
	if err = json.Unmarshal(current.Data, &status); err != nil {
		return nil, err
	}
	read := q
	read.Verb, read.ID = "read", q.Parent
	parentResult, err := socketRPC(home, read)
	if err != nil {
		return nil, err
	}
	if parentResult.Error != "" {
		return nil, errors.New(parentResult.Error)
	}
	var parent store.Message
	if err = json.Unmarshal(parentResult.Data, &parent); err != nil {
		return nil, err
	}
	if parent.Recipient != status["session"] || parent.Destination != status["machine"] || parent.SenderID == "operator" {
		return nil, errors.New("only this mailbox can reply to an agent message addressed to it")
	}
	q.Verb, q.To = "send", parent.SenderID+"@"+parent.Origin
	sent, err := socketRPC(home, q)
	if err != nil {
		return nil, err
	}
	if sent.Error != "" {
		return nil, errors.New(sent.Error)
	}
	if q.Mode == "desktop" {
		for _, attempt := range parent.Attempts {
			if attempt.Session.ID != status["session"] {
				continue
			}
			ack := q
			ack.Verb, ack.Attempt = "acknowledge", attempt.ID
			r, err := socketRPC(home, ack)
			if err != nil || (r.Error != "" && r.Error != "attempt belongs to another conversation") {
				return nil, errors.New("reply accepted but retrieval acknowledgment was not saved; retry the same request ID")
			}
		}
	}
	return sent.Data, nil
}
