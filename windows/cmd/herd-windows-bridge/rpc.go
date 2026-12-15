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
	"github.com/JeremiahChurch/herd-msg/windows/internal/bridge"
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
	switch q.Verb {
	case "heartbeat":
		return heartbeat(home, q)
	case "poll":
		return poll(ctx, home, q)
	}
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

// poll waits inside WSL for a Code session's mail, so an idle session costs one
// Windows process launch per wait. ctx ends when the Windows side goes away;
// asking for work after that would offer mail to nobody.
func poll(ctx context.Context, home string, q wire.Request) (wire.Response, error) {
	deadline := time.Now().Add(10 * time.Second)
	for {
		var p wire.Poll
		ask := func(verb string, out any) (string, error) {
			request := q
			request.Verb = verb
			r, err := socketRPC(home, request)
			if err != nil || r.Error != "" {
				return r.Error, err
			}
			return "", json.Unmarshal(r.Data, out)
		}
		if refusal, err := ask("current", &p.Current); err != nil || refusal != "" {
			return wire.Response{Error: refusal}, err
		}
		if refusal, err := ask("pending", &p.Pending); err != nil || refusal != "" {
			return wire.Response{Error: refusal}, err
		}
		if len(p.Pending) == 0 && p.Current["state"] == "idle" && ctx.Err() == nil {
			var next struct {
				Work *wire.Work `json:"work"`
			}
			if refusal, err := ask("next", &next); err != nil || refusal != "" {
				return wire.Response{Error: refusal}, err
			}
			p.Work = next.Work
		}
		if p.Work != nil || len(p.Pending) > 0 || !time.Now().Before(deadline) || ctx.Err() != nil {
			return wire.Reply(p, nil), nil
		}
		select {
		case <-ctx.Done():
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// heartbeat keeps the caller's mailbox and every recently used named mailbox live
// in one WSL call. A named mailbox's failure must not hide the caller's result.
func heartbeat(home string, q wire.Request) (wire.Response, error) {
	q.Verb = "current"
	r, err := socketRPC(home, q)
	if err != nil {
		return r, err
	}
	for _, key := range bridge.OpenMailboxes(home, time.Now()) {
		if key != q.Binding {
			_, _ = socketRPC(home, wire.Request{Verb: "current", Binding: key})
		}
	}
	return r, nil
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
