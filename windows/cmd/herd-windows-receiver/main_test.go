package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestMCPProtocol(t *testing.T) {
	in := strings.NewReader("{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":\"2025-06-18\"}}\n{\"jsonrpc\":\"2.0\",\"method\":\"notifications/initialized\"}\n{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"tools/list\"}\n{\"jsonrpc\":\"2.0\",\"id\":3,\"method\":\"missing\"}\n")
	var out bytes.Buffer
	if e := (&app{}).mcp(context.Background(), in, &out); e != nil {
		t.Fatal(e)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatal(out.String())
	}
	if !strings.Contains(lines[0], "2025-06-18") || !strings.Contains(lines[1], "herd_send") || !strings.Contains(lines[2], "-32601") {
		t.Fatal(out.String())
	}
}
func TestTranscriptCursorHandlesPartialAndRotation(t *testing.T) {
	path := filepath.Join(t.TempDir(), "transcript.jsonl")
	row := map[string]any{"type": "user", "sessionId": "s", "origin": map[string]string{"kind": "peer"}, "message": map[string]string{"content": "Another Claude session sent a message:\n[herd-msg] id exact\nbody"}}
	raw, _ := json.Marshal(row)
	os.WriteFile(path, raw, 0600)
	c := &cursor{}
	w := wire.Work{Session: "s", Envelope: "[herd-msg] id exact\nbody"}
	proof, e := receipt(path, c, w)
	if e != nil || proof != nil || c.offset != int64(len(raw)) {
		t.Fatal("partial record admitted")
	}
	f, _ := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	f.WriteString("\n")
	f.Close()
	proof, e = receipt(path, c, w)
	if e != nil || len(proof) == 0 {
		t.Fatal("completed record not found")
	}
	os.Rename(path, path+".old")
	os.WriteFile(path, append(raw, '\n'), 0600)
	proof, e = receipt(path, c, w)
	if e != nil || len(proof) == 0 {
		t.Fatal("rotated transcript not scanned")
	}
}

func TestReceiptSkipsOversizedHistoricalRecord(t *testing.T) {
	path := filepath.Join(t.TempDir(), "large.jsonl")
	row := map[string]any{"type": "user", "sessionId": "s", "origin": map[string]string{"kind": "peer"}, "message": map[string]string{"content": "Another Claude session sent a message:\n[herd-msg] id later\nbody"}}
	raw, _ := json.Marshal(row)
	os.WriteFile(path, append([]byte(strings.Repeat("x", 5<<20)+"\n"), append(raw, '\n')...), 0600)
	c := &cursor{}
	w := wire.Work{Session: "s", Envelope: "[herd-msg] id later\nbody"}
	found, _ := receipt(path, c, w)
	if found != nil || c.offset != 4<<20 {
		t.Fatal("scan did not stop at its page budget")
	}
	found, e := receipt(path, c, w)
	if e != nil || len(found) == 0 {
		t.Fatal("oversized history prevented later proof")
	}
}

func TestReceiptIsRetainedUntilDurableSubmission(t *testing.T) {
	path := filepath.Join(t.TempDir(), "proof.jsonl")
	row := map[string]any{"type": "user", "sessionId": "s", "origin": map[string]string{"kind": "peer"}, "message": map[string]string{"content": "Another Claude session sent a message:\n[herd-msg] id retry\nbody"}}
	raw, _ := json.Marshal(row)
	os.WriteFile(path, append(raw, '\n'), 0600)
	c := &cursor{}
	w := wire.Work{Session: "s", Envelope: "[herd-msg] id retry\nbody"}
	first, e := receipt(path, c, w)
	if e != nil || len(first) == 0 {
		t.Fatal(e)
	}
	// A failed submission must not require rereading or reproducing the record.
	os.Remove(path)
	again, e := receipt(path, c, w)
	if e != nil || !bytes.Equal(first, again) {
		t.Fatal("proof lost after a failed submission")
	}
}

func TestPublishedToolSchemasUseArraysForRequiredFields(t *testing.T) {
	for _, mode := range []string{"desktop", "code"} {
		for _, definition := range tools(mode) {
			raw, e := json.Marshal(definition)
			if e != nil {
				t.Fatal(e)
			}
			var decoded map[string]any
			if e = json.Unmarshal(raw, &decoded); e != nil {
				t.Fatal(e)
			}
			schema := decoded["inputSchema"].(map[string]any)
			if _, ok := schema["required"].([]any); !ok {
				t.Fatalf("%s: JSON Schema required must be an array, got %T", decoded["name"], schema["required"])
			}
		}
	}
}

func TestDesktopCopiesShareOneBindingPerMailbox(t *testing.T) {
	if wire.DesktopBinding("one") != wire.DesktopBinding("one") {
		t.Fatal("two copies for one mailbox would compete for it")
	}
	if wire.DesktopBinding("one") == wire.DesktopBinding("two") {
		t.Fatal("different mailboxes share a binding")
	}
}

func TestClaimWaitsOnlyForAnotherOwner(t *testing.T) {
	calls := 0
	e := claim(context.Background(), time.Second, time.Millisecond, func() error {
		calls++
		if calls < 3 {
			return errors.New(mailboxOwned)
		}
		return nil
	})
	if e != nil || calls != 3 {
		t.Fatal(e, calls)
	}
	calls = 0
	e = claim(context.Background(), time.Second, time.Millisecond, func() error { calls++; return errors.New("other failure") })
	if e == nil || calls != 1 {
		t.Fatal("unrelated failure was retried", calls)
	}
	if e = claim(context.Background(), 5*time.Millisecond, time.Millisecond, func() error { return errors.New(mailboxOwned) }); e == nil {
		t.Fatal("claim ignored a live owner")
	}
}

func TestMailboxNames(t *testing.T) {
	a := &app{mode: "desktop", session: "windows-desktop-jc", name: "windows-claude"}
	for name, want := range map[string]string{
		"": "windows-desktop-jc", "windows-desktop-jc": "windows-desktop-jc", "desktop-jc": "windows-desktop-jc",
		"lawsuit": "windows-lawsuit", " Windows-Lawsuit ": "windows-lawsuit", "operator": "windows-operator",
	} {
		if got, e := a.mailbox(name); e != nil || got != want {
			t.Fatalf("%q: %q %v", name, got, e)
		}
	}
	for _, name := range []string{"claude", "windows-", "two words", "a@b", "a|b", "../x", strings.Repeat("x", 41)} {
		if got, e := a.mailbox(name); e == nil {
			t.Fatalf("%q accepted as %q", name, got)
		}
	}
	if _, e := (&app{mode: "code"}).mailbox("lawsuit"); e == nil {
		t.Fatal("Code accepted a named mailbox")
	}
}

func TestOnlyDesktopToolsOfferMailbox(t *testing.T) {
	for mode, want := range map[string]int{"desktop": 7, "code": 0} {
		raw, _ := json.Marshal(tools(mode))
		if got := strings.Count(string(raw), `"mailbox":{`); got != want {
			t.Fatalf("%s: %d tools offer a mailbox", mode, got)
		}
	}
}

func TestSessionNameFollowsTheLiveTitle(t *testing.T) {
	dir := t.TempDir()
	os.Mkdir(filepath.Join(dir, "sessions"), 0700)
	write := func(file, session, name string) {
		raw, _ := json.Marshal(map[string]string{"sessionId": session, "name": name})
		os.WriteFile(filepath.Join(dir, "sessions", file), raw, 0600)
	}
	write("1.json", "one", "  Fix a|b\n@ home ")
	write("2.json", "two", strings.Repeat("x", 201))
	os.WriteFile(filepath.Join(dir, "sessions", "3.json"), []byte("{"), 0600)
	for session, want := range map[string]string{"one": "Fix a b home", "two": "", "missing": ""} {
		if got := sessionName(dir, session); got != want {
			t.Fatalf("%s: %q", session, got)
		}
	}
}
