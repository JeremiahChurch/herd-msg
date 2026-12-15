//go:build !windows

package bridge

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/broker"
	"github.com/JeremiahChurch/herd-msg/internal/states"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

var ctx = context.Background()

func setup(t *testing.T) (*Service, string) {
	t.Helper()
	s, e := New(t.TempDir())
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { s.B.Close() })
	return s, strings.Repeat("a", 64)
}
func bind(t *testing.T, s *Service, key, id, mode, state string) {
	t.Helper()
	_, e := s.Handle(ctx, wire.Request{Verb: "bind", Binding: key, Session: id, Name: id, Mode: mode, State: state})
	if e != nil {
		t.Fatal(e)
	}
}
func send(t *testing.T, s *Service, to string) broker.Receipt {
	t.Helper()
	now := time.Now()
	r, e := s.B.Send(ctx, broker.SendRequest{ID: broker.NewID(now), Created: now, To: to, Body: "test-only body"}, broker.Caller{ID: "operator"})
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func next(t *testing.T, s *Service, key string) *wire.Work {
	t.Helper()
	verb := "inbox"
	if s.bindings[key].Mode == "code" {
		verb = "next"
	}
	v, e := s.Handle(ctx, wire.Request{Verb: verb, Binding: key})
	if e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(v)
	var r struct {
		Work *wire.Work `json:"work"`
	}
	if e = json.Unmarshal(raw, &r); e != nil {
		t.Fatal(e)
	}
	return r.Work
}
func attempt(t *testing.T, s *Service, id string) store.Attempt {
	t.Helper()
	d, _, e := s.B.Data(ctx)
	if e != nil {
		t.Fatal(e)
	}
	m, e := d.Find(id)
	if e != nil || len(m.Attempts) == 0 {
		t.Fatalf("missing attempt: %v", e)
	}
	return m.Attempts[len(m.Attempts)-1]
}
func proof(session, envelope string) json.RawMessage {
	header, _, _ := strings.Cut(envelope, "\n")
	v := map[string]any{"type": "user", "sessionId": session, "origin": map[string]string{"kind": "peer"}, "message": map[string]string{"content": "Another Claude session sent a message:\n" + header + "\nbody"}}
	b, _ := json.Marshal(v)
	return b
}
func TestNativeReceiptDedupeAndNoAutomaticResend(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "native-session", "code", "idle")
	r := send(t, s, "native-session")
	if e := s.B.Dispatch(ctx, "native-session"); e != nil {
		t.Fatal(e)
	}
	w := next(t, s, key)
	if w == nil {
		t.Fatal("no work")
	}
	if next(t, s, key) != nil {
		t.Fatal("attempt offered twice")
	}
	a := attempt(t, s, r.ID)
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); ok {
		t.Fatal("socket offer counted as admission")
	}
	_, e := s.Handle(ctx, wire.Request{Verb: "receipt", Binding: key, Attempt: w.Attempt, Record: proof("wrong-session", w.Envelope)})
	if e == nil {
		t.Fatal("wrong transcript accepted")
	}
	_, e = s.Handle(ctx, wire.Request{Verb: "acknowledge", Binding: key, Attempt: w.Attempt})
	if e == nil {
		t.Fatal("native ack bypassed transcript")
	}
	_, e = s.Handle(ctx, wire.Request{Verb: "receipt", Binding: key, Attempt: w.Attempt, Record: proof(w.Session, w.Envelope)})
	if e != nil {
		t.Fatal(e)
	}
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); !ok {
		t.Fatal("native receipt not found")
	}
	// Force the broker's due check without sleeping through its normal backoff.
	if e = s.B.Store.Update(ctx, func(d *store.Data) error { m, _ := d.Find(r.ID); m.NextLookup = time.Time{}; return nil }); e != nil {
		t.Fatal(e)
	}
	if e = s.B.Tick(ctx); e != nil {
		t.Fatal(e)
	}
	d, _, _ := s.B.Data(ctx)
	m, _ := d.Find(r.ID)
	if m.State != states.Injected {
		t.Fatalf("state = %s", m.State)
	}
}
func TestBusyBlockedAndOfflineHold(t *testing.T) {
	for _, state := range []string{"working", "blocked"} {
		t.Run(state, func(t *testing.T) {
			s, key := setup(t)
			bind(t, s, key, "busy-session", "code", state)
			r := send(t, s, "busy-session")
			if e := s.B.Dispatch(ctx, "busy-session"); e != nil {
				t.Fatal(e)
			}
			d, _, _ := s.B.Data(ctx)
			m, _ := d.Find(r.ID)
			if len(m.Attempts) != 0 {
				t.Fatal("busy input injected")
			}
			if next(t, s, key) != nil {
				t.Fatal("busy work offered")
			}
		})
	}
	s, key := setup(t)
	bind(t, s, key, "offline-session", "code", "idle")
	s.mu.Lock()
	b := s.bindings[key]
	b.Seen = time.Now().Add(-time.Minute)
	s.bindings[key] = b
	s.mu.Unlock()
	a, e := s.SessionState(ctx, store.Session{ID: "offline-session", Hints: map[string]string{"windows_binding": key}})
	if e != nil || a.State != "offline" {
		t.Fatal(a, e)
	}
}
func TestClearFencesAndDoesNotMoveOldMail(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "old-session", "code", "idle")
	r := send(t, s, "old-session")
	s.B.Dispatch(ctx, "old-session")
	w := next(t, s, key)
	bind(t, s, key, "new-session", "code", "idle")
	_, e := s.Handle(ctx, wire.Request{Verb: "validate", Binding: key, Session: w.Session, Generation: w.Generation, Attempt: w.Attempt})
	if e == nil {
		t.Fatal("stale generation admitted")
	}
	if next(t, s, key) != nil {
		t.Fatal("old mail moved to clear successor")
	}
	d, _, _ := s.B.Data(ctx)
	m, _ := d.Find(r.ID)
	if m.Recipient != "old-session" {
		t.Fatal("recipient changed")
	}
}
func TestRestartRetainsIssuedAttempt(t *testing.T) {
	home := t.TempDir()
	s, e := New(home)
	if e != nil {
		t.Fatal(e)
	}
	key := strings.Repeat("b", 64)
	bind(t, s, key, "resume-session", "code", "idle")
	send(t, s, "resume-session")
	s.B.Dispatch(ctx, "resume-session")
	if next(t, s, key) == nil {
		t.Fatal("no offer")
	}
	s.B.Close()
	s, e = New(home)
	if e != nil {
		t.Fatal(e)
	}
	defer s.B.Close()
	bind(t, s, key, "resume-session", "code", "idle")
	if next(t, s, key) != nil {
		t.Fatal("restart resent uncertain attempt")
	}
}
func TestDesktopAcknowledgmentAndIsolation(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "desktop-session", "desktop", "idle")
	r := send(t, s, "desktop-session")
	s.B.Dispatch(ctx, "desktop-session")
	w := next(t, s, key)
	if w == nil {
		t.Fatal("no Desktop mail")
	}
	a := attempt(t, s, r.ID)
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); ok {
		t.Fatal("retrieval was auto acknowledged")
	}
	_, e := s.Handle(ctx, wire.Request{Verb: "acknowledge", Binding: key, Attempt: w.Attempt})
	if e != nil {
		t.Fatal(e)
	}
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); !ok {
		t.Fatal("Desktop ack missing")
	}
	other := strings.Repeat("c", 64)
	bind(t, s, other, "other-session", "desktop", "idle")
	_, e = s.Handle(ctx, wire.Request{Verb: "read", Binding: other, ID: r.ID})
	if e == nil {
		t.Fatal("cross-conversation read allowed")
	}
	_, e = s.Handle(ctx, wire.Request{Verb: "acknowledge", Binding: other, Attempt: w.Attempt})
	if e == nil {
		t.Fatal("cross-conversation ack allowed")
	}
}
func TestClientCannotReleaseOrChangeTrust(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "session", "desktop", "idle")
	for _, verb := range []string{"release", "config", "kill", "peer-install", "network-link"} {
		_, e := s.Handle(ctx, wire.Request{Verb: verb, Binding: key})
		if e == nil {
			t.Fatalf("client accepted %s", verb)
		}
	}
}
func TestStableIDRetriesAndChangedBodyRefused(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "sender-session", "desktop", "idle")
	bind(t, s, strings.Repeat("d", 64), "receiver-session", "desktop", "idle")
	id := broker.NewID(time.Now())
	q := wire.Request{Verb: "send", Binding: key, ID: id, To: "receiver-session", Body: "once"}
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	q.Body = "twice"
	if _, e := s.Handle(ctx, q); e == nil {
		t.Fatal("changed request reused ID")
	}
	d, _, _ := s.B.Data(ctx)
	if len(d.Messages) != 1 {
		t.Fatal("duplicate admission")
	}
}
func TestIncomingPeerHeldUntilOperatorRelease(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "windows-session", "code", "idle")
	k := store.Random() + store.Random()
	p := broker.PrivatePeer{Machine: "test-wsl", Key: k, Mode: "passive", Path: "/test/herd-msg", Target: "test-only"}
	if e := s.B.InstallPeer(ctx, p, nil, ""); e != nil {
		t.Fatal(e)
	}
	now := time.Now().UTC()
	message := store.Message{ID: broker.NewID(now), Origin: "test-wsl", Sender: "test-wsl-sender", SenderID: "windows-session", Address: "windows-session@windows-receiver", Recipient: "windows-session", Destination: "windows-receiver", Body: "held test", Created: now}
	r, e := s.B.PeerCall(ctx, "accept", broker.PeerRequest{Protocol: 1, Machine: "test-wsl", Key: k, Message: &message})
	if e != nil {
		t.Fatal(e)
	}
	if r.Proof == nil || !r.Proof.Committed {
		t.Fatalf("not committed: %#v", r.Proof)
	}
	s.B.Dispatch(ctx, "windows-session")
	d, _, _ := s.B.Data(ctx)
	m, _ := d.Find(message.ID)
	if m.State != states.Held || len(m.Attempts) != 0 {
		t.Fatalf("incoming mail escaped hold: %s", m.State)
	}
	if v, e := s.Handle(ctx, wire.Request{Verb: "read", Binding: key, ID: message.ID}); e == nil || v != nil {
		t.Fatal("unreleased incoming mail was readable")
	}
	if _, e = s.Handle(ctx, wire.Request{Verb: "release", Binding: key, ID: message.ID}); e == nil {
		t.Fatal("agent released mail")
	}
	if e = s.B.Release(ctx, message.ID, broker.Caller{ID: "operator"}); e != nil {
		t.Fatal(e)
	}
	s.B.Dispatch(ctx, "windows-session")
	if next(t, s, key) == nil {
		t.Fatal("released mail not offered")
	}
	if _, e := s.Handle(ctx, wire.Request{Verb: "read", Binding: key, ID: message.ID}); e != nil {
		t.Fatal("released and admitted mail was unreadable", e)
	}
}

func TestReadPreservesOutgoingStatusDuringOperatorHold(t *testing.T) {
	s, sender := setup(t)
	receiver := strings.Repeat("b", 64)
	bind(t, s, sender, "sender", "desktop", "idle")
	bind(t, s, receiver, "receiver", "desktop", "idle")
	id := broker.NewID(time.Now())
	if _, err := s.Handle(ctx, wire.Request{Verb: "send", Binding: sender, ID: id, To: "receiver", Body: "test"}); err != nil {
		t.Fatal(err)
	}
	if next(t, s, receiver) == nil {
		t.Fatal("no incoming offer")
	}
	if _, err := s.B.Kill(ctx, true, broker.Caller{ID: "operator"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(ctx, wire.Request{Verb: "read", Binding: sender, ID: id}); err != nil {
		t.Fatal("outgoing status was hidden", err)
	}
	if v, err := s.Handle(ctx, wire.Request{Verb: "read", Binding: receiver, ID: id}); err == nil || v != nil {
		t.Fatal("operator hold allowed incoming retrieval")
	}
	if _, err := s.B.Kill(ctx, false, broker.Caller{ID: "operator"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Handle(ctx, wire.Request{Verb: "read", Binding: receiver, ID: id}); err != nil {
		t.Fatal("authorized incoming retrieval failed", err)
	}
}

func TestJournalFollowsBrokerRetentionAndPreservesRecovery(t *testing.T) {
	home := t.TempDir()
	s, err := New(home)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { s.B.Close() }()
	key := strings.Repeat("a", 64)
	bind(t, s, key, "desktop", "desktop", "idle")
	old := send(t, s, "desktop")
	first := next(t, s, key)
	if first == nil {
		t.Fatal("no first offer")
	}
	if _, err := s.Handle(ctx, wire.Request{Verb: "acknowledge", Binding: key, Attempt: first.Attempt}); err != nil {
		t.Fatal(err)
	}
	send(t, s, "desktop")
	pending := next(t, s, key)
	if pending == nil {
		t.Fatal("no pending offer")
	}
	if err := s.B.Store.Update(ctx, func(d *store.Data) error {
		m, err := d.Find(old.ID)
		if err != nil {
			return err
		}
		m.TerminalAt = time.Now().Add(-8 * 24 * time.Hour)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if err := s.B.Sweep(ctx); err != nil {
		t.Fatal(err)
	}
	s.home = filepath.Join(home, "missing-journal-directory")
	if _, err := s.Handle(ctx, wire.Request{Verb: "current", Binding: key}); err == nil {
		t.Fatal("journal cleanup failure was hidden")
	}
	s.home = home
	if _, err := s.Handle(ctx, wire.Request{Verb: "current", Binding: key}); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(home, "windows-delivery.json"))
	if err != nil {
		t.Fatal(err)
	}
	var saved journal
	if err := json.Unmarshal(raw, &saved); err != nil {
		t.Fatal(err)
	}
	if _, ok := saved.Issued[first.Attempt]; ok || len(saved.Receipts) != 0 {
		t.Fatal("retired delivery history remained on disk")
	}
	if _, ok := saved.Issued[pending.Attempt]; !ok {
		t.Fatal("pending delivery history was removed")
	}
	s.B.Close()
	s, err = New(home)
	if err != nil {
		t.Fatal(err)
	}
	bind(t, s, key, "desktop", "desktop", "idle")
	if resumed := next(t, s, key); resumed == nil || resumed.Attempt != pending.Attempt {
		t.Fatal("restart lost the pending delivery", resumed)
	}
}

func TestJournalFailureDoesNotOffer(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "session", "desktop", "idle")
	send(t, s, "session")
	s.B.Dispatch(ctx, "session")
	s.home = filepath.Join(s.home, "missing")
	v, e := s.Handle(ctx, wire.Request{Verb: "inbox", Binding: key})
	if e == nil || v != nil {
		t.Fatal(fmt.Sprint("journal error must fail closed: ", v, e))
	}
}

func TestOperatorKillAfterOfferPreventsNativeWrite(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "session", "code", "idle")
	send(t, s, "session")
	s.B.Dispatch(ctx, "session")
	w := next(t, s, key)
	if w == nil {
		t.Fatal("no work")
	}
	if _, e := s.B.Kill(ctx, true, broker.Caller{ID: "operator"}); e != nil {
		t.Fatal(e)
	}
	_, e := s.Handle(ctx, wire.Request{Verb: "validate", Binding: key, Session: w.Session, Generation: w.Generation, Attempt: w.Attempt})
	if e == nil {
		t.Fatal("kill switch allowed a new native write")
	}
	if next(t, s, key) != nil {
		t.Fatal("kill switch offered work")
	}
}

func TestPublishedLifecycleRecoversWithoutNewHook(t *testing.T) {
	home := t.TempDir()
	key := strings.Repeat("a", 64)
	q := wire.Request{Verb: "bind", Binding: key, Session: "first-session", Name: "native", Mode: "code", State: "idle", Transcript: "C:\\test\\first.jsonl"}
	if e := Publish(ctx, home, q); e != nil {
		t.Fatal(e)
	}
	s, e := New(home)
	if e != nil {
		t.Fatal(e)
	}
	if _, e = s.Handle(ctx, wire.Request{Verb: "current", Binding: key}); e != nil {
		t.Fatal(e)
	}
	s.B.Close()
	// A real hook publishes the new conversation while the broker is absent.
	q.Session = "cleared-session"
	q.State = "working"
	q.Transcript = "C:\\test\\cleared.jsonl"
	if e = Publish(ctx, home, q); e != nil {
		t.Fatal(e)
	}
	s, e = New(home)
	if e != nil {
		t.Fatal(e)
	}
	defer s.B.Close()
	current, e := s.Handle(ctx, wire.Request{Verb: "current", Binding: key})
	if e != nil {
		t.Fatal(e)
	}
	raw, _ := json.Marshal(current)
	var got map[string]string
	json.Unmarshal(raw, &got)
	if got["session"] != "cleared-session" || got["state"] != "working" {
		t.Fatal(got)
	}
	if a, _ := s.SessionState(ctx, store.Session{ID: "cleared-session", Hints: map[string]string{"windows_binding": key}}); !a.Blocked {
		t.Fatal("restored working session did not hold")
	}
}
func TestDesktopHasOneActiveReceiverProcess(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "desktop", "desktop", "idle")
	second := strings.Repeat("b", 64)
	q := wire.Request{Verb: "bind", Binding: second, Session: "desktop", Name: "desktop", Mode: "desktop", State: "idle"}
	if _, e := s.Handle(ctx, q); e == nil {
		t.Fatal("concurrent receiver claimed shared mailbox")
	}
	if _, e := s.Handle(ctx, wire.Request{Verb: "disconnect", Binding: key}); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
}

func TestCodeInboxToolCannotConsumeAutomaticOffer(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "native-session", "code", "idle")
	send(t, s, "native-session")
	s.B.Dispatch(ctx, "native-session")
	if _, e := s.Handle(ctx, wire.Request{Verb: "inbox", Binding: key}); e == nil {
		t.Fatal("Code tool retrieval was allowed")
	}
	if len(s.journal.Issued) != 0 {
		t.Fatal("tool retrieval consumed the native attempt")
	}
	if next(t, s, key) == nil {
		t.Fatal("automatic native offer was lost")
	}
}

func TestDesktopReplySelectsExactSenderAndAcknowledges(t *testing.T) {
	s, key := setup(t)
	other := strings.Repeat("b", 64)
	bind(t, s, key, "sender", "desktop", "idle")
	bind(t, s, other, "receiver", "desktop", "idle")
	id := broker.NewID(time.Now())
	sent, e := s.Handle(ctx, wire.Request{Verb: "send", Binding: key, ID: id, To: "receiver", Body: "question"})
	if e != nil {
		t.Fatal(e)
	}
	_ = sent
	if e = s.B.Dispatch(ctx, "receiver"); e != nil {
		t.Fatal(e)
	}
	w := next(t, s, other)
	if w == nil {
		t.Fatal("no incoming work")
	}
	replyID := broker.NewID(time.Now())
	q := wire.Request{Verb: "reply", Binding: other, ID: replyID, Parent: id, Body: "answer"}
	if _, e = s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	if _, e = s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	d, _, _ := s.B.Data(ctx)
	reply, e := d.Find(replyID)
	if e != nil {
		t.Fatal(e)
	}
	if reply.Recipient != "sender" || reply.ParentID != id || reply.Hop != 1 {
		t.Fatal("reply lost attribution")
	}
	if len(d.Messages) != 2 {
		t.Fatal("retry duplicated a reply")
	}
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: attempt(t, s, id)}); !ok {
		t.Fatal("reply did not acknowledge retrieved Desktop mail")
	}
	if _, e = s.Handle(ctx, wire.Request{Verb: "reply", Binding: key, ID: broker.NewID(time.Now()), Parent: id, Body: "wrong receiver"}); e == nil {
		t.Fatal("sender replied as recipient")
	}
}
func TestFreshMachineInitializationAndExistingConfigPreserved(t *testing.T) {
	s, _ := setup(t)
	_, c, e := s.B.Data(ctx)
	if e != nil || c.Machine != "windows-receiver" {
		t.Fatal(c.Machine, e)
	}
	home := t.TempDir()
	raw := []byte(`{"machine":"existing-mailbox"}`)
	if e = os.WriteFile(filepath.Join(home, "config.json"), raw, 0600); e != nil {
		t.Fatal(e)
	}
	existing, e := New(home)
	if e != nil {
		t.Fatal(e)
	}
	defer existing.B.Close()
	after, _ := os.ReadFile(filepath.Join(home, "config.json"))
	if !bytes.Equal(raw, after) {
		t.Fatal("existing config changed")
	}
}

func TestReplyFailureRetainsRetryIdentityWithoutAcknowledgment(t *testing.T) {
	s, key := setup(t)
	other := strings.Repeat("b", 64)
	bind(t, s, key, "sender", "desktop", "idle")
	bind(t, s, other, "receiver", "desktop", "idle")
	incoming := broker.NewID(time.Now())
	if _, e := s.Handle(ctx, wire.Request{Verb: "send", Binding: key, ID: incoming, To: "receiver", Body: "question"}); e != nil {
		t.Fatal(e)
	}
	s.B.Dispatch(ctx, "receiver")
	if next(t, s, other) == nil {
		t.Fatal("no incoming message")
	}
	a := attempt(t, s, incoming)
	replyID := broker.NewID(time.Now())
	q := wire.Request{Verb: "reply", Binding: other, ID: replyID, Parent: incoming, Body: "answer"}
	home := s.home
	s.home = filepath.Join(home, "missing-journal-directory")
	if _, e := s.Handle(ctx, q); e == nil {
		t.Fatal("reply acknowledgment failure was hidden")
	}
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); ok {
		t.Fatal("failed acknowledgment remained visible")
	}
	s.home = home
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	d, _, _ := s.B.Data(ctx)
	if len(d.Messages) != 2 {
		t.Fatal("same-ID retry duplicated reply")
	}
	if ok, _ := s.Lookup(ctx, broker.LookupRequest{Attempt: a}); !ok {
		t.Fatal("retry did not save acknowledgment")
	}
}

func TestClosedReceiverKeepsBrokerUntilOutboundCommitted(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "desktop", "desktop", "idle")
	if _, err := s.Handle(ctx, wire.Request{Verb: "disconnect", Binding: key}); err != nil {
		t.Fatal(err)
	}
	id := broker.NewID(time.Now())
	message := &store.Message{ID: id, Origin: "windows-receiver", Recipient: "remote-session", Destination: "remote-machine", State: states.Outbox}
	if err := s.B.Store.Update(ctx, func(d *store.Data) error { d.Messages[store.Key(message.Origin, id)] = message; return nil }); err != nil {
		t.Fatal(err)
	}
	if !s.NeedsBroker(ctx) {
		t.Fatal("broker would stop with uncommitted outbound mail")
	}
	if err := s.B.Store.Update(ctx, func(d *store.Data) error { d.Messages[store.Key(message.Origin, id)].State = states.Sent; return nil }); err != nil {
		t.Fatal(err)
	}
	if s.NeedsBroker(ctx) {
		t.Fatal("inactive broker kept running after outbound commit")
	}
}

func TestNamedMailboxesStayOpenUntilUnused(t *testing.T) {
	home := t.TempDir()
	publish := func(session, name, mode, key string) string {
		if e := Publish(ctx, home, wire.Request{Verb: "bind", Binding: key, Session: session, Name: name, Mode: mode, State: "idle"}); e != nil {
			t.Fatal(e)
		}
		return key
	}
	recent := publish("windows-recent", "windows-recent", "desktop", wire.DesktopBinding("windows-recent"))
	stale := publish("windows-stale", "windows-stale", "desktop", wire.DesktopBinding("windows-stale"))
	publish("windows-desktop-jc", "windows-claude", "desktop", wire.DesktopBinding("windows-desktop-jc"))
	publish("windows-old", "windows-old", "desktop", strings.Repeat("c", 64))
	publish("conversation", "conversation", "code", strings.Repeat("d", 64))
	past := time.Now().Add(-MailboxIdle - time.Minute)
	if e := os.Chtimes(filepath.Join(home, "binding-events", stale+".json"), past, past); e != nil {
		t.Fatal(e)
	}
	if open := OpenMailboxes(home, time.Now()); len(open) != 1 || open[0] != recent {
		t.Fatal(open)
	}
	publish("windows-stale", "windows-stale", "desktop", stale)
	if open := OpenMailboxes(home, time.Now()); len(open) != 2 {
		t.Fatal("reused mailbox did not reopen", open)
	}
}

func TestRepeatedBindRestoresPrunedMailbox(t *testing.T) {
	s, _ := setup(t)
	q := wire.Request{Verb: "bind", Binding: wire.DesktopBinding("windows-a"), Session: "windows-a", Name: "windows-a", Mode: "desktop", State: "idle"}
	if e := Publish(ctx, s.home, q); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	if e := s.B.Store.Update(ctx, func(d *store.Data) error { delete(d.Sessions, "windows-a"); return nil }); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Handle(ctx, q); e != nil {
		t.Fatal(e)
	}
	if _, e := s.Handle(ctx, wire.Request{Verb: "current", Binding: q.Binding}); e != nil {
		t.Fatal(e)
	}
}

func TestUnreadDesktopMailStaysQueuedUntilChecked(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "desktop", "desktop", "idle")
	first, second := send(t, s, "desktop"), send(t, s, "desktop")
	if e := s.B.Dispatch(ctx, "desktop"); e != nil {
		t.Fatal(e)
	}
	d, _, e := s.B.Data(ctx)
	if e != nil {
		t.Fatal(e)
	}
	if m, e := d.Find(first.ID); e != nil || m.State != states.Queued {
		t.Fatalf("unread mail started its expiry clock: %v %v", m.State, e)
	}
	w := next(t, s, key)
	if w == nil || w.ID != first.ID {
		t.Fatal("first check did not return the oldest mail", w)
	}
	if again := next(t, s, key); again == nil || again.ID != first.ID {
		t.Fatal("unacknowledged mail was not offered again")
	}
	if _, e = s.Handle(ctx, wire.Request{Verb: "acknowledge", Binding: key, Attempt: w.Attempt}); e != nil {
		t.Fatal(e)
	}
	// Confirmation must not wait for the broker's lookup backoff.
	if w = next(t, s, key); w == nil || w.ID != second.ID {
		t.Fatal("next mail was delayed after acknowledgment", w)
	}
}

func TestCodeTitleChangeKeepsSession(t *testing.T) {
	s, key := setup(t)
	bind(t, s, key, "conversation", "code", "idle")
	before, _, _ := s.B.Data(ctx)
	if _, e := s.Handle(ctx, wire.Request{Verb: "name", Binding: key, Name: "New title"}); e != nil {
		t.Fatal(e)
	}
	after, _, _ := s.B.Data(ctx)
	if got := after.Sessions["conversation"]; got.Name != "New title" || got.Generation != before.Sessions["conversation"].Generation {
		t.Fatal(got)
	}
}
