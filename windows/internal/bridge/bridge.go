//go:build !windows

package bridge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/broker"
	"github.com/JeremiahChurch/herd-msg/internal/policy"
	"github.com/JeremiahChurch/herd-msg/internal/states"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

type binding struct {
	Session, Mode, State, Transcript string
	Seen                             time.Time
}
type issued struct {
	Session, Generation string
	Desktop             bool
}
type journal struct {
	Issued   map[string]issued
	Receipts map[string]json.RawMessage
}
type Service struct {
	B         *broker.Broker
	mu        sync.Mutex
	bindings  map[string]binding
	published map[string]string
	journal   journal
	home      string
	checking  string // mailbox whose receiver is asking for mail now; guarded by mu
}

func New(home string) (*Service, error) {
	s := &Service{home: home, bindings: map[string]binding{}, published: map[string]string{}, journal: journal{map[string]issued{}, map[string]json.RawMessage{}}}
	if err := store.PrivateDir(home); err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(filepath.Join(home, "windows-delivery.json"))
	if err == nil {
		if err = json.Unmarshal(raw, &s.journal); err != nil {
			return nil, errors.New("invalid delivery journal; restore it before starting")
		}
		if s.journal.Issued == nil || s.journal.Receipts == nil {
			return nil, errors.New("incomplete delivery journal")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	if err = initialConfig(home); err != nil {
		return nil, err
	}
	b, err := broker.New(home, filepath.Join(home, "config.json"), map[string]broker.Driver{"claude": s})
	if err != nil {
		return nil, err
	}
	s.B = b
	return s, nil
}
func (s *Service) save() error {
	raw, err := json.Marshal(s.journal)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(s.home, ".delivery-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if err = f.Chmod(0600); err == nil {
		_, err = f.Write(raw)
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(s.home, "windows-delivery.json")); err != nil {
		return err
	}
	d, err := os.Open(s.home)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Keep delivery proof for every retained attempt, including uncertain work.
// Once broker retention removes an attempt, its journal entry is no longer used.
func (s *Service) pruneJournal(data *store.Data) error {
	retained := map[string]bool{}
	for _, m := range data.Messages {
		for _, a := range m.Attempts {
			retained[a.ID] = true
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	previous := journal{map[string]issued{}, map[string]json.RawMessage{}}
	changed := false
	for id, value := range s.journal.Issued {
		if !retained[id] {
			previous.Issued[id] = value
			delete(s.journal.Issued, id)
			changed = true
		}
	}
	for id, value := range s.journal.Receipts {
		if !retained[id] {
			previous.Receipts[id] = value
			delete(s.journal.Receipts, id)
			changed = true
		}
	}
	if changed {
		if err := s.save(); err != nil {
			for id, value := range previous.Issued {
				s.journal.Issued[id] = value
			}
			for id, value := range previous.Receipts {
				s.journal.Receipts[id] = value
			}
			return err
		}
	}
	return nil
}

func (s *Service) Probe(context.Context) error { return nil }
func (s *Service) SessionState(_ context.Context, session store.Session) (broker.Availability, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	b, ok := s.bindings[session.Hints["windows_binding"]]
	if !ok || b.Session != session.ID || time.Since(b.Seen) > 15*time.Second {
		return broker.Availability{State: "offline", Reason: "Windows receiver heartbeat missing"}, nil
	}
	// Offering mail starts the broker's one-hour confirmation window, and closing
	// the client ends it at once. Keep mail queued until its receiver asks for it.
	if b.State == "idle" && s.checking != session.ID {
		reason := "waiting for the session's receiver"
		if b.Mode == "desktop" {
			reason = "waiting for a Desktop chat to check this mailbox"
		}
		return broker.Availability{State: "live", Blocked: true, Reason: reason}, nil
	}
	return broker.Availability{State: "live", Blocked: b.State != "idle", Reason: b.State}, nil
}
func (s *Service) Inject(_ context.Context, _ store.Session, _ string, _ string) (broker.Result, error) {
	return broker.Result{Outcome: broker.Unconfirmed}, nil
}
func (s *Service) Lookup(_ context.Context, r broker.LookupRequest) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	issue, ok := s.journal.Issued[r.Attempt.ID]
	if !ok || issue.Session != r.Attempt.Session.ID {
		return false, nil
	}
	proof := s.journal.Receipts[r.Attempt.ID]
	if issue.Desktop {
		return string(proof) == `"desktop acknowledged retrieval"`, nil
	}
	return wire.PeerRecord(proof, r.Attempt.Session.ID, r.Attempt.Envelope), nil
}
func (s *Service) bind(ctx context.Context, q wire.Request) (any, error) {
	if !validBinding(q.Binding) {
		return nil, errors.New("binding must be a SHA-256 fingerprint")
	}
	if err := policy.Identity(q.Session); err != nil {
		return nil, err
	}
	if err := policy.Identity(q.Name); err != nil {
		return nil, err
	}
	if q.Mode != "code" && q.Mode != "desktop" {
		return nil, errors.New("unknown client mode")
	}
	if q.State != "idle" && q.State != "working" && q.State != "blocked" {
		return nil, errors.New("unknown client state")
	}
	s.mu.Lock()
	old := s.bindings[q.Binding]
	s.mu.Unlock()
	data, _, err := s.B.Data(ctx)
	if err != nil {
		return nil, err
	}
	prior, exists := data.Sessions[q.Session]
	if exists && prior.Hints["windows_binding"] != q.Binding {
		s.mu.Lock()
		owner, alive := s.bindings[prior.Hints["windows_binding"]]
		s.mu.Unlock()
		if alive && time.Since(owner.Seen) < 15*time.Second {
			return nil, errors.New("another Windows receiver owns this conversation")
		}
	}
	session := store.Session{ID: q.Session, Name: q.Name, Harness: "claude", State: "live", Hints: map[string]string{"windows_binding": q.Binding, "windows_mode": q.Mode}}
	if old.Session != "" && old.Session != q.Session {
		err = s.B.Rebind(ctx, old.Session, session)
	} else if !exists || prior.Hints["windows_binding"] != q.Binding || prior.Generation == "" {
		err = s.B.Register(ctx, session)
	}
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.bindings[q.Binding] = binding{Session: q.Session, Mode: q.Mode, State: q.State, Transcript: q.Transcript, Seen: time.Now()}
	s.mu.Unlock()
	s.B.WakeDiscovery()
	return map[string]string{"session": q.Session}, nil
}

// admit offers the oldest queued mail to the receiver that is asking for it.
func (s *Service) admit(ctx context.Context, session string) error {
	s.mu.Lock()
	s.checking = session
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		s.checking = ""
		s.mu.Unlock()
	}()
	deadline := time.Now().Add(time.Second)
	for tries := 0; ; tries++ {
		data, _, err := s.B.Data(ctx)
		if err != nil {
			return err
		}
		queued, moving := false, false
		for _, m := range data.Messages {
			if m.Recipient != session {
				continue
			}
			if m.State == states.Indeterminate {
				return nil
			}
			queued = queued || m.State == states.Queued
			moving = moving || m.State == states.Claimed || m.State == states.Injecting
		}
		// Requests are serialized, so do not linger over mail that policy is holding.
		if (!queued && !moving) || (!moving && tries >= 3) || time.Now().After(deadline) {
			return nil
		}
		if state := data.Sessions[session].State; state != "live" {
			err = s.B.RefreshAvailability(ctx)
		}
		if err == nil {
			err = s.B.Dispatch(ctx, session)
		}
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(20 * time.Millisecond):
		}
	}
}

// confirm settles proven mail now. Otherwise the broker's lookup
// backoff delays the next message. If this fails, that lookup still settles it.
func (s *Service) confirm(ctx context.Context, attempts ...store.Attempt) {
	for _, a := range attempts {
		_ = s.B.Finish(ctx, a, broker.Result{Outcome: broker.Accepted}, nil)
	}
}

// Handle exposes client operations only. Link grants and release remain operator operations.
// Requests are serialized separately by the server; never hold mu while calling broker code.
func (s *Service) Handle(ctx context.Context, q wire.Request) (any, error) {
	if q.Verb == "health" {
		_, c, err := s.B.Data(ctx)
		return map[string]any{"ready": err == nil, "protocol": 1, "machine": c.Machine, "version": wire.Version}, err
	}
	event, digest, eventErr := published(s.home, q.Binding)
	if eventErr != nil && !errors.Is(eventErr, os.ErrNotExist) {
		return nil, eventErr
	}
	if eventErr == nil {
		s.mu.Lock()
		applied := s.published[q.Binding]
		s.mu.Unlock()
		// A repeated bind also restores a session the broker has since pruned.
		if digest != applied || q.Verb == "bind" {
			if _, err := s.bind(ctx, event); err != nil {
				return nil, err
			}
			s.mu.Lock()
			s.published[q.Binding] = digest
			s.mu.Unlock()
		}
		if q.Verb == "bind" {
			return map[string]string{"session": event.Session}, nil
		}
	}
	if q.Verb == "bind" {
		return s.bind(ctx, q)
	}
	s.mu.Lock()
	bound, ok := s.bindings[q.Binding]
	if ok {
		bound.Seen = time.Now()
		s.bindings[q.Binding] = bound
	}
	s.mu.Unlock()
	if !ok {
		return nil, errors.New("no current SessionStart binding; launch the plugin and start a conversation")
	}
	data, config, err := s.B.Data(ctx)
	if err != nil {
		return nil, err
	}
	if err := s.pruneJournal(data); err != nil {
		return nil, err
	}
	session := data.Sessions[bound.Session]
	if session.Hints["windows_binding"] != q.Binding || session.Generation == "" {
		return nil, errors.New("receiver binding was replaced or cleared")
	}
	caller := broker.Caller{ID: bound.Session, Harness: "claude"}
	switch q.Verb {
	case "disconnect":
		s.mu.Lock()
		bound.Seen = time.Time{}
		bound.State = "blocked"
		s.bindings[q.Binding] = bound
		s.mu.Unlock()
		return map[string]bool{"disconnected": true}, nil
	case "current":
		pending, held := 0, 0
		for _, m := range data.Messages {
			if m.Recipient == bound.Session && !states.Terminal(m.State) {
				pending++
				if m.State == states.Held {
					held++
				}
			}
		}
		return map[string]string{"session": bound.Session, "name": session.Name, "state": bound.State, "generation": session.Generation, "transcript": bound.Transcript, "machine": config.Machine, "address": bound.Session + "@" + config.Machine, "pending": fmt.Sprint(pending), "held": fmt.Sprint(held), "linked_peers": fmt.Sprint(len(data.Links)), "bridge_version": wire.Version, "killed": fmt.Sprint(config.Killed)}, nil
	case "name":
		// A title changes during a conversation; its identity and mail do not.
		if err := policy.Identity(q.Name); err != nil {
			return nil, err
		}
		if bound.Mode != "code" {
			return nil, errors.New("only a Claude Code session follows its title")
		}
		return map[string]string{"name": q.Name}, s.B.Store.Update(ctx, func(d *store.Data) error {
			current := d.Sessions[bound.Session]
			if current.Generation == session.Generation {
				current.Name = q.Name
				d.Sessions[bound.Session] = current
			}
			return nil
		})
	case "peers":
		type peer struct{ ID, Name, Machine, State, Harness string }
		peers := []peer{}
		for _, p := range data.Sessions {
			peers = append(peers, peer{p.ID, p.Name, p.Machine, p.State, p.Harness})
		}
		for machine, link := range data.Links {
			for _, p := range link.Sessions {
				peers = append(peers, peer{p.ID, p.Name, machine, p.State, p.Harness})
			}
		}
		sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })
		return peers, nil
	case "send", "reply":
		if q.Verb == "reply" {
			parent, err := data.Find(q.Parent)
			if err != nil {
				return nil, err
			}
			if parent.Recipient != bound.Session || parent.Destination != config.Machine || parent.SenderID == "operator" {
				return nil, errors.New("only this mailbox can reply to an agent message addressed to it")
			}
			q.To = parent.SenderID + "@" + parent.Origin
		}
		created, err := broker.CreatedFromID(q.ID)
		if err != nil {
			return nil, errors.New("send requires a stable timestamped message ID")
		}
		receipt, err := s.B.Send(ctx, broker.SendRequest{ID: q.ID, Created: created, To: q.To, Body: q.Body, ParentID: q.Parent}, caller)
		if err != nil {
			return nil, err
		}
		if q.Verb == "reply" && bound.Mode == "desktop" {
			parent, _ := data.Find(q.Parent)
			s.mu.Lock()
			previous := map[string]json.RawMessage{}
			answered := []store.Attempt{}
			for _, a := range parent.Attempts {
				issue, ok := s.journal.Issued[a.ID]
				if ok && issue.Desktop && issue.Session == bound.Session {
					previous[a.ID] = s.journal.Receipts[a.ID]
					answered = append(answered, a)
					s.journal.Receipts[a.ID] = json.RawMessage(`"desktop acknowledged retrieval"`)
				}
			}
			err = s.save()
			if err != nil {
				for id, proof := range previous {
					if len(proof) == 0 {
						delete(s.journal.Receipts, id)
					} else {
						s.journal.Receipts[id] = proof
					}
				}
			}
			s.mu.Unlock()
			if err != nil {
				return nil, errors.New("reply accepted but retrieval acknowledgment was not saved; retry the same request ID")
			}
			s.confirm(ctx, answered...)
		}
		return receipt, nil
	case "read":
		m, err := data.Find(q.ID)
		if err != nil {
			return nil, err
		}
		outgoing := m.Origin == config.Machine && m.SenderID == bound.Session
		incoming := m.Destination == config.Machine && m.Recipient == bound.Session
		if !incoming && !outgoing {
			return nil, errors.New("message does not belong to this conversation")
		}
		if !outgoing && m.State != states.Injected && !deliverable(m, config, time.Now()) {
			return nil, errors.New("incoming message is not available for retrieval")
		}
		return m, nil
	case "next", "inbox":
		if q.Verb == "inbox" && bound.Mode != "desktop" {
			return nil, errors.New("explicit inbox retrieval is Desktop only; Code receives through its native inbox")
		}
		if config.Killed || config.OptOut[bound.Session] {
			return map[string]any{"work": nil, "reason": "operator delivery hold"}, nil
		}
		if bound.State != "idle" {
			return map[string]any{"work": nil, "reason": bound.State}, nil
		}
		if q.Verb == "next" && bound.Mode != "code" {
			return nil, errors.New("Desktop has no automatic inbox channel")
		}
		if err = s.admit(ctx, bound.Session); err == nil {
			data, config, err = s.B.Data(ctx)
		}
		if err != nil {
			return nil, err
		}
		session = data.Sessions[bound.Session]
		messages := []*store.Message{}
		for _, m := range data.Messages {
			if m.Recipient == bound.Session && deliverable(m, config, time.Now()) {
				messages = append(messages, m)
			}
		}
		sort.Slice(messages, func(i, j int) bool { return messages[i].Sequence < messages[j].Sequence })
		for _, m := range messages {
			for _, a := range m.Attempts {
				if a.Session.Generation != session.Generation && bound.Mode != "desktop" {
					continue
				}
				s.mu.Lock()
				_, wasIssued := s.journal.Issued[a.ID]
				if wasIssued {
					issue := s.journal.Issued[a.ID]
					unacknowledged := issue.Desktop && len(s.journal.Receipts[a.ID]) == 0
					s.mu.Unlock()
					if unacknowledged {
						return map[string]any{"work": wire.Work{Session: bound.Session, Generation: session.Generation, Attempt: a.ID, ID: m.ID, Envelope: a.Envelope}}, nil
					}
					continue
				}
				s.journal.Issued[a.ID] = issued{Session: bound.Session, Generation: session.Generation, Desktop: bound.Mode == "desktop"}
				err = s.save()
				if err != nil {
					delete(s.journal.Issued, a.ID)
				}
				s.mu.Unlock()
				if err != nil {
					return nil, err
				}
				return map[string]any{"work": wire.Work{Session: bound.Session, Generation: session.Generation, Attempt: a.ID, ID: m.ID, Envelope: a.Envelope}}, nil
			}
		}
		return map[string]any{"work": nil}, nil
	case "pending":
		work := []wire.Work{}
		s.mu.Lock()
		defer s.mu.Unlock()
		for _, m := range data.Messages {
			if m.Recipient != bound.Session || states.Terminal(m.State) {
				continue
			}
			for _, a := range m.Attempts {
				issue, ok := s.journal.Issued[a.ID]
				if ok && !issue.Desktop && len(s.journal.Receipts[a.ID]) == 0 {
					work = append(work, wire.Work{Session: a.Session.ID, Generation: a.Session.Generation, Attempt: a.ID, ID: m.ID, Envelope: a.Envelope})
				}
			}
		}
		return work, nil
	case "validate":
		eligible := false
		for _, m := range data.Messages {
			if m.Recipient != bound.Session || !deliverable(m, config, time.Now()) {
				continue
			}
			for _, a := range m.Attempts {
				if a.ID == q.Attempt {
					eligible = true
				}
			}
		}
		if !eligible {
			return nil, errors.New("attempt expired, revoked or held by operator")
		}
		if q.Session != bound.Session || q.Generation != session.Generation || bound.State != "idle" {
			return nil, errors.New("conversation changed or is busy; input must stay uncertain")
		}
		s.mu.Lock()
		issue, ok := s.journal.Issued[q.Attempt]
		s.mu.Unlock()
		if !ok || issue.Session != bound.Session || issue.Generation != q.Generation {
			return nil, errors.New("attempt was not issued to this receiver")
		}
		return map[string]bool{"valid": true}, nil
	case "receipt", "acknowledge":
		s.mu.Lock()
		issue, ok := s.journal.Issued[q.Attempt]
		s.mu.Unlock()
		if !ok || issue.Session != bound.Session {
			return nil, errors.New("attempt belongs to another conversation")
		}
		var attempt *store.Attempt
		for _, m := range data.Messages {
			for i := range m.Attempts {
				a := m.Attempts[i]
				if a.ID == q.Attempt {
					attempt = &a
				}
			}
		}
		if attempt == nil {
			return nil, errors.New("attempt expired")
		}
		var proof json.RawMessage
		if issue.Desktop && q.Verb == "acknowledge" {
			proof = json.RawMessage(`"desktop acknowledged retrieval"`)
		} else if !issue.Desktop && q.Verb == "receipt" && wire.PeerRecord(q.Record, issue.Session, attempt.Envelope) {
			proof = q.Record
		} else {
			return nil, errors.New("native peer transcript proof required; Desktop must acknowledge retrieval")
		}
		s.mu.Lock()
		s.journal.Receipts[q.Attempt] = proof
		err = s.save()
		if err != nil {
			delete(s.journal.Receipts, q.Attempt)
		}
		s.mu.Unlock()
		if err == nil {
			s.confirm(ctx, *attempt)
		}
		return map[string]bool{"recorded": err == nil}, err
	default:
		return nil, fmt.Errorf("unsupported client operation %q", q.Verb)
	}
}

func deliverable(m *store.Message, c policy.Config, now time.Time) bool {
	if c.Killed || c.OptOut[m.Recipient] || (m.State != states.Injecting && m.State != states.Indeterminate) || (!m.Expires.IsZero() && !now.Before(m.Expires)) {
		return false
	}
	if m.Origin != c.Machine {
		grant, linked := c.Links[m.Origin]
		if !linked || (!grant.AutoRun && !m.Released) {
			return false
		}
	}
	return true
}

func (s *Service) ActiveConsumers() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := 0
	for _, b := range s.bindings {
		if !b.Seen.IsZero() && time.Since(b.Seen) < 15*time.Second {
			n++
		}
	}
	return n
}

func initialConfig(home string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	path := filepath.Join(home, "config.json")
	lock, err := policy.Lock(ctx, path+".lock")
	if err != nil {
		return err
	}
	defer policy.Unlock(lock)
	if _, err = os.Stat(path); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if _, err = os.Stat(filepath.Join(home, "mailbox.db")); err == nil {
		return nil
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	c := policy.Defaults()
	c.Machine = "windows-receiver"
	return policy.Write(path, c, nil)
}

// Uncommitted outbound mail must keep transferring after the Desktop closes.
func (s *Service) NeedsBroker(ctx context.Context) bool {
	if s.ActiveConsumers() > 0 {
		return true
	}
	data, _, err := s.B.Data(ctx)
	if err != nil {
		return true
	}
	for _, m := range data.Messages {
		if m.State == states.Outbox {
			return true
		}
	}
	return false
}
