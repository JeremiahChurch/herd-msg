//go:build !windows

package bridge

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/policy"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func validBinding(key string) bool {
	raw, err := hex.DecodeString(key)
	return err == nil && len(raw) == 32
}

// Publish records lifecycle events even while the dedicated broker is down.
// The next heartbeat reads the latest event rather than trusting startup env.
func Publish(ctx context.Context, home string, q wire.Request) error {
	if q.Verb != "bind" || !validBinding(q.Binding) {
		return errors.New("valid lifecycle binding required")
	}
	dir := filepath.Join(home, "binding-events")
	if err := store.PrivateDir(dir); err != nil {
		return err
	}
	path := filepath.Join(dir, q.Binding+".json")
	lock, err := policy.Lock(ctx, path+".lock")
	if err != nil {
		return err
	}
	defer policy.Unlock(lock)
	raw, err := json.Marshal(q)
	if err != nil {
		return err
	}
	if len(raw) > wire.MaxFrame {
		return errors.New("lifecycle event too large")
	}
	f, err := os.CreateTemp(dir, ".binding-*")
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
	ce := f.Close()
	if err == nil {
		err = ce
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// MailboxIdle is how long an unused named mailbox stays reachable.
const MailboxIdle = 7 * 24 * time.Hour

// OpenMailboxes lists bindings for named Desktop mailboxes used recently. Every
// use republishes the binding, so its file time records the last use.
func OpenMailboxes(home string, now time.Time) []string {
	entries, _ := os.ReadDir(filepath.Join(home, "binding-events"))
	open := []string{}
	for _, entry := range entries {
		key, ok := strings.CutSuffix(entry.Name(), ".json")
		info, err := entry.Info()
		if !ok || err != nil || now.Sub(info.ModTime()) >= MailboxIdle {
			continue
		}
		q, _, err := published(home, key)
		if err == nil && q.Mode == "desktop" && q.Name == q.Session && strings.HasPrefix(q.Session, wire.MailboxPrefix) && key == wire.DesktopBinding(q.Session) {
			open = append(open, key)
		}
	}
	return open
}
func published(home, key string) (wire.Request, string, error) {
	var q wire.Request
	if !validBinding(key) {
		return q, "", errors.New("invalid binding fingerprint")
	}
	f, err := os.Open(filepath.Join(home, "binding-events", key+".json"))
	if err != nil {
		return q, "", err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, wire.MaxFrame+1))
	if err != nil {
		return q, "", err
	}
	if len(raw) > wire.MaxFrame {
		return q, "", errors.New("lifecycle event too large")
	}
	if err = json.Unmarshal(raw, &q); err != nil {
		return q, "", err
	}
	if q.Binding != key || q.Verb != "bind" {
		return q, "", errors.New("lifecycle binding mismatch")
	}
	return q, string(raw), nil
}
