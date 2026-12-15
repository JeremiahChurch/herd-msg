//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/policy"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

// bridgeReady reports whether a bridge answers on the socket, and its version.
// Bridges before 0.3.1 do not report one; they return "".
func bridgeReady(ctx context.Context, home string) (bool, string) {
	c, err := (&net.Dialer{Timeout: 200 * time.Millisecond}).DialContext(ctx, "unix", filepath.Join(home, "windows.sock"))
	if err != nil {
		return false, ""
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	// Older bridges require a valid fingerprint even for an unknown health verb.
	// An unregistered fingerprint proves liveness without publishing a binding.
	if json.NewEncoder(c).Encode(wire.Request{Verb: "health", Binding: strings.Repeat("0", 64)}) != nil {
		return false, ""
	}
	var r wire.Response
	var h struct {
		Ready    bool   `json:"ready"`
		Protocol int    `json:"protocol"`
		Version  string `json:"version"`
	}
	if json.NewDecoder(c).Decode(&r) != nil {
		return false, ""
	}
	if r.Error == "no current SessionStart binding; launch the plugin and start a conversation" {
		// The legacy client protocol is unchanged. The receiver's subsequent bind
		// still validates ownership before exposing any tools.
		return true, ""
	}
	if r.Error == "" && json.Unmarshal(r.Data, &h) == nil && h.Ready && h.Protocol == 1 {
		return true, h.Version
	}
	return false, ""
}

// older reports whether a running bridge predates this one. A bridge that
// reports no version predates 0.3.1. A version that cannot be read is never
// treated as older, so an unknown bridge is not stopped.
func older(running, mine string) bool {
	if running == "" {
		return true
	}
	a, ok1 := versionParts(running)
	b, ok2 := versionParts(mine)
	if !ok1 || !ok2 {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return a[i] < b[i]
		}
	}
	return false
}

func versionParts(v string) ([3]int, bool) {
	var out [3]int
	parts := strings.Split(v, ".")
	if len(parts) != 3 {
		return out, false
	}
	for i, p := range parts {
		n, err := strconv.Atoi(p)
		if err != nil || n < 0 {
			return out, false
		}
		out[i] = n
	}
	return out, true
}

// retire stops an older bridge serving this home, so a newer one can start.
// Without this, newer receivers keep the old bridge alive with heartbeats and
// it never idles out while Claude is open. It sends SIGTERM, which drains mail
// the same way an idle exit does, and only to the process that owns this
// home's socket and runs as this home's broker.
func retire(ctx context.Context, home string) error {
	pid, err := socketOwner(ctx, filepath.Join(home, "windows.sock"))
	if err != nil {
		return err
	}
	if !brokerFor(pid, home) {
		return fmt.Errorf("process %d owns the bridge socket but is not this home's broker", pid)
	}
	if err = syscall.Kill(pid, syscall.SIGTERM); err != nil {
		return err
	}
	deadline := time.Now().Add(15 * time.Second)
	for syscall.Kill(pid, 0) == nil {
		if time.Now().After(deadline) {
			return fmt.Errorf("older bridge %d did not exit", pid)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return nil
}

// brokerFor checks the command line, so a reused PID is never signalled.
func brokerFor(pid int, home string) bool {
	raw, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
	if err != nil {
		return false
	}
	args := strings.Split(strings.TrimRight(string(raw), "\x00"), "\x00")
	broker := false
	for i, a := range args {
		if a == "broker" && i == 1 {
			broker = true
		}
		if a == "--home" && i+1 < len(args) && filepath.Clean(args[i+1]) == filepath.Clean(home) && broker {
			return true
		}
	}
	return false
}

// startBridge starts only this dedicated application broker. Existing listeners
// are reused. The child exits itself when neither receivers nor pending outbound mail need it.
func startBridge(ctx context.Context, home string) error {
	if err := store.PrivateDir(home); err != nil {
		return err
	}
	lock, err := policy.Lock(ctx, filepath.Join(home, "startup.lock"))
	if err != nil {
		return err
	}
	defer policy.Unlock(lock)
	if ready, version := bridgeReady(ctx, home); ready {
		if !older(version, wire.Version) {
			return nil
		}
		if err = retire(ctx, home); err != nil {
			return fmt.Errorf("replace older bridge: %w", err)
		}
	}
	binary, err := os.Executable()
	if err != nil {
		return err
	}
	log, err := os.OpenFile(filepath.Join(home, "bridge.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd := exec.Command(binary, "broker", "--home", home, "--idle-timeout", "20s")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
	cmd.Stdout = log
	cmd.Stderr = log
	if err = cmd.Start(); err != nil {
		return err
	}
	defer cmd.Process.Release()
	timer := time.NewTicker(100 * time.Millisecond)
	defer timer.Stop()
	deadline := time.NewTimer(8 * time.Second)
	defer deadline.Stop()
	for {
		if ready, _ := bridgeReady(ctx, home); ready {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-deadline.C:
			return errors.New("dedicated bridge did not start; inspect bridge.log in its mailbox home")
		case <-timer.C:
		}
	}
}
