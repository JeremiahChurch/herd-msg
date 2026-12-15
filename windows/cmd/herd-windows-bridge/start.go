//go:build !windows

package main

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/policy"
	"github.com/JeremiahChurch/herd-msg/internal/store"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func bridgeReady(ctx context.Context, home string) bool {
	c, err := (&net.Dialer{Timeout: 200 * time.Millisecond}).DialContext(ctx, "unix", filepath.Join(home, "windows.sock"))
	if err != nil {
		return false
	}
	defer c.Close()
	c.SetDeadline(time.Now().Add(time.Second))
	// Older bridges require a valid fingerprint even for an unknown health verb.
	// An unregistered fingerprint proves liveness without publishing a binding.
	if json.NewEncoder(c).Encode(wire.Request{Verb: "health", Binding: strings.Repeat("0", 64)}) != nil {
		return false
	}
	var r wire.Response
	var h struct {
		Ready    bool `json:"ready"`
		Protocol int  `json:"protocol"`
	}
	if json.NewDecoder(c).Decode(&r) != nil {
		return false
	}
	if r.Error == "no current SessionStart binding; launch the plugin and start a conversation" {
		// The legacy client protocol is unchanged. The receiver's subsequent bind
		// still validates ownership before exposing any tools.
		return true
	}
	return r.Error == "" && json.Unmarshal(r.Data, &h) == nil && h.Ready && h.Protocol == 1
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
	if bridgeReady(ctx, home) {
		return nil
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
		if bridgeReady(ctx, home) {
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
