package client

import (
	"context"
	"errors"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// Prepare resolves only a bundled binary path supplied by the extension manifest.
func (b *Bridge) Prepare(ctx context.Context, windowsBinary string) error {
	if b.Executable != "" {
		return nil
	}
	if windowsBinary == "" {
		return errors.New("--bridge or --bridge-windows is required")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	raw, err := exec.CommandContext(ctx, b.WSL, "--distribution", b.Distribution, "--exec", "wslpath", "-u", filepath.Clean(windowsBinary)).Output()
	if err != nil {
		return errors.New("cannot resolve the bundled WSL bridge; verify that the selected WSL distribution is available")
	}
	b.Executable = strings.TrimSpace(string(raw))
	if !strings.HasPrefix(b.Executable, "/") {
		return errors.New("WSL returned an invalid bundled bridge path")
	}
	return nil
}
func (b Bridge) Start(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.WSL, "--distribution", b.Distribution, "--exec", b.Executable, "start", "--home", b.Home)
	if err := cmd.Run(); err != nil {
		return errors.New("dedicated bridge startup failed; check the WSL distribution and mailbox home")
	}
	return nil
}
