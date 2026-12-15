package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"time"

	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

type Bridge struct{ WSL, Distribution, Executable, Home, Binding string }

func (b Bridge) Call(ctx context.Context, q wire.Request) (json.RawMessage, error) {
	q.Binding = b.Binding
	raw, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.WSL, "--distribution", b.Distribution, "--exec", b.Executable, "rpc", "--home", b.Home)
	if q.Verb == "poll" {
		// Keep stdin open so the WSL side stops waiting as soon as this process ends.
		stdin, err := cmd.StdinPipe()
		if err != nil {
			return nil, err
		}
		defer stdin.Close()
		if _, err = stdin.Write(append(raw, '\n')); err != nil {
			return nil, err
		}
	} else {
		cmd.Stdin = bytes.NewReader(append(raw, '\n'))
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
		if lines := strings.Split(strings.TrimSpace(stderr.String()), "\n"); lines[len(lines)-1] != "" {
			return nil, fmt.Errorf("WSL bridge failed: %s", strings.TrimSpace(lines[len(lines)-1]))
		}
		return nil, fmt.Errorf("WSL bridge failed (%v); start the dedicated bridge and verify --distro, --bridge and --home", err)
	}
	var response wire.Response
	if err = json.Unmarshal(output, &response); err != nil {
		return nil, errors.New("invalid WSL bridge response")
	}
	if response.Error != "" {
		return nil, errors.New(response.Error)
	}
	return response.Data, nil
}
