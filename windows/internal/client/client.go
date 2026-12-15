package client

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"time"

	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

type Bridge struct{ WSL, Distribution, Executable, Home, Binding string }

func Fingerprint(socket, token string) string {
	sum := sha256.Sum256([]byte(socket + "\x00" + token))
	return hex.EncodeToString(sum[:])
}
func (b Bridge) Call(ctx context.Context, q wire.Request) (json.RawMessage, error) {
	q.Binding = b.Binding
	raw, err := json.Marshal(q)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, b.WSL, "--distribution", b.Distribution, "--exec", b.Executable, "rpc", "--home", b.Home)
	cmd.Stdin = bytes.NewReader(append(raw, '\n'))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	output, err := cmd.Output()
	if err != nil {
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
