//go:build windows

package client

import (
	"context"
	"github.com/Microsoft/go-winio"
	"net"
	"strings"
)

func DialInbox(ctx context.Context, path string) (net.Conn, error) {
	if strings.HasPrefix(path, `\\.\pipe\`) {
		return winio.DialPipeContext(ctx, path)
	}
	return (&net.Dialer{}).DialContext(ctx, "unix", path)
}
