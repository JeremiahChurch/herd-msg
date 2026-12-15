//go:build !windows && !linux

package main

import (
	"context"
	"errors"
)

func socketOwner(context.Context, string) (int, error) {
	return 0, errors.New("replacing an older bridge needs Linux")
}
