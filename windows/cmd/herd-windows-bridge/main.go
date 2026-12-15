//go:build !windows

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/broker"
	"github.com/JeremiahChurch/herd-msg/internal/transport"
	"github.com/JeremiahChurch/herd-msg/windows/internal/bridge"
	"github.com/JeremiahChurch/herd-msg/windows/internal/wire"
)

func run() error {
	if len(os.Args) < 2 {
		return errors.New("use broker or rpc; --home must point to a dedicated receiver home")
	}
	verb := os.Args[1]
	fs := flag.NewFlagSet(verb, flag.ContinueOnError)
	home := fs.String("home", os.Getenv("HERD_MSG_HOME"), "dedicated sidecar home")
	idleTimeout := fs.Duration("idle-timeout", 0, "exit an owned application broker after this idle interval")
	if err := fs.Parse(os.Args[2:]); err != nil {
		return err
	}
	// Claude Code on Windows runs hooks through Git Bash, which rewrites arguments
	// that start with "/" into Windows paths. The plugin passes "~/" instead.
	if rest, ok := strings.CutPrefix(*home, "~/"); ok {
		*home = filepath.Join(os.Getenv("HOME"), rest)
	}
	if *home == "" || !filepath.IsAbs(*home) {
		return errors.New("an absolute dedicated --home is required")
	}
	// Deliberately never fall back to the installed mailbox.
	installed := filepath.Join(os.Getenv("HOME"), ".local/share/herd-msg")
	clean, err := filepath.Abs(*home)
	if err != nil {
		return err
	}
	if resolved, e := filepath.EvalSymlinks(clean); e == nil {
		clean = resolved
	}
	if clean == installed {
		return errors.New("the installed herd-msg home is forbidden")
	}
	*home = clean
	os.Setenv("HERD_MSG_HOME", *home)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if verb == "start" {
		return startBridge(ctx, *home)
	}
	if verb == "rpc" {
		scan := bufio.NewScanner(os.Stdin)
		scan.Buffer(make([]byte, 4096), wire.MaxFrame)
		if !scan.Scan() {
			return errors.New("one JSON client request required")
		}
		var q wire.Request
		if err = json.Unmarshal(scan.Bytes(), &q); err != nil {
			return err
		}
		if q.Verb == "bind" {
			if err = bridge.Publish(ctx, *home, q); err != nil {
				return err
			}
		}
		if q.Verb == "poll" {
			// The receiver holds stdin open for the whole wait. EOF means it exited.
			waiting, gone := context.WithCancel(ctx)
			defer gone()
			ctx = waiting
			go func() {
				for scan.Scan() {
				}
				gone()
			}()
		}
		r, e := receiverRPC(ctx, *home, q)
		if e != nil {
			var dial *net.OpError
			if q.Verb == "bind" && errors.As(e, &dial) && dial.Op == "dial" {
				return json.NewEncoder(os.Stdout).Encode(wire.Reply(map[string]bool{"published": true}, nil))
			}
			return e
		}
		return json.NewEncoder(os.Stdout).Encode(r)
	}
	if verb != "broker" {
		return transport.Endpoint(ctx, *home, verb, os.Stdin, os.Stdout, broker.Caller{ID: "operator"})
	}
	svc, err := bridge.New(*home)
	if err != nil {
		return err
	}
	defer svc.B.Close()
	server, err := svc.B.Listen()
	if err != nil {
		return err
	}
	defer server.Close()
	manager := &transport.Manager{Broker: svc.B}
	svc.B.Network = manager.Command
	go manager.Run(ctx)
	custom := filepath.Join(*home, "windows.sock")
	os.Remove(custom)
	listener, err := net.Listen("unix", custom)
	if err != nil {
		return err
	}
	defer listener.Close()
	defer os.Remove(custom)
	if err = os.Chmod(custom, 0600); err != nil {
		return err
	}
	var clients sync.WaitGroup
	var calls sync.Mutex
	go func() { <-ctx.Done(); listener.Close() }()
	go func() {
		for {
			c, e := listener.Accept()
			if e != nil {
				return
			}
			clients.Add(1)
			go func() {
				defer clients.Done()
				defer c.Close()
				c.SetDeadline(time.Now().Add(15 * time.Second))
				scan := bufio.NewScanner(c)
				scan.Buffer(make([]byte, 4096), wire.MaxFrame)
				if !scan.Scan() {
					return
				}
				var q wire.Request
				if e := json.Unmarshal(scan.Bytes(), &q); e != nil {
					json.NewEncoder(c).Encode(wire.Reply(nil, e))
					return
				}
				calls.Lock()
				v, e := svc.Handle(ctx, q)
				calls.Unlock()
				json.NewEncoder(c).Encode(wire.Reply(v, e))
			}()
		}
	}()
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		lastActive := time.Now()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if svc.NeedsBroker(ctx) {
					lastActive = time.Now()
				}
				if *idleTimeout > 0 && time.Since(lastActive) > *idleTimeout {
					stop()
					return
				}
				if e := svc.B.RefreshAvailability(ctx); e != nil && ctx.Err() == nil {
					fmt.Fprintln(os.Stderr, e)
				}
				if e := svc.B.Tick(ctx); e != nil && ctx.Err() == nil {
					fmt.Fprintln(os.Stderr, e)
				}
			}
		}
	}()
	fmt.Fprintln(os.Stderr, "Windows bridge ready; dedicated mailbox:", *home)
	err = server.Serve(ctx)
	stop()
	listener.Close()
	clients.Wait()
	drain, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	svc.B.Stop()
	svc.B.Drain(drain)
	return err
}
func main() {
	syscall.Umask(077)
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
