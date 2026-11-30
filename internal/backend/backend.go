// Package backend selects the terminal integration without sharing mailbox state
// between herdr's durable transport and herdr-core's terminal messages.
package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
)

// Backend owns the command surface for one transport. Core receipts deliberately
// keep hc's schema; they must never be mistaken for durable mailbox receipts.
type Backend interface {
	Run(context.Context, []string, io.Writer, io.Writer, string) int
}

type TUI func(context.Context, []string, io.Writer, io.Writer, string) int

func (t TUI) Run(ctx context.Context, args []string, out, err io.Writer, version string) int {
	return t(ctx, args, out, err, version)
}

// Select gives an explicit operator choice precedence, then Core identity, then
// the legacy default. HC_SESSION alone is not proof of an attached Core terminal.
func Select(tui TUI) (Backend, error) {
	switch os.Getenv("HERD_MSG_BACKEND") {
	case "tui":
		return tui, nil
	case "core":
		return Core{}, nil
	case "":
		if os.Getenv("HC_TERMINAL_ID") != "" || os.Getenv("HC_SOCKET") != "" {
			return Core{}, nil
		}
		return tui, nil
	default:
		return nil, fmt.Errorf("HERD_MSG_BACKEND must be tui or core")
	}
}

type Core struct{}

const coreHelp = `herd-msg Core mode (hc 0.1.22)
send <terminal|machine/terminal> -- <body>   native terminal message
peers [--all] [--json]                     hc terminal list, not mailbox peers
status [terminal] [--json]                 core or terminal status
read <terminal> [--lines N] [--json]       terminal output, not a message receipt
wait <terminal> [--timeout S] [--json]      program status, not task success
watch [--terminal T] [--json]              live events
machines [--json]                         configured hc machines
doctor | setup                            read-only checks or trial instructions
version
Core messages have no durable inbox, dedupe, release, reply IDs or delivery proof.
Do not retry an uncertain send without inspecting the recipient.
Use HERD_MSG_BACKEND=tui for the original durable mailbox commands.
`

func (Core) Run(ctx context.Context, args []string, out, errout io.Writer, version string) int {
	ctx, cancel := signal.NotifyContext(ctx, os.Interrupt, syscall.SIGTERM)
	defer cancel()
	fail := func(e error) int { fmt.Fprintln(errout, e); return 1 }
	if len(args) == 0 || args[0] == "version" || args[0] == "--version" {
		fmt.Fprintln(out, version)
		return 0
	}
	if args[0] == "help" || args[0] == "--help" || len(args) == 2 && args[1] == "--help" {
		fmt.Fprint(out, coreHelp)
		return 0
	}
	verb, rest := args[0], args[1:]
	var hc []string
	switch verb {
	case "peers":
		hc = []string{"ls"}
		if e := flags(rest, map[string]bool{"--all": false, "--json": false}, 0); e != nil {
			return fail(e)
		}
	case "send":
		// Require the separator so body text can never become hc options. There
		// is intentionally no force flag or automatic fallback to the mailbox.
		if len(rest) < 3 || rest[1] != "--" || rest[0] == "" || rest[0][0] == '-' {
			return fail(fmt.Errorf("Core send requires: send <terminal|machine/terminal> -- <body>"))
		}
		body := rest[2]
		for _, s := range rest[3:] {
			body += " " + s
		}
		if body == "" {
			return fail(fmt.Errorf("message body is empty"))
		}
		fmt.Fprintln(errout, "Core terminal message: no durable receipt; inspect before retrying an uncertain send.")
		return coreExec(ctx, []string{"send", "--json", "--", rest[0], body}, out, errout)
	case "status":
		if e := flags(rest, map[string]bool{"--json": false}, 1); e != nil {
			return fail(e)
		}
		hc = []string{"server", "status"}
		for _, s := range rest {
			if s != "--json" {
				hc = []string{"get"}
				break
			}
		}
	case "read":
		if e := flags(rest, map[string]bool{"--lines": true, "--json": false}, 1); e != nil {
			return fail(e)
		}
		if !hasTarget(rest, "--lines") {
			return fail(fmt.Errorf("read requires a terminal address"))
		}
		hc = []string{"read"}
	case "wait":
		if e := flags(rest, map[string]bool{"--timeout": true, "--json": false}, 1); e != nil {
			return fail(e)
		}
		if !hasTarget(rest, "--timeout") {
			return fail(fmt.Errorf("wait requires a terminal address"))
		}
		hc = []string{"wait"}
	case "watch":
		if e := flags(rest, map[string]bool{"--terminal": true, "--json": false}, 0); e != nil {
			return fail(e)
		}
		hc = []string{"events"}
	case "machines":
		if e := flags(rest, map[string]bool{"--json": false}, 0); e != nil {
			return fail(e)
		}
		hc = []string{"machine", "ls"}
	case "doctor":
		if len(rest) != 0 {
			return fail(fmt.Errorf("Core doctor takes no arguments"))
		}
		var output bytes.Buffer
		if code := coreExec(ctx, []string{"--version"}, io.MultiWriter(out, &output), errout); code != 0 {
			return code
		}
		if !supportedVersion(output.String()) {
			return fail(fmt.Errorf("Core mode requires hc 0.1.22 or newer; install it beside existing tools"))
		}
		return coreExec(ctx, []string{"server", "status", "--json"}, out, errout)
	case "setup":
		if len(rest) != 0 {
			return fail(fmt.Errorf("Core setup takes no arguments"))
		}
		fmt.Fprintln(out, "Core mode needs hc 0.1.22 on PATH. No broker, hooks, plugins or global config changes are needed.\nRun Codex with --no-daemon. Use scripts/hc-spawn and scripts/hc-await.\nThis command changes no files or services. Use doctor to inspect the running core.")
		return 0
	default:
		return fail(fmt.Errorf("%s is unavailable in Core mode; use help for native commands or HERD_MSG_BACKEND=tui for the durable mailbox", verb))
	}
	return coreExec(ctx, append(hc, rest...), out, errout)
}

func coreExec(ctx context.Context, args []string, out, errout io.Writer) int {
	bin := os.Getenv("HC_BIN")
	if bin == "" {
		bin = "hc"
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.Stdout, cmd.Stderr = out, errout
	var output bytes.Buffer
	if len(args) > 0 && args[0] != "events" {
		cmd.Stdout = io.MultiWriter(out, &output)
	}
	if e := cmd.Run(); e != nil {
		if x, ok := e.(*exec.ExitError); ok && x.ExitCode() > 0 {
			return x.ExitCode()
		}
		fmt.Fprintln(errout, e)
		return 1
	}
	// hc 0.1.22 can return a protocol error with shell exit code zero.
	// Preserve its output, but never report that as a successful send or probe.
	var result struct {
		Error json.RawMessage `json:"error"`
	}
	if json.Unmarshal(output.Bytes(), &result) == nil && len(result.Error) > 0 && string(result.Error) != "null" {
		fmt.Fprintln(errout, "hc returned an error; inspect the terminal before retrying")
		return 1
	}
	return 0
}

func supportedVersion(raw string) bool {
	var major, minor, patch int
	if _, e := fmt.Sscanf(strings.TrimSpace(raw), "hc %d.%d.%d", &major, &minor, &patch); e != nil {
		return false
	}
	return major > 0 || major == 0 && (minor > 1 || minor == 1 && patch >= 22)
}

func flags(args []string, allowed map[string]bool, maxTargets int) error {
	targets := 0
	for i := 0; i < len(args); i++ {
		s := args[i]
		if len(s) > 0 && s[0] == '-' {
			value, ok := allowed[s]
			if !ok {
				return fmt.Errorf("unsupported Core option: %s", s)
			}
			if value {
				i++
				if i == len(args) || args[i] == "" || args[i][0] == '-' {
					return fmt.Errorf("%s needs a value", s)
				}
			}
		} else {
			targets++
			if s == "" || targets > maxTargets {
				return fmt.Errorf("unexpected Core argument: %s", s)
			}
		}
	}
	return nil
}

func hasTarget(args []string, valueFlag string) bool {
	for i := 0; i < len(args); i++ {
		if args[i] == valueFlag {
			i++
			continue
		}
		if args[i] != "--json" {
			return true
		}
	}
	return false
}
