package identity

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/JeremiahChurch/herd-msg/internal/policy"
	"github.com/JeremiahChurch/herd-msg/internal/store"
)

// Terminal backends. A session's "backend" hint names the one that observes its
// pane; sessions registered before the hint existed are herdr classic.
const (
	BackendHerdr = "herdr"
	BackendCore  = "herdr-core"
)

// Backend reports which terminal backend observes a session.
func Backend(s store.Session) string {
	if s.Hints["backend"] == BackendCore {
		return BackendCore
	}
	return BackendHerdr
}

// Location is where a harness process runs, read from its environment. Pane is a
// herdr classic pane ID (w1X2:p1) or a herdr-core terminal address (t7); the
// backend keeps the two namespaces apart.
type Location struct {
	Backend string
	Pane    string
	// Session is the herdr classic session name or the herdr-core socket path.
	Session string
}

// Hints records the location on a session so later lookups use the same backend.
func (l Location) Hints() map[string]string {
	h := map[string]string{"backend": l.Backend}
	if l.Backend == BackendCore {
		h["hc_socket"] = l.Session
	} else {
		h["herdr_session"] = l.Session
	}
	return h
}
func (l Location) session() store.Session {
	return store.Session{Pane: l.Pane, Hints: l.Hints()}
}

// Locations lists candidate locations from the environment, herdr classic first.
// Both can be present when one backend's server was started inside the other's
// terminal; the caller keeps the first one whose backend observes the harness.
func Locations() []Location {
	out := []Location{}
	if pane := os.Getenv("HERDR_PANE_ID"); pane != "" {
		out = append(out, Location{Backend: BackendHerdr, Pane: pane, Session: os.Getenv("HERDR_SESSION")})
	}
	if t := os.Getenv("HC_TERMINAL_ID"); t != "" {
		out = append(out, Location{Backend: BackendCore, Pane: t, Session: os.Getenv("HC_TERMINAL_SOCKET")})
	}
	return out
}

// Terminal is one herdr-core terminal from hc ls --json.
type Terminal struct {
	Address string            `json:"address"`
	Agent   string            `json:"agent"`
	Cwd     string            `json:"cwd"`
	Name    string            `json:"name"`
	State   string            `json:"state"`
	Status  string            `json:"status"`
	Where   string            `json:"where"`
	Labels  map[string]string `json:"labels"`
}

// HC resolves the hc executable. HC_BIN overrides it; services without the
// login PATH fall back to the standard user binary directory.
func HC() (string, error) {
	if path := os.Getenv("HC_BIN"); path != "" {
		return path, nil
	}
	if path, e := exec.LookPath("hc"); e == nil {
		return path, nil
	}
	if home, e := os.UserHomeDir(); e == nil {
		path := filepath.Join(home, ".local/bin/hc")
		if info, e := os.Stat(path); e == nil && info.Mode().IsRegular() && info.Mode().Perm()&0111 != 0 {
			return path, nil
		}
	}
	return "", errors.New("hc is missing from PATH")
}

// hcCommand runs hc against one core. An empty socket uses hc's own default,
// which follows XDG_RUNTIME_DIR and HC_SESSION.
func hcCommand(ctx context.Context, socket string, args ...string) (*exec.Cmd, error) {
	bin, e := HC()
	if e != nil {
		return nil, e
	}
	cmd := exec.CommandContext(ctx, bin, args...)
	cmd.WaitDelay = time.Second
	if socket != "" {
		cmd.Env = append(os.Environ(), "HC_SOCKET="+socket)
	}
	return cmd, nil
}

// CoreTerminals lists this machine's live herdr-core terminals. Terminals that
// hc reports for connected machines (machine/t7) are left out: herd-msg reaches
// other machines through its own links.
func CoreTerminals(ctx context.Context, socket string) ([]Terminal, error) {
	if cache, ok := ctx.Value(cacheKey{}).(*agentCache); ok {
		cache.mu.Lock()
		defer cache.mu.Unlock()
		key := "\x00core\x00" + socket
		if r, exists := cache.core[key]; exists {
			return r.terminals, r.err
		}
		terminals, e := readTerminals(ctx, socket)
		if cache.core == nil {
			cache.core = map[string]coreResult{}
		}
		cache.core[key] = coreResult{terminals, e}
		return terminals, e
	}
	return readTerminals(ctx, socket)
}

type coreResult struct {
	terminals []Terminal
	err       error
}

func readTerminals(ctx context.Context, socket string) ([]Terminal, error) {
	cmd, e := hcCommand(ctx, socket, "ls", "--json")
	if e != nil {
		return nil, e
	}
	b, e := cmd.Output()
	if e != nil {
		return nil, errors.New("cannot list herdr-core terminals; run hc ls --json")
	}
	return parseTerminals(b)
}
func parseTerminals(b []byte) ([]Terminal, error) {
	var r struct {
		Terminals []Terminal `json:"terminals"`
	}
	if e := json.Unmarshal(b, &r); e != nil || r.Terminals == nil {
		return nil, errors.New("invalid hc terminal list")
	}
	out := []Terminal{}
	for _, t := range r.Terminals {
		if t.Address == "" || strings.Contains(t.Address, "/") || t.State != "live" {
			continue
		}
		out = append(out, t)
	}
	return out, nil
}

// harness maps hc's agent names onto herd-msg harness names.
func (t Terminal) harness() string {
	switch t.Agent {
	case "claude-code":
		return "claude"
	default:
		return t.Agent
	}
}

// agentState maps hc status words onto herdr classic agent states. A terminal
// whose program never reported is unknown, which holds mail like herdr does.
func (t Terminal) agentState() string {
	switch t.Status {
	case "idle", "working", "blocked", "done":
		return t.Status
	case "error":
		return "done"
	default:
		return "unknown"
	}
}

// coreAgent presents a terminal in the herdr classic agent shape.
func (t Terminal) agent() Agent {
	a := Agent{Pane: t.Address, Name: t.Name, Harness: t.harness(), State: t.agentState(), Backend: BackendCore}
	a.core = t
	return a
}

// coreName follows the herdr classic order: the terminal's own name, then its
// label, then its space (the herdr desktop counterpart of a workspace), then
// its folder, and finally its address.
func coreName(t Terminal) string {
	candidates := []string{t.Name, t.Labels["herd-msg.name"], t.Labels["name"]}
	where := t.Where
	if where == "" {
		where = t.Labels["where"]
	}
	if space, _, ok := strings.Cut(where, " / "); ok {
		candidates = append(candidates, strings.TrimSpace(space))
	} else {
		candidates = append(candidates, strings.TrimSpace(where))
	}
	if t.Cwd != "" {
		candidates = append(candidates, filepath.Base(t.Cwd))
	}
	for _, c := range candidates {
		if c != "" && c != "." && c != "/" && policy.Identity(c) == nil {
			return c
		}
	}
	return t.Address
}

// CoreClaudeTerminals lists the addresses of local herdr-core Claude terminals
// on hc's default core.
func CoreClaudeTerminals(ctx context.Context) ([]string, error) {
	terminals, e := CoreTerminals(ctx, "")
	if e != nil {
		return nil, e
	}
	out := []string{}
	for _, t := range terminals {
		if t.harness() == "claude" {
			out = append(out, t.Address)
		}
	}
	return out, nil
}

// PIDs lists processes that run in this location's pane: the terminal's own
// process and its foreground processes.
func (l Location) PIDs(ctx context.Context) ([]int, error) {
	if l.Backend == BackendCore {
		cmd, e := hcCommand(ctx, l.Session, "get", l.Pane, "--json")
		if e != nil {
			return nil, e
		}
		b, e := cmd.Output()
		if e != nil {
			return nil, e
		}
		var t struct {
			PID        int `json:"pid"`
			Foreground *struct {
				PID int `json:"pid"`
			} `json:"foreground"`
		}
		if e = json.Unmarshal(b, &t); e != nil {
			return nil, e
		}
		out := []int{t.PID}
		if t.Foreground != nil {
			out = append(out, t.Foreground.PID)
		}
		return out, nil
	}
	args := []string{}
	if l.Session != "" {
		args = append(args, "--session", l.Session)
	}
	args = append(args, "pane", "process-info", "--pane", l.Pane)
	b, e := exec.CommandContext(ctx, "herdr", args...).Output()
	if e != nil {
		return nil, e
	}
	var r struct {
		Result struct {
			Process struct {
				Pane  string `json:"pane_id"`
				Group int    `json:"foreground_process_group_id"`
				PIDs  []struct {
					PID int `json:"pid"`
				} `json:"foreground_processes"`
			} `json:"process_info"`
		} `json:"result"`
	}
	if e = json.Unmarshal(b, &r); e != nil {
		return nil, e
	}
	out := []int{r.Result.Process.Group}
	for _, p := range r.Result.Process.PIDs {
		out = append(out, p.PID)
	}
	return out, nil
}

// Ancestors maps each ancestor of pid (including pid) to its distance from it.
func Ancestors(pid int) map[int]int {
	out := map[int]int{}
	for depth := 0; pid > 1 && depth < 256; depth++ {
		if _, seen := out[pid]; seen {
			break
		}
		out[pid] = depth
		b, e := os.ReadFile(filepath.Join("/proc", strconv.Itoa(pid), "stat"))
		if e != nil {
			break
		}
		// The command name can contain spaces and parentheses; fields follow the last ')'.
		i := strings.LastIndexByte(string(b), ')')
		if i < 0 {
			break
		}
		fields := strings.Fields(string(b[i+1:]))
		if len(fields) < 2 {
			break
		}
		if pid, e = strconv.Atoi(fields[1]); e != nil {
			break
		}
	}
	return out
}
func corePane(ctx context.Context, s store.Session) (Agent, error) {
	terminals, e := CoreTerminals(ctx, s.Hints["hc_socket"])
	if e != nil {
		return Agent{}, e
	}
	for _, t := range terminals {
		if t.Address == s.Pane && t.harness() == "claude" {
			return t.agent(), nil
		}
	}
	return Agent{}, errors.New("recipient terminal is not observed; waiting for herdr-core")
}

// WatchCore follows hc events and wakes discovery on terminal changes. A missing
// hc or stopped core retries quietly; the caller's periodic resync still runs.
func WatchCore(ctx context.Context, wake func()) {
	for ctx.Err() == nil {
		_ = watchCore(ctx, wake)
		timer := time.NewTimer(30 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// coreWakes are the hc event types that can change a recipient's availability.
// Titles, sizes, turns, heartbeats and documents are frequent and irrelevant.
var coreWakes = map[string]bool{"created": true, "lost": true, "restarted": true, "finished": true, "removed": true, "status": true, "labels": true, "missed": true}

func watchCore(ctx context.Context, wake func()) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	cmd, e := hcCommand(ctx, "", "events", "--json")
	if e != nil {
		return e
	}
	out, e := cmd.StdoutPipe()
	if e != nil {
		return e
	}
	if e = cmd.Start(); e != nil {
		return e
	}
	defer cmd.Wait()
	defer cancel()
	return readCoreEvents(out, wake)
}
func readCoreEvents(r io.Reader, wake func()) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 64<<10), 16<<20)
	first := true
	for scanner.Scan() {
		var line struct {
			Terminals json.RawMessage `json:"terminals"`
			Method    string          `json:"method"`
			Params    struct {
				Type string `json:"type"`
			} `json:"params"`
		}
		if json.Unmarshal(scanner.Bytes(), &line) != nil {
			continue
		}
		switch {
		case first && line.Terminals != nil:
			wake() // A new subscription may have missed changes.
		case line.Method == "event" && coreWakes[line.Params.Type]:
			wake()
		case line.Method == "missed":
			wake()
		}
		first = false
	}
	if e := scanner.Err(); e != nil {
		return e
	}
	return errors.New("hc events ended")
}
