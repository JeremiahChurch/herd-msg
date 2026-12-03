package identity

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/JeremiahChurch/herd-msg/internal/store"
)

// A trimmed hc 0.1.22 `ls --json`: a local Claude, a local Codex, a finished
// terminal, a plain shell and a connected machine's terminal.
const fakeList = `{"hidden_finished":0,"machines":[{"name":"jc-devbox","state":"connected"}],"terminals":[
{"address":"t7","agent":"claude-code","cwd":"/home/u/home_assistant_config","state":"live","status":"working","turn":7,"where":"home_assistant_config / 1"},
{"address":"t8","agent":"claude-code","cwd":"/home/u/compliance","name":"reviewer","state":"live","status":"idle","turn":4},
{"address":"t9","agent":"codex","cwd":"/home/u/home_assistant_config","state":"live","status":"done","turn":5,"where":"home_assistant_config / 2"},
{"address":"t3","agent":"claude-code","cwd":"/home/u/old","state":"finished","status":"idle"},
{"address":"t10","agent":"bash","cwd":"/tmp/x","state":"live","turn":0},
{"address":"jc-devbox/t7","agent":"claude-code","cwd":"/home/u/x","state":"live","status":"idle"}]}`

// fakeHC installs an hc that logs its socket and arguments and answers ls and
// machine ls from files the test can rewrite.
func fakeHC(t *testing.T, list string) (dir, calls string) {
	t.Helper()
	dir = t.TempDir()
	calls = filepath.Join(dir, "calls")
	if e := os.WriteFile(filepath.Join(dir, "ls.json"), []byte(list), 0600); e != nil {
		t.Fatal(e)
	}
	script := `#!/bin/sh
printf '%s %s\n' "${HC_SOCKET:-default}" "$*" >> '` + calls + `'
case "$*" in
 'ls --json') cat '` + dir + `/ls.json';;
 'machine ls --json') cat '` + dir + `/machines.json';;
 *) exit 3;;
esac
`
	if e := os.WriteFile(filepath.Join(dir, "hc"), []byte(script), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("HC_BIN", filepath.Join(dir, "hc"))
	return dir, calls
}

func TestCoreTerminalsKeepOnlyLocalLiveTerminals(t *testing.T) {
	terminals, e := parseTerminals([]byte(fakeList))
	if e != nil {
		t.Fatal(e)
	}
	got := []string{}
	for _, term := range terminals {
		got = append(got, term.Address)
	}
	if strings.Join(got, ",") != "t7,t8,t9,t10" {
		t.Fatal("remote or finished terminals listed", got)
	}
	if _, e = parseTerminals([]byte(`{"error":{"kind":"unavailable"}}`)); e == nil {
		t.Fatal("error reply parsed as an empty list")
	}
}

func TestCoreStatesMapOntoHerdrAgentStates(t *testing.T) {
	for status, want := range map[string]string{"idle": "idle", "working": "working", "blocked": "blocked", "done": "done", "error": "done", "": "unknown", "new": "unknown"} {
		if got := (Terminal{Status: status}).agentState(); got != want {
			t.Fatalf("%q: got %q want %q", status, got, want)
		}
	}
	if (Terminal{Agent: "claude-code"}).harness() != "claude" || (Terminal{Agent: "codex"}).harness() != "codex" {
		t.Fatal("agent names not mapped")
	}
}

func TestCoreNamesFollowTerminalNameLabelSpaceFolder(t *testing.T) {
	cases := []struct {
		t    Terminal
		want string
	}{
		{Terminal{Address: "t1", Name: "reviewer", Labels: map[string]string{"name": "label"}, Where: "space / 1", Cwd: "/a/folder"}, "reviewer"},
		{Terminal{Address: "t1", Labels: map[string]string{"herd-msg.name": "mail-name", "name": "label"}, Where: "space / 1"}, "mail-name"},
		{Terminal{Address: "t1", Labels: map[string]string{"name": "label"}, Where: "space / 1"}, "label"},
		{Terminal{Address: "t1", Where: "home_assistant_config / 2", Cwd: "/a/folder"}, "home_assistant_config"},
		{Terminal{Address: "t1", Labels: map[string]string{"where": "from-label / 1"}}, "from-label"},
		{Terminal{Address: "t1", Cwd: "/a/folder"}, "folder"},
		{Terminal{Address: "t1", Cwd: "/"}, "t1"},
		{Terminal{Address: "t1", Name: "bad|name"}, "t1"},
	}
	for _, c := range cases {
		if got := coreName(c.t); got != c.want {
			t.Fatalf("%+v: got %q want %q", c.t, got, c.want)
		}
	}
	// Name dispatches on the backend and never asks herdr classic for workspaces.
	t.Setenv("PATH", t.TempDir())
	if got := Name(context.Background(), Terminal{Address: "t9", Where: "proj / 1"}.agent(), ""); got != "proj" {
		t.Fatal(got)
	}
}

func TestPaneUsesTheSessionsBackend(t *testing.T) {
	_, calls := fakeHC(t, fakeList)
	// A herdr that fails proves core sessions never consult herdr classic.
	bin := t.TempDir()
	if e := os.WriteFile(filepath.Join(bin, "herdr"), []byte("#!/bin/sh\nexit 1\n"), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	core := Location{Backend: BackendCore, Pane: "t7", Session: "/run/core.sock"}
	a, e := Pane(context.Background(), store.Session{Pane: core.Pane, Hints: core.Hints()})
	if e != nil || a.Pane != "t7" || a.Harness != "claude" || a.State != "working" || a.Backend != BackendCore {
		t.Fatal(a, e)
	}
	b, _ := os.ReadFile(calls)
	if strings.TrimSpace(string(b)) != "/run/core.sock ls --json" {
		t.Fatal("hc not called against the recorded core", string(b))
	}
	for _, pane := range []string{"t9", "t10", "t3", "w1X2:p1"} {
		if _, e = Pane(context.Background(), store.Session{Pane: pane, Hints: map[string]string{"backend": BackendCore}}); e == nil {
			t.Fatal("non-Claude, finished or classic pane observed as a core Claude", pane)
		}
	}
	// The same pane string under herdr classic goes to herdr, not hc.
	if _, e = Pane(context.Background(), store.Session{Pane: "t7", Hints: map[string]string{"herdr_session": ""}}); e == nil {
		t.Fatal("classic session resolved through herdr-core")
	}
}

func TestCoreSnapshotIsSharedWithinOnePassPerCore(t *testing.T) {
	_, calls := fakeHC(t, fakeList)
	pass := CachedAgents(context.Background())
	for range 3 {
		if _, e := CoreTerminals(pass, ""); e != nil {
			t.Fatal(e)
		}
	}
	if _, e := CoreTerminals(pass, "/other.sock"); e != nil {
		t.Fatal(e)
	}
	if _, e := CoreTerminals(CachedAgents(pass), ""); e != nil {
		t.Fatal(e)
	}
	b, _ := os.ReadFile(calls)
	if string(b) != "default ls --json\n/other.sock ls --json\ndefault ls --json\n" {
		t.Fatal("unexpected hc calls", string(b))
	}
}

func TestLocationsFromEnvironment(t *testing.T) {
	t.Setenv("HERDR_PANE_ID", "")
	t.Setenv("HC_TERMINAL_ID", "t7")
	t.Setenv("HC_TERMINAL_SOCKET", "/run/user/1/herdr-core/default.sock")
	l := Locations()
	if len(l) != 1 || l[0].Backend != BackendCore || l[0].Pane != "t7" || l[0].Hints()["hc_socket"] != "/run/user/1/herdr-core/default.sock" || l[0].Hints()["backend"] != BackendCore {
		t.Fatal(l)
	}
	t.Setenv("HERDR_PANE_ID", "w1X2:p1")
	t.Setenv("HERDR_SESSION", "named")
	l = Locations()
	if len(l) != 2 || l[0].Backend != BackendHerdr || l[0].Hints()["herdr_session"] != "named" || l[1].Backend != BackendCore {
		t.Fatal("herdr classic must be tried first", l)
	}
	t.Setenv("HC_TERMINAL_ID", "")
	t.Setenv("HERDR_PANE_ID", "")
	if len(Locations()) != 0 {
		t.Fatal(Locations())
	}
}

func TestCoreEventsWakeOnlyForAvailabilityChanges(t *testing.T) {
	stream := strings.Join([]string{
		`{"channel":null,"seq":1,"terminals":[]}`,
		`{"jsonrpc":"2.0","method":"event","params":{"type":"title","terminal":"t7","data":{}}}`,
		`{"jsonrpc":"2.0","method":"event","params":{"type":"size","terminal":"t7","data":{}}}`,
		`{"jsonrpc":"2.0","method":"heartbeat"}`,
		`{"jsonrpc":"2.0","method":"event","params":{"type":"status","terminal":"t7","data":{}}}`,
		`not json`,
		`{"jsonrpc":"2.0","method":"event","params":{"type":"created","terminal":"t11","data":{}}}`,
		`{"jsonrpc":"2.0","method":"event","params":{"type":"removed","terminal":"t11","data":{}}}`,
	}, "\n") + "\n"
	wakes := 0
	e := readCoreEvents(strings.NewReader(stream), func() { wakes++ })
	if e == nil || wakes != 4 {
		t.Fatal("want snapshot, status, created and removed wakes", wakes, e)
	}
}

func TestMachinesMergeBothBackendsBySSHTarget(t *testing.T) {
	dir, _ := fakeHC(t, fakeList)
	core := `{"machines":[{"id":"c1","name":"jc-devbox","target":"jc-devbox","host":"jc-devbox","version":"0.1.22"},
{"id":"c2","name":"shop","target":"fluke-shop","host":"fluke-shop-pc","version":"0.1.22"},
{"id":"c3","name":"core-only","target":"core-host","host":"core-host","version":"0.1.22"},
{"id":"c4","name":"fly","target":"fly ssh console","host":"x","version":"0.1.22","via":true}]}`
	if e := os.WriteFile(filepath.Join(dir, "machines.json"), []byte(core), 0600); e != nil {
		t.Fatal(e)
	}
	bin := t.TempDir()
	classic := `[{"id":"h1","label":"Shop PC","target":"fluke-shop","enabled":true},{"id":"h2","label":"R740 Dev 1","target":"r740-dev-1","enabled":true}]`
	if e := os.WriteFile(filepath.Join(bin, "herdr"), []byte("#!/bin/sh\necho '"+classic+"'\n"), 0700); e != nil {
		t.Fatal(e)
	}
	t.Setenv("PATH", bin+":"+os.Getenv("PATH"))
	machines, e := Machines(context.Background())
	if e != nil || len(machines) != 5 {
		t.Fatal("same target listed twice or a machine lost", machines, e)
	}
	for name, target := range map[string]string{"Shop PC": "fluke-shop", "shop": "fluke-shop", "c2": "fluke-shop", "R740 Dev 1": "r740-dev-1", "jc-devbox": "jc-devbox", "core-only": "core-host"} {
		m, e := FindMachine(machines, name)
		if e != nil || m.Target != target {
			t.Fatal(name, m, e)
		}
	}
	if m, _ := FindMachine(machines, "shop"); m.Label != "Shop PC" {
		t.Fatal("herdr classic label must win for a shared target", m)
	}
	if _, e = FindMachine(machines, "fly"); e == nil {
		t.Fatal("a via command is not an SSH target")
	}
	// Either backend alone is enough.
	if e = os.WriteFile(filepath.Join(bin, "herdr"), []byte("#!/bin/sh\nexit 1\n"), 0700); e != nil {
		t.Fatal(e)
	}
	if machines, e = Machines(context.Background()); e != nil || len(machines) != 4 {
		t.Fatal("core-only machine list failed", machines, e)
	}
	t.Setenv("HC_BIN", filepath.Join(bin, "missing-hc"))
	if _, e = Machines(context.Background()); e == nil {
		t.Fatal("no backend should fail")
	}
}

func TestPublicSessionsCarryOnlyTheBackendHint(t *testing.T) {
	s := store.Session{ID: "a", Name: "n", Pane: "t7", Hints: map[string]string{"backend": BackendCore, "hc_socket": "/private", "endpoint": "/private.sock"}}
	p := Public(s)
	if len(p.Hints) != 1 || p.Hints["backend"] != BackendCore {
		t.Fatal(p.Hints)
	}
	if Public(store.Session{ID: "b", Pane: "w1:p1"}).Hints != nil {
		t.Fatal("legacy session gained hints")
	}
	if Public(store.Session{ID: "c", Pane: "t7", Hints: map[string]string{"backend": "junk"}}).Hints["backend"] != BackendHerdr {
		t.Fatal("unknown backend value passed through")
	}
}

func TestCoreTargetsKeepTheirSSHPort(t *testing.T) {
	for in, want := range map[string]string{
		"jc-devbox":            "jc-devbox",
		"user@host":            "user@host",
		"user@10.0.0.7:2222":   "ssh://user@10.0.0.7:2222",
		"host:22":              "ssh://host:22",
		"[::1]:2200":           "ssh://[::1]:2200",
		"ssh://user@host:2222": "ssh://user@host:2222",
		"host:path":            "host:path",
	} {
		if got := sshTarget(in); got != want {
			t.Fatalf("%q: got %q want %q", in, got, want)
		}
	}
	m, e := parseCoreMachines([]byte(`{"machines":[{"id":"a","name":"vps","target":"me@10.0.0.7:2222"}]}`))
	if e != nil || m[0].Target != "ssh://me@10.0.0.7:2222" {
		t.Fatal(m, e)
	}
}

func TestAncestorsIncludeParent(t *testing.T) {
	a := Ancestors(os.Getpid())
	if a[os.Getpid()] != 0 || a[os.Getppid()] != 1 {
		t.Fatal(a)
	}
}
