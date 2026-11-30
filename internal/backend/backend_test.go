package backend

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"
)

func TestSelection(t *testing.T) {
	for _, tc := range []struct {
		mode, terminal, socket string
		core, bad              bool
	}{
		{"", "", "", false, false}, {"", "t7", "", true, false},
		{"", "", "/tmp/core.sock", true, false}, {"tui", "t7", "", false, false},
		{"core", "", "", true, false}, {"other", "", "", false, true},
	} {
		t.Run(tc.mode+tc.terminal+tc.socket, func(t *testing.T) {
			t.Setenv("HERD_MSG_BACKEND", tc.mode)
			t.Setenv("HC_TERMINAL_ID", tc.terminal)
			t.Setenv("HC_SOCKET", tc.socket)
			t.Setenv("HERDR_PANE_ID", "w1:p1")
			t.Setenv("HC_SESSION", "does-not-select-core")
			b, e := Select(TUI(func(context.Context, []string, io.Writer, io.Writer, string) int { return 17 }))
			if (e != nil) != tc.bad {
				t.Fatalf("error: %v", e)
			}
			if e != nil {
				return
			}
			_, core := b.(Core)
			if core != tc.core {
				t.Fatalf("selected %T", b)
			}
		})
	}
}

func fakeHC(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	log := filepath.Join(dir, "args")
	t.Setenv("HC_TEST_LOG", log)
	t.Setenv("PATH", dir+":"+os.Getenv("PATH"))
	script := "#!/usr/bin/python3\nimport json,os,sys\nwith open(os.environ['HC_TEST_LOG'],'a') as f: f.write(json.dumps(sys.argv[1:])+'\\n')\nprint(os.environ.get('HC_TEST_RESULT','{}'))\nsys.exit(int(os.environ.get('HC_TEST_EXIT','0')))\n"
	if e := os.WriteFile(filepath.Join(dir, "hc"), []byte(script), 0700); e != nil {
		t.Fatal(e)
	}
	return log
}

func TestCoreRoutesAndPreservesBody(t *testing.T) {
	for _, tc := range []struct{ args, want []string }{
		{[]string{"peers", "--all", "--json"}, []string{"ls", "--all", "--json"}},
		{[]string{"send", "box/t3", "--", "--force $(touch /tmp/nope)\nsecond line"}, []string{"send", "--json", "--", "box/t3", "--force $(touch /tmp/nope)\nsecond line"}},
		{[]string{"status", "--json"}, []string{"server", "status", "--json"}},
		{[]string{"status", "t3", "--json"}, []string{"get", "t3", "--json"}},
		{[]string{"read", "t3", "--lines", "40"}, []string{"read", "t3", "--lines", "40"}},
		{[]string{"wait", "t3", "--timeout", "2", "--json"}, []string{"wait", "t3", "--timeout", "2", "--json"}},
		{[]string{"watch", "--terminal", "t3", "--json"}, []string{"events", "--terminal", "t3", "--json"}},
		{[]string{"machines", "--json"}, []string{"machine", "ls", "--json"}},
	} {
		t.Run(tc.args[0], func(t *testing.T) {
			log := fakeHC(t)
			var out, err bytes.Buffer
			if code := (Core{}).Run(context.Background(), tc.args, &out, &err, "test"); code != 0 {
				t.Fatalf("%d: %s", code, &err)
			}
			raw, e := os.ReadFile(log)
			if e != nil {
				t.Fatal(e)
			}
			var got []string
			if e = json.Unmarshal(bytes.TrimSpace(raw), &got); e != nil {
				t.Fatal(e)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("%q != %q", got, tc.want)
			}
		})
	}
}

func TestCoreRefusesUnsafeOrDurableCommandsWithoutCallingHC(t *testing.T) {
	log := fakeHC(t)
	for _, args := range [][]string{
		{"send", "t1", "hello"}, {"send", "--force", "--", "hello"},
		{"send", "t1", "--", ""}, {"send", "t1", "--force", "--", "hello"},
		{"inbox"}, {"reply", "id", "hello"}, {"broker"}, {"link", "box"},
		{"notify", "body"}, {"setup", "--purge"}, {"peers", "--force"},
		{"status", "t1", "t2"}, {"wait", "--timeout", "1"}, {"read", "--lines", "2"},
	} {
		var out, err bytes.Buffer
		if code := (Core{}).Run(context.Background(), args, &out, &err, "test"); code == 0 {
			t.Fatalf("accepted %q", args)
		}
	}
	if _, e := os.Stat(log); !os.IsNotExist(e) {
		t.Fatal("refused command invoked hc")
	}
	var out, err bytes.Buffer
	if code := (Core{}).Run(context.Background(), []string{"setup"}, &out, &err, "test"); code != 0 {
		t.Fatal(&err)
	}
	if _, e := os.Stat(log); !os.IsNotExist(e) {
		t.Fatal("setup invoked hc")
	}
}

func TestCorePreservesExitAndCancellation(t *testing.T) {
	fakeHC(t)
	t.Setenv("HC_TEST_EXIT", "23")
	var out, err bytes.Buffer
	if code := (Core{}).Run(context.Background(), []string{"peers"}, &out, &err, "test"); code != 23 {
		t.Fatal(code)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if code := (Core{}).Run(ctx, []string{"watch"}, &out, &err, "test"); code == 0 {
		t.Fatal("cancellation reported success")
	}
}

func TestCoreJSONErrorIsFailure(t *testing.T) {
	fakeHC(t)
	t.Setenv("HC_TEST_RESULT", `{"error":{"kind":"blocked"}}`)
	var out, err bytes.Buffer
	if code := (Core{}).Run(context.Background(), []string{"send", "t1", "--", "body"}, &out, &err, "test"); code == 0 {
		t.Fatal("protocol error became success")
	}
}

func TestCoreSupportedVersion(t *testing.T) {
	for raw, want := range map[string]bool{"hc 0.1.22": true, "hc 0.1.21": false, "hc 0.2.0": true, "hc 1.0.0": true, "other": false} {
		if supportedVersion(raw) != want {
			t.Fatal(raw)
		}
	}
}
