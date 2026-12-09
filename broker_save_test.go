package main

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBrokerSavesAfterEachFinishedOperation(t *testing.T) {
	dir := t.TempDir()
	saved := filepath.Join(dir, "saved")
	script := filepath.Join(dir, "save.sh")
	if err := os.WriteFile(script, []byte("echo saved >> "+quote(saved)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	broker, err := startControlBroker(fakeAxonLauncher(t, filepath.Join(dir, "state")), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Kill()
	broker.startSaving(script)
	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	c := dialBrokerTestClient(t, sock)
	defer c.close()
	if r, err := c.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("attach: %v %+v", err, r.Error)
	}
	saves := func() int {
		data, _ := os.ReadFile(saved)
		return strings.Count(string(data), "saved")
	}

	if r, err := c.call(brokerReq{Method: "emit_event", Epoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("emit_event: %v %+v", err, r.Error)
	}
	time.Sleep(200 * time.Millisecond)
	if n := saves(); n != 0 {
		t.Fatalf("saved %d times after an event that finished nothing", n)
	}

	if r, err := c.call(brokerReq{Method: "finish_op", Epoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("finish_op: %v %+v", err, r.Error)
	}
	deadline := time.Now().Add(5 * time.Second)
	for saves() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no save after a finished operation")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestRpcScriptUsesTheBrokerOnlyForRescueTasksWithGlia(t *testing.T) {
	tk := task{ID: "task-1", Repo: "/root/repo", Dir: "/root/repo", Base: "deadbeef"}
	script := rpcScript(tk)
	check := exec.Command("sh", "-n")
	check.Stdin = strings.NewReader(script)
	if out, err := check.CombinedOutput(); err != nil {
		t.Fatalf("rpcScript is not valid shell: %v\n%s", err, out)
	}
	guard := strings.Index(script, `if [ -n "${CRUMBLE_RESCUE_URL:-}" ] && { [ -x '/root/bin/glia' ] || command -v glia >/dev/null 2>&1; }; then`)
	serve := strings.Index(script, "broker serve --socket")
	otherwise := strings.Index(script, "\nelse\n"+directRpcScript(tk)+"\nfi")
	if guard != 0 || serve < guard || otherwise < serve {
		t.Fatalf("want the guard, then the broker, then else with the direct script: guard=%d serve=%d else=%d", guard, serve, otherwise)
	}
	if !strings.Contains(script, "--save-script '/root/glia/save.sh'") {
		t.Fatal("the broker is started without its save script")
	}
	if n := strings.Count(script, "GLIA_SAVE_SCRIPT"); n != 2 {
		t.Fatalf("the save script's heredoc marker appears %d times, want 2: its body would end early", n)
	}
}
