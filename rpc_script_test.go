package main

import (
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

var rpcTestTask = task{ID: "task-1", Repo: "/root/repo", Dir: "/root/repo", Base: "deadbeef"}

// sandboxDirs stands in for the sandbox's /root/glia and /root/bin: scripts
// are run here with those paths rewritten. glia says whether a glia binary
// exists; it logs its arguments to the returned file.
func sandboxDirs(t *testing.T, glia bool) (rewrite func(string) string, dir, log string) {
	t.Helper()
	dir, err := os.MkdirTemp("/tmp", "glia-rpc-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	bin := filepath.Join(dir, "bin-glia")
	log = filepath.Join(dir, "invocations.log")
	if glia {
		if err := os.WriteFile(bin, []byte("#!/bin/sh\necho \"$*\" >> "+quote(log)+"\n"), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return func(script string) string {
		script = strings.ReplaceAll(script, remoteGlia, bin)
		return strings.ReplaceAll(script, remoteDir, dir)
	}, dir, log
}

// runProbe runs the probe with a PATH that has no glia, so that only the
// sandbox's own binary counts.
func runProbe(t *testing.T, script string, env ...string) (string, error) {
	t.Helper()
	cmd := exec.Command("/bin/sh", "-c", script)
	cmd.Env = append([]string{"PATH=/usr/bin:/bin"}, env...)
	out, err := cmd.Output()
	return strings.TrimSpace(string(out)), err
}

func TestRpcProbeChoosesHowToConnect(t *testing.T) {
	rescue := "CRUMBLE_RESCUE_URL=https://crumble.example"

	rewrite, _, _ := sandboxDirs(t, true)
	if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, false)), rescue); err != nil || got != rpcViaStart {
		t.Errorf("rescue task with glia, no broker yet: %q, %v, want start", got, err)
	}
	if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, false))); err != nil || got != rpcViaDirect {
		t.Errorf("task without rescue: %q, %v, want direct", got, err)
	}
	if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, true))); err != nil || got != rpcViaStart {
		t.Errorf("forced broker without rescue: %q, %v, want start", got, err)
	}

	rewrite, _, _ = sandboxDirs(t, false)
	if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, false)), rescue); err != nil || got != rpcViaDirect {
		t.Errorf("rescue task in a sandbox without glia: %q, %v, want direct so that it still connects", got, err)
	}
	if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, true)), rescue); err == nil {
		t.Errorf("forced broker without glia: %q, want an error", got)
	}
}

func TestRpcProbeAttachesToALiveBrokerAndClearsADeadOnesSocket(t *testing.T) {
	rewrite, dir, _ := sandboxDirs(t, true)
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	probe := rewrite(rpcProbeScript(rpcTestTask, false))
	if got, err := runProbe(t, probe); err != nil || got != rpcViaBroker {
		t.Fatalf("live broker: %q, %v, want broker", got, err)
	}

	// Closing a Go unix listener removes its file; a broker that was killed
	// leaves it behind, so put it back as a socket nobody listens on.
	ln.(*net.UnixListener).SetUnlinkOnClose(false)
	ln.Close()
	if _, err := os.Stat(sock); err != nil {
		t.Fatalf("the dead broker's socket is not there to test with: %v", err)
	}
	if got, err := runProbe(t, probe, "CRUMBLE_RESCUE_URL=https://crumble.example"); err != nil || got != rpcViaStart {
		t.Fatalf("dead broker's socket: %q, %v, want start", got, err)
	}
	if _, err := os.Stat(sock); !os.IsNotExist(err) {
		t.Error("the dead broker's socket was left in place, so every later connection would be refused")
	}
}

func TestRpcProbeRefusesWhileAxonIsBusyInTheSandbox(t *testing.T) {
	for name, file := range map[string]string{"open in a terminal": "session", "working on a prompt": "prompt"} {
		rewrite, dir, _ := sandboxDirs(t, true)
		if err := os.WriteFile(filepath.Join(dir, file), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got, err := runProbe(t, rewrite(rpcProbeScript(rpcTestTask, false)), "CRUMBLE_RESCUE_URL=https://crumble.example"); err == nil {
			t.Errorf("axon %s: probe said %q, want a refusal", name, got)
		}
	}
}

func TestBrokerAttachScriptConnectsAsAnRpcClient(t *testing.T) {
	rewrite, dir, log := sandboxDirs(t, true)
	sock := filepath.Join(dir, "control.sock")
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if out, err := exec.Command("/bin/sh", "-c", rewrite(brokerAttachScript())).CombinedOutput(); err != nil {
		t.Fatalf("attach: %v\n%s", err, out)
	}
	logged, _ := os.ReadFile(log)
	if got, want := strings.TrimSpace(string(logged)), "broker connect --rpc --socket "+sock; got != want {
		t.Fatalf("attach ran glia %q, want %q", got, want)
	}
}

func TestBrokerStartScriptServesInTheForegroundWithTunnelAndSave(t *testing.T) {
	script := brokerStartScript(rpcTestTask)
	check := exec.Command("sh", "-n")
	check.Stdin = strings.NewReader(script)
	if out, err := check.CombinedOutput(); err != nil {
		t.Fatalf("not valid shell: %v\n%s", err, out)
	}
	for _, want := range []string{
		`broker serve --socket "$sock"`,
		"--save-script '/root/glia/save.sh'",
		`--crumble-url "$CRUMBLE_RESCUE_URL"`,
		`--control-token "$CRUMBLE_RESCUE_CONTROL_TOKEN"`,
		`--task-id "${GLIA_TASK_ID:-task-1}"`,
		`exec "$glia_bin" "$@" </dev/null >'/root/glia/broker.log' 2>&1`,
	} {
		if !strings.Contains(script, want) {
			t.Errorf("missing %q", want)
		}
	}
	if strings.Contains(script, "nohup") || strings.Contains(script, "2>&1 &") {
		t.Error("the broker is put in the background: it must be the detached exec's own process")
	}
	if n := strings.Count(script, "GLIA_SAVE_SCRIPT"); n != 2 {
		t.Errorf("the save script's heredoc marker appears %d times, want 2: its body would end early", n)
	}
}

// The start runs detached, so nobody sees what it prints. Its errors must
// land in the broker's log, which the attach shows when no broker comes up.
func TestBrokerStartScriptLogsItsOwnFailure(t *testing.T) {
	rewrite, dir, _ := sandboxDirs(t, false)
	out, err := exec.Command("/bin/sh", "-c", "PATH=/usr/bin:/bin; "+rewrite(brokerStartScript(rpcTestTask))).CombinedOutput()
	if err == nil {
		t.Fatalf("the start succeeded without a glia binary: %s", out)
	}
	logged, _ := os.ReadFile(filepath.Join(dir, "broker.log"))
	if !strings.Contains(string(logged), "glia binary not found in sandbox") {
		t.Fatalf("broker.log = %q, want the reason the start failed", logged)
	}
}
