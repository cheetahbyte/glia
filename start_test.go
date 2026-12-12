package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func detachedStartEnv(t *testing.T) string {
	t.Helper()
	root := worktreeEnv(t)
	t.Chdir(wtRepo(t, root, "repo"))
	writeDownloadTestFile(t, filepath.Join(home(), "config.json"), []byte(`{"project":"test","somaService":"soma","axonRepo":".","providers":{"test":"test"},"model":"test/model"}`))
	for name, script := range map[string]string{
		"go": `while [ "$1" != -o ]; do shift; done
printf axon > "$2"`,
		"railway": `case "$2" in
 create) printf '{"id":"sandbox-one"}' ;;
 exec) tar -xzf - -C "$HOME" ;;
 destroy) touch "$HOME/destroyed" ;;
 *) exit 1 ;;
esac`,
	} {
		if err := os.WriteFile(filepath.Join(root, name), []byte("#!/bin/sh\nset -eu\n"+script), 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", root+":"+os.Getenv("PATH"))
	t.Setenv("GLIA_SANDBOX_BINARY", filepath.Join(root, "broker"))
	return root
}

func TestDetachedStartReturnsOnlyTheReadyTaskIDWithoutRescue(t *testing.T) {
	root := detachedStartEnv(t)
	writeDownloadTestFile(t, os.Getenv("GLIA_SANDBOX_BINARY"), []byte("broker"))
	out, err := wtOutput(t, func() error { return start([]string{"--no-attach", "--json", "--name", "panel"}) })
	if err != nil || out != `{"id":"panel"}`+"\n" {
		t.Fatalf("start: %q, %v", out, err)
	}
	task, _, err := taskAndConfig([]string{"panel"})
	if err != nil || task.Sandbox != "sandbox-one" || task.Prompt != "" {
		t.Fatalf("task: %+v, %v", task, err)
	}
	if data, err := os.ReadFile(filepath.Join(root, "root/bin/glia")); err != nil || string(data) != "broker" {
		t.Fatalf("sandbox glia: %q, %v", data, err)
	}
}

func TestDetachedStartDiscardsSandboxWhenBrokerUnavailable(t *testing.T) {
	root := detachedStartEnv(t)
	out, err := wtOutput(t, func() error { return start([]string{"--no-attach", "--json"}) })
	if err == nil || !strings.Contains(err.Error(), "broker") || out != "" {
		t.Fatalf("start: %q, %v", out, err)
	}
	if _, err := os.Stat(filepath.Join(root, "destroyed")); err != nil {
		t.Fatal(err)
	}
}

func TestDetachedStartRejectsIncompatibleArguments(t *testing.T) {
	worktreeEnv(t)
	for _, args := range [][]string{{"--json"}, {"--no-attach"}, {"--no-attach", "--json", "prompt"}, {"--no-attach", "--json", "--worktree", "feature", "--check"}} {
		if err := start(args); err == nil || !strings.Contains(err.Error(), "--no-attach") {
			t.Errorf("start %v: %v", args, err)
		}
	}
}
