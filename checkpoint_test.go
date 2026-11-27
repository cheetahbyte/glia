package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestCheckpointName(t *testing.T) {
	a := checkpointName("/Users/leo/Developer/axon", "mise use -g go@1.27", "")
	b := checkpointName("/Users/leo/Developer/axon", "mise use -g go@1.28", "")
	c := checkpointName("/Users/leo/Developer/axon", "mise use -g go@1.27", "europe-west4-drams3a")
	if a == b {
		t.Fatalf("expected different names for different setup commands: %s", a)
	}
	if a == c {
		t.Fatalf("expected different names for different regions: %s", a)
	}
	if !strings.HasPrefix(a, "glia-axon-") {
		t.Fatalf("unexpected prefix: %s", a)
	}
	weird := checkpointName("/tmp/My_Weird.Repo!!", "", "")
	if !strings.HasPrefix(weird, "glia-my-weird-repo-") {
		t.Fatalf("unexpected sanitized name: %s", weird)
	}
}

func TestSetupIsGlobal(t *testing.T) {
	cases := []struct {
		cmd  string
		want bool
	}{
		{"", true},
		{"mise use -g go@1.27", true},
		{"mise use -g go@1.27 && mise use -g bun@latest", true},
		{"mise use -g bun@latest && bun install", false},
		{"pnpm install --frozen-lockfile", false},
		{"uv sync", false},
	}
	for _, tc := range cases {
		if got := setupIsGlobal(tc.cmd); got != tc.want {
			t.Errorf("setupIsGlobal(%q) = %v, want %v", tc.cmd, got, tc.want)
		}
	}
}

func TestCheckpointMetaRoundTrip(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	want := checkpointMeta{
		Name:         "glia-axon-12345678",
		AxonSHA256:   "aaa",
		HomeSHA256:   "bbb",
		BaseCommit:   "ccc",
		SetupCommand: "mise use -g go@1.27",
		GlobalSetup:  true,
	}
	if err := saveCheckpoint(want); err != nil {
		t.Fatal(err)
	}
	got := loadCheckpoints()[want.Name]
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	deleteCheckpointMeta(want.Name)
	if _, ok := loadCheckpoints()[want.Name]; ok {
		t.Fatal("expected checkpoint meta to be deleted")
	}
}

func TestSHA256Home(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, ".agents")
	if err := os.MkdirAll(sub, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(sub, "a.md"), []byte("hello"), 0o600); err != nil {
		t.Fatal(err)
	}
	h1, err := sha256Home(dir, []string{".agents", ".axon/missing"})
	if err != nil {
		t.Fatal(err)
	}
	h2, err := sha256Home(dir, []string{".axon/missing", ".agents"})
	if err != nil {
		t.Fatal(err)
	}
	if h1 != h2 {
		t.Fatalf("order affected hash: %s != %s", h1, h2)
	}
	if err := os.WriteFile(filepath.Join(sub, "a.md"), []byte("changed"), 0o600); err != nil {
		t.Fatal(err)
	}
	h3, err := sha256Home(dir, []string{".agents", ".axon/missing"})
	if err != nil {
		t.Fatal(err)
	}
	if h1 == h3 {
		t.Fatal("expected hash to change when file content changed")
	}
}
