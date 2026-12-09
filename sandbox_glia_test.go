package main

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"
)

func TestSandboxGliaPlanPicksItsSource(t *testing.T) {
	dir, args, err := sandboxGliaPlan("/src/glia", "abc123", true, "/out/glia")
	if err != nil || dir != "/src/glia" || !slices.Equal(args[:1], []string{"build"}) || !slices.Contains(args, "/out/glia") {
		t.Errorf("with a repository: dir %q, args %q, %v: want a build in it, even for a modified glia", dir, args, err)
	}
	dir, args, err = sandboxGliaPlan("", "abc123", false, "/out/glia")
	if err != nil || dir != "" || args[0] != "install" || args[len(args)-1] != packagePath+"@abc123" {
		t.Errorf("clean build without a repository: dir %q, args %q, %v: want an install of its own commit", dir, args, err)
	}
	for name, tc := range map[string]struct {
		commit   string
		modified bool
	}{"modified": {"abc123", true}, "unknown commit": {"", false}} {
		if _, _, err := sandboxGliaPlan("", tc.commit, tc.modified, "/out/glia"); err == nil || !strings.Contains(err.Error(), "gliaRepo") {
			t.Errorf("%s: err %v, want one that names gliaRepo", name, err)
		}
	}
}

func TestBuildSandboxGliaFromARepositoryIsALinuxBinary(t *testing.T) {
	if testing.Short() {
		t.Skip("builds glia")
	}
	t.Setenv("GLIA_HOME", t.TempDir())
	repo, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	path, sha, err := buildSandboxGlia(config{GliaRepo: repo})
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// ELF magic, 64-bit, and machine type x86-64 at offset 18.
	if !bytes.HasPrefix(data, []byte("\x7fELF\x02")) || data[18] != 0x3e {
		t.Fatalf("%s is not a linux/amd64 executable", path)
	}
	if want, _ := sha256File(path); sha == "" || sha != want {
		t.Errorf("sha %q, want the file's %q", sha, want)
	}
}
