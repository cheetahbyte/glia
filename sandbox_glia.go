package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
)

// The sandbox needs its own glia: the control broker that lets a Crumble bot
// drive a running task is `glia broker`, and it runs next to axon there.

// sandboxGliaPlan says how to get a linux/amd64 glia for the sandbox: by
// building the repository named in the config, or by installing the commit
// this glia was built from. A modified build without a repository has no
// source to build from.
func sandboxGliaPlan(repo, commit string, modified bool, out string) (dir string, args []string, err error) {
	if repo != "" {
		return repo, []string{"build", "-trimpath", "-ldflags", "-s -w", "-o", out, "."}, nil
	}
	if commit == "" || modified {
		return "", nil, errors.New(`this glia was built from changed or unknown source; set "gliaRepo" in the config to its repository`)
	}
	return "", []string{"install", "-trimpath", "-ldflags", "-s -w", packagePath + "@" + commit}, nil
}

// buildSandboxGlia returns the path and hash of a linux/amd64 glia.
func buildSandboxGlia(c config) (path, sha string, err error) {
	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" && c.GliaRepo == "" {
		if path, err = os.Executable(); err != nil {
			return "", "", err
		}
		sha, err = sha256File(path)
		return path, sha, err
	}
	out := filepath.Join(home(), "glia-linux-amd64")
	commit, modified := buildCommit()
	dir, args, err := sandboxGliaPlan(c.GliaRepo, commit, modified, out)
	if err != nil {
		return "", "", err
	}
	marker := out + ".commit"
	if dir == "" {
		if built, err := os.ReadFile(marker); err == nil && string(built) == commit {
			if sha, err := sha256File(out); err == nil {
				return out, sha, nil
			}
		}
	}
	env, err := goEnv()
	if err != nil {
		return "", "", err
	}
	build := exec.Command("go", args...)
	if build.Dir = dir; dir == "" {
		build.Dir = os.TempDir()
	}
	build.Env = append(env, "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0", "GOBIN=")
	if msg, err := build.CombinedOutput(); err != nil {
		if dir == "" {
			return "", "", fmt.Errorf(`cannot fetch glia at %s, which happens when that commit is not pushed; set "gliaRepo" in the config to glia's repository: %s`, short(commit), lastLines(string(msg), 3))
		}
		return "", "", fmt.Errorf("build glia: %s", lastLines(string(msg), 10))
	}
	if dir == "" {
		gopath, err := goRun(env, "", "env", "GOPATH")
		if err != nil {
			return "", "", err
		}
		installed := filepath.Join(strings.TrimSpace(gopath), "bin", "linux_amd64", "glia")
		data, err := os.ReadFile(installed)
		if err != nil {
			return "", "", err
		}
		if err := os.WriteFile(out, data, 0o755); err != nil {
			return "", "", err
		}
		_ = os.WriteFile(marker, []byte(commit), 0o644)
	}
	sha, err = sha256File(out)
	return out, sha, err
}
