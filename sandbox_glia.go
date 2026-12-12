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

// sandboxGliaSource is the module version to install for the sandbox: the
// commit this glia was built from. A glia built from changed or unknown
// source has no version that can be fetched.
func sandboxGliaSource(commit string, modified bool) (string, error) {
	if commit == "" || modified {
		return "", errors.New("this glia was built from source that is not a pushed commit; install glia with go install " + packagePath + "@latest")
	}
	return packagePath + "@" + commit, nil
}

// buildSandboxGlia returns the path and hash of a linux/amd64 glia: this
// binary itself where it already is one, and otherwise the same commit built
// for the sandbox. The build is kept and reused until glia's commit changes.
func buildSandboxGlia() (path, sha string, err error) {
	// Local builds on other platforms may not have a fetchable commit.
	if path = os.Getenv("GLIA_SANDBOX_BINARY"); path != "" {
		sha, err = sha256File(path)
		return path, sha, err
	}
	if runtime.GOOS == "linux" && runtime.GOARCH == "amd64" {
		if path, err = os.Executable(); err != nil {
			return "", "", err
		}
		sha, err = sha256File(path)
		return path, sha, err
	}
	commit, modified := buildCommit()
	source, err := sandboxGliaSource(commit, modified)
	if err != nil {
		return "", "", err
	}
	out := filepath.Join(home(), "glia-linux-amd64")
	marker := out + ".commit"
	if built, err := os.ReadFile(marker); err == nil && string(built) == commit {
		if sha, err := sha256File(out); err == nil {
			return out, sha, nil
		}
	}
	env, err := goEnv()
	if err != nil {
		return "", "", err
	}
	install := exec.Command("go", "install", "-trimpath", "-ldflags", "-s -w", source)
	install.Dir = os.TempDir()
	install.Env = append(env, "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0", "GOBIN=")
	if msg, err := install.CombinedOutput(); err != nil {
		return "", "", fmt.Errorf("cannot fetch glia at %s, which happens when that commit is not pushed: %s", short(commit), lastLines(string(msg), 3))
	}
	gopath, err := goRun(env, "", "env", "GOPATH")
	if err != nil {
		return "", "", err
	}
	data, err := os.ReadFile(filepath.Join(strings.TrimSpace(gopath), "bin", "linux_amd64", "glia"))
	if err != nil {
		return "", "", err
	}
	if err := os.WriteFile(out, data, 0o755); err != nil {
		return "", "", err
	}
	_ = os.WriteFile(marker, []byte(commit), 0o644)
	sha, err = sha256File(out)
	return out, sha, err
}
