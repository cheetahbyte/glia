package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

const remoteCacheRepo = remoteDir + "/cache.git"

type checkpointMeta struct {
	Name         string `json:"name"`
	AxonSHA256   string `json:"axonSha256"`
	GliaSHA256   string `json:"gliaSha256,omitempty"`
	HomeSHA256   string `json:"homeSha256"`
	BaseCommit   string `json:"baseCommit"`
	SetupCommand string `json:"setupCommand"`
	GlobalSetup  bool   `json:"globalSetup"`
}

func checkpointsPath() string { return filepath.Join(home(), "checkpoints.json") }

func loadCheckpoints() map[string]checkpointMeta {
	out := map[string]checkpointMeta{}
	data, err := os.ReadFile(checkpointsPath())
	if err != nil {
		return out
	}
	_ = json.Unmarshal(data, &out)
	return out
}

func saveCheckpoint(meta checkpointMeta) error {
	all := loadCheckpoints()
	all[meta.Name] = meta
	if err := os.MkdirAll(filepath.Dir(checkpointsPath()), 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(all, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(checkpointsPath(), data, 0o600)
}

func deleteCheckpointMeta(name string) {
	all := loadCheckpoints()
	if _, ok := all[name]; !ok {
		return
	}
	delete(all, name)
	if data, err := json.MarshalIndent(all, "", "  "); err == nil {
		_ = os.WriteFile(checkpointsPath(), data, 0o600)
	}
}

// checkpointName returns a stable, Railway-safe checkpoint name for a
// repository's origin, setup command, and target region.
func checkpointName(localRepo, setupCommand, region string) string {
	base := strings.ToLower(filepath.Base(localRepo))
	var clean strings.Builder
	for _, r := range base {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			clean.WriteRune(r)
		case r == '-', r == '_', r == '.':
			clean.WriteByte('-')
		}
		if clean.Len() >= 20 {
			break
		}
	}
	slug := strings.Trim(clean.String(), "-")
	if slug == "" {
		slug = "repo"
	}
	sum := sha256.Sum256([]byte(localRepo + "\x00" + setupCommand + "\x00" + region))
	return "glia-" + slug + "-" + hex.EncodeToString(sum[:4])
}

// setupIsGlobal reports whether setupCommand only installs global toolchains
// (such as `mise use -g go@1.27`) and does not depend on or write into the
// repository working tree.
func setupIsGlobal(setupCommand string) bool {
	if strings.TrimSpace(setupCommand) == "" {
		return true
	}
	for _, part := range strings.Split(setupCommand, "&&") {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		if !strings.HasPrefix(p, "mise use -g ") {
			return false
		}
	}
	return true
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sha256Home(userHome string, names []string) (string, error) {
	h := sha256.New()
	sorted := append([]string(nil), names...)
	sort.Strings(sorted)
	for _, name := range sorted {
		local := filepath.Join(userHome, name)
		resolved, err := filepath.EvalSymlinks(local)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				_, _ = io.WriteString(h, "missing:"+name+"\n")
				continue
			}
			return "", err
		}
		err = filepath.WalkDir(resolved, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if !d.Type().IsRegular() {
				return nil
			}
			rel, _ := filepath.Rel(resolved, path)
			_, _ = io.WriteString(h, name+"/"+filepath.ToSlash(rel)+"\x00")
			f, err := os.Open(path)
			if err != nil {
				return err
			}
			_, copyErr := io.Copy(h, f)
			f.Close()
			return copyErr
		})
		if err != nil {
			return "", err
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
