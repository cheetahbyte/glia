package main

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const (
	somaProtocolHeader  = "Soma-Protocol"
	somaProtocolVersion = "2"
	somaArtifactSHA256  = "Soma-Artifact-SHA256"
	dropboxBundleName   = "bundle"
	dropboxSessionsName = "sessions.tar"
)

var (
	errNoSavedWork   = errors.New("no saved work found on soma")
	errDropboxSHA256 = errors.New("SHA-256 mismatch")
)

// somaEndpoint returns the base URL and bearer token for the user's soma
// server: explicit somaUrl/somaToken from ~/.glia/config.json, else
// ~/.axon/connection.json, else the first "soma" provider in ~/.axon/models.json.
func somaEndpoint(c config) (baseURL, token string, ok bool) {
	if c.SomaURL != "" && c.SomaToken != "" {
		return strings.TrimRight(c.SomaURL, "/"), resolveKey(c.SomaToken), true
	}
	if connData, err := os.ReadFile(filepath.Join(axonHome(), "connection.json")); err == nil {
		var conn struct {
			URL   string `json:"url"`
			Token string `json:"token"`
		}
		if json.Unmarshal(connData, &conn) == nil && conn.URL != "" && conn.Token != "" {
			if tok := resolveKey(conn.Token); tok != "" {
				return strings.TrimRight(conn.URL, "/"), tok, true
			}
		}
	}
	data, err := os.ReadFile(filepath.Join(axonHome(), "models.json"))
	if err != nil {
		return "", "", false
	}
	var models struct {
		Providers map[string]struct {
			API     string `json:"api"`
			BaseURL string `json:"baseUrl"`
			APIKey  string `json:"apiKey"`
		} `json:"providers"`
	}
	if json.Unmarshal(data, &models) != nil {
		return "", "", false
	}
	for _, p := range models.Providers {
		if p.API == "soma" && p.BaseURL != "" && p.APIKey != "" {
			if tok := resolveKey(p.APIKey); tok != "" {
				return strings.TrimRight(p.BaseURL, "/"), tok, true
			}
		}
	}
	return "", "", false
}

func resolveKey(k string) string {
	if env, ok := strings.CutPrefix(k, "$"); ok {
		return os.Getenv(env)
	}
	return k
}

// dropboxUploadScript returns a best-effort shell snippet run inside the
// sandbox after axon finishes: it bundles uncommitted+committed changes and
// the axon session archive and PUTs them to soma's private artifact dropbox so
// work survives Railway's idle sandbox destruction.
func dropboxUploadScript(t task) string {
	dir := ""
	if t.Dir != "" {
		dir = sessionDirName(t.Dir)
	}
	pyUpload := `import os, sys, urllib.request
host, tok, tid, name, path = os.environ.get("SOMA_HOST",""), os.environ.get("SOMA_TOKEN",""), sys.argv[1], sys.argv[2], sys.argv[3]
if not host or not tok or not os.path.isfile(path):
    sys.exit(0)
with open(path, "rb") as f:
    data = f.read()
req = urllib.request.Request(f"http://{host}:7662/v1/artifacts/{tid}/{name}", data=data, method="PUT")
req.add_header("Authorization", "Bearer " + tok)
req.add_header("` + somaProtocolHeader + `", "` + somaProtocolVersion + `")
try:
    urllib.request.urlopen(req, timeout=30).read()
except Exception:
    pass
`
	lines := []string{
		"{",
		"cd " + quote(t.remoteRepo()),
		"c=$(sh -c " + quote(snapshotScript) + " 2>/dev/null || true)",
		`if [ -n "$c" ] && [ "$c" != ` + t.Base + ` ]; then git update-ref refs/glia/out "$c" && git bundle create -q ` + remoteDir + `/out.bundle refs/glia/out ^` + t.Base + ` && python3 -c ` + quote(pyUpload) + " " + quote(t.ID) + " " + quote(dropboxBundleName) + " " + quote(remoteDir+"/out.bundle") + "; fi",
	}
	if dir != "" {
		lines = append(lines,
			"if [ -d "+quote("/root/.axon/sessions/"+dir)+" ]; then tar -cf "+quote(remoteDir+"/sessions.tar")+" -C /root/.axon/sessions "+quote("./"+dir)+" && python3 -c "+quote(pyUpload)+" "+quote(t.ID)+" "+quote(dropboxSessionsName)+" "+quote(remoteDir+"/sessions.tar")+"; fi",
		)
	}
	lines = append(lines, "} >/dev/null 2>&1 || true")
	return strings.Join(lines, "\n")
}

func noSavedWorkError(t task) error {
	if t.Worktree != "" {
		return fmt.Errorf("%w for task %s; work since the last pull is lost", errNoSavedWork, t.ID)
	}
	return fmt.Errorf("%w for task %s", errNoSavedWork, t.ID)
}

func landFetchedWork(t *task, bundle []byte, hasBundle bool, sessions []byte, hasSessions bool) (bool, error) {
	if hasBundle {
		if err := landWork(*t, bundle); err != nil {
			return false, err
		}
	} else {
		step("the sandbox changed no files")
		if t.Worktree != "" {
			if _, err := git(t.localRepo(), "update-ref", t.resultRef(), t.Base); err != nil {
				return false, err
			}
			if err := landWorktreeBranch(*t, ""); err != nil {
				return false, err
			}
		}
	}
	if hasSessions {
		newest, err := importSessions(*t, sessions)
		if err != nil {
			return hasBundle, fmt.Errorf("the work is fetched, the axon session is not: %w", err)
		}
		if newest != "" {
			t.Session = newest
		}
	}
	t.Stopped = true
	t.Fetched = time.Now()
	return hasBundle, saveTask(*t)
}

// fetchFromDropbox downloads a task's bundle and session archive from soma
// after its sandbox has been destroyed, falling back to Crumble Rescue when
// Soma has no saved work or is unreachable.
func fetchFromDropbox(t *task, c config) (bool, error) {
	baseURL, token, ok := somaEndpoint(c)
	if !ok {
		if rc, err := loadRescueConfig(); err == nil {
			return fetchFromRescue(t, rc)
		}
		return false, errors.New("no soma endpoint configured (set somaUrl/somaToken in ~/.glia/config.json or configure a soma provider in ~/.axon/models.json)")
	}
	step("sandbox is gone; fetching saved work from soma")
	bundle, hasBundle, err := getDropboxArtifact(baseURL, token, t.ID, dropboxBundleName)
	if err == nil {
		var sessions []byte
		var hasSessions bool
		sessions, hasSessions, err = getDropboxArtifact(baseURL, token, t.ID, dropboxSessionsName)
		if err == nil {
			if !hasBundle && !hasSessions {
				if rc, rerr := loadRescueConfig(); rerr == nil {
					return fetchFromRescue(t, rc)
				}
				return false, noSavedWorkError(*t)
			}
			return landFetchedWork(t, bundle, hasBundle, sessions, hasSessions)
		}
	}
	if !errors.Is(err, errDropboxSHA256) {
		if rc, rerr := loadRescueConfig(); rerr == nil {
			return fetchFromRescue(t, rc)
		}
	}
	return false, err
}

func getDropboxArtifact(baseURL, token, taskID, name string) ([]byte, bool, error) {
	req, err := http.NewRequest(http.MethodGet, baseURL+"/v1/artifacts/"+taskID+"/"+name, nil)
	if err != nil {
		return nil, false, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(somaProtocolHeader, somaProtocolVersion)
	client := &http.Client{Timeout: 60 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, false, fmt.Errorf("soma artifact %s/%s: HTTP %d: %s", taskID, name, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, err
	}
	if want := strings.TrimSpace(resp.Header.Get(somaArtifactSHA256)); want != "" {
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); got != want {
			return nil, false, fmt.Errorf("soma artifact %s/%s: %w", taskID, name, errDropboxSHA256)
		}
	}
	return data, true, nil
}

func deleteFromDropbox(t task, c config) {
	baseURL, token, ok := somaEndpoint(c)
	if !ok {
		return
	}
	req, err := http.NewRequest(http.MethodDelete, baseURL+"/v1/artifacts/"+t.ID, nil)
	if err != nil {
		return
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set(somaProtocolHeader, somaProtocolVersion)
	client := &http.Client{Timeout: 10 * time.Second}
	if resp, err := client.Do(req); err == nil {
		resp.Body.Close()
	}
}
