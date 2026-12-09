package main

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
)

type recordedRescueReq struct {
	Method string
	Path   string
	Auth   string
	SHA256 string
	Body   []byte
}

type mockRescueServer struct {
	mu              sync.Mutex
	connStatus      int
	taskStatus      int
	completeStatus  int
	validConnToken  string
	uploadToken     string
	controlToken    string
	artifacts       map[string]map[string][]byte // tid -> name -> bytes
	artifactSHA     map[string]map[string]string // tid -> name -> sha256 header override
	requests        []recordedRescueReq
	completed       map[string]string // tid -> sessionId
	restored        map[string]bool
	forceRedirectTo string
}

func newMockRescueServer(t *testing.T) (*httptest.Server, *mockRescueServer) {
	t.Helper()
	m := &mockRescueServer{
		connStatus:     http.StatusOK,
		taskStatus:     http.StatusCreated,
		completeStatus: http.StatusOK,
		validConnToken: "acct_1.connsecret",
		uploadToken:    "acct_1.uploadsecret",
		controlToken:   "acct_1.controlsecret",
		artifacts:      map[string]map[string][]byte{},
		artifactSHA:    map[string]map[string]string{},
		completed:      map[string]string{},
		restored:       map[string]bool{},
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		defer m.mu.Unlock()
		m.requests = append(m.requests, recordedRescueReq{
			Method: r.Method,
			Path:   r.URL.Path,
			Auth:   r.Header.Get("Authorization"),
			SHA256: r.Header.Get(rescueArtifactSHA256),
			Body:   body,
		})
		if m.forceRedirectTo != "" {
			http.Redirect(w, r, m.forceRedirectTo, http.StatusFound)
			return
		}
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/rescue/connection":
			if m.connStatus != http.StatusOK {
				w.WriteHeader(m.connStatus)
				return
			}
			if r.Header.Get("Authorization") != "Bearer "+m.validConnToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"active"}`))
		case r.Method == http.MethodPost && r.URL.Path == "/v1/rescue/tasks":
			if m.taskStatus != http.StatusCreated {
				w.WriteHeader(m.taskStatus)
				return
			}
			if r.Header.Get("Authorization") != "Bearer "+m.validConnToken {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			var req rescueTaskRequest
			if err := json.Unmarshal(body, &req); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(rescueTaskResponse{
				ID:           "rtask_1",
				GliaTaskID:   req.GliaTaskID,
				UploadToken:  m.uploadToken,
				ControlToken: m.controlToken,
				Driver:       "user",
				ControlEpoch: 1,
				Execution:    "glia",
				SaveState:    "none",
			})
		case strings.HasPrefix(r.URL.Path, "/v1/rescue/tasks/"):
			rest := strings.TrimPrefix(r.URL.Path, "/v1/rescue/tasks/")
			parts := strings.Split(rest, "/")
			if len(parts) == 3 && parts[1] == "artifacts" && r.Method == http.MethodPut {
				if r.Header.Get("Authorization") != "Bearer "+m.uploadToken {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				tid, name := parts[0], parts[2]
				sum := sha256.Sum256(body)
				hexSum := hex.EncodeToString(sum[:])
				if got := strings.TrimSpace(r.Header.Get(rescueArtifactSHA256)); got != "" && !strings.EqualFold(got, hexSum) {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if m.artifacts[tid] == nil {
					m.artifacts[tid] = map[string][]byte{}
				}
				m.artifacts[tid][name] = append([]byte(nil), body...)
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"name":   name,
					"sha256": hexSum,
					"size":   len(body),
				})
				return
			}
			if len(parts) == 3 && parts[1] == "artifacts" && r.Method == http.MethodGet {
				if r.Header.Get("Authorization") != "Bearer "+m.validConnToken {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				tid, name := parts[0], parts[2]
				data, ok := m.artifacts[tid][name]
				if !ok {
					w.WriteHeader(http.StatusNotFound)
					return
				}
				digest := m.artifactSHA[tid][name]
				if digest == "" {
					sum := sha256.Sum256(data)
					digest = hex.EncodeToString(sum[:])
				}
				w.Header().Set(rescueArtifactSHA256, digest)
				_, _ = w.Write(data)
				return
			}
			if len(parts) == 2 && parts[1] == "complete" && r.Method == http.MethodPost {
				if r.Header.Get("Authorization") != "Bearer "+m.uploadToken {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				if m.completeStatus != http.StatusOK {
					w.WriteHeader(m.completeStatus)
					return
				}
				var req struct {
					SessionID string `json:"sessionId"`
				}
				_ = json.Unmarshal(body, &req)
				m.completed[parts[0]] = req.SessionID
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(map[string]any{
					"saveState": "saved",
					"savedAt":   "2026-12-07T16:30:00Z",
					"driver":    "user",
					"execution": "glia",
				})
				return
			}
			if len(parts) == 2 && parts[1] == "restored" && r.Method == http.MethodPost {
				if r.Header.Get("Authorization") != "Bearer "+m.validConnToken {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				m.restored[parts[0]] = true
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv, m
}

func requirePython3(t *testing.T) {
	t.Helper()
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 is unavailable")
	}
}

func snapshotWorkingFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	files := map[string][]byte{}
	err := filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && d.Name() == ".git" {
			return filepath.SkipDir
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			return err
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		files[filepath.ToSlash(rel)] = data
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

func runShellScript(t *testing.T, dir string, extraEnv []string, script string) ([]byte, error) {
	t.Helper()
	cmd := exec.Command("sh", "-c", script)
	cmd.Dir = dir
	if extraEnv != nil {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	return cmd.CombinedOutput()
}

func TestRescueURLValidationAndConfigPermissions(t *testing.T) {
	root := worktreeEnv(t)

	for _, okURL := range []string{
		"https://crumble.example.com",
		"https://crumble.example.com/",
		"http://localhost:3000",
		"http://127.0.0.1:8080/",
		"http://[::1]:8080",
	} {
		if _, err := validateRescueURL(okURL); err != nil {
			t.Errorf("validateRescueURL(%q) unexpected error: %v", okURL, err)
		}
	}

	for _, badURL := range []string{
		"",
		"http://crumble.example.com",
		"http://127.0.0.2:8080",
		"http://localhost.evil.com",
		"http://user:pass@localhost:8080",
		"https://crumble.example.com?foo=bar",
		"https://crumble.example.com#frag",
		"ftp://crumble.example.com",
	} {
		if _, err := validateRescueURL(badURL); err == nil {
			t.Errorf("validateRescueURL(%q) expected error, got nil", badURL)
		}
	}

	want := rescueConfig{URL: "https://crumble.example.com", Token: "acct_1.secret"}
	if err := saveRescueConfig(want); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(rescueConfigPath())
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("rescue.json perm = %o, want 0600", perm)
	}
	got, err := loadRescueConfig()
	if err != nil || got != want {
		t.Fatalf("loadRescueConfig = (%+v, %v), want (%+v, nil)", got, err, want)
	}
	if err := removeRescueConfig(); err != nil {
		t.Fatal(err)
	}
	if _, err := loadRescueConfig(); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("after remove loadRescueConfig = %v, want ErrNotExist", err)
	}
	_ = root
}

func TestRescueCommandConnectStatusDisconnectAndTokenRedaction(t *testing.T) {
	worktreeEnv(t)
	srv, m := newMockRescueServer(t)

	out, err := wtOutput(t, func() error {
		return rescueCommand([]string{"status"})
	})
	if err != nil || !strings.Contains(out, "not connected") {
		t.Fatalf("status disconnected = %q, %v", out, err)
	}

	out, err = wtOutput(t, func() error {
		return rescueCommand([]string{"connect", srv.URL, m.validConnToken})
	})
	if err != nil {
		t.Fatalf("connect failed: %v", err)
	}
	if strings.Contains(out, m.validConnToken) {
		t.Fatalf("connect output leaked token: %q", out)
	}
	if !strings.Contains(out, srv.URL) {
		t.Fatalf("connect output missing url: %q", out)
	}

	out, err = wtOutput(t, func() error {
		return rescueCommand([]string{"status"})
	})
	if err != nil {
		t.Fatalf("status connected failed: %v", err)
	}
	if strings.Contains(out, m.validConnToken) {
		t.Fatalf("status output leaked token: %q", out)
	}
	if !strings.Contains(out, srv.URL) {
		t.Fatalf("status output missing url: %q", out)
	}

	out, err = wtOutput(t, func() error {
		return rescueCommand([]string{"disconnect"})
	})
	if err != nil || !strings.Contains(out, "disconnected") {
		t.Fatalf("disconnect = %q, %v", out, err)
	}
	if _, err := os.Stat(rescueConfigPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rescue.json still exists after disconnect: %v", err)
	}
}

// Acceptance Test 1: Save while connected, not delegated.
func TestRescueSaveWhileConnectedNotDelegated(t *testing.T) {
	requirePython3(t)
	root := worktreeEnv(t)
	srv, m := newMockRescueServer(t)

	if err := rescueCommand([]string{"connect", srv.URL, m.validConnToken}); err != nil {
		t.Fatal(err)
	}

	repo := wtRepo(t, root, "sandbox-repo")
	base := wtGit(t, repo, "rev-parse", "HEAD")
	writeDownloadTestFile(t, filepath.Join(repo, ".gitignore"), []byte(".crumble/\n"))
	wtCommit(t, repo, "gitignore", map[string]string{
		".gitignore": ".crumble/\n",
		"tracked":    "base\n",
	})
	base = wtGit(t, repo, "rev-parse", "HEAD")

	// Workspace edits: modified tracked file, untracked file, gitignored .crumble/notes.md.
	writeDownloadTestFile(t, filepath.Join(repo, "tracked"), []byte("modified tracked\n"))
	writeDownloadTestFile(t, filepath.Join(repo, "untracked.go"), []byte("package main\n"))
	writeDownloadTestFile(t, filepath.Join(repo, ".crumble", "notes.md"), []byte("# Workspace notes\nkeep me\n"))

	// Axon session artifacts (.jsonl + .blobs/ image + .handoff.md).
	sdir := filepath.Join(axonHome(), "sessions", sessionDirName(repo))
	sessionID := "sess-1"
	jsonlContent := "{\"kind\":\"session\",\"id\":\"sess-1\"}\n{\"kind\":\"message\",\"text\":\"done\"}\n"
	blobContent := []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n', 1, 2, 3, 4}
	handoffContent := "# Handoff\nCompleted task.\n"
	writeDownloadTestFile(t, filepath.Join(sdir, "2026-12-07T16-00-00_"+sessionID+".jsonl"), []byte(jsonlContent))
	writeDownloadTestFile(t, filepath.Join(sdir, sessionID+".blobs", "screenshot.png"), blobContent)
	writeDownloadTestFile(t, filepath.Join(sdir, sessionID+".handoff.md"), []byte(handoffContent))
	writeDownloadTestFile(t, filepath.Join(sdir, "ignored.txt"), []byte("should not tar"))
	if err := os.Symlink(filepath.Join(repo, "tracked"), filepath.Join(sdir, "2026-12-07T16-00-01_evil.jsonl")); err != nil {
		t.Fatal(err)
	}

	tk := task{
		ID:      "task-accept-1",
		Repo:    repo,
		Dir:     repo,
		Base:    base,
		Session: sessionID,
		Prompt:  "implement feature",
	}

	uploadTok, controlTok, err := registerRescueTask(tk)
	if err != nil {
		t.Fatalf("registerRescueTask: %v", err)
	}
	if uploadTok != m.uploadToken || controlTok != m.controlToken {
		t.Fatalf("tokens = (%q, %q), want (%q, %q)", uploadTok, controlTok, m.uploadToken, m.controlToken)
	}

	remoteScratch := filepath.Join(root, "remote-glia")
	out, err := runShellScript(t, repo, []string{
		"CRUMBLE_RESCUE_URL=" + srv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=" + uploadTok,
		"GLIA_REMOTE_DIR=" + remoteScratch,
	}, rescueUploadScript(tk))
	if err != nil {
		t.Fatalf("rescueUploadScript failed: %v\n%s", err, out)
	}
	if len(out) != 0 {
		t.Fatalf("rescueUploadScript emitted unexpected stdout/stderr: %q", string(out))
	}

	// Verify durable receipt.
	receiptPath := filepath.Join(remoteScratch, "rescue.saved")
	receiptBytes, err := os.ReadFile(receiptPath)
	if err != nil {
		t.Fatalf("durable receipt missing: %v", err)
	}
	var receipt struct {
		SaveState string `json:"saveState"`
		Driver    string `json:"driver"`
		Execution string `json:"execution"`
	}
	if err := json.Unmarshal(receiptBytes, &receipt); err != nil {
		t.Fatalf("invalid receipt JSON: %v", err)
	}
	if receipt.SaveState != "saved" || receipt.Driver != "user" || receipt.Execution != "glia" {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if got := m.completed[tk.ID]; got != sessionID {
		t.Fatalf("completed sessionId = %q, want %q", got, sessionID)
	}
	if _, ok := m.artifacts[tk.ID]["bundle"]; !ok {
		t.Fatal("missing uploaded bundle")
	}
	sessionsTar, ok := m.artifacts[tk.ID]["sessions.tar"]
	if !ok {
		t.Fatal("missing uploaded sessions.tar")
	}

	// Verify SHA-256 headers and zero control events.
	var paths []string
	for _, req := range m.requests {
		paths = append(paths, req.Method+" "+req.Path)
		if strings.Contains(req.Path, "control") || strings.Contains(req.Path, "delegate") {
			t.Fatalf("unexpected bot control event: %s %s", req.Method, req.Path)
		}
		if req.Method == http.MethodPut {
			sum := sha256.Sum256(req.Body)
			if req.SHA256 != hex.EncodeToString(sum[:]) {
				t.Fatalf("SHA-256 header mismatch on %s: got %q, want %x", req.Path, req.SHA256, sum)
			}
			if req.Auth != "Bearer "+uploadTok {
				t.Fatalf("PUT %s used auth %q, want uploadToken", req.Path, req.Auth)
			}
		}
	}
	for _, want := range []string{
		"POST /v1/rescue/tasks",
		"PUT /v1/rescue/tasks/" + tk.ID + "/artifacts/bundle",
		"PUT /v1/rescue/tasks/" + tk.ID + "/artifacts/sessions.tar",
		"POST /v1/rescue/tasks/" + tk.ID + "/complete",
	} {
		if !slices.Contains(paths, want) {
			t.Fatalf("missing request %q in %v", want, paths)
		}
	}

	// Verify sessions.tar contents.
	tr := tar.NewReader(bytes.NewReader(sessionsTar))
	tarData := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		content, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		tarData[hdr.Name] = content
	}
	prefix := sessionDirName(repo) + "/"
	for _, want := range []string{
		prefix + "2026-12-07T16-00-00_" + sessionID + ".jsonl",
		prefix + sessionID + ".blobs/screenshot.png",
		prefix + sessionID + ".handoff.md",
	} {
		if _, ok := tarData[want]; !ok {
			t.Fatalf("sessions.tar missing %q; got keys %v", want, tarData)
		}
	}
	if !bytes.Equal(tarData[prefix+sessionID+".blobs/screenshot.png"], blobContent) {
		t.Fatalf("blob bytes mismatch in sessions.tar")
	}
	for _, unexpected := range []string{
		prefix + "ignored.txt",
		prefix + "2026-12-07T16-00-01_evil.jsonl",
	} {
		if _, ok := tarData[unexpected]; ok {
			t.Fatalf("sessions.tar unexpectedly included %q", unexpected)
		}
	}

	// Verify real git index was untouched (tracked is still modified, untracked still untracked).
	if st := wtGit(t, repo, "status", "--short"); !strings.Contains(st, " M tracked") || !strings.Contains(st, "?? untracked.go") {
		t.Fatalf("real index/working tree altered by snapshot: %q", st)
	}
}

// Acceptance Test 2: Secret denylist & D1 asset allowlist.
func TestRescueSecretDenylistAndAssetAllowlist(t *testing.T) {
	requirePython3(t)
	root := worktreeEnv(t)
	srv, m := newMockRescueServer(t)

	repo := wtRepo(t, root, "denylist-repo")
	writeDownloadTestFile(t, filepath.Join(repo, ".gitignore"), []byte(strings.Join([]string{
		".env",
		"secret.pem",
		"priv.key",
		"build/",
		".crumble/",
		".env.local",
	}, "\n")+"\n"))
	writeDownloadTestFile(t, filepath.Join(repo, ".glia.json"), []byte(`{"copy": [".env.local", "copied-unignored.txt", "copied-dir"]}`))
	writeDownloadTestFile(t, filepath.Join(repo, "copied-tracked.txt"), []byte("clean-template\n"))
	wtCommit(t, repo, "base with gitignore", map[string]string{
		".gitignore":         ".env\nsecret.pem\npriv.key\nbuild/\n.crumble/\n.env.local\n",
		".glia.json":         `{"copy": [".env.local", "copied-unignored.txt", "copied-dir", "copied-tracked.txt"]}`,
		"copied-tracked.txt": "clean-template\n",
		"tracked":            "base\n",
	})
	base := wtGit(t, repo, "rev-parse", "HEAD")

	// Allowed source files + D1 allowlisted single file.
	writeDownloadTestFile(t, filepath.Join(repo, "src", "main.go"), []byte("package main\n"))
	writeDownloadTestFile(t, filepath.Join(repo, ".crumble", "notes.md"), []byte("safe workspace notes\n"))

	// Disallowed gitignored files + ignored directories.
	writeDownloadTestFile(t, filepath.Join(repo, ".env"), []byte("SECRET=1\n"))
	writeDownloadTestFile(t, filepath.Join(repo, ".env.local"), []byte("LOCAL=1\n"))
	writeDownloadTestFile(t, filepath.Join(repo, "secret.pem"), []byte("PRIVATE KEY"))
	writeDownloadTestFile(t, filepath.Join(repo, "priv.key"), []byte("PRIVATE KEY"))
	writeDownloadTestFile(t, filepath.Join(repo, "build", "app.bin"), []byte("binary"))
	writeDownloadTestFile(t, filepath.Join(repo, ".crumble", "other.txt"), []byte("must not sweep dir"))
	writeDownloadTestFile(t, filepath.Join(repo, ".crumble", ".env"), []byte("CRUMBLE_SECRET=1"))

	// Disallowed untracked NON-ignored secret files & .glia.json copy paths.
	unignoredSecrets := []string{
		"sub/.env",
		".env.production",
		"certs/prod.pem",
		"keys/api.key",
		"cert.p12",
		"cert.pfx",
		"store.jks",
		"app.keystore",
		"vault.kdbx",
		"id_rsa",
		"id_ed25519.pub",
		"id_ecdsa",
		"id_dsa",
		".secret.key.1",
		".ssh/id_ed25519",
		".gnupg/secring.gpg",
		"auth.json",
		"mcp-auth.json",
		"models.json",
		"credentials.json",
		"gcp.credentials.json",
		".auth-secret",
		"server-token",
		".netrc",
		".npmrc",
		".pypirc",
		".docker/config.json",
		".aws/credentials",
		".kube/config",
		".config/gh/hosts.yml",
		".glia/config.json",
		"my-service-account-prod.json",
		".desktop/chromium/Cookies",
		"data/store.sqlite",
		"data/store.sqlite-wal",
		"copied-unignored.txt",
		"copied-dir/token.txt",
	}
	for _, rel := range unignoredSecrets {
		writeDownloadTestFile(t, filepath.Join(repo, filepath.FromSlash(rel)), []byte("secret:"+rel))
	}
	// Modified tracked file listed in .glia.json copy must not persist local overwrite.
	writeDownloadTestFile(t, filepath.Join(repo, "copied-tracked.txt"), []byte("overwritten-with-secret\n"))

	tk := task{ID: "task-accept-2", Repo: repo, Dir: repo, Base: base}
	remoteScratch := filepath.Join(root, "remote-glia")
	out, err := runShellScript(t, repo, []string{
		"CRUMBLE_RESCUE_URL=" + srv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=" + m.uploadToken,
		"GLIA_REMOTE_DIR=" + remoteScratch,
	}, rescueUploadScript(tk))
	if err != nil {
		t.Fatalf("rescueUploadScript failed: %v\n%s", err, out)
	}

	m.mu.Lock()
	bundle := m.artifacts[tk.ID]["bundle"]
	m.mu.Unlock()
	if len(bundle) == 0 {
		t.Fatal("missing uploaded bundle")
	}

	// Land bundle into a clean clone and inspect exact tree entries.
	inspect := wtRepo(t, root, "inspect")
	wtGit(t, inspect, "fetch", "-q", repo, base)
	wtGit(t, inspect, "update-ref", "HEAD", base)
	wtGit(t, inspect, "read-tree", "--reset", "-u", "HEAD")

	bundleFile := filepath.Join(root, "inspect.bundle")
	if err := os.WriteFile(bundleFile, bundle, 0o600); err != nil {
		t.Fatal(err)
	}
	wtGit(t, inspect, "-c", "fetch.fsckObjects=true", "fetch", "-q", bundleFile, "+refs/glia/out:refs/glia/inspect/result")
	treeFiles := strings.Split(wtGit(t, inspect, "ls-tree", "-r", "--name-only", "refs/glia/inspect/result"), "\n")

	for _, want := range []string{"src/main.go", ".crumble/notes.md"} {
		if !slices.Contains(treeFiles, want) {
			t.Fatalf("bundle missing allowed file %q; got %v", want, treeFiles)
		}
	}
	forbidden := append([]string{
		".env", ".env.local", "secret.pem", "priv.key", "build/app.bin",
		".crumble/other.txt", ".crumble/.env",
	}, unignoredSecrets...)
	for _, bad := range forbidden {
		if slices.Contains(treeFiles, bad) {
			t.Fatalf("bundle leaked forbidden file %q", bad)
		}
	}
	// Modified copy-listed tracked file must stay at clean-template, not overwritten-with-secret.
	gotTracked := wtGit(t, inspect, "show", "refs/glia/inspect/result:copied-tracked.txt")
	if gotTracked != "clean-template" {
		t.Fatalf("copied-tracked.txt = %q, want clean-template", gotTracked)
	}
}

// Acceptance Test 3: Restore after sandbox deleted & Soma evicted.
func TestRescueRestoreAfterSandboxDeletedAndSomaEvicted(t *testing.T) {
	requirePython3(t)
	root := worktreeEnv(t)
	rescueSrv, rescueMock := newMockRescueServer(t)

	// Connect Rescue.
	if err := rescueCommand([]string{"connect", rescueSrv.URL, rescueMock.validConnToken}); err != nil {
		t.Fatal(err)
	}

	// Origin repo at base commit.
	origin := wtRepo(t, root, "origin")
	writeDownloadTestFile(t, filepath.Join(origin, ".gitignore"), []byte(".crumble/\n"))
	wtCommit(t, origin, "add gitignore", map[string]string{
		".gitignore": ".crumble/\n",
		"tracked":    "base\n",
	})
	base := wtGit(t, origin, "rev-parse", "HEAD")

	// Prepare sandbox clone and an independent live-pull clone at the exact same workspace path/state.
	sandboxRepo := filepath.Join(root, "sandbox")
	wtGit(t, root, "clone", "-q", origin, sandboxRepo)
	wtGit(t, sandboxRepo, "config", "user.name", "Test")
	wtGit(t, sandboxRepo, "config", "user.email", "test@localhost")
	wtCommit(t, sandboxRepo, "sandbox commit", map[string]string{
		".gitignore":    ".crumble/\n",
		"tracked":       "committed\n",
		"committed.txt": "committed file\n",
	})
	writeDownloadTestFile(t, filepath.Join(sandboxRepo, "tracked"), []byte("uncommitted edit\n"))
	writeDownloadTestFile(t, filepath.Join(sandboxRepo, "untracked.txt"), []byte("brand new untracked\n"))
	writeDownloadTestFile(t, filepath.Join(sandboxRepo, ".crumble", "notes.md"), []byte("# Notes\nfrom sandbox\n"))

	// Capture live-pull result from live sandbox before sandbox deletion.
	liveBundleOut, err := runShellScript(t, sandboxRepo, nil, rescueSnapshotScript(nil))
	if err != nil {
		t.Fatalf("live snapshot failed: %v\n%s", err, liveBundleOut)
	}
	liveSnapshot := strings.TrimSpace(string(liveBundleOut))
	wtGit(t, sandboxRepo, "update-ref", "refs/glia/out", liveSnapshot)
	liveBundlePath := filepath.Join(root, "live.bundle")
	wtGit(t, sandboxRepo, "bundle", "create", "-q", liveBundlePath, "refs/glia/out", "^"+base)
	liveBundle, err := os.ReadFile(liveBundlePath)
	if err != nil {
		t.Fatal(err)
	}
	liveClone := filepath.Join(root, "live-clone")
	wtGit(t, root, "clone", "-q", origin, liveClone)
	liveTask := task{ID: "live-task", Repo: liveClone, Dir: liveClone, Base: base}
	if err := landWork(liveTask, liveBundle); err != nil {
		t.Fatal(err)
	}
	if err := applyWork(&liveTask); err != nil {
		t.Fatal(err)
	}

	// Create Axon session in sandbox AXON_HOME (using restoreClone's Dir as task.Dir so sessionDirName matches).
	restoreClone := filepath.Join(root, "restore-clone")
	wtGit(t, root, "clone", "-q", origin, restoreClone)
	sandboxAxon := filepath.Join(root, "sandbox-axon")
	sessionID := "sess-restore"
	jsonlName := "2026-12-07T16-10-00_" + sessionID + ".jsonl"
	jsonlBody := []byte("{\"kind\":\"session\",\"id\":\"" + sessionID + "\"}\n{\"kind\":\"message\",\"text\":\"restored\"}\n")
	blobBody := []byte{0x89, 'P', 'N', 'G', 0, 1, 2, 3}
	handoffBody := []byte("# Handoff\nSaved via Rescue.\n")
	sandboxSessionDir := filepath.Join(sandboxAxon, "sessions", sessionDirName(restoreClone))
	writeDownloadTestFile(t, filepath.Join(sandboxSessionDir, jsonlName), jsonlBody)
	writeDownloadTestFile(t, filepath.Join(sandboxSessionDir, sessionID+".blobs", "pic.png"), blobBody)
	writeDownloadTestFile(t, filepath.Join(sandboxSessionDir, sessionID+".handoff.md"), handoffBody)

	// Upload from sandbox to Rescue server.
	tk := task{ID: "task-accept-3", Repo: sandboxRepo, Dir: restoreClone, Base: base, Session: sessionID}
	uploadTok, _, err := registerRescueTask(tk)
	if err != nil {
		t.Fatal(err)
	}
	out, err := runShellScript(t, sandboxRepo, []string{
		"AXON_HOME=" + sandboxAxon,
		"CRUMBLE_RESCUE_URL=" + rescueSrv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=" + uploadTok,
		"GLIA_REMOTE_DIR=" + filepath.Join(root, "remote-glia"),
	}, rescueUploadScript(tk))
	if err != nil {
		t.Fatalf("rescueUploadScript failed: %v\n%s", err, out)
	}

	// Delete the original sandbox repo and sandbox AXON_HOME completely.
	if err := os.RemoveAll(sandboxRepo); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(sandboxAxon); err != nil {
		t.Fatal(err)
	}

	// Start a localhost mock Soma server returning 404 (artifacts evicted).
	somaEvictedCalls := 0
	somaSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		somaEvictedCalls++
		w.WriteHeader(http.StatusNotFound)
	}))
	defer somaSrv.Close()

	// Fresh laptop AXON_HOME.
	laptopAxon := filepath.Join(root, "laptop-axon")
	t.Setenv("AXON_HOME", laptopAxon)

	restoreTask := task{ID: tk.ID, Repo: restoreClone, Dir: restoreClone, Base: base}
	quiet = true
	hasBundle, err := fetchFromDropbox(&restoreTask, config{SomaURL: somaSrv.URL, SomaToken: "soma-tok"})
	if err != nil || !hasBundle {
		t.Fatalf("fetchFromDropbox rescue fallback = (%v, %v), want (true, nil)", hasBundle, err)
	}
	if somaEvictedCalls == 0 {
		t.Fatal("expected fetchFromDropbox to query Soma before falling back to Rescue")
	}
	if err := applyWork(&restoreTask); err != nil {
		t.Fatalf("applyWork after rescue: %v", err)
	}

	// (a) Tree diff against live-pull result is empty.
	wtGit(t, restoreClone, "-c", "fetch.fsckObjects=true", "fetch", "-q", liveBundlePath, "+refs/glia/out:refs/glia/live-pull/result")
	if diff := wtGit(t, restoreClone, "diff", "refs/glia/live-pull/result", restoreTask.resultRef()); diff != "" {
		t.Fatalf("result ref diff against live pull is non-empty:\n%s", diff)
	}
	liveFiles := snapshotWorkingFiles(t, liveClone)
	restoredFiles := snapshotWorkingFiles(t, restoreClone)
	if len(liveFiles) != len(restoredFiles) {
		t.Fatalf("working file count mismatch: restored=%v live=%v", restoredFiles, liveFiles)
	}
	for rel, wantBytes := range liveFiles {
		gotBytes, ok := restoredFiles[rel]
		if !ok || !bytes.Equal(gotBytes, wantBytes) {
			t.Fatalf("working file %s differs after restore: ok=%v got=%q want=%q", rel, ok, gotBytes, wantBytes)
		}
	}

	// (b) Explicit content checks for untracked, modified tracked, and .crumble/notes.md.
	if got, _ := os.ReadFile(filepath.Join(restoreClone, "untracked.txt")); string(got) != "brand new untracked\n" {
		t.Fatalf("untracked.txt = %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(restoreClone, "tracked")); string(got) != "uncommitted edit\n" {
		t.Fatalf("tracked = %q", got)
	}
	if got, _ := os.ReadFile(filepath.Join(restoreClone, ".crumble", "notes.md")); string(got) != "# Notes\nfrom sandbox\n" {
		t.Fatalf(".crumble/notes.md = %q", got)
	}

	// (c) Imported Axon session .jsonl + .blobs + .handoff.md match original.
	restoredSessionDir := filepath.Join(laptopAxon, "sessions", sessionDirName(restoreClone))
	if got, err := os.ReadFile(filepath.Join(restoredSessionDir, jsonlName)); err != nil || !bytes.Equal(got, jsonlBody) {
		t.Fatalf("restored jsonl = (%q, %v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(restoredSessionDir, sessionID+".blobs", "pic.png")); err != nil || !bytes.Equal(got, blobBody) {
		t.Fatalf("restored blob = (%v, %v)", got, err)
	}
	if got, err := os.ReadFile(filepath.Join(restoredSessionDir, sessionID+".handoff.md")); err != nil || !bytes.Equal(got, handoffBody) {
		t.Fatalf("restored handoff = (%q, %v)", got, err)
	}

	// Verify /restored was notified.
	rescueMock.mu.Lock()
	wasRestored := rescueMock.restored[tk.ID]
	rescueMock.mu.Unlock()
	if !wasRestored {
		t.Fatal("expected POST /v1/rescue/tasks/{tid}/restored notification")
	}

	// Sub-check: Soma unreachable (server closed) also falls back to Rescue.
	somaSrv.Close()
	unreachableClone := filepath.Join(root, "unreachable-clone")
	wtGit(t, root, "clone", "-q", origin, unreachableClone)
	t.Setenv("AXON_HOME", filepath.Join(root, "laptop-axon-2"))
	unreachableTask := task{ID: tk.ID, Repo: unreachableClone, Dir: unreachableClone, Base: base}
	if ok, err := fetchFromDropbox(&unreachableTask, config{SomaURL: somaSrv.URL, SomaToken: "soma-tok"}); err != nil || !ok {
		t.Fatalf("unreachable Soma fallback = (%v, %v), want (true, nil)", ok, err)
	}

	// Sub-check: Corrupt X-Rescue-SHA256 from Rescue fails without mutating clean repo.
	rescueMock.mu.Lock()
	rescueMock.artifactSHA[tk.ID] = map[string]string{"bundle": "0000"}
	rescueMock.mu.Unlock()
	corruptClone := filepath.Join(root, "corrupt-clone")
	wtGit(t, root, "clone", "-q", origin, corruptClone)
	corruptTask := task{ID: tk.ID, Repo: corruptClone, Dir: corruptClone, Base: base}
	if _, err := fetchFromDropbox(&corruptTask, config{SomaURL: somaSrv.URL, SomaToken: "soma-tok"}); !errors.Is(err, errRescueSHA256) {
		t.Fatalf("corrupt rescue artifact = %v, want errRescueSHA256", err)
	}
}

// Acceptance Test 4: Fail closed (unconnected, revoked/401, redirects).
func TestRescueFailClosed(t *testing.T) {
	requirePython3(t)
	root := worktreeEnv(t)
	srv, m := newMockRescueServer(t)

	// 4a. Without rescue.json -> zero requests hit Crumble.
	repo := wtRepo(t, root, "fail-closed-repo")
	base := wtGit(t, repo, "rev-parse", "HEAD")
	writeDownloadTestFile(t, filepath.Join(repo, "work.txt"), []byte("change\n"))
	tk := task{ID: "task-accept-4", Repo: repo, Dir: repo, Base: base}

	upTok, ctrlTok, err := registerRescueTask(tk)
	if err != nil || upTok != "" || ctrlTok != "" {
		t.Fatalf("unconnected registerRescueTask = (%q, %q, %v), want empty nil", upTok, ctrlTok, err)
	}
	remoteScratch := filepath.Join(root, "remote-glia")
	if out, err := runShellScript(t, repo, []string{"GLIA_REMOTE_DIR=" + remoteScratch}, rescueUploadScript(tk)); err != nil {
		t.Fatalf("unconnected rescueUploadScript failed: %v\n%s", err, out)
	}
	m.mu.Lock()
	reqCount := len(m.requests)
	m.mu.Unlock()
	if reqCount != 0 {
		t.Fatalf("unconnected made %d requests to Crumble, want 0", reqCount)
	}

	// 4b. Revoked / 401 connection: glia rescue connect refuses to save rescue.json.
	m.mu.Lock()
	m.connStatus = http.StatusUnauthorized
	m.mu.Unlock()
	if err := rescueCommand([]string{"connect", srv.URL, "acct_1.bad"}); err == nil {
		t.Fatal("expected glia rescue connect to fail on 401")
	}
	if _, err := os.Stat(rescueConfigPath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("rescue.json created despite 401: %v", err)
	}

	// Save a valid-looking config that gets 401 on POST /v1/rescue/tasks -> registerRescueTask fails closed.
	m.mu.Lock()
	m.connStatus = http.StatusOK
	m.taskStatus = http.StatusUnauthorized
	m.mu.Unlock()
	if err := rescueCommand([]string{"connect", srv.URL, m.validConnToken}); err != nil {
		t.Fatal(err)
	}
	upTok, ctrlTok, err = registerRescueTask(tk)
	if err == nil || upTok != "" || ctrlTok != "" {
		t.Fatalf("401 registerRescueTask = (%q, %q, %v), want error and empty tokens", upTok, ctrlTok, err)
	}

	// rescueUploadScript with bad uploadToken fails without recording durable receipt.
	out, err := runShellScript(t, repo, []string{
		"CRUMBLE_RESCUE_URL=" + srv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=acct_1.revoked",
		"GLIA_REMOTE_DIR=" + remoteScratch,
	}, rescueUploadScript(tk))
	if err == nil {
		t.Fatalf("expected rescueUploadScript to fail on 401, output=%s", out)
	}
	if _, statErr := os.Stat(filepath.Join(remoteScratch, "rescue.saved")); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("durable receipt written despite 401: %v", statErr)
	}

	// 4c. Redirects must never be followed.
	targetHit := false
	redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		targetHit = true
		w.WriteHeader(http.StatusOK)
	}))
	defer redirectTarget.Close()

	m.mu.Lock()
	m.forceRedirectTo = redirectTarget.URL
	m.mu.Unlock()

	if _, err := verifyRescueConnection(srv.URL, m.validConnToken); err == nil {
		t.Fatal("expected connect to fail on redirect")
	}
	if _, _, err := registerRescueTask(tk); err == nil {
		t.Fatal("expected registerRescueTask to fail on redirect")
	}
	if _, err := fetchFromRescue(&tk, rescueConfig{URL: srv.URL, Token: m.validConnToken}); err == nil {
		t.Fatal("expected fetchFromRescue to fail on redirect")
	}
	if _, err := runShellScript(t, repo, []string{
		"CRUMBLE_RESCUE_URL=" + srv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=" + m.uploadToken,
		"GLIA_REMOTE_DIR=" + remoteScratch,
	}, rescueUploadScript(tk)); err == nil {
		t.Fatal("expected rescueUploadScript to fail on redirect")
	}
	if targetHit {
		t.Fatal("redirect was followed")
	}
}

func TestRescueRailwayVarsAndScriptSyntax(t *testing.T) {
	keys := sortedVarKeys(map[string]string{
		"SOMA_TOKEN":                  "should-be-ignored",
		"SOMA_HOST":                   "should-be-ignored",
		"CRUMBLE_RESCUE_UPLOAD_TOKEN": "up-tok",
		"CRUMBLE_RESCUE_URL":          "https://crumble.example.com",
		"EMPTY":                       "",
	})
	want := []string{"CRUMBLE_RESCUE_UPLOAD_TOKEN", "CRUMBLE_RESCUE_URL"}
	if !slices.Equal(keys, want) {
		t.Fatalf("sortedVarKeys = %v, want %v", keys, want)
	}

	tk := task{ID: "syntax-check", Repo: "/tmp/repo", Dir: "/tmp/repo", Base: "deadbeef"}
	combined := strings.Join([]string{
		"status=0",
		dropboxUploadScript(tk),
		"{\n" + rescueUploadScript(tk) + "\n} >/dev/null 2>&1 || true",
		"exit $status",
	}, "; ")
	cmd := exec.Command("sh", "-n", "-c", combined)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("combined upload shell syntax invalid: %v\n%s", err, out)
	}

	// Verify railway.create and createInRegion pass CRUMBLE_RESCUE_* vars without connection token.
	root := worktreeEnv(t)
	bin := filepath.Join(root, "bin")
	if err := os.MkdirAll(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	logFile := filepath.Join(root, "railway-args.log")
	fakeCLI := "#!/bin/sh\nprintf '%s\\n' \"$*\" >> " + quote(logFile) + "\nif [ \"$1\" = \"api\" ]; then\n  case \"$2\" in\n    *environments*) echo '{\"data\":{\"project\":{\"environments\":{\"edges\":[{\"node\":{\"id\":\"env-1\",\"name\":\"production\"}}]}}}}' ;;\n    *sandboxCreate*) echo '{\"data\":{\"sandboxCreate\":{\"id\":\"sbx-region\",\"status\":\"RUNNING\"}}}' ;;\n  esac\n  exit 0\nfi\necho '{\"id\":\"sbx-cli\"}'\n"
	if err := os.WriteFile(filepath.Join(bin, "railway"), []byte(fakeCLI), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))

	connToken := "acct_1.longlived-secret-never-in-sandbox"
	extra := map[string]string{
		"CRUMBLE_RESCUE_URL":          "https://crumble.example.com",
		"CRUMBLE_RESCUE_UPLOAD_TOKEN": "acct_1.task-upload-only",
	}
	rCLI := railway{config{Project: "proj", Environment: "production", SomaService: "soma", IdleMinutes: 60}}
	if id, err := rCLI.create(extra); err != nil || id != "sbx-cli" {
		t.Fatalf("railway.create = (%q, %v)", id, err)
	}
	rRegion := railway{config{Project: "proj", Environment: "production", Region: "us-west1", SomaService: "soma", IdleMinutes: 60}}
	if id, err := rRegion.create(extra); err != nil || id != "sbx-region" {
		t.Fatalf("railway.create(region) = (%q, %v)", id, err)
	}
	logged, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatal(err)
	}
	logStr := string(logged)
	if !strings.Contains(logStr, "CRUMBLE_RESCUE_URL=https://crumble.example.com") ||
		!strings.Contains(logStr, "CRUMBLE_RESCUE_UPLOAD_TOKEN=acct_1.task-upload-only") {
		t.Fatalf("railway CLI args missing rescue upload vars:\n%s", logStr)
	}
	if !strings.Contains(logStr, `"CRUMBLE_RESCUE_URL":"https://crumble.example.com"`) ||
		!strings.Contains(logStr, `"CRUMBLE_RESCUE_UPLOAD_TOKEN":"acct_1.task-upload-only"`) {
		t.Fatalf("railway GraphQL variables missing rescue upload vars:\n%s", logStr)
	}
	if strings.Contains(logStr, connToken) {
		t.Fatalf("long-lived connection token leaked into railway create args:\n%s", logStr)
	}
}

func TestRescueSessionOnlyWithoutFileChanges(t *testing.T) {
	requirePython3(t)
	root := worktreeEnv(t)
	srv, m := newMockRescueServer(t)

	repo := wtRepo(t, root, "session-only")
	base := wtGit(t, repo, "rev-parse", "HEAD")
	sdir := filepath.Join(axonHome(), "sessions", sessionDirName(repo))
	sessionID := "sess-only"
	writeDownloadTestFile(t, filepath.Join(sdir, "2026-12-07T16-20-00_"+sessionID+".jsonl"), []byte("{\"kind\":\"session\",\"id\":\""+sessionID+"\"}\n"))

	tk := task{ID: "task-session-only", Repo: repo, Dir: repo, Base: base, Session: sessionID}
	remoteScratch := filepath.Join(root, "remote-glia")
	out, err := runShellScript(t, repo, []string{
		"CRUMBLE_RESCUE_URL=" + srv.URL,
		"CRUMBLE_RESCUE_UPLOAD_TOKEN=" + m.uploadToken,
		"GLIA_REMOTE_DIR=" + remoteScratch,
	}, rescueUploadScript(tk))
	if err != nil {
		t.Fatalf("rescueUploadScript failed: %v\n%s", err, out)
	}

	m.mu.Lock()
	_, hasBundle := m.artifacts[tk.ID]["bundle"]
	_, hasSessions := m.artifacts[tk.ID]["sessions.tar"]
	completedSID := m.completed[tk.ID]
	m.mu.Unlock()
	if hasBundle {
		t.Fatal("did not expect bundle when no files changed")
	}
	if !hasSessions || completedSID != sessionID {
		t.Fatalf("hasSessions=%v completedSID=%q", hasSessions, completedSID)
	}

	if err := rescueCommand([]string{"connect", srv.URL, m.validConnToken}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AXON_HOME", filepath.Join(root, "laptop-axon"))
	restoreTask := task{ID: tk.ID, Repo: repo, Dir: repo, Base: base}
	quiet = true
	gotBundle, err := fetchFromDropbox(&restoreTask, config{})
	if err != nil || gotBundle || restoreTask.Session != sessionID {
		t.Fatalf("session-only restore = (%v, %v, session=%q)", gotBundle, err, restoreTask.Session)
	}
}

func TestRescueLiveControlSocketSubcommands(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)

	broker, err := startControlBroker(fakeAxon, "", nil)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	defer broker.Shutdown()

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatalf("listenBrokerSocket: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	// 1. Watch is read-only and reports initial driver, epoch, and running state.
	var watchOut bytes.Buffer
	if err := rescueWatchCommand([]string{"--socket", sock}, &watchOut); err != nil {
		t.Fatalf("rescueWatchCommand: %v", err)
	}
	for _, want := range []string{"driver: user", "epoch: 1", "running: false", "session: fake-sess-1"} {
		if !strings.Contains(watchOut.String(), want) {
			t.Fatalf("watch output missing %q:\n%s", want, watchOut.String())
		}
	}

	// Second watch proves watch changed nothing.
	var watchOut2 bytes.Buffer
	if err := rescueWatchCommand([]string{"task-1", "--socket", sock}, &watchOut2); err != nil {
		t.Fatalf("second rescueWatchCommand: %v", err)
	}
	if !strings.Contains(watchOut2.String(), "task: task-1") || !strings.Contains(watchOut2.String(), "driver: user") || !strings.Contains(watchOut2.String(), "epoch: 1") {
		t.Fatalf("unexpected second watch output:\n%s", watchOut2.String())
	}

	// 2. Delegate requires --bot.
	if err := rescueDelegateCommand([]string{"--socket", sock}, &bytes.Buffer{}); err == nil {
		t.Fatal("expected error when --bot is omitted")
	}

	// 3. Delegate transfers control to bot (epoch 1 -> 2).
	var delOut bytes.Buffer
	if err := rescueDelegateCommand([]string{"task-1", "--bot", "bot-alpha", "--socket", sock}, &delOut); err != nil {
		t.Fatalf("rescueDelegateCommand: %v", err)
	}
	if !strings.Contains(delOut.String(), "delegated to bot bot-alpha (driver=bot epoch=2)") {
		t.Fatalf("unexpected delegate output:\n%s", delOut.String())
	}

	// Stale epoch CAS fails with epoch_conflict.
	if err := rescueDelegateCommand([]string{"--socket", sock, "--bot", "bot-beta", "--epoch", "1"}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "epoch_conflict") {
		t.Fatalf("expected epoch_conflict for stale delegate epoch, got: %v", err)
	}

	// Watch confirms bot is now driver at epoch 2.
	var watchBot bytes.Buffer
	if err := rescueWatchCommand([]string{"--socket", sock}, &watchBot); err != nil {
		t.Fatalf("watch after delegate: %v", err)
	}
	if !strings.Contains(watchBot.String(), "driver: bot") || !strings.Contains(watchBot.String(), "epoch: 2") {
		t.Fatalf("expected driver=bot epoch=2, got:\n%s", watchBot.String())
	}

	// 4. Take-control transfers control back to user (epoch 2 -> 3).
	var tcOut bytes.Buffer
	if err := rescueTakeControlCommand([]string{"task-1", "--socket", sock}, &tcOut); err != nil {
		t.Fatalf("rescueTakeControlCommand: %v", err)
	}
	if !strings.Contains(tcOut.String(), "control taken (driver=user epoch=3)") {
		t.Fatalf("unexpected take-control output:\n%s", tcOut.String())
	}

	// Stale epoch CAS on take-control fails with epoch_conflict.
	if err := rescueTakeControlCommand([]string{"--socket", sock, "--epoch", "2"}, &bytes.Buffer{}); err == nil || !strings.Contains(err.Error(), "epoch_conflict") {
		t.Fatalf("expected epoch_conflict for stale take-control epoch, got: %v", err)
	}

	// 5. End-to-end CLI binary test for `glia rescue watch|delegate|take-control --socket`.
	gliaBin := filepath.Join(t.TempDir(), "glia")
	build := exec.Command("go", "build", "-o", gliaBin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build glia: %v\n%s", err, out)
	}

	cliWatch, err := exec.Command(gliaBin, "rescue", "watch", "--socket", sock).CombinedOutput()
	if err != nil {
		t.Fatalf("glia rescue watch --socket failed: %v\n%s", err, cliWatch)
	}
	if !strings.Contains(string(cliWatch), "driver: user") || !strings.Contains(string(cliWatch), "epoch: 3") {
		t.Fatalf("unexpected CLI watch output:\n%s", cliWatch)
	}

	cliDel, err := exec.Command(gliaBin, "rescue", "delegate", "task-1", "--bot", "bot-cli", "--socket", sock).CombinedOutput()
	if err != nil {
		t.Fatalf("glia rescue delegate --socket failed: %v\n%s", err, cliDel)
	}
	if !strings.Contains(string(cliDel), "delegated to bot bot-cli (driver=bot epoch=4)") {
		t.Fatalf("unexpected CLI delegate output:\n%s", cliDel)
	}

	cliTC, err := exec.Command(gliaBin, "rescue", "take-control", "task-1", "--socket", sock).CombinedOutput()
	if err != nil {
		t.Fatalf("glia rescue take-control --socket failed: %v\n%s", err, cliTC)
	}
	if !strings.Contains(string(cliTC), "control taken (driver=user epoch=5)") {
		t.Fatalf("unexpected CLI take-control output:\n%s", cliTC)
	}
}

func TestRescueLiveControlCrumbleAPI(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())

	const token = "acct_1.connsecret"
	var mu sync.Mutex
	driver := "user"
	botID := ""
	var epoch uint64 = 1

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+token {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/rescue/connection":
			_, _ = w.Write([]byte(`{"status":"active"}`))
		case r.Method == http.MethodGet && r.URL.Path == "/v1/rescue/tasks/task-api-1":
			_ = json.NewEncoder(w).Encode(rescueTaskResponse{
				ID:           "rtask_99",
				GliaTaskID:   "task-api-1",
				Driver:       driver,
				BotID:        botID,
				ControlEpoch: epoch,
				Execution:    "glia",
				TaskState:    "active",
				SaveState:    "none",
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/rescue/tasks/task-api-1/delegate":
			var body struct {
				BotID         string `json:"botId"`
				ExpectedEpoch uint64 `json:"expectedEpoch"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.ExpectedEpoch != epoch {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error":        "epoch_conflict",
					"driver":       driver,
					"controlEpoch": epoch,
				})
				return
			}
			epoch++
			driver = "bot"
			botID = body.BotID
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":           "rtask_99",
				"driver":       driver,
				"botId":        botID,
				"controlEpoch": epoch,
			})
		case r.Method == http.MethodPost && r.URL.Path == "/v1/rescue/tasks/task-api-1/take-control":
			var body struct {
				ExpectedEpoch uint64 `json:"expectedEpoch"`
			}
			if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if body.ExpectedEpoch != epoch {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]any{
					"error":        "epoch_conflict",
					"driver":       driver,
					"controlEpoch": epoch,
				})
				return
			}
			epoch++
			driver = "user"
			botID = ""
			_ = json.NewEncoder(w).Encode(map[string]any{
				"id":           "rtask_99",
				"driver":       driver,
				"controlEpoch": epoch,
			})
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	if err := rescueCommand([]string{"connect", srv.URL, token}); err != nil {
		t.Fatalf("rescue connect: %v", err)
	}

	var watchOut bytes.Buffer
	if err := rescueWatchCommand([]string{"task-api-1"}, &watchOut); err != nil {
		t.Fatalf("rescueWatchCommand API: %v", err)
	}
	for _, want := range []string{"task: task-api-1", "driver: user", "epoch: 1", "execution: glia", "running: true"} {
		if !strings.Contains(watchOut.String(), want) {
			t.Fatalf("API watch output missing %q:\n%s", want, watchOut.String())
		}
	}

	var delOut bytes.Buffer
	if err := rescueDelegateCommand([]string{"task-api-1", "--bot", "bot-9"}, &delOut); err != nil {
		t.Fatalf("rescueDelegateCommand API: %v", err)
	}
	if !strings.Contains(delOut.String(), "delegated to bot bot-9 (driver=bot epoch=2)") {
		t.Fatalf("unexpected API delegate output:\n%s", delOut.String())
	}

	var tcOut bytes.Buffer
	if err := rescueTakeControlCommand([]string{"task-api-1"}, &tcOut); err != nil {
		t.Fatalf("rescueTakeControlCommand API: %v", err)
	}
	if !strings.Contains(tcOut.String(), "control taken (driver=user epoch=3)") {
		t.Fatalf("unexpected API take-control output:\n%s", tcOut.String())
	}
}
