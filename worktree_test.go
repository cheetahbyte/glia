package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

func worktreeEnv(t *testing.T) string {
	t.Helper()
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", root)
	t.Setenv("GLIA_HOME", filepath.Join(root, "glia"))
	t.Setenv("AXON_HOME", filepath.Join(root, "axon"))
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	old := quiet
	quiet = false
	t.Cleanup(func() { quiet = old; current = nil })
	return root
}

func wtGit(t *testing.T, dir string, args ...string) string {
	t.Helper()
	out, err := git(dir, args...)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func wtCommit(t *testing.T, repo, subject string, files map[string]string) string {
	t.Helper()
	names := []string{}
	for name := range files {
		names = append(names, name)
	}
	sort.Strings(names)
	var entries strings.Builder
	for _, name := range names {
		blob, err := gitInput(repo, strings.NewReader(files[name]), "hash-object", "-w", "--stdin")
		if err != nil {
			t.Fatal(err)
		}
		entries.WriteString("100644 blob " + blob + "\t" + name + "\n")
	}
	tree, err := gitInput(repo, strings.NewReader(entries.String()), "mktree")
	if err != nil {
		t.Fatal(err)
	}
	args := []string{"commit-tree", tree, "-m", subject}
	if parent, err := git(repo, "rev-parse", "--verify", "HEAD"); err == nil {
		args = append(args, "-p", parent)
	}
	commit := wtGit(t, repo, args...)
	wtGit(t, repo, "update-ref", "HEAD", commit)
	wtGit(t, repo, "read-tree", "--reset", "-u", "HEAD")
	return commit
}

func wtRepo(t *testing.T, root, name string) string {
	t.Helper()
	dir := filepath.Join(root, name)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	wtGit(t, dir, "init", "-q", "-b", "main")
	wtGit(t, dir, "config", "user.name", "Test")
	wtGit(t, dir, "config", "user.email", "test@localhost")
	wtCommit(t, dir, "base", map[string]string{"tracked": "base\n"})
	return dir
}

func wtFixture(t *testing.T) (task, []byte, string, string) {
	t.Helper()
	root := worktreeEnv(t)
	origin := wtRepo(t, root, "origin")
	remote := wtRepo(t, root, "sandbox")
	base := wtGit(t, origin, "rev-parse", "HEAD")
	wtGit(t, remote, "fetch", "-q", origin, base)
	wtGit(t, remote, "update-ref", "HEAD", base)
	wtGit(t, remote, "read-tree", "--reset", "-u", "HEAD")
	head := wtCommit(t, remote, "sandbox commit", map[string]string{"tracked": "committed\n"})
	writeDownloadTestFile(t, filepath.Join(remote, "tracked"), []byte("the remainder\n"))
	writeDownloadTestFile(t, filepath.Join(remote, "untracked"), []byte("new\n"))
	cmd := exec.Command("sh", "-c", snapshotScript)
	cmd.Dir = remote
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	snapshot := strings.TrimSpace(string(out))
	wtGit(t, remote, "update-ref", "refs/glia/out", snapshot)
	bundle := filepath.Join(root, "out.bundle")
	wtGit(t, remote, "bundle", "create", "-q", bundle, "refs/glia/out", "^"+base)
	data, err := os.ReadFile(bundle)
	if err != nil {
		t.Fatal(err)
	}
	task := task{ID: "task-one", Worktree: "feat/frontend", Origin: origin, Repo: reservedPath(origin, "feat/frontend"), Dir: reservedPath(origin, "feat/frontend"), Base: base}
	return task, data, head, snapshot
}

func wtOutput(t *testing.T, run func() error) (string, error) {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = file
	defer func() { os.Stdout = old; file.Close() }()
	runErr := run()
	if _, err := file.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
	out, err := io.ReadAll(file)
	if err != nil {
		t.Fatal(err)
	}
	return string(out), runErr
}

func TestReservedPath(t *testing.T) {
	for _, name := range []string{"frontend", "feat/frontend"} {
		got := reservedPath("/work/repo", name)
		want := "/work/repo-" + strings.ReplaceAll(name, "/", "-")
		if got != want {
			t.Fatalf("reservedPath = %q, want %q", got, want)
		}
	}
}

func TestWorktreeChecks(t *testing.T) {
	root := worktreeEnv(t)
	origin := wtRepo(t, root, "origin")
	for _, tc := range []struct{ name, message string }{
		{"bad..name", "invalid worktree branch name"},
		{"main", "run /remote in that worktree"},
	} {
		_, err := checkWorktree(origin, tc.name)
		if err == nil || !strings.Contains(err.Error(), tc.message) {
			t.Fatalf("check %q: %v", tc.name, err)
		}
	}
	path := reservedPath(origin, "frontend")
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := checkWorktree(origin, "frontend"); err == nil || !strings.Contains(err.Error(), path) {
		t.Fatalf("path check: %v", err)
	}
	running := task{ID: "running", Worktree: "frontend", Origin: origin, Repo: path, Dir: path}
	if err := saveTask(running); err != nil {
		t.Fatal(err)
	}
	got, err := checkWorktree(origin, "frontend")
	if err != nil || got.Running != running.ID {
		t.Fatalf("running check: %+v, %v", got, err)
	}
	linked := filepath.Join(root, "linked")
	wtGit(t, origin, "worktree", "add", "-q", "-b", "linked", linked)
	got, err = checkWorktree(linked, "frontend")
	if err != nil || got.origin != origin || got.Path != path || got.Running != running.ID {
		t.Fatalf("linked origin check: %+v, %v", got, err)
	}
	t.Chdir(linked)
	output, err := wtOutput(t, func() error { return start([]string{"--worktree", "frontend", "--check"}) })
	var checked map[string]string
	if err != nil || json.Unmarshal([]byte(output), &checked) != nil || len(checked) != 3 || checked["running"] != running.ID || checked["path"] != path {
		t.Fatalf("check JSON: %q, %v", output, err)
	}
	output, err = wtOutput(t, func() error { return start([]string{"--worktree", "frontend", "ignored prompt"}) })
	if err != nil || output != "task running is ready. Work in it with: glia attach running\n" {
		t.Fatalf("running start: %q, %v", output, err)
	}
	if _, err := git(origin, "show-ref", "--verify", "refs/heads/frontend"); err == nil {
		t.Fatal("check created a branch")
	}
	if _, err := checkWorktree(root, "frontend"); err == nil || !strings.Contains(err.Error(), "not in a git repository") {
		t.Fatalf("non-repo: %v", err)
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0o700); err != nil {
		t.Fatal(err)
	}
	wtGit(t, empty, "init", "-q")
	if _, err := checkWorktree(empty, "frontend"); err == nil || !strings.Contains(err.Error(), "no commits") {
		t.Fatalf("empty repository: %v", err)
	}
}

func TestLandWorktreeMovesBranchToSandboxHead(t *testing.T) {
	task, bundle, head, snapshot := wtFixture(t)
	for _, silent := range []bool{false, true} {
		quiet = silent
		if err := landWork(task, bundle); err != nil {
			t.Fatal(err)
		}
		if got := wtGit(t, task.Origin, "rev-parse", "refs/heads/"+task.Worktree); got != head {
			t.Fatalf("branch = %s, want %s", got, head)
		}
		if got := wtGit(t, task.Origin, "rev-parse", task.resultRef()); got != snapshot {
			t.Fatalf("result = %s, want %s", got, snapshot)
		}
		if got := wtGit(t, task.Origin, "status", "--short"); got != "" {
			t.Fatalf("origin changed: %s", got)
		}
		if _, err := os.Lstat(task.Repo); !os.IsNotExist(err) {
			t.Fatalf("fetch created path: %v", err)
		}
	}
}

func TestLandWorktreeLeavesDivergedBranch(t *testing.T) {
	task, bundle, _, snapshot := wtFixture(t)
	local := wtCommit(t, task.Origin, "local commit", map[string]string{"tracked": "local\n"})
	wtGit(t, task.Origin, "branch", task.Worktree, local)
	for _, silent := range []bool{false, true} {
		quiet = silent
		output, err := wtOutput(t, func() error { return landWork(task, bundle) })
		if err != nil || !strings.Contains(output, "has commits of its own") {
			t.Fatalf("land divergence: %q, %v", output, err)
		}
		if got := wtGit(t, task.Origin, "rev-parse", "refs/heads/"+task.Worktree); got != local {
			t.Fatalf("local branch moved: %s", got)
		}
		if got := wtGit(t, task.Origin, "rev-parse", task.resultRef()); got != snapshot {
			t.Fatalf("result lost: %s", got)
		}
	}
	if err := comeHomeWorktree(&task); err == nil || !strings.Contains(err.Error(), "not at the sandbox's HEAD") {
		t.Fatalf("diverged home: %v", err)
	}
	if _, err := os.Lstat(task.Repo); !os.IsNotExist(err) {
		t.Fatalf("diverged home created path: %v", err)
	}
}

func TestComeHomeCreatesWorktreeWithRemainder(t *testing.T) {
	task, bundle, head, _ := wtFixture(t)
	if err := landWork(task, bundle); err != nil {
		t.Fatal(err)
	}
	if err := comeHomeWorktree(&task); err != nil {
		t.Fatal(err)
	}
	if got := wtGit(t, task.Repo, "branch", "--show-current"); got != task.Worktree {
		t.Fatalf("branch = %q", got)
	}
	if got := wtGit(t, task.Repo, "rev-parse", "HEAD"); got != head {
		t.Fatalf("HEAD = %q", got)
	}
	if got := wtGit(t, task.Repo, "status", "--short"); got != " M tracked\n?? untracked" {
		t.Fatalf("remainder status = %q", got)
	}
	if err := comeHomeWorktree(&task); err == nil || !strings.Contains(err.Error(), task.Repo) {
		t.Fatalf("existing path: %v", err)
	}
	content, err := os.ReadFile(filepath.Join(task.Repo, "tracked"))
	if err != nil || string(content) != "the remainder\n" {
		t.Fatalf("remainder = %q, %v", content, err)
	}
	task.Session = "session-id"
	output, err := wtOutput(t, func() error { return resumeLocalAxon(task) })
	want := "the worktree is at " + task.Repo + " on branch " + task.Worktree + "\ncontinue here with: axon --resume session-id\n"
	if err != nil || output != want {
		t.Fatalf("home output = %q, %v", output, err)
	}
}

func TestPickTaskResolvesNameInOriginOnly(t *testing.T) {
	root := worktreeEnv(t)
	one, two := wtRepo(t, root, "one"), wtRepo(t, root, "two")
	for _, tc := range []struct{ id, origin string }{{"one-task", one}, {"two-task", two}} {
		if err := saveTask(task{ID: tc.id, Origin: tc.origin, Worktree: "frontend"}); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct{ dir, id string }{{one, "one-task"}, {two, "two-task"}} {
		t.Chdir(tc.dir)
		got, err := pickTask([]string{"frontend"})
		if err != nil || got.ID != tc.id {
			t.Fatalf("resolve %s = %+v, %v", tc.dir, got, err)
		}
	}
	t.Chdir(root)
	if _, err := pickTask([]string{"frontend"}); err == nil {
		t.Fatal("resolved name outside origin")
	}
	got, err := pickTask([]string{"one-task"})
	if err != nil || got.ID != "one-task" {
		t.Fatalf("exact ID: %+v, %v", got, err)
	}
	if err := saveTask(task{ID: "frontend", Stopped: true}); err != nil {
		t.Fatal(err)
	}
	t.Chdir(one)
	got, err = pickTask([]string{"frontend"})
	if err != nil || got.ID != "frontend" {
		t.Fatalf("exact ID did not win: %+v, %v", got, err)
	}
}

func TestLandWorktreeWithoutSnapshot(t *testing.T) {
	task, _, _, _ := wtFixture(t)
	wtGit(t, task.Origin, "update-ref", "refs/glia/out", task.Base)
	bundlePath := filepath.Join(t.TempDir(), "base.bundle")
	wtGit(t, task.Origin, "bundle", "create", "-q", bundlePath, "refs/glia/out")
	data, err := os.ReadFile(bundlePath)
	if err != nil {
		t.Fatal(err)
	}
	if err := landWork(task, data); err != nil {
		t.Fatal(err)
	}
	if got := wtGit(t, task.Origin, "rev-parse", "refs/heads/"+task.Worktree); got != task.Base {
		t.Fatalf("unchanged branch = %s", got)
	}
	if err := comeHomeWorktree(&task); err != nil {
		t.Fatal(err)
	}
	if got := wtGit(t, task.Repo, "status", "--short"); got != "" {
		t.Fatalf("unchanged status = %q", got)
	}
}

func TestLandWorktreeLeavesCheckedOutBranch(t *testing.T) {
	task, bundle, _, _ := wtFixture(t)
	wtGit(t, task.Origin, "branch", task.Worktree, task.Base)
	other := filepath.Join(t.TempDir(), "checked-out")
	wtGit(t, task.Origin, "worktree", "add", "-q", other, task.Worktree)
	quiet = true
	output, err := wtOutput(t, func() error { return landWork(task, bundle) })
	if err != nil || !strings.Contains(output, "was not moved") || !strings.Contains(output, other) {
		t.Fatalf("checked-out landing: %q, %v", output, err)
	}
	if got := wtGit(t, task.Origin, "rev-parse", "refs/heads/"+task.Worktree); got != task.Base {
		t.Fatalf("checked-out branch moved: %s", got)
	}
	if err := comeHomeWorktree(&task); err == nil {
		t.Fatal("came home on an unmoved branch")
	}
}

func TestWorktreeApplyRefusesBeforeFetching(t *testing.T) {
	task, _, _, _ := wtFixture(t)
	if err := saveTask(task); err != nil {
		t.Fatal(err)
	}
	if err := apply([]string{task.ID}); err == nil || !strings.Contains(err.Error(), "glia back "+task.Worktree) {
		t.Fatalf("apply refusal: %v", err)
	}
}

func TestBackStoppedWorktree(t *testing.T) {
	task, bundle, _, _ := wtFixture(t)
	task.Stopped = true
	task.Session = "session-id"
	if err := saveTask(task); err != nil {
		t.Fatal(err)
	}
	deleted := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			deleted = true
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/bundle") {
			_, _ = w.Write(bundle)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	cfg := config{Project: "local", SomaService: "local", AxonRepo: task.Origin, Providers: map[string]string{"test": "test"}, SomaURL: srv.URL, SomaToken: "test"}
	data, err := json.Marshal(cfg)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(home(), "config.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	output, err := wtOutput(t, func() error { return back([]string{task.ID}) })
	if err != nil {
		t.Fatal(err)
	}
	want := "the worktree is at " + task.Repo + " on branch " + task.Worktree + "\ncontinue here with: axon --resume session-id\n"
	if !strings.HasSuffix(output, want) {
		t.Fatalf("stopped home output: %q", output)
	}
	if !deleted {
		t.Fatal("artifacts not deleted")
	}
	if got := wtGit(t, task.Repo, "status", "--short"); got != " M tracked\n?? untracked" {
		t.Fatalf("stopped remainder: %q", got)
	}
}

func TestWorktreeDropboxLanding(t *testing.T) {
	task, bundle, head, _ := wtFixture(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/bundle") {
			_, _ = w.Write(bundle)
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	quiet = true
	if _, err := fetchFromDropbox(&task, config{SomaURL: srv.URL, SomaToken: "test"}); err != nil {
		t.Fatal(err)
	}
	if !task.Stopped {
		t.Fatal("dropbox task not stopped")
	}
	if got := wtGit(t, task.Origin, "rev-parse", "refs/heads/"+task.Worktree); got != head {
		t.Fatalf("dropbox branch = %s", got)
	}
	if err := comeHomeWorktree(&task); err != nil {
		t.Fatal(err)
	}
	if got := wtGit(t, task.Repo, "status", "--short"); got != " M tracked\n?? untracked" {
		t.Fatalf("dropbox remainder = %q", got)
	}
}

func TestWorktreeListJSON(t *testing.T) {
	root := worktreeEnv(t)
	origin := wtRepo(t, root, "origin")
	for _, task := range []task{
		{ID: "running", Worktree: "frontend", Origin: origin, Dir: reservedPath(origin, "frontend")},
		{ID: "stopped", Worktree: "old", Origin: origin, Stopped: true},
		{ID: "moved", Repo: origin, Dir: origin},
		{ID: "other", Worktree: "frontend", Origin: filepath.Join(root, "other")},
	} {
		if err := saveTask(task); err != nil {
			t.Fatal(err)
		}
	}
	t.Chdir(origin)
	output, err := wtOutput(t, func() error { return list([]string{"--json", "--here"}) })
	var entries []map[string]any
	if err != nil || json.Unmarshal([]byte(output), &entries) != nil || len(entries) != 1 {
		t.Fatalf("list here: %s, %v", output, err)
	}
	if len(entries[0]) != 6 || entries[0]["id"] != "running" || entries[0]["branch"] != "frontend" || entries[0]["stopped"] != false {
		t.Fatalf("list fields: %+v", entries)
	}
	output, err = wtOutput(t, func() error { return list([]string{"--json", "--here", "--all"}) })
	if err != nil || json.Unmarshal([]byte(output), &entries) != nil || len(entries) != 2 {
		t.Fatalf("list all here: %s, %v", output, err)
	}
	t.Chdir(root)
	output, err = wtOutput(t, func() error { return list([]string{"--json", "--here"}) })
	if err != nil || output != "[]\n" {
		t.Fatalf("list outside: %q, %v", output, err)
	}
}
