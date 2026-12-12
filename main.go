package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strings"
	"syscall"
	"time"
)

const usage = `usage: glia <command> [arguments]

commands:
  start [-c | --session <id>] [--name <name>] [--model <provider/model>] [prompt]
        Copy the current repository into a new sandbox. With a prompt, axon
        works on it there without you; without one, axon opens for you.
        -c continues this directory's latest axon session in the sandbox.
  start --no-attach --json
        Prepare a sandbox for glia rpc --broker and print its task id as JSON.
  start --worktree <name> [--check] [prompt]
        Start a named remote worktree from HEAD, without local uncommitted work.
        --check prints branch, reserved path, and running task id as JSON.
  list [--all] [--json] [--here]
                       Show tasks; --here keeps this origin's remote worktrees.
  status [id]          Show what the task is doing and what it changed.
  watch [id]           Follow a task that works on a prompt until it finishes.
  attach [id]          Open axon in the sandbox; detaching leaves it running.
  rpc [--broker] [id]  Run axon rpc in the sandbox over stdio (for axon attach).
  preview [id] [port]  Forward sandbox ports to this machine.
  fetch [id]           Bring the work back as branch glia/<id>, and the axon
                       session with it. Checks out nothing.
  apply [id]           Fetch, then put the sandbox's changes into the working tree.
  stop [--discard] [id]
                       Fetch, then destroy the sandbox.
  remote [--session <id>] [prompt]
                       What axon's /remote runs: continue a session in a
                       sandbox, or return to the sandbox that already has it.
  back [id|name]       Apply the work, or create the named local worktree,
                       destroy the sandbox, and open axon on the session.
  rescue <connect <url> <token>|status|disconnect|watch|delegate|take-control>
                       Manage Crumble Rescue connection and live task control.
  login [--device] <soma-url>
                       Log in to Soma via OAuth2 (PKCE or --device flow).
  broker <serve|connect> [flags]
                       Run or connect to the live control broker over a Unix socket.
  update               Install the latest commit of the default branch.
  version              Print the commit this glia was built from.

fetch, back, rpc, status, stop, watch, and preview accept a worktree name
in place of an id, resolved only in the current origin repository.
Without an id, a command uses the newest running task of this directory.
`

type config struct {
	Project     string            `json:"project"`
	Environment string            `json:"environment"`
	Region      string            `json:"region,omitempty"`
	SomaService string            `json:"somaService"`
	SomaURL     string            `json:"somaUrl,omitempty"`
	SomaToken   string            `json:"somaToken,omitempty"`
	AxonRepo    string            `json:"axonRepo"`
	Providers   map[string]string `json:"providers"`
	Model       string            `json:"model"`
	IdleMinutes int               `json:"idleMinutes"`
	// Home lists files and folders, relative to the home directory, that the
	// sandbox's axon should also have: instruction files, hooks, skills.
	Home []string `json:"home"`
}

// repoConfig is the optional .glia.json at a repository's root.
type repoConfig struct {
	// Setup is nil when the file names none; glia then looks at the lock files.
	Setup *string  `json:"setup"`
	Copy  []string `json:"copy"`
	Ports []string `json:"ports"`
}

type task struct {
	Worktree    string    `json:"worktree,omitempty"`
	Origin      string    `json:"origin,omitempty"`
	ID          string    `json:"id"`
	Sandbox     string    `json:"sandbox"`
	Repo        string    `json:"repo"`
	Dir         string    `json:"dir"`
	Base        string    `json:"base"`
	Session     string    `json:"session,omitempty"`
	Prompt      string    `json:"prompt,omitempty"`
	Created     time.Time `json:"created"`
	Fetched     time.Time `json:"fetched,omitzero"`
	Applied     string    `json:"applied,omitempty"`
	Stopped     bool      `json:"stopped,omitempty"`
	SomaTokenID string    `json:"somaTokenId,omitempty"`
}

// Tasks from before sessions were carried over kept the repository at /root/work.
func (t task) remoteRepo() string {
	if t.Dir == "" {
		return "/root/work"
	}
	return t.Repo
}

func (t task) remoteCwd() string {
	if t.Dir == "" {
		return "/root/work"
	}
	return t.Dir
}

func (t task) localRepo() string {
	if t.Origin != "" {
		return t.Origin
	}
	return t.Repo
}

func (t task) branch() string {
	if t.Worktree != "" {
		return t.Worktree
	}
	return "glia/" + t.ID
}
func (t task) baseRef() string   { return "refs/glia/" + t.ID + "/base" }
func (t task) resultRef() string { return "refs/glia/" + t.ID + "/result" }

const (
	remoteDir  = "/root/glia"
	remoteAxon = "/root/bin/axon"
	// detachPipe is where the remote axon's /detach asks to be left alone.
	detachPipe = remoteDir + "/detach"
)

// snapshotScript prints a commit that holds the working tree, including
// uncommitted and untracked files, without touching the index or any branch.
const snapshotScript = `set -e
d=$(mktemp -d)
src=$(git rev-parse --git-path index)
if [ -f "$src" ]; then cp "$src" "$d/index"; fi
GIT_INDEX_FILE="$d/index" git add -A
tree=$(GIT_INDEX_FILE="$d/index" git write-tree)
rm -rf "$d"
if head=$(git rev-parse -q --verify HEAD); then
  if [ "$tree" = "$(git rev-parse 'HEAD^{tree}')" ]; then
    echo "$head"
  else
    git commit-tree "$tree" -p "$head" -m "glia: uncommitted work"
  fi
else
  git commit-tree "$tree" -m "glia: uncommitted work"
fi
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	commands := map[string]func([]string) error{
		"start":   start,
		"list":    list,
		"status":  status,
		"watch":   watch,
		"attach":  attach,
		"rpc":     rpcCommand,
		"preview": preview,
		"fetch":   fetch,
		"apply":   apply,
		"stop":    stop,
		"remote":  remote,
		"back":    back,
		"rescue":  rescueCommand,
		"login":   loginCommand,
		"broker":  brokerCommand,
		"update":  updateCommand,
		"version": versionCommand,
	}
	run, ok := commands[os.Args[1]]
	if !ok {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[2:]); err != nil {
		if current != nil && sandboxGone(err) {
			current.Stopped = true
			saveTask(*current)
			err = fmt.Errorf("the sandbox of task %s no longer exists. Railway destroys a sandbox that sat idle too long, and work that was not fetched is lost with it", current.ID)
		}
		fmt.Fprintln(os.Stderr, "glia:", err)
		os.Exit(1)
	}
}

func home() string {
	if h := os.Getenv("GLIA_HOME"); h != "" {
		return h
	}
	h, _ := os.UserHomeDir()
	return filepath.Join(h, ".glia")
}

func loadConfig() (config, error) {
	var c config
	path := filepath.Join(home(), "config.json")
	data, err := os.ReadFile(path)
	if err != nil {
		return c, fmt.Errorf("read %s: %w", path, err)
	}
	if err := json.Unmarshal(data, &c); err != nil {
		return c, fmt.Errorf("%s: %w", path, err)
	}
	if c.Environment == "" {
		c.Environment = "production"
	}
	if c.IdleMinutes == 0 {
		c.IdleMinutes = 120
	}
	for _, f := range []struct{ name, value string }{
		{"project", c.Project}, {"somaService", c.SomaService}, {"axonRepo", c.AxonRepo},
	} {
		if f.value == "" {
			return c, fmt.Errorf("%s: %q is not set", path, f.name)
		}
	}
	if len(c.Providers) == 0 {
		return c, fmt.Errorf("%s: \"providers\" is empty", path)
	}
	if c.Home == nil {
		c.Home = []string{".axon/AGENTS.md"}
	}
	return c, nil
}

func loadRepoConfig(repo string) (repoConfig, error) {
	var rc repoConfig
	path := filepath.Join(repo, ".glia.json")
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return rc, nil
	}
	if err != nil {
		return rc, err
	}
	if err := json.Unmarshal(data, &rc); err != nil {
		return rc, fmt.Errorf("%s: %w", path, err)
	}
	return rc, nil
}

func taskPath(id string) string { return filepath.Join(home(), "tasks", id+".json") }

func saveTask(t task) error {
	if err := os.MkdirAll(filepath.Dir(taskPath(t.ID)), 0o700); err != nil {
		return err
	}
	data, _ := json.MarshalIndent(t, "", "  ")
	return os.WriteFile(taskPath(t.ID), data, 0o600)
}

func loadTasks() ([]task, error) {
	entries, err := os.ReadDir(filepath.Join(home(), "tasks"))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	var tasks []task
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".json") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(home(), "tasks", e.Name()))
		if err != nil {
			return nil, err
		}
		var t task
		if err := json.Unmarshal(data, &t); err != nil {
			return nil, fmt.Errorf("%s: %w", e.Name(), err)
		}
		tasks = append(tasks, t)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].Created.Before(tasks[j].Created) })
	return tasks, nil
}

func pickTask(args []string) (task, error) {
	tasks, err := loadTasks()
	if err != nil {
		return task{}, err
	}
	if len(args) > 0 {
		for _, t := range tasks {
			if t.ID == args[0] {
				return t, nil
			}
		}
		cwd, _ := os.Getwd()
		origin, err := originRepo(cwd)
		if err == nil {
			for i := len(tasks) - 1; i >= 0; i-- {
				t := tasks[i]
				if !t.Stopped && t.Worktree == args[0] && t.Origin == origin {
					return t, nil
				}
			}
		}
		return task{}, fmt.Errorf("no task %q", args[0])
	}
	if len(tasks) == 0 {
		return task{}, errors.New("no tasks yet")
	}
	// Prefer a running task of this directory, then any running task.
	cwd, _ := os.Getwd()
	for _, here := range []bool{true, false} {
		for i := len(tasks) - 1; i >= 0; i-- {
			t := tasks[i]
			inRepo := cwd == t.Repo || strings.HasPrefix(cwd, t.Repo+string(filepath.Separator))
			if !t.Stopped && (!here || inRepo) {
				return t, nil
			}
		}
	}
	return tasks[len(tasks)-1], nil
}

// current is the task the running command works on, for the error report.
var current *task

func sandboxGone(err error) bool {
	msg := err.Error()
	return strings.Contains(msg, "Sandbox is not running") || strings.Contains(msg, "Sandbox not found") || strings.Contains(msg, "has been destroyed")
}

func taskAndConfig(args []string) (task, config, error) {
	t, err := pickTask(args)
	if err != nil {
		return t, config{}, err
	}
	current = &t
	if t.Stopped {
		return t, config{}, fmt.Errorf("task %s is stopped", t.ID)
	}
	c, err := loadConfig()
	return t, c, err
}

func quote(s string) string { return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'" }

func git(dir string, args ...string) (string, error) {
	return gitInput(dir, nil, args...)
}

func gitInput(dir string, stdin io.Reader, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	if stdin != nil {
		cmd.Stdin = stdin
	}
	var out, errOut bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errOut
	if err := cmd.Run(); err != nil {
		return "", fmt.Errorf("git %s: %s", args[0], strings.TrimSpace(errOut.String()))
	}
	return strings.TrimRight(out.String(), "\n"), nil
}

func step(format string, a ...any) { fmt.Fprintf(os.Stderr, "· "+format+"\n", a...) }

func isTerminal(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&os.ModeCharDevice != 0
}

type launchOptions struct {
	name, model, session string
	worktree             string
	check                bool
	noAttach             bool
	continueLast         bool
	prompt               string
	home                 bool // return to a local axon when the remote one ends
}

type worktreeCheck struct {
	Branch  string `json:"branch"`
	Path    string `json:"path"`
	Running string `json:"running"`
	origin  string
}

func originRepo(dir string) (string, error) {
	out, err := git(dir, "worktree", "list", "--porcelain")
	if err != nil {
		return "", err
	}
	line, _, _ := strings.Cut(out, "\n")
	root, ok := strings.CutPrefix(line, "worktree ")
	if !ok {
		return "", errors.New("cannot find the origin repository")
	}
	return root, nil
}

func reservedPath(origin, name string) string {
	return origin + "-" + strings.ReplaceAll(name, "/", "-")
}

func checkWorktree(dir, name string) (worktreeCheck, error) {
	result := worktreeCheck{Branch: name}
	if _, err := git(dir, "rev-parse", "--show-toplevel"); err != nil {
		return result, errors.New("the directory is not in a git repository")
	}
	if _, err := git(dir, "rev-parse", "--verify", "HEAD^{commit}"); err != nil {
		return result, errors.New("the repository has no commits")
	}
	origin, err := originRepo(dir)
	if err != nil {
		return result, err
	}
	result.origin, result.Path = origin, reservedPath(origin, name)
	if literal, err := git(dir, "check-ref-format", "--branch", name); err != nil || literal != name {
		return result, fmt.Errorf("invalid worktree branch name %q", name)
	}
	tasks, err := loadTasks()
	if err != nil {
		return result, err
	}
	for _, t := range tasks {
		if !t.Stopped && t.Worktree == name && t.Origin == origin {
			result.Running = t.ID
			return result, nil
		}
	}
	out, err := git(origin, "worktree", "list", "--porcelain")
	if err != nil {
		return result, err
	}
	path := ""
	for _, line := range strings.Split(out, "\n") {
		if p, ok := strings.CutPrefix(line, "worktree "); ok {
			path = p
		}
		if line == "branch refs/heads/"+name {
			return result, fmt.Errorf("branch %s is checked out at %s; run /remote in that worktree", name, path)
		}
	}
	if _, err := os.Lstat(result.Path); err == nil {
		return result, fmt.Errorf("the reserved path already exists: %s", result.Path)
	} else if !errors.Is(err, os.ErrNotExist) {
		return result, err
	}
	return result, nil
}

func start(args []string) error {
	fs := flag.NewFlagSet("start", flag.ExitOnError)
	var o launchOptions
	fs.BoolVar(&o.noAttach, "no-attach", false, "prepare a sandbox for glia rpc --broker without opening axon")
	asJSON := fs.Bool("json", false, "print the task id as JSON (requires --no-attach)")
	fs.StringVar(&o.worktree, "worktree", "", "start a named remote worktree")
	fs.BoolVar(&o.check, "check", false, "check a remote worktree without starting it")
	fs.StringVar(&o.name, "name", "", "task id, also the branch name after glia/")
	fs.StringVar(&o.model, "model", "", "model as provider/model")
	fs.BoolVar(&o.continueLast, "c", false, "continue this directory's latest axon session")
	fs.StringVar(&o.session, "session", "", "continue this axon session id")
	fs.Parse(args)
	worktreeSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "worktree" {
			worktreeSet = true
		}
	})
	if o.noAttach != *asJSON {
		return errors.New("use --no-attach and --json together")
	}
	if o.noAttach && (fs.NArg() != 0 || worktreeSet || o.check) {
		return errors.New("--no-attach cannot be used with a prompt, --worktree, or --check")
	}
	if worktreeSet && o.worktree == "" {
		cwd, err := os.Getwd()
		if err != nil {
			return err
		}
		_, err = checkWorktree(cwd, "")
		return err
	}
	o.prompt = strings.Join(fs.Args(), " ")
	return launch(o)
}

func localSomaDefaultModel() string {
	data, err := os.ReadFile(filepath.Join(axonHome(), "connection.json"))
	if err != nil {
		return ""
	}
	var conn struct {
		DefaultModel string `json:"defaultModel"`
	}
	if json.Unmarshal(data, &conn) != nil {
		return ""
	}
	return strings.TrimSpace(conn.DefaultModel)
}

func writeConnectionScript(defaultModel, fallbackURL string) string {
	py := `import json, os, sys
host = os.environ.get("SOMA_HOST", "").strip()
tok = os.environ.get("SOMA_TOKEN", "").strip()
tok_file = "` + remoteDir + `/soma.token"
if not tok and os.path.isfile(tok_file):
    with open(tok_file, "r") as f:
        tok = f.read().strip()
try:
    os.remove(tok_file)
except OSError:
    pass
url = f"http://{host}:7662" if host else (sys.argv[2] if len(sys.argv) > 2 else "").strip()
if not url or not tok:
    sys.exit(0)
data = {"url": url, "token": tok}
if len(sys.argv) > 1 and sys.argv[1]:
    data["defaultModel"] = sys.argv[1]
roots = {"/root/.axon"}
axon_home = os.environ.get("AXON_HOME", "").strip()
if axon_home:
    roots.add(axon_home)
home_dir = os.path.expanduser("~")
if home_dir:
    roots.add(os.path.join(home_dir, ".axon"))
for root in roots:
    os.makedirs(root, mode=0o700, exist_ok=True)
    fd = os.open(os.path.join(root, "connection.json"), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as f:
        json.dump(data, f)
`
	return "python3 -c " + quote(py) + " " + quote(defaultModel) + " " + quote(fallbackURL)
}

func launch(o launchOptions) error {
	name, model, session, continueLast, prompt := &o.name, &o.model, &o.session, &o.continueLast, o.prompt

	var c config
	var err error
	if o.worktree == "" && !o.check {
		c, err = loadConfig()
		if err != nil {
			return err
		}
	}
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	var checked worktreeCheck
	if o.worktree != "" {
		checked, err = checkWorktree(cwd, o.worktree)
		if err != nil {
			return err
		}
		if o.check {
			return json.NewEncoder(os.Stdout).Encode(checked)
		}
		if checked.Running != "" {
			fmt.Printf("task %s is ready. Work in it with: glia attach %s\n", checked.Running, checked.Running)
			return nil
		}
		if o.session != "" || o.continueLast {
			return errors.New("--worktree cannot continue a local session")
		}
		if o.name != "" {
			return errors.New("--worktree uses a generated task id; do not pass --name")
		}
	} else if o.check {
		return errors.New("--check requires --worktree")
	}
	if o.worktree != "" {
		c, err = loadConfig()
		if err != nil {
			return err
		}
	}
	cdup, err := git(cwd, "rev-parse", "--show-cdup")
	if err != nil {
		return err
	}
	repo := filepath.Clean(filepath.Join(cwd, cdup))
	rc, err := loadRepoConfig(repo)
	if err != nil {
		return err
	}
	t := task{ID: *name, Repo: repo, Dir: cwd, Prompt: prompt, Created: time.Now()}
	if o.worktree != "" {
		t.Worktree, t.Origin = o.worktree, checked.origin
		t.Repo, t.Dir = checked.Path, checked.Path
	}
	if t.ID == "" {
		t.ID = t.Created.Format("0102-150405")
	}
	if _, err := os.Stat(taskPath(t.ID)); err == nil {
		return fmt.Errorf("task %q already exists", t.ID)
	}
	var sessionFile string
	if *continueLast || *session != "" {
		sessionFile, t.Session, err = findSession(cwd, *session)
		if err != nil {
			return err
		}
	}
	resumedModel := ""
	if sessionFile != "" {
		resumedModel, err = sessionModel(filepath.Join(axonHome(), "sessions", sessionDirName(cwd), sessionFile))
		if err != nil {
			return err
		}
	}
	chosenModel, err := sandboxModel(c, *model, resumedModel)
	if err != nil {
		return err
	}
	if *model == "" {
		if connDefault := localSomaDefaultModel(); connDefault != "" {
			chosenModel = connDefault
		} else if _, _, hasConn := somaEndpoint(c); hasConn {
			chosenModel = ""
		}
	}
	if *model == "" && resumedModel != "" && chosenModel != resumedModel {
		step("session model %s has no Soma route; using %s in the sandbox", resumedModel, chosenModel)
	}

	userHome, _ := os.UserHomeDir()
	for _, name := range c.Home {
		if !filepath.IsLocal(name) {
			return fmt.Errorf("config: %q in \"home\" is not a path inside the home directory", name)
		}
	}
	for _, name := range rc.Copy {
		if !filepath.IsLocal(name) {
			return fmt.Errorf(".glia.json: %q in \"copy\" is not a path inside the repository", name)
		}
	}
	setupCommand := detectSetup(repo)
	if rc.Setup != nil {
		setupCommand = *rc.Setup
	}
	cpName := checkpointName(t.localRepo(), setupCommand, c.Region)
	cpMeta, hasCP := loadCheckpoints()[cpName]

	if t.Worktree != "" {
		t.Base, err = git(repo, "rev-parse", "--verify", "refs/heads/"+t.Worktree)
		if err != nil {
			t.Base, err = git(repo, "rev-parse", "HEAD")
		}
		if err != nil {
			return err
		}
	} else {
		snapshot := exec.Command("sh", "-c", snapshotScript)
		snapshot.Dir = repo
		snapshot.Stderr = os.Stderr
		out, err := snapshot.Output()
		if err != nil {
			return fmt.Errorf("snapshot: %w", err)
		}
		t.Base = strings.TrimSpace(string(out))
	}
	if _, err := git(t.localRepo(), "update-ref", t.baseRef(), t.Base); err != nil {
		return err
	}

	var rescueEnv map[string]string
	if rescueCfg, err := loadRescueConfig(); err == nil {
		uploadToken, controlToken, err := registerRescueTask(t)
		if err != nil {
			step("rescue unavailable: %v", err)
		} else if uploadToken != "" {
			rescueEnv = map[string]string{
				"CRUMBLE_RESCUE_URL":          rescueCfg.URL,
				"CRUMBLE_RESCUE_UPLOAD_TOKEN": uploadToken,
			}
			if controlToken != "" {
				rescueEnv["CRUMBLE_RESCUE_CONTROL_TOKEN"] = controlToken
				rescueEnv["GLIA_TASK_ID"] = t.ID
			}
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		step("rescue disabled: %v", err)
	}

	step("create sandbox next to %s", c.SomaService)
	r := railway{c}
	type createResult struct {
		id     string
		usedCP bool
		err    error
	}
	createdCh := make(chan createResult, 1)
	go func() {
		if hasCP {
			if id, err := r.createWithCheckpoint(cpName, rescueEnv); err == nil {
				createdCh <- createResult{id: id, usedCP: true}
				return
			}
			deleteCheckpointMeta(cpName)
		}
		id, err := r.create(rescueEnv)
		createdCh <- createResult{id: id, usedCP: false, err: err}
	}()
	cleanupCreated := func() {
		res := <-createdCh
		if res.err == nil && res.id != "" {
			_, _ = r.run(nil, r.args([]string{"destroy", res.id}))
		}
	}

	// Prepare linux axon binary and hashes in parallel while the sandbox boots.
	axon := filepath.Join(home(), "axon-linux-amd64")
	type buildResult struct {
		sha string
		err error
	}
	buildCh := make(chan buildResult, 1)
	go func() {
		build := exec.Command("go", "build", "-trimpath", "-ldflags", "-s -w", "-o", axon, "./cmd/axon")
		build.Dir = c.AxonRepo
		build.Env = append(os.Environ(), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0", "GOFLAGS=-mod=readonly")
		if msg, err := build.CombinedOutput(); err != nil {
			buildCh <- buildResult{err: fmt.Errorf("build axon: %s", lastLines(string(msg), 10))}
			return
		}
		sha, err := sha256File(axon)
		buildCh <- buildResult{sha: sha, err: err}
	}()

	// RPC starts require the broker. For Rescue alone it's best effort.
	type gliaResult struct {
		path, sha string
		err       error
	}
	gliaCh := make(chan gliaResult, 1)
	go func() {
		if rescueEnv == nil && !o.noAttach {
			gliaCh <- gliaResult{}
			return
		}
		path, sha, err := buildSandboxGlia()
		gliaCh <- gliaResult{path, sha, err}
	}()

	type homeHashResult struct {
		sha string
		err error
	}
	homeCh := make(chan homeHashResult, 1)
	go func() {
		sha, err := sha256Home(userHome, c.Home)
		homeCh <- homeHashResult{sha: sha, err: err}
	}()

	tmp, err := os.MkdirTemp("", "glia-")
	if err != nil {
		<-buildCh
		<-homeCh
		<-gliaCh
		cleanupCreated()
		return err
	}
	defer os.RemoveAll(tmp)

	userName, _ := git(repo, "config", "user.name")
	userEmail, _ := git(repo, "config", "user.email")

	bRes := <-buildCh
	hRes := <-homeCh
	gRes := <-gliaCh
	if gRes.err != nil {
		if o.noAttach {
			cleanupCreated()
			return fmt.Errorf("prepare sandbox broker: %w", gRes.err)
		}
		step("live control is unavailable for this task (%v)", gRes.err)
		gRes = gliaResult{}
	}
	if bRes.err != nil {
		cleanupCreated()
		return bRes.err
	}
	if hRes.err != nil {
		cleanupCreated()
		return hRes.err
	}

	providers := map[string]any{}
	for entry, upstream := range c.Providers {
		providers[entry] = map[string]string{
			"api": "soma", "baseUrl": "http://__SOMA_HOST__:7662", "apiKey": "$SOMA_TOKEN", "upstream": upstream,
		}
	}
	models, _ := json.Marshal(map[string]any{"providers": providers})
	localSomaURL, localSomaTok, hasLocalSoma := somaEndpoint(c)
	sandboxSomaTok := localSomaTok
	if hasLocalSoma && localSomaTok != "" {
		mintedTok, mintedID, err := mintSandboxSomaToken(localSomaURL, localSomaTok, t.ID)
		if err != nil {
			step("soma sandbox token unavailable (%v); using existing token", err)
		} else {
			sandboxSomaTok = mintedTok
			t.SomaTokenID = mintedID
		}
	}
	taskBytes := map[string][]byte{
		"root/.axon/models.json":   models,
		"root/.axon/settings.json": sandboxSettings(chosenModel),
		"root/.axon/state.json":    sandboxState(t.Repo),
		"root/glia/prompt":         []byte(prompt),
		"root/glia/sid":            []byte(t.Session),
		"root/glia/model":          []byte(chosenModel),
	}
	if hasLocalSoma && sandboxSomaTok != "" {
		taskBytes["root/glia/soma.token"] = []byte(sandboxSomaTok)
	}
	var taskTrees [][2]string
	for _, name := range rc.Copy {
		taskTrees = append(taskTrees, [2]string{strings.TrimPrefix(filepath.ToSlash(filepath.Join(t.Repo, name)), "/"), filepath.Join(repo, name)})
	}
	if t.Session != "" {
		for _, name := range sessionPaths(cwd, sessionFile, t.Session) {
			taskTrees = append(taskTrees, [2]string{"root/.axon/sessions/" + filepath.ToSlash(name), filepath.Join(axonHome(), "sessions", name)})
		}
	}

	// Pre-build the expected archive while waiting for sandbox creation.
	bundle := filepath.Join(tmp, "in.bundle")
	bundleMode := "full" // "none", "inc", or "full"
	if hasCP && cpMeta.BaseCommit != "" {
		if t.Base == cpMeta.BaseCommit {
			bundleMode = "none"
		} else if _, err := git(t.localRepo(), "merge-base", "--is-ancestor", cpMeta.BaseCommit, t.Base); err == nil {
			bundleMode = "inc"
		}
	}
	if bundleMode == "inc" {
		if _, err := git(t.localRepo(), "bundle", "create", "-q", bundle, t.baseRef(), "^"+cpMeta.BaseCommit); err != nil {
			bundleMode = "full"
		}
	}
	if bundleMode == "full" {
		if _, err := git(t.localRepo(), "bundle", "create", "-q", bundle, t.baseRef()); err != nil {
			revokeSandboxSomaToken(t, c)
			cleanupCreated()
			return err
		}
	}

	created := <-createdCh
	if created.err != nil {
		revokeSandboxSomaToken(t, c)
		return created.err
	}
	t.Sandbox = created.id
	if err := saveTask(t); err != nil {
		return err
	}

	step("upload axon and the repository")
	if created.usedCP {
		up := newArchive()
		if bRes.sha != cpMeta.AxonSHA256 {
			if err := up.tree("root/bin/axon", axon); err != nil {
				return err
			}
		}
		if gRes.path != "" && gRes.sha != cpMeta.GliaSHA256 {
			if err := up.tree("root/bin/glia", gRes.path); err != nil {
				return err
			}
		}
		if hRes.sha != cpMeta.HomeSHA256 {
			for _, name := range c.Home {
				if err := up.tree("root/"+filepath.ToSlash(name), filepath.Join(userHome, name)); err != nil {
					return err
				}
			}
		}
		if bundleMode != "none" {
			if err := up.tree("root/glia/in.bundle", bundle); err != nil {
				return err
			}
		}
		for _, tree := range taskTrees {
			if err := up.tree(tree[0], tree[1]); err != nil {
				return err
			}
		}
		for name, data := range taskBytes {
			if err := up.bytes(name, data); err != nil {
				return err
			}
		}
		setupLines := []string{
			"set -e",
			"chmod +x " + remoteAxon,
			"[ ! -f " + remoteGlia + " ] || chmod +x " + remoteGlia,
			`sed -i "s/__SOMA_HOST__/$SOMA_HOST/" /root/.axon/models.json`,
			writeConnectionScript(chosenModel, localSomaURL),
			"git init -q " + quote(t.Repo),
			"cd " + quote(t.Repo),
		}
		switch bundleMode {
		case "none":
			setupLines = append(setupLines,
				"git fetch -q "+remoteCacheRepo+" refs/heads/glia-base:refs/heads/"+quote(t.branch()),
			)
		case "inc":
			setupLines = append(setupLines,
				"git fetch -q "+remoteCacheRepo+" refs/heads/glia-base:refs/glia/cache-base",
				"git fetch -q "+remoteDir+"/in.bundle "+quote(t.baseRef()+":refs/heads/"+t.branch()),
				"git update-ref -d refs/glia/cache-base",
				"rm -f "+remoteDir+"/in.bundle",
			)
		default:
			setupLines = append(setupLines,
				"git fetch -q "+remoteDir+"/in.bundle "+quote(t.baseRef()+":refs/heads/"+t.branch()),
				"rm -f "+remoteDir+"/in.bundle",
			)
		}
		setupLines = append(setupLines,
			"git checkout -q "+quote(t.branch()),
			"git config user.name "+quote(userName),
			"git config user.email "+quote(userEmail),
			"mkdir -p "+quote(t.Dir),
		)
		if setupCommand != "" && !cpMeta.GlobalSetup {
			setupLines = append(setupLines,
				"cd "+quote(t.Repo)+" && { "+setupCommand+"\n} >"+remoteDir+"/setup.log 2>&1 || { echo GLIA_SETUP_FAILED >&2; tail -n 15 "+remoteDir+"/setup.log >&2; exit 1; }",
			)
		}
		if o.noAttach {
			setupLines = append(setupLines, remoteGlia+" version >/dev/null")
		}
		if err := up.sendAndExec(r, t.Sandbox, strings.Join(setupLines, "\n")); err != nil {
			if setupCommand != "" && strings.Contains(err.Error(), "GLIA_SETUP_FAILED") {
				return fmt.Errorf("setup failed, sandbox kept as task %s: %w", t.ID, err)
			}
			return err
		}
	} else {
		// Cold boot: ensure we have a full bundle, populate base state, capture a
		// clean checkpoint (without secrets/sessions/copy files), then apply task files.
		if bundleMode != "full" {
			if _, err := git(t.localRepo(), "bundle", "create", "-q", bundle, t.baseRef()); err != nil {
				return err
			}
		}
		baseUp := newArchive()
		if err := baseUp.tree("root/bin/axon", axon); err != nil {
			return err
		}
		if gRes.path != "" {
			if err := baseUp.tree("root/bin/glia", gRes.path); err != nil {
				return err
			}
		}
		if err := baseUp.tree("root/glia/in.bundle", bundle); err != nil {
			return err
		}
		for _, name := range c.Home {
			if err := baseUp.tree("root/"+filepath.ToSlash(name), filepath.Join(userHome, name)); err != nil {
				return err
			}
		}
		globalSetup := setupIsGlobal(setupCommand)
		baseLines := []string{
			"set -e",
			"chmod +x " + remoteAxon,
			"[ ! -f " + remoteGlia + " ] || chmod +x " + remoteGlia,
			"rm -rf " + remoteCacheRepo,
			"git init --bare -q " + remoteCacheRepo,
			"git --git-dir=" + remoteCacheRepo + " fetch -q " + remoteDir + "/in.bundle " + quote(t.baseRef()+":refs/heads/glia-base"),
			"rm -f " + remoteDir + "/in.bundle",
		}
		if setupCommand != "" && globalSetup {
			baseLines = append(baseLines,
				"{ "+setupCommand+"\n} >"+remoteDir+"/setup.log 2>&1 || { echo GLIA_SETUP_FAILED >&2; tail -n 15 "+remoteDir+"/setup.log >&2; exit 1; }",
			)
		}
		if err := baseUp.sendAndExec(r, t.Sandbox, strings.Join(baseLines, "\n")); err != nil {
			if setupCommand != "" && strings.Contains(err.Error(), "GLIA_SETUP_FAILED") {
				return fmt.Errorf("setup failed, sandbox kept as task %s: %w", t.ID, err)
			}
			return err
		}
		if err := r.checkpointCreate(t.Sandbox, cpName); err == nil {
			_ = saveCheckpoint(checkpointMeta{
				Name:         cpName,
				AxonSHA256:   bRes.sha,
				GliaSHA256:   gRes.sha,
				HomeSHA256:   hRes.sha,
				BaseCommit:   t.Base,
				SetupCommand: setupCommand,
				GlobalSetup:  globalSetup,
			})
		}

		taskUp := newArchive()
		for _, tree := range taskTrees {
			if err := taskUp.tree(tree[0], tree[1]); err != nil {
				return err
			}
		}
		for name, data := range taskBytes {
			if err := taskUp.bytes(name, data); err != nil {
				return err
			}
		}
		taskLines := []string{
			"set -e",
			`sed -i "s/__SOMA_HOST__/$SOMA_HOST/" /root/.axon/models.json`,
			writeConnectionScript(chosenModel, localSomaURL),
			"git init -q " + quote(t.Repo),
			"cd " + quote(t.Repo),
			"git fetch -q " + remoteCacheRepo + " refs/heads/glia-base:refs/heads/" + quote(t.branch()),
			"git checkout -q " + quote(t.branch()),
			"git config user.name " + quote(userName),
			"git config user.email " + quote(userEmail),
			"mkdir -p " + quote(t.Dir),
		}
		if setupCommand != "" && !globalSetup {
			taskLines = append(taskLines,
				"cd "+quote(t.Repo)+" && { "+setupCommand+"\n} >"+remoteDir+"/setup.log 2>&1 || { echo GLIA_SETUP_FAILED >&2; tail -n 15 "+remoteDir+"/setup.log >&2; exit 1; }",
			)
		}
		if o.noAttach {
			taskLines = append(taskLines, remoteGlia+" version >/dev/null")
		}
		if err := taskUp.sendAndExec(r, t.Sandbox, strings.Join(taskLines, "\n")); err != nil {
			if setupCommand != "" && strings.Contains(err.Error(), "GLIA_SETUP_FAILED") {
				return fmt.Errorf("setup failed, sandbox kept as task %s: %w", t.ID, err)
			}
			return err
		}
	}

	if o.noAttach {
		return json.NewEncoder(os.Stdout).Encode(map[string]string{"id": t.ID})
	}
	if prompt == "" {
		if isTerminal(os.Stdin) && isTerminal(os.Stdout) {
			return attachTask(t, c, o.home)
		}
		fmt.Printf("task %s is ready. Work in it with: glia attach %s\n", t.ID, t.ID)
		return nil
	}
	step("start axon")
	ask := remoteAsk(t.Session, chosenModel)
	work := "cd " + quote(t.Dir) + " && AXON_REMOTE=" + quote(t.ID) + " " + ask + ` "$(cat ` + remoteDir + `/prompt)" > ` + remoteDir + `/result.json 2> ` + remoteDir + `/log; status=$?; ` + dropboxUploadScript(t) + "; {\n" + rescueUploadScript(t) + "\n} >/dev/null 2>&1 || true; echo \"$status\" > " + remoteDir + `/exit; if [ "$status" -eq 0 ]; then rm -f ` + remoteDir + `/model; fi`
	if _, err := r.run(nil, r.args([]string{"exec", "--id", t.Sandbox, "--detach"}, "--", work)); err != nil {
		return err
	}
	if isTerminal(os.Stdout) {
		step("axon is working in the sandbox; Ctrl+C stops watching, not the work")
		return watchTask(t, c, o.home)
	}
	fmt.Printf("task %s is running in the sandbox; you can close this machine.\nwatch it:       glia watch %s\nbring it home:  glia back %s\n", t.ID, t.ID, t.ID)
	return nil
}

// remote continues an axon session in a sandbox, or returns to the sandbox
// that already holds it.
func remote(args []string) error {
	fs := flag.NewFlagSet("remote", flag.ExitOnError)
	session := fs.String("session", "", "the axon session to continue")
	fs.Parse(args)
	prompt := strings.Join(fs.Args(), " ")
	cwd, err := os.Getwd()
	if err != nil {
		return err
	}
	c, err := loadConfig()
	if err != nil {
		return err
	}
	tasks, err := loadTasks()
	if err != nil {
		return err
	}
	for i := len(tasks) - 1; i >= 0; i-- {
		t := tasks[i]
		if t.Stopped || t.Dir != cwd || *session != "" && t.Session != *session {
			continue
		}
		if _, err := (railway{c}).exec(t.Sandbox, nil, "true"); err != nil {
			t.Stopped = true
			if err := saveTask(t); err != nil {
				return err
			}
			step("the sandbox of task %s no longer exists; starting a new one", t.ID)
			continue
		}
		step("task %s already holds this session", t.ID)
		return attachTask(t, c, true)
	}
	return launch(launchOptions{session: *session, prompt: prompt, home: true})
}

func list(args []string) error {
	fs := flag.NewFlagSet("list", flag.ExitOnError)
	all := fs.Bool("all", false, "include stopped tasks")
	asJSON := fs.Bool("json", false, "show tasks as JSON")
	here := fs.Bool("here", false, "only remote worktrees of this repository")
	fs.Parse(args)
	tasks, err := loadTasks()
	if err != nil {
		return err
	}
	origin := ""
	if *here {
		cwd, _ := os.Getwd()
		origin, _ = originRepo(cwd)
	}
	type entry struct {
		ID       string `json:"id"`
		Worktree string `json:"worktree"`
		Origin   string `json:"origin"`
		Path     string `json:"path"`
		Branch   string `json:"branch"`
		Stopped  bool   `json:"stopped"`
	}
	entries := []entry{}
	shown := 0
	for _, t := range tasks {
		if *here && (origin == "" || t.Worktree == "" || t.Origin != origin) {
			continue
		}
		if t.Stopped && !*all {
			continue
		}
		if *asJSON {
			entries = append(entries, entry{t.ID, t.Worktree, t.Origin, t.Dir, t.branch(), t.Stopped})
			continue
		}
		state := "running, work not fetched"
		switch {
		case t.Stopped && !t.Fetched.IsZero():
			state = "stopped, collected " + t.Fetched.Format("2006-01-02 15:04")
		case t.Stopped:
			state = "stopped"
		case !t.Fetched.IsZero():
			state = "running, fetched " + t.Fetched.Format("15:04")
		}
		fmt.Printf("%s  %s  %s  %s\n", t.ID, t.Created.Format("2006-01-02 15:04"), filepath.Base(t.Repo), state)
		shown++
	}
	if *asJSON {
		return json.NewEncoder(os.Stdout).Encode(entries)
	}
	if shown == 0 && !*all {
		fmt.Println("no running tasks (glia list --all shows stopped ones)")
	}
	return nil
}

func watch(args []string) error {
	t, c, err := taskAndConfig(args)
	if err != nil {
		return err
	}
	return watchTask(t, c, false)
}

// watchTask prints the steps of a task that works on a prompt until it
// finishes. Ctrl+C stops watching, not the task. With home set, it brings
// the session back to this machine once the task has finished.
func watchTask(t task, c config, home bool) error {
	r := railway{c}
	script := strings.Join([]string{
		"[ -s " + remoteDir + "/prompt ] || { echo NOPROMPT; exit 0; }",
		"touch " + remoteDir + "/log",
		"tail -n +1 -f " + remoteDir + "/log & tp=$!",
		"while [ ! -f " + remoteDir + "/exit ]; do sleep 1; done",
		"sleep 1; kill $tp 2>/dev/null",
		"echo; python3 -c 'import json;print(json.load(open(\"" + remoteDir + "/result.json\"))[\"final_output\"])' 2>/dev/null",
		"echo GLIA_EXIT=$(cat " + remoteDir + "/exit)",
	}, "\n")
	cmd := exec.Command("railway", r.args([]string{"exec", "--id", t.Sandbox}, "--", script)...)
	// Ctrl+C ends the watching only: glia stops the railway child and says what to do next.
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	out, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan struct{})
	defer close(done)
	go func() {
		select {
		case <-interrupts:
			cmd.Process.Kill()
		case <-done:
		}
	}()
	finished, noPrompt := false, false
	lines := bufio.NewScanner(out)
	lines.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for lines.Scan() {
		line := lines.Text()
		switch {
		case line == "NOPROMPT":
			noPrompt = true
		case strings.HasPrefix(line, "GLIA_EXIT="):
			finished = true
			if code := strings.TrimPrefix(line, "GLIA_EXIT="); code != "0" {
				fmt.Printf("axon ended with exit status %s\n", code)
			}
		case strings.HasPrefix(line, "tool: "):
			fmt.Println("  " + strings.TrimPrefix(line, "tool: "))
		default:
			fmt.Println(line)
		}
	}
	runErr := cmd.Wait()
	switch {
	case noPrompt:
		return fmt.Errorf("task %s works on no prompt; open it with glia attach %s", t.ID, t.ID)
	case !finished:
		if runErr != nil && sandboxGone(errors.New(errOut.String())) {
			return errors.New(lastLines(errOut.String(), 3))
		}
		fmt.Printf("\ntask %s keeps working in the sandbox; you can close this machine.\nwatch it again:  glia watch\nbring it home:   glia back\n", t.ID)
		return nil
	case !home:
		return nil
	}
	return backTask(t, c)
}

func status(args []string) error {
	t, c, err := taskAndConfig(args)
	if err != nil {
		return err
	}
	script := strings.Join([]string{
		"cd " + quote(t.remoteRepo()),
		"if [ -f " + remoteDir + "/session ]; then echo 'state: axon is open (glia attach)'",
		"elif [ -f " + remoteDir + "/exit ]; then echo \"state: finished, exit $(cat " + remoteDir + "/exit)\"",
		"elif [ -s " + remoteDir + "/prompt ]; then echo 'state: working'",
		"else echo 'state: waiting for glia attach'; fi",
		"echo 'commits:'; git log --oneline " + t.Base + "..HEAD | sed 's/^/  /'",
		"echo \"uncommitted files: $(git status --short | wc -l | tr -d ' ')\"",
		"if [ -s " + remoteDir + "/log ]; then echo 'last steps:'; tail -n 5 " + remoteDir + "/log | cut -c1-160 | sed 's/^/  /'; fi",
		"if [ -s " + remoteDir + "/result.json ]; then echo 'answer:'; python3 -c 'import json;print(json.load(open(\"" + remoteDir + "/result.json\"))[\"final_output\"])' | sed 's/^/  /'; fi",
	}, "\n")
	out, err := railway{c}.exec(t.Sandbox, nil, script)
	fmt.Print(out)
	return err
}

func attach(args []string) error {
	t, c, err := taskAndConfig(args)
	if err != nil {
		return err
	}
	return attachTask(t, c, false)
}

// rpcCommand runs axon rpc inside the sandbox over raw stdio, for clients
// such as `axon attach -- glia rpc [id]`. With --broker (or when
// /root/glia/control.sock already exists in the sandbox), it attaches to the
// live control broker instead of starting a separate axon rpc process.
func rpcCommand(args []string) error {
	fs := flag.NewFlagSet("rpc", flag.ContinueOnError)
	useBroker := fs.Bool("broker", false, "attach to or start the live control broker in the sandbox")
	pos, err := parseInterspersedFlags(fs, args)
	if err != nil {
		return err
	}
	t, c, err := taskAndConfig(pos)
	if err != nil {
		return err
	}
	r := railway{c}
	how, err := r.exec(t.Sandbox, nil, rpcProbeScript(t, *useBroker))
	if err != nil {
		return err
	}
	script := directRpcScript(t)
	switch strings.TrimSpace(how) {
	case rpcViaStart:
		if _, err := r.run(nil, r.args([]string{"exec", "--id", t.Sandbox, "--detach"}, "--", brokerStartScript(t))); err != nil {
			return err
		}
		script = brokerAttachScript()
	case rpcViaBroker:
		script = brokerAttachScript()
	}
	cmd := exec.Command("railway", r.args([]string{"exec", "--id", t.Sandbox}, "--", script)...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	return cmd.Run()
}

// remoteState reports what axon does in the sandbox: "BUSY" while it works on
// a prompt without a terminal, the durable session's name while its
// interface is open, and "" otherwise.
func remoteState(t task, r railway) (string, error) {
	state, err := r.exec(t.Sandbox, nil, strings.Join([]string{
		"if [ -s " + remoteDir + "/session ]; then cat " + remoteDir + "/session",
		"elif [ -s " + remoteDir + "/prompt ] && [ ! -f " + remoteDir + "/exit ]; then echo BUSY; fi",
	}, "\n"))
	return strings.TrimSpace(state), err
}

// attachTask opens axon in the sandbox. With home set, it brings the session
// back to this machine once the remote axon has ended.
func attachTask(t task, c config, home bool) error {
	r := railway{c}
	state, err := remoteState(t, r)
	if err != nil {
		return err
	}
	if state == "BUSY" {
		return fmt.Errorf("axon is still working on the prompt; see glia status %s", t.ID)
	}
	sshArgs := r.args([]string{"ssh", "--id", t.Sandbox})
	if state != "" {
		sshArgs = append(sshArgs, "--session", state)
	} else {
		model, err := remoteModel(t, r)
		if err != nil {
			return err
		}
		sid := remoteDir + "/sid"
		axon := remoteAxon + " --model " + quote(model)
		sshArgs = append(sshArgs, "--", strings.Join([]string{
			"cd " + quote(t.remoteCwd()),
			`echo "$RAILWAY_DURABLE_SESSION_NAME" > ` + remoteDir + "/session",
			"[ -s " + sid + " ] || python3 -c 'import json;print(json.load(open(\"" + remoteDir + "/result.json\"))[\"session_id\"])' > " + sid + " 2>/dev/null",
			"export AXON_REMOTE=" + quote(t.ID) + " AXON_DETACH=" + detachPipe,
			"rm -f " + detachPipe + "; mkfifo " + detachPipe,
			"if [ -s " + sid + " ]; then " + axon + ` --resume "$(cat ` + sid + `)"; elif [ -n "$(ls -A /root/.axon/sessions 2>/dev/null)" ]; then ` + axon + " -c; else " + axon + "; fi && rm -f " + remoteDir + "/model",
			dropboxUploadScript(t),
			"{\n" + rescueUploadScript(t) + "\n} >/dev/null 2>&1 || true",
			"rm -f " + remoteDir + "/session",
		}, "; "))
	}
	cmd := exec.Command("railway", sshArgs...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	// The remote axon's /detach writes to a pipe in the sandbox. This second
	// connection waits on it and then ends the first one from this side.
	waiter := exec.Command("railway", r.args([]string{"exec", "--id", t.Sandbox}, "--", "while [ ! -p "+detachPipe+" ]; do sleep 0.2; done; cat "+detachPipe)...)
	if out, err := waiter.StdoutPipe(); err == nil && waiter.Start() == nil {
		go func() {
			said, _ := io.ReadAll(out)
			if strings.Contains(string(said), "detach") {
				endConnection(cmd.Process.Pid)
			}
		}()
		defer func() {
			waiter.Process.Kill()
			waiter.Wait()
		}()
	}
	runErr := cmd.Wait()
	state, err = remoteState(t, r)
	if err != nil {
		return err
	}
	if state != "" {
		// The remote axon never got to restore the terminal.
		os.Stdout.WriteString("\x1b[?2026l\x1b[?1006l\x1b[?1002l\x1b[?1004l\x1b[?2004l\x1b[0m\x1b[?25h\x1b[?1049l\x1b]7501;app=axon:state=clear\x1b\\")
		fmt.Printf("axon keeps running in the sandbox as task %s.\nreturn to it:   /remote in axon, or glia attach %s\nbring it home:  /local in the sandbox, or glia back %s\n", t.ID, t.ID, t.ID)
		return nil
	}
	if !home {
		return runErr
	}
	return backTask(t, c)
}

// endConnection ends the SSH connection that the railway command with this
// process id runs, so SSH restores the terminal itself.
func endConnection(railwayPid int) {
	out, _ := exec.Command("pgrep", "-P", fmt.Sprint(railwayPid)).Output()
	ended := false
	for _, field := range strings.Fields(string(out)) {
		var pid int
		if _, err := fmt.Sscan(field, &pid); err == nil && syscall.Kill(pid, syscall.SIGTERM) == nil {
			ended = true
		}
	}
	if !ended {
		syscall.Kill(railwayPid, syscall.SIGTERM)
	}
}

func recoverableTaskAndConfig(args []string) (task, config, error) {
	t, err := pickTask(args)
	if err != nil {
		return t, config{}, err
	}
	if t.Worktree == "" || !t.Stopped {
		return taskAndConfig(args)
	}
	current = &t
	c, err := loadConfig()
	return t, c, err
}

func back(args []string) error {
	t, c, err := recoverableTaskAndConfig(args)
	if err != nil {
		return err
	}
	if t.Stopped {
		if t.Worktree != "" {
			if err := recoverWorktree(&t, c); err != nil {
				return err
			}
		} else if t.Fetched.IsZero() {
			if _, err := fetchFromDropbox(&t, c); err != nil {
				return err
			}
		}
		if err := returnWork(&t); err != nil {
			return err
		}
		deleteFromDropbox(t, c)
		revokeSandboxSomaToken(t, c)
		return resumeLocalAxon(t)
	}
	state, err := remoteState(t, railway{c})
	if err != nil {
		if sandboxGone(err) {
			if t.Worktree != "" {
				if derr := recoverWorktree(&t, c); derr != nil {
					return derr
				}
			} else if t.Fetched.IsZero() {
				if _, derr := fetchFromDropbox(&t, c); derr != nil {
					return err
				}
			} else {
				t.Stopped = true
				_ = saveTask(t)
			}
			if err := returnWork(&t); err != nil {
				return err
			}
			deleteFromDropbox(t, c)
			revokeSandboxSomaToken(t, c)
			return resumeLocalAxon(t)
		}
		return err
	}
	switch {
	case state == "BUSY":
		return fmt.Errorf("axon is still working on the prompt; see glia status %s, or end it with glia stop %s", t.ID, t.ID)
	case state != "":
		return fmt.Errorf("axon is still open in the sandbox; use /local there, or end it with glia stop %s", t.ID)
	}
	return backTask(t, c)
}

func recoverWorktree(t *task, c config) error {
	_, err := fetchFromDropbox(t, c)
	if errors.Is(err, errNoSavedWork) && !t.Fetched.IsZero() {
		step("soma holds no newer work; using the pull of %s", t.Fetched.Format("2006-01-02 15:04"))
		t.Stopped = true
		return saveTask(*t)
	}
	return err
}

func returnWork(t *task) error {
	if t.Worktree == "" {
		return applyWork(t)
	}
	return comeHomeWorktree(t)
}

func comeHomeWorktree(t *task) error {
	if _, err := os.Lstat(t.Repo); err == nil {
		return fmt.Errorf("the reserved path already exists: %s", t.Repo)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	head, err := sandboxHead(*t)
	if err != nil {
		return err
	}
	branch, err := git(t.localRepo(), "rev-parse", "--verify", "refs/heads/"+t.branch())
	if err != nil || branch != head {
		return fmt.Errorf("branch %s is not at the sandbox's HEAD; resolve its local commits before glia back", t.branch())
	}
	if _, err := git(t.localRepo(), "worktree", "add", t.Repo, t.branch()); err != nil {
		return err
	}
	diff, err := git(t.localRepo(), "diff", "--binary", head, t.resultRef())
	if err != nil {
		return err
	}
	if diff != "" {
		if _, err := gitInput(t.Repo, strings.NewReader(diff+"\n"), "apply"); err != nil {
			return err
		}
	}
	return nil
}

func resumeLocalAxon(t task) error {
	if t.Worktree != "" {
		fmt.Printf("the worktree is at %s on branch %s\n", t.Repo, t.branch())
	}
	axon, err := exec.LookPath("axon")
	if err != nil || t.Session == "" || !isTerminal(os.Stdin) || !isTerminal(os.Stdout) {
		if t.Session != "" {
			fmt.Printf("continue here with: axon --resume %s\n", t.Session)
		}
		return nil
	}
	if err := os.Chdir(t.Dir); err != nil {
		return err
	}
	return syscall.Exec(axon, []string{axon, "--resume", t.Session}, os.Environ())
}

// backTask puts the sandbox's work into the working tree, destroys the
// sandbox, and opens axon here on the session the sandbox continued.
func backTask(t task, c config) error {
	quiet = true
	if t.Worktree != "" && t.Stopped {
		if err := recoverWorktree(&t, c); err != nil {
			return err
		}
	} else if _, err := fetchTask(&t, c); err != nil {
		if t.Worktree == "" || !sandboxGone(err) {
			return fmt.Errorf("the sandbox is kept: %w", err)
		}
		if err := recoverWorktree(&t, c); err != nil {
			return err
		}
	}
	if err := returnWork(&t); err != nil {
		return fmt.Errorf("the sandbox is kept: %w", err)
	}
	if !t.Stopped {
		r := railway{c}
		if _, err := r.run(nil, r.args([]string{"destroy", t.Sandbox})); err != nil {
			return err
		}
	}
	t.Stopped = true
	if err := saveTask(t); err != nil {
		return err
	}
	deleteFromDropbox(t, c)
	revokeSandboxSomaToken(t, c)
	step("sandbox destroyed")
	return resumeLocalAxon(t)
}

func preview(args []string) error {
	var id, ports []string
	for _, a := range args {
		if candidate, err := pickTask([]string{a}); err == nil {
			id = append(id, candidate.ID)
		} else if strings.Trim(a, "0123456789:") == "" {
			ports = append(ports, a)
		} else {
			id = append(id, a)
		}
	}
	t, c, err := taskAndConfig(id)
	if err != nil {
		return err
	}
	if len(ports) == 0 {
		rc, err := loadRepoConfig(t.Repo)
		if err != nil {
			return err
		}
		ports = rc.Ports
	}
	if len(ports) == 0 {
		return errors.New("no port: pass one, or set \"ports\" in .glia.json")
	}
	r := railway{c}
	cmd := exec.Command("railway", r.args([]string{"forward", "--id", t.Sandbox}, ports...)...)
	interrupts := make(chan os.Signal, 1)
	signal.Notify(interrupts, os.Interrupt)
	defer signal.Stop(interrupts)
	reader, writer := io.Pipe()
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, writer, writer
	done := make(chan struct{})
	go func() {
		defer close(done)
		lines := bufio.NewScanner(reader)
		for lines.Scan() {
			line := lines.Text()
			if strings.HasPrefix(line, "Warning: Railway sandboxes") || strings.HasPrefix(line, "Using SSH key") || strings.Contains(line, "Forwarding to sandbox") {
				continue
			}
			if strings.TrimSpace(line) != "" {
				fmt.Println(strings.TrimSpace(line))
			}
		}
	}()
	err = cmd.Run()
	writer.Close()
	<-done
	if err != nil && sandboxGone(err) {
		return err
	}
	return nil
}

func fetch(args []string) error {
	t, c, err := recoverableTaskAndConfig(args)
	if err != nil {
		return err
	}
	if t.Stopped {
		_, err = fetchFromDropbox(&t, c)
		return err
	}
	_, err = fetchTask(&t, c)
	if err != nil && sandboxGone(err) {
		if _, derr := fetchFromDropbox(&t, c); derr == nil {
			return nil
		} else if t.Worktree != "" {
			return derr
		}
	}
	return err
}

// quiet leaves out what only matters to someone who fetches by hand.
var quiet bool

// fetchTask brings the sandbox's work and axon sessions back. It reports
// whether the sandbox changed anything.
func fetchTask(t *task, c config) (bool, error) {
	r := railway{c}
	step("fetch the work")
	script := "set -e\ncd " + quote(t.remoteRepo()) + "\n" + "c=$(sh -c " + quote(snapshotScript) + ")\n" + strings.Join([]string{
		`[ -n "$c" ] || exit 1`,
		// Reuse the last snapshot when nothing changed, so fetching twice gives the same commit.
		`if prev=$(git rev-parse -q --verify refs/glia/out) && [ "$c" != "$(git rev-parse HEAD)" ] && [ "$(git rev-parse "$prev^")" = "$(git rev-parse HEAD)" ] && [ "$(git rev-parse "$prev^{tree}")" = "$(git rev-parse "$c^{tree}")" ]; then c=$prev; fi`,
		`git update-ref refs/glia/out "$c"`,
		`if [ "$c" = ` + t.Base + ` ]; then echo NOCHANGE; exit 0; fi`,
		"git bundle create -q " + remoteDir + "/out.bundle refs/glia/out ^" + t.Base,
		"echo BUNDLE_READY",
	}, "\n")
	out, err := r.exec(t.Sandbox, nil, script)
	if err != nil {
		return false, err
	}
	out = strings.TrimSpace(out)
	changed := out != "NOCHANGE"
	if !changed {
		step("the sandbox changed no files")
		if t.Worktree != "" {
			previous, _ := git(t.localRepo(), "rev-parse", "-q", "--verify", t.resultRef())
			if _, err := git(t.localRepo(), "update-ref", t.resultRef(), t.Base); err != nil {
				return false, err
			}
			if err := landWorktreeBranch(*t, previous); err != nil {
				return false, err
			}
		}
	} else {
		if out != "BUNDLE_READY" {
			return false, errors.New("the sandbox did not confirm that its work bundle is ready")
		}
		bundle, err := r.download(t.Sandbox, remoteDir+"/out.bundle")
		if err != nil {
			return false, fmt.Errorf("download work bundle: %w", err)
		}
		if err := landWork(*t, bundle); err != nil {
			return false, err
		}
	}
	newest, err := fetchSessions(*t, r)
	if err != nil {
		return changed, fmt.Errorf("the work is fetched, the axon session is not: %w", err)
	}
	if newest != "" {
		t.Session = newest
	}
	t.Fetched = time.Now()
	return changed, saveTask(*t)
}

func landWork(t task, data []byte) error {
	tmp, err := os.MkdirTemp("", "glia-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmp)
	bundle := filepath.Join(tmp, "out.bundle")
	if err := os.WriteFile(bundle, data, 0o600); err != nil {
		return err
	}
	previous, _ := git(t.localRepo(), "rev-parse", "-q", "--verify", t.resultRef())
	if _, err := git(t.localRepo(), "-c", "fetch.fsckObjects=true", "fetch", "-q", bundle, "+refs/glia/out:"+t.resultRef()); err != nil {
		return err
	}
	if t.Worktree != "" {
		result, _ := git(t.localRepo(), "rev-parse", t.resultRef())
		if result == t.Base {
			step("the sandbox changed no files")
		}
	}
	stat, _ := git(t.localRepo(), "diff", "--stat", t.Base, t.resultRef())
	fmt.Printf("%s\n", stat)
	if t.Worktree != "" {
		return landWorktreeBranch(t, previous)
	}
	if quiet {
		git(t.localRepo(), "branch", "-f", t.branch(), t.resultRef())
		return nil
	}
	if commits, _ := git(t.localRepo(), "log", "--oneline", "--grep", "^glia: uncommitted work$", "--invert-grep", t.Base+".."+t.resultRef()); commits != "" {
		fmt.Printf("commits made in the sandbox:\n%s\n", commits)
	}
	// Move the branch only when it holds nothing but earlier fetched work.
	current, _ := git(t.localRepo(), "rev-parse", "-q", "--verify", "refs/heads/"+t.branch())
	_, notAncestor := git(t.localRepo(), "merge-base", "--is-ancestor", "refs/heads/"+t.branch(), t.resultRef())
	if current != "" && current != previous && notAncestor != nil {
		fmt.Printf("branch %s has commits of its own and was not moved. The work is at %s.\n", t.branch(), t.resultRef())
		return nil
	}
	if _, err := git(t.localRepo(), "branch", "-f", t.branch(), t.resultRef()); err != nil {
		fmt.Printf("branch %s was not moved (%v). The work is at %s.\n", t.branch(), err, t.resultRef())
		return nil
	}
	fmt.Printf("the work is on branch %s; nothing was checked out.\n", t.branch())
	return nil
}

func sandboxHead(t task) (string, error) {
	result, err := git(t.localRepo(), "rev-parse", "--verify", t.resultRef())
	if err != nil {
		return "", err
	}
	subject, err := git(t.localRepo(), "show", "-s", "--format=%s", result)
	if err != nil {
		return "", err
	}
	if subject == "glia: uncommitted work" {
		return git(t.localRepo(), "rev-parse", result+"^1")
	}
	return result, nil
}

func landWorktreeBranch(t task, previous string) error {
	head, err := sandboxHead(t)
	if err != nil {
		return err
	}
	previousHead := previous
	if previous != "" {
		subject, _ := git(t.localRepo(), "show", "-s", "--format=%s", previous)
		if subject == "glia: uncommitted work" {
			previousHead, _ = git(t.localRepo(), "rev-parse", previous+"^1")
		}
	}
	current, _ := git(t.localRepo(), "rev-parse", "-q", "--verify", "refs/heads/"+t.branch())
	_, notAncestor := git(t.localRepo(), "merge-base", "--is-ancestor", current, head)
	if current != "" && current != previousHead && notAncestor != nil {
		fmt.Printf("branch %s has commits of its own and was not moved. The work is at %s.\n", t.branch(), t.resultRef())
		return nil
	}
	if _, err := git(t.localRepo(), "branch", "-f", t.branch(), head); err != nil {
		fmt.Printf("branch %s was not moved (%v). The work is at %s.\n", t.branch(), err, t.resultRef())
		return nil
	}
	fmt.Printf("the work is on branch %s; nothing was checked out.\n", t.branch())
	return nil
}

func apply(args []string) error {
	t, err := pickTask(args)
	if err != nil {
		return err
	}
	if t.Worktree != "" {
		return fmt.Errorf("use glia back %s to bring the worktree home", t.Worktree)
	}
	t, c, err := taskAndConfig(args)
	if err != nil {
		return err
	}
	if t.Stopped {
		if t.Fetched.IsZero() {
			if _, err := fetchFromDropbox(&t, c); err != nil {
				return err
			}
		}
	} else if _, err := fetchTask(&t, c); err != nil {
		if !sandboxGone(err) {
			return err
		}
		if t.Fetched.IsZero() {
			if _, derr := fetchFromDropbox(&t, c); derr != nil {
				return err
			}
		} else {
			t.Stopped = true
			_ = saveTask(t)
		}
	}
	return applyWork(&t)
}

// applyWork puts what the sandbox changed since the last apply into the
// working tree.
func applyWork(t *task) error {
	if t.Worktree != "" {
		return fmt.Errorf("use glia back %s to bring the worktree home", t.Worktree)
	}
	result, err := git(t.localRepo(), "rev-parse", "-q", "--verify", t.resultRef())
	if err != nil {
		return nil
	}
	from := t.Applied
	if from == "" {
		from = t.Base
	}
	diff, err := git(t.localRepo(), "diff", "--binary", from, result)
	if err != nil {
		return err
	}
	if diff == "" {
		return nil
	}
	patch := diff + "\n"
	if _, err := gitInput(t.localRepo(), strings.NewReader(patch), "apply", "--check"); err != nil {
		return fmt.Errorf("the changes do not fit the working tree as it is now; merge branch %s instead (%v)", t.branch(), err)
	}
	if _, err := gitInput(t.localRepo(), strings.NewReader(patch), "apply"); err != nil {
		return err
	}
	step("the changes are in your working tree, uncommitted")
	t.Applied = result
	return saveTask(*t)
}

func stop(args []string) error {
	fs := flag.NewFlagSet("stop", flag.ExitOnError)
	discard := fs.Bool("discard", false, "destroy the sandbox without fetching its work")
	fs.Parse(args)
	t, c, err := taskAndConfig(fs.Args())
	if err != nil {
		return err
	}
	if !*discard {
		if _, err := fetchTask(&t, c); err != nil {
			return fmt.Errorf("fetch failed, sandbox kept (use --discard to destroy it anyway): %w", err)
		}
	}
	r := railway{c}
	if _, err := r.run(nil, r.args([]string{"destroy", t.Sandbox})); err != nil {
		return err
	}
	t.Stopped = true
	if err := saveTask(t); err != nil {
		return err
	}
	deleteFromDropbox(t, c)
	revokeSandboxSomaToken(t, c)
	fmt.Printf("sandbox of task %s destroyed\n", t.ID)
	return nil
}
