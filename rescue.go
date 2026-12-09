package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

const rescueArtifactSHA256 = "X-Rescue-SHA256"

var errRescueSHA256 = errors.New("rescue artifact SHA-256 mismatch")

type rescueConfig struct {
	URL   string `json:"url"`
	Token string `json:"token"`
}

type rescueTaskRequest struct {
	GliaTaskID string `json:"gliaTaskId"`
	Title      string `json:"title,omitempty"`
	Repo       string `json:"repo"`
	Branch     string `json:"branch"`
	BaseRev    string `json:"baseRev"`
	Cwd        string `json:"cwd"`
	SessionID  string `json:"sessionId,omitempty"`
	Worktree   string `json:"worktree,omitempty"`
	SandboxID  string `json:"sandboxId,omitempty"`
}

type rescueTaskResponse struct {
	ID           string `json:"id"`
	GliaTaskID   string `json:"gliaTaskId"`
	UploadToken  string `json:"uploadToken"`
	ControlToken string `json:"controlToken"`
	Driver       string `json:"driver"`
	BotID        string `json:"botId,omitempty"`
	ControlEpoch uint64 `json:"controlEpoch"`
	Execution    string `json:"execution"`
	TaskState    string `json:"taskState,omitempty"`
	SaveState    string `json:"saveState"`
}

func rescueConfigPath() string {
	return filepath.Join(home(), "rescue.json")
}

func validateRescueURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("rescue URL is empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid rescue URL: %w", err)
	}
	if u.User != nil {
		return "", errors.New("rescue URL must not contain userinfo")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("rescue URL must not contain query or fragment")
	}
	scheme := strings.ToLower(u.Scheme)
	host := strings.ToLower(u.Hostname())
	if host == "" {
		return "", errors.New("rescue URL must include a host")
	}
	switch scheme {
	case "https":
	case "http":
		if host != "localhost" && host != "127.0.0.1" && host != "::1" {
			return "", fmt.Errorf("rescue URL %q must use https (http is allowed only for localhost, 127.0.0.1, or ::1)", trimmed)
		}
	default:
		return "", fmt.Errorf("unsupported rescue URL scheme %q", u.Scheme)
	}
	u.Scheme = scheme
	return strings.TrimRight(u.String(), "/"), nil
}

func validateRescueToken(token string) (string, error) {
	if token == "" || strings.TrimSpace(token) != token || strings.ContainsAny(token, "\r\n\t ") {
		return "", errors.New("invalid rescue token")
	}
	return token, nil
}

func rescueHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func newRescueRequest(method, rawBaseURL, reqPath, token string, body io.Reader) (*http.Request, error) {
	baseURL, err := validateRescueURL(rawBaseURL)
	if err != nil {
		return nil, err
	}
	tok, err := validateRescueToken(token)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(method, baseURL+reqPath, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	return req, nil
}

func loadRescueConfig() (rescueConfig, error) {
	var rc rescueConfig
	path := rescueConfigPath()
	data, err := os.ReadFile(path)
	if err != nil {
		return rc, err
	}
	if err := json.Unmarshal(data, &rc); err != nil {
		return rescueConfig{}, fmt.Errorf("parse %s: %w", path, err)
	}
	cleanURL, err := validateRescueURL(rc.URL)
	if err != nil {
		return rescueConfig{}, fmt.Errorf("%s: %w", path, err)
	}
	tok, err := validateRescueToken(rc.Token)
	if err != nil {
		return rescueConfig{}, fmt.Errorf("%s: %w", path, err)
	}
	rc.URL, rc.Token = cleanURL, tok
	return rc, nil
}

func saveRescueConfig(rc rescueConfig) error {
	cleanURL, err := validateRescueURL(rc.URL)
	if err != nil {
		return err
	}
	tok, err := validateRescueToken(rc.Token)
	if err != nil {
		return err
	}
	rc.URL, rc.Token = cleanURL, tok
	path := rescueConfigPath()
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	data, err := json.MarshalIndent(rc, "", "  ")
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".rescue-*.json")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(append(data, '\n')); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func removeRescueConfig() error {
	err := os.Remove(rescueConfigPath())
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func verifyRescueConnection(rawURL, token string) (string, error) {
	cleanURL, err := validateRescueURL(rawURL)
	if err != nil {
		return "", err
	}
	req, err := newRescueRequest(http.MethodGet, cleanURL, "/v1/rescue/connection", token, nil)
	if err != nil {
		return "", err
	}
	resp, err := rescueHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", fmt.Errorf("rescue connection check failed: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return cleanURL, nil
}

const rescueUsage = "usage: glia rescue <connect <url> [<token>]|status [--json]|disconnect|bots [--json]|watch|delegate|take-control>"

func parseInterspersedFlags(fs *flag.FlagSet, args []string) ([]string, error) {
	var positional []string
	for len(args) > 0 {
		if args[0] == "--" {
			positional = append(positional, args[1:]...)
			break
		}
		if !strings.HasPrefix(args[0], "-") || args[0] == "-" {
			positional = append(positional, args[0])
			args = args[1:]
			continue
		}
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		args = fs.Args()
	}
	return positional, nil
}

func rescueCommand(args []string) error {
	if len(args) == 0 {
		return errors.New(rescueUsage)
	}
	switch args[0] {
	case "connect":
		if len(args) == 2 {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			cleanURL, err := rescueConnectBrowser(ctx, args[1], openBrowserURL, os.Stderr)
			if err != nil {
				return err
			}
			fmt.Printf("connected rescue to %s\n", cleanURL)
			return nil
		}
		if len(args) != 3 {
			return errors.New("usage: glia rescue connect <url> [<token>]")
		}
		cleanURL, err := verifyRescueConnection(args[1], args[2])
		if err != nil {
			return err
		}
		if err := saveRescueConfig(rescueConfig{URL: cleanURL, Token: args[2]}); err != nil {
			return err
		}
		fmt.Printf("connected rescue to %s\n", cleanURL)
		return nil
	case "status":
		return rescueStatusCommand(args[1:], os.Stdout)
	case "bots":
		return rescueBotsCommand(args[1:], os.Stdout)
	case "disconnect":
		if len(args) != 1 {
			return errors.New("usage: glia rescue disconnect")
		}
		if err := removeRescueConfig(); err != nil {
			return err
		}
		fmt.Println("rescue: disconnected")
		return nil
	case "watch":
		return rescueWatchCommand(args[1:], os.Stdout)
	case "delegate":
		return rescueDelegateCommand(args[1:], os.Stdout)
	case "take-control":
		return rescueTakeControlCommand(args[1:], os.Stdout)
	default:
		return errors.New(rescueUsage)
	}
}

func getRescueTask(rc rescueConfig, taskID string) (rescueTaskResponse, error) {
	reqPath := "/v1/rescue/tasks/" + url.PathEscape(taskID)
	req, err := newRescueRequest(http.MethodGet, rc.URL, reqPath, rc.Token, nil)
	if err != nil {
		return rescueTaskResponse{}, err
	}
	resp, err := rescueHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return rescueTaskResponse{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return rescueTaskResponse{}, fmt.Errorf("rescue task %s: HTTP %d: %s", taskID, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out rescueTaskResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&out); err != nil {
		return rescueTaskResponse{}, fmt.Errorf("decode rescue task %s: %w", taskID, err)
	}
	return out, nil
}

func rescueWatchCommand(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("rescue watch", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	sockPath := fs.String("socket", "", "direct control broker Unix socket path")
	pos, err := parseInterspersedFlags(fs, args)
	if err != nil {
		return err
	}
	if len(pos) > 1 {
		return errors.New("usage: glia rescue watch [<task-id>] [--socket <path>]")
	}
	taskID := ""
	if len(pos) == 1 {
		taskID = strings.TrimSpace(pos[0])
	}

	if sock := strings.TrimSpace(*sockPath); sock != "" {
		client, err := dialBrokerSocket(sock)
		if err != nil {
			return err
		}
		defer client.close()

		res, err := client.attachWatch()
		if err != nil {
			return fmt.Errorf("watch failed: %w", err)
		}
		var state struct {
			Running   *bool  `json:"running"`
			SessionID string `json:"session_id"`
			Live      *struct {
				RunningCalls []json.RawMessage `json:"running_calls"`
			} `json:"live"`
		}
		_ = json.Unmarshal(res.State, &state)

		if taskID != "" {
			fmt.Fprintf(out, "task: %s\n", taskID)
		}
		fmt.Fprintf(out, "driver: %s\n", res.Driver)
		fmt.Fprintf(out, "epoch: %d\n", res.Epoch)
		running := false
		if state.Running != nil {
			running = *state.Running
		}
		fmt.Fprintf(out, "running: %t\n", running)
		if state.SessionID != "" {
			fmt.Fprintf(out, "session: %s\n", state.SessionID)
		}
		if state.Live != nil && len(state.Live.RunningCalls) > 0 {
			fmt.Fprintf(out, "running_calls: %d\n", len(state.Live.RunningCalls))
		}
		return nil
	}

	if taskID == "" {
		return errors.New("usage: glia rescue watch <task-id> [--socket <path>]")
	}
	rc, err := loadRescueConfig()
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("rescue is not connected; run glia rescue connect <url> or pass --socket <path>")
	}
	if err != nil {
		return err
	}
	taskInfo, err := getRescueTask(rc, taskID)
	if err != nil {
		return err
	}
	displayID := taskInfo.GliaTaskID
	if displayID == "" {
		displayID = taskID
	}
	fmt.Fprintf(out, "task: %s\n", displayID)
	fmt.Fprintf(out, "driver: %s\n", taskInfo.Driver)
	fmt.Fprintf(out, "epoch: %d\n", taskInfo.ControlEpoch)
	if taskInfo.Execution != "" {
		fmt.Fprintf(out, "execution: %s\n", taskInfo.Execution)
	}
	if taskInfo.TaskState != "" {
		fmt.Fprintf(out, "running: %t\n", taskInfo.TaskState == "active")
		fmt.Fprintf(out, "state: %s\n", taskInfo.TaskState)
	}
	if taskInfo.SaveState != "" {
		fmt.Fprintf(out, "save: %s\n", taskInfo.SaveState)
	}
	if taskInfo.BotID != "" {
		fmt.Fprintf(out, "bot: %s\n", taskInfo.BotID)
	}
	return nil
}

func rescueDelegateCommand(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("rescue delegate", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	botID := fs.String("bot", "", "bot ID to delegate control to")
	instruction := fs.String("instruction", "", "what the bot should do first (ignored with --socket)")
	asJSON := fs.Bool("json", false, "print the result as JSON")
	sockPath := fs.String("socket", "", "direct control broker Unix socket path")
	var expectedEpoch uint64
	fs.Uint64Var(&expectedEpoch, "epoch", 0, "expected control epoch for CAS (auto-detected if omitted)")
	pos, err := parseInterspersedFlags(fs, args)
	if err != nil {
		return err
	}
	epochSet, instructionSet := false, false
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "epoch":
			epochSet = true
		case "instruction":
			instructionSet = true
		}
	})
	if len(pos) > 1 {
		return errors.New("usage: glia rescue delegate [<task-id>] --bot <bot-id> [--instruction <text>] [--socket <path>] [--epoch <n>]")
	}
	text := strings.TrimSpace(*instruction)
	if instructionSet && text == "" {
		return errors.New("rescue delegate --instruction must not be empty")
	}
	bot := strings.TrimSpace(*botID)
	if bot == "" {
		return errors.New("rescue delegate requires --bot <bot-id>")
	}
	taskID := ""
	if len(pos) == 1 {
		taskID = strings.TrimSpace(pos[0])
	}

	if sock := strings.TrimSpace(*sockPath); sock != "" {
		client, err := dialBrokerSocket(sock)
		if err != nil {
			return err
		}
		defer client.close()

		epoch := expectedEpoch
		if !epochSet {
			cur, err := client.attachWatch()
			if err != nil {
				return fmt.Errorf("read current broker epoch: %w", err)
			}
			epoch = cur.Epoch
		}
		res, err := client.takeControl("bot", epoch)
		if err != nil {
			return fmt.Errorf("delegate failed: %w", err)
		}
		return printRescueDelegated(out, *asJSON, res.Driver, bot, res.Epoch)
	}

	if taskID == "" {
		return errors.New("usage: glia rescue delegate <task-id> --bot <bot-id> [--socket <path>]")
	}
	rc, err := loadRescueConfig()
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("rescue is not connected; run glia rescue connect <url> or pass --socket <path>")
	}
	if err != nil {
		return err
	}
	epoch := expectedEpoch
	if !epochSet {
		taskInfo, err := getRescueTask(rc, taskID)
		if err != nil {
			return err
		}
		epoch = taskInfo.ControlEpoch
	}
	resp, err := postRescueControl(rc, taskID, "delegate", epoch, !epochSet, func(epoch uint64) any {
		return struct {
			BotID         string `json:"botId"`
			ExpectedEpoch uint64 `json:"expectedEpoch"`
			Instruction   string `json:"instruction,omitempty"`
		}{bot, epoch, text}
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var res struct {
		ID           string `json:"id"`
		Driver       string `json:"driver"`
		BotID        string `json:"botId"`
		ControlEpoch uint64 `json:"controlEpoch"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&res); err != nil {
		return fmt.Errorf("decode delegate response: %w", err)
	}
	if res.BotID == "" {
		res.BotID = bot
	}
	if res.Driver == "" {
		res.Driver = "bot"
	}
	return printRescueDelegated(out, *asJSON, res.Driver, res.BotID, res.ControlEpoch)
}

func printRescueDelegated(out io.Writer, asJSON bool, driver, botID string, epoch uint64) error {
	if asJSON {
		return json.NewEncoder(out).Encode(struct {
			Driver string `json:"driver"`
			BotID  string `json:"botId"`
			Epoch  uint64 `json:"epoch"`
		}{driver, botID, epoch})
	}
	fmt.Fprintf(out, "delegated to bot %s (driver=%s epoch=%d)\n", botID, driver, epoch)
	return nil
}

func rescueTakeControlCommand(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("rescue take-control", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	sockPath := fs.String("socket", "", "direct control broker Unix socket path")
	var expectedEpoch uint64
	fs.Uint64Var(&expectedEpoch, "epoch", 0, "expected control epoch for CAS (auto-detected if omitted)")
	pos, err := parseInterspersedFlags(fs, args)
	if err != nil {
		return err
	}
	epochSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "epoch" {
			epochSet = true
		}
	})
	if len(pos) > 1 {
		return errors.New("usage: glia rescue take-control [<task-id>] [--socket <path>] [--epoch <n>]")
	}
	taskID := ""
	if len(pos) == 1 {
		taskID = strings.TrimSpace(pos[0])
	}

	if sock := strings.TrimSpace(*sockPath); sock != "" {
		client, err := dialBrokerSocket(sock)
		if err != nil {
			return err
		}
		defer client.close()

		epoch := expectedEpoch
		if !epochSet {
			cur, err := client.attachWatch()
			if err != nil {
				return fmt.Errorf("read current broker epoch: %w", err)
			}
			epoch = cur.Epoch
		}
		res, err := client.takeControl("user", epoch)
		if err != nil {
			return fmt.Errorf("take-control failed: %w", err)
		}
		fmt.Fprintf(out, "control taken (driver=%s epoch=%d)\n", res.Driver, res.Epoch)
		return nil
	}

	if taskID == "" {
		return errors.New("usage: glia rescue take-control <task-id> [--socket <path>]")
	}
	rc, err := loadRescueConfig()
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("rescue is not connected; run glia rescue connect <url> <token> or pass --socket <path>")
	}
	if err != nil {
		return err
	}
	epoch := expectedEpoch
	if !epochSet {
		taskInfo, err := getRescueTask(rc, taskID)
		if err != nil {
			return err
		}
		epoch = taskInfo.ControlEpoch
	}
	resp, err := postRescueControl(rc, taskID, "take-control", epoch, !epochSet, func(epoch uint64) any {
		return struct {
			ExpectedEpoch uint64 `json:"expectedEpoch"`
		}{epoch}
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var res struct {
		ID           string `json:"id"`
		Driver       string `json:"driver"`
		ControlEpoch uint64 `json:"controlEpoch"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&res); err != nil {
		return fmt.Errorf("decode take-control response: %w", err)
	}
	if res.Driver == "" {
		res.Driver = "user"
	}
	fmt.Fprintf(out, "control taken (driver=%s epoch=%d)\n", res.Driver, res.ControlEpoch)
	return nil
}

// postRescueControl sends a delegate or take-control request for the task.
// Crumble's stored epoch is behind the broker's until a first change of
// control went through Crumble, and a refusal names the current one. So when
// the caller did not fix the epoch, one refusal is answered with a second
// request that uses the epoch Crumble reported.
func postRescueControl(rc rescueConfig, taskID, verb string, epoch uint64, retry bool, body func(epoch uint64) any) (*http.Response, error) {
	for {
		payload, err := json.Marshal(body(epoch))
		if err != nil {
			return nil, err
		}
		reqPath := "/v1/rescue/tasks/" + url.PathEscape(taskID) + "/" + verb
		req, err := newRescueRequest(http.MethodPost, rc.URL, reqPath, rc.Token, bytes.NewReader(payload))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := rescueHTTPClient(15 * time.Second).Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusConflict && retry {
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
			resp.Body.Close()
			var conflict struct {
				Error        string `json:"error"`
				ControlEpoch uint64 `json:"controlEpoch"`
			}
			if json.Unmarshal(raw, &conflict) == nil && conflict.Error == "epoch_conflict" && conflict.ControlEpoch != epoch {
				epoch, retry = conflict.ControlEpoch, false
				continue
			}
			resp.Body = io.NopCloser(bytes.NewReader(raw))
		}
		if err := checkRescueControlHTTPResponse(verb, resp); err != nil {
			resp.Body.Close()
			return nil, err
		}
		return resp, nil
	}
}

func checkRescueControlHTTPResponse(verb string, resp *http.Response) error {
	if resp.StatusCode == http.StatusOK {
		return nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
	if resp.StatusCode == http.StatusConflict {
		var conflict struct {
			Error        string `json:"error"`
			Driver       string `json:"driver"`
			ControlEpoch uint64 `json:"controlEpoch"`
		}
		if json.Unmarshal(body, &conflict) == nil && conflict.Error != "" {
			return fmt.Errorf("%s failed: %s (driver=%s epoch=%d)", verb, conflict.Error, conflict.Driver, conflict.ControlEpoch)
		}
	}
	if resp.StatusCode == http.StatusServiceUnavailable {
		return fmt.Errorf("%s failed: sandbox_lost", verb)
	}
	return fmt.Errorf("%s failed: HTTP %d: %s", verb, resp.StatusCode, strings.TrimSpace(string(body)))
}

func rescueTaskTitle(t task) string {
	if line := strings.TrimSpace(t.Prompt); line != "" {
		if nl := strings.IndexByte(line, '\n'); nl >= 0 {
			line = strings.TrimSpace(line[:nl])
		}
		const maxTitle = 120
		runes := []rune(line)
		if len(runes) > maxTitle {
			return string(runes[:maxTitle])
		}
		return line
	}
	if t.Worktree != "" {
		return filepath.Base(t.localRepo()) + ":" + t.Worktree
	}
	if t.Repo != "" {
		return filepath.Base(t.Repo)
	}
	return t.ID
}

func registerRescueTask(t task) (uploadToken, controlToken string, err error) {
	rc, err := loadRescueConfig()
	if errors.Is(err, os.ErrNotExist) {
		return "", "", nil
	}
	if err != nil {
		return "", "", err
	}
	payload, err := json.Marshal(rescueTaskRequest{
		GliaTaskID: t.ID,
		Title:      rescueTaskTitle(t),
		Repo:       t.localRepo(),
		Branch:     t.branch(),
		BaseRev:    t.Base,
		Cwd:        t.remoteCwd(),
		SessionID:  t.Session,
		Worktree:   t.Worktree,
		SandboxID:  t.Sandbox,
	})
	if err != nil {
		return "", "", err
	}
	req, err := newRescueRequest(http.MethodPost, rc.URL, "/v1/rescue/tasks", rc.Token, bytes.NewReader(payload))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := rescueHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return "", "", fmt.Errorf("register rescue task: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out rescueTaskResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&out); err != nil {
		return "", "", fmt.Errorf("decode rescue task response: %w", err)
	}
	if out.UploadToken == "" {
		return "", "", errors.New("register rescue task: missing uploadToken")
	}
	return out.UploadToken, out.ControlToken, nil
}

const rescueSnapshotPy = `import fnmatch, json, os, shutil, subprocess, sys, tempfile

copy_paths = list(json.loads(sys.argv[1]))
root = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], text=True).strip()
os.chdir(root)

glia_json = os.path.join(root, ".glia.json")
if os.path.isfile(glia_json) and not os.path.islink(glia_json):
    try:
        with open(glia_json, "r", encoding="utf-8") as f:
            rc = json.load(f)
        if isinstance(rc, dict) and isinstance(rc.get("copy"), list):
            for p in rc["copy"]:
                if isinstance(p, str) and p:
                    copy_paths.append(p)
    except Exception:
        pass

EXACT_FILES = {
    ".env", "auth.json", "mcp-auth.json", "models.json", "credentials.json",
    ".auth-secret", "server-token", ".netrc", ".npmrc", ".pypirc",
}
SUFFIX_GLOBS = (
    ".env.*", "*.pem", "*.key", "*.p12", "*.pfx", "*.jks", "*.keystore",
    "*.kdbx", "id_rsa*", "id_ed25519*", "id_ecdsa*", "id_dsa*",
    ".secret.key*", "*.credentials*", "*service-account*.json", "*.sqlite*",
)
DENY_DIRS = {".ssh", ".gnupg", ".aws", ".kube", ".desktop"}
DENY_REL_SUFFIXES = (".docker/config.json", ".glia/config.json")

def normalize_rel(rel):
    norm = rel.replace("\\", "/").lstrip("/")
    while norm.startswith("./"):
        norm = norm[2:]
    return norm.rstrip("/")

def is_denied_secret(rel):
    norm = normalize_rel(rel)
    lower = norm.lower()
    parts = lower.split("/")
    base = parts[-1]
    if any(seg in DENY_DIRS for seg in parts[:-1]):
        return True
    for i in range(len(parts) - 2):
        if parts[i] == ".config" and parts[i + 1] == "gh":
            return True
    for suf in DENY_REL_SUFFIXES:
        if lower == suf or lower.endswith("/" + suf):
            return True
    if base in EXACT_FILES:
        return True
    for pat in SUFFIX_GLOBS:
        if fnmatch.fnmatchcase(base, pat):
            return True
    return False

norm_copy = []
for p in copy_paths:
    norm = normalize_rel(p)
    if norm and norm != ".":
        norm_copy.append(norm)

def is_copy_path(rel):
    norm = normalize_rel(rel)
    for cp in norm_copy:
        if norm == cp or norm.startswith(cp + "/"):
            return True
    return False

tmpdir = tempfile.mkdtemp(prefix="glia-rescue-idx-")
try:
    idx = os.path.join(tmpdir, "index")
    src = subprocess.check_output(["git", "rev-parse", "--git-path", "index"], text=True).strip()
    if src and os.path.isfile(src):
        shutil.copy2(src, idx)
    env = dict(os.environ)
    env["GIT_INDEX_FILE"] = idx

    subprocess.run(["git", "add", "-A"], env=env, check=True)
    raw = subprocess.check_output(["git", "ls-files", "-z", "--cached"], env=env)
    staged = [p.decode("utf-8", "surrogateescape") for p in raw.split(b"\x00") if p]

    secret_remove = [p for p in staged if is_denied_secret(p)]
    secret_set = set(secret_remove)
    copy_remove = [p for p in staged if p not in secret_set and is_copy_path(p)]

    if secret_remove:
        payload = b"\x00".join(p.encode("utf-8", "surrogateescape") for p in secret_remove) + b"\x00"
        subprocess.run(["git", "update-index", "-z", "--force-remove", "--stdin"], env=env, input=payload, check=True)

    has_head = subprocess.run(["git", "rev-parse", "-q", "--verify", "HEAD"], capture_output=True).returncode == 0
    if copy_remove:
        if has_head:
            # Revert copy paths back to HEAD (or remove from index if untracked) without touching working tree.
            batch_size = 200
            for i in range(0, len(copy_remove), batch_size):
                subprocess.run(["git", "reset", "-q", "HEAD", "--"] + copy_remove[i:i+batch_size], env=env, check=True)
        else:
            payload = b"\x00".join(p.encode("utf-8", "surrogateescape") for p in copy_remove) + b"\x00"
            subprocess.run(["git", "update-index", "-z", "--force-remove", "--stdin"], env=env, input=payload, check=True)

    crumble_dir = os.path.join(root, ".crumble")
    notes_path = os.path.join(crumble_dir, "notes.md")
    if not os.path.islink(crumble_dir) and os.path.isfile(notes_path) and not os.path.islink(notes_path):
        subprocess.run(["git", "add", "-f", "--", ".crumble/notes.md"], env=env, check=True)

    tree = subprocess.check_output(["git", "write-tree"], env=env, text=True).strip()
finally:
    shutil.rmtree(tmpdir, ignore_errors=True)

if has_head:
    head = subprocess.check_output(["git", "rev-parse", "-q", "--verify", "HEAD"], text=True).strip()
    head_tree = subprocess.check_output(["git", "rev-parse", "HEAD^{tree}"], text=True).strip()
    if tree == head_tree:
        print(head)
    else:
        print(subprocess.check_output(["git", "commit-tree", tree, "-p", head, "-m", "glia: uncommitted work"], text=True).strip())
else:
    print(subprocess.check_output(["git", "commit-tree", tree, "-m", "glia: uncommitted work"], text=True).strip())
`

func rescueSnapshotScript(copyPaths []string) string {
	if copyPaths == nil {
		copyPaths = []string{}
	}
	encoded, _ := json.Marshal(copyPaths)
	return "python3 -c " + quote(rescueSnapshotPy) + " " + quote(string(encoded))
}

const rescueUploadPy = `import hashlib, io, json, os, sys, tarfile, urllib.error, urllib.parse, urllib.request

tid, fallback_sid, session_dir, bundle_path = sys.argv[1:5]
base_url = os.environ.get("CRUMBLE_RESCUE_URL", "").strip()
token = os.environ.get("CRUMBLE_RESCUE_UPLOAD_TOKEN", "").strip()
if not base_url or not token:
    sys.exit(0)

if token != token.strip() or any(c in token for c in "\r\n\t "):
    sys.stderr.write("invalid CRUMBLE_RESCUE_UPLOAD_TOKEN\n")
    sys.exit(1)

parsed = urllib.parse.urlsplit(base_url)
scheme = parsed.scheme.lower()
host = (parsed.hostname or "").lower()
if parsed.username is not None or parsed.password is not None or parsed.query or parsed.fragment or not host:
    sys.stderr.write("invalid CRUMBLE_RESCUE_URL\n")
    sys.exit(1)
if scheme != "https" and not (scheme == "http" and host in ("localhost", "127.0.0.1", "::1")):
    sys.stderr.write("CRUMBLE_RESCUE_URL must use https or loopback http\n")
    sys.exit(1)
base_url = base_url.rstrip("/")

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(req.full_url, code, "redirects are not allowed", headers, fp)

opener = urllib.request.build_opener(NoRedirect)

def request_json(method, path, data, headers):
    req = urllib.request.Request(base_url + path, data=data, method=method)
    req.add_header("Authorization", "Bearer " + token)
    for k, v in headers.items():
        req.add_header(k, v)
    with opener.open(req, timeout=60) as resp:
        if resp.status != 200:
            raise RuntimeError(f"{method} {path}: HTTP {resp.status}")
        raw = resp.read()
        return raw, json.loads(raw.decode("utf-8"))

encoded_tid = urllib.parse.quote(tid, safe="")

def put_artifact(name, data, content_type):
    digest = hashlib.sha256(data).hexdigest()
    _, body = request_json(
        "PUT",
        f"/v1/rescue/tasks/{encoded_tid}/artifacts/{urllib.parse.quote(name, safe='')}",
        data,
        {"X-Rescue-SHA256": digest, "Content-Type": content_type},
    )
    if not isinstance(body, dict):
        raise RuntimeError(f"invalid artifact response for {name}")
    if "sha256" in body and str(body["sha256"]).lower() != digest:
        raise RuntimeError(f"artifact {name} SHA-256 mismatch")
    if "size" in body and int(body["size"]) != len(data):
        raise RuntimeError(f"artifact {name} size mismatch")

if bundle_path and os.path.isfile(bundle_path):
    with open(bundle_path, "rb") as f:
        bundle_data = f.read()
    put_artifact("bundle", bundle_data, "application/octet-stream")

axon_home = os.environ.get("AXON_HOME") or "/root/.axon"
remote_dir = os.environ.get("GLIA_REMOTE_DIR") or "/root/glia"

def build_sessions_tar():
    if not session_dir:
        return b""
    sdir = os.path.join(axon_home, "sessions", session_dir)
    if not os.path.isdir(sdir) or os.path.islink(sdir):
        return b""
    entries = []
    for name in sorted(os.listdir(sdir)):
        full = os.path.join(sdir, name)
        if os.path.islink(full):
            continue
        if os.path.isfile(full) and (name.endswith(".jsonl") or name.endswith(".handoff.md")):
            entries.append((full, f"{session_dir}/{name}"))
        elif os.path.isdir(full) and name.endswith(".blobs"):
            for walk_root, dirs, files in os.walk(full, followlinks=False):
                dirs[:] = sorted(d for d in dirs if not os.path.islink(os.path.join(walk_root, d)))
                for fname in sorted(files):
                    fpath = os.path.join(walk_root, fname)
                    if os.path.islink(fpath) or not os.path.isfile(fpath):
                        continue
                    rel = os.path.relpath(fpath, sdir).replace(os.sep, "/")
                    entries.append((fpath, f"{session_dir}/{rel}"))
    if not entries:
        return b""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tf:
        for full, arcname in entries:
            ti = tf.gettarinfo(full, arcname=arcname)
            ti.uid = 0
            ti.gid = 0
            ti.uname = ""
            ti.gname = ""
            with open(full, "rb") as f:
                tf.addfile(ti, f)
    return buf.getvalue()

sessions_tar = build_sessions_tar()
if sessions_tar:
    put_artifact("sessions.tar", sessions_tar, "application/x-tar")

def resolve_session_id():
    if session_dir:
        sdir = os.path.join(axon_home, "sessions", session_dir)
        if os.path.isdir(sdir) and not os.path.islink(sdir):
            jsonl_files = sorted(
                n for n in os.listdir(sdir)
                if n.endswith(".jsonl")
                and not os.path.islink(os.path.join(sdir, n))
                and os.path.isfile(os.path.join(sdir, n))
            )
            for name in reversed(jsonl_files):
                fpath = os.path.join(sdir, name)
                try:
                    with open(fpath, "r", encoding="utf-8") as f:
                        first = f.readline().strip()
                    if first:
                        hdr = json.loads(first)
                        if isinstance(hdr, dict) and hdr.get("id"):
                            return str(hdr["id"])
                except Exception:
                    pass
                stem = name[:-len(".jsonl")]
                if "_" in stem:
                    return stem.split("_", 1)[1]
    result_path = os.path.join(remote_dir, "result.json")
    if os.path.isfile(result_path):
        try:
            with open(result_path, "r", encoding="utf-8") as f:
                res = json.load(f)
            if isinstance(res, dict) and res.get("session_id"):
                return str(res["session_id"])
        except Exception:
            pass
    sid_path = os.path.join(remote_dir, "sid")
    if os.path.isfile(sid_path):
        try:
            with open(sid_path, "r", encoding="utf-8") as f:
                sid = f.read().strip()
            if sid:
                return sid
        except Exception:
            pass
    return fallback_sid

resolved_sid = resolve_session_id()
complete_raw, complete_json = request_json(
    "POST",
    f"/v1/rescue/tasks/{encoded_tid}/complete",
    json.dumps({"sessionId": resolved_sid}).encode("utf-8"),
    {"Content-Type": "application/json"},
)
if not isinstance(complete_json, dict) or complete_json.get("saveState") != "saved":
    raise RuntimeError("rescue complete did not confirm saveState == 'saved'")

def write_receipt():
    explicit_dir = os.environ.get("GLIA_REMOTE_DIR")
    if explicit_dir:
        targets = [os.path.join(explicit_dir, "rescue.saved")]
    else:
        targets = [os.path.join("/root/glia", "rescue.saved")]
        glia_home = os.environ.get("GLIA_HOME")
        if glia_home:
            targets.append(os.path.join(glia_home, "tasks", tid + ".rescue.saved"))
    last_err = None
    for target in targets:
        try:
            parent = os.path.dirname(target)
            os.makedirs(parent, exist_ok=True)
            fd, tmp_path = None, None
            import tempfile
            fd, tmp_path = tempfile.mkstemp(prefix=".rescue-saved-", dir=parent)
            try:
                os.fchmod(fd, 0o600)
                with os.fdopen(fd, "wb") as f:
                    fd = -1
                    f.write(complete_raw)
                    f.flush()
                    os.fsync(f.fileno())
                os.replace(tmp_path, target)
                tmp_path = None
                return
            finally:
                if fd >= 0:
                    os.close(fd)
                if tmp_path is not None and os.path.exists(tmp_path):
                    try:
                        os.unlink(tmp_path)
                    except OSError:
                        pass
        except OSError as e:
            last_err = e
            continue
    if last_err is not None:
        raise last_err

write_receipt()
`

func rescueUploadScript(t task) string {
	var copyPaths []string
	if t.localRepo() != "" {
		if rc, err := loadRepoConfig(t.localRepo()); err == nil {
			copyPaths = rc.Copy
		}
	}
	dir := ""
	if t.Dir != "" {
		dir = sessionDirName(t.Dir)
	}
	lines := []string{
		`if [ -n "${CRUMBLE_RESCUE_URL:-}" ] && [ -n "${CRUMBLE_RESCUE_UPLOAD_TOKEN:-}" ]; then`,
		"  (",
		"    set -e",
		"    cd " + quote(t.remoteRepo()),
		"    c=$(" + rescueSnapshotScript(copyPaths) + ")",
		"    tmp=$(mktemp -d)",
		`    trap 'rm -rf "$tmp"' EXIT`,
		`    bundle_path=""`,
		`    if [ -n "$c" ] && [ -n ` + quote(t.Base) + ` ] && [ "$c" != ` + quote(t.Base) + ` ]; then`,
		`      git update-ref refs/glia/out "$c"`,
		`      git bundle create -q "$tmp/rescue.bundle" refs/glia/out ^` + quote(t.Base),
		`      bundle_path="$tmp/rescue.bundle"`,
		"    fi",
		"    python3 -c " + quote(rescueUploadPy) + " " + quote(t.ID) + " " + quote(t.Session) + " " + quote(dir) + ` "$bundle_path"`,
		"  )",
		"fi",
	}
	return strings.Join(lines, "\n")
}

func getRescueArtifact(rc rescueConfig, taskID, name string) ([]byte, bool, error) {
	reqPath := "/v1/rescue/tasks/" + url.PathEscape(taskID) + "/artifacts/" + url.PathEscape(name)
	req, err := newRescueRequest(http.MethodGet, rc.URL, reqPath, rc.Token, nil)
	if err != nil {
		return nil, false, err
	}
	resp, err := rescueHTTPClient(60 * time.Second).Do(req)
	if err != nil {
		return nil, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, false, fmt.Errorf("rescue artifact %s/%s: HTTP %d: %s", taskID, name, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, false, err
	}
	if want := strings.TrimSpace(resp.Header.Get(rescueArtifactSHA256)); want != "" {
		sum := sha256.Sum256(data)
		if got := hex.EncodeToString(sum[:]); !strings.EqualFold(got, want) {
			return nil, false, fmt.Errorf("%w for %s/%s", errRescueSHA256, taskID, name)
		}
	}
	return data, true, nil
}

func notifyRescueRestored(rc rescueConfig, taskID string) {
	reqPath := "/v1/rescue/tasks/" + url.PathEscape(taskID) + "/restored"
	req, err := newRescueRequest(http.MethodPost, rc.URL, reqPath, rc.Token, nil)
	if err != nil {
		return
	}
	if resp, err := rescueHTTPClient(10 * time.Second).Do(req); err == nil {
		resp.Body.Close()
	}
}

func fetchFromRescue(t *task, rc rescueConfig) (bool, error) {
	if _, err := validateRescueURL(rc.URL); err != nil {
		return false, err
	}
	if _, err := validateRescueToken(rc.Token); err != nil {
		return false, err
	}
	step("fetching saved work from crumble rescue")
	bundle, hasBundle, err := getRescueArtifact(rc, t.ID, dropboxBundleName)
	if err != nil {
		return false, err
	}
	sessions, hasSessions, err := getRescueArtifact(rc, t.ID, dropboxSessionsName)
	if err != nil {
		return false, err
	}
	if !hasBundle && !hasSessions {
		return false, noSavedWorkError(*t)
	}
	landed, err := landFetchedWork(t, bundle, hasBundle, sessions, hasSessions)
	if err != nil {
		return landed, err
	}
	notifyRescueRestored(rc, t.ID)
	return landed, nil
}
