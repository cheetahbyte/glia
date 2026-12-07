package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"
)

const (
	somaOAuthClientID        = "glia"
	somaSandboxTokenClient   = "glia-sandbox"
	somaSandboxTokenTTLSecs  = 14400
	somaDeviceGrantType      = "urn:ietf:params:oauth:grant-type:device_code"
	somaAuthCodeGrantType    = "authorization_code"
	defaultSomaLoginTimeout  = 5 * time.Minute
	defaultDevicePollSeconds = 5
)

type somaTokenResponse struct {
	AccessToken string          `json:"access_token"`
	TokenID     string          `json:"token_id,omitempty"`
	User        json.RawMessage `json:"user,omitempty"`
}

func (r somaTokenResponse) userLabel() string {
	raw := bytes.TrimSpace(r.User)
	if len(raw) == 0 || bytes.Equal(raw, []byte("null")) {
		return ""
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		return strings.TrimSpace(s)
	}
	var obj struct {
		Email string `json:"email"`
		Name  string `json:"name"`
		Login string `json:"login"`
		ID    string `json:"id"`
	}
	if json.Unmarshal(raw, &obj) == nil {
		for _, v := range []string{obj.Email, obj.Name, obj.Login, obj.ID} {
			if strings.TrimSpace(v) != "" {
				return strings.TrimSpace(v)
			}
		}
	}
	return ""
}

type somaDeviceAuthResponse struct {
	DeviceCode              string `json:"device_code"`
	UserCode                string `json:"user_code"`
	VerificationURI         string `json:"verification_uri"`
	VerificationURIComplete string `json:"verification_uri_complete,omitempty"`
	ExpiresIn               int    `json:"expires_in"`
	Interval                int    `json:"interval"`
}

type somaOAuthErrorResponse struct {
	Error            string `json:"error"`
	ErrorDescription string `json:"error_description,omitempty"`
}

type somaLoginOptions struct {
	device       bool
	label        string
	out          io.Writer
	openBrowser  func(string) error
	httpClient   *http.Client
	pollInterval time.Duration // if > 0, overrides server interval (used in tests)
	timeout      time.Duration
}

func somaHTTPClient(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

func validateSomaURL(raw string) (string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", errors.New("soma URL is empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("invalid soma URL: %w", err)
	}
	if u.User != nil {
		return "", errors.New("soma URL must not contain userinfo")
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", errors.New("soma URL must not contain query or fragment")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return "", fmt.Errorf("unsupported soma URL scheme %q (expected http or https)", u.Scheme)
	}
	if strings.TrimSpace(u.Hostname()) == "" {
		return "", errors.New("soma URL must include a host")
	}
	u.Scheme = scheme
	return strings.TrimRight(u.String(), "/"), nil
}

func defaultLoginLabel() string {
	h, err := os.Hostname()
	if err != nil || strings.TrimSpace(h) == "" {
		return somaOAuthClientID
	}
	return strings.TrimSpace(h)
}

func randomBase64URL(n int) (string, error) {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func pkceS256Challenge(verifier string) string {
	sum := sha256.Sum256([]byte(verifier))
	return base64.RawURLEncoding.EncodeToString(sum[:])
}

func openBrowserURL(target string) error {
	var cmd *exec.Cmd
	switch runtime.GOOS {
	case "darwin":
		cmd = exec.Command("open", target)
	case "linux":
		cmd = exec.Command("xdg-open", target)
	default:
		return nil
	}
	return cmd.Start()
}

func loginCommand(args []string) error {
	return runLoginCommand(context.Background(), args, somaLoginOptions{
		out:         os.Stdout,
		openBrowser: openBrowserURL,
	})
}

func runLoginCommand(ctx context.Context, args []string, opts somaLoginOptions) error {
	fs := flag.NewFlagSet("login", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	deviceFlag := fs.Bool("device", opts.device, "use RFC 8628 device authorization flow")
	labelFlag := fs.String("label", opts.label, "token label (defaults to hostname)")
	pos, err := parseInterspersedFlags(fs, args)
	if err != nil {
		return err
	}
	if len(pos) != 1 {
		return errors.New("usage: glia login [--device] <soma-url>")
	}
	baseURL, err := validateSomaURL(pos[0])
	if err != nil {
		return err
	}
	opts.device = *deviceFlag
	opts.label = strings.TrimSpace(*labelFlag)
	if opts.label == "" {
		opts.label = defaultLoginLabel()
	}
	if opts.out == nil {
		opts.out = os.Stdout
	}
	if opts.httpClient == nil {
		opts.httpClient = somaHTTPClient(30 * time.Second)
	}
	if opts.timeout <= 0 {
		opts.timeout = defaultSomaLoginTimeout
	}

	ctx, cancel := context.WithTimeout(ctx, opts.timeout)
	defer cancel()

	var tokResp somaTokenResponse
	if opts.device {
		tokResp, err = loginSomaDevice(ctx, baseURL, opts)
	} else {
		tokResp, err = loginSomaPKCE(ctx, baseURL, opts)
	}
	if err != nil {
		return err
	}
	if strings.TrimSpace(tokResp.AccessToken) == "" {
		return errors.New("soma oauth token response missing access_token")
	}
	if err := saveSomaCredentials(baseURL, tokResp.AccessToken); err != nil {
		return err
	}
	if u := tokResp.userLabel(); u != "" {
		fmt.Fprintf(opts.out, "logged in to Soma at %s as %s\n", baseURL, u)
	} else {
		fmt.Fprintf(opts.out, "logged in to Soma at %s\n", baseURL)
	}
	return nil
}

func loginSomaPKCE(ctx context.Context, baseURL string, opts somaLoginOptions) (somaTokenResponse, error) {
	verifier, err := randomBase64URL(32)
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("generate PKCE verifier: %w", err)
	}
	challenge := pkceS256Challenge(verifier)
	state, err := randomBase64URL(24)
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("generate OAuth state: %w", err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("start local callback listener: %w", err)
	}
	defer ln.Close()

	tcpAddr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		return somaTokenResponse{}, errors.New("unexpected listener address type")
	}
	redirectURI := fmt.Sprintf("http://127.0.0.1:%d/callback", tcpAddr.Port)

	type cbResult struct {
		code string
		err  error
	}
	resultCh := make(chan cbResult, 1)
	var once sync.Once
	deliver := func(res cbResult) {
		once.Do(func() {
			resultCh <- res
		})
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/callback", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if oauthErr := strings.TrimSpace(q.Get("error")); oauthErr != "" {
			desc := strings.TrimSpace(q.Get("error_description"))
			msg := oauthErr
			if desc != "" {
				msg += ": " + desc
			}
			deliver(cbResult{err: fmt.Errorf("soma authorization failed: %s", msg)})
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "<!doctype html><html><body><h1>Login failed</h1><p>You can close this window and return to your terminal.</p></body></html>")
			return
		}
		gotState := q.Get("state")
		if len(gotState) != len(state) || subtle.ConstantTimeCompare([]byte(gotState), []byte(state)) != 1 {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "invalid OAuth state")
			return
		}
		code := strings.TrimSpace(q.Get("code"))
		if code == "" {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusBadRequest)
			_, _ = io.WriteString(w, "missing authorization code")
			return
		}
		deliver(cbResult{code: code})
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		_, _ = io.WriteString(w, "<!doctype html><html><body><h1>Logged in to Soma</h1><p>You can close this window and return to your terminal.</p></body></html>")
	})

	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
	}
	srv.SetKeepAlivesEnabled(false)
	go func() {
		_ = srv.Serve(ln)
	}()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	params := url.Values{
		"response_type":         {"code"},
		"client_id":             {somaOAuthClientID},
		"redirect_uri":          {redirectURI},
		"code_challenge":        {challenge},
		"code_challenge_method": {"S256"},
		"state":                 {state},
		"label":                 {opts.label},
	}
	authURL := baseURL + "/oauth/authorize?" + params.Encode()
	fmt.Fprintf(opts.out, "Open this URL to log in to Soma:\n%s\n", authURL)
	if opts.openBrowser != nil {
		_ = opts.openBrowser(authURL)
	}

	var code string
	select {
	case <-ctx.Done():
		return somaTokenResponse{}, fmt.Errorf("soma login timed out: %w", ctx.Err())
	case res := <-resultCh:
		if res.err != nil {
			return somaTokenResponse{}, res.err
		}
		code = res.code
	}

	payload, err := json.Marshal(struct {
		GrantType    string `json:"grant_type"`
		ClientID     string `json:"client_id"`
		Code         string `json:"code"`
		RedirectURI  string `json:"redirect_uri"`
		CodeVerifier string `json:"code_verifier"`
		Label        string `json:"label"`
	}{
		GrantType:    somaAuthCodeGrantType,
		ClientID:     somaOAuthClientID,
		Code:         code,
		RedirectURI:  redirectURI,
		CodeVerifier: verifier,
		Label:        opts.label,
	})
	if err != nil {
		return somaTokenResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/oauth/token", bytes.NewReader(payload))
	if err != nil {
		return somaTokenResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := opts.httpClient.Do(req)
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("exchange authorization code: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("read token response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return somaTokenResponse{}, formatOAuthHTTPError("token exchange", resp.StatusCode, body)
	}
	var out somaTokenResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return somaTokenResponse{}, fmt.Errorf("decode token response: %w", err)
	}
	return out, nil
}

func loginSomaDevice(ctx context.Context, baseURL string, opts somaLoginOptions) (somaTokenResponse, error) {
	reqPayload, err := json.Marshal(struct {
		ClientID string `json:"client_id"`
		Label    string `json:"label"`
	}{
		ClientID: somaOAuthClientID,
		Label:    opts.label,
	})
	if err != nil {
		return somaTokenResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/oauth/device", bytes.NewReader(reqPayload))
	if err != nil {
		return somaTokenResponse{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := opts.httpClient.Do(req)
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("start device authorization: %w", err)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	resp.Body.Close()
	if err != nil {
		return somaTokenResponse{}, fmt.Errorf("read device authorization response: %w", err)
	}
	if resp.StatusCode != http.StatusOK {
		return somaTokenResponse{}, formatOAuthHTTPError("device authorization", resp.StatusCode, body)
	}
	var dev somaDeviceAuthResponse
	if err := json.Unmarshal(body, &dev); err != nil {
		return somaTokenResponse{}, fmt.Errorf("decode device authorization response: %w", err)
	}
	if strings.TrimSpace(dev.DeviceCode) == "" {
		return somaTokenResponse{}, errors.New("device authorization response missing device_code")
	}

	if dev.VerificationURIComplete != "" {
		fmt.Fprintf(opts.out, "Open this URL to authorize this device:\n%s\n", dev.VerificationURIComplete)
		if dev.UserCode != "" {
			fmt.Fprintf(opts.out, "User code: %s\n", dev.UserCode)
		}
	} else {
		fmt.Fprintf(opts.out, "Open %s and enter code: %s\n", dev.VerificationURI, dev.UserCode)
	}

	interval := time.Duration(dev.Interval) * time.Second
	if interval <= 0 {
		interval = defaultDevicePollSeconds * time.Second
	}
	if opts.pollInterval > 0 {
		interval = opts.pollInterval
	}

	deadline := time.Time{}
	if dev.ExpiresIn > 0 {
		deadline = time.Now().Add(time.Duration(dev.ExpiresIn) * time.Second)
	}

	pollPayload, err := json.Marshal(struct {
		GrantType  string `json:"grant_type"`
		ClientID   string `json:"client_id"`
		DeviceCode string `json:"device_code"`
		Label      string `json:"label"`
	}{
		GrantType:  somaDeviceGrantType,
		ClientID:   somaOAuthClientID,
		DeviceCode: dev.DeviceCode,
		Label:      opts.label,
	})
	if err != nil {
		return somaTokenResponse{}, err
	}

	for {
		if !deadline.IsZero() && time.Now().After(deadline) {
			return somaTokenResponse{}, errors.New("device authorization expired; please run glia login --device again")
		}
		timer := time.NewTimer(interval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return somaTokenResponse{}, fmt.Errorf("soma device login cancelled: %w", ctx.Err())
		case <-timer.C:
		}

		pollReq, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/oauth/token", bytes.NewReader(pollPayload))
		if err != nil {
			return somaTokenResponse{}, err
		}
		pollReq.Header.Set("Content-Type", "application/json")
		pollResp, err := opts.httpClient.Do(pollReq)
		if err != nil {
			return somaTokenResponse{}, fmt.Errorf("poll device token: %w", err)
		}
		pBody, rerr := io.ReadAll(io.LimitReader(pollResp.Body, 64*1024))
		pollResp.Body.Close()
		if rerr != nil {
			return somaTokenResponse{}, fmt.Errorf("read device token response: %w", rerr)
		}

		if pollResp.StatusCode == http.StatusOK {
			var out somaTokenResponse
			if err := json.Unmarshal(pBody, &out); err != nil {
				return somaTokenResponse{}, fmt.Errorf("decode device token response: %w", err)
			}
			return out, nil
		}

		var oauthErr somaOAuthErrorResponse
		if json.Unmarshal(pBody, &oauthErr) == nil && oauthErr.Error != "" {
			switch oauthErr.Error {
			case "authorization_pending":
				continue
			case "slow_down":
				if opts.pollInterval <= 0 {
					interval += 5 * time.Second
				}
				continue
			case "expired_token":
				return somaTokenResponse{}, errors.New("device authorization expired; please run glia login --device again")
			case "access_denied":
				return somaTokenResponse{}, errors.New("device authorization denied")
			}
		}
		return somaTokenResponse{}, formatOAuthHTTPError("device token poll", pollResp.StatusCode, pBody)
	}
}

func formatOAuthHTTPError(op string, status int, body []byte) error {
	var oauthErr somaOAuthErrorResponse
	if json.Unmarshal(body, &oauthErr) == nil && oauthErr.Error != "" {
		if oauthErr.ErrorDescription != "" {
			return fmt.Errorf("%s failed: HTTP %d: %s: %s", op, status, oauthErr.Error, oauthErr.ErrorDescription)
		}
		return fmt.Errorf("%s failed: HTTP %d: %s", op, status, oauthErr.Error)
	}
	return fmt.Errorf("%s failed: HTTP %d", op, status)
}

// saveSomaCredentials writes somaUrl and somaToken into $GLIA_HOME/config.json
// with mode 0600 while preserving all other fields.
func saveSomaCredentials(somaURL, somaToken string) error {
	path := filepath.Join(home(), "config.json")
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}

	raw := map[string]any{}
	data, err := os.ReadFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("read %s: %w", path, err)
		}
	} else if len(bytes.TrimSpace(data)) > 0 {
		if err := json.Unmarshal(data, &raw); err != nil {
			return fmt.Errorf("parse %s: %w", path, err)
		}
	}

	raw["somaUrl"] = somaURL
	raw["somaToken"] = somaToken

	encoded, err := json.MarshalIndent(raw, "", "  ")
	if err != nil {
		return err
	}

	tmp, err := os.CreateTemp(dir, ".config-*.json")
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
	if _, err := tmp.Write(append(encoded, '\n')); err != nil {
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

// mintSandboxSomaToken requests a short-lived, revocable per-sandbox token from
// Soma's POST /v1/tokens endpoint. If the Soma server does not support /v1/tokens
// (HTTP 404/405/501), it falls back cleanly to parentToken with an empty tokenID.
func mintSandboxSomaToken(baseURL, parentToken, taskID string) (sandboxToken, tokenID string, err error) {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	if baseURL == "" || parentToken == "" {
		return parentToken, "", nil
	}
	payload, err := json.Marshal(struct {
		Client     string `json:"client"`
		Label      string `json:"label"`
		TTLSeconds int    `json:"ttlSeconds"`
	}{
		Client:     somaSandboxTokenClient,
		Label:      "glia-" + taskID,
		TTLSeconds: somaSandboxTokenTTLSecs,
	})
	if err != nil {
		return "", "", err
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/tokens", bytes.NewReader(payload))
	if err != nil {
		return "", "", err
	}
	req.Header.Set("Authorization", "Bearer "+parentToken)
	req.Header.Set(somaProtocolHeader, somaProtocolVersion)
	req.Header.Set("Content-Type", "application/json")

	resp, err := somaHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return "", "", err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusMethodNotAllowed || resp.StatusCode == http.StatusNotImplemented {
		return parentToken, "", nil
	}
	if resp.StatusCode != http.StatusCreated {
		return "", "", fmt.Errorf("soma token mint failed: HTTP %d", resp.StatusCode)
	}
	var out struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 64*1024)).Decode(&out); err != nil {
		return "", "", fmt.Errorf("decode soma token response: %w", err)
	}
	if strings.TrimSpace(out.ID) == "" || strings.TrimSpace(out.Token) == "" {
		return "", "", errors.New("soma token response missing id or token")
	}
	return out.Token, out.ID, nil
}

// revokeSomaToken revokes a single Soma token by ID via DELETE /v1/tokens/{id}.
func revokeSomaToken(baseURL, parentToken, tokenID string) error {
	baseURL = strings.TrimRight(strings.TrimSpace(baseURL), "/")
	tokenID = strings.TrimSpace(tokenID)
	if baseURL == "" || parentToken == "" || tokenID == "" {
		return nil
	}
	req, err := http.NewRequest(http.MethodDelete, baseURL+"/v1/tokens/"+url.PathEscape(tokenID), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+parentToken)
	req.Header.Set(somaProtocolHeader, somaProtocolVersion)

	resp, err := somaHTTPClient(10 * time.Second).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("soma token revoke failed: HTTP %d", resp.StatusCode)
}

// revokeSandboxSomaToken best-effort revokes the task's per-sandbox Soma token
// when the sandbox is stopped, brought back, or discarded.
func revokeSandboxSomaToken(t task, c config) {
	if strings.TrimSpace(t.SomaTokenID) == "" {
		return
	}
	baseURL, token, ok := somaEndpoint(c)
	if !ok {
		return
	}
	_ = revokeSomaToken(baseURL, token, t.SomaTokenID)
}
