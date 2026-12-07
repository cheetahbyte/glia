package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSomaOAuthPKCEFlow(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("GLIA_HOME", tmp)

	existingCfg := `{
  "project": "my-proj",
  "environment": "production",
  "somaService": "soma",
  "axonRepo": "/tmp/axon",
  "providers": {"openai": "openai"},
  "customField": "keep-me"
}
`
	cfgPath := filepath.Join(tmp, "config.json")
	if err := os.WriteFile(cfgPath, []byte(existingCfg), 0o644); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var capturedChallenge string
	var capturedRedirectURI string
	var tokenExchanged bool

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/oauth/token" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var body struct {
			GrantType    string `json:"grant_type"`
			ClientID     string `json:"client_id"`
			Code         string `json:"code"`
			RedirectURI  string `json:"redirect_uri"`
			CodeVerifier string `json:"code_verifier"`
			Label        string `json:"label"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("decode token request: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		wantChallenge := capturedChallenge
		wantRedirect := capturedRedirectURI
		tokenExchanged = true
		mu.Unlock()

		if body.GrantType != "authorization_code" {
			t.Errorf("grant_type = %q, want authorization_code", body.GrantType)
		}
		if body.ClientID != "glia" {
			t.Errorf("client_id = %q, want glia", body.ClientID)
		}
		if body.Code != "auth-code-123" {
			t.Errorf("code = %q, want auth-code-123", body.Code)
		}
		if body.RedirectURI != wantRedirect {
			t.Errorf("redirect_uri = %q, want %q", body.RedirectURI, wantRedirect)
		}
		if gotChallenge := pkceS256Challenge(body.CodeVerifier); gotChallenge != wantChallenge {
			t.Errorf("S256(code_verifier) = %q, want %q", gotChallenge, wantChallenge)
		}
		if body.Label == "" {
			t.Error("expected non-empty label")
		}

		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"access_token":"soma_tok_pkce_secret","token_id":"tok_pkce_1","user":"alice@example.com"}`))
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := runLoginCommand(context.Background(), []string{srv.URL}, somaLoginOptions{
		out:     &out,
		timeout: 10 * time.Second,
		openBrowser: func(authURL string) error {
			u, err := url.Parse(authURL)
			if err != nil {
				t.Errorf("parse authURL: %v", err)
				return nil
			}
			q := u.Query()
			if u.Path != "/oauth/authorize" {
				t.Errorf("auth path = %q, want /oauth/authorize", u.Path)
			}
			if q.Get("client_id") != "glia" {
				t.Errorf("client_id = %q, want glia", q.Get("client_id"))
			}
			if q.Get("code_challenge_method") != "S256" {
				t.Errorf("code_challenge_method = %q, want S256", q.Get("code_challenge_method"))
			}
			if q.Get("code_challenge") == "" {
				t.Error("missing code_challenge")
			}
			if q.Get("state") == "" {
				t.Error("missing state")
			}
			if q.Get("label") == "" {
				t.Error("missing label")
			}
			redirectURI := q.Get("redirect_uri")
			if !strings.HasPrefix(redirectURI, "http://127.0.0.1:") || !strings.HasSuffix(redirectURI, "/callback") {
				t.Errorf("unexpected redirect_uri: %q", redirectURI)
			}

			mu.Lock()
			capturedChallenge = q.Get("code_challenge")
			capturedRedirectURI = redirectURI
			mu.Unlock()

			go func() {
				// First, verify mismatched state is rejected.
				badResp, err := http.Get(redirectURI + "?code=auth-code-123&state=wrong-state")
				if err != nil {
					t.Errorf("bad state callback request: %v", err)
					return
				}
				badResp.Body.Close()
				if badResp.StatusCode != http.StatusBadRequest {
					t.Errorf("bad state status = %d, want 400", badResp.StatusCode)
				}

				// Now send valid callback with matching state.
				goodResp, err := http.Get(redirectURI + "?code=auth-code-123&state=" + url.QueryEscape(q.Get("state")))
				if err != nil {
					t.Errorf("good callback request: %v", err)
					return
				}
				goodResp.Body.Close()
				if goodResp.StatusCode != http.StatusOK {
					t.Errorf("good callback status = %d, want 200", goodResp.StatusCode)
				}
			}()
			return nil
		},
	})
	if err != nil {
		t.Fatalf("runLoginCommand PKCE failed: %v", err)
	}
	if !tokenExchanged {
		t.Fatal("expected /oauth/token exchange to be called")
	}
	if strings.Contains(out.String(), "soma_tok_pkce_secret") {
		t.Fatal("stdout must never contain plaintext access token")
	}

	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat config.json: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("config.json mode = %04o, want 0600", perm)
	}

	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]any
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved["somaUrl"] != srv.URL {
		t.Errorf("somaUrl = %v, want %s", saved["somaUrl"], srv.URL)
	}
	if saved["somaToken"] != "soma_tok_pkce_secret" {
		t.Errorf("somaToken = %v, want soma_tok_pkce_secret", saved["somaToken"])
	}
	if saved["project"] != "my-proj" || saved["customField"] != "keep-me" {
		t.Errorf("existing config fields were not preserved: %v", saved)
	}
}

func TestSomaOAuthDeviceFlow(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("GLIA_HOME", tmp)

	cfgPath := filepath.Join(tmp, "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{"project":"dev-proj"}`), 0o644); err != nil {
		t.Fatal(err)
	}

	var polls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oauth/device":
			if r.Method != http.MethodPost {
				t.Errorf("/oauth/device method = %s, want POST", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var req struct {
				ClientID string `json:"client_id"`
				Label    string `json:"label"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode device request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.ClientID != "glia" {
				t.Errorf("device client_id = %q, want glia", req.ClientID)
			}
			if req.Label == "" {
				t.Error("expected non-empty label in device request")
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{
				"device_code": "dev-code-99",
				"user_code": "WXYZ-1234",
				"verification_uri": "https://soma.example/device",
				"expires_in": 300,
				"interval": 1
			}`))
		case "/oauth/token":
			if r.Method != http.MethodPost {
				t.Errorf("/oauth/token method = %s, want POST", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			var req struct {
				GrantType  string `json:"grant_type"`
				ClientID   string `json:"client_id"`
				DeviceCode string `json:"device_code"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode device poll request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.GrantType != somaDeviceGrantType {
				t.Errorf("grant_type = %q, want %q", req.GrantType, somaDeviceGrantType)
			}
			if req.ClientID != "glia" || req.DeviceCode != "dev-code-99" {
				t.Errorf("unexpected poll payload: %+v", req)
			}
			n := polls.Add(1)
			w.Header().Set("Content-Type", "application/json")
			switch n {
			case 1:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"authorization_pending"}`))
			case 2:
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"error":"slow_down"}`))
			default:
				_, _ = w.Write([]byte(`{"access_token":"soma_tok_device_secret","token_id":"tok_dev_1","user":{"email":"bob@example.com"}}`))
			}
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	var out bytes.Buffer
	err := runLoginCommand(context.Background(), []string{"--device", srv.URL}, somaLoginOptions{
		out:          &out,
		pollInterval: 10 * time.Millisecond,
		timeout:      5 * time.Second,
	})
	if err != nil {
		t.Fatalf("runLoginCommand --device failed: %v", err)
	}
	if polls.Load() != 3 {
		t.Fatalf("poll count = %d, want 3", polls.Load())
	}
	if !strings.Contains(out.String(), "WXYZ-1234") {
		t.Errorf("expected user code in output, got: %s", out.String())
	}
	if strings.Contains(out.String(), "soma_tok_device_secret") {
		t.Fatal("stdout must never contain plaintext access token")
	}

	info, err := os.Stat(cfgPath)
	if err != nil {
		t.Fatalf("stat config.json: %v", err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Fatalf("config.json mode = %04o, want 0600", perm)
	}
	data, err := os.ReadFile(cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	var saved map[string]any
	if err := json.Unmarshal(data, &saved); err != nil {
		t.Fatal(err)
	}
	if saved["somaUrl"] != srv.URL || saved["somaToken"] != "soma_tok_device_secret" {
		t.Errorf("saved credentials mismatch: %v", saved)
	}
	if saved["project"] != "dev-proj" {
		t.Errorf("existing project field lost: %v", saved)
	}
}

func TestSomaOAuthMintSandboxToken(t *testing.T) {
	t.Run("201 returns scoped token and id", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/v1/tokens" {
				t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusNotFound)
				return
			}
			if r.Header.Get("Authorization") != "Bearer parent-secret" {
				t.Errorf("Authorization = %q, want Bearer parent-secret", r.Header.Get("Authorization"))
			}
			if r.Header.Get(somaProtocolHeader) != somaProtocolVersion {
				t.Errorf("Soma-Protocol = %q, want %q", r.Header.Get(somaProtocolHeader), somaProtocolVersion)
			}
			var req struct {
				Client     string `json:"client"`
				Label      string `json:"label"`
				TTLSeconds int    `json:"ttlSeconds"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				t.Errorf("decode mint request: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if req.Client != "glia-sandbox" || req.Label != "glia-task-42" || req.TTLSeconds != 14400 {
				t.Errorf("unexpected mint payload: %+v", req)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"tok_sbx_42","token":"sbx_scoped_secret"}`))
		}))
		defer srv.Close()

		tok, id, err := mintSandboxSomaToken(srv.URL, "parent-secret", "task-42")
		if err != nil {
			t.Fatalf("mintSandboxSomaToken error: %v", err)
		}
		if tok != "sbx_scoped_secret" || id != "tok_sbx_42" {
			t.Fatalf("got (%q, %q), want (sbx_scoped_secret, tok_sbx_42)", tok, id)
		}
	})

	t.Run("404 falls back gracefully to parent token", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		tok, id, err := mintSandboxSomaToken(srv.URL, "parent-secret", "task-legacy")
		if err != nil {
			t.Fatalf("expected nil error on 404 fallback, got: %v", err)
		}
		if tok != "parent-secret" || id != "" {
			t.Fatalf("got (%q, %q), want (parent-secret, \"\")", tok, id)
		}
	})
}

func TestSomaOAuthRevokeSandboxToken(t *testing.T) {
	var called atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called.Add(1)
		if r.Method != http.MethodDelete || r.URL.Path != "/v1/tokens/tok_sbx_99" {
			t.Errorf("unexpected revoke request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Header.Get("Authorization") != "Bearer parent-secret" {
			t.Errorf("Authorization = %q, want Bearer parent-secret", r.Header.Get("Authorization"))
		}
		if r.Header.Get(somaProtocolHeader) != somaProtocolVersion {
			t.Errorf("Soma-Protocol = %q, want %q", r.Header.Get(somaProtocolHeader), somaProtocolVersion)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	cfg := config{SomaURL: srv.URL, SomaToken: "parent-secret"}

	// Empty token ID should be a no-op.
	revokeSandboxSomaToken(task{ID: "t0"}, cfg)
	if called.Load() != 0 {
		t.Fatalf("expected 0 calls for empty SomaTokenID, got %d", called.Load())
	}

	// Populated token ID should call DELETE /v1/tokens/{id}.
	revokeSandboxSomaToken(task{ID: "t1", SomaTokenID: "tok_sbx_99"}, cfg)
	if called.Load() != 1 {
		t.Fatalf("expected 1 revoke call, got %d", called.Load())
	}
}
