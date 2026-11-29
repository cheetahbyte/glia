package main

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSomaEndpointAutoDiscover(t *testing.T) {
	tmp := t.TempDir()
	t.Setenv("AXON_HOME", tmp)
	if err := os.WriteFile(filepath.Join(tmp, "models.json"), []byte(`{
		"providers": {
			"openai": {"api": "soma", "baseUrl": "https://soma.example.com/", "apiKey": "tok123"}
		}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	u, tok, ok := somaEndpoint(config{})
	if !ok || u != "https://soma.example.com" || tok != "tok123" {
		t.Fatalf("somaEndpoint = (%q, %q, %v), want (https://soma.example.com, tok123, true)", u, tok, ok)
	}
}

func TestDropboxUploadProtocolV2(t *testing.T) {
	script := dropboxUploadScript(task{ID: "t1"})
	if !strings.Contains(script, `req.add_header("Soma-Protocol", "2")`) {
		t.Fatal("sandbox upload must send Soma-Protocol: 2")
	}
}

func TestDeleteDropboxProtocolV2(t *testing.T) {
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		if r.Method != http.MethodDelete || r.URL.Path != "/v1/artifacts/t1" {
			t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Soma-Protocol") != "2" {
			t.Error("cleanup must send bearer token and Soma-Protocol: 2")
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	deleteFromDropbox(task{ID: "t1"}, config{SomaURL: srv.URL, SomaToken: "secret"})
	if !called {
		t.Fatal("cleanup did not contact soma")
	}
}

func TestGetDropboxArtifactSHA256(t *testing.T) {
	payload := []byte("bundle-bytes")
	sum := sha256.Sum256(payload)
	digest := hex.EncodeToString(sum[:])

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret" || r.Header.Get("Soma-Protocol") != "2" {
			w.WriteHeader(http.StatusUpgradeRequired)
			return
		}
		switch r.URL.Path {
		case "/v1/artifacts/t1/bundle":
			w.Header().Set(somaArtifactSHA256, digest)
			_, _ = w.Write(payload)
		case "/v1/artifacts/t1/corrupt":
			w.Header().Set(somaArtifactSHA256, "0000")
			_, _ = w.Write(payload)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	got, ok, err := getDropboxArtifact(srv.URL, "secret", "t1", "bundle")
	if err != nil || !ok || string(got) != string(payload) {
		t.Fatalf("get valid = (%q, %v, %v)", got, ok, err)
	}
	_, ok, err = getDropboxArtifact(srv.URL, "secret", "t1", "missing")
	if err != nil || ok {
		t.Fatalf("get missing = (%v, %v), want (false, nil)", ok, err)
	}
	if _, _, err := getDropboxArtifact(srv.URL, "secret", "t1", "corrupt"); err == nil {
		t.Fatal("expected SHA-256 mismatch error")
	}
}
