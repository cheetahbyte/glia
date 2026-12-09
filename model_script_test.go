package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// selectModelInSandbox runs the model choice that every `glia rpc` makes in
// the sandbox, against a fake sandbox home.
func selectModelInSandbox(t *testing.T, requested, connection string) (string, error) {
	t.Helper()
	home, control, dir := t.TempDir(), t.TempDir(), t.TempDir()
	write := func(path, data string) {
		if err := os.WriteFile(path, []byte(data), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(home, "models.json"), `{"providers":{"openai":{"api":"soma","upstream":"chatgpt"}}}`)
	write(filepath.Join(home, "settings.json"), `{"defaultModel":"`+requested+`"}`)
	write(filepath.Join(control, "model"), requested)
	if connection != "" {
		write(filepath.Join(home, "connection.json"), connection)
	}
	out, err := exec.Command("python3", "-c", remoteSelectModelScript, home, control, dir).CombinedOutput()
	return strings.TrimSpace(string(out)), err
}

func TestSandboxModelChoiceFollowsHowAxonReachesSoma(t *testing.T) {
	const direct = `{"url":"https://soma.example","token":"synthetic"}`
	for _, tc := range []struct {
		name, model, connection string
		ok                      bool
	}{
		{"mapped provider without a connection", "openai/gpt-6.1-sol", "", true},
		{"Soma's own provider name with a connection", "chatgpt/gpt-6.1-sol", direct, true},
		{"Soma's own provider name without a connection", "chatgpt/gpt-6.1-sol", "", false},
		{"a connection file without a token", "chatgpt/gpt-6.1-sol", `{"url":"https://soma.example"}`, false},
		{"a model without a provider", "gpt-6.1-sol", direct, false},
	} {
		got, err := selectModelInSandbox(t, tc.model, tc.connection)
		if tc.ok && (err != nil || got != tc.model) {
			t.Errorf("%s: %q, %v, want %q", tc.name, got, err, tc.model)
		}
		if !tc.ok && (err == nil || !strings.Contains(got, "has no Soma route")) {
			t.Errorf("%s: %q, %v, want a refusal that names the missing route", tc.name, got, err)
		}
	}
}
