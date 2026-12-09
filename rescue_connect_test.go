package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

const testRescueToken = "acct_1.connsecret"

// rescueTestServer answers the connection check and the bot list for
// testRescueToken, and records the delegate request it gets.
func rescueTestServer(t *testing.T, delegated *string) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+testRescueToken {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/rescue/connection":
			_, _ = w.Write([]byte(`{"status":"active"}`))
		case "GET /v1/rescue/bots":
			_, _ = w.Write([]byte(`{"bots":[{"id":"bot-1","name":"Ada","enabled":true},{"id":"bot-2","name":"Bert","enabled":false}]}`))
		case "GET /v1/rescue/tasks/task-7":
			_, _ = w.Write([]byte(`{"id":"rtask_1","gliaTaskId":"task-7","driver":"user","controlEpoch":4}`))
		case "POST /v1/rescue/tasks/task-7/delegate":
			var body bytes.Buffer
			_, _ = body.ReadFrom(r.Body)
			if delegated != nil {
				*delegated = body.String()
			}
			_, _ = w.Write([]byte(`{"id":"rtask_1","driver":"bot","botId":"bot-1","controlEpoch":5}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// connectInBrowser runs the browser connect flow and gives act the page URL
// Glia would open, in place of a browser.
func connectInBrowser(t *testing.T, base string, act func(page *url.URL)) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return rescueConnectBrowser(ctx, base, func(page string) error {
		u, err := url.Parse(page)
		if err != nil {
			t.Errorf("page URL: %v", err)
			cancel()
			return nil
		}
		go act(u)
		return nil
	}, &bytes.Buffer{})
}

func postToGlia(page *url.URL, fields url.Values) (int, error) {
	resp, err := http.PostForm("http://127.0.0.1:"+page.Query().Get("connect")+"/", fields)
	if err != nil {
		return 0, err
	}
	resp.Body.Close()
	return resp.StatusCode, nil
}

func TestRescueConnectBrowserSavesThePostedToken(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	srv := rescueTestServer(t, nil)

	var page *url.URL
	got, err := connectInBrowser(t, srv.URL, func(u *url.URL) {
		page = u
		status, err := postToGlia(u, url.Values{"token": {testRescueToken}, "state": {u.Query().Get("state")}, "origin": {srv.URL}})
		if err != nil || status != http.StatusOK {
			t.Errorf("valid post = %d, %v", status, err)
		}
	})
	if err != nil || got != srv.URL {
		t.Fatalf("connect = %q, %v", got, err)
	}
	if page.Path != "/settings/rescue" || page.Query().Get("label") == "" || len(page.Query().Get("state")) < 32 {
		t.Errorf("opened %s: want /settings/rescue with a label and a long state", page)
	}
	if strings.Contains(page.String(), testRescueToken) {
		t.Error("the page URL carries the token")
	}
	rc, err := loadRescueConfig()
	if err != nil || rc.URL != srv.URL || rc.Token != testRescueToken {
		t.Fatalf("saved config = %+v, %v", rc, err)
	}
}

func TestRescueConnectBrowserRefusesEverythingButTheConfirmedPost(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	srv := rescueTestServer(t, nil)

	_, err := connectInBrowser(t, srv.URL, func(u *url.URL) {
		state := u.Query().Get("state")
		wrong := "x" + state[1:]
		if wrong == state {
			wrong = "y" + state[1:]
		}
		base := "http://127.0.0.1:" + u.Query().Get("connect")
		for name, fields := range map[string]url.Values{
			"wrong state":  {"token": {"acct_9.attacker"}, "state": {wrong}, "origin": {srv.URL}},
			"no state":     {"token": {"acct_9.attacker"}, "origin": {srv.URL}},
			"wrong origin": {"token": {"acct_9.attacker"}, "state": {state}, "origin": {"https://evil.example"}},
			"bad token":    {"token": {"two words"}, "state": {state}, "origin": {srv.URL}},
		} {
			if status, err := postToGlia(u, fields); err != nil || status != http.StatusBadRequest {
				t.Errorf("%s: status %d, %v, want 400", name, status, err)
			}
		}
		query := url.Values{"token": {"acct_9.attacker"}, "state": {state}, "origin": {srv.URL}}.Encode()
		if resp, err := http.Get(base + "/?" + query); err != nil || resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("GET with the fields in the query was not refused: %v", err)
		}
		if resp, err := http.PostForm(base+"/other", url.Values{"token": {"acct_9.attacker"}, "state": {state}, "origin": {srv.URL}}); err != nil || resp.StatusCode != http.StatusNotFound {
			t.Errorf("POST to another path was not refused: %v", err)
		}
		valid := url.Values{"token": {testRescueToken}, "state": {state}, "origin": {srv.URL}}
		if status, err := postToGlia(u, valid); err != nil || status != http.StatusOK {
			t.Errorf("valid post after the refusals = %d, %v", status, err)
		}
	})
	if err != nil {
		t.Fatalf("connect after refused requests: %v", err)
	}
	if rc, err := loadRescueConfig(); err != nil || rc.Token != testRescueToken {
		t.Fatalf("saved config = %+v, %v: a refused request reached it", rc, err)
	}
}

func TestRescueConnectBrowserSavesNothingForATokenTheServerRejects(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	srv := rescueTestServer(t, nil)

	_, err := connectInBrowser(t, srv.URL, func(u *url.URL) {
		_, _ = postToGlia(u, url.Values{"token": {"acct_9.revoked"}, "state": {u.Query().Get("state")}, "origin": {srv.URL}})
	})
	if err == nil {
		t.Fatal("connect accepted a token the server rejects")
	}
	if _, err := loadRescueConfig(); err == nil {
		t.Fatal("a rejected token was saved")
	}
}

func TestRescueStatusAndBotsJSON(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	srv := rescueTestServer(t, nil)

	var out bytes.Buffer
	if err := rescueStatusCommand([]string{"--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var status struct {
		Connected bool
		URL       string
	}
	if err := json.Unmarshal(out.Bytes(), &status); err != nil || status.Connected || status.URL != "" {
		t.Fatalf("status without a config = %s, %v", out.String(), err)
	}
	if err := rescueBotsCommand([]string{"--json"}, &out); err == nil {
		t.Fatal("bots worked without a connection")
	}

	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := rescueStatusCommand([]string{"--json"}, &out); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(out.Bytes(), &status); err != nil || !status.Connected || status.URL != srv.URL {
		t.Fatalf("status with a config = %s, %v", out.String(), err)
	}
	if strings.Contains(out.String(), testRescueToken) {
		t.Fatal("status printed the token")
	}

	out.Reset()
	if err := rescueBotsCommand([]string{"--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var bots []rescueBot
	want := []rescueBot{{"bot-1", "Ada", true}, {"bot-2", "Bert", false}}
	if err := json.Unmarshal(out.Bytes(), &bots); err != nil || len(bots) != 2 || bots[0] != want[0] || bots[1] != want[1] {
		t.Fatalf("bots = %s, %v", out.String(), err)
	}
}

func TestRescueDelegateJSONUsesTheTokenRoute(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var delegated string
	srv := rescueTestServer(t, &delegated)
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var res struct {
		Driver, BotID string
		Epoch         uint64
	}
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Driver != "bot" || res.BotID != "bot-1" || res.Epoch != 5 {
		t.Fatalf("delegate --json = %s, %v", out.String(), err)
	}
	var sent struct {
		BotID         string
		ExpectedEpoch uint64
	}
	if err := json.Unmarshal([]byte(delegated), &sent); err != nil || sent.BotID != "bot-1" || sent.ExpectedEpoch != 4 {
		t.Fatalf("delegate request body = %q: want bot-1 with the task's epoch 4", delegated)
	}
}

func TestRescueDelegateWithInstructionSendsItInTheBody(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var delegated string
	srv := rescueTestServer(t, &delegated)
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	const instruction = "fix \"it\"\n$HOME -x"
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--instruction", instruction}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	var sent struct{ Instruction *string }
	if err := json.Unmarshal([]byte(delegated), &sent); err != nil || sent.Instruction == nil || *sent.Instruction != instruction {
		t.Fatalf("delegate request body = %q, %v: want instruction %q unchanged", delegated, err, instruction)
	}
}

func TestRescueDelegateWithoutInstructionSendsNoInstructionField(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var delegated string
	srv := rescueTestServer(t, &delegated)
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal([]byte(delegated), &fields); err != nil {
		t.Fatalf("body %q: %v", delegated, err)
	}
	if _, ok := fields["instruction"]; ok {
		t.Fatalf("body %q has an instruction key", delegated)
	}
}

func TestRescueDelegateRetryKeepsTheInstruction(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var instructions []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/rescue/tasks/task-7":
			_, _ = w.Write([]byte(`{"id":"rtask_1","gliaTaskId":"task-7","driver":"user","controlEpoch":0}`))
		case "POST /v1/rescue/tasks/task-7/delegate":
			var body struct {
				Instruction   string
				ExpectedEpoch uint64
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			instructions = append(instructions, body.Instruction)
			if body.ExpectedEpoch != 1 {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":"epoch_conflict","driver":"user","controlEpoch":1}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"rtask_1","driver":"bot","botId":"bot-1","controlEpoch":2}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--instruction", "go on"}, &bytes.Buffer{}); err != nil {
		t.Fatal(err)
	}
	if len(instructions) != 2 || instructions[0] != "go on" || instructions[1] != "go on" {
		t.Fatalf("instructions sent = %q, want it in both attempts", instructions)
	}
}

func TestRescueDelegateRefusesABlankInstructionBeforeAnyRequest(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	requests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--instruction", " \n\t "}, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "instruction") {
		t.Fatalf("err = %v, want an instruction error", err)
	}
	if requests != 0 {
		t.Fatalf("%d requests sent, want none", requests)
	}
}

// Crumble's stored epoch is behind the broker's on a task's first hand-over:
// it refuses with the current epoch, and glia must use that one.
func TestRescueDelegateRetriesWithTheEpochCrumbleReports(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var expected []uint64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch r.Method + " " + r.URL.Path {
		case "GET /v1/rescue/tasks/task-7":
			_, _ = w.Write([]byte(`{"id":"rtask_1","gliaTaskId":"task-7","driver":"user","controlEpoch":0}`))
		case "POST /v1/rescue/tasks/task-7/delegate":
			var body struct{ ExpectedEpoch uint64 }
			_ = json.NewDecoder(r.Body).Decode(&body)
			expected = append(expected, body.ExpectedEpoch)
			if body.ExpectedEpoch != 1 {
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(`{"error":"epoch_conflict","driver":"user","controlEpoch":1}`))
				return
			}
			_, _ = w.Write([]byte(`{"id":"rtask_1","driver":"bot","botId":"bot-1","controlEpoch":2}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}

	var out bytes.Buffer
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1"}, &out); err != nil {
		t.Fatalf("delegate: %v", err)
	}
	if len(expected) != 2 || expected[0] != 0 || expected[1] != 1 {
		t.Fatalf("epochs sent = %v, want Crumble's stored 0, then the 1 it reported", expected)
	}
	if !strings.Contains(out.String(), "epoch=2") {
		t.Errorf("output %q", out.String())
	}

	expected = nil
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--epoch", "5"}, &out); err == nil || len(expected) != 1 {
		t.Fatalf("with --epoch: err %v, requests %v: want one request and the conflict reported", err, expected)
	}
}

func TestRescueConnectAcceptsTheBrowsersOriginForADefaultPort(t *testing.T) {
	for clean, origin := range map[string]string{
		"https://crumble.example:443":  "https://crumble.example",
		"https://crumble.example:8443": "https://crumble.example:8443",
		"http://localhost:80":          "http://localhost",
	} {
		delivered := ""
		h := rescueConnectHandler(clean, "state-1", func(token string) { delivered = token })
		form := url.Values{"token": {testRescueToken}, "state": {"state-1"}, "origin": {origin}}
		req := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || delivered != testRescueToken {
			t.Errorf("%s with browser origin %s: status %d, delivered %q", clean, origin, rec.Code, delivered)
		}
	}
}

// Axon passes the instruction in one argument, --instruction=<text>, placed
// after the task and before --json, so that text with a leading dash is not
// read as a flag.
func TestRescueDelegateTakesTheInstructionAsAxonPassesIt(t *testing.T) {
	t.Setenv("GLIA_HOME", t.TempDir())
	var delegated string
	srv := rescueTestServer(t, &delegated)
	if err := saveRescueConfig(rescueConfig{URL: srv.URL, Token: testRescueToken}); err != nil {
		t.Fatal(err)
	}
	const instruction = "-x \"q\"\n$HOME"
	var out bytes.Buffer
	if err := rescueDelegateCommand([]string{"task-7", "--bot", "bot-1", "--instruction=" + instruction, "--json"}, &out); err != nil {
		t.Fatal(err)
	}
	var sent struct{ Instruction string }
	if err := json.Unmarshal([]byte(delegated), &sent); err != nil || sent.Instruction != instruction {
		t.Fatalf("delegate request body = %q, %v: want instruction %q unchanged", delegated, err, instruction)
	}
	var res struct{ Driver string }
	if err := json.Unmarshal(out.Bytes(), &res); err != nil || res.Driver != "bot" {
		t.Fatalf("--json after the instruction was not honoured: %q", out.String())
	}
}
