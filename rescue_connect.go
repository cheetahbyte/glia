package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"
)

const rescueConnectTimeout = 5 * time.Minute

// rescueConnectBrowser connects without a pasted token. It opens Crumble's
// Rescue settings in the browser and waits on a loopback listener for the
// token, which the page posts once the signed-in user confirms. The state
// ties the post to this run; anything else that reaches the port is refused.
func rescueConnectBrowser(ctx context.Context, rawURL string, open func(string) error, out io.Writer) (string, error) {
	cleanURL, err := validateRescueURL(rawURL)
	if err != nil {
		return "", err
	}
	state, err := randomBase64URL(32)
	if err != nil {
		return "", fmt.Errorf("generate connect state: %w", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", fmt.Errorf("start local listener: %w", err)
	}
	defer ln.Close()
	port := ln.Addr().(*net.TCPAddr).Port

	tokenCh := make(chan string, 1)
	var once sync.Once
	srv := &http.Server{
		Handler:           rescueConnectHandler(cleanURL, state, func(token string) { once.Do(func() { tokenCh <- token }) }),
		ReadHeaderTimeout: 10 * time.Second,
	}
	srv.SetKeepAlivesEnabled(false)
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		shutCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
	}()

	label, _ := os.Hostname()
	page := cleanURL + "/settings/rescue?" + url.Values{
		"connect": {fmt.Sprint(port)},
		"state":   {state},
		"label":   {label},
	}.Encode()
	fmt.Fprintf(out, "Open this URL and confirm to connect rescue:\n%s\n", page)
	if open != nil {
		_ = open(page)
	}

	ctx, cancel := context.WithTimeout(ctx, rescueConnectTimeout)
	defer cancel()
	var token string
	select {
	case <-ctx.Done():
		return "", errors.New("rescue connect was not confirmed")
	case token = <-tokenCh:
	}
	if _, err := verifyRescueConnection(cleanURL, token); err != nil {
		return "", err
	}
	if err := saveRescueConfig(rescueConfig{URL: cleanURL, Token: token}); err != nil {
		return "", err
	}
	return cleanURL, nil
}

// rescueConnectHandler accepts one thing: a form POST to / that carries this
// run's state, the origin of the server the user named, and a token.
func rescueConnectHandler(cleanURL, state string, deliver func(token string)) http.Handler {
	wantOrigin := cleanURL
	if u, err := url.Parse(cleanURL); err == nil {
		// A browser's origin leaves out the scheme's default port.
		host := u.Host
		if port := u.Port(); u.Scheme == "https" && port == "443" || u.Scheme == "http" && port == "80" {
			host = u.Hostname()
			if strings.Contains(host, ":") {
				host = "[" + host + "]"
			}
		}
		wantOrigin = u.Scheme + "://" + host
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		refuse := func(status int, msg string) {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(status)
			_, _ = io.WriteString(w, msg)
		}
		if r.URL.Path != "/" {
			refuse(http.StatusNotFound, "not found")
			return
		}
		if r.Method != http.MethodPost {
			refuse(http.StatusMethodNotAllowed, "method not allowed")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
		if err := r.ParseForm(); err != nil {
			refuse(http.StatusBadRequest, "invalid form")
			return
		}
		got := r.PostForm.Get("state")
		if len(got) != len(state) || subtle.ConstantTimeCompare([]byte(got), []byte(state)) != 1 {
			refuse(http.StatusBadRequest, "invalid state")
			return
		}
		if r.PostForm.Get("origin") != wantOrigin {
			refuse(http.StatusBadRequest, "unexpected origin")
			return
		}
		token, err := validateRescueToken(r.PostForm.Get("token"))
		if err != nil {
			refuse(http.StatusBadRequest, "invalid token")
			return
		}
		deliver(token)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		_, _ = io.WriteString(w, "<!doctype html><html><body><h1>Rescue connected</h1><p>You can close this window and return to your terminal.</p></body></html>")
	})
}

type rescueBot struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

func listRescueBots(rc rescueConfig) ([]rescueBot, error) {
	req, err := newRescueRequest(http.MethodGet, rc.URL, "/v1/rescue/bots", rc.Token, nil)
	if err != nil {
		return nil, err
	}
	resp, err := rescueHTTPClient(15 * time.Second).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("rescue bots: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var res struct {
		Bots []rescueBot `json:"bots"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&res); err != nil {
		return nil, fmt.Errorf("decode rescue bots: %w", err)
	}
	if res.Bots == nil {
		res.Bots = []rescueBot{}
	}
	return res.Bots, nil
}

func rescueBotsCommand(args []string, out io.Writer) error {
	if len(args) > 1 || len(args) == 1 && args[0] != "--json" {
		return errors.New("usage: glia rescue bots [--json]")
	}
	rc, err := loadRescueConfig()
	if errors.Is(err, os.ErrNotExist) {
		return errors.New("rescue is not connected; run glia rescue connect <url>")
	}
	if err != nil {
		return err
	}
	bots, err := listRescueBots(rc)
	if err != nil {
		return err
	}
	if len(args) == 1 {
		return json.NewEncoder(out).Encode(bots)
	}
	for _, b := range bots {
		state := ""
		if !b.Enabled {
			state = " (off)"
		}
		fmt.Fprintf(out, "%s\t%s%s\n", b.ID, b.Name, state)
	}
	return nil
}

func rescueStatusCommand(args []string, out io.Writer) error {
	if len(args) > 1 || len(args) == 1 && args[0] != "--json" {
		return errors.New("usage: glia rescue status [--json]")
	}
	asJSON := len(args) == 1
	rc, err := loadRescueConfig()
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	connected := err == nil
	if asJSON {
		return json.NewEncoder(out).Encode(struct {
			Connected bool   `json:"connected"`
			URL       string `json:"url"`
		}{connected, rc.URL})
	}
	if !connected {
		fmt.Fprintln(out, "rescue: not connected")
		return nil
	}
	fmt.Fprintf(out, "rescue: connected to %s\n", rc.URL)
	return nil
}
