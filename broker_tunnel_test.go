package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// A Crumble that refuses the first connection and drops the second: the
// broker must keep trying, and each tunnel it gets must work.
func TestBrokerKeepsTheTunnelToCrumbleOpen(t *testing.T) {
	oldMin, oldMax := tunnelRetryMin, tunnelRetryMax
	tunnelRetryMin, tunnelRetryMax = 10*time.Millisecond, 20*time.Millisecond
	defer func() { tunnelRetryMin, tunnelRetryMax = oldMin, oldMax }()

	broker, err := startControlBroker(fakeAxonLauncher(t, filepath.Join(t.TempDir(), "state")), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Kill()

	var attempts atomic.Int32
	served := make(chan string, 4)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		ws, err := upgradeTestWS(w, r)
		if err != nil {
			return
		}
		peer := newWSBrokerPeer(ws)
		resp, err := peer.call(brokerReq{Method: "attach", Role: "watch"})
		var attached brokerAttachResult
		if err == nil && resp.Error == nil {
			_ = json.Unmarshal(resp.Result, &attached)
		}
		served <- attached.Driver
		peer.close()
	}))
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go broker.maintainTunnel(ctx, srv.URL, "task-1", "acct_1.control")

	for i := 1; i <= 2; i++ {
		select {
		case driver := <-served:
			if driver != "user" {
				t.Fatalf("tunnel %d: attach through it returned driver %q, want user", i, driver)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("tunnel %d was never opened after %d attempts", i, attempts.Load())
		}
	}
	if broker.isClosed() {
		t.Fatal("the broker stopped over a tunnel it could not open")
	}
}
