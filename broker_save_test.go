package main

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestBrokerSavesAfterEachFinishedOperation(t *testing.T) {
	dir := t.TempDir()
	saved := filepath.Join(dir, "saved")
	script := filepath.Join(dir, "save.sh")
	if err := os.WriteFile(script, []byte("echo saved >> "+quote(saved)+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	broker, err := startControlBroker(fakeAxonLauncher(t, filepath.Join(dir, "state")), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer broker.Kill()
	broker.startSaving(script)
	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	c := dialBrokerTestClient(t, sock)
	defer c.close()
	if r, err := c.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("attach: %v %+v", err, r.Error)
	}
	saves := func() int {
		data, _ := os.ReadFile(saved)
		return strings.Count(string(data), "saved")
	}

	if r, err := c.call(brokerReq{Method: "emit_event", Epoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("emit_event: %v %+v", err, r.Error)
	}
	time.Sleep(200 * time.Millisecond)
	if n := saves(); n != 0 {
		t.Fatalf("saved %d times after an event that finished nothing", n)
	}

	if r, err := c.call(brokerReq{Method: "finish_op", Epoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("finish_op: %v %+v", err, r.Error)
	}
	deadline := time.Now().Add(5 * time.Second)
	for saves() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("no save after a finished operation")
		}
		time.Sleep(20 * time.Millisecond)
	}
}
