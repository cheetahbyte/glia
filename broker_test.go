package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

type brokerTestClient struct {
	conn    net.Conn
	mu      sync.Mutex
	nextID  int64
	replies map[int64]chan brokerResp
	events  chan brokerResp
	closed  chan struct{}
}

func dialBrokerTestClient(t *testing.T, sock string) *brokerTestClient {
	t.Helper()
	conn, err := net.Dial("unix", sock)
	if err != nil {
		t.Fatalf("dial %s: %v", sock, err)
	}
	c := &brokerTestClient{
		conn:    conn,
		replies: make(map[int64]chan brokerResp),
		events:  make(chan brokerResp, 256),
		closed:  make(chan struct{}),
	}
	go func() {
		defer close(c.closed)
		sc := bufio.NewScanner(conn)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var resp brokerResp
			if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
				continue
			}
			if resp.ID != 0 {
				c.mu.Lock()
				ch, ok := c.replies[resp.ID]
				if ok {
					delete(c.replies, resp.ID)
				}
				c.mu.Unlock()
				if ok {
					ch <- resp
					continue
				}
			}
			select {
			case c.events <- resp:
			default:
			}
		}
		c.mu.Lock()
		for id, ch := range c.replies {
			close(ch)
			delete(c.replies, id)
		}
		c.mu.Unlock()
	}()
	return c
}

func (c *brokerTestClient) call(req brokerReq) (brokerResp, error) {
	c.mu.Lock()
	c.nextID++
	req.ID = c.nextID
	ch := make(chan brokerResp, 1)
	c.replies[req.ID] = ch
	data, _ := json.Marshal(req)
	_, err := c.conn.Write(append(data, '\n'))
	if err != nil {
		delete(c.replies, req.ID)
	}
	c.mu.Unlock()
	if err != nil {
		return brokerResp{}, fmt.Errorf("sandbox_lost: %w", err)
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return brokerResp{}, errors.New("sandbox_lost: connection closed")
		}
		return r, nil
	case <-time.After(10 * time.Second):
		return brokerResp{}, fmt.Errorf("timeout waiting for reply to %s", req.Method)
	}
}

func (c *brokerTestClient) close() {
	_ = c.conn.Close()
}

func tempBrokerSocket(t *testing.T) string {
	t.Helper()
	sockDir, err := os.MkdirTemp("/tmp", "glia-broker-*")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	return filepath.Join(sockDir, "control.sock")
}

func buildRealAxon(t *testing.T) string {
	t.Helper()
	axonRepo := "/Users/leonhardbreuer/Developer/axon"
	if info, err := os.Stat(axonRepo); err != nil || !info.IsDir() {
		t.Skipf("real axon repo not found at %s", axonRepo)
	}
	bin := filepath.Join(t.TempDir(), "axon")
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/axon")
	cmd.Dir = axonRepo
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build axon: %v\n%s", err, string(out))
	}
	return bin
}

func fakeAxonLauncher(t *testing.T, stateFile string) string {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	bin := filepath.Join(dir, "axon")
	script := fmt.Sprintf("#!/bin/sh\nexport GLIA_BROKER_TEST_AXON=1\nexport GLIA_BROKER_TEST_STATE=%s\nexec %s -test.run=^TestHelperBrokerAxonProcess$ -- \"$@\"\n",
		quote(stateFile), quote(exe))
	if err := os.WriteFile(bin, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	return bin
}

func TestHelperBrokerAxonProcess(t *testing.T) {
	if os.Getenv("GLIA_BROKER_TEST_AXON") != "1" {
		return
	}
	args := os.Args
	for len(args) > 0 && args[0] != "--" {
		args = args[1:]
	}
	if len(args) < 2 || args[1] != "rpc" {
		os.Exit(2)
	}

	stateFile := os.Getenv("GLIA_BROKER_TEST_STATE")
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
	var lastID int64
	for sc.Scan() {
		var req struct {
			ID     int64           `json:"id"`
			Method string          `json:"method"`
			Params json.RawMessage `json:"params"`
		}
		if err := json.Unmarshal(sc.Bytes(), &req); err != nil {
			os.Exit(3)
		}
		if req.ID <= lastID {
			resp, _ := json.Marshal(map[string]any{
				"id": req.ID,
				"error": map[string]any{
					"code":    "invalid_request",
					"message": fmt.Sprintf("non-increasing request id %d after %d", req.ID, lastID),
				},
			})
			fmt.Println(string(resp))
			continue
		}
		lastID = req.ID

		switch req.Method {
		case "hello":
			if stateFile != "" {
				_ = os.WriteFile(stateFile+".hello", req.Params, 0o600)
			}
			resp, _ := json.Marshal(map[string]any{
				"id": req.ID,
				"result": map[string]any{
					"version": 1,
					"state": map[string]any{
						"session_id": "fake-sess-1",
						"running":    false,
					},
					"warnings": []string{},
				},
			})
			fmt.Println(string(resp))

		case "state":
			resp, _ := json.Marshal(map[string]any{
				"id": req.ID,
				"result": map[string]any{
					"session_id": "fake-sess-1",
					"running":    false,
				},
			})
			fmt.Println(string(resp))

		case "models", "tool_result", "history_page":
			resp, _ := json.Marshal(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"method": req.Method},
			})
			fmt.Println(string(resp))

		case "emit_event":
			// Notify first, then reply.
			ev, _ := json.Marshal(map[string]any{
				"type":   "operation_started",
				"marker": string(req.Params),
			})
			fmt.Println(string(ev))
			resp, _ := json.Marshal(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"emitted": true},
			})
			fmt.Println(string(resp))

		case "finish_op":
			ev, _ := json.Marshal(map[string]any{"type": "operation_finished", "operation_id": "op1", "outcome": "completed"})
			fmt.Println(string(ev))
			resp, _ := json.Marshal(map[string]any{"id": req.ID, "result": map[string]any{}})
			fmt.Println(string(resp))

		case "hang_and_die":
			if stateFile != "" {
				_ = os.WriteFile(stateFile+".hanging", []byte("1"), 0o600)
			}
			// Simulate sudden crash mid-RPC without replying.
			time.Sleep(80 * time.Millisecond)
			os.Exit(1)

		case "shutdown":
			resp, _ := json.Marshal(map[string]any{
				"id":     req.ID,
				"result": map[string]any{},
			})
			fmt.Println(string(resp))
			os.Exit(0)

		default:
			resp, _ := json.Marshal(map[string]any{
				"id":     req.ID,
				"result": map[string]any{"ok": true, "method": req.Method},
			})
			fmt.Println(string(resp))
		}
	}
	os.Exit(0)
}

// Acceptance Test 5:
// Delegate, Watch, and Take control during a long-running command.
// The command's PID and output stay continuous, it runs exactly once,
// only one driver can submit at any moment, and of two racing takeovers,
// exactly one wins.
func TestAcceptance5_LiveControlTransferDuringRunningCommand(t *testing.T) {
	axonBin := buildRealAxon(t)
	tmp := t.TempDir()
	storageDir := filepath.Join(tmp, "storage")
	workDir := filepath.Join(tmp, "work")
	if err := os.MkdirAll(storageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	pidLog := filepath.Join(workDir, "runs.log")
	gateFile := filepath.Join(workDir, "release")
	longCmd := fmt.Sprintf(
		`echo "START $$" >> %s; while [ ! -f %s ]; do sleep 0.05; done; echo "END $$" >> %s; echo "PID=$$ DONE"`,
		pidLog, gateFile, pidLog,
	)

	helloParams, _ := json.Marshal(map[string]any{
		"version": 1,
		"config": map[string]any{
			"storage_dir": storageDir,
			"scripted_model": map[string]any{
				"replies": []any{
					map[string]any{
						"blocks": []any{
							map[string]any{
								"type":    "tool_call",
								"call_id": "call-long-1",
								"name":    "bash",
								"args":    map[string]any{"command": longCmd},
							},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Command finished cleanly."},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Follow-up from user after taking control."},
						},
					},
				},
			},
		},
	})

	broker, err := startControlBroker(axonBin, workDir, helloParams)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	defer broker.Kill()

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	// 1. User attaches as initial driver (epoch 1) and starts a prompt that runs a long bash command.
	user := dialBrokerTestClient(t, sock)
	defer user.close()
	attachRes, err := user.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1})
	if err != nil || attachRes.Error != nil {
		t.Fatalf("user attach: err=%v resp=%+v", err, attachRes.Error)
	}

	promptParams, _ := json.Marshal(map[string]any{"text": "Run the long build."})
	pRes, err := user.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams})
	if err != nil || pRes.Error != nil {
		t.Fatalf("user prompt: err=%v resp=%+v", err, pRes.Error)
	}

	// Wait until the bash command has actually started in the sandbox (START <pid> written).
	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(pidLog)
		if err == nil && strings.Contains(string(b), "START ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("long command never started")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 2. Laptop closes (user disconnects) while command is running.
	user.close()

	// 3. Crumble bot connects and runs Delegate (take_control -> bot, expected_epoch 1 -> 2).
	bot := dialBrokerTestClient(t, sock)
	defer bot.close()
	delRes, err := bot.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 1})
	if err != nil || delRes.Error != nil {
		t.Fatalf("bot delegate: err=%v resp=%+v", err, delRes.Error)
	}

	// 4. User reopens Axon and connects to Watch (read-only).
	userWatch := dialBrokerTestClient(t, sock)
	defer userWatch.close()
	wRes, err := userWatch.call(brokerReq{Method: "attach", Role: "watch"})
	if err != nil || wRes.Error != nil {
		t.Fatalf("user watch attach: err=%v resp=%+v", err, wRes.Error)
	}
	if !strings.Contains(string(wRes.Result), `"running":true`) || !strings.Contains(string(wRes.Result), `"call-long-1"`) {
		t.Fatalf("watcher state did not show live running call: %s", string(wRes.Result))
	}

	// Watcher MUST NOT be able to submit a prompt while bot is driving.
	forbidRes, err := userWatch.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams})
	if err != nil || forbidRes.Error == nil || forbidRes.Error.Code != "not_driver" {
		t.Fatalf("expected not_driver for watcher prompt, got err=%v res=%+v", err, forbidRes)
	}

	// 5. Two racing takeovers (userWatch vs userTab2) both attempt Take control from epoch 2 -> 3.
	userTab2 := dialBrokerTestClient(t, sock)
	defer userTab2.close()

	var wg sync.WaitGroup
	results := make([]brokerResp, 2)
	clients := []*brokerTestClient{userWatch, userTab2}
	start := make(chan struct{})
	for i := range 2 {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			r, _ := clients[idx].call(brokerReq{Method: "take_control", Driver: "user", ExpectedEpoch: 2})
			results[idx] = r
		}(i)
	}
	close(start)
	wg.Wait()

	wins, conflicts := 0, 0
	var winner *brokerTestClient
	for i, r := range results {
		if r.Error == nil {
			wins++
			winner = clients[i]
		} else if r.Error.Code == "epoch_conflict" {
			conflicts++
			if r.Error.Driver != "user" || r.Error.Epoch != 3 {
				t.Fatalf("epoch_conflict should carry current driver=user epoch=3, got %+v", r.Error)
			}
		} else {
			t.Fatalf("unexpected takeover error: %+v", r.Error)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("racing takeovers: expected 1 win and 1 conflict, got wins=%d conflicts=%d", wins, conflicts)
	}

	// Bot (stale epoch 2) MUST now be fenced out.
	staleRes, err := bot.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams})
	if err != nil || staleRes.Error == nil || staleRes.Error.Code != "not_driver" {
		t.Fatalf("expected bot to be fenced out with not_driver, got err=%v res=%+v", err, staleRes)
	}

	// 6. Release the long-running command and wait for operation_finished on the live stream.
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}

	gotToolEnd := false
	gotOpFinished := false
	timeout := time.After(5 * time.Second)
	for !(gotToolEnd && gotOpFinished) {
		select {
		case ev := <-winner.events:
			s := string(ev.Frame)
			if strings.Contains(s, `"kind":"tool_end"`) && strings.Contains(s, `"call-long-1"`) {
				gotToolEnd = true
			}
			if strings.Contains(s, `"type":"operation_finished"`) && strings.Contains(s, `"outcome":"completed"`) {
				gotOpFinished = true
			}
		case <-timeout:
			t.Fatalf("timed out waiting for tool_end (%v) and operation_finished (%v)", gotToolEnd, gotOpFinished)
		}
	}

	// 7. Verify the command ran EXACTLY ONCE with the EXACT SAME PID from start to finish.
	rawLog, err := os.ReadFile(pidLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected exactly 2 lines (1 START, 1 END), got %d:\n%s", len(lines), string(rawLog))
	}
	startPID := strings.TrimPrefix(lines[0], "START ")
	endPID := strings.TrimPrefix(lines[1], "END ")
	if startPID == "" || startPID != endPID {
		t.Fatalf("PID changed or missing: start=%q end=%q", startPID, endPID)
	}

	// 8. Winning user (epoch 3) can now submit the next prompt on the same continuous session.
	nextParams, _ := json.Marshal(map[string]any{"text": "Continue from here."})
	nextRes, err := winner.call(brokerReq{Method: "prompt", Epoch: 3, Params: nextParams})
	if err != nil || nextRes.Error != nil {
		t.Fatalf("winner prompt at epoch 3 failed: err=%v res=%+v", err, nextRes.Error)
	}
}

// Acceptance Test 6:
// Losing the sandbox mid-command returns sandbox_lost to the driver, never a local retry.
func TestAcceptance6_SandboxLossMidCommandReturnsErrorNoRetry(t *testing.T) {
	axonBin := buildRealAxon(t)
	tmp := t.TempDir()
	storageDir := filepath.Join(tmp, "storage")
	workDir := filepath.Join(tmp, "work")
	if err := os.MkdirAll(storageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	marker := filepath.Join(workDir, "started")
	helloParams, _ := json.Marshal(map[string]any{
		"version": 1,
		"config": map[string]any{
			"storage_dir": storageDir,
			"scripted_model": map[string]any{
				"replies": []any{
					map[string]any{
						"blocks": []any{
							map[string]any{
								"type":    "tool_call",
								"call_id": "call-loss-1",
								"name":    "bash",
								"args":    map[string]any{"command": fmt.Sprintf("echo 1 >> %s; sleep 30", marker)},
							},
						},
					},
				},
			},
		},
	})

	broker, err := startControlBroker(axonBin, workDir, helloParams)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	driver := dialBrokerTestClient(t, sock)
	defer driver.close()
	attachRes, err := driver.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1})
	if err != nil || attachRes.Error != nil {
		t.Fatalf("driver attach: err=%v resp=%+v", err, attachRes.Error)
	}

	promptParams, _ := json.Marshal(map[string]any{"text": "Run slow job."})
	pRes, err := driver.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams})
	if err != nil || pRes.Error != nil {
		t.Fatalf("driver prompt: err=%v resp=%+v", err, pRes.Error)
	}

	// Wait until command starts in the sandbox.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("command never started")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Simulate sudden sandbox destruction mid-command.
	broker.Kill()

	select {
	case <-driver.closed:
	case <-time.After(3 * time.Second):
		t.Fatalf("driver connection did not close on sandbox loss")
	}

	_, err = driver.call(brokerReq{Method: "state"})
	if err == nil || !strings.Contains(err.Error(), "sandbox_lost") {
		t.Fatalf("expected sandbox_lost error after sandbox kill, got: %v", err)
	}

	// Verify command was never retried (marker has exactly 1 line).
	raw, _ := os.ReadFile(marker)
	if count := len(strings.Split(strings.TrimSpace(string(raw)), "\n")); count != 1 {
		t.Fatalf("expected command to run once without retry, got %d lines", count)
	}
}

func TestBrokerReclaimAfterDisconnect(t *testing.T) {
	axonBin := buildRealAxon(t)
	tmp := t.TempDir()
	storageDir := filepath.Join(tmp, "storage")
	workDir := filepath.Join(tmp, "work")
	if err := os.MkdirAll(storageDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(workDir, 0o700); err != nil {
		t.Fatal(err)
	}

	pidLog := filepath.Join(workDir, "runs.log")
	gateFile := filepath.Join(workDir, "release")
	longCmd := fmt.Sprintf(
		`echo "START $$" >> %s; while [ ! -f %s ]; do sleep 0.05; done; echo "END $$" >> %s`,
		pidLog, gateFile, pidLog,
	)

	helloParams, _ := json.Marshal(map[string]any{
		"version": 1,
		"config": map[string]any{
			"storage_dir": storageDir,
			"scripted_model": map[string]any{
				"replies": []any{
					map[string]any{
						"blocks": []any{
							map[string]any{
								"type":    "tool_call",
								"call_id": "call-reclaim-1",
								"name":    "bash",
								"args":    map[string]any{"command": longCmd},
							},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Done after reclaim."},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Continued at same epoch."},
						},
					},
				},
			},
		},
	})

	broker, err := startControlBroker(axonBin, workDir, helloParams)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	defer broker.Kill()

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	// 1. User attaches as driver (epoch 1) and starts a long command.
	user1 := dialBrokerTestClient(t, sock)
	res, err := user1.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1})
	if err != nil || res.Error != nil {
		t.Fatalf("initial attach: err=%v resp=%+v", err, res.Error)
	}
	promptParams, _ := json.Marshal(map[string]any{"text": "Start job."})
	if r, err := user1.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams}); err != nil || r.Error != nil {
		t.Fatalf("initial prompt: err=%v resp=%+v", err, r.Error)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(pidLog)
		if err == nil && strings.Contains(string(b), "START ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("command never started")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 2. Driver disconnects mid-command.
	user1.close()

	// Wait until broker clears driverConnID so reclaim tests the post-disconnect state.
	waitDisconnect := time.Now().Add(2 * time.Second)
	for {
		broker.mu.Lock()
		cid := broker.driverConnID
		broker.mu.Unlock()
		if cid == "" {
			break
		}
		if time.Now().After(waitDisconnect) {
			t.Fatalf("driverConnID was not cleared after disconnect")
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 3. Wrong driver or wrong expected_epoch must NOT reclaim the driver seat.
	intruder := dialBrokerTestClient(t, sock)
	defer intruder.close()
	_, _ = intruder.call(brokerReq{Method: "attach", Role: "driver", Driver: "bot", ExpectedEpoch: 1})
	if r, err := intruder.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
		t.Fatalf("wrong driver attach must not claim driver lease, got err=%v res=%+v", err, r)
	}
	_, _ = intruder.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 99})
	if r, err := intruder.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
		t.Fatalf("wrong epoch attach must not claim driver lease, got err=%v res=%+v", err, r)
	}

	// 4. Original driver reconnects with attach(role="driver", expected_epoch=1) and reclaims without bumping epoch.
	user2 := dialBrokerTestClient(t, sock)
	defer user2.close()
	reclaimRes, err := user2.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1})
	if err != nil || reclaimRes.Error != nil {
		t.Fatalf("reclaim attach: err=%v resp=%+v", err, reclaimRes.Error)
	}
	var attachOut struct {
		Driver string `json:"driver"`
		Epoch  uint64 `json:"epoch"`
		State  struct {
			Running bool `json:"running"`
		} `json:"state"`
	}
	if err := json.Unmarshal(reclaimRes.Result, &attachOut); err != nil {
		t.Fatalf("decode reclaim attach result: %v (%s)", err, string(reclaimRes.Result))
	}
	if attachOut.Driver != "user" || attachOut.Epoch != 1 || !attachOut.State.Running {
		t.Fatalf("unexpected reclaim state: %+v", attachOut)
	}

	// While user2 holds driverConnID, another user attach cannot hijack driverConnID.
	_, _ = intruder.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1})
	if r, err := intruder.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
		t.Fatalf("second connection must not steal active driverConnID, got err=%v res=%+v", err, r)
	}

	// 5. Release gate, observe completion on reclaimed stream, verify single PID, and continue at epoch 1.
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}
	gotFinished := false
	timeout := time.After(5 * time.Second)
	for !gotFinished {
		select {
		case ev := <-user2.events:
			if strings.Contains(string(ev.Frame), `"type":"operation_finished"`) {
				gotFinished = true
			}
		case <-timeout:
			t.Fatalf("timed out waiting for operation_finished after reclaim")
		}
	}

	rawLog, err := os.ReadFile(pidLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 PID lines, got %d:\n%s", len(lines), string(rawLog))
	}
	if strings.TrimPrefix(lines[0], "START ") != strings.TrimPrefix(lines[1], "END ") {
		t.Fatalf("PID changed across reclaim: %q", string(rawLog))
	}

	nextParams, _ := json.Marshal(map[string]any{"text": "Resume after completion."})
	nextRes, err := user2.call(brokerReq{Method: "prompt", Epoch: 1, Params: nextParams})
	if err != nil || nextRes.Error != nil {
		t.Fatalf("resumed driver prompt at epoch 1 failed: err=%v res=%+v", err, nextRes.Error)
	}
}

func TestBrokerFakeAxonLeaseFencingAndBroadcasts(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)

	broker, err := startControlBroker(fakeAxon, "", nil)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	defer broker.Kill()

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	// Verify 0600 socket permissions.
	info, err := os.Stat(sock)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o600 {
		t.Fatalf("socket mode = %o, want 0600", info.Mode().Perm())
	}

	driver := dialBrokerTestClient(t, sock)
	defer driver.close()
	watcher := dialBrokerTestClient(t, sock)
	defer watcher.close()

	if r, err := driver.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("driver attach: err=%v res=%+v", err, r.Error)
	}
	if r, err := watcher.call(brokerReq{Method: "attach", Role: "watch"}); err != nil || r.Error != nil {
		t.Fatalf("watcher attach: err=%v res=%+v", err, r.Error)
	}

	// Read-only RPCs succeed for watchers.
	for _, m := range []string{"state", "models", "tool_result", "history_page"} {
		r, err := watcher.call(brokerReq{Method: m})
		if err != nil || r.Error != nil {
			t.Fatalf("watcher read-only %q failed: err=%v res=%+v", m, err, r.Error)
		}
	}

	// Client calling hello directly is rejected.
	if r, err := watcher.call(brokerReq{Method: "hello"}); err != nil || r.Error == nil || r.Error.Code != "invalid_request" {
		t.Fatalf("expected invalid_request for client hello, got err=%v res=%+v", err, r)
	}

	// Every mutating RPC is rejected with not_driver when sent by watcher or with wrong epoch.
	mutating := []string{
		"prompt", "steer", "follow_up", "abort", "answer", "dismiss", "back",
		"set_model", "set_thinking", "set_read_only", "compact", "continue", "shutdown",
	}
	for _, m := range mutating {
		r, err := watcher.call(brokerReq{Method: m, Epoch: 1})
		if err != nil || r.Error == nil || r.Error.Code != "not_driver" || r.Error.Driver != "user" || r.Error.Epoch != 1 {
			t.Fatalf("watcher mutating %q: expected not_driver(user, 1), got err=%v res=%+v", m, err, r)
		}
		r2, err := driver.call(brokerReq{Method: m, Epoch: 2})
		if err != nil || r2.Error == nil || r2.Error.Code != "not_driver" {
			t.Fatalf("wrong-epoch mutating %q: expected not_driver, got err=%v res=%+v", m, err, r2)
		}
	}

	// Invalid take_control driver rejected.
	if r, err := watcher.call(brokerReq{Method: "take_control", Driver: "nobody", ExpectedEpoch: 1}); err != nil || r.Error == nil || r.Error.Code != "invalid_driver" {
		t.Fatalf("expected invalid_driver, got err=%v res=%+v", err, r)
	}

	// Concurrent read-only calls test strictly monotonic axon request IDs under writeMu.
	var wg sync.WaitGroup
	for i := range 10 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			c := dialBrokerTestClient(t, sock)
			defer c.close()
			r, err := c.call(brokerReq{Method: "attach", Role: "watch"})
			if err != nil || r.Error != nil {
				t.Errorf("concurrent attach %d failed: err=%v res=%+v", i, err, r.Error)
			}
		}(i)
	}
	wg.Wait()

	// Ordered broadcasts: take_control (1 -> 2), emit_event, take_control (2 -> 3).
	if r, err := watcher.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("take_control 1->2: err=%v res=%+v", err, r.Error)
	}
	if r, err := watcher.call(brokerReq{Method: "emit_event", Epoch: 2, Params: json.RawMessage(`{"n":1}`)}); err != nil || r.Error != nil {
		t.Fatalf("emit_event: err=%v res=%+v", err, r.Error)
	}
	if r, err := driver.call(brokerReq{Method: "take_control", Driver: "user", ExpectedEpoch: 2}); err != nil || r.Error != nil {
		t.Fatalf("take_control 2->3: err=%v res=%+v", err, r.Error)
	}

	var gotTypes []string
	deadline := time.After(3 * time.Second)
	for len(gotTypes) < 3 {
		select {
		case ev := <-watcher.events:
			switch ev.Type {
			case "control_changed":
				gotTypes = append(gotTypes, fmt.Sprintf("control:%s:%d", ev.Driver, ev.Epoch))
			case "axon_event":
				gotTypes = append(gotTypes, "axon_event")
			}
		case <-deadline:
			t.Fatalf("timed out waiting for ordered broadcasts, got %v", gotTypes)
		}
	}
	want := []string{"control:bot:2", "axon_event", "control:user:3"}
	for i := range want {
		if gotTypes[i] != want[i] {
			t.Fatalf("broadcast order mismatch: got %v, want %v", gotTypes, want)
		}
	}

	// In-flight RPC returns explicit sandbox_lost error when axon rpc dies mid-call.
	r, err := driver.call(brokerReq{Method: "hang_and_die", Epoch: 3})
	if err != nil {
		// If the socket closed before reply drained, still must mention sandbox_lost.
		if !strings.Contains(err.Error(), "sandbox_lost") {
			t.Fatalf("expected sandbox_lost on mid-call crash, got %v", err)
		}
	} else if r.Error == nil || r.Error.Code != "sandbox_lost" {
		t.Fatalf("expected sandbox_lost error response on mid-call crash, got %+v", r)
	}

	select {
	case <-watcher.closed:
	case <-time.After(3 * time.Second):
		t.Fatalf("watcher connection did not close after axon rpc exited")
	}
}

func TestBrokerCLIServeConnectAndSignals(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)
	sock := tempBrokerSocket(t)
	workDir := t.TempDir()

	helloFile := filepath.Join(t.TempDir(), "hello.json")
	customHello := `{"version":1,"config":{"custom_tag":"glia-test"}}`
	if err := os.WriteFile(helloFile, []byte(customHello), 0o600); err != nil {
		t.Fatal(err)
	}

	// Build glia binary to test `glia broker serve` + `glia broker connect` end-to-end with SIGTERM.
	gliaBin := filepath.Join(t.TempDir(), "glia")
	build := exec.Command("go", "build", "-o", gliaBin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build glia: %v\n%s", err, string(out))
	}

	srvCmd := exec.Command(gliaBin, "broker", "serve",
		"--socket", sock,
		"--axon", fakeAxon,
		"--cwd", workDir,
		"--hello-file", helloFile,
	)
	var srvStderr bytes.Buffer
	srvCmd.Stderr = &srvStderr
	if err := srvCmd.Start(); err != nil {
		t.Fatalf("start glia broker serve: %v", err)
	}
	defer func() {
		if srvCmd.Process != nil {
			_ = srvCmd.Process.Kill()
			_, _ = srvCmd.Process.Wait()
		}
	}()

	// Wait for socket file to be ready.
	deadline := time.Now().Add(5 * time.Second)
	for {
		info, err := os.Stat(sock)
		if err == nil {
			if info.Mode().Perm() != 0o600 {
				t.Fatalf("socket mode = %o, want 0600", info.Mode().Perm())
			}
			c, derr := net.Dial("unix", sock)
			if derr == nil {
				_ = c.Close()
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("broker serve socket never became ready: %s", srvStderr.String())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Verify --hello-file contents reached fake axon rpc.
	gotHello, err := os.ReadFile(stateFile + ".hello")
	if err != nil {
		t.Fatalf("read recorded hello params: %v", err)
	}
	if !strings.Contains(string(gotHello), `"custom_tag":"glia-test"`) {
		t.Fatalf("hello params mismatch: %s", string(gotHello))
	}

	// Test `brokerConnect` helper directly via stdin/stdout piping.
	reqLine := `{"id":1,"method":"attach","role":"watch"}` + "\n"
	var outBuf bytes.Buffer
	if err := brokerConnect(context.Background(), sock, strings.NewReader(reqLine), &outBuf); err != nil {
		t.Fatalf("brokerConnect: %v", err)
	}
	if !strings.Contains(outBuf.String(), `"fake-sess-1"`) || !strings.Contains(outBuf.String(), `"epoch":1`) {
		t.Fatalf("unexpected brokerConnect output: %s", outBuf.String())
	}

	// Test `glia broker connect --socket <sock>` CLI subprocess piping.
	connCmd := exec.Command(gliaBin, "broker", "connect", "--socket", sock)
	connCmd.Stdin = strings.NewReader(`{"id":2,"method":"state"}` + "\n")
	connOut, err := connCmd.CombinedOutput()
	if err != nil {
		t.Fatalf("glia broker connect failed: %v\n%s", err, string(connOut))
	}
	if !strings.Contains(string(connOut), `"fake-sess-1"`) {
		t.Fatalf("unexpected glia broker connect output: %s", string(connOut))
	}

	// Verify SIGTERM shuts down `glia broker serve` cleanly and removes the socket.
	if err := srvCmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("signal SIGTERM: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- srvCmd.Wait()
	}()
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("glia broker serve did not exit cleanly on SIGTERM: %v\n%s", err, srvStderr.String())
		}
		srvCmd.Process = nil
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for glia broker serve shutdown on SIGTERM")
	}

	if _, err := os.Stat(sock); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected socket %s to be removed on shutdown, stat err=%v", sock, err)
	}
}

func TestBrokerConnectInteractiveExitsOnSandboxLoss(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)

	broker, err := startControlBroker(fakeAxon, "", nil)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}

	sock := tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() { _ = broker.Serve(ctx, ln) }()

	inR, inW := io.Pipe()
	t.Cleanup(func() {
		_ = inW.Close()
		_ = inR.Close()
	})
	outR, outW := io.Pipe()
	t.Cleanup(func() {
		_ = outR.Close()
		_ = outW.Close()
	})

	connDone := make(chan error, 1)
	go func() {
		connDone <- brokerConnect(ctx, sock, inR, outW)
		_ = outW.Close()
	}()

	// Send an attach request while keeping stdin open (interactive session).
	if _, err := io.WriteString(inW, `{"id":1,"method":"attach","role":"watch"}`+"\n"); err != nil {
		t.Fatal(err)
	}
	sc := bufio.NewScanner(outR)
	if !sc.Scan() {
		t.Fatalf("expected attach response, scan err=%v", sc.Err())
	}
	if !strings.Contains(sc.Text(), `"fake-sess-1"`) {
		t.Fatalf("unexpected attach line: %s", sc.Text())
	}

	// Killing the broker while stdin is still open must end brokerConnect without hanging on stdin.
	broker.Kill()

	select {
	case err := <-connDone:
		if err != nil {
			t.Fatalf("expected nil EOF exit from brokerConnect on socket close, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatalf("brokerConnect hung on open stdin after broker Kill")
	}
}

func TestBrokerCommandUsageErrors(t *testing.T) {
	if err := brokerCommand(nil); err == nil {
		t.Fatal("expected usage error for empty broker args")
	}
	if err := brokerCommand([]string{"unknown"}); err == nil {
		t.Fatal("expected usage error for unknown broker subcommand")
	}
	if err := brokerConnect(context.Background(), "", strings.NewReader(""), io.Discard); err == nil {
		t.Fatal("expected error for empty socket path in brokerConnect")
	}
}

func TestBrokerRpcScriptGeneration(t *testing.T) {
	tk := task{
		ID:   "task-broker-rpc-1",
		Repo: "/root/repo",
		Dir:  "/root/repo",
		Base: "deadbeef",
	}

	script := brokerRpcScript(tk)
	// Must be valid POSIX sh syntax.
	checkCmd := exec.Command("sh", "-n")
	checkCmd.Stdin = strings.NewReader(script)
	if out, err := checkCmd.CombinedOutput(); err != nil {
		t.Fatalf("brokerRpcScript has invalid shell syntax: %v\n%s\n%s", err, out, script)
	}

	// Must attach to an existing /root/glia/control.sock BEFORE any broker serve or axon invocation.
	attachIdx := strings.Index(script, `if [ -S "$sock" ]; then exec "$glia_bin" broker connect --rpc --socket "$sock"; fi`)
	serveIdx := strings.Index(script, "broker serve --socket")
	if attachIdx < 0 {
		t.Fatalf("brokerRpcScript missing existing-socket attach guard:\n%s", script)
	}
	if serveIdx < 0 {
		t.Fatalf("brokerRpcScript missing detached broker serve startup:\n%s", script)
	}
	if attachIdx > serveIdx {
		t.Fatalf("brokerRpcScript must attach to existing socket before starting broker serve (attach=%d serve=%d)", attachIdx, serveIdx)
	}

	for _, want := range []string{
		"sock='/root/glia/control.sock'",
		"--crumble-url \"$CRUMBLE_RESCUE_URL\"",
		"--control-token \"$CRUMBLE_RESCUE_CONTROL_TOKEN\"",
		"--task-id \"${GLIA_TASK_ID:-task-broker-rpc-1}\"",
		`nohup "$glia_bin" "$@"`,
	} {
		if !strings.Contains(script, want) {
			t.Fatalf("brokerRpcScript missing %q:\n%s", want, script)
		}
	}

	// Default directRpcScript must also auto-attach if /root/glia/control.sock exists,
	// while keeping direct `axon rpc` intact otherwise.
	direct := directRpcScript(tk)
	directCheck := exec.Command("sh", "-n")
	directCheck.Stdin = strings.NewReader(direct)
	if out, err := directCheck.CombinedOutput(); err != nil {
		t.Fatalf("directRpcScript has invalid shell syntax: %v\n%s\n%s", err, out, direct)
	}
	directAttachIdx := strings.Index(direct, "if [ -S '/root/glia/control.sock' ]; then")
	directAxonIdx := strings.Index(direct, remoteAxon+" rpc")
	if directAttachIdx < 0 || directAxonIdx < 0 || directAttachIdx > directAxonIdx {
		t.Fatalf("directRpcScript must check control.sock before direct axon rpc:\n%s", direct)
	}

	// Behavioral check: when control.sock already exists, brokerRpcScript invokes
	// `broker connect` and never starts `broker serve` or `axon`.
	sock := tempBrokerSocket(t)
	ln, err := net.Listen("unix", sock)
	if err != nil {
		t.Fatalf("listen %s: %v", sock, err)
	}
	defer ln.Close()

	tmpBin := t.TempDir()
	logFile := filepath.Join(tmpBin, "invocations.log")
	fakeGlia := filepath.Join(tmpBin, "glia")
	fakeGliaBody := "#!/bin/sh\necho \"$*\" >> " + quote(logFile) + "\nexit 0\n"
	if err := os.WriteFile(fakeGlia, []byte(fakeGliaBody), 0o755); err != nil {
		t.Fatal(err)
	}

	rewritten := strings.ReplaceAll(script, defaultBrokerSocket, sock)
	rewritten = strings.ReplaceAll(rewritten, remoteGlia, fakeGlia)
	runCmd := exec.Command("sh", "-c", rewritten)
	if out, err := runCmd.CombinedOutput(); err != nil {
		t.Fatalf("brokerRpcScript existing-socket execution failed: %v\n%s", err, out)
	}
	loggedBytes, err := os.ReadFile(logFile)
	if err != nil {
		t.Fatalf("read invocation log: %v", err)
	}
	logged := strings.TrimSpace(string(loggedBytes))
	wantLog := "broker connect --rpc --socket " + sock
	if logged != wantLog {
		t.Fatalf("existing-socket script invoked %q, want %q", logged, wantLog)
	}
}
