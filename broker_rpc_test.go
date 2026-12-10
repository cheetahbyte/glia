package main

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"net"
	"path/filepath"
	"testing"
	"time"
)

// rpcTestClient speaks `axon rpc` to a bridge the way axon's client does.
type rpcTestClient struct {
	t      *testing.T
	w      io.WriteCloser
	lines  chan map[string]json.RawMessage
	nextID int64
	done   chan error
}

func (c *rpcTestClient) next() map[string]json.RawMessage {
	c.t.Helper()
	select {
	case line, ok := <-c.lines:
		if !ok {
			c.t.Fatal("the bridge closed its output")
		}
		return line
	case <-time.After(10 * time.Second):
		c.t.Fatal("timed out waiting for the bridge")
		return nil
	}
}

// call sends one request and returns its result and error code, passing over
// notifications, which it collects in seen.
func (c *rpcTestClient) call(method string, seen *[]map[string]json.RawMessage) (result map[string]any, code string) {
	c.t.Helper()
	c.nextID++
	req, _ := json.Marshal(map[string]any{"id": c.nextID, "method": method, "params": map[string]any{}})
	if _, err := c.w.Write(append(req, '\n')); err != nil {
		c.t.Fatalf("write %s: %v", method, err)
	}
	for {
		line := c.next()
		var id int64
		if raw, ok := line["id"]; !ok || json.Unmarshal(raw, &id) != nil || id != c.nextID {
			if seen != nil {
				*seen = append(*seen, line)
			}
			continue
		}
		if raw, ok := line["error"]; ok {
			var e struct{ Code string }
			_ = json.Unmarshal(raw, &e)
			return nil, e.Code
		}
		_ = json.Unmarshal(line["result"], &result)
		return result, ""
	}
}

// notification waits for a notification of the given type.
func (c *rpcTestClient) notification(kind string) map[string]json.RawMessage {
	c.t.Helper()
	for {
		line := c.next()
		var got string
		if json.Unmarshal(line["type"], &got) == nil && got == kind {
			return line
		}
	}
}

func bridgeClient(t *testing.T, conn io.ReadWriter) *rpcTestClient {
	t.Helper()
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	c := &rpcTestClient{t: t, w: inW, lines: make(chan map[string]json.RawMessage, 64), done: make(chan error, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() {
		c.done <- brokerRPCBridge(ctx, conn, inR, outW)
		outW.Close()
	}()
	go func() {
		defer close(c.lines)
		sc := bufio.NewScanner(outR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var line map[string]json.RawMessage
			if json.Unmarshal(sc.Bytes(), &line) == nil {
				c.lines <- line
			}
		}
	}()
	return c
}

// bridgeToBroker starts a real broker over the fake axon and returns its
// socket and a bridge client connected to it.
func bridgeToBroker(t *testing.T) (sock string, connect func() *rpcTestClient) {
	t.Helper()
	broker, err := startControlBroker(fakeAxonLauncher(t, filepath.Join(t.TempDir(), "state")), "", nil)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	t.Cleanup(broker.Kill)
	sock = tempBrokerSocket(t)
	ln, err := listenBrokerSocket(sock)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go func() { _ = broker.Serve(ctx, ln) }()
	return sock, func() *rpcTestClient {
		conn, err := net.Dial("unix", sock)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		return bridgeClient(t, conn)
	}
}

// takeControlAs makes another client of the broker the driver, as Crumble's
// tunnel does for a bot.
func takeControlAs(t *testing.T, sock, driver string) *brokerTestClient {
	t.Helper()
	other := dialBrokerTestClient(t, sock)
	t.Cleanup(other.close)
	attached, err := other.call(brokerReq{Method: "attach", Role: "watch"})
	if err != nil || attached.Error != nil {
		t.Fatalf("attach: %v %+v", err, attached.Error)
	}
	var res brokerAttachResult
	_ = json.Unmarshal(attached.Result, &res)
	if r, err := other.call(brokerReq{Method: "take_control", Driver: driver, ExpectedEpoch: res.Epoch}); err != nil || r.Error != nil {
		t.Fatalf("take_control as %s: %v %+v", driver, err, r.Error)
	}
	return other
}

func TestBridgeHelloAnswersLikeAxonAndDrives(t *testing.T) {
	_, connect := bridgeToBroker(t)
	c := connect()

	hello, code := c.call("hello", nil)
	if code != "" || hello["version"] != float64(1) || hello["driver"] != "user" {
		t.Fatalf("hello = %v, error %q: want version 1 and driver user", hello, code)
	}
	if state, _ := hello["state"].(map[string]any); state["session_id"] != "fake-sess-1" {
		t.Fatalf("hello state = %v, want axon's state", hello["state"])
	}
	if res, code := c.call("prompt", nil); code != "" || res["method"] != "prompt" {
		t.Fatalf("prompt after hello = %v, error %q: the bridge did not hold the lease", res, code)
	}
}

func TestBridgePreservesAxonErrorReason(t *testing.T) {
	for _, tc := range []struct {
		name   string
		method string
		reason string
	}{
		{"with reason", "answer", "dismissed"},
		{"without reason", "dismiss", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, connect := bridgeToBroker(t)
			c := connect()
			if _, code := c.call("hello", nil); code != "" {
				t.Fatalf("hello: %q", code)
			}
			c.nextID++
			req, _ := json.Marshal(map[string]any{
				"id": c.nextID, "method": tc.method,
				"params": map[string]any{"question_id": "q1", "text": "Try again"},
			})
			if _, err := c.w.Write(append(req, '\n')); err != nil {
				t.Fatal(err)
			}
			line := c.next()
			var id int64
			if err := json.Unmarshal(line["id"], &id); err != nil || id != c.nextID {
				t.Fatalf("response id = %s, want %d", line["id"], c.nextID)
			}
			var rpcErr map[string]any
			if err := json.Unmarshal(line["error"], &rpcErr); err != nil {
				t.Fatalf("decode error: %v", err)
			}
			if rpcErr["code"] != "stale_question" || rpcErr["message"] != "The question is already resolved." {
				t.Fatalf("error = %v, want original code and message", rpcErr)
			}
			if tc.reason != "" {
				if rpcErr["reason"] != tc.reason {
					t.Fatalf("error = %v, want reason %q", rpcErr, tc.reason)
				}
			} else if _, present := rpcErr["reason"]; present {
				t.Fatalf("error = %v, want no reason key", rpcErr)
			}
		})
	}
}

func TestBridgeDeliversAxonEventsUnwrapped(t *testing.T) {
	_, connect := bridgeToBroker(t)
	c := connect()
	c.call("hello", nil)

	var seen []map[string]json.RawMessage
	if _, code := c.call("emit_event", &seen); code != "" {
		t.Fatalf("emit_event: %q", code)
	}
	if len(seen) == 0 {
		seen = append(seen, c.notification("operation_started"))
	}
	var kind string
	_ = json.Unmarshal(seen[0]["type"], &kind)
	if _, wrapped := seen[0]["frame"]; kind != "operation_started" || wrapped {
		t.Fatalf("event = %v: want axon's own operation_started line", seen[0])
	}
}

func TestBridgeFollowsControlToABotAndBack(t *testing.T) {
	sock, connect := bridgeToBroker(t)
	c := connect()
	c.call("hello", nil)

	takeControlAs(t, sock, "bot")
	var driver string
	_ = json.Unmarshal(c.notification("control_changed")["driver"], &driver)
	if driver != "bot" {
		t.Fatalf("control_changed driver = %q, want bot", driver)
	}
	if _, code := c.call("prompt", nil); code != "not_driver" {
		t.Fatalf("prompt while a bot drives: error %q, want not_driver", code)
	}
	if res, code := c.call("state", nil); code != "" || res["session_id"] != "fake-sess-1" {
		t.Fatalf("state while watching = %v, error %q: reading must still work", res, code)
	}

	if res, code := c.call("take_control", nil); code != "" || res["driver"] != "user" {
		t.Fatalf("take_control = %v, error %q", res, code)
	}
	if res, code := c.call("prompt", nil); code != "" || res["method"] != "prompt" {
		t.Fatalf("prompt after take_control = %v, error %q", res, code)
	}
}

func TestBridgeHelloWhileABotDrivesOnlyWatches(t *testing.T) {
	sock, connect := bridgeToBroker(t)
	takeControlAs(t, sock, "bot")

	c := connect()
	hello, code := c.call("hello", nil)
	if code != "" || hello["driver"] != "bot" {
		t.Fatalf("hello = %v, error %q: want driver bot", hello, code)
	}
	if _, code := c.call("prompt", nil); code != "not_driver" {
		t.Fatalf("prompt: error %q, want not_driver", code)
	}
}

func TestBridgeShutdownLeavesTheSessionRunning(t *testing.T) {
	sock, connect := bridgeToBroker(t)
	c := connect()
	c.call("hello", nil)
	if _, code := c.call("shutdown", nil); code != "" {
		t.Fatalf("shutdown: %q", code)
	}
	select {
	case err := <-c.done:
		if err != nil {
			t.Fatalf("bridge ended with %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the bridge did not end after shutdown")
	}
	other := dialBrokerTestClient(t, sock)
	defer other.close()
	if r, err := other.call(brokerReq{Method: "state"}); err != nil || r.Error != nil {
		t.Fatalf("axon is gone after a client's shutdown: %v %+v", err, r.Error)
	}
}

// A broker that refuses the first take_control with a newer epoch: the
// bridge must report the conflict and use that epoch on the next try.
func TestBridgeTakeControlRecoversFromAStaleEpoch(t *testing.T) {
	client, broker := net.Pipe()
	t.Cleanup(func() { client.Close(); broker.Close() })
	expected := make(chan uint64, 2)
	go func() {
		sc := bufio.NewScanner(broker)
		tries := 0
		for sc.Scan() {
			var req brokerReq
			if json.Unmarshal(sc.Bytes(), &req) != nil {
				return
			}
			resp := brokerResp{ID: req.ID}
			switch req.Method {
			case "attach":
				resp.Result = json.RawMessage(`{"driver":"bot","epoch":3,"state":{}}`)
			case "take_control":
				expected <- req.ExpectedEpoch
				if tries++; tries == 1 {
					resp.Error = &brokerErr{Code: "epoch_conflict", Message: "stale", Driver: "bot", Epoch: 7}
				} else {
					resp.Result = json.RawMessage(`{"driver":"user","epoch":8}`)
				}
			}
			data, _ := json.Marshal(resp)
			if _, err := broker.Write(append(data, '\n')); err != nil {
				return
			}
		}
	}()

	c := bridgeClient(t, client)
	c.call("hello", nil)
	if _, code := c.call("take_control", nil); code != "epoch_conflict" {
		t.Fatalf("first take_control: error %q, want epoch_conflict", code)
	}
	if res, code := c.call("take_control", nil); code != "" || res["driver"] != "user" {
		t.Fatalf("second take_control = %v, error %q", res, code)
	}
	if first, second := <-expected, <-expected; first != 3 || second != 7 {
		t.Fatalf("expected epochs sent = %d then %d, want 3 then 7", first, second)
	}
}
