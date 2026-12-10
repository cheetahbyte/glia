package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
)

// rpcBridge lets a client that speaks `axon rpc` version 1, such as axon's
// interface, use a control broker without knowing it. It attaches for the
// client, keeps the control epoch and stamps it on requests, and unwraps the
// broker's events. Three things show through, all additions to the protocol:
// the hello result names the driver, a control_changed notification reports a
// new one, and the request take_control makes this client the driver.
type rpcBridge struct {
	conn io.Writer
	out  io.Writer

	mu      sync.Mutex // guards the fields below and writes to conn
	nextID  int64
	pending map[int64]chan brokerResp
	epoch   uint64
	lost    bool

	outMu sync.Mutex
}

type rpcBridgeRequest struct {
	ID     *int64          `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params,omitempty"`
}

// brokerRPCBridge serves the client on in and out through the broker on conn
// until either side ends. The caller closes conn.
func brokerRPCBridge(ctx context.Context, conn io.ReadWriter, in io.Reader, out io.Writer) error {
	b := &rpcBridge{conn: conn, out: out, pending: make(map[int64]chan brokerResp)}
	brokerDone := make(chan error, 1)
	go func() { brokerDone <- b.readBroker(conn) }()
	clientDone := make(chan error, 1)
	go func() { clientDone <- b.readClient(in) }()
	select {
	case err := <-brokerDone:
		if err == nil {
			err = errors.New("sandbox_lost: the control broker closed the connection")
		}
		return err
	case err := <-clientDone:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (b *rpcBridge) readBroker(conn io.Reader) error {
	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 64*1024), brokerMaxFrameBytes)
	for sc.Scan() {
		var resp brokerResp
		if json.Unmarshal(sc.Bytes(), &resp) != nil {
			continue
		}
		if resp.ID != 0 {
			b.mu.Lock()
			ch := b.pending[resp.ID]
			delete(b.pending, resp.ID)
			b.mu.Unlock()
			if ch != nil {
				ch <- resp
			}
			continue
		}
		switch resp.Type {
		case "axon_event":
			b.writeClient(resp.Frame)
		case "control_changed":
			b.mu.Lock()
			b.epoch = resp.Epoch
			b.mu.Unlock()
			b.notifyControl(resp.Driver)
		}
	}
	b.mu.Lock()
	b.lost = true
	for id, ch := range b.pending {
		delete(b.pending, id)
		close(ch)
	}
	b.mu.Unlock()
	return sc.Err()
}

func (b *rpcBridge) readClient(in io.Reader) error {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), brokerMaxFrameBytes)
	for sc.Scan() {
		var req rpcBridgeRequest
		if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
			continue
		}
		id := *req.ID
		switch req.Method {
		case "hello":
			b.hello(id)
		case "take_control":
			b.takeControl(id)
		case "shutdown":
			// The session belongs to the broker and outlives this client.
			b.reply(id, json.RawMessage(`{}`), nil)
			return nil
		default:
			ch := b.send(brokerReq{Method: req.Method, Params: req.Params}, true)
			go func() { b.forward(id, ch) }()
		}
	}
	return sc.Err()
}

// send writes one request to the broker and returns where its reply
// arrives. The channel is closed without a reply when the broker is gone.
func (b *rpcBridge) send(req brokerReq, stamp bool) <-chan brokerResp {
	ch := make(chan brokerResp, 1)
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lost {
		close(ch)
		return ch
	}
	b.nextID++
	req.ID = b.nextID
	if stamp {
		req.Epoch = b.epoch
	}
	data, _ := json.Marshal(req)
	if _, err := b.conn.Write(append(data, '\n')); err != nil {
		close(ch)
		return ch
	}
	b.pending[req.ID] = ch
	return ch
}

var errBridgeLost = &brokerErr{Code: "sandbox_lost", Message: "the control broker is gone"}

func (b *rpcBridge) call(req brokerReq, stamp bool) (brokerResp, *brokerErr) {
	resp, ok := <-b.send(req, stamp)
	if !ok {
		return brokerResp{}, errBridgeLost
	}
	return resp, resp.Error
}

func (b *rpcBridge) forward(id int64, ch <-chan brokerResp) {
	resp, ok := <-ch
	if !ok {
		b.reply(id, nil, errBridgeLost)
		return
	}
	b.reply(id, resp.Result, resp.Error)
}

// hello attaches to the broker. When the user is the driver it also asks for
// the lease, which the broker gives unless another client holds it.
func (b *rpcBridge) hello(id int64) {
	resp, rpcErr := b.call(brokerReq{Method: "attach", Role: "watch"}, false)
	if rpcErr != nil {
		b.reply(id, nil, rpcErr)
		return
	}
	var attached brokerAttachResult
	if err := json.Unmarshal(resp.Result, &attached); err != nil {
		b.reply(id, nil, &brokerErr{Code: "internal_error", Message: "decode broker attach: " + err.Error()})
		return
	}
	b.mu.Lock()
	b.epoch = attached.Epoch
	b.mu.Unlock()
	if attached.Driver == "user" {
		if _, rpcErr := b.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: attached.Epoch}, false); rpcErr != nil {
			b.reply(id, nil, rpcErr)
			return
		}
	}
	result, _ := json.Marshal(struct {
		Version  int             `json:"version"`
		State    json.RawMessage `json:"state"`
		Warnings []string        `json:"warnings"`
		Driver   string          `json:"driver"`
	}{1, attached.State, []string{}, attached.Driver})
	b.reply(id, result, nil)
}

func (b *rpcBridge) takeControl(id int64) {
	b.mu.Lock()
	epoch := b.epoch
	b.mu.Unlock()
	resp, rpcErr := b.call(brokerReq{Method: "take_control", Driver: "user", ExpectedEpoch: epoch}, false)
	if rpcErr != nil {
		if rpcErr.Code == "epoch_conflict" && rpcErr.Epoch != 0 {
			b.mu.Lock()
			b.epoch = rpcErr.Epoch
			b.mu.Unlock()
		}
		b.reply(id, nil, rpcErr)
		return
	}
	var res brokerControlResult
	if json.Unmarshal(resp.Result, &res) == nil && res.Epoch != 0 {
		b.mu.Lock()
		b.epoch = res.Epoch
		b.mu.Unlock()
	}
	b.reply(id, json.RawMessage(`{"driver":"user"}`), nil)
}

func (b *rpcBridge) reply(id int64, result json.RawMessage, rpcErr *brokerErr) {
	if rpcErr != nil {
		data, _ := json.Marshal(struct {
			ID    int64 `json:"id"`
			Error struct {
				Code    string `json:"code"`
				Message string `json:"message"`
				Reason  string `json:"reason,omitempty"`
			} `json:"error"`
		}{ID: id, Error: struct {
			Code    string `json:"code"`
			Message string `json:"message"`
			Reason  string `json:"reason,omitempty"`
		}{rpcErr.Code, rpcErr.Message, rpcErr.Reason}})
		b.writeClient(data)
		return
	}
	if len(result) == 0 {
		result = json.RawMessage(`{}`)
	}
	data, _ := json.Marshal(struct {
		ID     int64           `json:"id"`
		Result json.RawMessage `json:"result"`
	}{id, result})
	b.writeClient(data)
}

func (b *rpcBridge) notifyControl(driver string) {
	data, _ := json.Marshal(struct {
		Type   string `json:"type"`
		Driver string `json:"driver"`
	}{"control_changed", driver})
	b.writeClient(data)
}

func (b *rpcBridge) writeClient(line []byte) {
	b.outMu.Lock()
	defer b.outMu.Unlock()
	_, _ = b.out.Write(append(append([]byte(nil), line...), '\n'))
}

// brokerConnectRPC connects to the broker's socket and serves an `axon rpc`
// client on in and out.
func brokerConnectRPC(ctx context.Context, socketPath string, in io.Reader, out io.Writer) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return fmt.Errorf("connect %s: %w", socketPath, err)
	}
	defer conn.Close()
	return brokerRPCBridge(ctx, conn, in, out)
}
