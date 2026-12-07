package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	defaultBrokerSocket = remoteDir + "/control.sock"
	brokerMaxFrameBytes = 64 << 20
	brokerSendQueueSize = 512
	brokerShutdownWait  = 2 * time.Second
)

type brokerReq struct {
	ID            int64           `json:"id"`
	Method        string          `json:"method"`
	Role          string          `json:"role,omitempty"`
	Driver        string          `json:"driver,omitempty"`
	ExpectedEpoch uint64          `json:"expected_epoch,omitempty"`
	Epoch         uint64          `json:"epoch,omitempty"`
	Params        json.RawMessage `json:"params,omitempty"`
}

type brokerResp struct {
	ID     int64           `json:"id,omitempty"`
	Type   string          `json:"type,omitempty"`
	Result json.RawMessage `json:"result,omitempty"`
	Error  *brokerErr      `json:"error,omitempty"`
	Driver string          `json:"driver,omitempty"`
	Epoch  uint64          `json:"epoch,omitempty"`
	Frame  json.RawMessage `json:"frame,omitempty"`
}

type brokerErr struct {
	Code              string `json:"code"`
	Message           string `json:"message"`
	Driver            string `json:"driver,omitempty"`
	Epoch             uint64 `json:"epoch,omitempty"`
	SupportedVersions []int  `json:"supported_versions,omitempty"`
}

type brokerPendingReply struct {
	result  json.RawMessage
	rpcErr  *brokerErr
	handled bool
}

type brokerPendingCall struct {
	ch      chan brokerPendingReply
	onReply func(line json.RawMessage) bool
}

type brokerClientConn struct {
	id         string
	conn       net.Conn
	sendCh     chan []byte
	writerDone chan struct{}

	mu       sync.Mutex
	closing  bool
	inFlight map[int64]struct{}
}

func newBrokerClientConn(id string, conn net.Conn) *brokerClientConn {
	cc := &brokerClientConn{
		id:         id,
		conn:       conn,
		sendCh:     make(chan []byte, brokerSendQueueSize),
		writerDone: make(chan struct{}),
		inFlight:   make(map[int64]struct{}),
	}
	go cc.writeLoop()
	return cc
}

func (cc *brokerClientConn) writeLoop() {
	defer close(cc.writerDone)
	defer func() { _ = cc.conn.Close() }()
	for msg := range cc.sendCh {
		if _, err := cc.conn.Write(msg); err != nil {
			return
		}
	}
}

func marshalRespLine(resp brokerResp) ([]byte, error) {
	data, err := json.Marshal(resp)
	if err != nil {
		return nil, err
	}
	return append(data, '\n'), nil
}

func (cc *brokerClientConn) enqueue(data []byte) bool {
	cc.mu.Lock()
	if cc.closing {
		cc.mu.Unlock()
		return false
	}
	select {
	case cc.sendCh <- data:
		cc.mu.Unlock()
		return true
	default:
		// Drop slow client rather than stalling axon rpc or other watchers.
		cc.closing = true
		close(cc.sendCh)
		cc.mu.Unlock()
		_ = cc.conn.Close()
		return false
	}
}

func (cc *brokerClientConn) replyDirect(id int64, resp brokerResp) bool {
	resp.ID = id
	data, err := marshalRespLine(resp)
	if err != nil {
		return false
	}
	return cc.enqueue(data)
}

func (cc *brokerClientConn) addInFlight(id int64) bool {
	cc.mu.Lock()
	defer cc.mu.Unlock()
	if cc.closing {
		return false
	}
	cc.inFlight[id] = struct{}{}
	return true
}

func (cc *brokerClientConn) replyInFlight(id int64, resp brokerResp) bool {
	resp.ID = id
	data, err := marshalRespLine(resp)
	if err != nil {
		cc.mu.Lock()
		delete(cc.inFlight, id)
		cc.mu.Unlock()
		return false
	}
	cc.mu.Lock()
	if _, ok := cc.inFlight[id]; !ok || cc.closing {
		cc.mu.Unlock()
		return false
	}
	delete(cc.inFlight, id)
	select {
	case cc.sendCh <- data:
		cc.mu.Unlock()
		return true
	default:
		cc.closing = true
		close(cc.sendCh)
		cc.mu.Unlock()
		_ = cc.conn.Close()
		return false
	}
}

func (cc *brokerClientConn) closeGracefully() {
	cc.mu.Lock()
	if !cc.closing {
		cc.closing = true
		close(cc.sendCh)
	}
	cc.mu.Unlock()
	<-cc.writerDone
}

func (cc *brokerClientConn) closeWithSandboxLost(msg string) {
	var frames [][]byte
	cc.mu.Lock()
	if cc.closing {
		cc.mu.Unlock()
		return
	}
	for id := range cc.inFlight {
		if data, err := marshalRespLine(brokerResp{
			ID:    id,
			Error: &brokerErr{Code: "sandbox_lost", Message: msg},
		}); err == nil {
			frames = append(frames, data)
		}
		delete(cc.inFlight, id)
	}
	cc.closing = true
	if len(frames) > 0 {
		_ = cc.conn.SetWriteDeadline(time.Now().Add(brokerShutdownWait))
		for _, data := range frames {
			select {
			case cc.sendCh <- data:
			default:
			}
		}
	}
	close(cc.sendCh)
	cc.mu.Unlock()
	if len(frames) == 0 {
		_ = cc.conn.Close()
	}
}

// controlBroker owns a single `axon rpc` child process over stdin/stdout,
// enforces a single-driver lease with monotonic epoch fencing, and fans out
// ordered live `axon_event` and `control_changed` broadcasts to attached clients.
type controlBroker struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout io.ReadCloser

	writeMu sync.Mutex
	nextID  int64

	pendingMu sync.Mutex
	pending   map[int64]*brokerPendingCall

	mu           sync.Mutex
	driver       string // "user" or "bot"
	epoch        uint64
	driverConnID string
	conns        map[string]*brokerClientConn
	watchers     map[string]*brokerClientConn
	closed       bool
	closedCh     chan struct{}
	axonDone     chan struct{}
	nextConnSeq  uint64
	connWG       sync.WaitGroup

	exitMu  sync.Mutex
	exitErr error
}

func startControlBroker(axonBin, workDir string, helloParams json.RawMessage, axonArgs ...string) (*controlBroker, error) {
	if axonBin == "" {
		return nil, errors.New("axon binary path is required")
	}
	if len(bytes.TrimSpace(helloParams)) == 0 {
		helloParams = json.RawMessage(`{"version":1}`)
	}
	args := append([]string{"rpc"}, axonArgs...)
	cmd := exec.Command(axonBin, args...)
	if workDir != "" {
		cmd.Dir = workDir
	}
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = stdin.Close()
		return nil, err
	}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = stdout.Close()
		return nil, err
	}

	b := &controlBroker{
		cmd:      cmd,
		stdin:    stdin,
		stdout:   stdout,
		pending:  make(map[int64]*brokerPendingCall),
		driver:   "user",
		epoch:    1,
		conns:    make(map[string]*brokerClientConn),
		watchers: make(map[string]*brokerClientConn),
		closedCh: make(chan struct{}),
		axonDone: make(chan struct{}),
	}
	go b.readAxonLoop()

	_, rpcErr, _, err := b.callAxonWithHook("hello", helloParams, nil)
	if err != nil {
		b.Kill()
		return nil, fmt.Errorf("axon hello: %w", err)
	}
	if rpcErr != nil {
		b.Kill()
		return nil, fmt.Errorf("axon hello (%s): %s", rpcErr.Code, rpcErr.Message)
	}
	return b, nil
}

func (b *controlBroker) isClosed() bool {
	select {
	case <-b.closedCh:
		return true
	default:
		return false
	}
}

func (b *controlBroker) callAxonWithHook(method string, params json.RawMessage, onReply func(json.RawMessage) bool) (json.RawMessage, *brokerErr, bool, error) {
	trimmed := bytes.TrimSpace(params)
	if len(trimmed) == 0 {
		trimmed = json.RawMessage(`{}`)
	} else if !json.Valid(trimmed) {
		return nil, &brokerErr{Code: "invalid_params", Message: "params must be valid JSON"}, false, nil
	}

	b.writeMu.Lock()
	if b.isClosed() {
		b.writeMu.Unlock()
		return nil, nil, false, errors.New("sandbox_lost: broker closed")
	}
	b.nextID++
	id := b.nextID

	frame, err := json.Marshal(struct {
		ID     int64           `json:"id"`
		Method string          `json:"method"`
		Params json.RawMessage `json:"params"`
	}{
		ID:     id,
		Method: method,
		Params: trimmed,
	})
	if err != nil {
		b.writeMu.Unlock()
		return nil, nil, false, err
	}

	call := &brokerPendingCall{
		ch:      make(chan brokerPendingReply, 1),
		onReply: onReply,
	}
	b.pendingMu.Lock()
	b.pending[id] = call
	b.pendingMu.Unlock()

	_, werr := b.stdin.Write(append(frame, '\n'))
	b.writeMu.Unlock()

	if werr != nil {
		b.pendingMu.Lock()
		delete(b.pending, id)
		b.pendingMu.Unlock()
		return nil, nil, false, fmt.Errorf("sandbox_lost: %w", werr)
	}

	select {
	case rep, ok := <-call.ch:
		if !ok {
			return nil, nil, false, errors.New("sandbox_lost: axon rpc stream ended")
		}
		return rep.result, rep.rpcErr, rep.handled, nil
	case <-b.closedCh:
		select {
		case rep, ok := <-call.ch:
			if ok {
				return rep.result, rep.rpcErr, rep.handled, nil
			}
		default:
		}
		return nil, nil, false, errors.New("sandbox_lost: broker closed")
	}
}

func decodeAxonResponse(line json.RawMessage) (json.RawMessage, *brokerErr) {
	var frame struct {
		Result json.RawMessage `json:"result"`
		Error  *brokerErr      `json:"error"`
	}
	if err := json.Unmarshal(line, &frame); err != nil {
		return nil, &brokerErr{Code: "internal_error", Message: fmt.Sprintf("decode axon rpc response: %v", err)}
	}
	if frame.Error != nil {
		return nil, frame.Error
	}
	res := frame.Result
	if len(res) == 0 {
		res = json.RawMessage(`{}`)
	}
	return res, nil
}

func (b *controlBroker) readAxonLoop() {
	defer func() {
		b.failBroker("sandbox_lost: axon rpc exited")
		waitErr := b.cmd.Wait()
		b.exitMu.Lock()
		b.exitErr = waitErr
		b.exitMu.Unlock()
		close(b.axonDone)
	}()

	sc := bufio.NewScanner(b.stdout)
	sc.Buffer(make([]byte, 64*1024), brokerMaxFrameBytes)
	for sc.Scan() {
		line := bytes.Clone(sc.Bytes())
		var probe struct {
			ID *int64 `json:"id"`
		}
		if json.Unmarshal(line, &probe) == nil && probe.ID != nil {
			b.pendingMu.Lock()
			call, ok := b.pending[*probe.ID]
			if ok {
				delete(b.pending, *probe.ID)
			}
			b.pendingMu.Unlock()
			if ok {
				handled := false
				if call.onReply != nil {
					handled = call.onReply(line)
				}
				if handled {
					call.ch <- brokerPendingReply{handled: true}
				} else {
					res, rpcErr := decodeAxonResponse(line)
					call.ch <- brokerPendingReply{result: res, rpcErr: rpcErr}
				}
				continue
			}
		}
		if json.Valid(line) {
			b.broadcast(brokerResp{Type: "axon_event", Frame: json.RawMessage(line)})
		}
	}
}

func (b *controlBroker) failBroker(msg string) {
	b.mu.Lock()
	if !b.closed {
		b.closed = true
		close(b.closedCh)
	}
	conns := make([]*brokerClientConn, 0, len(b.conns))
	for _, cc := range b.conns {
		conns = append(conns, cc)
	}
	b.conns = nil
	b.watchers = nil
	b.driverConnID = ""
	b.mu.Unlock()

	for _, cc := range conns {
		cc.closeWithSandboxLost(msg)
	}

	b.pendingMu.Lock()
	for id, call := range b.pending {
		close(call.ch)
		delete(b.pending, id)
	}
	b.pendingMu.Unlock()
}

func (b *controlBroker) broadcast(msg brokerResp) {
	data, err := marshalRespLine(msg)
	if err != nil {
		return
	}
	b.mu.Lock()
	b.broadcastBytesLocked(data)
	b.mu.Unlock()
}

func (b *controlBroker) broadcastLocked(msg brokerResp) {
	data, err := marshalRespLine(msg)
	if err != nil {
		return
	}
	b.broadcastBytesLocked(data)
}

func (b *controlBroker) broadcastBytesLocked(data []byte) {
	if b.closed {
		return
	}
	for id, cc := range b.watchers {
		if !cc.enqueue(data) {
			delete(b.watchers, id)
			if b.driverConnID == id {
				b.driverConnID = ""
			}
		}
	}
}

// Serve accepts client connections on ln until ctx is cancelled or the broker
// loses its axon rpc child process.
func (b *controlBroker) Serve(ctx context.Context, ln net.Listener) error {
	serveDone := make(chan struct{})
	defer close(serveDone)

	go func() {
		select {
		case <-ctx.Done():
		case <-b.closedCh:
		case <-serveDone:
			return
		}
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				b.Shutdown()
				b.connWG.Wait()
				return nil
			}
			<-b.axonDone
			b.connWG.Wait()
			b.exitMu.Lock()
			exitErr := b.exitErr
			b.exitMu.Unlock()
			return exitErr
		}
		b.connWG.Add(1)
		go b.handleConn(conn)
	}
}

func (b *controlBroker) handleConn(conn net.Conn) {
	defer b.connWG.Done()

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = conn.Close()
		return
	}
	b.nextConnSeq++
	cc := newBrokerClientConn(fmt.Sprintf("c%d", b.nextConnSeq), conn)
	b.conns[cc.id] = cc
	b.mu.Unlock()

	defer func() {
		b.mu.Lock()
		delete(b.conns, cc.id)
		delete(b.watchers, cc.id)
		// Disconnecting clears driverConnID ONLY; leaves driver, epoch, and axon rpc untouched.
		if b.driverConnID == cc.id {
			b.driverConnID = ""
		}
		b.mu.Unlock()
		cc.closeGracefully()
	}()

	sc := bufio.NewScanner(conn)
	sc.Buffer(make([]byte, 64*1024), brokerMaxFrameBytes)
	for sc.Scan() {
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		var req brokerReq
		if err := json.Unmarshal(line, &req); err != nil {
			cc.replyDirect(0, brokerResp{Error: &brokerErr{Code: "invalid_frame", Message: err.Error()}})
			continue
		}
		b.dispatch(cc, req)
	}
}

func isReadOnlyRPC(method string) bool {
	switch method {
	case "state", "models", "tool_result", "history_page":
		return true
	default:
		return false
	}
}

func (b *controlBroker) dispatch(cc *brokerClientConn, req brokerReq) {
	switch req.Method {
	case "":
		cc.replyDirect(req.ID, brokerResp{
			Error: &brokerErr{Code: "invalid_request", Message: "method is required"},
		})

	case "attach":
		role := req.Role
		if role == "" {
			role = "watch"
		}
		if role != "watch" && role != "driver" {
			cc.replyDirect(req.ID, brokerResp{
				Error: &brokerErr{
					Code:    "invalid_params",
					Message: fmt.Sprintf("invalid attach role %q: must be watch or driver", req.Role),
				},
			})
			return
		}
		if role == "driver" && req.Driver != "" && req.Driver != "user" && req.Driver != "bot" {
			cc.replyDirect(req.ID, brokerResp{
				Error: &brokerErr{Code: "invalid_driver", Message: "driver must be user or bot"},
			})
			return
		}
		if !cc.addInFlight(req.ID) {
			return
		}
		var hookErr error
		_, rpcErr, handled, err := b.callAxonWithHook("state", nil, func(line json.RawMessage) bool {
			stateRes, stateErr := decodeAxonResponse(line)
			if stateErr != nil {
				cc.replyInFlight(req.ID, brokerResp{Error: stateErr})
				return true
			}
			b.mu.Lock()
			if b.closed {
				b.mu.Unlock()
				return false
			}
			prevDriverConn := b.driverConnID
			claimed := false
			if role == "driver" && req.Driver == b.driver && req.ExpectedEpoch == b.epoch && b.driverConnID == "" {
				b.driverConnID = cc.id
				claimed = true
			}
			driver, epoch := b.driver, b.epoch
			res, mErr := json.Marshal(struct {
				Driver string          `json:"driver"`
				Epoch  uint64          `json:"epoch"`
				State  json.RawMessage `json:"state"`
			}{
				Driver: driver,
				Epoch:  epoch,
				State:  stateRes,
			})
			if mErr != nil {
				if claimed {
					b.driverConnID = prevDriverConn
				}
				b.mu.Unlock()
				hookErr = mErr
				return false
			}
			if cc.replyInFlight(req.ID, brokerResp{Result: res}) {
				b.watchers[cc.id] = cc
			} else if claimed {
				b.driverConnID = prevDriverConn
			}
			b.mu.Unlock()
			return true
		})
		if err != nil {
			cc.replyInFlight(req.ID, brokerResp{
				Error: &brokerErr{Code: "sandbox_lost", Message: err.Error()},
			})
			return
		}
		if handled {
			return
		}
		if hookErr != nil {
			cc.replyInFlight(req.ID, brokerResp{
				Error: &brokerErr{Code: "internal_error", Message: hookErr.Error()},
			})
			return
		}
		if rpcErr != nil {
			cc.replyInFlight(req.ID, brokerResp{Error: rpcErr})
		}

	case "take_control":
		if req.Driver != "user" && req.Driver != "bot" {
			cc.replyDirect(req.ID, brokerResp{
				Error: &brokerErr{Code: "invalid_driver", Message: "driver must be user or bot"},
			})
			return
		}
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			cc.replyDirect(req.ID, brokerResp{
				Error: &brokerErr{Code: "sandbox_lost", Message: "broker closed"},
			})
			return
		}
		if req.ExpectedEpoch != b.epoch {
			curDriver, curEpoch := b.driver, b.epoch
			b.mu.Unlock()
			cc.replyDirect(req.ID, brokerResp{
				Error: &brokerErr{
					Code:    "epoch_conflict",
					Message: fmt.Sprintf("expected epoch %d, current is %d", req.ExpectedEpoch, curEpoch),
					Driver:  curDriver,
					Epoch:   curEpoch,
				},
			})
			return
		}
		b.epoch++
		b.driver = req.Driver
		b.driverConnID = cc.id
		newDriver, newEpoch := b.driver, b.epoch
		b.watchers[cc.id] = cc

		res, _ := json.Marshal(struct {
			Driver string `json:"driver"`
			Epoch  uint64 `json:"epoch"`
		}{newDriver, newEpoch})
		cc.replyDirect(req.ID, brokerResp{Result: res})
		b.broadcastLocked(brokerResp{Type: "control_changed", Driver: newDriver, Epoch: newEpoch})
		b.mu.Unlock()

	case "hello":
		cc.replyDirect(req.ID, brokerResp{
			Error: &brokerErr{
				Code:    "invalid_request",
				Message: "broker already completed hello; use attach",
			},
		})

	default:
		if !isReadOnlyRPC(req.Method) {
			b.mu.Lock()
			closed := b.closed
			ok := !closed && req.Epoch == b.epoch && b.driverConnID == cc.id
			curDriver, curEpoch := b.driver, b.epoch
			b.mu.Unlock()
			if closed {
				cc.replyDirect(req.ID, brokerResp{
					Error: &brokerErr{Code: "sandbox_lost", Message: "broker closed"},
				})
				return
			}
			if !ok {
				cc.replyDirect(req.ID, brokerResp{
					Error: &brokerErr{
						Code:    "not_driver",
						Message: fmt.Sprintf("mutating RPC %q requires active driver lease (current driver=%s epoch=%d)", req.Method, curDriver, curEpoch),
						Driver:  curDriver,
						Epoch:   curEpoch,
					},
				})
				return
			}
		}
		if !cc.addInFlight(req.ID) {
			return
		}
		res, rpcErr, _, err := b.callAxonWithHook(req.Method, req.Params, nil)
		if err != nil {
			cc.replyInFlight(req.ID, brokerResp{
				Error: &brokerErr{Code: "sandbox_lost", Message: err.Error()},
			})
			return
		}
		if rpcErr != nil {
			cc.replyInFlight(req.ID, brokerResp{Error: rpcErr})
			return
		}
		cc.replyInFlight(req.ID, brokerResp{Result: res})
	}
}

// Shutdown asks axon rpc to exit gracefully by closing stdin, falling back to
// Kill if it does not exit within brokerShutdownWait.
func (b *controlBroker) Shutdown() {
	b.writeMu.Lock()
	if b.stdin != nil {
		_ = b.stdin.Close()
	}
	b.writeMu.Unlock()

	timer := time.NewTimer(brokerShutdownWait)
	defer timer.Stop()
	select {
	case <-b.axonDone:
		b.connWG.Wait()
	case <-timer.C:
		b.Kill()
	}
}

// Kill immediately kills the axon rpc child process, closes all client
// connections, and fails pending calls with sandbox_lost (never retries).
func (b *controlBroker) Kill() {
	select {
	case <-b.axonDone:
	default:
		if b.cmd != nil && b.cmd.Process != nil {
			_ = b.cmd.Process.Kill()
		}
	}
	b.writeMu.Lock()
	if b.stdin != nil {
		_ = b.stdin.Close()
	}
	b.writeMu.Unlock()
	b.failBroker("sandbox_lost: sandbox killed")
	<-b.axonDone
	b.connWG.Wait()
}

func brokerCommand(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: glia broker <serve|connect> [flags]")
	}
	switch args[0] {
	case "serve":
		return brokerServeCommand(args[1:])
	case "connect":
		return brokerConnectCommand(args[1:])
	default:
		return errors.New("usage: glia broker <serve|connect> [flags]")
	}
}

func brokerServeCommand(args []string) error {
	fs := flag.NewFlagSet("broker serve", flag.ContinueOnError)
	sockPath := fs.String("socket", defaultBrokerSocket, "unix socket path to listen on")
	axonBin := fs.String("axon", "", "path to axon binary")
	cwd := fs.String("cwd", "", "working directory for axon rpc")
	helloFile := fs.String("hello-file", "", "path to JSON file with axon rpc hello params")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if strings.TrimSpace(*sockPath) == "" {
		return errors.New("socket path is required")
	}

	resolvedAxon, err := resolveAxonBin(*axonBin)
	if err != nil {
		return err
	}
	helloParams, err := loadBrokerHelloParams(*helloFile)
	if err != nil {
		return err
	}
	if err := checkBrokerSocketAvailable(*sockPath); err != nil {
		return err
	}

	b, err := startControlBroker(resolvedAxon, *cwd, helloParams, fs.Args()...)
	if err != nil {
		return err
	}

	ln, err := listenBrokerSocket(*sockPath)
	if err != nil {
		b.Shutdown()
		return err
	}
	defer os.Remove(*sockPath)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	return b.Serve(ctx, ln)
}

func brokerConnectCommand(args []string) error {
	fs := flag.NewFlagSet("broker connect", flag.ContinueOnError)
	sockPath := fs.String("socket", defaultBrokerSocket, "unix socket path to connect to")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return errors.New("broker connect does not accept positional arguments")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := brokerConnect(ctx, *sockPath, os.Stdin, os.Stdout)
	if errors.Is(err, context.Canceled) {
		return nil
	}
	return err
}

// brokerConnect bridges stdin/stdout to a controlBroker Unix socket so local
// clients or `railway sandbox exec` can attach over stdio.
func brokerConnect(ctx context.Context, socketPath string, in io.Reader, out io.Writer) error {
	if strings.TrimSpace(socketPath) == "" {
		return errors.New("socket path is required")
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "unix", socketPath)
	if err != nil {
		return fmt.Errorf("connect %s: %w", socketPath, err)
	}
	defer conn.Close()

	stopWatch := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopWatch()

	outErrCh := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(out, conn)
		outErrCh <- copyErr
	}()

	inErrCh := make(chan error, 1)
	go func() {
		_, copyErr := io.Copy(conn, in)
		if copyErr == nil {
			if cw, ok := conn.(interface{ CloseWrite() error }); ok {
				_ = cw.CloseWrite()
			}
		}
		inErrCh <- copyErr
	}()

	select {
	case outErr := <-outErrCh:
		_ = conn.Close()
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return outErr
	case inErr := <-inErrCh:
		if inErr != nil {
			_ = conn.Close()
			<-outErrCh
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return inErr
		}
		select {
		case outErr := <-outErrCh:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return outErr
		case <-ctx.Done():
			_ = conn.Close()
			<-outErrCh
			return ctx.Err()
		}
	case <-ctx.Done():
		_ = conn.Close()
		<-outErrCh
		return ctx.Err()
	}
}

func resolveAxonBin(flagVal string) (string, error) {
	if flagVal != "" {
		return flagVal, nil
	}
	if info, err := os.Stat(remoteAxon); err == nil && !info.IsDir() {
		return remoteAxon, nil
	}
	if p, err := exec.LookPath("axon"); err == nil {
		return p, nil
	}
	return "", fmt.Errorf("axon binary not found at %s or in PATH (pass --axon)", remoteAxon)
}

func loadBrokerHelloParams(path string) (json.RawMessage, error) {
	if path == "" {
		return json.RawMessage(`{"version":1}`), nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read hello file: %w", err)
	}
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return nil, fmt.Errorf("hello file %s must contain a JSON object", path)
	}
	return trimmed, nil
}

func checkBrokerSocketAvailable(socketPath string) error {
	info, err := os.Lstat(socketPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSocket == 0 {
		return fmt.Errorf("socket path %s exists and is not a Unix socket", socketPath)
	}
	conn, dialErr := net.DialTimeout("unix", socketPath, time.Second)
	if dialErr == nil {
		_ = conn.Close()
		return fmt.Errorf("broker socket %s is already active", socketPath)
	}
	return nil
}

func listenBrokerSocket(socketPath string) (net.Listener, error) {
	if err := os.MkdirAll(filepath.Dir(socketPath), 0o700); err != nil {
		return nil, err
	}
	if err := checkBrokerSocketAvailable(socketPath); err != nil {
		return nil, err
	}
	if err := os.Remove(socketPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	ln, err := net.Listen("unix", socketPath)
	if err != nil {
		return nil, err
	}
	if err := os.Chmod(socketPath, 0o600); err != nil {
		_ = ln.Close()
		_ = os.Remove(socketPath)
		return nil, err
	}
	return ln, nil
}
