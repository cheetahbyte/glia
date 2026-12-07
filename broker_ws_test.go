package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// wsServerConn is a minimal RFC 6455 server-side WebSocket connection for tests.
type wsServerConn struct {
	conn    net.Conn
	br      *bufio.Reader
	writeMu sync.Mutex
}

func upgradeTestWS(w http.ResponseWriter, r *http.Request) (*wsServerConn, error) {
	if !strings.EqualFold(r.Header.Get("Upgrade"), "websocket") {
		http.Error(w, "missing Upgrade: websocket", http.StatusBadRequest)
		return nil, errors.New("missing Upgrade header")
	}
	if !headerContainsToken(r.Header, "Connection", "upgrade") {
		http.Error(w, "missing Connection: Upgrade", http.StatusBadRequest)
		return nil, errors.New("missing Connection header")
	}
	secKey := strings.TrimSpace(r.Header.Get("Sec-WebSocket-Key"))
	if secKey == "" {
		http.Error(w, "missing Sec-WebSocket-Key", http.StatusBadRequest)
		return nil, errors.New("missing Sec-WebSocket-Key")
	}
	hj, ok := w.(http.Hijacker)
	if !ok {
		http.Error(w, "hijack not supported", http.StatusInternalServerError)
		return nil, errors.New("hijack not supported")
	}
	conn, rw, err := hj.Hijack()
	if err != nil {
		return nil, err
	}
	resp := "HTTP/1.1 101 Switching Protocols\r\n" +
		"Upgrade: websocket\r\n" +
		"Connection: Upgrade\r\n" +
		"Sec-WebSocket-Accept: " + wsAcceptKey(secKey) + "\r\n\r\n"
	if _, err := rw.WriteString(resp); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := rw.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return &wsServerConn{conn: conn, br: rw.Reader}, nil
}

func (s *wsServerConn) readClientFrame() (opcode byte, payload []byte, masked bool, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(s.br, hdr[:]); err != nil {
		return 0, nil, false, err
	}
	opcode = hdr[0] & 0x0F
	masked = (hdr[1] & 0x80) != 0
	length := uint64(hdr[1] & 0x7F)
	switch length {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(s.br, ext[:]); err != nil {
			return 0, nil, masked, err
		}
		length = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(s.br, ext[:]); err != nil {
			return 0, nil, masked, err
		}
		length = binary.BigEndian.Uint64(ext[:])
	}
	var mask [4]byte
	if masked {
		if _, err := io.ReadFull(s.br, mask[:]); err != nil {
			return 0, nil, masked, err
		}
	}
	payload = make([]byte, length)
	if length > 0 {
		if _, err := io.ReadFull(s.br, payload); err != nil {
			return 0, nil, masked, err
		}
	}
	if masked {
		for i := range payload {
			payload[i] ^= mask[i&3]
		}
	}
	return opcode, payload, masked, nil
}

func (s *wsServerConn) writeServerFrame(opcode byte, payload []byte) error {
	n := len(payload)
	var hdr []byte
	switch {
	case n <= 125:
		hdr = []byte{0x80 | (opcode & 0x0F), byte(n)}
	case n <= 65535:
		hdr = make([]byte, 4)
		hdr[0] = 0x80 | (opcode & 0x0F)
		hdr[1] = 126
		binary.BigEndian.PutUint16(hdr[2:4], uint16(n))
	default:
		hdr = make([]byte, 10)
		hdr[0] = 0x80 | (opcode & 0x0F)
		hdr[1] = 127
		binary.BigEndian.PutUint64(hdr[2:10], uint64(n))
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.conn.Write(hdr); err != nil {
		return err
	}
	if n > 0 {
		_, err := s.conn.Write(payload)
		return err
	}
	return nil
}

func (s *wsServerConn) close() {
	_ = s.conn.Close()
}

// wsBrokerPeer drives a broker from the Crumble server side of the outbound
// WebSocket tunnel, mirroring brokerTestClient's call/events/closed API.
type wsBrokerPeer struct {
	ws      *wsServerConn
	mu      sync.Mutex
	nextID  int64
	replies map[int64]chan brokerResp
	events  chan brokerResp
	closed  chan struct{}
	unmaskedErr atomic.Bool
}

func newWSBrokerPeer(ws *wsServerConn) *wsBrokerPeer {
	p := &wsBrokerPeer{
		ws:      ws,
		replies: make(map[int64]chan brokerResp),
		events:  make(chan brokerResp, 256),
		closed:  make(chan struct{}),
	}
	go func() {
		defer close(p.closed)
		for {
			op, payload, masked, err := ws.readClientFrame()
			if err != nil {
				break
			}
			if !masked {
				p.unmaskedErr.Store(true)
			}
			if op == wsOpClose {
				break
			}
			if op != wsOpText {
				continue
			}
			var resp brokerResp
			if err := json.Unmarshal(payload, &resp); err != nil {
				continue
			}
			if resp.ID != 0 {
				p.mu.Lock()
				ch, ok := p.replies[resp.ID]
				if ok {
					delete(p.replies, resp.ID)
				}
				p.mu.Unlock()
				if ok {
					ch <- resp
					continue
				}
			}
			select {
			case p.events <- resp:
			default:
			}
		}
		p.mu.Lock()
		for id, ch := range p.replies {
			close(ch)
			delete(p.replies, id)
		}
		p.mu.Unlock()
	}()
	return p
}

func (p *wsBrokerPeer) call(req brokerReq) (brokerResp, error) {
	p.mu.Lock()
	p.nextID++
	req.ID = p.nextID
	ch := make(chan brokerResp, 1)
	p.replies[req.ID] = ch
	data, _ := json.Marshal(req)
	err := p.ws.writeServerFrame(wsOpText, data)
	if err != nil {
		delete(p.replies, req.ID)
	}
	p.mu.Unlock()
	if err != nil {
		return brokerResp{}, fmt.Errorf("sandbox_lost: %w", err)
	}
	select {
	case r, ok := <-ch:
		if !ok {
			return brokerResp{}, errors.New("sandbox_lost: tunnel closed")
		}
		return r, nil
	case <-p.closed:
		return brokerResp{}, errors.New("sandbox_lost: tunnel closed")
	case <-time.After(10 * time.Second):
		return brokerResp{}, fmt.Errorf("timeout waiting for reply to %s", req.Method)
	}
}

func (p *wsBrokerPeer) close() {
	p.ws.close()
}

func TestBrokerWSClientRFC6455FramingAuthPingClose(t *testing.T) {
	const wantToken = "ctrl-tok-secret-42"
	const wantPath = "/v1/rescue/tasks/task-ws-1/control"

	var gotAuth string
	var gotPath string
	serverDone := make(chan error, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		ws, err := upgradeTestWS(w, r)
		if err != nil {
			serverDone <- err
			return
		}
		defer ws.close()

		// 1. Echo back 3 payloads exercising 7-bit (<=125), 16-bit (126..65535), and 64-bit (>65535) lengths.
		// Inject a Ping before echoing the first frame (while the client is inside ReadMessage) and verify masked Pong.
		for i := range 3 {
			op, payload, masked, err := ws.readClientFrame()
			if err != nil {
				serverDone <- fmt.Errorf("read frame %d: %w", i, err)
				return
			}
			if !masked {
				serverDone <- fmt.Errorf("client frame %d was not masked", i)
				return
			}
			if op != wsOpText {
				serverDone <- fmt.Errorf("frame %d expected text opcode, got 0x%x", i, op)
				return
			}
			if i == 0 {
				pingPayload := []byte("crumble-ping-123")
				if err := ws.writeServerFrame(wsOpPing, pingPayload); err != nil {
					serverDone <- fmt.Errorf("write ping: %w", err)
					return
				}
				pop, pongPayload, pmasked, err := ws.readClientFrame()
				if err != nil {
					serverDone <- fmt.Errorf("read pong: %w", err)
					return
				}
				if !pmasked {
					serverDone <- errors.New("client Pong frame was not masked")
					return
				}
				if pop != wsOpPong || !bytes.Equal(pongPayload, pingPayload) {
					serverDone <- fmt.Errorf("expected Pong %q, got op=0x%x payload=%q", pingPayload, pop, pongPayload)
					return
				}
			}
			if err := ws.writeServerFrame(wsOpText, payload); err != nil {
				serverDone <- fmt.Errorf("echo frame %d: %w", i, err)
				return
			}
		}

		// 2. Send Close frame and expect client to reply with Close cleanly.
		closePayload := make([]byte, 2)
		binary.BigEndian.PutUint16(closePayload, 1000)
		if err := ws.writeServerFrame(wsOpClose, closePayload); err != nil {
			serverDone <- fmt.Errorf("write close: %w", err)
			return
		}
		op, _, masked, err := ws.readClientFrame()
		if err != nil {
			serverDone <- fmt.Errorf("read close reply: %w", err)
			return
		}
		if !masked || op != wsOpClose {
			serverDone <- fmt.Errorf("expected masked Close reply, got op=0x%x masked=%v", op, masked)
			return
		}
		serverDone <- nil
	}))
	defer srv.Close()

	wsURL, err := brokerTunnelURL(srv.URL, "task-ws-1")
	if err != nil {
		t.Fatalf("brokerTunnelURL: %v", err)
	}
	if !strings.HasPrefix(wsURL, "ws://") || !strings.HasSuffix(wsURL, wantPath) {
		t.Fatalf("unexpected tunnel URL: %q", wsURL)
	}

	ws, err := dialBrokerWS(context.Background(), wsURL, wantToken)
	if err != nil {
		t.Fatalf("dialBrokerWS: %v", err)
	}
	defer ws.Close()

	// Exercise 7-bit (50 B), 16-bit (2000 B), and 64-bit (70000 B) payload lengths.
	sizes := []int{50, 2000, 70000}
	for _, sz := range sizes {
		msg := bytes.Repeat([]byte("a"), sz)
		if err := ws.WriteMessage(msg); err != nil {
			t.Fatalf("WriteMessage(%d): %v", sz, err)
		}
		got, err := ws.ReadMessage()
		if err != nil {
			t.Fatalf("ReadMessage(%d): %v", sz, err)
		}
		if !bytes.Equal(got, msg) {
			t.Fatalf("echo mismatch for size %d: got %d bytes", sz, len(got))
		}
	}

	// Next ReadMessage should process the server's Close frame and return io.EOF cleanly.
	if _, err := ws.ReadMessage(); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF on Close frame, got %v", err)
	}

	select {
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("server check failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for server")
	}

	if gotPath != wantPath {
		t.Fatalf("request path = %q, want %q", gotPath, wantPath)
	}
	if gotAuth != "Bearer "+wantToken {
		t.Fatalf("Authorization = %q, want %q", gotAuth, "Bearer "+wantToken)
	}
}

func TestBrokerWSRejectsNonLoopbackInsecureURL(t *testing.T) {
	badURLs := []string{
		"http://example.com",
		"http://192.168.1.50:8080",
		"ws://example.com/v1/rescue/tasks/t1/control",
		"ws://10.0.0.5:8080/v1/rescue/tasks/t1/control",
		"ftp://localhost:8080",
	}
	for _, raw := range badURLs {
		if _, err := dialBrokerWS(context.Background(), raw, "tok-1"); err == nil {
			t.Fatalf("dialBrokerWS(%q) unexpectedly succeeded", raw)
		}
	}
	if _, err := brokerTunnelURL("http://example.com", "task-1"); err == nil {
		t.Fatal("brokerTunnelURL(http://example.com) unexpectedly succeeded")
	}

	// Verify AttachTunnel also rejects non-loopback http:// before dialing.
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)
	broker, err := startControlBroker(fakeAxon, "", nil)
	if err != nil {
		t.Fatalf("startControlBroker: %v", err)
	}
	defer broker.Kill()

	if err := broker.AttachTunnel(context.Background(), "http://crumble.example.com", "task-1", "tok-1"); err == nil {
		t.Fatal("AttachTunnel(http://crumble.example.com) unexpectedly succeeded")
	}
}

// Acceptance Test 5 across BOTH transports simultaneously (Unix socket + outbound WebSocket tunnel):
// Local user on Unix socket starts long-running bash command -> disconnects ->
// remote Crumble bot over WebSocket tunnel runs take_control (epoch 1->2) ->
// local user reconnects on Unix socket to Watch -> racing take_control between
// Unix socket user and WebSocket bot (exactly 1 wins, 1 gets epoch_conflict) ->
// command finishes once with the exact same PID.
func TestAcceptance5_CrossTransportUnixAndWebSocketTunnel(t *testing.T) {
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
								"call_id": "call-ws-long-1",
								"name":    "bash",
								"args":    map[string]any{"command": longCmd},
							},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Command finished cleanly over dual transport."},
						},
					},
					map[string]any{
						"blocks": []any{
							map[string]any{"type": "text", "text": "Follow-up after cross-transport race."},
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

	// Stand up mock Crumble WebSocket control endpoint.
	const taskID = "task-acc5-ws"
	const controlTok = "ctrl-tok-acc5"
	peerCh := make(chan *wsBrokerPeer, 1)
	var gotAuth string
	var gotPath string

	crumbleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		ws, err := upgradeTestWS(w, r)
		if err != nil {
			return
		}
		peerCh <- newWSBrokerPeer(ws)
	}))
	defer crumbleSrv.Close()

	if err := broker.AttachTunnel(ctx, crumbleSrv.URL, taskID, controlTok); err != nil {
		t.Fatalf("AttachTunnel: %v", err)
	}
	var botWS *wsBrokerPeer
	select {
	case botWS = <-peerCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for Crumble WebSocket tunnel")
	}
	defer botWS.close()

	if gotPath != "/v1/rescue/tasks/"+taskID+"/control" {
		t.Fatalf("tunnel path = %q", gotPath)
	}
	if gotAuth != "Bearer "+controlTok {
		t.Fatalf("tunnel Authorization = %q, want Bearer %s", gotAuth, controlTok)
	}

	// 1. Local user on Unix socket attaches as driver (epoch 1) and starts long-running bash command.
	userUnix := dialBrokerTestClient(t, sock)
	defer userUnix.close()
	if r, err := userUnix.call(brokerReq{Method: "attach", Role: "driver", Driver: "user", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("user Unix attach: err=%v resp=%+v", err, r.Error)
	}
	promptParams, _ := json.Marshal(map[string]any{"text": "Run the long build."})
	if r, err := userUnix.call(brokerReq{Method: "prompt", Epoch: 1, Params: promptParams}); err != nil || r.Error != nil {
		t.Fatalf("user Unix prompt: err=%v resp=%+v", err, r.Error)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		b, err := os.ReadFile(pidLog)
		if err == nil && strings.Contains(string(b), "START ") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("long command never started")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// 2. Local user disconnects while command is running.
	userUnix.close()

	// 3. Remote Crumble bot over WebSocket tunnel runs take_control (epoch 1 -> 2).
	delRes, err := botWS.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 1})
	if err != nil || delRes.Error != nil {
		t.Fatalf("bot WS take_control: err=%v resp=%+v", err, delRes.Error)
	}

	// 4. Local user reconnects on Unix socket to Watch (read-only).
	userWatch := dialBrokerTestClient(t, sock)
	defer userWatch.close()
	wRes, err := userWatch.call(brokerReq{Method: "attach", Role: "watch"})
	if err != nil || wRes.Error != nil {
		t.Fatalf("user Unix watch attach: err=%v resp=%+v", err, wRes.Error)
	}
	if !strings.Contains(string(wRes.Result), `"running":true`) || !strings.Contains(string(wRes.Result), `"call-ws-long-1"`) {
		t.Fatalf("watcher state did not show live running call: %s", string(wRes.Result))
	}

	// Watcher on Unix socket MUST NOT be able to submit while WebSocket bot is driving.
	if r, err := userWatch.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
		t.Fatalf("expected not_driver for Unix watcher while WS bot drives, got err=%v res=%+v", err, r)
	}

	// 5. Racing take_control between Unix socket user and WebSocket bot from epoch 2 -> 3.
	// Exactly 1 wins, 1 gets epoch_conflict.
	var wg sync.WaitGroup
	var userRes, botRes brokerResp
	startRace := make(chan struct{})
	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startRace
		userRes, _ = userWatch.call(brokerReq{Method: "take_control", Driver: "user", ExpectedEpoch: 2})
	}()
	go func() {
		defer wg.Done()
		<-startRace
		botRes, _ = botWS.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 2})
	}()
	close(startRace)
	wg.Wait()

	wins, conflicts := 0, 0
	userWon := false
	for idx, r := range []brokerResp{userRes, botRes} {
		if r.Error == nil {
			wins++
			if idx == 0 {
				userWon = true
			}
		} else if r.Error.Code == "epoch_conflict" {
			conflicts++
			if r.Error.Epoch != 3 {
				t.Fatalf("epoch_conflict should carry epoch=3, got %+v", r.Error)
			}
		} else {
			t.Fatalf("unexpected race error: %+v", r.Error)
		}
	}
	if wins != 1 || conflicts != 1 {
		t.Fatalf("cross-transport race: expected 1 win and 1 conflict, got wins=%d conflicts=%d (user=%+v bot=%+v)", wins, conflicts, userRes, botRes)
	}

	// Loser MUST be fenced out at stale epoch 2.
	if userWon {
		if r, err := botWS.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
			t.Fatalf("expected WS bot to be fenced out, got err=%v res=%+v", err, r)
		}
	} else {
		if r, err := userWatch.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams}); err != nil || r.Error == nil || r.Error.Code != "not_driver" {
			t.Fatalf("expected Unix user to be fenced out, got err=%v res=%+v", err, r)
		}
	}

	// 6. Release the long-running command and observe tool_end + operation_finished on BOTH transports.
	if err := os.WriteFile(gateFile, []byte("go"), 0o600); err != nil {
		t.Fatal(err)
	}

	waitCompletion := func(name string, events <-chan brokerResp) {
		gotToolEnd, gotOpFinished := false, false
		timeout := time.After(5 * time.Second)
		for !(gotToolEnd && gotOpFinished) {
			select {
			case ev := <-events:
				s := string(ev.Frame)
				if strings.Contains(s, `"kind":"tool_end"`) && strings.Contains(s, `"call-ws-long-1"`) {
					gotToolEnd = true
				}
				if strings.Contains(s, `"type":"operation_finished"`) && strings.Contains(s, `"outcome":"completed"`) {
					gotOpFinished = true
				}
			case <-timeout:
				t.Fatalf("%s timed out waiting for tool_end (%v) and operation_finished (%v)", name, gotToolEnd, gotOpFinished)
			}
		}
	}
	waitCompletion("unix-watcher", userWatch.events)
	waitCompletion("ws-bot", botWS.events)

	// 7. Verify command ran EXACTLY ONCE with the EXACT SAME PID.
	rawLog, err := os.ReadFile(pidLog)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(string(rawLog)), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected exactly 2 PID lines, got %d:\n%s", len(lines), string(rawLog))
	}
	startPID := strings.TrimPrefix(lines[0], "START ")
	endPID := strings.TrimPrefix(lines[1], "END ")
	if startPID == "" || startPID != endPID {
		t.Fatalf("PID changed or missing: start=%q end=%q", startPID, endPID)
	}

	// 8. Winner submits follow-up prompt at epoch 3 cleanly.
	nextParams, _ := json.Marshal(map[string]any{"text": "Continue from here."})
	if userWon {
		if r, err := userWatch.call(brokerReq{Method: "prompt", Epoch: 3, Params: nextParams}); err != nil || r.Error != nil {
			t.Fatalf("winning Unix user prompt at epoch 3 failed: err=%v res=%+v", err, r.Error)
		}
	} else {
		if r, err := botWS.call(brokerReq{Method: "prompt", Epoch: 3, Params: nextParams}); err != nil || r.Error != nil {
			t.Fatalf("winning WS bot prompt at epoch 3 failed: err=%v res=%+v", err, r.Error)
		}
	}

	if botWS.unmaskedErr.Load() {
		t.Fatal("broker sent an unmasked WebSocket frame to server")
	}
}

// Acceptance Test 6 over outbound WebSocket tunnel:
// Killing the broker drops the WebSocket tunnel cleanly with zero retries.
func TestAcceptance6_KillBrokerDropsWebSocketTunnelZeroRetries(t *testing.T) {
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
								"call_id": "call-ws-loss-1",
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

	var connCount atomic.Int32
	peerCh := make(chan *wsBrokerPeer, 4)
	crumbleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connCount.Add(1)
		ws, err := upgradeTestWS(w, r)
		if err != nil {
			return
		}
		peerCh <- newWSBrokerPeer(ws)
	}))
	defer crumbleSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if err := broker.AttachTunnel(ctx, crumbleSrv.URL, "task-acc6-ws", "ctrl-tok-acc6"); err != nil {
		t.Fatalf("AttachTunnel: %v", err)
	}
	var botWS *wsBrokerPeer
	select {
	case botWS = <-peerCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for tunnel connection")
	}
	defer botWS.close()

	// Bot takes control and starts the slow command.
	if r, err := botWS.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("bot take_control: err=%v resp=%+v", err, r.Error)
	}
	promptParams, _ := json.Marshal(map[string]any{"text": "Run slow job."})
	if r, err := botWS.call(brokerReq{Method: "prompt", Epoch: 2, Params: promptParams}); err != nil || r.Error != nil {
		t.Fatalf("bot prompt: err=%v resp=%+v", err, r.Error)
	}

	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, err := os.Stat(marker); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("command never started")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Kill broker mid-command: tunnel must drop cleanly with zero retries.
	broker.Kill()

	select {
	case <-botWS.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("WebSocket tunnel did not close after broker.Kill()")
	}

	// Give a brief window to confirm zero reconnect attempts occur.
	time.Sleep(150 * time.Millisecond)
	if got := connCount.Load(); got != 1 {
		t.Fatalf("expected exactly 1 WebSocket connection (zero retries), got %d", got)
	}

	// Subsequent call on dropped tunnel returns sandbox_lost.
	if _, err := botWS.call(brokerReq{Method: "state"}); err == nil || !strings.Contains(err.Error(), "sandbox_lost") {
		t.Fatalf("expected sandbox_lost after broker kill, got %v", err)
	}

	// Command ran once without retry.
	raw, _ := os.ReadFile(marker)
	if count := len(strings.Split(strings.TrimSpace(string(raw)), "\n")); count != 1 {
		t.Fatalf("expected command to run once without retry, got %d lines", count)
	}
}

func TestBrokerServeCLIWithTunnelAndUnixSocket(t *testing.T) {
	stateFile := filepath.Join(t.TempDir(), "state")
	fakeAxon := fakeAxonLauncher(t, stateFile)
	sock := tempBrokerSocket(t)
	workDir := t.TempDir()

	peerCh := make(chan *wsBrokerPeer, 1)
	var gotAuth string
	var gotPath string
	crumbleSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotAuth = r.Header.Get("Authorization")
		gotPath = r.URL.Path
		ws, err := upgradeTestWS(w, r)
		if err != nil {
			return
		}
		peerCh <- newWSBrokerPeer(ws)
	}))
	defer crumbleSrv.Close()

	gliaBin := filepath.Join(t.TempDir(), "glia")
	build := exec.Command("go", "build", "-o", gliaBin, ".")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build glia: %v\n%s", err, string(out))
	}

	srvCmd := exec.Command(gliaBin, "broker", "serve",
		"--socket", sock,
		"--axon", fakeAxon,
		"--cwd", workDir,
		"--crumble-url", crumbleSrv.URL,
		"--control-token", "cli-ctrl-tok",
		"--task-id", "cli-task-99",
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

	var botWS *wsBrokerPeer
	select {
	case botWS = <-peerCh:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for CLI broker serve tunnel: %s", srvStderr.String())
	}
	defer botWS.close()

	if gotPath != "/v1/rescue/tasks/cli-task-99/control" {
		t.Fatalf("CLI tunnel path = %q", gotPath)
	}
	if gotAuth != "Bearer cli-ctrl-tok" {
		t.Fatalf("CLI tunnel auth = %q", gotAuth)
	}

	// Both the outbound WebSocket tunnel and local Unix socket share the same broker lease.
	if r, err := botWS.call(brokerReq{Method: "take_control", Driver: "bot", ExpectedEpoch: 1}); err != nil || r.Error != nil {
		t.Fatalf("CLI WS take_control: err=%v resp=%+v", err, r.Error)
	}
	unixClient := dialBrokerTestClient(t, sock)
	defer unixClient.close()
	wRes, err := unixClient.call(brokerReq{Method: "attach", Role: "watch"})
	if err != nil || wRes.Error != nil {
		t.Fatalf("CLI Unix attach: err=%v resp=%+v", err, wRes.Error)
	}
	if !strings.Contains(string(wRes.Result), `"driver":"bot"`) || !strings.Contains(string(wRes.Result), `"epoch":2`) {
		t.Fatalf("Unix client did not see WS bot's epoch 2 lease: %s", string(wRes.Result))
	}

	// Clean SIGTERM shutdown drops tunnel and exits 0.
	if err := srvCmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatalf("SIGTERM: %v", err)
	}
	waitDone := make(chan error, 1)
	go func() { waitDone <- srvCmd.Wait() }()
	select {
	case err := <-waitDone:
		if err != nil {
			t.Fatalf("glia broker serve exited with error on SIGTERM: %v\n%s", err, srvStderr.String())
		}
		srvCmd.Process = nil
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for SIGTERM exit")
	}

	select {
	case <-botWS.closed:
	case <-time.After(3 * time.Second):
		t.Fatal("tunnel did not close on SIGTERM")
	}
}
