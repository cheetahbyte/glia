package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha1"
	"crypto/tls"
	"encoding/base64"
	"encoding/binary"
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

const (
	wsGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

	wsOpContinuation = 0x0
	wsOpText         = 0x1
	wsOpBinary       = 0x2
	wsOpClose        = 0x8
	wsOpPing         = 0x9
	wsOpPong         = 0xA
)

// brokerTunnelURL builds the Crumble outbound control WebSocket URL from a
// base Crumble URL and Glia task ID, enforcing validateRescueURL rules.
var tunnelRetryMin, tunnelRetryMax = 2 * time.Second, time.Minute

func brokerTunnelURL(rawBaseURL, taskID string) (string, error) {
	baseURL, err := validateRescueURL(rawBaseURL)
	if err != nil {
		return "", err
	}
	tid := strings.TrimSpace(taskID)
	if tid == "" {
		return "", errors.New("task ID is required for broker control tunnel")
	}
	var wsBase string
	switch {
	case strings.HasPrefix(baseURL, "https://"):
		wsBase = "wss://" + strings.TrimPrefix(baseURL, "https://")
	case strings.HasPrefix(baseURL, "http://"):
		wsBase = "ws://" + strings.TrimPrefix(baseURL, "http://")
	default:
		return "", fmt.Errorf("unsupported rescue URL scheme in %q", baseURL)
	}
	return wsBase + "/v1/rescue/tasks/" + url.PathEscape(tid) + "/control", nil
}

func validateBrokerWSURL(rawURL string) (*url.URL, bool, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, false, errors.New("websocket URL is empty")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, false, fmt.Errorf("invalid websocket URL: %w", err)
	}
	scheme := strings.ToLower(u.Scheme)
	var httpEquivalent string
	var useTLS bool
	switch scheme {
	case "wss", "https":
		useTLS = true
		uCopy := *u
		uCopy.Scheme = "https"
		httpEquivalent = uCopy.String()
	case "ws", "http":
		useTLS = false
		uCopy := *u
		uCopy.Scheme = "http"
		httpEquivalent = uCopy.String()
	default:
		return nil, false, fmt.Errorf("unsupported websocket URL scheme %q", u.Scheme)
	}
	if _, err := validateRescueURL(httpEquivalent); err != nil {
		return nil, false, err
	}
	return u, useTLS, nil
}

func wsAcceptKey(secKey string) string {
	h := sha1.New()
	_, _ = io.WriteString(h, secKey)
	_, _ = io.WriteString(h, wsGUID)
	return base64.StdEncoding.EncodeToString(h.Sum(nil))
}

func headerContainsToken(h http.Header, key, token string) bool {
	for _, v := range h.Values(key) {
		for _, part := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(part), token) {
				return true
			}
		}
	}
	return false
}

// wsConn is a minimal RFC 6455 WebSocket client connection implementing
// brokerTransport using only the Go standard library.
type wsConn struct {
	conn net.Conn
	br   *bufio.Reader

	writeMu   sync.Mutex
	closeOnce sync.Once
}

// dialBrokerWS performs an RFC 6455 client handshake to rawURL with
// Authorization: Bearer <token>. Only wss:// (or https://) and loopback
// ws:// (or http://) URLs are permitted.
func dialBrokerWS(ctx context.Context, rawURL, token string) (*wsConn, error) {
	u, useTLS, err := validateBrokerWSURL(rawURL)
	if err != nil {
		return nil, err
	}
	tok, err := validateRescueToken(token)
	if err != nil {
		return nil, err
	}

	host := u.Hostname()
	port := u.Port()
	if port == "" {
		if useTLS {
			port = "443"
		} else {
			port = "80"
		}
	}
	addr := net.JoinHostPort(host, port)

	var dialer net.Dialer
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial broker websocket %s: %w", addr, err)
	}

	conn := rawConn
	if useTLS {
		tlsConn := tls.Client(rawConn, &tls.Config{
			ServerName: host,
			MinVersion: tls.VersionTLS12,
		})
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("tls handshake %s: %w", addr, err)
		}
		conn = tlsConn
	}

	stopWatch := context.AfterFunc(ctx, func() {
		_ = conn.Close()
	})
	defer stopWatch()

	if dl, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(dl)
		defer func() { _ = conn.SetDeadline(time.Time{}) }()
	}

	var keyBytes [16]byte
	if _, err := rand.Read(keyBytes[:]); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("generate websocket key: %w", err)
	}
	secKey := base64.StdEncoding.EncodeToString(keyBytes[:])

	reqURI := u.RequestURI()
	if reqURI == "" {
		reqURI = "/"
	}
	hostHeader := u.Host
	if hostHeader == "" {
		hostHeader = addr
	}

	var reqBuf bytes.Buffer
	fmt.Fprintf(&reqBuf, "GET %s HTTP/1.1\r\n", reqURI)
	fmt.Fprintf(&reqBuf, "Host: %s\r\n", hostHeader)
	reqBuf.WriteString("Upgrade: websocket\r\n")
	reqBuf.WriteString("Connection: Upgrade\r\n")
	fmt.Fprintf(&reqBuf, "Sec-WebSocket-Key: %s\r\n", secKey)
	reqBuf.WriteString("Sec-WebSocket-Version: 13\r\n")
	fmt.Fprintf(&reqBuf, "Authorization: Bearer %s\r\n", tok)
	reqBuf.WriteString("\r\n")

	if _, err := conn.Write(reqBuf.Bytes()); err != nil {
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("write websocket upgrade request: %w", err)
	}

	br := bufio.NewReaderSize(conn, 64*1024)
	dummyReq := &http.Request{Method: http.MethodGet}
	resp, err := http.ReadResponse(br, dummyReq)
	if err != nil {
		_ = conn.Close()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("read websocket upgrade response: %w", err)
	}
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		_ = resp.Body.Close()
		_ = conn.Close()
		return nil, fmt.Errorf("websocket upgrade failed: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if !strings.EqualFold(strings.TrimSpace(resp.Header.Get("Upgrade")), "websocket") {
		_ = conn.Close()
		return nil, fmt.Errorf("websocket upgrade failed: invalid Upgrade header %q", resp.Header.Get("Upgrade"))
	}
	if !headerContainsToken(resp.Header, "Connection", "upgrade") {
		_ = conn.Close()
		return nil, fmt.Errorf("websocket upgrade failed: invalid Connection header %q", resp.Header.Get("Connection"))
	}
	expectedAccept := wsAcceptKey(secKey)
	if got := strings.TrimSpace(resp.Header.Get("Sec-WebSocket-Accept")); got != expectedAccept {
		_ = conn.Close()
		return nil, fmt.Errorf("websocket upgrade failed: invalid Sec-WebSocket-Accept")
	}

	return &wsConn{
		conn: conn,
		br:   br,
	}, nil
}

func (ws *wsConn) readFrame() (fin bool, opcode byte, payload []byte, err error) {
	var hdr [2]byte
	if _, err := io.ReadFull(ws.br, hdr[:]); err != nil {
		return false, 0, nil, err
	}
	fin = (hdr[0] & 0x80) != 0
	if hdr[0]&0x70 != 0 {
		return false, 0, nil, errors.New("websocket protocol error: non-zero RSV bits")
	}
	opcode = hdr[0] & 0x0F
	masked := (hdr[1] & 0x80) != 0
	if masked {
		return false, 0, nil, errors.New("websocket protocol error: server frame must not be masked")
	}

	payloadLen := uint64(hdr[1] & 0x7F)
	switch payloadLen {
	case 126:
		var ext [2]byte
		if _, err := io.ReadFull(ws.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		payloadLen = uint64(binary.BigEndian.Uint16(ext[:]))
	case 127:
		var ext [8]byte
		if _, err := io.ReadFull(ws.br, ext[:]); err != nil {
			return false, 0, nil, err
		}
		if ext[0]&0x80 != 0 {
			return false, 0, nil, errors.New("websocket protocol error: 64-bit length MSB must be zero")
		}
		payloadLen = binary.BigEndian.Uint64(ext[:])
	}

	if opcode >= 0x8 {
		if !fin || payloadLen > 125 {
			return false, 0, nil, errors.New("websocket protocol error: invalid control frame")
		}
	}
	if payloadLen > brokerMaxFrameBytes {
		return false, 0, nil, fmt.Errorf("websocket frame too large: %d bytes", payloadLen)
	}

	if payloadLen == 0 {
		return fin, opcode, nil, nil
	}
	payload = make([]byte, payloadLen)
	if _, err := io.ReadFull(ws.br, payload); err != nil {
		return false, 0, nil, err
	}
	return fin, opcode, payload, nil
}

// ReadMessage reads the next complete WebSocket text message, transparently
// answering Ping frames with Pong and closing cleanly on Close frames.
func (ws *wsConn) ReadMessage() ([]byte, error) {
	var msgBuf []byte
	inFrag := false

	for {
		fin, opcode, payload, err := ws.readFrame()
		if err != nil {
			return nil, err
		}

		switch opcode {
		case wsOpPing:
			if err := ws.writeFrame(wsOpPong, payload); err != nil {
				return nil, err
			}
			continue

		case wsOpPong:
			continue

		case wsOpClose:
			// Echo close status code if present (best-effort) then close cleanly.
			var closePayload []byte
			if len(payload) >= 2 {
				closePayload = payload[:2]
			}
			_ = ws.writeFrame(wsOpClose, closePayload)
			_ = ws.Close()
			return nil, io.EOF

		case wsOpText:
			if inFrag {
				return nil, errors.New("websocket protocol error: unexpected text frame during fragmentation")
			}
			if fin {
				return payload, nil
			}
			inFrag = true
			msgBuf = append(msgBuf[:0], payload...)

		case wsOpContinuation:
			if !inFrag {
				return nil, errors.New("websocket protocol error: unexpected continuation frame")
			}
			if uint64(len(msgBuf))+uint64(len(payload)) > brokerMaxFrameBytes {
				return nil, errors.New("websocket message exceeds maximum size")
			}
			msgBuf = append(msgBuf, payload...)
			if fin {
				return msgBuf, nil
			}

		case wsOpBinary:
			return nil, errors.New("websocket protocol error: binary frames are not supported")

		default:
			return nil, fmt.Errorf("websocket protocol error: unknown opcode 0x%x", opcode)
		}
	}
}

// writeFrame writes a single masked client-to-server RFC 6455 frame.
func (ws *wsConn) writeFrame(opcode byte, payload []byte) error {
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return fmt.Errorf("generate websocket mask: %w", err)
	}

	n := len(payload)
	var hdrLen int
	switch {
	case n <= 125:
		hdrLen = 2 + 4
	case n <= 65535:
		hdrLen = 2 + 2 + 4
	default:
		hdrLen = 2 + 8 + 4
	}

	frame := make([]byte, hdrLen+n)
	frame[0] = 0x80 | (opcode & 0x0F) // FIN=1, RSV=0
	offset := 2
	switch {
	case n <= 125:
		frame[1] = 0x80 | byte(n)
	case n <= 65535:
		frame[1] = 0x80 | 126
		binary.BigEndian.PutUint16(frame[2:4], uint16(n))
		offset = 4
	default:
		frame[1] = 0x80 | 127
		binary.BigEndian.PutUint64(frame[2:10], uint64(n))
		offset = 10
	}
	copy(frame[offset:offset+4], mask[:])
	offset += 4
	for i := range n {
		frame[offset+i] = payload[i] ^ mask[i&3]
	}

	ws.writeMu.Lock()
	defer ws.writeMu.Unlock()
	_, err := ws.conn.Write(frame)
	return err
}

func (ws *wsConn) WriteMessage(data []byte) error {
	return ws.writeFrame(wsOpText, data)
}

func (ws *wsConn) SetWriteDeadline(dl time.Time) error {
	return ws.conn.SetWriteDeadline(dl)
}

func (ws *wsConn) Close() error {
	var err error
	ws.closeOnce.Do(func() {
		err = ws.conn.Close()
	})
	return err
}

// AttachTunnel dials Crumble's outbound control WebSocket endpoint and attaches
// it to the broker using the exact same lease, fencing, watch, and broadcast
// logic as local Unix socket clients. Never retries on disconnect or broker loss.
func (b *controlBroker) AttachTunnel(ctx context.Context, rawURL, taskID, token string) error {
	if b.isClosed() {
		return errors.New("sandbox_lost: broker closed")
	}
	wsURL, err := brokerTunnelURL(rawURL, taskID)
	if err != nil {
		return err
	}
	ws, err := dialBrokerWS(ctx, wsURL, token)
	if err != nil {
		return err
	}

	stopWatch := context.AfterFunc(ctx, func() {
		_ = ws.Close()
	})
	b.connWG.Add(1)
	go func() {
		defer stopWatch()
		b.handleStream(ws)
	}()
	return nil
}

// maintainTunnel keeps the outbound tunnel to Crumble open: it connects,
// serves it until it closes, and connects again, until ctx ends. Without the
// tunnel a bot cannot take the task over, but the task itself goes on, so a
// Crumble that cannot be reached must not stop the broker.
func (b *controlBroker) maintainTunnel(ctx context.Context, rawURL, taskID, token string) {
	wsURL, err := brokerTunnelURL(rawURL, taskID)
	if err != nil {
		fmt.Fprintln(os.Stderr, "control tunnel:", err)
		return
	}
	wait := tunnelRetryMin
	for ctx.Err() == nil && !b.isClosed() {
		ws, err := dialBrokerWS(ctx, wsURL, token)
		if err == nil {
			wait = tunnelRetryMin
			stopWatch := context.AfterFunc(ctx, func() { _ = ws.Close() })
			b.connWG.Add(1)
			b.handleStream(ws)
			stopWatch()
		} else {
			fmt.Fprintln(os.Stderr, "control tunnel:", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-b.closedCh:
			return
		case <-time.After(wait):
		}
		if wait *= 2; wait > tunnelRetryMax {
			wait = tunnelRetryMax
		}
	}
}
