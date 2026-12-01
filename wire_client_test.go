package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// startStubTCPServer binds 127.0.0.1:0 and accepts connections without reading or writing,
// keeping the sockets alive for the Client lifecycle test. The cleanup func drains the listener.
func startStubTCPServer(t *testing.T) (string, int, func()) {
	var stop func()
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("unexpected addr type: %T", ln.Addr())
	}

	var wg sync.WaitGroup
	closed := make(chan struct{})

	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			wg.Add(1)
			go func(c net.Conn) {
				defer wg.Done()
				<-closed
				_ = c.Close()
			}(c)
		}
	}()

	stop = func() {
		close(closed)
		_ = ln.Close()
		wg.Wait()
	}
	return addr.IP.String(), addr.Port, stop
}

func TestClient_DialClose(t *testing.T) {
	host, port, stop := startStubTCPServer(t)
	defer stop()

	target := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 851}
	source := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 30000}

	c, err := Dial(host, port, target, source, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if c == nil {
		t.Fatal("Dial returned nil client without error")
	}
	if c.tx == nil || c.tx.connection == nil {
		t.Fatal("Dial returned client with nil transport")
	}
	if c.ctx == nil {
		t.Fatal("Dial did not initialize ctx")
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestClient_DoubleClose(t *testing.T) {
	host, port, stop := startStubTCPServer(t)
	defer stop()

	target := AMSAddress{}
	source := AMSAddress{}

	c, err := Dial(host, port, target, source, time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
}

func TestClient_DialFailsWhenServerUnreachable(t *testing.T) {
	// Port 1 (TCPMUX) is almost never open; if it is, Dial succeeds and we Close. Asserts
	// only a usable client or a wrapped dial error.
	target := AMSAddress{}
	source := AMSAddress{}
	c, err := Dial("127.0.0.1", 1, target, source, 250*time.Millisecond)
	if err == nil {
		_ = c.Close()
		t.Skip("port 1 unexpectedly accepted connection on this host")
	}
	if !errors.Is(err, CodeTCPDialFailed) || !strings.Contains(err.Error(), "127.0.0.1:1") {
		t.Errorf("Dial error = %v, want %s naming 127.0.0.1:1", err, CodeTCPDialFailed)
	}
}

func TestClient_OptionsApplied(t *testing.T) {
	host, port, stop := startStubTCPServer(t)
	defer stop()

	called := 0
	hookFired := false
	notify := func(context.Context, uint32, uint64, []byte) {
		hookFired = true
	}

	c, err := Dial(
		host, port,
		AMSAddress{}, AMSAddress{},
		3*time.Second,
		WithClientRequestTimeout(7*time.Second),
		WithNotificationHandler(notify),
		ClientOption(func(*Client) { called++ }),
	)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	if c.requestTimeout != 7*time.Second {
		t.Errorf("requestTimeout: want 7s, got %v", c.requestTimeout)
	}
	gotNotify := c.notify.Load() != nil
	if !gotNotify {
		t.Error("notification handler not installed")
	}
	if called != 1 {
		t.Errorf("custom option called %d times, want 1", called)
	}
	// Sanity-check the captured hook is reachable; will be invoked for real
	// in Phase 5.a-dial when recvWorker decodes a notification packet.
	notify(context.Background(), 0, 0, nil)
	if !hookFired {
		t.Error("captured notify ref was not callable")
	}
}

func TestClient_TransportClosedSentinel(t *testing.T) {
	if !errors.Is(ErrTransportClosed, ErrTransportClosed) {
		t.Fatal("ErrTransportClosed must be matchable via errors.Is")
	}
	// No public method returns this yet; the sentinel is declared so downstream wiring has a
	// stable identity.
	wrapped := wrapErr(ErrTransportClosed)
	if !errors.Is(wrapped, ErrTransportClosed) {
		t.Errorf("wrap test: errors.Is failed; wrap was %T", wrapped)
	}
	_ = strconv.Itoa(0) // silence unused import in this trimmed test set
}

// wrapErr is a tiny helper used only by TestClient_TransportClosedSentinel.
// Kept inline to avoid leaking helpers into non-test code.
func wrapErr(err error) error {
	return errWrap{inner: err}
}

type errWrap struct{ inner error }

func (e errWrap) Error() string { return "wrapped: " + e.inner.Error() }
func (e errWrap) Unwrap() error { return e.inner }

// buildAmsTCPHeader builds the 6-byte amsTCPHeader: Reserved(1) + System(1) + Length(4, LE).
func buildAmsTCPHeader(system uint8, length uint32) []byte {
	b := make([]byte, 6)
	b[0] = 0
	b[1] = system
	binary.LittleEndian.PutUint32(b[2:], length)
	return b
}

// TestListen_TwoSequentialPackets verifies that listen() correctly frames
// amsTCPHeader + body across multiple sequential packets. Uses net.Pipe to
// simulate the TCP connection.
func TestListen_TwoSequentialPackets(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	conn := &Session{
		logger:    getDefaultLogger(),
		lifecycle: &sessionLifecycle{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	conn.lifecycle.ctx = ctx
	conn.lifecycle.shutdown = cancel
	conn.client.Store(&Client{tx: &transport{connection: client, systemResponse: make(chan []byte, 2)}, logger: conn.logger, ctx: ctx})
	conn.client.Load().waitGroup.Add(1)

	var listenDone sync.WaitGroup
	listenDone.Add(1)
	go func() {
		defer listenDone.Done()
		conn.client.Load().listen()
	}()

	body1 := []byte{0xAA, 0xBB, 0xCC, 0xDD}
	hdr1 := buildAmsTCPHeader(1, uint32(len(body1)))
	if _, err := server.Write(append(hdr1, body1...)); err != nil {
		t.Fatalf("write packet 1: %v", err)
	}

	body2 := []byte{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08}
	hdr2 := buildAmsTCPHeader(1, uint32(len(body2)))
	if _, err := server.Write(append(hdr2, body2...)); err != nil {
		t.Fatalf("write packet 2: %v", err)
	}

	got1 := <-conn.client.Load().tx.systemResponse
	if !bytes.Equal(got1, body1) {
		t.Errorf("packet 1: got %v, want %v", got1, body1)
	}
	got2 := <-conn.client.Load().tx.systemResponse
	if !bytes.Equal(got2, body2) {
		t.Errorf("packet 2: got %v, want %v", got2, body2)
	}

	cancel()
	server.Close()
	listenDone.Wait()
}

// TestListen_OversizePacketTriggersReconnect verifies that an over-large header.Length
// is rejected and listen() exits without panic or infinite loop. triggerReconnect's
// internals are not exercised — we only verify the goroutine returns.
func TestListen_OversizePacketTriggersReconnect(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	defer client.Close()

	conn := &Session{
		logger:    getDefaultLogger(),
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
	}
	// Mark closed via FSM (legacy closed flag removed in Phase 3.b).
	conn.lifecycle.state.set(SessionStateClosed)
	ctx, cancel := context.WithCancel(context.Background())
	conn.lifecycle.ctx = ctx
	conn.lifecycle.shutdown = cancel
	conn.client.Store(&Client{tx: &transport{connection: client, systemResponse: make(chan []byte, 1)}, logger: conn.logger, ctx: ctx})
	conn.client.Load().waitGroup.Add(1)

	var listenDone sync.WaitGroup
	listenDone.Add(1)
	go func() {
		defer listenDone.Done()
		conn.client.Load().listen()
	}()

	hdr := buildAmsTCPHeader(1, 8*1024*1024) // 8 MB exceeds 4 MB cap
	_, _ = server.Write(hdr)

	done := make(chan struct{})
	go func() {
		listenDone.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Errorf("listen() did not return after oversized header")
	}
}

func TestIsRouteHintErr_EOF(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"bare io.EOF", io.EOF, true},
		{"wrapped io.EOF via fmt.Errorf %w", fmt.Errorf("read failed: %w", io.EOF), true},
		{"deeply wrapped io.EOF", fmt.Errorf("outer: %w", fmt.Errorf("inner: %w", io.EOF)), true},
		{"unrelated error", errors.New("some other error"), false},
		{"nil error", nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := isLikelyMissingRoute(tc.err)
			if got != tc.want {
				t.Errorf("isLikelyMissingRoute(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

func TestIsRouteHintErr_ECONNRESET(t *testing.T) {
	// Simulate a wrapped *net.OpError with syscall.ECONNRESET
	innerErr := &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: &net.OpError{Err: syscall.ECONNRESET},
	}
	wrapped := fmt.Errorf("during listen: %w", innerErr)
	if !isLikelyMissingRoute(wrapped) {
		t.Errorf("isLikelyMissingRoute did not detect ECONNRESET in wrapped *net.OpError")
	}
}

// --- AMS packet encoding ---

func TestEncodePacket(t *testing.T) {
	conn := &Session{
		logger: getDefaultLogger(),
		target: AMSAddress{
			NetID: [6]byte{5, 154, 236, 19, 1, 1},
			Port:  851,
		},
	}
	conn.setSourceAddr(AMSAddress{NetID: [6]byte{192, 168, 1, 100, 1, 1}, Port: 10500})
	conn.client.Store(&Client{tx: &transport{}, logger: conn.logger, target: conn.target, source: conn.sourceAddr()})

	data := []byte{0x01, 0x02, 0x03, 0x04}
	packet, err := conn.client.Load().encode(CommandIDRead, data, 7)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	// TCP header: 6 bytes (Unknown1=0, System=0, Length=32+4=36)
	if len(packet) != 6+32+4 {
		t.Fatalf("packet length = %d, want %d", len(packet), 42)
	}

	// Check TCP header length field
	tcpLen := binary.LittleEndian.Uint32(packet[2:6])
	if tcpLen != 36 {
		t.Errorf("TCP length = %d, want 36", tcpLen)
	}

	// Check AMS header target NetID (starts at offset 6)
	var targetNetID [6]byte
	copy(targetNetID[:], packet[6:12])
	if targetNetID != conn.target.NetID {
		t.Errorf("target NetID = %v, want %v", targetNetID, conn.target.NetID)
	}

	// Target port at offset 12
	targetPort := binary.LittleEndian.Uint16(packet[12:14])
	if targetPort != 851 {
		t.Errorf("target port = %d, want 851", targetPort)
	}

	// Source NetID at offset 14
	var sourceNetID [6]byte
	copy(sourceNetID[:], packet[14:20])
	if sourceNetID != conn.sourceAddr().NetID {
		t.Errorf("source NetID = %v, want %v", sourceNetID, conn.sourceAddr().NetID)
	}

	// Command at offset 22
	cmd := binary.LittleEndian.Uint16(packet[22:24])
	if CommandID(cmd) != CommandIDRead {
		t.Errorf("command = %d, want %d (Read)", cmd, CommandIDRead)
	}

	// State at offset 24 — should be 4 (request)
	state := binary.LittleEndian.Uint16(packet[24:26])
	if state != 4 {
		t.Errorf("state = %d, want 4", state)
	}

	// Data length at offset 26
	dataLen := binary.LittleEndian.Uint32(packet[26:30])
	if dataLen != 4 {
		t.Errorf("data length = %d, want 4", dataLen)
	}

	// InvokeID at offset 34
	invokeID := binary.LittleEndian.Uint32(packet[34:38])
	if invokeID != 7 {
		t.Errorf("invokeID = %d, want 7", invokeID)
	}

	// Payload at offset 38
	if !bytes.Equal(packet[38:], data) {
		t.Errorf("payload = %v, want %v", packet[38:], data)
	}
}

func TestEncodePacket_EmptyData(t *testing.T) {
	conn := &Session{
		logger: getDefaultLogger(),
		target: AMSAddress{NetID: [6]byte{1, 2, 3, 4, 5, 6}, Port: 851},
	}
	conn.setSourceAddr(AMSAddress{NetID: [6]byte{10, 20, 30, 40, 1, 1}, Port: 10500})
	conn.client.Store(&Client{tx: &transport{}, logger: conn.logger, target: conn.target, source: conn.sourceAddr()})

	packet, err := conn.client.Load().encode(CommandIDReadDeviceInfo, nil, 0)
	if err != nil {
		t.Fatalf("encode error: %v", err)
	}

	// 6 (TCP) + 32 (AMS) + 0 (data)
	if len(packet) != 38 {
		t.Fatalf("packet length = %d, want 38", len(packet))
	}

	tcpLen := binary.LittleEndian.Uint32(packet[2:6])
	if tcpLen != 32 {
		t.Errorf("TCP length = %d, want 32", tcpLen)
	}
}

// TestEncodePacket_AllCommands round-trips every supported CommandID and asserts all
// header fields (command, state=request, invokeID, target/source, length) and payload.
// Validates: R-CMD-002 (header layout) per command kind.
func TestEncodePacket_AllCommands(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	target := AMSAddress{NetID: [6]byte{1, 2, 3, 4, 5, 6}, Port: 851}
	source := AMSAddress{NetID: [6]byte{10, 20, 30, 40, 1, 1}, Port: 10500}
	conn := &Session{
		lifecycle: &sessionLifecycle{ctx: ctx},
		logger:    getDefaultLogger(),
		target:    target,
	}
	conn.setSourceAddr(source)
	conn.client.Store(&Client{tx: &transport{}, logger: conn.logger, target: target, source: source})

	commands := []CommandID{
		CommandIDReadDeviceInfo,
		CommandIDRead,
		CommandIDWrite,
		CommandIDReadState,
		CommandIDWriteControl,
		CommandIDAddDeviceNotification,
		CommandIDDeleteDeviceNotification,
		CommandIDReadWrite,
	}

	for i, cmd := range commands {
		invokeID := uint32(100 + i) // distinct per command so we catch swapped fields
		payload := []byte{0xDE, 0xAD, 0xBE, byte(cmd & 0xFF)}
		t.Run(fmt.Sprintf("Command_%d", cmd), func(t *testing.T) {
			packet, err := conn.client.Load().encode(cmd, payload, invokeID)
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			// Layout: 6-byte amsTCPHeader + 32-byte amsHeader + payload.
			if len(packet) != 6+32+len(payload) {
				t.Fatalf("packet length %d, want %d", len(packet), 6+32+len(payload))
			}
			// amsTCPHeader: bytes 0-1 unknown/system (zero), 2-5 length (LE).
			if got := binary.LittleEndian.Uint32(packet[2:6]); got != uint32(32+len(payload)) {
				t.Errorf("TCP length = %d, want %d", got, 32+len(payload))
			}
			// amsHeader at offset 6: target(8) source(8) cmd(2) state(2) length(4) errcode(4) invokeID(4).
			gotTargetNetID := *(*[6]byte)(packet[6 : 6+6])
			if gotTargetNetID != target.NetID {
				t.Errorf("target NetID = %v, want %v", gotTargetNetID, target.NetID)
			}
			gotTargetPort := binary.LittleEndian.Uint16(packet[12:14])
			if gotTargetPort != target.Port {
				t.Errorf("target port = %d, want %d", gotTargetPort, target.Port)
			}
			gotSourceNetID := *(*[6]byte)(packet[14 : 14+6])
			if gotSourceNetID != source.NetID {
				t.Errorf("source NetID = %v, want %v", gotSourceNetID, source.NetID)
			}
			gotSourcePort := binary.LittleEndian.Uint16(packet[20:22])
			if gotSourcePort != source.Port {
				t.Errorf("source port = %d, want %d", gotSourcePort, source.Port)
			}
			if got := binary.LittleEndian.Uint16(packet[22:24]); CommandID(got) != cmd {
				t.Errorf("command = %d, want %d", got, cmd)
			}
			if got := binary.LittleEndian.Uint16(packet[24:26]); got != 4 {
				t.Errorf("state = %d, want 4 (request)", got)
			}
			if got := binary.LittleEndian.Uint32(packet[26:30]); got != uint32(len(payload)) {
				t.Errorf("payload length = %d, want %d", got, len(payload))
			}
			if got := binary.LittleEndian.Uint32(packet[30:34]); got != 0 {
				t.Errorf("error code = %d, want 0", got)
			}
			if got := binary.LittleEndian.Uint32(packet[34:38]); got != invokeID {
				t.Errorf("invokeID = %d, want %d", got, invokeID)
			}
			if !bytes.Equal(packet[38:], payload) {
				t.Errorf("payload bytes = %v, want %v", packet[38:], payload)
			}
		})
	}
}

// --- handleReceive: AMS response routing ---

func TestHandleReceive_RoutesToCorrectChannel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &Session{
		logger: getDefaultLogger(),
	}
	conn.client.Store(&Client{tx: &transport{activeRequests: make(map[uint32]chan amsReply)}, logger: conn.logger, ctx: ctx})

	// Register a response channel for invokeID 42
	ch := make(chan amsReply, 1)
	conn.client.Load().tx.activeRequestLock.Lock()
	conn.client.Load().tx.activeRequests[42] = ch
	conn.client.Load().tx.activeRequestLock.Unlock()

	// Build AMS header + data
	header := AMSHeader{
		Target:    AMSAddress{},
		Source:    AMSAddress{},
		Command:   CommandIDRead,
		State:     5, // response
		Length:    4,
		ErrorCode: 0,
		InvokeID:  42,
	}
	buf := new(bytes.Buffer)
	binary.Write(buf, binary.LittleEndian, &header)
	buf.Write([]byte{0xDE, 0xAD, 0xBE, 0xEF})

	conn.client.Load().handleReceive(ctx, buf.Bytes())

	select {
	case reply := <-ch:
		if reply.amsErr != 0 {
			t.Errorf("amsErr = %v, want 0 for a successful response", reply.amsErr)
		}
		if !bytes.Equal(reply.data, []byte{0xDE, 0xAD, 0xBE, 0xEF}) {
			t.Errorf("response = %v, want [0xDE 0xAD 0xBE 0xEF]", reply.data)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for response")
	}
}

func TestHandleReceive_UnknownInvokeID(_ *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &Session{
		logger: getDefaultLogger(),
	}
	conn.client.Store(&Client{tx: &transport{activeRequests: make(map[uint32]chan amsReply)}, logger: conn.logger, ctx: ctx})

	// No registered channels — should not panic
	header := AMSHeader{
		Command:  CommandIDRead,
		State:    5,
		Length:   2,
		InvokeID: 999,
	}
	buf := new(bytes.Buffer)
	binary.Write(buf, binary.LittleEndian, &header)
	buf.Write([]byte{0x00, 0x00})

	// Should not panic or error
	conn.client.Load().handleReceive(ctx, buf.Bytes())
}

// TestHandleReceive_TooShort pins WHICH branch a sub-header packet takes: the length guard
// is redundant behind binary.Read (ErrUnexpectedEOF), so only the log record ("Error parsing
// header" without the guard) kills the mutant. The guard still protects the data[32:] slice
// against a future header-size change.
func TestHandleReceive_TooShort(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	logs := &testLogHandler{}
	conn := &Session{
		logger: slog.New(logs),
	}
	conn.client.Store(&Client{tx: &transport{activeRequests: make(map[uint32]chan amsReply)}, logger: conn.logger, ctx: ctx})

	// Less than 32 bytes — should return early
	conn.client.Load().handleReceive(ctx, []byte{1, 2, 3, 4, 5})

	if logs.findByAttr("code", string(CodeFrameMalformed)) == nil {
		t.Error("short packet did not hit the length guard; it fell through to header decode")
	}
	if len(conn.client.Load().tx.activeRequests) != 0 {
		t.Errorf("short packet touched activeRequests: %d entries", len(conn.client.Load().tx.activeRequests))
	}
}

// --- hexAttr utility ---

func TestHexAttr(t *testing.T) {
	attr := hexAttr("data", []byte{0xDE, 0xAD, 0xBE, 0xEF})
	if attr.Key != "data" {
		t.Errorf("key = %q, want %q", attr.Key, "data")
	}
	s := attr.Value.String()
	if !strings.Contains(s, "DEADBEEF") && !strings.Contains(s, "deadbeef") {
		t.Errorf("hex string = %q, expected to contain DEADBEEF", s)
	}
}

func TestHexAttr_Empty(t *testing.T) {
	attr := hexAttr("empty", []byte{})
	if attr.Key != "empty" {
		t.Errorf("key = %q, want %q", attr.Key, "empty")
	}
}

// --- startEchoTCPServer: stub echoing AMS Read requests as empty Read-success responses ---

// echoServer reads complete AMS frames and writes back a response with an empty data
// section and the InvokeID preserved. recordFn, if non-nil, sees each received request frame.
type echoServer struct {
	host    string
	port    int
	wg      sync.WaitGroup
	closed  chan struct{}
	ln      net.Listener
	t       *testing.T
	recordF func(frame []byte)
}

func startEchoTCPServer(t *testing.T, recordF func(frame []byte)) *echoServer {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("unexpected addr type: %T", ln.Addr())
	}
	s := &echoServer{
		host:    addr.IP.String(),
		port:    addr.Port,
		closed:  make(chan struct{}),
		ln:      ln,
		t:       t,
		recordF: recordF,
	}
	s.wg.Add(1)
	go s.acceptLoop()
	return s
}

func (s *echoServer) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.wg.Add(1)
		go s.handle(c)
	}
}

func (s *echoServer) handle(c net.Conn) {
	defer s.wg.Done()
	defer c.Close()
	for {
		// Read TCP header (6 bytes): Unknown(1) + System(1) + Length(4 LE)
		hdr := make([]byte, 6, 6+4*1024)
		hdr = hdr[:6]
		if _, err := io.ReadFull(c, hdr); err != nil {
			return
		}
		bodyLen := binary.LittleEndian.Uint32(hdr[2:6])
		if bodyLen > 4*1024*1024 {
			return
		}
		body := make([]byte, bodyLen)
		if _, err := io.ReadFull(c, body); err != nil {
			return
		}
		// AMS header is 32 bytes: Target(8) Source(8) Cmd(2) State(2)
		// Length(4) ErrorCode(4) InvokeID(4).
		if len(body) < 32 {
			return
		}
		frame := make([]byte, 0, len(hdr)+len(body))
		frame = append(frame, hdr...)
		frame = append(frame, body...)
		if s.recordF != nil {
			s.recordF(frame)
		}
		// Response: same header, State=response, Length=0, ErrorCode=0, InvokeID preserved. Always
		// the longer form (ReturnCode + Length=0); extra bytes after the declared Length are OK.
		invokeID := binary.LittleEndian.Uint32(body[28:32])
		cmd := binary.LittleEndian.Uint16(body[16:18])
		respBody := make([]byte, 32+8)
		// Swap target<->source so the response addressing looks plausible.
		copy(respBody[0:8], body[8:16]) // new Target = old Source
		copy(respBody[8:16], body[0:8]) // new Source = old Target
		binary.LittleEndian.PutUint16(respBody[16:18], cmd)
		binary.LittleEndian.PutUint16(respBody[18:20], 5) // State = response
		binary.LittleEndian.PutUint32(respBody[20:24], 8) // Length of payload
		binary.LittleEndian.PutUint32(respBody[24:28], 0) // ErrorCode
		binary.LittleEndian.PutUint32(respBody[28:32], invokeID)
		// Payload is ReturnCode(0) plus zero bytes (Read/WriteRead see Length=0). ReadDeviceInfo
		// (cmd=1) needs a fixed 24-byte payload to satisfy the strict length check.
		if cmd == 1 { // CommandIDReadDeviceInfo
			binary.LittleEndian.PutUint32(respBody[20:24], 24) // declared Length
			respBody = slices.Concat(respBody[:32], make([]byte, 24))
		}
		respHdr := make([]byte, 6, 6+len(respBody))
		respHdr[0] = 0
		respHdr[1] = 0
		binary.LittleEndian.PutUint32(respHdr[2:6], uint32(len(respBody)))
		full := append(respHdr, respBody...) //nolint:gocritic // intentional grow into the pre-allocated capacity.
		if _, err := c.Write(full); err != nil {
			return
		}
	}
}

func (s *echoServer) stop() {
	_ = s.ln.Close()
	close(s.closed)
	// Best-effort wait — accept loop and per-conn handlers exit on Close.
	done := make(chan struct{})
	go func() { s.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}
}

// TestClient_ConcurrentMultiplexing: 100 concurrent Reads on one Client each receive the
// response for their own InvokeID; cross-talk shows as a wrong payload.
// Validates: R-CL-002 (concurrent multiplexing), R-TX-004 (per-invoke ID).
func TestClient_ConcurrentMultiplexing(t *testing.T) {
	srv := startEchoTCPServer(t, nil)
	defer srv.stop()

	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 5*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	const N = 100
	var wg sync.WaitGroup
	errs := make(chan error, N)
	for i := 0; i < N; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Read with length 0 — server returns empty data section, no error.
			_, rerr := c.Read(context.Background(), 0xF003, 0, 0)
			if rerr != nil {
				errs <- rerr
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Errorf("Read returned error: %v", e)
	}
}

// TestClient_ClosedReturnsErrTransportClosed asserts every Client public
// RPC method returns ErrTransportClosed (matched via errors.Is) after Close.
//
// Validates: R-CL-003 (closed Client returns ErrTransportClosed everywhere).
func TestClient_ClosedReturnsErrTransportClosed(t *testing.T) {
	host, port, stop := startStubTCPServer(t)
	defer stop()

	c, err := Dial(host, port, AMSAddress{}, AMSAddress{}, time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	type call struct {
		name string
		fn   func() error
	}
	calls := []call{
		{"Read", func() error { _, e := c.Read(context.Background(), 0, 0, 0); return e }},
		{"Write", func() error { return c.Write(context.Background(), 0, 0, nil) }},
		{"WriteRead", func() error { _, e := c.WriteRead(context.Background(), 0, 0, 0, nil); return e }},
		{"ReadDeviceInfo", func() error { _, e := c.ReadDeviceInfo(context.Background()); return e }},
		{"ReadState", func() error { _, e := c.ReadState(context.Background()); return e }},
		{"GetHandleByName", func() error { _, e := c.GetHandleByName(context.Background(), "X"); return e }},
		{"GetSymbolVersion", func() error { _, e := c.GetSymbolVersion(context.Background()); return e }},
		{"GetSymbolUploadInfo", func() error { _, e := c.GetSymbolUploadInfo(context.Background()); return e }},
		{"AddDeviceNotification", func() error {
			_, e := c.AddDeviceNotification(context.Background(), 0, 0, 0, TransModeNoTransmission, 0, 0)
			return e
		}},
		{"DeleteDeviceNotification", func() error { return c.DeleteDeviceNotification(context.Background(), 1) }},
		{"ReleaseHandle", func() error { return c.ReleaseHandle(context.Background(), 1) }},
		{"SumRead", func() error {
			_, e := c.SumRead(context.Background(), []SumReadRequest{{Group: 1, Length: 1}})
			return e
		}},
		{"SumWrite", func() error {
			_, e := c.SumWrite(context.Background(), []SumWriteRequest{{Group: 1, Data: []byte{0}}})
			return e
		}},
		{"SumAddDeviceNotification", func() error {
			_, e := c.SumAddDeviceNotification(context.Background(), []SumNotificationRequest{{Group: 1, Length: 1}})
			return e
		}},
		{"SumDeleteDeviceNotification", func() error {
			_, e := c.SumDeleteDeviceNotification(context.Background(), []uint32{1})
			return e
		}},
		{"ReadProcessInput", func() error { _, e := c.ReadProcessInput(context.Background(), 0, 1); return e }},
		{"WriteProcessOutput", func() error { return c.WriteProcessOutput(context.Background(), 0, []byte{0}) }},
	}
	for _, tc := range calls {
		err := tc.fn()
		if !errors.Is(err, ErrTransportClosed) {
			t.Errorf("%s: err=%v, want errors.Is(err, ErrTransportClosed)", tc.name, err)
		}
	}
}

// clientWorkerFrames are the entry points of the goroutines startWorkers spawns. Counting
// them in a goroutine dump is independent of unrelated tests, unlike runtime.NumGoroutine.
var clientWorkerFrames = []string{
	"(*Client).listen(",
	"(*Client).transmitWorker(",
	"(*Client).recvWorker(",
}

// countClientWorkers returns how many Client worker goroutines exist right now,
// across the whole process.
func countClientWorkers(t *testing.T) int {
	t.Helper()
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	dump := string(buf)
	total := 0
	for _, frame := range clientWorkerFrames {
		total += strings.Count(dump, frame)
	}
	return total
}

// TestClient_GoroutineCountBoundedAfterClose: Dial spawns 1 listen + 1 transmit +
// recvWorkerCount recv workers and Close ends them all. Pinned on the Client's own worker
// frames and waitGroup, not a global NumGoroutine delta, so it holds under t.Parallel().
// Validates: R-CL-004 (goroutines bounded), R-CL-001 (Close cleans up).
func TestClient_GoroutineCountBoundedAfterClose(t *testing.T) {
	host, port, stop := startStubTCPServer(t)
	defer stop()

	baseline := countClientWorkers(t)

	c, err := Dial(host, port, AMSAddress{}, AMSAddress{}, time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}

	// listen + transmit + recvWorkerCount.
	wantWorkers := 2 + recvWorkerCount
	deadline := time.Now().Add(2 * time.Second)
	started := 0
	for time.Now().Before(deadline) {
		started = countClientWorkers(t) - baseline
		if started >= wantWorkers {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if started < wantWorkers {
		t.Fatalf("after Dial: %d Client worker goroutines started, want %d (baseline %d)",
			started, wantWorkers, baseline)
	}

	// Close waits on the Client's waitGroup, so a worker that ignores its exit signal blocks
	// it forever: bound the wait so the failure lands here with a diagnosis.
	closed := make(chan error, 1)
	go func() { closed <- c.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Close: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close did not return within 10s: its waitGroup never drained, so at least one " +
			"worker ignored ctx.Done / the closed connection")
	}

	// Close's Wait proves registered workers called Done. Polling the frame count also catches
	// an unregistered leaked goroutine and one that has not yet unwound its deferred Done.
	deadline = time.Now().Add(2 * time.Second)
	remaining := 0
	for time.Now().Before(deadline) {
		remaining = countClientWorkers(t) - baseline
		if remaining <= 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if remaining > 0 {
		t.Errorf("after Close: %d Client worker goroutines still running (baseline %d) — workers leaked",
			remaining, baseline)
	}
}

// TestClient_ReleaseHandleWritesToReleaseGroup: ReleaseHandle sends a request to
// GroupSymbolReleaseHandle with the LE-encoded handle as the body.
// Validates: R-CL-006 (ReleaseHandle wraps Write to GroupSymbolReleaseHandle).
func TestClient_ReleaseHandleWritesToReleaseGroup(t *testing.T) {
	var captured [][]byte
	var capMu sync.Mutex
	srv := startEchoTCPServer(t, func(frame []byte) {
		capMu.Lock()
		captured = append(captured, append([]byte{}, frame...))
		capMu.Unlock()
	})
	defer srv.stop()

	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	const handle uint32 = 0xCAFEBABE
	if err := c.ReleaseHandle(context.Background(), handle); err != nil {
		t.Fatalf("ReleaseHandle: %v", err)
	}

	capMu.Lock()
	defer capMu.Unlock()
	if len(captured) == 0 {
		t.Fatal("server never received a frame")
	}
	frame := captured[0]
	// Frame: 6-byte amsTCPHeader + 32-byte amsHeader + payload.
	// amsHeader.Command at offset 6+16 = 22 (2 bytes LE).
	cmd := binary.LittleEndian.Uint16(frame[22:24])
	if CommandID(cmd) != CommandIDWrite {
		t.Errorf("command = %d, want %d (Write)", cmd, CommandIDWrite)
	}
	// Write body layout: Group(4) + Offset(4) + Length(4) + Data(handle=4 bytes).
	bodyStart := 6 + 32
	if len(frame) < bodyStart+16 {
		t.Fatalf("frame too short: %d", len(frame))
	}
	gotGroup := binary.LittleEndian.Uint32(frame[bodyStart : bodyStart+4])
	if gotGroup != uint32(GroupSymbolReleaseHandle) {
		t.Errorf("group = 0x%X, want 0x%X (GroupSymbolReleaseHandle)", gotGroup, uint32(GroupSymbolReleaseHandle))
	}
	gotHandle := binary.LittleEndian.Uint32(frame[bodyStart+12 : bodyStart+16])
	if gotHandle != handle {
		t.Errorf("handle = 0x%X, want 0x%X", gotHandle, handle)
	}
}

// TestClient_OnDropFiresExactlyOnce: closing the socket (net.Pipe server side) must make
// the listen goroutine invoke the SetOnDrop callback exactly once.
// Validates: R-CL-008 (on-drop fires once on synthetic listen failure).
func TestClient_OnDropFiresExactlyOnce(t *testing.T) {
	server, client := net.Pipe()
	defer server.Close()
	// client side will be closed by Client.Close in cleanup.

	var fires atomic.Int32
	c := &Client{
		logger: getDefaultLogger(),
		tx: &transport{
			connection:     client,
			sendChannel:    make(chan []byte),
			systemResponse: make(chan []byte),
			recvQueue:      make(chan []byte, 8),
			activeRequests: map[uint32]chan amsReply{},
		},
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	// A real Session's callback triggers reconnect (canceling ctx); raw clients leave it nil.
	// Count fires AND cancel ctx so transmitWorker exits instead of blocking on sendChannel.
	c.SetOnDrop(func() {
		fires.Add(1)
		c.tx.disconnected.Store(true)
		c.cancel()
	})
	c.startWorkers()

	// Force listen to observe EOF: close server side.
	_ = server.Close()

	// Wait for ALL workers (listen, transmit, recv) to exit.
	done := make(chan struct{})
	go func() { c.waitGroup.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("workers did not exit after server-side close")
	}
	// Listen and transmit may both attempt callOnDrop and production does not gate it; R-CL-008
	// requires exactly-once, so the observed count surfaces a regression.
	got := fires.Load()
	if got != 1 {
		t.Errorf("on-drop fired %d times, want exactly 1 (R-CL-008)", got)
	}
	_ = c.Close()
}

// TestWithOnDrop_RegistersCallback validates the WithOnDrop ClientOption:
// applying the option to a bare Client must install the callback such that
// callOnDrop invokes it. Mirrors the runtime SetOnDrop pathway without
// dialing a transport.
func TestWithOnDrop_RegistersCallback(t *testing.T) {
	called := make(chan struct{}, 1)
	opt := WithOnDrop(func() { called <- struct{}{} })

	// A real transport: callOnDrop marks it down and releases waiters; Dial and NewSession
	// both construct tx.
	c := &Client{tx: &transport{}, dropped: make(chan struct{})}
	opt(c)

	c.callOnDrop()

	select {
	case <-called:
	case <-time.After(time.Second):
		t.Fatal("WithOnDrop callback did not fire via callOnDrop")
	}
}

func TestSystemResponseChannelIsBuffered(t *testing.T) {
	// systemResponse must be buffered (cap >= 1) so a system packet arriving
	// outside a send() window does not stall the listen worker (R-TX-007).
	host, port, stop := startStubTCPServer(t)
	defer stop()

	target := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 851}
	source := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 30000}

	c, err := Dial(host, port, target, source, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	chanCap := cap(c.tx.systemResponse)

	if chanCap < 1 {
		t.Fatalf("systemResponse channel capacity = %d, want >= 1", chanCap)
	}
}

func TestReadProcessInputBit_ByteOffsetOverflow(t *testing.T) {
	c := &Client{}
	_, err := c.ReadProcessInputBit(context.Background(), math.MaxUint32, 0)
	if err == nil {
		t.Fatal("expected error for byteOffset that overflows uint32*8, got nil")
	}
	if !strings.Contains(err.Error(), "overflow") && !strings.Contains(err.Error(), "byteOffset") {
		t.Errorf("expected overflow error mentioning overflow or byteOffset, got: %v", err)
	}
}

func TestWriteProcessOutputBit_ByteOffsetOverflow(t *testing.T) {
	c := &Client{}
	err := c.WriteProcessOutputBit(context.Background(), math.MaxUint32, 0, true)
	if err == nil {
		t.Fatal("expected error for byteOffset that overflows uint32*8, got nil")
	}
	if !strings.Contains(err.Error(), "overflow") && !strings.Contains(err.Error(), "byteOffset") {
		t.Errorf("expected overflow error mentioning overflow or byteOffset, got: %v", err)
	}
}

// TestSetSource_TakesEffectOnTheWire: the Client copies the source AMS address at
// construction, but in local mode the router-assigned address arrives only after the
// handshake (itself a request), so setSource must propagate it to later packets instead
// of the auto-derived placeholder.
func TestSetSource_TakesEffectOnTheWire(t *testing.T) {
	placeholder := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 33333}
	assigned := AMSAddress{NetID: [6]byte{192, 168, 3, 52, 1, 1}, Port: 32905}

	c := &Client{
		tx:     &transport{},
		logger: getDefaultLogger(),
		target: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851},
		source: placeholder,
	}

	before, err := c.encode(CommandIDRead, []byte{1, 2, 3, 4}, 1)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	c.setSource(assigned)
	after, err := c.encode(CommandIDRead, []byte{1, 2, 3, 4}, 2)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}

	// Source AMS address sits after the 6-byte AMS/TCP header and the 8-byte target.
	const sourceOffset = 6 + 8
	gotBefore := before[sourceOffset : sourceOffset+6]
	gotAfter := after[sourceOffset : sourceOffset+6]
	if !bytes.Equal(gotBefore, placeholder.NetID[:]) {
		t.Fatalf("source before = % x, want the placeholder % x — test is reading the wrong offset",
			gotBefore, placeholder.NetID[:])
	}
	if !bytes.Equal(gotAfter, assigned.NetID[:]) {
		t.Errorf("source on the wire = % x after setSource(%v): requests still carry the pre-handshake address, so the PLC "+
			"answers a NetID this session is not using", gotAfter, assigned)
	}
}

// TestReadFrames_SourceRaceWithLocalHandshake: the transport-fault log reads c.source in
// the listen goroutine while the local handshake writes it via setSource (tx.connMu). Both
// overlap since the Client is published before the handshake; the race detector is the
// oracle, the log assertion only proves the branch ran.
func TestReadFrames_SourceRaceWithLocalHandshake(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("unexpected addr type: %T", ln.Addr())
	}
	// The server holds the connection until dropConn, then closes it: readFrames sees io.EOF,
	// which isLikelyMissingRoute accepts, so the log line reading c.source runs.
	dropConn := make(chan struct{})
	served := make(chan struct{})
	go func() {
		defer close(served)
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		<-dropConn
		_ = conn.Close()
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-served
	})

	handler := &testLogHandler{}
	placeholder := AMSAddress{NetID: [6]byte{127, 0, 0, 1, 1, 1}, Port: 33333}
	c, err := Dial(addr.IP.String(), addr.Port, AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851},
		placeholder, time.Second, WithClientLogger(slog.New(handler)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	// Differ in every byte from the placeholder so a torn read is also visible
	// as a value, not only to the detector.
	assigned := AMSAddress{NetID: [6]byte{192, 168, 3, 52, 2, 2}, Port: 32905}
	stop := make(chan struct{})
	var writer sync.WaitGroup
	writer.Add(1)
	go func() {
		defer writer.Done()
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			if i%2 == 0 {
				c.setSource(assigned)
			} else {
				c.setSource(placeholder)
			}
		}
	}()

	close(dropConn)
	deadline := time.Now().Add(2 * time.Second)
	logged := false
	for time.Now().Before(deadline) {
		if handler.findByMessage(codeText(CodeRouteNotServed)) != nil {
			logged = true
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	close(stop)
	writer.Wait()
	if !logged {
		t.Fatal("readFrames never logged the transport-fault line, so the racing read never ran — " +
			"the stub's close did not surface as an isLikelyMissingRoute error")
	}
}

// TestGetSymbol_TraceLogDoesNotRaceNotificationWriter: the trace line at the end of
// getSymbol must not hand the live *symbol to the logger, which reflects over fields that
// updateValue writes under cache.lock from recvWorker. Needs an enabled LevelTrace
// handler (disabled levels skip args); -race is the oracle.
func TestGetSymbol_TraceLogDoesNotRaceNotificationWriter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	srv.onWriteRead(GroupSymbolInfoByNameEx, func(req []byte) []byte {
		name := strings.TrimRight(string(req), "\x00")
		return buildSymbolInfoPayload(name, "INT", "", 0x4040, 0x100, 2, ADSTInt16, 0)
	})
	var nextHandle atomic.Uint32
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		return buildHandlePayload(nextHandle.Add(1))
	})

	sess, client := newWiredTestSession(t, srv)
	// An ENABLED trace handler that actually formats its attrs. io.Discard keeps
	// the output cost off the test, but the reflection over the attr still happens.
	sess.logger = slog.New(slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: LevelTrace})) //nolint:sloglint // must format
	client.SetNotificationHandler(sess.handleNotification)
	ctx := context.Background()

	const symbolName = "MAIN.traced"
	const notifHandle uint32 = 0x0BAD0002
	sym, err := sess.getSymbol(ctx, symbolName)
	if err != nil {
		t.Fatalf("resolving %s: %v", symbolName, err)
	}
	updates := make(chan *Update, 1)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[notifHandle] = activeNotification{Sym: sym, Ch: updates}
	sess.notifications.lock.Unlock()

	sample := make([]byte, 2)
	binary.LittleEndian.PutUint16(sample, 7)
	packet := buildNotificationPacket(notifHandle, 0, sample)

	const (
		readers     = 4
		dispatchers = 4
		iterations  = 200
	)
	var wg sync.WaitGroup
	var readErr atomic.Value

	// Readers — production getSymbol on a cached symbol reaches the trace line.
	for i := 0; i < readers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				got, err := sess.getSymbol(ctx, symbolName)
				switch {
				case err != nil:
					readErr.Store(err)
					return
				case got != sym:
					readErr.Store(fmt.Errorf("getSymbol returned %p, want the cached %p", got, sym))
					return
				}
			}
		}()
	}
	// Writers — production dispatch mutates Value / Valid / LastUpdateTime under cache.lock.
	for i := 0; i < dispatchers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < iterations; j++ {
				if err := sess.drivePacket(ctx, packet); err != nil {
					readErr.Store(fmt.Errorf("drivePacket: %w", err))
					return
				}
			}
		}()
	}

	done := make(chan struct{})
	go func() { wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		t.Fatal("getSymbol / dispatch workers did not finish in 30s — a lock-order inversion, not a race")
	}
	if err, ok := readErr.Load().(error); ok && err != nil {
		t.Fatalf("worker failed: %v", err)
	}
	if !sym.ValueParsed {
		t.Error("no notification sample was ever parsed, so the writer half never ran")
	}
}

// An AMS-level rejection (TC3 in CONFIG answers ErrorCode 6 for the runtime port) reaches the
// caller as that error, not parsed as a body ("unknown error code" for the echoed index group).
func TestHandleReceive_AMSErrorSurfacesAsItself(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	conn := &Session{
		logger: getDefaultLogger(),
	}
	conn.client.Store(&Client{tx: &transport{activeRequests: make(map[uint32]chan amsReply)}, logger: conn.logger, ctx: ctx})

	ch := make(chan amsReply, 1)
	conn.client.Load().tx.activeRequestLock.Lock()
	conn.client.Load().tx.activeRequests[7] = ch
	conn.client.Load().tx.activeRequestLock.Unlock()

	// What a system in CONFIG actually sends: ErrorCode 6, and a body that is the
	// echoed request rather than a response.
	header := AMSHeader{
		Command:   CommandIDRead,
		State:     5,
		Length:    4,
		ErrorCode: uint32(ReturnCodeGlobalTargetPortNotFound),
		InvokeID:  7,
	}
	buf := new(bytes.Buffer)
	if err := binary.Write(buf, binary.LittleEndian, header); err != nil {
		t.Fatalf("write header: %v", err)
	}
	buf.Write([]byte{0x08, 0xF0, 0x00, 0x00}) // 0xF008, the index group, echoed
	conn.client.Load().handleReceive(ctx, buf.Bytes())

	select {
	case reply := <-ch:
		if reply.amsErr != ReturnCodeGlobalTargetPortNotFound {
			t.Errorf("amsErr = %v, want ReturnCodeGlobalTargetPortNotFound: the header's ErrorCode is being discarded", reply.amsErr)
		}
		data, err := reply.payload()
		if err == nil {
			t.Error("payload() returned no error for an AMS-rejected request: the body would be parsed as a response, " +
				"which is how an index group ends up reported as a return code")
		}
		if data != nil {
			t.Errorf("payload() returned %v alongside an AMS error; the body is not a response", data)
		}
		if !errors.Is(err, ReturnCodeGlobalTargetPortNotFound) {
			t.Errorf("error %v does not wrap the code, so callers cannot branch on it", err)
		}
		if !strings.Contains(err.Error(), "target port") {
			t.Errorf("error %q does not name the cause; an operator needs to read 'target port not found', "+
				"which is what a PLC in CONFIG reports for its runtime port", err)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for the reply")
	}
}

// notificationFrame wraps a DeviceNotification payload in the AMS/TCP and AMS
// headers, as it arrives on the socket.
func notificationFrame(payload []byte) []byte {
	ams := make([]byte, 32, 32+len(payload))
	binary.LittleEndian.PutUint16(ams[16:], uint16(CommandIDDeviceNotification))
	binary.LittleEndian.PutUint32(ams[20:], uint32(len(payload)))
	return append(append(buildAmsTCPHeader(0, uint32(32+len(payload))), ams...), payload...)
}

// Samples of one handle reach the handler in the order the PLC sent them, even
// when handling an earlier one takes longer than the gap to the next.
func TestNotifications_DeliveredInOrderPerHandle(t *testing.T) {
	server, conn := net.Pipe()
	defer server.Close()
	defer conn.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := &Client{
		logger: getDefaultLogger(),
		ctx:    ctx,
		cancel: cancel,
		tx: &transport{
			connection:     conn,
			sendChannel:    make(chan []byte),
			systemResponse: make(chan []byte, 1),
			recvQueue:      make(chan []byte, recvQueueSize),
			notifQueue:     make(chan []byte, notifQueueSize),
			activeRequests: map[uint32]chan amsReply{},
		},
	}
	const n = 200
	var mu sync.Mutex
	var got []uint16
	done := make(chan struct{})
	c.SetNotificationHandler(func(_ context.Context, _ uint32, _ uint64, content []byte) {
		v := binary.LittleEndian.Uint16(content)
		if v%10 == 0 {
			time.Sleep(5 * time.Millisecond) // a slow sample must not be overtaken
		}
		mu.Lock()
		got = append(got, v)
		if len(got) == n {
			close(done)
		}
		mu.Unlock()
	})
	c.startWorkers()
	for i := range n {
		if _, err := server.Write(notificationFrame(buildNotificationPacket(7, uint64(i), intSample(uint16(i))))); err != nil {
			t.Fatalf("write frame %d: %v", i, err)
		}
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("not every sample was delivered")
	}
	mu.Lock()
	defer mu.Unlock()
	for i, v := range got {
		if int(v) != i {
			t.Fatalf("sample %d delivered as value %d; order: %v", i, v, got[:min(len(got), i+5)])
		}
	}
}

// A full AMS router mailbox means the PLC is not keeping up; the client names
// that once per interval instead of leaving a bare error code per request.
func TestClient_WarnsOnRouterMailboxFull(t *testing.T) {
	var buf bytes.Buffer
	c := &Client{logger: slog.New(slog.NewTextHandler(&buf, nil))}
	for range 3 {
		c.noteRouterReply(ReturnCodeGlobalInsertMailboxError)
	}
	c.noteRouterReply(ReturnCodeRouterMailboxFull)
	c.noteRouterReply(0)
	if got := strings.Count(buf.String(), "AMS router mailbox is full"); got != 1 {
		t.Errorf("warned %d times, want 1; log: %s", got, buf.String())
	}
}

// listen and transmitWorker can both report the same drop; a raw Client's
// on-drop callback must still run once.
func TestClient_OnDropCallbackRunsOnceForTwoReports(t *testing.T) {
	c := &Client{logger: getDefaultLogger(), dropped: make(chan struct{}), tx: &transport{activeRequests: map[uint32]chan amsReply{}}}
	var fires atomic.Int32
	c.SetOnDrop(func() { fires.Add(1) })

	c.callOnDrop()
	c.callOnDrop()

	if n := fires.Load(); n != 1 {
		t.Errorf("on-drop callback ran %d times, want 1", n)
	}
}

// A reconnect's new connection continues the invoke IDs: a capture of both
// connections never shows the same ID for two requests.
func TestSession_InvokeIDsIncreaseAcrossConnections(t *testing.T) {
	srv := startPipeServer(t)
	newFakeHandlePLC(t, srv, "MAIN.x")
	sess := pipeSession(t, srv, WithAutoReconnect(true), WithoutNotificationHeartbeat())
	t.Cleanup(func() { _ = sess.Close() })
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	first := len(srv.frames())
	srv.closeClientConns()
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("Reconnect: %v", err)
	}
	var last uint32
	for i, f := range srv.frames() {
		if len(f) < 38 {
			continue
		}
		id := binary.LittleEndian.Uint32(f[34:38])
		if id <= last {
			t.Fatalf("frame %d (%d before the reconnect) has invoke ID %d after %d", i, first, id, last)
		}
		last = id
	}
	if len(srv.frames()) <= first {
		t.Fatal("no frames after the reconnect")
	}
}

// refusingPLC is a stub whose sum commands answer "service not supported" and
// counts the single requests a fallback would send instead.
type refusingPLC struct {
	srv     *scriptableServer
	sums    atomic.Int32 // sum requests of any kind
	singles atomic.Int32 // single reads and adds
}

func startRefusingPLC(t *testing.T) (*refusingPLC, *Client) {
	t.Helper()
	p := &refusingPLC{srv: startScriptableServer(t)}
	t.Cleanup(p.srv.stop)
	for _, g := range []Group{
		GroupSumupRead, GroupSumupReadEx, GroupSumupReadEx2, GroupSumupWrite,
		GroupSumupAddDeviceNotification, GroupSumupDeleteDeviceNotification,
	} {
		p.srv.onWriteReadCode(g, func([]byte) (ReturnCode, []byte) {
			p.sums.Add(1)
			return ReturnCodeDeviceServiceNotSupported, nil
		})
	}
	p.srv.onRead(Group(0x4020), func(uint32, uint32, uint32) (ReturnCode, []byte) {
		p.singles.Add(1)
		return ReturnCodeNoErrors, []byte{1, 2}
	})
	p.srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		p.singles.Add(1)
		return addNotifResponse{Handle: 7}
	})
	c, err := Dial(p.srv.host, p.srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return p, c
}

// R-CL-013: the raw Client returns a refused SumRead as it is; it sends no
// other sum read and no single reads.
func TestClient_SumReadRefusalIsReturned(t *testing.T) {
	p, c := startRefusingPLC(t)
	_, err := c.SumRead(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
	if !errors.Is(err, ReturnCodeDeviceServiceNotSupported) {
		t.Errorf("SumRead = %v, want the PLC's refusal", err)
	}
	if s, n := p.sums.Load(), p.singles.Load(); s != 1 || n != 0 {
		t.Errorf("sent %d sum and %d single requests, want 1 and 0", s, n)
	}
}

// R-CL-013: the raw Client sends an in-context mode as asked and returns the
// refusal; it does not add the notification one by one in a standard mode.
func TestClient_SumAddKeepsInContextMode(t *testing.T) {
	p, c := startRefusingPLC(t)
	req := SumNotificationRequest{Group: 0x4020, Length: 2, TransmissionMode: TransModeServerCycle2, CycleTime: 10 * time.Millisecond}
	_, err := c.SumAddDeviceNotification(context.Background(), []SumNotificationRequest{req})
	if !errors.Is(err, ReturnCodeDeviceServiceNotSupported) {
		t.Errorf("SumAddDeviceNotification = %v, want the PLC's refusal", err)
	}
	if n := p.singles.Load(); n != 0 {
		t.Errorf("sent %d single adds, want none", n)
	}
}

// R-CL-013: the raw Client remembers nothing: a refused sum command is sent
// again on the next call.
func TestClient_RemembersNothing(t *testing.T) {
	p, c := startRefusingPLC(t)
	for range 2 {
		_, _ = c.SumRead(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
		_, _ = c.SumWrite(context.Background(), []SumWriteRequest{{Group: 0x4020, Data: []byte{1}}})
		_, _ = c.SumDeleteDeviceNotification(context.Background(), []uint32{7})
	}
	if s := p.sums.Load(); s != 6 {
		t.Errorf("sent %d sum requests over two rounds of three calls, want 6", s)
	}
}

// R-SES-029: the Session's path falls back to single reads where the PLC has
// no sum read, and remembers it for the connection.
func TestSession_SumReadFallsBackToSingles(t *testing.T) {
	p, c := startRefusingPLC(t)
	for range 2 {
		res, err := c.sumReadWithFallback(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
		if err != nil || len(res) != 1 || res[0].Error != ReturnCodeNoErrors {
			t.Fatalf("sumReadWithFallback = %v, %v; want one good result", res, err)
		}
	}
	if s, n := p.sums.Load(), p.singles.Load(); s != 3 || n != 2 {
		t.Errorf("sent %d sum and %d single requests, want 3 (probed once) and 2", s, n)
	}
}

// R-CL-014: an outcome the raw Client returns is not also logged at Warn or
// Error; the caller decides what a refusal means.
func TestClient_ReturnedOutcomesAreNotLogged(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		return addNotifResponse{Error: ReturnCodeDeviceSymbolNoFound}
	})
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode { return ReturnCodeDeviceInvalidSize })
	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second, WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()
	if _, err := c.AddDeviceNotification(context.Background(), 0x4020, 0, 2, TransModeServerOnChange, 0, 0); err == nil {
		t.Fatal("AddDeviceNotification succeeded against a refusing PLC")
	}
	if err := c.DeleteDeviceNotification(context.Background(), 7); err == nil {
		t.Fatal("DeleteDeviceNotification succeeded against a refusing PLC")
	}
	for _, r := range logs.all() {
		if r.Level >= slog.LevelWarn {
			t.Errorf("logged %v %q for an outcome the caller already gets", r.Level, r.Message)
		}
	}
}
