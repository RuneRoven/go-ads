package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// scriptableServer is a programmable wire-level ADS PLC stub: handlers are keyed by
// (CommandID, group); unregistered pairs get ReturnCodeDeviceServiceNotSupported.

// addNotifRequest mirrors the wire-level AddDeviceNotification payload.
type addNotifRequest struct {
	Group     uint32
	Offset    uint32
	Length    uint32
	TransMode uint32
	MaxDelay  uint32 // 100ns units
	CycleTime uint32 // 100ns units
}

// addNotifResponse is what the test handler returns for AddDeviceNotification.
type addNotifResponse struct {
	Handle uint32
	Error  ReturnCode
}

// sumNotifResponse — per-item response for SumAddDeviceNotification.
type sumNotifResponse struct {
	Error  ReturnCode
	Handle uint32
}

type (
	writeReadHandler func(req []byte) []byte
	// writeReadCodeHandler is a writeReadHandler that can refuse with an ADS code.
	writeReadCodeHandler func(req []byte) (ReturnCode, []byte)
	writeHandler         func(group uint32, offset uint32, data []byte) ReturnCode
	readHandler          func(group uint32, offset uint32, length uint32) (ReturnCode, []byte)
)

type scriptableServer struct {
	host string
	port int
	ln   net.Listener
	wg   sync.WaitGroup

	stopOnce sync.Once
	// quit is closed by stop() so a handler parked in an injected delay leaves
	// immediately instead of costing stop()'s full 2s wait cap.
	quit chan struct{}

	// dropAlwaysMu guards dropAlways and is deliberately NOT s.mu: dispatch holds s.mu for
	// the whole handler, which would stall the accepts the dropConnAlways test counts.
	dropAlwaysMu sync.Mutex
	// dropAlways implements dropConnAlways: close the connection on EVERY occurrence of a
	// command until cleared. dropConnAfter disarms after one firing, so it cannot do this.
	dropAlways map[CommandID]bool

	mu sync.Mutex // guards every field below

	// conns are the accepted client connections, tracked so stop() can close them;
	// otherwise each handle() goroutine blocks in io.ReadFull until the client hangs up.
	conns  map[net.Conn]struct{}
	closed bool

	// Per-cmd dispatch tables. key (group) used for Read/Write/WriteRead.
	writeReadHandlers map[uint32]writeReadHandler
	writeReadCodes    map[uint32]writeReadCodeHandler
	writeHandlers     map[uint32]writeHandler
	readHandlers      map[uint32]readHandler

	addNotifFn func(req addNotifRequest) addNotifResponse
	// sumReadWriteFn answers GroupSumupReadWrite (0xF082) and, unlike
	// writeReadHandlers, sees the item count the request carries in its offset.
	sumReadWriteFn func(count uint32, req []byte) (ReturnCode, []byte)
	deleteNotifFn  func(handle uint32) ReturnCode

	// Optional artificial latency, keyed by (cmd, group). For commands that
	// don't carry a group (AddDeviceNotification etc.) the group is 0.
	delays map[delayKey]time.Duration

	// dropAfter/dropSeen implement dropConnAfter: close the connection instead
	// of answering the nth occurrence of a command.
	dropAfter map[CommandID]int
	dropSeen  map[CommandID]int

	// amsErrAfter/amsErrCode/amsErrSeen implement amsErrorAfter: answer the nth and later
	// occurrences with an AMS-header ErrorCode (a TwinCAT system in CONFIG).
	amsErrAfter map[CommandID]int
	amsErrCode  map[CommandID]uint32
	amsErrSeen  map[CommandID]int

	// closeAfterReply implements answerThenClose: answer the nth occurrence normally,
	// then close (route-idle close, runtime restart or RST).
	closeAfterReply map[CommandID]int

	// adsState is what ReadState reports; zero means RUN. Lets a test put the stub
	// "in CONFIG" the way a real system service reports it.
	adsState  ADSState
	replySeen map[CommandID]int

	// Recorded inbound frames (full bytes including TCP header).
	frameBuf [][]byte

	// acceptCount is outside mu on purpose: a reconnect-storm test reads it while
	// the accept loop is running.
	acceptCount atomic.Int64

	// peerAddr, when set, makes the stub answer on a connection it opens to that address,
	// as a TC/RTOS device does for a registered route. Requests still arrive on the client's.
	peerAddr atomic.Pointer[string]
	peerMu   sync.Mutex
	peerConn net.Conn

	// unanswered counts requests with no peer connection up yet. A counter, not t.Logf:
	// this goroutine can outlive the test, and logging after it returns kills the binary.
	unanswered atomic.Int64
}

type delayKey struct {
	cmd   CommandID
	group uint32 // 0 for non-group cmds
}

func startScriptableServer(t *testing.T) *scriptableServer {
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
	s := newScriptableServer()
	s.host, s.port, s.ln = addr.IP.String(), addr.Port, ln
	s.wg.Add(1)
	go s.acceptLoop()
	// Callers usually `defer srv.stop()`, but this covers an early t.Fatalf; stop() is idempotent.
	t.Cleanup(s.stop)
	return s
}

// startPipeServer is a fake PLC with no listener: each pipe() is one connection.
// No socket means a synctest bubble can run it on fake time.
func startPipeServer(t *testing.T) *scriptableServer {
	t.Helper()
	s := newScriptableServer()
	s.host, s.port = "pipe", 48898
	t.Cleanup(s.stop)
	return s
}

// pipe returns the client end of a new in-memory connection the server serves.
func (s *scriptableServer) pipe() (net.Conn, error) {
	client, server := net.Pipe()
	s.acceptCount.Add(1)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = client.Close()
		_ = server.Close()
		return nil, net.ErrClosed
	}
	s.conns[server] = struct{}{}
	s.mu.Unlock()
	s.wg.Add(1)
	go s.handle(server)
	return client, nil
}

func newScriptableServer() *scriptableServer {
	return &scriptableServer{
		writeReadHandlers: map[uint32]writeReadHandler{},
		writeReadCodes:    map[uint32]writeReadCodeHandler{},
		writeHandlers:     map[uint32]writeHandler{},
		readHandlers:      map[uint32]readHandler{},
		delays:            map[delayKey]time.Duration{},
		conns:             map[net.Conn]struct{}{},
		dropAlways:        map[CommandID]bool{},
		quit:              make(chan struct{}),
	}
}

// stop closes the listener and every accepted connection, then waits for the
// goroutines. Idempotent: callers both `defer srv.stop()` and get a t.Cleanup.
func (s *scriptableServer) stop() {
	s.stopOnce.Do(func() {
		close(s.quit) // first: releases any handler sitting in an injected delay
		s.peerMu.Lock()
		if s.peerConn != nil {
			_ = s.peerConn.Close()
			s.peerConn = nil
		}
		s.peerMu.Unlock()
		if s.ln != nil {
			_ = s.ln.Close()
		}
		s.mu.Lock()
		s.closed = true
		for c := range s.conns {
			_ = c.Close()
		}
		s.conns = map[net.Conn]struct{}{}
		s.mu.Unlock()
		done := make(chan struct{})
		go func() { s.wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(2 * time.Second):
		}
	})
}

// liveConns counts the connections the server holds open.
func (s *scriptableServer) liveConns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}

// closeClientConns closes every accepted client connection and leaves the listener up
// so the next dial is served; stop() also closes the listener.
func (s *scriptableServer) closeClientConns() {
	s.mu.Lock()
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.Close()
	}
}

// onWriteRead registers a handler for the given group on CommandIDReadWrite.
func (s *scriptableServer) onWriteRead(group Group, fn writeReadHandler) {
	s.mu.Lock()
	s.writeReadHandlers[uint32(group)] = fn
	s.mu.Unlock()
}

// onWriteReadCode registers a WriteRead handler that answers with its own ADS
// code; it takes precedence over onWriteRead for the group.
func (s *scriptableServer) onWriteReadCode(group Group, fn writeReadCodeHandler) {
	s.mu.Lock()
	s.writeReadCodes[uint32(group)] = fn
	s.mu.Unlock()
}

// onSumReadWrite registers the GroupSumupReadWrite (0xF082) handler.
func (s *scriptableServer) onSumReadWrite(fn func(count uint32, req []byte) (ReturnCode, []byte)) {
	s.mu.Lock()
	s.sumReadWriteFn = fn
	s.mu.Unlock()
}

// onWrite registers a handler for the given group on CommandIDWrite.
func (s *scriptableServer) onWrite(group Group, fn writeHandler) {
	s.mu.Lock()
	s.writeHandlers[uint32(group)] = fn
	s.mu.Unlock()
}

// onRead registers a handler for the given group on CommandIDRead.
func (s *scriptableServer) onRead(group Group, fn readHandler) {
	s.mu.Lock()
	s.readHandlers[uint32(group)] = fn
	s.mu.Unlock()
}

// onAddDeviceNotification registers the AddDeviceNotification handler.
func (s *scriptableServer) onAddDeviceNotification(fn func(req addNotifRequest) addNotifResponse) {
	s.mu.Lock()
	s.addNotifFn = fn
	s.mu.Unlock()
}

// onDeleteDeviceNotification registers the DeleteDeviceNotification handler.
func (s *scriptableServer) onDeleteDeviceNotification(fn func(handle uint32) ReturnCode) {
	s.mu.Lock()
	s.deleteNotifFn = fn
	s.mu.Unlock()
}

// delayBefore injects latency for a (cmd, group) before the handler runs. Pass group=0
// for commands without an index group (notifications, ReadDeviceInfo, ReadState).
func (s *scriptableServer) setADSState(state ADSState) {
	s.mu.Lock()
	s.adsState = state
	s.mu.Unlock()
}

func (s *scriptableServer) delayBefore(cmd CommandID, group uint32, d time.Duration) {
	s.mu.Lock()
	s.delays[delayKey{cmd: cmd, group: group}] = d
	s.mu.Unlock()
}

// dropConnAlways closes the connection instead of answering any occurrence of cmd while
// armed. The listener stays up, so redials are observable via accepts(). Sticky.
func (s *scriptableServer) dropConnAlways(cmd CommandID) {
	s.dropAlwaysMu.Lock()
	s.dropAlways[cmd] = true
	s.dropAlwaysMu.Unlock()
}

// droppingAlways reports whether cmd is currently armed for a sticky drop.
func (s *scriptableServer) droppingAlways(cmd CommandID) bool {
	s.dropAlwaysMu.Lock()
	defer s.dropAlwaysMu.Unlock()
	return s.dropAlways[cmd]
}

// frames returns a snapshot of every fully-received inbound frame.
func (s *scriptableServer) frames() [][]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([][]byte, len(s.frameBuf))
	copy(out, s.frameBuf)
	return out
}

// accepts reports how many TCP connections the stub has accepted. A reconnect
// loop that keeps dialing shows up here even when it never gets a reply.
func (s *scriptableServer) accepts() int {
	return int(s.acceptCount.Load())
}

func (s *scriptableServer) acceptLoop() {
	defer s.wg.Done()
	for {
		c, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.acceptCount.Add(1)
		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			_ = c.Close()
			return
		}
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go s.handle(c)
	}
}

func (s *scriptableServer) handle(c net.Conn) {
	defer s.wg.Done()
	defer c.Close()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
	for {
		hdr := make([]byte, 6)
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
		if len(body) < 32 {
			return
		}
		frame := append(append([]byte{}, hdr...), body...)
		s.mu.Lock()
		s.frameBuf = append(s.frameBuf, frame)
		s.mu.Unlock()

		cmd := CommandID(binary.LittleEndian.Uint16(body[16:18]))
		invokeID := binary.LittleEndian.Uint32(body[28:32])
		payload := body[32:] // ADS request payload

		// Decode group for cmds that carry one. Read/Write/WriteRead all
		// start with Group(4) Offset(4) ...
		var group uint32
		switch cmd {
		case CommandIDRead, CommandIDWrite, CommandIDReadWrite:
			if len(payload) >= 4 {
				group = binary.LittleEndian.Uint32(payload[0:4])
			}
		default:
		}

		// Honor any registered delay before dispatching.
		s.mu.Lock()
		if d := s.delays[delayKey{cmd: cmd, group: group}]; d > 0 {
			s.mu.Unlock()
			// Interruptible: tests inject hour-long delays to hold a request in
			// flight, and stop() must not have to outwait them.
			select {
			case <-time.After(d):
			case <-s.quit:
				return
			}
		} else {
			s.mu.Unlock()
		}

		// Sticky drop first, and under its own lock: this is the "the PLC will not
		// serve this route yet" shape, which repeats until the test says otherwise.
		if s.droppingAlways(cmd) {
			return // deferred c.Close() drops it
		}

		// Drop the connection instead of answering once the configured count is seen: the
		// client sees EOF on a request it already sent.
		s.mu.Lock()
		dropAt, armed := s.dropAfter[cmd]
		if armed {
			s.dropSeen[cmd]++
			if s.dropSeen[cmd] >= dropAt {
				delete(s.dropAfter, cmd)
				s.mu.Unlock()
				return // deferred c.Close() drops it
			}
		}
		s.mu.Unlock()

		// Answer with an AMS-header ErrorCode from the nth occurrence onward. Sticky: a system in
		// CONFIG does not recover. The handler still runs so tests can count requests.
		s.mu.Lock()
		var amsErr uint32
		if amsErrAt, armed := s.amsErrAfter[cmd]; armed {
			s.amsErrSeen[cmd]++
			if s.amsErrSeen[cmd] >= amsErrAt {
				amsErr = s.amsErrCode[cmd]
			}
		}
		s.mu.Unlock()

		respPayload := s.dispatch(cmd, group, payload)
		out, werr := s.responseWriter(c)
		if werr != nil {
			// The request was processed but the answer cannot be delivered yet. The client
			// connection stays open: closing it would look like a transport drop.
			s.unanswered.Add(1)
			continue
		}
		if err := writeResponse(out, body, cmd, invokeID, respPayload, amsErr); err != nil {
			// A failed write to the stub's own peer connection must invalidate the cached conn,
			// or every later response goes nowhere.
			s.discardPeerConn(out)
			return
		}

		// Answer-then-close: the reply is already on the wire; dropping the
		// connection now races the client's own response delivery.
		s.mu.Lock()
		closeAt, armed2 := s.closeAfterReply[cmd]
		if armed2 {
			s.replySeen[cmd]++
			if s.replySeen[cmd] >= closeAt {
				delete(s.closeAfterReply, cmd)
				s.mu.Unlock()
				return // deferred c.Close()
			}
		}
		s.mu.Unlock()
	}
}

// answerViaPeerConnection makes the stub deliver every response over a connection
// it opens to addr, leaving the client's own connection silent.
func (s *scriptableServer) answerViaPeerConnection(addr string) {
	a := addr
	s.peerAddr.Store(&a)
}

// responseWriter returns the client's connection, or the stub's own connection to the
// client when answerViaPeerConnection is armed.
func (s *scriptableServer) responseWriter(client net.Conn) (net.Conn, error) {
	addr := s.peerAddr.Load()
	if addr == nil {
		return client, nil
	}
	s.peerMu.Lock()
	defer s.peerMu.Unlock()
	if s.peerConn != nil {
		return s.peerConn, nil
	}
	dialer := net.Dialer{Timeout: 2 * time.Second}
	c, err := dialer.DialContext(context.Background(), "tcp4", *addr)
	if err != nil {
		return nil, err
	}
	s.peerConn = c
	return c, nil
}

// discardPeerConn drops the cached peer connection if it is the one that failed.
// Compares identity: another goroutine may already have replaced it.
func (s *scriptableServer) discardPeerConn(failed net.Conn) {
	s.peerMu.Lock()
	defer s.peerMu.Unlock()
	if s.peerConn != nil && s.peerConn == failed {
		_ = s.peerConn.Close()
		s.peerConn = nil
	}
}

// answerThenClose answers the nth occurrence of cmd (1-based) and then closes
// the connection, then disarms.
func (s *scriptableServer) answerThenClose(cmd CommandID, n int) {
	s.mu.Lock()
	if s.closeAfterReply == nil {
		s.closeAfterReply = map[CommandID]int{}
		s.replySeen = map[CommandID]int{}
	}
	s.closeAfterReply[cmd] = n
	s.replySeen[cmd] = 0
	s.mu.Unlock()
}

// dropConnAfter closes the connection without answering the nth occurrence of cmd
// (1-based), then disarms. Lands a transport failure mid-operation.
func (s *scriptableServer) dropConnAfter(cmd CommandID, n int) {
	s.mu.Lock()
	if s.dropAfter == nil {
		s.dropAfter = map[CommandID]int{}
		s.dropSeen = map[CommandID]int{}
	}
	s.dropAfter[cmd] = n
	s.dropSeen[cmd] = 0
	s.mu.Unlock()
}

// amsErrorAfter answers the nth occurrence of cmd (1-based) and all later ones with code
// in the AMS ErrorCode field (a runtime-port request in CONFIG answers 0x06). Never disarms.
func (s *scriptableServer) amsErrorAfter(cmd CommandID, n int, code ReturnCode) {
	s.mu.Lock()
	if s.amsErrAfter == nil {
		s.amsErrAfter = map[CommandID]int{}
		s.amsErrCode = map[CommandID]uint32{}
		s.amsErrSeen = map[CommandID]int{}
	}
	s.amsErrAfter[cmd] = n
	s.amsErrCode[cmd] = uint32(code)
	s.amsErrSeen[cmd] = 0
	s.mu.Unlock()
}

func (s *scriptableServer) dispatch(cmd CommandID, group uint32, payload []byte) []byte {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch cmd {
	case CommandIDReadWrite:
		// payload: Group(4) Offset(4) ReadLen(4) WriteLen(4) Data...
		if fn := s.sumReadWriteFn; fn != nil && group == uint32(GroupSumupReadWrite) {
			if len(payload) < 16 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			count := binary.LittleEndian.Uint32(payload[4:8])
			writeLen := binary.LittleEndian.Uint32(payload[12:16])
			if uint64(16+writeLen) > uint64(len(payload)) {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			rc, data := fn(count, payload[16:16+writeLen])
			return buildReadResponse(rc, data)
		}
		if fn := s.writeReadCodes[group]; fn != nil {
			if len(payload) < 16 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			writeLen := binary.LittleEndian.Uint32(payload[12:16])
			if uint64(16+writeLen) > uint64(len(payload)) {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			rc, data := fn(payload[16 : 16+writeLen])
			return buildReadResponse(rc, data)
		}
		if fn := s.writeReadHandlers[group]; fn != nil {
			if len(payload) < 16 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			writeLen := binary.LittleEndian.Uint32(payload[12:16])
			if uint64(16+writeLen) > uint64(len(payload)) {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			req := payload[16 : 16+writeLen]
			data := fn(req)
			return buildReadResponse(ReturnCodeNoErrors, data)
		}
		// A PLC answers a group it does not serve with a full reply carrying
		// 0x701, which is what makes a client move on to its next sum command.
		return buildReadResponse(ReturnCodeDeviceServiceNotSupported, nil)

	case CommandIDRead:
		// payload: Group(4) Offset(4) Length(4)
		if fn := s.readHandlers[group]; fn != nil {
			if len(payload) < 12 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			offset := binary.LittleEndian.Uint32(payload[4:8])
			length := binary.LittleEndian.Uint32(payload[8:12])
			rc, data := fn(group, offset, length)
			return buildReadResponse(rc, data)
		}
		return respondErrorBytes(ReturnCodeDeviceServiceNotSupported)

	case CommandIDWrite:
		// payload: Group(4) Offset(4) Length(4) Data...
		if fn := s.writeHandlers[group]; fn != nil {
			if len(payload) < 12 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			offset := binary.LittleEndian.Uint32(payload[4:8])
			length := binary.LittleEndian.Uint32(payload[8:12])
			data := []byte{}
			if uint64(12+length) <= uint64(len(payload)) {
				data = payload[12 : 12+length]
			}
			rc := fn(group, offset, data)
			return respondErrorBytes(rc)
		}
		return respondErrorBytes(ReturnCodeDeviceServiceNotSupported)

	case CommandIDAddDeviceNotification:
		if s.addNotifFn != nil {
			req := decodeAddNotifRequest(payload)
			r := s.addNotifFn(req)
			return buildAddNotifResponse(r.Handle, r.Error)
		}
		return buildAddNotifResponse(0, ReturnCodeDeviceServiceNotSupported)

	case CommandIDDeleteDeviceNotification:
		if s.deleteNotifFn != nil {
			if len(payload) < 4 {
				return respondErrorBytes(ReturnCodeDeviceInvalidSize)
			}
			h := binary.LittleEndian.Uint32(payload[0:4])
			rc := s.deleteNotifFn(h)
			return respondErrorBytes(rc)
		}
		return respondErrorBytes(ReturnCodeDeviceServiceNotSupported)

	case CommandIDReadDeviceInfo:
		// 24-byte canned response: 4 errCode + 1 major + 1 minor + 2 version + 16 name
		out := make([]byte, 24)
		copy(out[8:24], []byte("scriptableStub\x00\x00"))
		return out

	case CommandIDReadState:
		// 8 bytes: 4 errCode + 2 ADSState + 2 DeviceState
		out := make([]byte, 8)
		state := ADSStateRun
		if s.adsState != 0 {
			state = s.adsState
		}
		binary.LittleEndian.PutUint16(out[4:6], uint16(state))
		return out
	default:
	}
	return respondErrorBytes(ReturnCodeDeviceServiceNotSupported)
}

// --- response builders ---

// respondErrorBytes returns a 4-byte ReturnCode payload.
func respondErrorBytes(rc ReturnCode) []byte {
	out := make([]byte, 4)
	binary.LittleEndian.PutUint32(out, uint32(rc))
	return out
}

// buildReadResponse builds an 8-byte (errCode + length) header followed by data.
// Used for both CommandIDRead and CommandIDReadWrite.
func buildReadResponse(rc ReturnCode, data []byte) []byte {
	out := make([]byte, 8+len(data))
	binary.LittleEndian.PutUint32(out[0:4], uint32(rc))
	binary.LittleEndian.PutUint32(out[4:8], uint32(len(data)))
	copy(out[8:], data)
	return out
}

// buildAddNotifResponse builds the 8-byte AddDeviceNotification response payload.
func buildAddNotifResponse(handle uint32, rc ReturnCode) []byte {
	out := make([]byte, 8)
	binary.LittleEndian.PutUint32(out[0:4], uint32(rc))
	binary.LittleEndian.PutUint32(out[4:8], handle)
	return out
}

// buildSumAddNotifPayload returns the data section for a SumAddDeviceNotification
// WriteRead response (per-item: 4 errCode + 4 handle).
func buildSumAddNotifPayload(items []sumNotifResponse) []byte {
	out := make([]byte, 8*len(items))
	for i, it := range items {
		binary.LittleEndian.PutUint32(out[i*8:i*8+4], uint32(it.Error))
		binary.LittleEndian.PutUint32(out[i*8+4:i*8+8], it.Handle)
	}
	return out
}

// buildSumDeleteNotifPayload returns the data section for a SumDeleteDeviceNotification
// WriteRead response (per-item: 4 errCode).
func buildSumDeleteNotifPayload(codes []ReturnCode) []byte {
	out := make([]byte, 4*len(codes))
	for i, c := range codes {
		binary.LittleEndian.PutUint32(out[i*4:i*4+4], uint32(c))
	}
	return out
}

// buildSymbolInfoPayload encodes a GetSymbolInfoByName response: symbolEntry
// struct followed by name+0, datatype+0, comment+0.
func buildSymbolInfoPayload(name string, dataType string, comment string, group uint32, offset uint32, size uint32, baseType ADSDataType, flags SymbolFlag) []byte {
	entry := symbolEntry{
		IGroup:        group,
		IOffs:         offset,
		Size:          size,
		DataType:      uint32(baseType),
		Flags:         uint32(flags),
		NameLength:    uint16(len(name)),
		TypeLength:    uint16(len(dataType)),
		CommentLength: uint16(len(comment)),
	}
	// EntryLength = sizeof(symbolEntry) + name+0 + dt+0 + comment+0
	entry.EntryLength = uint32(30 /*symbolEntry*/) + uint32(len(name)+1+len(dataType)+1+len(comment)+1)

	buf := new(bytes.Buffer)
	_ = binary.Write(buf, binary.LittleEndian, entry)
	buf.WriteString(name)
	buf.WriteByte(0)
	buf.WriteString(dataType)
	buf.WriteByte(0)
	buf.WriteString(comment)
	buf.WriteByte(0)
	return buf.Bytes()
}

// buildHandlePayload builds a 4-byte handle response (for GetHandleByName).
func buildHandlePayload(handle uint32) []byte {
	out := make([]byte, 4)
	binary.LittleEndian.PutUint32(out, handle)
	return out
}

// decodeAddNotifRequest parses the 40-byte request payload of AddDeviceNotification.
func decodeAddNotifRequest(payload []byte) addNotifRequest {
	var r addNotifRequest
	if len(payload) < 24 {
		return r
	}
	r.Group = binary.LittleEndian.Uint32(payload[0:4])
	r.Offset = binary.LittleEndian.Uint32(payload[4:8])
	r.Length = binary.LittleEndian.Uint32(payload[8:12])
	r.TransMode = binary.LittleEndian.Uint32(payload[12:16])
	r.MaxDelay = binary.LittleEndian.Uint32(payload[16:20])
	r.CycleTime = binary.LittleEndian.Uint32(payload[20:24])
	return r
}

// writeResponse builds and writes a response frame from the request's AMS header. A
// non-zero amsErr goes in ErrorCode and drops the body (wire_client.go checks Length).
func writeResponse(c net.Conn, reqBody []byte, cmd CommandID, invokeID uint32, respPayload []byte, amsErr uint32) error {
	if amsErr != 0 {
		respPayload = nil
	}
	respBody := make([]byte, 32+len(respPayload))
	// Swap source/target so addressing looks right.
	copy(respBody[0:8], reqBody[8:16]) // new Target = old Source
	copy(respBody[8:16], reqBody[0:8]) // new Source = old Target
	binary.LittleEndian.PutUint16(respBody[16:18], uint16(cmd))
	binary.LittleEndian.PutUint16(respBody[18:20], 5) // State = response
	binary.LittleEndian.PutUint32(respBody[20:24], uint32(len(respPayload)))
	binary.LittleEndian.PutUint32(respBody[24:28], amsErr) // ErrorCode
	binary.LittleEndian.PutUint32(respBody[28:32], invokeID)
	copy(respBody[32:], respPayload)

	respHdr := make([]byte, 6)
	binary.LittleEndian.PutUint32(respHdr[2:6], uint32(len(respBody)))

	if _, err := c.Write(slices.Concat(respHdr, respBody)); err != nil {
		return err
	}
	return nil
}

// pushNotification sends a DeviceNotification frame carrying stream, as built by
// buildNotificationPacket, to every connected client, the way a PLC does.
func (s *scriptableServer) pushNotification(stream []byte) {
	s.mu.Lock()
	conns := s.connsLocked()
	s.mu.Unlock()
	pushFrame(conns, stream)
}

// pushNotificationLocked is pushNotification for a handler, which runs under s.mu.
func (s *scriptableServer) pushNotificationLocked(stream []byte) {
	pushFrame(s.connsLocked(), stream)
}

// connsLocked snapshots the connected clients. Caller holds s.mu.
func (s *scriptableServer) connsLocked() []net.Conn {
	conns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	return conns
}

func pushFrame(conns []net.Conn, stream []byte) {
	body := make([]byte, 32+len(stream))
	binary.LittleEndian.PutUint16(body[16:18], uint16(CommandIDDeviceNotification))
	binary.LittleEndian.PutUint16(body[18:20], 4) // State = request
	binary.LittleEndian.PutUint32(body[20:24], uint32(len(stream)))
	copy(body[32:], stream)
	frame := make([]byte, 6, 6+len(body))
	binary.LittleEndian.PutUint32(frame[2:6], uint32(len(body)))
	frame = append(frame, body...)
	for _, c := range conns {
		_, _ = c.Write(frame) // one Write per frame: net.Conn never interleaves two
	}
}

// --- Session wiring helper ---

// TestScriptableServer_Smoke validates the helper itself: register a
// Read handler, drive a single Read via *Client, and assert the canonical
// response builder + frame recording work end-to-end.
func TestScriptableServer_Smoke(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{0x42}
	})

	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()

	got, err := c.Read(context.Background(), uint32(GroupSymbolVersion), 0, 1)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if len(got) != 1 || got[0] != 0x42 {
		t.Errorf("Read = %v, want [0x42]", got)
	}
	if len(srv.frames()) == 0 {
		t.Errorf("frames() = 0, want at least 1")
	}
}

// newWiredTestSession builds a Connected Session whose .client is wired to srv, with
// autoReconnect off. SessionOptions apply after construction; caller closes the client.
func newWiredTestSession(t *testing.T, srv *scriptableServer, opts ...SessionOption) (*Session, *Client) {
	t.Helper()
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 5*time.Second)
	if err != nil {
		t.Fatalf("Dial scriptable server: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	// These sessions cannot be Close()d (Close waits on Dial's own-context workers forever),
	// so signal closedCh here or goroutines keyed on it outlive the test.

	sess := &Session{
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
		lifecycle:     &sessionLifecycle{closedCh: make(chan struct{})},
		logger:        getDefaultLogger(),
	}
	sess.client.Store(c)
	// Pre-init ctx/shutdown/parentCtx so sess.Close() is safe in close-lifecycle tests,
	// matching NewSession.
	sess.lifecycle.parentCtx = context.Background()
	sess.lifecycle.ctx, sess.lifecycle.shutdown = context.WithCancel(sess.lifecycle.parentCtx)
	// Walk the FSM to Connected so isClosed/isReconnecting see a live session; a direct
	// atomic store, whereas production goes through transitionTo.
	sess.lifecycle.state.value.Store(uint32(SessionStateConnected))
	for _, opt := range opts {
		opt(sess)
	}
	// The client is dialed above, so options meant for it must be copied over.
	if sess.requestTimeout > 0 {
		c.requestTimeout = sess.requestTimeout
	}
	t.Cleanup(func() {
		sess.markClosed() // see the note above the Client cleanup
		sess.lifecycle.shutdown()
		sess.wg.Wait()
	})
	// As Connect does: subscriptions are accepted once a restore ran. A test that
	// changes heartbeat fields afterwards restores again to apply them.
	if err := sess.restoreSubscriptions(); err != nil {
		t.Fatalf("restore subscriptions: %v", err)
	}
	return sess, c
}
