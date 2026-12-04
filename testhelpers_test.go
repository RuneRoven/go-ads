package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf16"
)

// Float comparison tolerances — single source of truth
const (
	toleranceFloat32 = 1e-6  // relative, for REAL (float32 round-trip)
	toleranceFloat64 = 1e-10 // relative, for LREAL (float64 round-trip)
)

// --- Assertion helpers ---

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func assertEqual(t *testing.T, got string, want string) {
	t.Helper()
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func assertFloatApprox(t *testing.T, got float64, want float64, tol float64) {
	t.Helper()
	if want == 0 {
		if math.Abs(got) > tol {
			t.Errorf("got %v, want ~0 (tolerance %v)", got, tol)
		}
		return
	}
	if math.Abs((got-want)/want) > tol {
		t.Errorf("got %v, want %v (relative tolerance %v)", got, want, tol)
	}
}

// --- Byte-encoding helpers for test data construction ---

func le16(v int16) []byte {
	b := make([]byte, 2)
	binary.LittleEndian.PutUint16(b, uint16(v))
	return b
}

func leu16(v uint16) []byte {
	b := make([]byte, 2)
	binary.LittleEndian.PutUint16(b, v)
	return b
}

func le32(v int32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, uint32(v))
	return b
}

func leu32(v uint32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, v)
	return b
}

func le64(v int64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, uint64(v))
	return b
}

func leu64(v uint64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, v)
	return b
}

func leF32(v float32) []byte {
	b := make([]byte, 4)
	binary.LittleEndian.PutUint32(b, math.Float32bits(v))
	return b
}

func leF64(v float64) []byte {
	b := make([]byte, 8)
	binary.LittleEndian.PutUint64(b, math.Float64bits(v))
	return b
}

// --- Notification packet builders ---

// buildNotificationPacket constructs a valid ADS DeviceNotification payload
// with one stamp containing one sample.
func buildNotificationPacket(handle uint32, timestamp uint64, data []byte) []byte {
	buf := new(bytes.Buffer)
	// NotificationStream: Length + Stamps
	streamLen := uint32(8 + 12 + 8 + len(data)) // stream header + stamp header + sample header + data
	binary.Write(buf, binary.LittleEndian, streamLen)
	binary.Write(buf, binary.LittleEndian, uint32(1)) // 1 stamp

	// StampHeader: Timestamp + Samples
	binary.Write(buf, binary.LittleEndian, timestamp)
	binary.Write(buf, binary.LittleEndian, uint32(1)) // 1 sample

	// NotificationSample: Handle + Size
	binary.Write(buf, binary.LittleEndian, handle)
	binary.Write(buf, binary.LittleEndian, uint32(len(data)))

	// Data
	buf.Write(data)
	return buf.Bytes()
}

func buildNotificationPacketMultiSample(stamps []struct {
	timestamp uint64
	samples   []struct {
		handle uint32
		data   []byte
	}
},
) []byte {
	// Calculate total length
	buf := new(bytes.Buffer)
	totalLen := uint32(8) // stream header
	for _, s := range stamps {
		totalLen += 12 // stamp header
		for _, samp := range s.samples {
			totalLen += 8 + uint32(len(samp.data)) // sample header + data
		}
	}
	binary.Write(buf, binary.LittleEndian, totalLen)
	binary.Write(buf, binary.LittleEndian, uint32(len(stamps)))

	for _, s := range stamps {
		binary.Write(buf, binary.LittleEndian, s.timestamp)
		binary.Write(buf, binary.LittleEndian, uint32(len(s.samples)))
		for _, samp := range s.samples {
			binary.Write(buf, binary.LittleEndian, samp.handle)
			binary.Write(buf, binary.LittleEndian, uint32(len(samp.data)))
			buf.Write(samp.data)
		}
	}
	return buf.Bytes()
}

// testEndpoint returns the unit-test AMSEndpoint: loopback, default TCP port,
// NetID 1.2.3.4.1.1, AMS port 851 (PortR0PlcTc3). Other targets: build inline.
func testEndpoint() AMSEndpoint {
	return AMSEndpoint{
		IP:   "127.0.0.1",
		Port: 48898,
		AMS:  AMSAddress{NetID: [6]byte{1, 2, 3, 4, 1, 1}, Port: 851},
	}
}

// newTestConnection creates a minimal Session whose synthetic *Client has handleNotification
// installed, so packet tests can drive client.deviceNotification and the cache-aware handler.
func newTestConnection() *Session {
	ctx, cancel := context.WithCancel(context.Background())
	closed := make(chan struct{})
	var once sync.Once
	shutdown := func() {
		cancel()
		once.Do(func() { close(closed) }) // ends the shell
	}
	conn := &Session{
		lifecycle:     &sessionLifecycle{ctx: ctx, shutdown: shutdown, closedCh: closed},
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		logger:        getDefaultLogger(),
	}
	conn.client.Store(&Client{
		logger: conn.logger,
		ctx:    ctx,
		cancel: cancel,
	})
	conn.client.Load().SetNotificationHandler(conn.handleNotification)
	return conn
}

// drivePacket feeds a wire-format DeviceNotification packet into Client.deviceNotification,
// which dispatches to Session.handleNotification via the installed callback.
func (sess *Session) drivePacket(ctx context.Context, packet []byte) error {
	return sess.client.Load().deviceNotification(ctx, packet)
}

// --- testLogHandler — captures slog records for assertions ---

// logRecord captures one log entry for test assertions. Attrs is rendered with %v, not kept
// as `any`, so "present and says what I expect" is a plain string comparison.
type logRecord struct {
	Level   slog.Level
	Message string
	Attrs   map[string]string
}

// attr returns the value of the named attribute, or "" when the record does not
// carry it. The two cases are distinguished by hasAttr.
func (r *logRecord) attr(key string) string { return r.Attrs[key] }

// hasAttr reports whether the record carries the named attribute at all, telling
// "absent" (log site not reached) from "present but empty" (a zero value logged).
func (r *logRecord) hasAttr(key string) bool {
	_, ok := r.Attrs[key]
	return ok
}

// testLogHandler is a minimal slog.Handler that captures records. WithAttrs returns a
// handler recording into the same store, so logger.With() attributes reach the assertions.
type testLogHandler struct {
	records []logRecord
	mu      sync.Mutex

	// parent, with and groups are set only on derived handlers. The zero value is
	// a usable root handler, which is how every test constructs one.
	parent *testLogHandler
	with   []attrBatch
	groups []string
}

// attrBatch is one WithAttrs call's attributes plus the group prefix open then. The prefix
// travels with the batch: a group qualifies only later attributes, per slog's contract.
type attrBatch struct {
	prefix []string
	attrs  []slog.Attr
}

// root returns the handler that owns the record store.
func (h *testLogHandler) root() *testLogHandler {
	for h.parent != nil {
		h = h.parent
	}
	return h
}

func (h *testLogHandler) Enabled(_ context.Context, _ slog.Level) bool { return true }

// collectAttr records one attribute under its group-qualified key, flattening slog.Group
// recursively, so a test cannot pass on a key the real handler writes as "group.key".
func collectAttr(dst map[string]string, prefix []string, a slog.Attr) {
	// Resolve before the kind check: a slog.LogValuer (secret is one) may return a group,
	// which would otherwise land in the map as one opaque scalar.
	a.Value = a.Value.Resolve()
	if a.Value.Kind() == slog.KindGroup {
		inner := a.Value.Group()
		if len(inner) == 0 {
			return // slog: a group with no attributes is ignored
		}
		next := prefix
		if a.Key != "" { // an empty group key inlines its attributes
			next = append(append([]string{}, prefix...), a.Key)
		}
		for _, sub := range inner {
			collectAttr(dst, next, sub)
		}
		return
	}
	key := a.Key
	if len(prefix) > 0 {
		key = strings.Join(prefix, ".") + "." + key
	}
	dst[key] = a.Value.String()
}

func (h *testLogHandler) Handle(_ context.Context, r slog.Record) error {
	attrs := make(map[string]string, r.NumAttrs()+len(h.with))
	for _, batch := range h.with {
		for _, a := range batch.attrs {
			collectAttr(attrs, batch.prefix, a)
		}
	}
	r.Attrs(func(a slog.Attr) bool {
		collectAttr(attrs, h.groups, a)
		return true
	})
	checkLogRecord(r, attrs)
	root := h.root()
	root.mu.Lock()
	root.records = append(root.records, logRecord{Level: r.Level, Message: r.Message, Attrs: attrs})
	root.mu.Unlock()
	return nil
}

func (h *testLogHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	// h.groups is never mutated in place — WithGroup builds a fresh slice — so the
	// batch can share it. attrs is the caller's slice and is copied.
	merged := make([]attrBatch, 0, len(h.with)+1)
	merged = append(merged, h.with...)
	merged = append(merged, attrBatch{prefix: h.groups, attrs: slices.Clone(attrs)})
	return &testLogHandler{parent: h.root(), with: merged, groups: h.groups}
}

func (h *testLogHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h // slog: an empty group name must return the receiver
	}
	return &testLogHandler{
		parent: h.root(),
		with:   h.with,
		groups: append(append([]string{}, h.groups...), name),
	}
}

// lastByMessage is findByMessage for the most recent match.
func (h *testLogHandler) lastByMessage(msg string) *logRecord {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	for i := len(root.records) - 1; i >= 0; i-- {
		if strings.Contains(root.records[i].Message, msg) {
			r := root.records[i]
			return &r
		}
	}
	return nil
}

func (h *testLogHandler) findByMessage(msg string) *logRecord {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	for _, r := range root.records {
		if strings.Contains(r.Message, msg) {
			return &r
		}
	}
	return nil
}

// --- WSTRING / UTF-16LE helpers ---

func encodeUTF16LE(s string) []byte {
	encoded := utf16.Encode([]rune(s))
	buf := make([]byte, len(encoded)*2)
	for i, r := range encoded {
		binary.LittleEndian.PutUint16(buf[i*2:], r)
	}
	return buf
}

// --- symbol writeToNode round-trip helper ---

// testWriteRoundTrip writes a value via writeToNode then reads it back via parse and compares.
func testWriteRoundTrip(t *testing.T, dataType string, length uint32, value string) {
	t.Helper()
	sym := &symbol{DataType: dataType, Length: length}
	data, err := sym.writeToNode(context.Background(), value, nil)
	if err != nil {
		t.Fatalf("writeToNode(%q, %q) error: %v", dataType, value, err)
	}

	sym2 := &symbol{DataType: dataType, Length: length}
	parsed, err := sym2.parse(context.Background(), data, 0, nil)
	if err != nil {
		t.Fatalf("parse(%q) error: %v", dataType, err)
	}
	if parsed != value {
		t.Errorf("round-trip %q: wrote %q, got back %q", dataType, value, parsed)
	}
}

// --- helpers for the AMS peer-listener tests ---

// freeLocalPort reserves and releases a loopback port, returning its number.
// The small race with other takers is accepted in tests.
func freeLocalPort(t *testing.T) int {
	t.Helper()
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("reserve port: %v", err)
	}
	addr, ok := ln.Addr().(*net.TCPAddr)
	if !ok {
		_ = ln.Close()
		t.Fatalf("unexpected addr type %T", ln.Addr())
	}
	_ = ln.Close()
	return addr.Port
}

func localAddr(port int) string {
	return net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
}

// --- stub AMS router: counts AddRoute requests and answers them ---

// routeResponder is a UDP stub that speaks the AddRoute half of the AMS router
// protocol, so tests can count how many times a session registers a route.
type routeResponder struct {
	// dropFirst silently swallows this many registration datagrams before
	// answering, so a test can tell a retransmit from a single-shot send.
	dropFirst atomic.Int32
	// noiseFirst sends this many junk datagrams BEFORE the real reply. It must come from here:
	// the client's connected UDP socket only receives from this responder's address.
	noiseFirst atomic.Int32

	pc    *net.UDPConn
	port  int
	adds  atomic.Int64
	done  chan struct{}
	wg    sync.WaitGroup
	reply atomic.Int64 // result code to answer with (0 = success)

	// netIDMu guards netIDs, the source NetID of each registration, so tests assert the wire
	// identity; a torn read of Session.source shows up as a NetID never written.
	netIDMu sync.Mutex
	netIDs  [][6]byte
}

func startRouteResponder(t *testing.T) *routeResponder {
	t.Helper()
	pc, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatalf("route responder listen: %v", err)
	}
	addr, ok := pc.LocalAddr().(*net.UDPAddr)
	if !ok {
		_ = pc.Close()
		t.Fatalf("unexpected addr type %T", pc.LocalAddr())
	}
	r := &routeResponder{pc: pc, port: addr.Port, done: make(chan struct{})}
	r.wg.Add(1)
	go r.serve()
	t.Cleanup(func() { close(r.done); _ = pc.Close(); r.wg.Wait() })
	return r
}

func (r *routeResponder) serve() {
	defer r.wg.Done()
	buf := make([]byte, 2048)
	for {
		select {
		case <-r.done:
			return
		default:
		}
		_ = r.pc.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		n, from, err := r.pc.ReadFromUDP(buf)
		if err != nil || n < 24 {
			continue
		}
		invokeID := binary.LittleEndian.Uint32(buf[4:8])
		service := binary.LittleEndian.Uint32(buf[8:12])
		if service != routeServiceAdd {
			continue
		}
		r.adds.Add(1)
		var netID [6]byte
		copy(netID[:], buf[12:18])
		r.netIDMu.Lock()
		r.netIDs = append(r.netIDs, netID)
		r.netIDMu.Unlock()
		for r.noiseFirst.Load() > 0 {
			r.noiseFirst.Add(-1)
			_, _ = r.pc.WriteToUDP([]byte("junk on the shared AMS router port"), from)
		}
		if drop := r.dropFirst.Load(); drop > 0 {
			// Model a lost datagram on a plant network: count it, answer nothing.
			r.dropFirst.Add(-1)
			continue
		}
		// cookie + invokeID + (RESPONSE|service) + AmsAddr + tagCount, then tag 1
		// carrying the 4-byte result.
		resp := make([]byte, 0, 40)
		hdr := make([]byte, 24)
		binary.LittleEndian.PutUint32(hdr[0:], routeCookie)
		binary.LittleEndian.PutUint32(hdr[4:], invokeID)
		binary.LittleEndian.PutUint32(hdr[8:], 0x80000000|routeServiceAdd)
		binary.LittleEndian.PutUint32(hdr[20:], 1)
		resp = append(resp, hdr...)
		tag := make([]byte, 8)
		binary.LittleEndian.PutUint16(tag[0:], tagResponseError)
		binary.LittleEndian.PutUint16(tag[2:], 4)
		binary.LittleEndian.PutUint32(tag[4:], uint32(r.reply.Load()))
		resp = append(resp, tag...)
		_, _ = r.pc.WriteToUDP(resp, from)
	}
}

func (r *routeResponder) registrations() int64 { return r.adds.Load() }

// registeredNetIDs returns the source NetID from every registration received.
func (r *routeResponder) registeredNetIDs() [][6]byte {
	r.netIDMu.Lock()
	defer r.netIDMu.Unlock()
	out := make([][6]byte, len(r.netIDs))
	copy(out, r.netIDs)
	return out
}

// all returns a copy of every record captured so far. Named for the question,
// not the field it reads, because the field is already called records.
func (h *testLogHandler) all() []logRecord {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	return slices.Clone(root.records)
}

// recordsByLevel returns the captured records logged at exactly level, for
// assertions about whether something was an error or merely a warning.
func (h *testLogHandler) recordsByLevel(level slog.Level) []logRecord {
	var out []logRecord
	for _, r := range h.all() {
		if r.Level == level {
			out = append(out, r)
		}
	}
	return out
}

// findByAttr is the first record whose attribute key equals val.
func (h *testLogHandler) findByAttr(key string, val string) *logRecord {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	for _, r := range root.records {
		if r.Attrs[key] == val {
			return &r
		}
	}
	return nil
}

// countByAttr counts the records whose attribute key equals val.
func (h *testLogHandler) countByAttr(key string, val string) int {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	n := 0
	for _, r := range root.records {
		if r.Attrs[key] == val {
			n++
		}
	}
	return n
}

// countByMessage reports how many records contain msg, to tell "happened at all"
// from "happened once rather than every tick".
func (h *testLogHandler) countByMessage(msg string) int {
	root := h.root()
	root.mu.Lock()
	defer root.mu.Unlock()
	n := 0
	for _, r := range root.records {
		if strings.Contains(r.Message, msg) {
			n++
		}
	}
	return n
}

// syncBuffer is a bytes.Buffer safe to log into from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// newTestLifecycle stands in for the lifecycle NewSession sets, for a test's
// Session literal; its goroutines log under the context it carries.
func newTestLifecycle() *sessionLifecycle {
	return &sessionLifecycle{ctx: context.Background()}
}

// pipeSession is a Session wired to srv through net.Pipe: the public Connect
// path, no socket, no route registration, no peer listener.
func pipeSession(t *testing.T, srv *scriptableServer, opts ...SessionOption) *Session {
	t.Helper()
	base := []SessionOption{
		WithRequestTimeout(time.Second),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithoutAmsPeerFallback(),
		WithLocalAMS(AMSAddress{NetID: [6]byte{10, 0, 0, 1, 1, 1}, Port: 32905}), // a pipe has no IP to derive one from
	}
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		append(base, opts...)...)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	sess.dial = srv.pipe
	return sess
}

func TestFakePLC_PipeSmoke(t *testing.T) {
	srv := startPipeServer(t)
	sess := pipeSession(t, srv)
	defer sess.Close()
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect over the pipe: %v", err)
	}
	state, err := sess.RuntimeState(context.Background())
	if err != nil || state != ADSStateRun {
		t.Errorf("RuntimeState = %v, %v; want RUN", state, err)
	}
}

// The pipe must count as durably blocked inside a synctest bubble, or fake time
// never advances and every later timing test would hang instead of running.
func TestFakePLC_SynctestSmoke(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		sess := pipeSession(t, srv)
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect over the pipe: %v", err)
		}
		start := time.Now()
		time.Sleep(10 * time.Minute) // fake time: returns once every goroutine waits
		if got := time.Since(start); got != 10*time.Minute {
			t.Errorf("fake clock advanced %v, want exactly 10m", got)
		}
		if state, err := sess.RuntimeState(context.Background()); err != nil || state != ADSStateRun {
			t.Errorf("RuntimeState after 10 min of fake time = %v, %v; want RUN", state, err)
		}
		sess.Close()
		srv.stop()
	})
}

// ctlNoLoops settles every state of table under every input combination that
// groups allow; each group holds alternatives, "" meaning none of them.
func ctlNoLoops[S comparable](t *testing.T, name string, table ctlTable[S], groups [][]ctlValue) int {
	t.Helper()
	n := 0
	var walk func(i int, in ctlInputs)
	walk = func(i int, in ctlInputs) {
		if i == len(groups) {
			for st := range table {
				m := ctlMachine[S]{Name: name, State: st, Table: table.engine()}
				if err := m.Settle(maps.Clone(in), func([]action) {}); err != nil {
					t.Fatalf("%v with %v", err, in)
				}
				n++
			}
			return
		}
		for _, v := range groups[i] {
			if v != "" {
				in[v] = true
			}
			walk(i+1, in)
			delete(in, v)
		}
	}
	walk(0, ctlInputs{})
	return n
}

// ctlCombos calls f with every input combination groups allow; the first
// group holds the one-shot values and is always varied.
func ctlCombos(groups [][]ctlValue, f func(in ctlInputs)) {
	var walk func(i int, in ctlInputs)
	walk = func(i int, in ctlInputs) {
		if i == len(groups) {
			f(maps.Clone(in))
			return
		}
		for _, v := range groups[i] {
			if v != "" {
				in[v] = true
			}
			walk(i+1, in)
			delete(in, v)
		}
	}
	walk(0, ctlInputs{})
}

// ctlFor narrows groups to the values st's rows read; any other group takes
// its first alternative, as it cannot change what st does.
func ctlFor[S comparable](st ctlState[S], groups [][]ctlValue) [][]ctlValue {
	read := map[ctlValue]bool{}
	for _, ia := range st.Input {
		for _, t := range ia.When {
			for _, v := range t {
				read[v] = true
			}
		}
	}
	for _, tr := range st.Next {
		for _, t := range tr.When {
			for _, v := range t {
				read[v] = true
			}
		}
	}
	out := make([][]ctlValue, 0, len(groups))
	for i, g := range groups {
		if i == 0 || slices.ContainsFunc(g, func(v ctlValue) bool { return read[v] }) {
			out = append(out, g)
			continue
		}
		out = append(out, g[:1])
	}
	return out
}

// ctlStarved lists the transition terms that never fire from their state under
// any combination: a higher row always wins, or a value never comes.
func ctlStarved[S comparable](table ctlTable[S], groups [][]ctlValue) []string {
	fired := map[string]bool{}
	for st, def := range table {
		ctlCombos(ctlFor(def, groups), func(in ctlInputs) {
			m := ctlMachine[S]{State: st, Table: table.engine(), Trace: func(l string) { fired[l] = true }}
			_ = m.Settle(in, func([]action) {})
		})
	}
	var out []string
	for st, def := range table {
		for _, tr := range def.Next {
			for _, t := range tr.When {
				l := fmt.Sprintf(": %v -> %v because %v", st, tr.To, cond{t})
				if !fired[l] {
					out = append(out, strings.TrimPrefix(l, ": "))
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

// ctlOrderFree checks that the input actions of every state give the same
// result in reverse order: same final state, same actions, same leftovers.
func ctlOrderFree[S comparable](t *testing.T, table ctlTable[S], groups [][]ctlValue) {
	t.Helper()
	reversed := ctlTable[S]{}
	for st, def := range table {
		def.Input = slices.Clone(def.Input)
		slices.Reverse(def.Input)
		reversed[st] = def
	}
	result := func(tb ctlTable[S], st S, in ctlInputs) string {
		m := ctlMachine[S]{State: st, Table: tb.engine()}
		var acts []string
		_ = m.Settle(in, func(as []action) {
			for _, a := range as {
				acts = append(acts, fmt.Sprint(a))
			}
		})
		slices.Sort(acts)
		return fmt.Sprint(m.State, acts, in)
	}
	for st, def := range table {
		ctlCombos(ctlFor(def, groups), func(in ctlInputs) {
			a, b := result(table, st, maps.Clone(in)), result(reversed, st, maps.Clone(in))
			if a != b {
				t.Fatalf("%v with %v depends on input order:\n  %s\n  %s", st, in, a, b)
			}
		})
	}
}

// Production helpers only tests use; they drive the shell the way the tables do.

// restoreSubscriptions starts a pass on a new connection and waits for it; out
// of RUN it refuses, so the reconnect waits for RUN without spending an attempt.
func (sess *Session) restoreSubscriptions() error {
	if sess.subsRequested.Load() > 0 {
		if err := sess.requireRunningRuntime("restoring subscriptions"); err != nil {
			return err
		}
	}
	return sess.postSettled(context.Background(), sess.startShell(), subsEvent{Kind: subsKindRestore, Gen: sess.subsGen.Add(1)})
}

// suspendSubscriptions parks the subscriptions for the next connection: what
// the PLC may still hold is deleted before the next pass adds anything.
func (sess *Session) suspendSubscriptions() {
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindSuspend}})
	}
}

// lastOnlineChange returns the most recent online change this session saw,
// and false if it has seen none.
func (sess *Session) lastOnlineChange() (onlineChangeEvent, bool) {
	sess.onlineChange.mu.Lock()
	defer sess.onlineChange.mu.Unlock()
	return sess.onlineChange.last, sess.onlineChange.haveLast
}

// rtPermits reports whether a call gated on the runtime may go to the PLC.
func rtPermits(s rtState) bool { return s != rtNotServing }

// reconnectAttemptsForTest exposes the dial counter to tests in this package.
func (l *sessionLifecycle) reconnectAttemptsForTest() int64 {
	return l.reconnectAttempts.Load()
}
