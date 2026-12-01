package ads

import (
	"bytes"
	"errors"
	"go/ast"
	"go/parser"
	"go/printer"
	"go/token"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
)

// transport_fault_level_test.go — handshake log-level gating: cold-start faults are expected and
// log-based health checks fail on one ERROR line, so one un-gated transport fault re-breaks it.

// TestTransportFaultLevel covers the switch itself.
func TestTransportFaultLevel(t *testing.T) {
	c := &Client{tx: &transport{}, dropped: make(chan struct{}), logger: getDefaultLogger()}
	if got := c.transportFaultLevel(); got != slog.LevelWarn {
		t.Errorf("level outside a handshake = %v, want Warn", got)
	}
	c.beginHandshake()
	if got := c.transportFaultLevel(); got != slog.LevelDebug {
		t.Errorf("level during a handshake = %v, want Debug", got)
	}
	c.endHandshake()
	if got := c.transportFaultLevel(); got != slog.LevelWarn {
		t.Errorf("level after the handshake = %v, want Warn", got)
	}
}

// TestTransportFaultLevel_Nests is why the state is a counter, not a bool: ensureRoute opens a
// handshake region around the probe and awaitRouteActive another per attempt, so they overlap;
// with a flag the inner end clears the outer region and later expected faults log at ERROR.
func TestTransportFaultLevel_Nests(t *testing.T) {
	c := &Client{tx: &transport{}, dropped: make(chan struct{}), logger: getDefaultLogger()}

	c.beginHandshake() // outer: ensureRoute
	c.beginHandshake() // inner: one awaitRouteActive attempt
	c.endHandshake()   // inner done — the outer region is still open
	if got := c.transportFaultLevel(); got != slog.LevelDebug {
		t.Errorf("level with the outer handshake still open = %v, want Debug", got)
	}
	c.endHandshake() // outer done
	if got := c.transportFaultLevel(); got != slog.LevelWarn {
		t.Errorf("level after both regions closed = %v, want Warn", got)
	}
}

// TestTransportFaultLevel_ClampsOverRelease: an unbalanced end must not drive
// the count negative. A negative count reads as "not handshaking" here but would
// then need two begins to demote again, so the next real cold start logs its
// expected faults at ERROR.
func TestTransportFaultLevel_ClampsOverRelease(t *testing.T) {
	c := &Client{tx: &transport{}, dropped: make(chan struct{}), logger: getDefaultLogger()}

	c.endHandshake() // stray release, e.g. a double-deferred cleanup
	if got := c.handshaking.Load(); got != 0 {
		t.Errorf("handshake count after a stray release = %d, want 0", got)
	}
	c.beginHandshake()
	if got := c.transportFaultLevel(); got != slog.LevelDebug {
		t.Errorf("level after clamp+begin = %v, want Debug — the clamp did not hold", got)
	}
}

// TestHandshakeDropLogsBelowError drives the real listen path: the PLC accepts
// the socket and then resets it, which is what a PLC does for a source NetID it
// has no route for. With a handshake in flight that must not reach ERROR.
func TestHandshakeDropLogsBelowError(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, time.Second,
		WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()

	c.beginHandshake()
	// Answer nothing and drop the connection on the first request, the shape of
	// a PLC rejecting an unrouted NetID mid-probe.
	srv.dropConnAfter(CommandIDRead, 1)
	if _, err := c.GetSymbolVersion(t.Context()); err == nil {
		t.Fatal("probe unexpectedly succeeded against a server that drops the connection")
	}

	// Let the listen goroutine observe the EOF and log it.
	deadline := time.Now().Add(2 * time.Second)
	for findTransportDown(logs) == nil && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}

	logs.mu.Lock()
	defer logs.mu.Unlock()
	for _, r := range logs.records {
		if r.Level >= slog.LevelWarn {
			t.Errorf("%v logged during a handshake: %q — the cold start is expected to drop", r.Level, r.Message)
		}
	}
}

// TestHandshakeGating_PerSite drives each fault for real and asserts the level depends on the
// handshake: same provocation inside and outside a region. Un-gating a site keeps its 'want
// Error' half passing but fails the 'want Debug' half, so a missing gate cannot hide. The
// source guard below sees only wording.
func TestHandshakeGating_PerSite(t *testing.T) {
	const clientTimeout = 300 * time.Millisecond
	stall := 3 * clientTimeout

	cases := []struct {
		name string
		arm  func(srv *scriptableServer)
		// provoke must fail; the error itself is not what is under test.
		provoke func(t *testing.T, c *Client) error
		// wantMsg is the gated log line this case reaches.
		wantMsg string
	}{
		{
			name:    "read request times out",
			arm:     func(srv *scriptableServer) { srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), stall) },
			provoke: func(t *testing.T, c *Client) error { _, err := c.GetSymbolVersion(t.Context()); return err },
			wantMsg: codeText(CodeRequestTimeout),
		},
		{
			name:    "write request times out",
			arm:     func(srv *scriptableServer) { srv.delayBefore(CommandIDWrite, 0x4020, stall) },
			provoke: func(t *testing.T, c *Client) error { return c.Write(t.Context(), 0x4020, 0, []byte{1}) },
			wantMsg: codeText(CodeRequestTimeout),
		},
		{
			name:    "read state times out",
			arm:     func(srv *scriptableServer) { srv.delayBefore(CommandIDReadState, 0, stall) },
			provoke: func(t *testing.T, c *Client) error { _, err := c.ReadState(t.Context()); return err },
			wantMsg: codeText(CodeRequestTimeout),
		},
		{
			name:    "connection dropped mid-request",
			arm:     func(srv *scriptableServer) { srv.dropConnAfter(CommandIDRead, 1) },
			provoke: func(t *testing.T, c *Client) error { _, err := c.GetSymbolVersion(t.Context()); return err },
			wantMsg: "",
		},
	}

	for _, tc := range cases {
		for _, inHandshake := range []bool{true, false} {
			name := tc.name + "/outside handshake"
			wantLevel := slog.LevelWarn
			if inHandshake {
				name = tc.name + "/during handshake"
				wantLevel = slog.LevelDebug
			}
			t.Run(name, func(t *testing.T) {
				srv := startScriptableServer(t)
				defer srv.stop()

				logs := &testLogHandler{}
				c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, clientTimeout,
					WithClientLogger(slog.New(logs)))
				if err != nil {
					t.Fatalf("Dial: %v", err)
				}
				defer func() { _ = c.Close() }()

				if inHandshake {
					c.beginHandshake()
				}
				tc.arm(srv)
				if err := tc.provoke(t, c); err == nil {
					t.Fatal("provocation unexpectedly succeeded")
				}

				// The listen-goroutine sites log after the call returns.
				deadline := time.Now().Add(2 * time.Second)
				find := func() *logRecord { // "" is any transport-down line
					if tc.wantMsg == "" {
						return findTransportDown(logs)
					}
					return logs.findByMessage(tc.wantMsg)
				}
				for find() == nil && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				rec := find()
				if rec == nil {
					t.Fatalf("no %q log line — the provocation never reached the site under test", tc.wantMsg)
				}
				if rec.Level != wantLevel {
					t.Errorf("%q logged at %v, want %v", tc.wantMsg, rec.Level, wantLevel)
				}
			})
		}
	}
}

// One failed request is one Error line: the command's own "failed" line repeats
// what the returned error already says, so it goes to Debug.
func TestRequestTimeout_LogsOneError(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond,
		WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)

	if _, err := c.GetSymbolVersion(t.Context()); err == nil {
		t.Fatal("read unexpectedly succeeded")
	}
	rec := logs.findByMessage("send request failed")
	if rec == nil || rec.Level != slog.LevelDebug {
		t.Errorf("send request failed logged as %+v, want at Debug", rec)
	}
}

// TestNoUngatedTransportDownLogs is a source guard: a 'transport down' fault must never be
// logged at a hardcoded level, since whether it is an error depends on the handshake. It parses
// call expressions in every .go file, so wrapped calls, slog.LevelError and new files are
// caught. Narrow: only messages about a transport going down; protocol faults stay at Error.
func TestNoUngatedTransportDownLogs(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read package dir: %v", err)
	}
	fset := token.NewFileSet()
	checked := 0
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, perr := parser.ParseFile(fset, name, nil, 0)
		if perr != nil {
			t.Fatalf("parse %s: %v", name, perr)
		}
		checked++
		ast.Inspect(file, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "logCode" {
				// logCode(ctx, logger, level, code, err, ...)
				if len(call.Args) > 3 && isTransportDownCode(call.Args[3]) && !isTransportFaultLevelCall(call.Args[2]) {
					pos := fset.Position(call.Pos())
					t.Errorf("%s:%d logs a transport fault without transportFaultLevel()", pos.Filename, pos.Line)
				}
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			method := sel.Sel.Name
			// Info and Warn too: a hardcoded Info/Warn transport-down line would otherwise pass. Level is
			// transportFaultLevel()'s decision on every path, an expected cold-start RST stays out of Error.
			if method != "Error" && method != "Log" && method != "Info" && method != "Warn" {
				return true
			}
			if !mentionsTransportDown(call.Args) {
				return true
			}
			pos := fset.Position(call.Pos())
			switch method {
			case "Error", "Info", "Warn":
				t.Errorf("%s:%d logs a transport fault at a hardcoded %s level; use transportFaultLevel():\n\t%s",
					pos.Filename, pos.Line, method, exprText(call.Fun))
			case "Log":
				// logger.Log(ctx, level, msg, ...): the level must be the gate.
				if len(call.Args) < 2 || !isTransportFaultLevelCall(call.Args[1]) {
					level := "<missing>"
					if len(call.Args) >= 2 {
						level = exprText(call.Args[1])
					}
					t.Errorf("%s:%d logs a transport fault at level %s; use transportFaultLevel()",
						pos.Filename, pos.Line, level)
				}
			}
			return true
		})
	}
	if checked == 0 {
		t.Fatal("no source files were parsed; the guard would pass vacuously")
	}
	t.Logf("checked %d source files", checked)
}

// transportDownCodes are the codes of a transport going down; their level is the gate's.
var transportDownCodes = map[string]Code{
	"CodeTCPReadFailed": CodeTCPReadFailed, "CodeTCPWriteFailed": CodeTCPWriteFailed,
	"CodeTCPDroppedEstablished": CodeTCPDroppedEstablished, "CodeRouteNotServed": CodeRouteNotServed,
}

func isTransportDownCode(e ast.Expr) bool {
	id, ok := e.(*ast.Ident)
	if !ok {
		return false
	}
	_, down := transportDownCodes[id.Name]
	return down
}

// findTransportDown is the first record logged with a transport-down code.
func findTransportDown(logs *testLogHandler) *logRecord {
	for _, code := range transportDownCodes {
		if r := logs.findByAttr("code", string(code)); r != nil {
			return r
		}
	}
	return nil
}

// mentionsTransportDown reports whether any argument is a string literal about a transport
// going down, excluding the two corruption faults, which are legitimately Error.
func mentionsTransportDown(args []ast.Expr) bool {
	for _, arg := range args {
		lit, ok := arg.(*ast.BasicLit)
		if !ok || lit.Kind != token.STRING {
			continue
		}
		text := strings.ToLower(lit.Value)
		if !strings.Contains(text, "transport down") {
			continue
		}
		if strings.Contains(text, "header decode error") || strings.Contains(text, "sanity limit") {
			return false
		}
		return true
	}
	return false
}

// isTransportFaultLevelCall reports whether an expression calls transportFaultLevel(), the gate
// that decides if a transport fault is an error or an expected handshake consequence.
func isTransportFaultLevelCall(expr ast.Expr) bool {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return false
	}
	switch fn := call.Fun.(type) {
	case *ast.Ident:
		return fn.Name == "transportFaultLevel"
	case *ast.SelectorExpr:
		return fn.Sel.Name == "transportFaultLevel"
	}
	return false
}

func exprText(expr ast.Expr) string {
	var sb strings.Builder
	if err := printer.Fprint(&sb, token.NewFileSet(), expr); err != nil {
		return "<unprintable>"
	}
	return sb.String()
}

// TestDroppedDoesNotDiscardArrivedReply: a PLC that answers and then closes must still yield its
// answer. listen() queues the frame for a recvWorker but closes the dropped channel on its own
// goroutine at once, so the drop signal can overtake the response and sendRequest returns
// ErrTransportClosed for an answered request.
func TestDroppedDoesNotDiscardArrivedReply(t *testing.T) {
	const runs = 40
	lost, got := 0, 0
	for i := 0; i < runs; i++ {
		srv := startScriptableServer(t)
		srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
			return ReturnCodeNoErrors, []byte{42}
		})
		srv.answerThenClose(CommandIDRead, 1)

		c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second,
			WithClientLogger(slog.New(&testLogHandler{})))
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		v, err := c.GetSymbolVersion(t.Context())
		switch {
		case err == nil && v == 42:
			got++
		case errors.Is(err, ErrTransportClosed):
			lost++
		default:
			t.Logf("run %d: unexpected outcome v=%d err=%v", i, v, err)
		}
		_ = c.Close()
		srv.stop()
	}
	t.Logf("answered-then-closed: %d/%d replies delivered, %d lost to ErrTransportClosed", got, runs, lost)
	if lost > 0 {
		t.Errorf("%d of %d replies were discarded despite having arrived", lost, runs)
	}
	// Without this the test passes vacuously: an unexpected error every run leaves got and lost at
	// 0, the default branch only logs, and the check above is satisfied by delivering nothing.
	if got+lost != runs {
		t.Errorf("only %d of %d runs reached a known outcome (%d delivered, %d lost); the rest failed some other way "+
			"and this test cannot speak to the behavior it exists to pin", got+lost, runs, got, lost)
	}
}

func TestAMSHeaderSize_Constant(t *testing.T) {
	if AMSHeaderSize != 32 {
		t.Errorf("AMSHeaderSize = %d, want 32", AMSHeaderSize)
	}
}

func TestEncodeAMSHeader_LengthIs32(t *testing.T) {
	h := AMSHeader{
		Target:    AMSAddress{NetID: [6]byte{5, 154, 236, 19, 1, 1}, Port: 851},
		Source:    AMSAddress{NetID: [6]byte{192, 168, 3, 52, 1, 1}, Port: 40000},
		Command:   CommandIDRead,
		State:     4,
		Length:    12,
		ErrorCode: 0,
		InvokeID:  42,
	}
	got := EncodeAMSHeader(h)
	if len(got) != AMSHeaderSize {
		t.Errorf("EncodeAMSHeader returned %d bytes, want %d", len(got), AMSHeaderSize)
	}
}

func TestEncodeAMSHeader_ParseRoundTrip(t *testing.T) {
	original := AMSHeader{
		Target:    AMSAddress{NetID: [6]byte{5, 154, 236, 19, 1, 1}, Port: 851},
		Source:    AMSAddress{NetID: [6]byte{192, 168, 3, 52, 1, 1}, Port: 40000},
		Command:   CommandIDDeviceNotification,
		State:     5,
		Length:    256,
		ErrorCode: 0,
		InvokeID:  0xDEADBEEF,
	}
	encoded := EncodeAMSHeader(original)
	parsed, err := ParseAMSHeader(encoded)
	if err != nil {
		t.Fatalf("ParseAMSHeader: %v", err)
	}
	if parsed != original {
		t.Errorf("round-trip mismatch:\n got  %+v\n want %+v", parsed, original)
	}
}

func TestParseAMSHeader_RejectsShort(t *testing.T) {
	cases := [][]byte{
		nil,
		{},
		make([]byte, 31), // one byte short
	}
	for i, b := range cases {
		t.Run("", func(t *testing.T) {
			if _, err := ParseAMSHeader(b); err == nil {
				t.Errorf("case %d (len=%d): expected error, got nil", i, len(b))
			}
		})
	}
}

func TestParseAMSHeader_IgnoresTrailingBytes(t *testing.T) {
	h := AMSHeader{
		Target:   AMSAddress{NetID: [6]byte{1, 2, 3, 4, 1, 1}, Port: 851},
		Source:   AMSAddress{NetID: [6]byte{5, 6, 7, 8, 1, 1}, Port: 40000},
		Command:  CommandIDRead,
		State:    4,
		Length:   8,
		InvokeID: 1,
	}
	header := EncodeAMSHeader(h)
	withPayload := make([]byte, 0, len(header)+6)
	withPayload = append(withPayload, header...)
	withPayload = append(withPayload, 0xAA, 0xBB, 0xCC, 0xDD, 0xEE, 0xFF)
	got, err := ParseAMSHeader(withPayload)
	if err != nil {
		t.Fatalf("ParseAMSHeader with trailing payload: %v", err)
	}
	if got != h {
		t.Errorf("header mismatch:\n got  %+v\n want %+v", got, h)
	}
}

func TestEncodeAMSHeader_WireFormat(t *testing.T) {
	// Wire layout per the Beckhoff spec: offsets 0-7 target, 8-15 source, 16-17 command, 18-19
	// state, 20-23 length, 24-27 errorcode, 28-31 invokeID.
	h := AMSHeader{
		Target:    AMSAddress{NetID: [6]byte{1, 2, 3, 4, 5, 6}, Port: 0x0851},
		Source:    AMSAddress{NetID: [6]byte{0xA, 0xB, 0xC, 0xD, 0xE, 0xF}, Port: 0x9C40},
		Command:   0x0009,
		State:     0x0004,
		Length:    0x00000020,
		ErrorCode: 0x00000000,
		InvokeID:  0x00000001,
	}
	b := EncodeAMSHeader(h)

	// Target NetID at 0..5
	if !bytes.Equal(b[0:6], []byte{1, 2, 3, 4, 5, 6}) {
		t.Errorf("target netid bytes wrong: %x", b[0:6])
	}
	// Target Port at 6..7 (little-endian 0x0851)
	if b[6] != 0x51 || b[7] != 0x08 {
		t.Errorf("target port bytes wrong: %x %x", b[6], b[7])
	}
	// Source NetID at 8..13
	if !bytes.Equal(b[8:14], []byte{0xA, 0xB, 0xC, 0xD, 0xE, 0xF}) {
		t.Errorf("source netid bytes wrong: %x", b[8:14])
	}
	// Command at 16..17 (little-endian 0x0009)
	if b[16] != 0x09 || b[17] != 0x00 {
		t.Errorf("command bytes wrong: %x %x", b[16], b[17])
	}
	// InvokeID at 28..31 (little-endian 0x00000001)
	if b[28] != 0x01 || b[29] != 0x00 || b[30] != 0x00 || b[31] != 0x00 {
		t.Errorf("invokeID bytes wrong: %x %x %x %x", b[28], b[29], b[30], b[31])
	}
}

func TestParseAMSHeader_RejectsOversizedLength(t *testing.T) {
	h := AMSHeader{
		Target:   AMSAddress{NetID: [6]byte{1, 2, 3, 4, 1, 1}, Port: 851},
		Source:   AMSAddress{NetID: [6]byte{5, 6, 7, 8, 1, 1}, Port: 40000},
		Command:  CommandIDRead,
		State:    4,
		Length:   MaxAMSPayloadSize + 1, // one byte over the cap
		InvokeID: 1,
	}
	bad := EncodeAMSHeader(h)
	if _, err := ParseAMSHeader(bad); err == nil {
		t.Errorf("ParseAMSHeader should reject Length=%d > MaxAMSPayloadSize=%d", h.Length, MaxAMSPayloadSize)
	}
}

func TestParseAMSHeader_AcceptsExactCapLength(t *testing.T) {
	h := AMSHeader{
		Target:   AMSAddress{NetID: [6]byte{1, 2, 3, 4, 1, 1}, Port: 851},
		Source:   AMSAddress{NetID: [6]byte{5, 6, 7, 8, 1, 1}, Port: 40000},
		Command:  CommandIDRead,
		State:    4,
		Length:   MaxAMSPayloadSize, // exact cap is allowed
		InvokeID: 1,
	}
	ok := EncodeAMSHeader(h)
	if _, err := ParseAMSHeader(ok); err != nil {
		t.Errorf("ParseAMSHeader rejected exact-cap Length=%d: %v", h.Length, err)
	}
}
