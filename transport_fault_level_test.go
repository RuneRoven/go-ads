package ads

import (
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

// transport_fault_level_test.go — the handshake log-level gating.
//
// A cold start is probe → PLC rejects an unknown NetID → register route →
// redial. Every fault in that sequence is an expected state, not a failure, and
// downstream log-based health checks fail a component on any single ERROR line
// in their window. So the gating is only as good as its least-covered site:
// one un-gated transport fault re-breaks the whole thing, which is exactly what
// happened the first time (four sites gated, six missed).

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

// TestTransportFaultLevel_Nests is why the state is a counter and not a bool.
// ensureRoute opens a handshake region around the probe and awaitRouteActive
// opens another around each of its own attempts, so the regions overlap. With a
// flag the inner end clears the outer region and the rest of the cold start logs
// its expected faults at ERROR — the bug this replaces.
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
	for logs.findByMessage("transport down") == nil && time.Now().Before(deadline) {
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

// TestHandshakeGating_PerSite is the behavioural cover for the individual log
// sites. The source guard below can only see wording; this drives each fault for
// real and asserts the level *depends* on the handshake — the same provocation
// run twice, once inside a handshake region and once outside. The outside half
// is the mutation detector: un-gate any one of these sites and its "want Error"
// half still passes while the "want Debug" half fails, so a missing gate cannot
// hide behind a test that only ever looks at one state.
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
			wantMsg: "sendRequest aborted due to timeout",
		},
		{
			name:    "write request times out",
			arm:     func(srv *scriptableServer) { srv.delayBefore(CommandIDWrite, 0x4020, stall) },
			provoke: func(t *testing.T, c *Client) error { return c.Write(t.Context(), 0x4020, 0, []byte{1}) },
			wantMsg: "sendRequest aborted due to timeout",
		},
		{
			name:    "read state times out",
			arm:     func(srv *scriptableServer) { srv.delayBefore(CommandIDReadState, 0, stall) },
			provoke: func(t *testing.T, c *Client) error { _, err := c.ReadState(t.Context()); return err },
			wantMsg: "sendRequest aborted due to timeout",
		},
		{
			name:    "connection dropped mid-request",
			arm:     func(srv *scriptableServer) { srv.dropConnAfter(CommandIDRead, 1) },
			provoke: func(t *testing.T, c *Client) error { _, err := c.GetSymbolVersion(t.Context()); return err },
			wantMsg: "transport down",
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
				for logs.findByMessage(tc.wantMsg) == nil && time.Now().Before(deadline) {
					time.Sleep(10 * time.Millisecond)
				}
				rec := logs.findByMessage(tc.wantMsg)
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

// TestNoUngatedTransportDownLogs is a source guard. The behavioural test above can
// only reach the paths it can provoke; this one pins the invariant across every
// site, including ones added later: a "transport down" fault must never be logged
// at a hardcoded Error level, because whether it IS an error depends on whether a
// handshake is in flight.
//
// Parsed, not grepped. The regex this replaces required the call and the message to
// sit on one source line and matched only logger.Error, so two mutations walked
// straight through it: wrapping the call across lines, and switching
// logger.Log(ctx, c.transportFaultLevel(), ...) to logger.Log(ctx, slog.LevelError,
// ...). Its file list was hardcoded too, so a new file was invisible. This walks
// every .go file in the package and inspects the actual call expressions.
//
// Deliberately narrow: it only looks at calls whose message mentions a transport
// going down, so protocol and programming faults (header parse, sanity limit,
// binary.Write) stay at Error, which is where they belong.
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
				// logCode(ctx, logger, level, code, err, msg, ...)
				if mentionsTransportDown(call.Args) && (len(call.Args) < 3 || !isTransportFaultLevelCall(call.Args[2])) {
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
			// Info and Warn are inspected too. They were not, which left a hole
			// exactly where a hole is least visible: a transport-down line logged at
			// a hardcoded Info or Warn passed the guard silently, so the guard looked
			// like coverage while permitting the thing it exists to forbid. The level
			// of a transport fault is transportFaultLevel()'s decision on every path
			// -- that is what keeps an expected RST during a cold-start probe out of
			// the operator's error stream.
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

// mentionsTransportDown reports whether any argument is a string literal about a
// transport going down. Excludes the two faults that mean corruption rather than a
// link that went away, which are legitimately Error.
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

// isTransportFaultLevelCall reports whether an expression is a call to
// transportFaultLevel() — the gate that decides whether a transport fault is an
// error or an expected consequence of a handshake in flight.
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
