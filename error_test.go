package ads

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

var updateErrorsDoc = flag.Bool("update-errors", false, "rewrite ERRORS.md from the catalog")

func TestError_IsMatchesCodeAndSentinels(t *testing.T) {
	err := fmt.Errorf("outer: %w", newError(CodeSessionClosed, "ReadFromSymbol", nil))
	for _, target := range []error{CodeSessionClosed, &Error{Code: CodeSessionClosed}, ErrDisconnected, ErrTransportClosed} {
		if !errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = false, want true", err, target)
		}
	}
	for _, target := range []error{CodeTCPClosed, ErrRouteNotServed} {
		if errors.Is(err, target) {
			t.Errorf("errors.Is(%v, %v) = true, want false", err, target)
		}
	}
}

func TestError_UnwrapReachesReturnCode(t *testing.T) {
	err := newError(CodeReadItemFailed, "ReadMultipleSymbols", ReturnCodeDeviceSymbolNoFound)
	var rc ReturnCode
	if !errors.As(err, &rc) || rc != ReturnCodeDeviceSymbolNoFound {
		t.Errorf("errors.As reached %v, want 0x0710", rc)
	}
	if !errors.Is(err, ReturnCodeDeviceSymbolNoFound) {
		t.Error("errors.Is does not reach the PLC's return code")
	}
}

// A router rejection stays distinguishable from a device answer under the code.
func TestError_AMSErrorStillReachable(t *testing.T) {
	err := newError(CodeTargetPortNotFound, "Connect", AMSError{Code: ReturnCodeGlobalTargetPortNotFound})
	var ams AMSError
	if !errors.As(err, &ams) || ams.Code != ReturnCodeGlobalTargetPortNotFound {
		t.Errorf("errors.As(AMSError) = %v, want the router's 0x0006", ams)
	}
}

func TestError_MessageNamesOpDocAndCode(t *testing.T) {
	got := newError(CodeSymbolNotFound, "WriteToSymbol", ReturnCodeDeviceSymbolNoFound).Error()
	for _, want := range []string{"WriteToSymbol: ", "(ads.symbol.not_found)", ReturnCodeDeviceSymbolNoFound.Error()} {
		if !strings.Contains(got, want) {
			t.Errorf("message %q lacks %q", got, want)
		}
	}
}

// Codes that carry a PLC answer take that answer's category; others are fixed.
func TestCategoryOf(t *testing.T) {
	tests := []struct {
		name string
		code Code
		err  error
		want Category
	}{
		{name: "fixed category", code: CodeTCPDialFailed, want: CategoryTransient},
		{name: "refused symbol", code: CodeNotifAddRefused, err: ReturnCodeDeviceSymbolNoFound, want: CategoryConfig},
		{name: "version changed", code: CodeReadItemFailed, err: ReturnCodeDeviceSymbolVersionInvalid, want: CategoryTransient},
		{name: "no handles left", code: CodeNotifAddRefused, err: ReturnCodeDeviceNoMoreHandles, want: CategoryPLC},
		{name: "no return code", code: CodeWriteItemFailed, err: errors.New("x"), want: CategoryPLC},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := categoryOf(tt.code, tt.err); got != tt.want {
				t.Errorf("categoryOf(%s, %v) = %s, want %s", tt.code, tt.err, got, tt.want)
			}
		})
	}
}

var codeForm = regexp.MustCompile(`^(ams|ads)\.[a-z][a-z0-9_]*\.[a-z][a-z0-9_]*$`)

// Every declared code is well formed, in the catalog, and the catalog holds
// nothing else.
func TestErrorCatalogue_CodesWellFormed(t *testing.T) {
	declared := declaredCodes(t)
	if len(declared) != len(catalog) {
		t.Errorf("%d codes declared, %d in the catalog", len(declared), len(catalog))
	}
	for _, c := range declared {
		if !codeForm.MatchString(string(c)) || strings.Contains(string(c), "0x") {
			t.Errorf("code %q is not layer.area.case in snake_case", c)
		}
		def, ok := catalog[c]
		switch {
		case !ok:
			t.Errorf("code %q is declared but not in the catalog", c)
		case def.doc == "":
			t.Errorf("code %q has no doc", c)
		case def.category == "":
			t.Errorf("code %q has no category", c)
		default:
		}
	}
}

// declaredCodes parses error.go for the Code constants it declares.
func declaredCodes(t *testing.T) []Code {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "error.go", nil, 0)
	if err != nil {
		t.Fatalf("parse error.go: %v", err)
	}
	var out []Code
	for _, d := range f.Decls {
		g, ok := d.(*ast.GenDecl)
		if !ok || g.Tok != token.CONST {
			continue
		}
		for _, s := range g.Specs {
			vs, ok := s.(*ast.ValueSpec)
			if !ok {
				continue
			}
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "Code" {
				continue
			}
			for _, v := range vs.Values {
				if lit, ok := v.(*ast.BasicLit); ok {
					out = append(out, Code(strings.Trim(lit.Value, `"`)))
				}
			}
		}
	}
	return out
}

// Every exported sentinel is reachable from at least one code, so a caller that
// moves from sentinels to codes loses nothing.
func TestErrorCatalogue_EverySentinelMapped(t *testing.T) {
	sentinels := map[string]error{
		"ErrBatchNoResult": ErrBatchNoResult, "ErrBatchSymbolUnresolved": ErrBatchSymbolUnresolved,
		"ErrBatchSymbolVanished": ErrBatchSymbolVanished, "ErrBatchValueUnparsable": ErrBatchValueUnparsable,
		"ErrBatchValueUnserializable": ErrBatchValueUnserializable, "ErrDisconnected": ErrDisconnected,
		"ErrEstablishedDropped": ErrEstablishedDropped, "ErrNotificationChannelMismatch": ErrNotificationChannelMismatch,
		"ErrNotificationDuplicate": ErrNotificationDuplicate, "ErrNotificationStrandedByReload": ErrNotificationStrandedByReload,
		"ErrNotificationSymbolVanished": ErrNotificationSymbolVanished, "ErrNotificationTransportFailure": ErrNotificationTransportFailure,
		"ErrRouteNotServed":     ErrRouteNotServed,
		"ErrRouterUnresponsive": ErrRouterUnresponsive, "ErrRuntimeNotRunning": ErrRuntimeNotRunning,
		"ErrTransportClosed": ErrTransportClosed,
	}
	for name, s := range sentinels {
		found := false
		for _, def := range catalog {
			found = found || slices.Contains(def.sentinels, s)
		}
		if !found {
			t.Errorf("%s is not mapped to any code", name)
		}
	}
}

// ERRORS.md is the catalog as a reference table; regenerate with -update-errors.
func TestErrorCatalogueMatchesDoc(t *testing.T) {
	want := errorsDoc()
	if *updateErrorsDoc {
		if err := os.WriteFile("ERRORS.md", []byte(want), 0o600); err != nil {
			t.Fatalf("write ERRORS.md: %v", err)
		}
	}
	got, err := os.ReadFile("ERRORS.md")
	if err != nil {
		t.Fatalf("read ERRORS.md (run with -update-errors): %v", err)
	}
	if string(got) != want {
		t.Error("ERRORS.md differs from the catalog; run go test -run TestErrorCatalogueMatchesDoc -update-errors")
	}
}

func errorsDoc() string {
	var b strings.Builder
	b.WriteString("# Error and warning codes\n\n")
	b.WriteString("Generated from `error.go`; do not edit. Every error the library returns is an `*ads.Error`")
	b.WriteString(" with one of these codes; match it with `errors.Is(err, ads.CodeX)`. Every Info, Warn and Error")
	b.WriteString(" log record carries the attributes `code` and `category`.\n\n")
	b.WriteString("| Category | Who acts |\n|---|---|\n")
	b.WriteString("| transient | nobody: a retry or reconnect fixes it, unless it persists |\n")
	b.WriteString("| config | the user: wrong configuration, such as a NetID, port or symbol name |\n")
	b.WriteString("| plc | the PLC owner: overloaded, not in RUN, or misconfigured on its side |\n")
	b.WriteString("| bug | the library authors |\n")
	b.WriteString("| event | nobody: normal operation, logged at Info |\n\n")
	b.WriteString("| Code | Category | Meaning | Hint | Also matches |\n|---|---|---|---|---|\n")
	codes := make([]string, 0, len(catalog))
	for c := range catalog {
		codes = append(codes, string(c))
	}
	slices.Sort(codes)
	names := sentinelNames()
	for _, c := range codes {
		def := catalog[Code(c)]
		cat := string(def.category)
		if def.byReturnCode {
			cat = "by return code"
		}
		var also []string
		for _, s := range def.sentinels {
			also = append(also, "`"+names[s]+"`")
		}
		fmt.Fprintf(&b, "| `%s` | %s | %s | %s | %s |\n", c, cat, def.doc, def.hint, strings.Join(also, ", "))
	}
	return b.String()
}

func sentinelNames() map[error]string {
	return map[error]string{
		ErrBatchNoResult: "ErrBatchNoResult", ErrBatchSymbolUnresolved: "ErrBatchSymbolUnresolved",
		ErrBatchSymbolVanished: "ErrBatchSymbolVanished", ErrBatchValueUnparsable: "ErrBatchValueUnparsable",
		ErrBatchValueUnserializable: "ErrBatchValueUnserializable", ErrDisconnected: "ErrDisconnected",
		ErrEstablishedDropped: "ErrEstablishedDropped", ErrNotificationChannelMismatch: "ErrNotificationChannelMismatch",
		ErrNotificationDuplicate: "ErrNotificationDuplicate", ErrNotificationStrandedByReload: "ErrNotificationStrandedByReload",
		ErrNotificationSymbolVanished: "ErrNotificationSymbolVanished", ErrNotificationTransportFailure: "ErrNotificationTransportFailure",
		ErrRouteNotServed:     "ErrRouteNotServed",
		ErrRouterUnresponsive: "ErrRouterUnresponsive", ErrRuntimeNotRunning: "ErrRuntimeNotRunning",
		ErrTransportClosed: "ErrTransportClosed", errTaskStatsUnsupported: "(task statistics unsupported)",
	}
}

// Every return code the category table names is one PROTOCOL.md documents.
func TestReturnCodeCategory_MatchesProtocolDoc(t *testing.T) {
	doc, err := os.ReadFile("docs/PROTOCOL.md")
	if err != nil {
		t.Fatalf("read PROTOCOL.md: %v", err)
	}
	for rc := range returnCodeCategories {
		if !strings.Contains(string(doc), fmt.Sprintf("| 0x%04X |", uint32(rc))) {
			t.Errorf("return code 0x%04X is categorized but not listed in PROTOCOL.md", uint32(rc))
		}
	}
}

// Each failure of a raw request carries its ams code and still matches what
// callers matched before: the context error, ErrTransportClosed, the router code.
func TestClientRequest_ErrorsCarryAmsCodes(t *testing.T) {
	tests := []struct {
		name    string
		arm     func(srv *scriptableServer, c *Client)
		ctx     func() (context.Context, context.CancelFunc)
		want    Code
		matches []error
	}{
		{
			name: "timeout",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
			},
			want: CodeRequestTimeout, matches: []error{context.DeadlineExceeded},
		},
		{
			name: "cancelled",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
			},
			ctx: func() (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(context.Background())
				time.AfterFunc(50*time.Millisecond, cancel)
				return ctx, cancel
			},
			want: CodeRequestCancelled, matches: []error{context.Canceled},
		},
		{
			name: "closed",
			arm:  func(_ *scriptableServer, c *Client) { _ = c.Close() },
			want: CodeTCPClosed, matches: []error{ErrTransportClosed},
		},
		{
			name: "port not found",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetPortNotFound)
			},
			want: CodeTargetPortNotFound, matches: []error{ReturnCodeGlobalTargetPortNotFound},
		},
		{
			name: "target unknown",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetNotFound)
			},
			want: CodeTargetUnreachable, matches: []error{ReturnCodeGlobalTargetNotFound},
		},
		{
			name: "mailbox full",
			arm: func(srv *scriptableServer, _ *Client) {
				srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalInsertMailboxError)
			},
			want: CodeRouterMailboxFull, matches: []error{ReturnCodeGlobalInsertMailboxError},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond,
				WithClientLogger(slog.New(&testLogHandler{})))
			if err != nil {
				t.Fatalf("Dial: %v", err)
			}
			defer func() { _ = c.Close() }()
			tt.arm(srv, c)
			ctx, cancel := context.WithCancel(context.Background())
			if tt.ctx != nil {
				ctx, cancel = tt.ctx()
			}
			defer cancel()

			_, err = c.GetSymbolVersion(ctx)
			if !errors.Is(err, tt.want) {
				t.Fatalf("GetSymbolVersion error = %v, want code %s", err, tt.want)
			}
			for _, m := range tt.matches {
				if !errors.Is(err, m) {
					t.Errorf("error %v no longer matches %v", err, m)
				}
			}
		})
	}
}

// A router rejection stays a router rejection under its code: it must not read
// as the device's verdict about an item.
func TestClientRequest_RouterCodeIsNotADeviceAnswer(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeGlobalTargetPortNotFound)

	_, err = c.GetSymbolVersion(t.Context())
	var ams AMSError
	if !errors.As(err, &ams) {
		t.Fatalf("errors.As(AMSError) failed on %v", err)
	}
	var rc ReturnCode
	if errors.As(err, &rc) {
		t.Errorf("errors.As(ReturnCode) found %v: a router rejection reads as a device answer", rc)
	}
}

func TestMailboxFull_LogsCodeAndReturnCode(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 300*time.Millisecond,
		WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer func() { _ = c.Close() }()
	srv.amsErrorAfter(CommandIDRead, 1, ReturnCodeRouterMailboxFull)
	_, _ = c.GetSymbolVersion(t.Context())

	r := logs.findByMessage("mailbox is full")
	if r == nil {
		t.Fatal("no mailbox-full warning")
	}
	if r.Attrs["code"] != string(CodeRouterMailboxFull) || r.Attrs["ads_code"] != "0x0502" {
		t.Errorf("record attrs = %v, want code %s and ads_code 0x0502", r.Attrs, CodeRouterMailboxFull)
	}
}

// A full inbound queue drops frames thousands a second; the warning is not one
// line per frame.
func TestQueueOverflow_WarnsOncePerInterval(t *testing.T) {
	logs := &testLogHandler{}
	c := &Client{ctx: context.Background(), logger: slog.New(logs)}
	for range 100 {
		c.queueOverflow(CodeQueueNotifOverflow, "notification queue full")
	}
	logs.mu.Lock()
	defer logs.mu.Unlock()
	if len(logs.records) != 1 || logs.records[0].Attrs["code"] != string(CodeQueueNotifOverflow) {
		t.Errorf("100 overflows logged %d records (%v), want 1 with code %s", len(logs.records), logs.records, CodeQueueNotifOverflow)
	}
}

// Every sentinel error is a const in error.go: callers match it with errors.Is,
// no importer can reassign it, and the list sits in one place.
func TestSentinels_AreConstantsInErrorGo(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range f.Decls {
			gd, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gd.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				checkSentinelSpec(t, name, gd.Tok, vs)
			}
		}
	}
}

func checkSentinelSpec(t *testing.T, file string, tok token.Token, vs *ast.ValueSpec) {
	t.Helper()
	if tok == token.VAR {
		for i, v := range vs.Values {
			if isErrorsNew(v) {
				t.Errorf("%s: var %s = errors.New(...); make it a sentinel const in error.go", file, vs.Names[i])
			}
		}
		return
	}
	if id, ok := vs.Type.(*ast.Ident); ok && id.Name == "sentinel" && file != "error.go" {
		t.Errorf("%s: sentinel %s is declared outside error.go", file, vs.Names[0])
	}
}

func isErrorsNew(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "errors" && sel.Sel.Name == "New"
}

// Two sentinels with the same text would compare equal; each must be unique.
func TestSentinels_TextsAreUnique(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "error.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	n := 0
	ast.Inspect(f, func(node ast.Node) bool {
		vs, ok := node.(*ast.ValueSpec)
		if !ok {
			return true
		}
		if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "sentinel" {
			return true
		}
		for i, v := range vs.Values {
			lit, ok := v.(*ast.BasicLit)
			if !ok {
				t.Errorf("sentinel %s is not a string literal", vs.Names[i])
				continue
			}
			if other, dup := seen[lit.Value]; dup {
				t.Errorf("%s and %s share the text %s", vs.Names[i], other, lit.Value)
			}
			seen[lit.Value] = vs.Names[i].Name
			n++
		}
		return true
	})
	if n == 0 {
		t.Error("no sentinel consts found in error.go")
	}
}

// The single-symbol subscribe rejects with the same sentinels and codes as the
// batch path, so a caller can branch with errors.Is on either.
func TestAddSymbolNotification_ErrorsMatchSentinels(t *testing.T) {
	tests := []struct {
		name     string
		setup    func(sess *Session) chan *Update
		code     Code
		sentinel error
	}{
		{
			name: "channel mismatch",
			setup: func(sess *Session) chan *Update {
				preSeedSymbol(sess, "MAIN.x")
				sess.notifications.lock.Lock()
				sess.notifications.notificationChannel = make(chan *Update, 1)
				sess.notifications.lock.Unlock()
				return make(chan *Update, 1)
			},
			code: CodeNotifChannelMismatch, sentinel: ErrNotificationChannelMismatch,
		},
		{
			name: "duplicate",
			setup: func(sess *Session) chan *Update {
				ch := make(chan *Update, 1)
				seedLiveNotification(sess, "MAIN.x", 7, ch)
				sess.notifications.lock.Lock()
				sess.notifications.notificationChannel = ch
				sess.notifications.lock.Unlock()
				return ch
			},
			code: CodeNotifDuplicate, sentinel: ErrNotificationDuplicate,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := newNotifTestSession()
			ch := tt.setup(sess)
			_, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
			if !errors.Is(err, tt.code) || !errors.Is(err, tt.sentinel) {
				t.Errorf("err = %v, want %s matching %v", err, tt.code, tt.sentinel)
			}
		})
	}
}

func TestSession_ClosedErrorHasCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		sess := pipeSession(t, srv)
		if _, err := sess.ReadFromSymbol(context.Background(), "MAIN.a"); !errors.Is(err, CodeSessionNotConnected) ||
			!errors.Is(err, ErrDisconnected) {
			t.Errorf("read before Connect: %v, want %s matching ErrDisconnected", err, CodeSessionNotConnected)
		}
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		sess.Close()
		_, err := sess.ReadFromSymbol(context.Background(), "MAIN.a")
		for _, target := range []error{CodeSessionClosed, ErrDisconnected, ErrTransportClosed} {
			if !errors.Is(err, target) {
				t.Errorf("read after Close: %v, want it to match %v", err, target)
			}
		}
	})
}

func TestReconnectExhausted_HasCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		sess := pipeSession(t, srv, WithMaxReconnectAttempts(2))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		sess.dial = func() (net.Conn, error) { return nil, errors.New("refused") }
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
		defer cancel()
		err := sess.Reconnect(ctx)
		if !errors.Is(err, CodeSessionReconnectExhausted) {
			t.Errorf("Reconnect = %v, want %s", err, CodeSessionReconnectExhausted)
		}
		sess.Close()
	})
}
