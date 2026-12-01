package ads

import (
	"context"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"go/types"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// dynamicMsg stands for a message that is not a string literal.
const dynamicMsg = "<dynamic>"

func TestLogCode_AddsCodeCategoryAndReturnCode(t *testing.T) {
	logs := &testLogHandler{}
	err := fmt.Errorf("add: %w", ReturnCodeDeviceNoMoreHandles)
	logCode(context.Background(), slog.New(logs), slog.LevelWarn, CodeNotifAddRefused, err, "symbol", "MAIN.a")
	r := logs.findByAttr("code", string(CodeNotifAddRefused))
	if r == nil {
		t.Fatal("no record written")
	}
	if r.Message != catalog[CodeNotifAddRefused].doc {
		t.Errorf("message %q, want the catalog text %q", r.Message, catalog[CodeNotifAddRefused].doc)
	}
	want := map[string]string{
		"code": string(CodeNotifAddRefused), "category": string(CategoryPLC),
		"ads_code": "0x0716", "error": err.Error(), "symbol": "MAIN.a",
	}
	for k, v := range want {
		if r.Attrs[k] != v {
			t.Errorf("attr %s = %q, want %q", k, r.Attrs[k], v)
		}
	}
}

func TestLogCode_RouterCodeAndNoError(t *testing.T) {
	logs := &testLogHandler{}
	lg := slog.New(logs)
	logCode(context.Background(), lg, slog.LevelError, CodeTargetPortNotFound, AMSError{Code: ReturnCodeGlobalTargetPortNotFound})
	logCode(context.Background(), lg, slog.LevelWarn, CodeSessionClosed, nil)
	if got := logs.findByAttr("code", string(CodeTargetPortNotFound)).Attrs["ads_code"]; got != "0x0006" {
		t.Errorf("router ads_code = %q, want 0x0006", got)
	}
	plain := logs.findByAttr("code", string(CodeSessionClosed)).Attrs
	if _, ok := plain["error"]; ok {
		t.Error("a nil error was logged as an attribute")
	}
	if _, ok := plain["ads_code"]; ok {
		t.Error("ads_code logged without a return code")
	}
}

// The record names the line that called logCode, not logCode itself.
func TestLogCode_SourceIsCaller(t *testing.T) {
	var got slog.Record
	lg := slog.New(recordFunc(func(r slog.Record) { got = r }))
	logCode(context.Background(), lg, slog.LevelWarn, CodeSessionClosed, nil)
	fn, file := recordSite(got)
	if filepath.Base(file) != "log_test.go" || !strings.HasSuffix(fn, "TestLogCode_SourceIsCaller") {
		t.Errorf("record source = %s in %s, want this test", fn, file)
	}
}

// Every Warn or Error log site in the package goes through logCode.
func TestEveryInfoWarnErrorLogHasCode(t *testing.T) {
	for _, site := range uncodedLogSites(t) {
		t.Errorf("%s logs at Info or above without a code; use logCode", site)
	}
}

// A cleanup that worked, or a fallback that works, is not a fault: it logs
// below Warn whatever the code.
func TestCleanup_LogsAtInfo(t *testing.T) {
	quiet := map[string]bool{"CodeNotifHandlesReleased": true, "CodeCapabilitySumUnsupported": true}
	found := 0
	forEachLogCode(t, func(pos string, call *ast.CallExpr) {
		if !quiet[types.ExprString(call.Args[3])] {
			return
		}
		found++
		if level := types.ExprString(call.Args[2]); level == "slog.LevelWarn" || level == "slog.LevelError" {
			t.Errorf("%s logs %s at %s, want Info or below", pos, types.ExprString(call.Args[3]), level)
		}
	})
	if found == 0 {
		t.Fatal("no cleanup log sites found; the guard checks nothing")
	}
}

// forEachLogCode calls fn for every logCode call in the package's non-test files.
func forEachLogCode(t *testing.T, fn func(pos string, call *ast.CallExpr)) {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if id, isIdent := callIdent(call, ok); isIdent && id == "logCode" && len(call.Args) >= 6 {
				fn(fset.Position(call.Pos()).String(), call)
			}
			return true
		})
	}
}

func callIdent(call *ast.CallExpr, ok bool) (string, bool) {
	if !ok {
		return "", false
	}
	id, ok := call.Fun.(*ast.Ident)
	if !ok {
		return "", false
	}
	return id.Name, true
}

func TestLogRecordProblem(t *testing.T) {
	tests := []struct {
		name  string
		file  string
		level slog.Level
		msg   string
		attrs map[string]string
		want  string
	}{
		{name: "info passes", file: "session.go", level: slog.LevelInfo, msg: "x"},
		{
			name: "coded warn passes", file: "session.go", level: slog.LevelWarn, msg: "x",
			attrs: map[string]string{"code": string(CodeSessionClosed), "category": string(CategoryTransient)},
		},
		{name: "test file passes", file: "x_test.go", level: slog.LevelError, msg: "x"},
		{name: "uncoded warn fails", file: "session.go", level: slog.LevelWarn, msg: "other", want: "without a code"},
		{
			name: "unknown code fails", file: "session.go", level: slog.LevelError, msg: "x",
			attrs: map[string]string{"code": "ads.no.such", "category": "bug"}, want: "not in the catalog",
		},
		{
			name: "wrong category fails", file: "session.go", level: slog.LevelError, msg: "x",
			attrs: map[string]string{"code": string(CodeTCPDialFailed), "category": "plc"}, want: "category",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := logRecordProblem(tt.file, tt.level, tt.msg, tt.attrs)
			if tt.want == "" && got != "" || !strings.Contains(got, tt.want) {
				t.Errorf("logRecordProblem = %q, want %q", got, tt.want)
			}
		})
	}
}

// logSiteKey names a log site by file, enclosing function and message, which
// survive edits that move lines.
func logSiteKey(file string, fn string, msg string) string {
	return fmt.Sprintf("%s %s %q", file, fn, msg)
}

var logMethods = map[string]int{ // method name -> index of the message argument
	"Info": 0, "Warn": 0, "Error": 0, "InfoContext": 1, "WarnContext": 1, "ErrorContext": 1,
	"Log": 2, "LogAttrs": 2,
}

// quietLevels are the levels a Log call may name without a code.
var quietLevels = map[string]bool{"slog.LevelDebug": true, "LevelTrace": true}

// uncodedLogSites lists every direct Info, Warn or Error call on a logger in the
// package's non-test files; logCode calls are not direct calls.
func uncodedLogSites(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var sites []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		for _, d := range f.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Body == nil {
				continue
			}
			fn := funcDeclName(fd)
			ast.Inspect(fd.Body, func(n ast.Node) bool {
				if msg, ok := uncodedLogCall(n); ok {
					sites = append(sites, logSiteKey(name, fn, msg))
				}
				return true
			})
		}
	}
	slices.Sort(sites)
	return slices.Compact(sites)
}

func funcDeclName(fd *ast.FuncDecl) string {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return fd.Name.Name
	}
	recv := types.ExprString(fd.Recv.List[0].Type)
	recv = strings.TrimPrefix(recv, "*")
	if i := strings.IndexByte(recv, '['); i >= 0 {
		recv = recv[:i]
	}
	return recv + "." + fd.Name.Name
}

// uncodedLogCall reports whether n is a Warn or Error call on a logger, and
// its message.
func uncodedLogCall(n ast.Node) (string, bool) {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return "", false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return "", false
	}
	idx, ok := logMethods[sel.Sel.Name]
	if !ok || !strings.Contains(strings.ToLower(types.ExprString(sel.X)), "log") {
		return "", false
	}
	if idx == 2 && (len(call.Args) < 2 || quietLevels[types.ExprString(call.Args[1])]) {
		return "", false
	}
	if len(call.Args) <= idx {
		return dynamicMsg, true
	}
	lit, ok := call.Args[idx].(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return dynamicMsg, true
	}
	msg, err := strconv.Unquote(lit.Value)
	if err != nil {
		return dynamicMsg, true
	}
	return msg, true
}

// logRecordProblem: a record the library writes at Warn or above needs a
// cataloged code with its category.
func logRecordProblem(file string, level slog.Level, msg string, attrs map[string]string) string {
	if level < slog.LevelWarn || strings.HasSuffix(file, "_test.go") {
		return ""
	}
	code, ok := attrs["code"]
	if !ok {
		return fmt.Sprintf("%s logged %q at %s without a code", file, msg, level)
	}
	def, ok := catalog[Code(code)]
	switch {
	case !ok:
		return fmt.Sprintf("%s logged code %q, which is not in the catalog", file, code)
	case !def.byReturnCode && attrs["category"] != string(def.category):
		return fmt.Sprintf("%s logged %s with category %q, want %q", file, code, attrs["category"], def.category)
	default:
		return ""
	}
}

// recordSite is the function and file that wrote r.
func recordSite(r slog.Record) (string, string) {
	if r.PC == 0 {
		return "", ""
	}
	f, _ := runtime.CallersFrames([]uintptr{r.PC}).Next()
	return f.Function, f.File
}

// logCheck collects the records that fail logRecordProblem across the whole
// test binary; TestMain reports them after the tests ran.
var logCheck struct {
	mu       sync.Mutex
	on       bool
	problems map[string]int
}

func checkLogRecord(r slog.Record, attrs map[string]string) {
	if r.Level < slog.LevelWarn {
		return
	}
	logCheck.mu.Lock()
	defer logCheck.mu.Unlock()
	if !logCheck.on {
		return // the check is off outside TestMain
	}
	_, file := recordSite(r)
	if p := logRecordProblem(filepath.Base(file), r.Level, r.Message, attrs); p != "" {
		logCheck.problems[p]++
	}
}

// runWithLogCheck runs the tests with every record the package's default
// logger or a testLogHandler sees checked, and fails the run on a problem.
func runWithLogCheck(m *testing.M) int {
	logCheck.mu.Lock()
	logCheck.on, logCheck.problems = true, map[string]int{}
	logCheck.mu.Unlock()

	lg := slog.New(&checkingHandler{inner: slog.NewTextHandler(os.Stderr, nil)})
	slog.SetDefault(lg)
	SetDefaultLogger(lg)
	code := m.Run()

	logCheck.mu.Lock()
	defer logCheck.mu.Unlock()
	problems := make([]string, 0, len(logCheck.problems))
	for p, n := range logCheck.problems {
		problems = append(problems, fmt.Sprintf("%s (%d times)", p, n))
	}
	slices.Sort(problems)
	for _, p := range problems {
		fmt.Fprintln(os.Stderr, "log check:", p)
	}
	if len(problems) > 0 && code == 0 {
		return 1
	}
	return code
}

// checkingHandler passes records on and checks each one on the way.
type checkingHandler struct {
	inner slog.Handler
	with  []slog.Attr
}

func (h *checkingHandler) Enabled(ctx context.Context, l slog.Level) bool {
	return l >= slog.LevelWarn || h.inner.Enabled(ctx, l)
}

func (h *checkingHandler) Handle(ctx context.Context, r slog.Record) error {
	attrs := map[string]string{}
	for _, a := range h.with {
		collectAttr(attrs, nil, a)
	}
	r.Attrs(func(a slog.Attr) bool {
		collectAttr(attrs, nil, a)
		return true
	})
	checkLogRecord(r, attrs)
	if !h.inner.Enabled(ctx, r.Level) {
		return nil
	}
	return h.inner.Handle(ctx, r)
}

func (h *checkingHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &checkingHandler{inner: h.inner.WithAttrs(attrs), with: append(slices.Clone(h.with), attrs...)}
}

func (h *checkingHandler) WithGroup(name string) slog.Handler {
	return &checkingHandler{inner: h.inner.WithGroup(name), with: h.with}
}

// recordFunc is a handler that hands every record to a function.
type recordFunc func(slog.Record)

func (recordFunc) Enabled(context.Context, slog.Level) bool { return true }

func (f recordFunc) Handle(_ context.Context, r slog.Record) error {
	f(r)
	return nil
}

func (f recordFunc) WithAttrs([]slog.Attr) slog.Handler { return f }
func (f recordFunc) WithGroup(string) slog.Handler      { return f }

// A receiver too slow for the samples drops them one by one; the warning comes
// once per interval with the count, not once per sample.
func TestConsumerDrops_WarnOncePerInterval(t *testing.T) {
	sess := newNotifTestSession()
	logs := &testLogHandler{}
	sess.logger = slog.New(logs)
	ch := make(chan *Update) // nobody reads it
	for range 100 {
		sess.deliverNotification(context.Background(), ch, &Update{}, 42, "MAIN.x")
	}
	if got := logs.countByAttr("code", string(CodeNotifConsumerSlow)); got != 1 {
		t.Errorf("100 dropped samples logged %d warnings, want 1", got)
	}
}

// An error with the logged code adds only its detail; the catalog text is the message.
func TestLogCode_SameCodeErrorLogsOnlyItsDetail(t *testing.T) {
	logs := &testLogHandler{}
	err := newError(CodeSessionDisconnected, "", ErrTransportClosed)
	logCode(context.Background(), slog.New(logs), slog.LevelWarn, CodeSessionDisconnected, err)
	r := logs.findByAttr("code", string(CodeSessionDisconnected))
	if r == nil {
		t.Fatal("no record written")
	}
	if got := r.Attrs["error"]; got != ErrTransportClosed.Error() {
		t.Errorf("error attr %q, want only the detail %q", got, ErrTransportClosed.Error())
	}
}

func TestLogGate_OnceThenDebug(t *testing.T) {
	var g logGate
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("first once = %v, want Warn", got)
	}
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelDebug {
		t.Errorf("second once = %v, want Debug", got)
	}
	if got := g.once(0, "other", slog.LevelError); got != slog.LevelError {
		t.Errorf("another key = %v, want Error", got)
	}
}

func TestLogGate_OncePerConnection(t *testing.T) {
	var g logGate
	g.once(1, "k", slog.LevelWarn)
	if got := g.once(1, "k", slog.LevelWarn); got != slog.LevelDebug {
		t.Errorf("same connection = %v, want Debug", got)
	}
	if got := g.once(2, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("new connection = %v, want Warn", got)
	}
}

func TestLogGate_ForgetStartsAgain(t *testing.T) {
	var g logGate
	g.once(0, "k", slog.LevelWarn)
	g.forget(0, "k")
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("after forget = %v, want Warn", got)
	}
}

func TestLogGate_EveryCountsWhatItHeld(t *testing.T) {
	var g logGate
	t0 := time.Now()
	if ok, held := g.every("k", time.Minute, t0); !ok || held != 0 {
		t.Fatalf("first every = %v, %d; want true, 0", ok, held)
	}
	for i := range 3 {
		if ok, _ := g.every("k", time.Minute, t0.Add(time.Duration(i+1)*time.Second)); ok {
			t.Fatalf("every inside the interval reported")
		}
	}
	ok, held := g.every("k", time.Minute, t0.Add(time.Minute))
	if !ok || held != 3 {
		t.Errorf("every after the interval = %v, %d; want true, 3", ok, held)
	}
}

func TestLogGate_ZeroValueAndNilAreUsable(t *testing.T) {
	var g *logGate
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("nil gate once = %v, want Warn", got)
	}
	if ok, _ := g.every("k", time.Second, time.Now()); !ok {
		t.Error("nil gate every held a line")
	}
}

// monoAt is a monoNanos reading offset by d, for seeding windows in tests.
func monoAt(d time.Duration) int64 { return monoNanos() + int64(d) }

// withProductionLoggers runs fn with the package default as it ships and
// slog.Default recording, then puts both back.
func withProductionLoggers(t *testing.T, fn func(slogDefault *testLogHandler)) {
	t.Helper()
	pkgDefault, stdDefault := getDefaultLogger(), slog.Default()
	defaultLoggerPtr.Store(slog.New(slog.DiscardHandler))
	rec := &testLogHandler{}
	slog.SetDefault(slog.New(rec))
	defer func() {
		defaultLoggerPtr.Store(pkgDefault)
		slog.SetDefault(stdDefault)
	}()
	fn(rec)
}

// A library logs only when asked to: a session given no logger writes nothing,
// not even to slog.Default, through connect, warnings, reads, a drop and close.
func TestDefaultSession_WritesNothingToSlogDefault(t *testing.T) {
	withProductionLoggers(t, func(slogDefault *testLogHandler) {
		synctest.Test(t, func(t *testing.T) {
			srv := startPipeServer(t)
			newFakeHandlePLC(t, srv, "MAIN.a")
			sess := pipeSession(t, srv, WithLocalBindIP("not an ip"), WithAutoReconnect(true))
			if err := sess.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			_, _ = sess.ReadFromSymbol(context.Background(), "MAIN.a")
			srv.closeClientConns()
			time.Sleep(5 * time.Second)
			sess.Close()
		})
		if n := len(slogDefault.all()); n != 0 {
			t.Errorf("a session without a logger wrote %d records to slog.Default, want 0; first: %+v", n, slogDefault.all()[0])
		}
	})
}

func TestDefaultClient_WritesNothing(t *testing.T) {
	withProductionLoggers(t, func(slogDefault *testLogHandler) {
		srv := startScriptableServer(t)
		defer srv.stop()
		c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
		_, _ = c.GetSymbolVersion(t.Context()) // a timeout logs Warn when a logger is set
		_ = c.Close()
		if n := len(slogDefault.all()); n != 0 {
			t.Errorf("a client without a logger wrote %d records to slog.Default, want 0", n)
		}
	})
}

func TestWithLogger_ReceivesCodeAndCategory(t *testing.T) {
	logs := &testLogHandler{}
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithLogger(slog.New(logs)), WithLocalBindIP("not an ip"))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	r := logs.findByAttr("option", "WithLocalBindIP")
	if r == nil {
		t.Fatal("the rejected option logged nothing to the given logger")
	}
	if r.Level != slog.LevelWarn || r.Attrs["code"] != string(CodeConfigOptionRejected) || r.Attrs["category"] != string(CategoryConfig) {
		t.Errorf("record = %+v, want Warn with code %s and category %s", r, CodeConfigOptionRejected, CategoryConfig)
	}
}
