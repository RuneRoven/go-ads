package ads

import (
	"context"
	"encoding/binary"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// syncBudget is the most shared state the package may declare. The shell owns
// state; each removal lowers these numbers, and nothing may raise them.
var syncBudget = map[string]int{"mutex": 13, "atomic": 51, "waitgroup": 5}

// Struct fields and package vars of sync and atomic types, by kind.
func TestSyncBudget_NeverGrows(t *testing.T) {
	got := countSyncDecls(t)
	for kind, limit := range syncBudget {
		if got[kind] > limit {
			t.Errorf("%d %s declarations, budget %d: let the shell own the state", got[kind], kind, limit)
		}
		if got[kind] < limit {
			t.Errorf("%s: %d declared, budget %d: lower the budget to lock the gain in", kind, got[kind], limit)
		}
	}
}

func countSyncDecls(t *testing.T) map[string]int {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			var typ ast.Expr
			var names int
			switch d := n.(type) {
			case *ast.Field:
				typ, names = d.Type, max(len(d.Names), 1)
			case *ast.ValueSpec:
				typ, names = d.Type, len(d.Names)
			default:
				return true
			}
			if kind := syncKind(typ); kind != "" {
				got[kind] += names
			}
			return true
		})
	}
	return got
}

// syncKind names the shared-state kind of a declared type, or "".
func syncKind(e ast.Expr) string {
	if ix, ok := e.(*ast.IndexExpr); ok {
		e = ix.X // atomic.Pointer[T]
	}
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	switch {
	case pkg.Name == "sync" && (sel.Sel.Name == "Mutex" || sel.Sel.Name == "RWMutex"):
		return "mutex"
	case pkg.Name == "sync" && sel.Sel.Name == "WaitGroup":
		return "waitgroup"
	case pkg.Name == "atomic":
		return "atomic"
	default:
		return ""
	}
}

var updateCommentBaseline = flag.Bool("update-comment-baseline", false, "rewrite testdata/comment_blocks.txt")

const commentBaseline = "testdata/comment_blocks.txt"

// commentLimit is the default; exported API docs, read in godoc, get more.
const (
	commentLimit    = 2
	apiCommentLimit = 4
)

var commentDirective = regexp.MustCompile(`^//(go:|nolint|line )`)

// longCommentBlocks counts comment groups in src over their limit, leaving out
// directives and the generated state-table grids.
func longCommentBlocks(t *testing.T, name string, src []byte) int {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.ParseComments)
	if err != nil {
		t.Fatal(err)
	}
	api := map[*ast.CommentGroup]bool{}
	for _, d := range f.Decls {
		markAPIDocs(d, api)
	}
	n := 0
	for _, g := range f.Comments {
		if name == "doc.go" && g == f.Doc {
			continue // the package guide pkg.go.dev shows
		}
		limit := commentLimit
		if api[g] {
			limit = apiCommentLimit
		}
		if proseLines(g) > limit {
			n++
		}
	}
	return n
}

// proseLines counts the lines of g a reader reads as prose.
func proseLines(g *ast.CommentGroup) int {
	n := 0
	for _, c := range g.List {
		if strings.Contains(c.Text, "grid:begin") {
			return 0
		}
		if !commentDirective.MatchString(c.Text) {
			n += strings.Count(c.Text, "\n") + 1
		}
	}
	return n
}

// markAPIDocs records the doc comments of the exported names d declares.
func markAPIDocs(d ast.Decl, api map[*ast.CommentGroup]bool) {
	switch d := d.(type) {
	case *ast.FuncDecl:
		if d.Name.IsExported() && d.Doc != nil {
			api[d.Doc] = true
		}
	case *ast.GenDecl:
		exported := false
		for _, spec := range d.Specs {
			switch spec := spec.(type) {
			case *ast.TypeSpec:
				exported = exported || spec.Name.IsExported()
				if spec.Name.IsExported() && spec.Doc != nil {
					api[spec.Doc] = true
				}
			case *ast.ValueSpec:
				for _, id := range spec.Names {
					exported = exported || id.IsExported()
				}
				if spec.Doc != nil && len(spec.Names) > 0 && spec.Names[0].IsExported() {
					api[spec.Doc] = true
				}
			default:
			}
		}
		if exported && d.Doc != nil {
			api[d.Doc] = true
		}
	default:
	}
}

// Comments are at most two lines, exported API docs four. A file may keep the
// longer ones its baseline counts; raising it is a reviewed exception.
func TestCommentBlocksAtMostTwoLines(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]int{}
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		if n := longCommentBlocks(t, f, b); n > 0 {
			got[f] = n
		}
	}
	if *updateCommentBaseline {
		writeCommentBaseline(t, got)
		return
	}
	base := readCommentBaseline(t)
	for f, n := range got {
		if n > base[f] {
			t.Errorf("%s has %d comments over the limit, baseline %d: make the code say it, or shorten", f, n, base[f])
		}
	}
	for f, n := range base {
		if got[f] < n {
			t.Logf("%s is down to %d long comment blocks from %d; lower the baseline with -update-comment-baseline", f, got[f], n)
		}
	}
}

func readCommentBaseline(t *testing.T) map[string]int {
	t.Helper()
	b, err := os.ReadFile(commentBaseline)
	if err != nil {
		t.Fatal(err)
	}
	base := map[string]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(b)), "\n") {
		f, n, ok := strings.Cut(line, " ")
		if !ok {
			continue
		}
		v, err := strconv.Atoi(n)
		if err != nil {
			t.Fatalf("%s: %q: %v", commentBaseline, line, err)
		}
		base[f] = v
	}
	return base
}

func writeCommentBaseline(t *testing.T, got map[string]int) {
	t.Helper()
	names := make([]string, 0, len(got))
	for f := range got {
		names = append(names, f)
	}
	slices.Sort(names)
	var sb strings.Builder
	for _, f := range names {
		fmt.Fprintf(&sb, "%s %d\n", f, got[f])
	}
	if err := os.WriteFile(commentBaseline, []byte(sb.String()), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestLongCommentBlocks_Counts(t *testing.T) {
	src := `package p

// Exported has a four-line doc, which an API
// doc may have,
// up to
// four.
func Exported() {}

// unexported has three lines,
// one more than
// allowed.
func unexported() {}

//go:generate x
// two lines
// with a directive.
var v = 1

// grid:begin
// 1
// 2
// grid:end
`
	if n := longCommentBlocks(t, "p.go", []byte(src)); n != 1 {
		t.Errorf("long comments = %d, want 1", n)
	}
}

// Every error the package makes carries a code: its message is the catalog
// text, and the call site adds only facts (a format with values) or nothing.
// Errors in detailFuncs are details: every caller wraps them in newError.
func TestErrors_EveryErrorHasACode(t *testing.T) {
	for _, v := range bareErrors(t) {
		t.Error(v)
	}
}

// detailFuncs return fact errors their callers code; value: the caller's code.
var detailFuncs = map[string]Code{
	"parse":                 CodeValueUnparsable,
	"sizeErr":               CodeValueUnparsable,
	"writeToNode":           CodeValueUnserializable,
	"parseAlias":            CodeValueUnparsable,
	"writeStruct":           CodeValueUnserializable,
	"checkMembers":          CodeValueUnserializable,
	"writeType":             CodeValueUnserializable,
	"encodePrimitive":       CodeValueUnserializable,
	"encodeTimeType":        CodeValueUnserializable,
	"encodeString":          CodeValueUnserializable,
	"encodeWString":         CodeValueUnserializable,
	"decodeNotification":    CodeNotifDecodeFailed,
	"identifyRemoteRaw":     CodeTargetDiscoveryFailed, // codes every return in its wrapper
	"parseIdentifyResponse": CodeTargetDiscoveryFailed,
	"dialIdentify":          CodeTargetDiscoveryFailed,
	"readIdentifyAnswer":    CodeTargetDiscoveryFailed,
	"addRemoteRouteFrom":    CodeRouteRegisterFailed, // codes every return in its wrapper
	"parseRouteResponse":    CodeRouteRegisterFailed,
	"dialRoute":             CodeRouteRegisterFailed,
	"readRouteAnswer":       CodeRouteRegisterFailed,
}

func bareErrors(t *testing.T) []string {
	t.Helper()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		var stack []ast.Node
		fn := ""
		ast.Inspect(f, func(n ast.Node) bool {
			if fd, ok := n.(*ast.FuncDecl); ok {
				fn = fd.Name.Name
			}
			if n == nil {
				stack = stack[:len(stack)-1]
				return true
			}
			if call, ok := n.(*ast.CallExpr); ok {
				if _, detail := detailFuncs[fn]; detail && !isErrorsNewCall(call) {
					stack = append(stack, n)
					return true
				}
				if v := judgeErrorCall(call, stack); v != "" {
					out = append(out, fset.Position(call.Pos()).String()+": "+v)
				}
			}
			stack = append(stack, n)
			return true
		})
	}
	return out
}

// judgeErrorCall returns why call breaks the rule, or "".
func judgeErrorCall(call *ast.CallExpr, stack []ast.Node) string {
	fn := selectorName(call.Fun)
	if fn != "errors.New" && fn != "fmt.Errorf" {
		return ""
	}
	format, literal := "", false
	if len(call.Args) > 0 {
		format, literal = stringConst(call.Args[0])
	}
	inNewError := len(stack) > 0 && isNewErrorCall(stack[len(stack)-1])
	switch {
	case inNewError && fn == "fmt.Errorf" && (!literal || strings.Contains(format, "%")):
		return "" // a format with values: facts
	case inNewError:
		return "detail " + strconv.Quote(format) + " is a fixed sentence: the catalog text is the message"
	case strings.Contains(format, "%w"):
		return fn + "(" + strconv.Quote(format) + ") wraps with text: return err, or newError with a code"
	default:
		return fn + "(" + strconv.Quote(format) + ") has no code: wrap it in newError"
	}
}

// stringConst is the value of a string literal or a + chain of them.
func stringConst(e ast.Expr) (string, bool) {
	switch v := e.(type) {
	case *ast.BasicLit:
		if v.Kind != token.STRING {
			return "", false
		}
		s, err := strconv.Unquote(v.Value)
		return s, err == nil
	case *ast.BinaryExpr:
		l, ok1 := stringConst(v.X)
		r, ok2 := stringConst(v.Y)
		return l + r, ok1 && ok2 && v.Op == token.ADD
	default:
		return "", false
	}
}

func isErrorsNewCall(call *ast.CallExpr) bool { return selectorName(call.Fun) == "errors.New" }

func isNewErrorCall(n ast.Node) bool {
	call, ok := n.(*ast.CallExpr)
	if !ok {
		return false
	}
	id, ok := call.Fun.(*ast.Ident)
	return ok && (id.Name == "newError" || id.Name == "coded")
}

func selectorName(e ast.Expr) string {
	sel, ok := e.(*ast.SelectorExpr)
	if !ok {
		return ""
	}
	pkg, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return pkg.Name + "." + sel.Sel.Name
}

// logCode takes its message from the catalog; what follows err is key-value
// pairs, so a sentence passed in its old message place shows as an odd count.
func TestLogCode_ArgsArePairs(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok || call.Ellipsis.IsValid() {
				return true
			}
			if id, ok := call.Fun.(*ast.Ident); ok && id.Name == "logCode" && !pairedAttrs(call.Args[5:]) {
				t.Errorf("%s: logCode with an odd attribute count", fset.Position(call.Pos()))
			}
			return true
		})
	}
}

// pairedAttrs reports whether args are key-value pairs; a slog.Attr counts whole.
func pairedAttrs(args []ast.Expr) bool {
	for i := 0; i < len(args); i++ {
		if isAttrCall(args[i]) {
			continue
		}
		if i++; i >= len(args) {
			return false
		}
	}
	return true
}

func isAttrCall(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	if id, ok := call.Fun.(*ast.Ident); ok {
		return id.Name == "hexAttr"
	}
	return strings.HasPrefix(selectorName(call.Fun), "slog.")
}

// Log attributes are data: a literal value is one token, never a sentence, and
// no attribute names a context; a different situation gets its own code.
func TestLogAttrs_AreDataNotText(t *testing.T) {
	banned := map[string]bool{"step": true, "risk": true, "detail": true, "hint": true}
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, name, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			for _, v := range logAttrPairs(n) {
				key, _ := stringConst(v[0])
				val, lit := stringConst(v[1])
				switch {
				case banned[key]:
					t.Errorf("%s: attribute %q: give the situation its own code", fset.Position(n.Pos()), key)
				case lit && strings.ContainsAny(val, " ;:"):
					t.Errorf("%s: attribute %s=%q is text; put it in the catalog", fset.Position(n.Pos()), key, val)
				default:
				}
			}
			return true
		})
	}
}

// logAttrPairs returns the key-value pairs of a logCode call or an actLog literal.
func logAttrPairs(n ast.Node) [][2]ast.Expr {
	var args []ast.Expr
	switch v := n.(type) {
	case *ast.CallExpr:
		if id, ok := v.Fun.(*ast.Ident); ok && id.Name == "logCode" && len(v.Args) > 5 {
			args = v.Args[5:]
		}
	case *ast.CompositeLit:
		if id, ok := v.Type.(*ast.Ident); ok && id.Name == "actLog" {
			for _, e := range v.Elts {
				kv, ok := e.(*ast.KeyValueExpr)
				if !ok {
					continue
				}
				if key, ok := kv.Key.(*ast.Ident); ok && key.Name == "Attrs" {
					if cl, ok := kv.Value.(*ast.CompositeLit); ok {
						args = cl.Elts
					}
				}
			}
		}
	default:
	}
	var out [][2]ast.Expr
	for i := 0; i+1 < len(args); i++ {
		if isAttrCall(args[i]) {
			continue
		}
		out = append(out, [2]ast.Expr{args[i], args[i+1]})
		i++
	}
	return out
}

// writesSent counts the value writes that reached the fake PLC.
func writesSent(srv *scriptableServer) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if CommandID(binary.LittleEndian.Uint16(body[16:18])) != CommandIDWrite || len(body) < 36 {
			continue
		}
		if Group(binary.LittleEndian.Uint32(body[32:36])) == GroupSymbolValueByHandle {
			n++
		}
	}
	return n
}

// writeCase sets up how the fake PLC answers a value write.
type writeCase struct {
	name  string
	setup func(srv *scriptableServer)
}

var writeCases = []writeCase{
	// The connection drops after the write reached the PLC: it may be applied.
	{name: "transport error", setup: func(srv *scriptableServer) { srv.dropConnAlways(CommandIDWrite) }},
	// The PLC says the handle is stale: the cache refreshes, the write is not repeated.
	{name: "stale handle", setup: func(srv *scriptableServer) {
		srv.onWrite(GroupSymbolValueByHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode { return ReturnCodeDeviceSymbolNoFound })
	}},
	{name: "timeout", setup: func(srv *scriptableServer) {
		srv.delayBefore(CommandIDWrite, uint32(GroupSymbolValueByHandle), time.Hour)
	}},
}

// A write is sent exactly once, whatever goes wrong: a failed write may have
// been applied, and repeating it applies it twice. The caller decides.
func TestWrite_SentOnce(t *testing.T) {
	for _, tc := range writeCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := startPipeServer(t)
				newFakeHandlePLC(t, srv, "MAIN.a")
				sess := pipeSession(t, srv, WithAutoReconnect(true))
				if err := sess.Connect(context.Background()); err != nil {
					t.Fatalf("Connect: %v", err)
				}
				tc.setup(srv)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if err := sess.WriteToSymbol(ctx, "MAIN.a", "5"); err == nil {
					t.Error("WriteToSymbol returned no error")
				}
				if got := writesSent(srv); got != 1 {
					t.Errorf("the write reached the PLC %d times, want exactly once", got)
				}
				sess.Close()
			})
		})
	}
}

func TestWriteMultiple_SentOnce(t *testing.T) {
	for _, tc := range writeCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := startPipeServer(t)
				newFakeHandlePLC(t, srv, "MAIN.a")
				sess := pipeSession(t, srv, WithAutoReconnect(true))
				if err := sess.Connect(context.Background()); err != nil {
					t.Fatalf("Connect: %v", err)
				}
				tc.setup(srv)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				codes, err := sess.WriteMultipleSymbols(ctx, map[string]string{"MAIN.a": "5"})
				if err == nil && codes["MAIN.a"] == ReturnCodeNoErrors {
					t.Error("WriteMultipleSymbols reported success")
				}
				if got := writesSent(srv); got != 1 {
					t.Errorf("the write reached the PLC %d times, want exactly once", got)
				}
				sess.Close()
			})
		})
	}
}

// Reads, unlike writes, keep one retry across a reconnect: repeating a read
// changes nothing on the PLC.
func TestRead_RetriedOnceAcrossReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		srv.onRead(GroupSymbolValueByHandle, func(_ uint32, _ uint32, length uint32) (ReturnCode, []byte) {
			return ReturnCodeNoErrors, make([]byte, length)
		})
		sess := pipeSession(t, srv, WithAutoReconnect(true))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		before := valueReads(srv)
		srv.dropConnAfter(CommandIDRead, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := sess.ReadFromSymbol(ctx, "MAIN.a"); err != nil {
			t.Errorf("ReadFromSymbol after one dropped connection: %v", err)
		}
		if got := valueReads(srv) - before; got != 2 {
			t.Errorf("the read reached the PLC %d times, want twice (the original and one retry)", got)
		}
		sess.Close()
	})
}

func valueReads(srv *scriptableServer) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if CommandID(binary.LittleEndian.Uint16(body[16:18])) == CommandIDRead && len(body) >= 36 &&
			Group(binary.LittleEndian.Uint32(body[32:36])) == GroupSymbolValueByHandle {
			n++
		}
	}
	return n
}

// requirementsFile is the working requirements list; it lives in the lab
// folder, which is not part of the repository.
const requirementsFile = ".lab/drafts/requirements-2.4.md"

var traceName = regexp.MustCompile(`\b(Test[A-Za-z0-9_]*\*?|_[A-Z][A-Za-z0-9_]*\*?)`)

// Every unit test a live requirement names must exist, so a renamed or deleted
// test cannot leave a requirement silently untraced.
func TestRequirementsTrace(t *testing.T) {
	doc, err := os.ReadFile(requirementsFile)
	if err != nil {
		t.Skipf("no requirements list here: %v", err)
	}
	tests := packageTests(t)
	for _, row := range requirementRows(string(doc)) {
		for _, name := range row.tests {
			if !testExists(tests, name) {
				t.Errorf("%s names %s, which is not a test in this package", row.id, name)
			}
		}
	}
}

type requirementRow struct {
	id    string
	tests []string
}

// requirementRows reads the live rows of the requirement tables; retired and
// withdrawn ones trace nothing.
func requirementRows(doc string) []requirementRow {
	var rows []requirementRow
	for _, line := range strings.Split(doc, "\n") {
		if !strings.HasPrefix(line, "| R-") {
			continue
		}
		cells := strings.Split(line, "|")
		if len(cells) < 7 {
			continue
		}
		status := strings.TrimSpace(cells[4])
		if strings.HasPrefix(status, "retired") || strings.HasPrefix(status, "withdrawn") {
			continue
		}
		id := strings.Fields(cells[1])[0]
		rows = append(rows, requirementRow{id: id, tests: expandTraceNames(cells[5])})
	}
	return rows
}

// expandTraceNames lists the test names of a cell; "_Suffix" is short for the
// previous name's "TestGroup_" prefix plus Suffix.
func expandTraceNames(cell string) []string {
	var names []string
	prefix := ""
	for _, m := range traceName.FindAllString(cell, -1) {
		switch {
		case strings.HasPrefix(m, "Test"):
			if i := strings.Index(m, "_"); i > 0 {
				prefix = m[:i]
			}
			names = append(names, m)
		case prefix != "":
			names = append(names, prefix+m)
		default:
		}
	}
	return names
}

func testExists(tests map[string]bool, name string) bool {
	stem, wild := strings.CutSuffix(name, "*")
	if !wild {
		return tests[name]
	}
	for n := range tests {
		if strings.HasPrefix(n, stem) {
			return true
		}
	}
	return false
}

// packageTests lists the Test functions of this package's test files.
func packageTests(t *testing.T) map[string]bool {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	tests := map[string]bool{}
	fset := token.NewFileSet()
	for _, f := range files {
		file, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") {
				tests[fn.Name.Name] = true
			}
		}
	}
	return tests
}

var updateFSMDoc = flag.Bool("update-fsm", false, "rewrite the FSM tables in IMPLEMENTATION.md")

const (
	fsmDocBegin = "<!-- fsm tables: generated by TestFSMTablesMatchDoc -update-fsm -->\n"
	fsmDocEnd   = "<!-- end fsm tables -->\n"
)

// The state tables in IMPLEMENTATION.md are rendered from the code.
func TestFSMTablesMatchDoc(t *testing.T) {
	want := fsmDocBegin + renderTable("conn", connTable) + renderTable("link", linkTable) +
		renderTable("subs", subsTable) + fsmDocEnd
	doc, err := os.ReadFile("docs/IMPLEMENTATION.md")
	if err != nil {
		t.Fatal(err)
	}
	before, rest, ok := strings.Cut(string(doc), fsmDocBegin)
	if !ok {
		t.Fatal("IMPLEMENTATION.md has no fsm tables marker")
	}
	_, after, ok := strings.Cut(rest, fsmDocEnd)
	if !ok {
		t.Fatal("IMPLEMENTATION.md has no end fsm tables marker")
	}
	if *updateFSMDoc {
		if err := os.WriteFile("docs/IMPLEMENTATION.md", []byte(before+want+after), 0o600); err != nil { //nolint:gosec // fixed path, test-only rewrite
			t.Fatal(err)
		}
		return
	}
	if fsmDocBegin+rest[:len(rest)-len(after)] != want {
		t.Error("FSM tables in IMPLEMENTATION.md are stale; run go test -run TestFSMTablesMatchDoc -update-fsm")
	}
}

func renderTable[S interface {
	~int
	fmt.Stringer
}](name string, tab ctlTable[S]) string {
	var b strings.Builder
	fmt.Fprintf(&b, "\n#### %s\n", name)
	states := make([]S, 0, len(tab))
	for s := range tab {
		states = append(states, s)
	}
	slices.Sort(states)
	for _, s := range states {
		st := tab[s]
		fmt.Fprintf(&b, "\n**%v**\n\n| Kind | When | Then |\n|---|---|---|\n", s)
		if len(st.Entry) > 0 {
			fmt.Fprintf(&b, "| entry | | %s |\n", docActions(st.Entry))
		}
		if len(st.Exit) > 0 {
			fmt.Fprintf(&b, "| exit | | %s |\n", docActions(st.Exit))
		}
		for _, ia := range st.Input {
			fmt.Fprintf(&b, "| input | %s | %s |\n", docCell(ia.When.String()), docActions(ia.Do))
		}
		for _, tr := range st.Next {
			fmt.Fprintf(&b, "| next | %s | → %v |\n", docCell(tr.When.String()), tr.To)
		}
		if len(st.Ignore) > 0 {
			fmt.Fprintf(&b, "| ignore | %s | |\n", docValues(st.Ignore))
		}
		if len(st.Defer) > 0 {
			fmt.Fprintf(&b, "| defer | %s | |\n", docValues(st.Defer))
		}
	}
	return b.String()
}

func docActions(as []action) string {
	names := make([]string, len(as))
	for i, a := range as {
		names[i] = fmt.Sprint(a)
	}
	return docCell(strings.Join(names, ", "))
}

func docValues(vs []ctlValue) string {
	names := make([]string, len(vs))
	for i, v := range vs {
		names[i] = string(v)
	}
	return docCell(strings.Join(names, ", "))
}

// docCell escapes the pipe that separates OR terms inside a table cell.
func docCell(s string) string { return strings.ReplaceAll(s, "|", `\|`) }

// notifDeleters are the only functions that delete PLC notifications. Others
// leave it to the subs table, which knows what the session owns.
var notifDeleters = []string{
	"Session.DeleteDeviceNotification",
	"Session.registerBeat",
	"Session.releasePLCResources",
	"Session.rewatchOnlineChanges",
	"Session.subscribeCounter",
	"Session.bestEffortDeleteNotifications",
	"Client.sumDeleteNotificationFallback",
}

// No hidden notification deletes: a delete outside the list above bypasses
// the subs table's ownership check.
func TestPLCCalls_NotificationDeletesOnlyWhereListed(t *testing.T) {
	calls := []string{
		"DeleteDeviceNotification", "SumDeleteDeviceNotification",
		"bestEffortDeleteNotifications", "bestEffortDeleteReporting",
	}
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
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			owner := funcOwner(fn)
			if slices.Contains(notifDeleters, owner) {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				call, ok := n.(*ast.CallExpr)
				if !ok {
					return true
				}
				if sel, ok := call.Fun.(*ast.SelectorExpr); ok && slices.Contains(calls, sel.Sel.Name) {
					t.Errorf("%s: %s calls %s; route it through the subs table", name, owner, sel.Sel.Name)
				}
				return true
			})
		}
	}
}

// funcOwner names fn as Type.name, or name for a plain function.
func funcOwner(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	t := fn.Recv.List[0].Type
	if st, ok := t.(*ast.StarExpr); ok {
		t = st.X
	}
	if id, ok := t.(*ast.Ident); ok {
		return id.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

// The dispatch map is the subs table's: its actions bind and unbind. Only
// Close still empties it from outside.
func TestPLCCalls_DispatchMapEmptiedOnlyByClose(t *testing.T) {
	allowed := []string{"Session.releasePLCResources"}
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
		for _, d := range f.Decls {
			fn, ok := d.(*ast.FuncDecl)
			if !ok || fn.Body == nil || slices.Contains(allowed, funcOwner(fn)) {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "takeNotificationHandles" {
					t.Errorf("%s: %s empties the dispatch map; suspend the subs table instead", name, funcOwner(fn))
				}
				return true
			})
		}
	}
}
