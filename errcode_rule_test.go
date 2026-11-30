package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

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
