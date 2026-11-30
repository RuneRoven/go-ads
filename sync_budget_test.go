package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

// syncBudget is the most shared state the package may declare. The shell owns
// state; each removal lowers these numbers, and nothing may raise them.
var syncBudget = map[string]int{"mutex": 16, "atomic": 48, "waitgroup": 5}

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
