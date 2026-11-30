package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
)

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
