package ads

import (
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
)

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
