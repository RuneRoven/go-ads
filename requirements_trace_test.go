package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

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
