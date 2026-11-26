package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"regexp"
	"strconv"
	"testing"
)

// allEventKinds walks the kinds from the first to the first unnamed one.
func allEventKinds() []EventKind {
	var out []EventKind
	for k := EventReconnecting; eventKindNames[k] != ""; k++ {
		out = append(out, k)
	}
	return out
}

func TestEventKinds_FailureKindsHaveCodes(t *testing.T) {
	failures := []EventKind{
		EventReconnecting, EventReconnectGaveUp, EventSubscriptionsLost, EventClientDropped,
		EventCollapse, EventRepeatCollapse, EventRuntimeLeftRun, EventSymbolsReloaded, EventSubscriptionsDormant,
	}
	for _, k := range failures {
		code, ok := eventCodes[k]
		if !ok {
			t.Errorf("failure event %s has no code", k)
			continue
		}
		if _, ok := catalogue[code]; !ok {
			t.Errorf("event %s carries %s, which is not in the catalogue", k, code)
		}
	}
	if len(eventCodes) != len(failures) {
		t.Errorf("%d kinds have codes, want the %d failure kinds only", len(eventCodes), len(failures))
	}
	if got := len(allEventKinds()); got != len(eventKindNames) {
		t.Errorf("kinds are not numbered without gaps: %d reachable, %d named", got, len(eventKindNames))
	}
}

var snakeCase = regexp.MustCompile(`^[a-z]+(_[a-z]+)*$`)

func TestEventKind_StringIsSnakeCase(t *testing.T) {
	seen := map[string]EventKind{}
	for _, k := range allEventKinds() {
		name := k.String()
		if !snakeCase.MatchString(name) {
			t.Errorf("kind %d is named %q, want snake_case", int(k), name)
		}
		if other, dup := seen[name]; dup {
			t.Errorf("kinds %d and %d share the name %q", int(other), int(k), name)
		}
		seen[name] = k
	}
	if got := EventKind(0).String(); got != "unknown" {
		t.Errorf("the zero kind is named %q, want unknown", got)
	}
}

// Every Reason the package declares maps to a catalogued code, and a stale
// sample carries that code next to its Reason.
func TestStaleInfo_CodeMatchesReason(t *testing.T) {
	reasons := declaredReasons(t)
	if len(reasons) == 0 {
		t.Fatal("no Reason constants found in defs.go")
	}
	for _, r := range reasons {
		code, ok := reasonCodes[r]
		if !ok {
			t.Errorf("Reason %q has no code", r)
			continue
		}
		if _, ok := catalogue[code]; !ok {
			t.Errorf("Reason %q maps to %s, which is not in the catalogue", r, code)
		}
		if info := staleInfo(r); info.Reason != r || info.Code != code {
			t.Errorf("staleInfo(%q) = %+v, want Reason %q and Code %s", r, info, r, code)
		}
	}
}

// declaredReasons parses defs.go for the Reason constants.
func declaredReasons(t *testing.T) []Reason {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "defs.go", nil, 0)
	if err != nil {
		t.Fatalf("parse defs.go: %v", err)
	}
	var out []Reason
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
			if id, ok := vs.Type.(*ast.Ident); !ok || id.Name != "Reason" {
				continue
			}
			for _, v := range vs.Values {
				if lit, ok := v.(*ast.BasicLit); ok {
					val, _ := strconv.Unquote(lit.Value)
					out = append(out, Reason(val))
				}
			}
		}
	}
	return out
}
