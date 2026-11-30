package ads

import (
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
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

// declaredCodes parses errcodes.go for the Code constants it declares.
func declaredCodes(t *testing.T) []Code {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), "errcodes.go", nil, 0)
	if err != nil {
		t.Fatalf("parse errcodes.go: %v", err)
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
		"ErrRouteNotServed": ErrRouteNotServed, "ErrRouterMemoryLow": ErrRouterMemoryLow,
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
	b.WriteString("Generated from `errcodes.go`; do not edit. Every error the library returns is an `*ads.Error`")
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
		ErrRouteNotServed: "ErrRouteNotServed", ErrRouterMemoryLow: "ErrRouterMemoryLow",
		ErrRouterUnresponsive: "ErrRouterUnresponsive", ErrRuntimeNotRunning: "ErrRuntimeNotRunning",
		ErrTransportClosed: "ErrTransportClosed", errTaskStatsUnsupported: "(task statistics unsupported)",
	}
}

// Every return code the category table names is one PROTOCOL.md documents.
func TestReturnCodeCategory_MatchesProtocolDoc(t *testing.T) {
	doc, err := os.ReadFile("PROTOCOL.md")
	if err != nil {
		t.Fatalf("read PROTOCOL.md: %v", err)
	}
	for rc := range returnCodeCategories {
		if !strings.Contains(string(doc), fmt.Sprintf("| 0x%04X |", uint32(rc))) {
			t.Errorf("return code 0x%04X is categorized but not listed in PROTOCOL.md", uint32(rc))
		}
	}
}
