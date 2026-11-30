package ads

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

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
