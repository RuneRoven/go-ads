package ads

import (
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
)

// ctlNoLoops settles every state of table under every input combination that
// groups allow; each group holds alternatives, "" meaning none of them.
func ctlNoLoops[S comparable](t *testing.T, name string, table ctlTable[S], groups [][]ctlValue) int {
	t.Helper()
	n := 0
	var walk func(i int, in ctlInputs)
	walk = func(i int, in ctlInputs) {
		if i == len(groups) {
			for st := range table {
				m := ctlMachine[S]{Name: name, State: st, Table: table.engine()}
				if err := m.Settle(maps.Clone(in), func([]action) {}); err != nil {
					t.Fatalf("%v with %v", err, in)
				}
				n++
			}
			return
		}
		for _, v := range groups[i] {
			if v != "" {
				in[v] = true
			}
			walk(i+1, in)
			delete(in, v)
		}
	}
	walk(0, ctlInputs{})
	return n
}

// ctlCombos calls f with every input combination groups allow; the first
// group holds the one-shot values and is always varied.
func ctlCombos(groups [][]ctlValue, f func(in ctlInputs)) {
	var walk func(i int, in ctlInputs)
	walk = func(i int, in ctlInputs) {
		if i == len(groups) {
			f(maps.Clone(in))
			return
		}
		for _, v := range groups[i] {
			if v != "" {
				in[v] = true
			}
			walk(i+1, in)
			delete(in, v)
		}
	}
	walk(0, ctlInputs{})
}

// ctlFor narrows groups to the values st's rows read; any other group takes
// its first alternative, as it cannot change what st does.
func ctlFor[S comparable](st ctlState[S], groups [][]ctlValue) [][]ctlValue {
	read := map[ctlValue]bool{}
	for _, ia := range st.Input {
		for _, t := range ia.When {
			for _, v := range t {
				read[v] = true
			}
		}
	}
	for _, tr := range st.Next {
		for _, t := range tr.When {
			for _, v := range t {
				read[v] = true
			}
		}
	}
	out := make([][]ctlValue, 0, len(groups))
	for i, g := range groups {
		if i == 0 || slices.ContainsFunc(g, func(v ctlValue) bool { return read[v] }) {
			out = append(out, g)
			continue
		}
		out = append(out, g[:1])
	}
	return out
}

// ctlStarved lists the transition terms that never fire from their state under
// any combination: a higher row always wins, or a value never comes.
func ctlStarved[S comparable](table ctlTable[S], groups [][]ctlValue) []string {
	fired := map[string]bool{}
	for st, def := range table {
		ctlCombos(ctlFor(def, groups), func(in ctlInputs) {
			m := ctlMachine[S]{State: st, Table: table.engine(), Trace: func(l string) { fired[l] = true }}
			_ = m.Settle(in, func([]action) {})
		})
	}
	var out []string
	for st, def := range table {
		for _, tr := range def.Next {
			for _, t := range tr.When {
				l := fmt.Sprintf(": %v -> %v because %v", st, tr.To, cond{t})
				if !fired[l] {
					out = append(out, strings.TrimPrefix(l, ": "))
				}
			}
		}
	}
	slices.Sort(out)
	return out
}

// ctlOrderFree checks that the input actions of every state give the same
// result in reverse order: same final state, same actions, same leftovers.
func ctlOrderFree[S comparable](t *testing.T, table ctlTable[S], groups [][]ctlValue) {
	t.Helper()
	reversed := ctlTable[S]{}
	for st, def := range table {
		def.Input = slices.Clone(def.Input)
		slices.Reverse(def.Input)
		reversed[st] = def
	}
	result := func(tb ctlTable[S], st S, in ctlInputs) string {
		m := ctlMachine[S]{State: st, Table: tb.engine()}
		var acts []string
		_ = m.Settle(in, func(as []action) {
			for _, a := range as {
				acts = append(acts, fmt.Sprint(a))
			}
		})
		slices.Sort(acts)
		return fmt.Sprint(m.State, acts, in)
	}
	for st, def := range table {
		ctlCombos(ctlFor(def, groups), func(in ctlInputs) {
			a, b := result(table, st, maps.Clone(in)), result(reversed, st, maps.Clone(in))
			if a != b {
				t.Fatalf("%v with %v depends on input order:\n  %s\n  %s", st, in, a, b)
			}
		})
	}
}
