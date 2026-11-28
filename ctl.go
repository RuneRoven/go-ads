package ads

import (
	"fmt"
	"slices"
	"strings"
)

// The control engine runs per-state tables after Wagner et al.: a machine tests
// named control values, never raw events, and data stays outside it.

// ctlValue is a control value: a named fact a machine tests, such as Link_Up.
// There is no NOT; the opposite fact gets its own name.
type ctlValue string

// ctlInputs is the set of control values that hold now.
type ctlInputs map[ctlValue]bool

// ctlOneShot holds the values a condition uses up when it fires: commands,
// results, timer expiry. Facts stay until they stop being true.
var ctlOneShot = map[ctlValue]bool{}

// once declares a one-shot value; call it only from package-level var blocks.
func once(name string) ctlValue {
	v := ctlValue(name)
	ctlOneShot[v] = true
	return v
}

// cond holds when all values of any one of its terms hold.
type cond [][]ctlValue

// when is one term: all of vs must hold.
func when(vs ...ctlValue) cond { return cond{vs} }

// either holds when any of cs holds.
func either(cs ...cond) cond { return slices.Concat(cs...) }

// do lists actions; it only makes tables read better.
func do(as ...action) []action { return as }

// term returns the first term of c that holds, or nil.
func (c cond) term(in ctlInputs) []ctlValue {
	for _, t := range c {
		if !slices.ContainsFunc(t, func(v ctlValue) bool { return !in[v] }) {
			return t
		}
	}
	return nil
}

func (c cond) String() string {
	terms := make([]string, len(c))
	for i, t := range c {
		names := make([]string, len(t))
		for j, v := range t {
			names[j] = string(v)
		}
		terms[i] = strings.Join(names, " & ")
	}
	return strings.Join(terms, " | ")
}

// inputAction runs Do while the machine stays in its state.
type inputAction struct {
	When cond
	Do   []action
}

// transition moves to To; in a state the first one that holds wins.
type transition[S comparable] struct {
	When cond
	To   S
}

// ctlState is one state, read on its own. A one-shot value no condition used is
// dropped at the end: silently if in Ignore, kept if in Defer, else reported.
type ctlState[S comparable] struct {
	Entry  []action
	Exit   []action
	Input  []inputAction
	Next   []transition[S]
	Ignore []ctlValue
	Defer  []ctlValue
}

// ctlTable is a whole machine.
type ctlTable[S comparable] map[S]ctlState[S]

// ctlMaxRounds bounds the rounds one change may take; more is a loop in the
// table, which the table tests must never reach.
const ctlMaxRounds = 8

// ctlMachine runs a ctlTable.
type ctlMachine[S comparable] struct {
	Name       string
	State      S
	Table      ctlTable[S]
	Trace      func(line string)         // every input action and transition
	Unexpected func(state S, v ctlValue) // a one-shot value nothing expected
}

// settle reacts to a change of in. Each round runs the due input actions, then
// the first due transition; run executes actions and brings in up to date.
func (m *ctlMachine[S]) settle(in ctlInputs, run func([]action)) error {
	for range ctlMaxRounds {
		var acts []action
		for _, ia := range m.Table[m.State].Input {
			if t := ia.When.term(in); t != nil {
				ctlConsume(in, t)
				acts = append(acts, ia.Do...)
				m.trace("%s: %v does %s because %v", m.Name, m.State, actionNames(ia.Do), cond{t})
			}
		}
		before := ctlOneShots(in) // a one-shot that appears from here is new
		run(acts)
		if m.transition(in, run) || ctlArrived(before, in) {
			continue
		}
		m.leftovers(in)
		return nil
	}
	return fmt.Errorf("%s: transitions loop at %v", m.Name, m.State)
}

// transition fires the first due transition, if any.
func (m *ctlMachine[S]) transition(in ctlInputs, run func([]action)) bool {
	for _, tr := range m.Table[m.State].Next {
		t := tr.When.term(in)
		if t == nil {
			continue
		}
		from := m.State
		ctlConsume(in, t)
		m.State = tr.To
		m.trace("%s: %v -> %v because %v", m.Name, from, tr.To, cond{t})
		run(slices.Concat(m.Table[from].Exit, m.Table[tr.To].Entry))
		return true
	}
	return false
}

// leftovers drops the one-shot values the state did not use, unless it defers
// them, and reports those it does not ignore.
func (m *ctlMachine[S]) leftovers(in ctlInputs) {
	st := m.Table[m.State]
	for v, holds := range in {
		if !holds || !ctlOneShot[v] || slices.Contains(st.Defer, v) {
			continue
		}
		delete(in, v)
		if !slices.Contains(st.Ignore, v) && m.Unexpected != nil {
			m.Unexpected(m.State, v)
		}
	}
}

func (m *ctlMachine[S]) trace(format string, args ...any) {
	if m.Trace != nil {
		m.Trace(fmt.Sprintf(format, args...))
	}
}

func ctlConsume(in ctlInputs, term []ctlValue) {
	for _, v := range term {
		if ctlOneShot[v] {
			delete(in, v)
		}
	}
}

func ctlOneShots(in ctlInputs) map[ctlValue]bool {
	out := map[ctlValue]bool{}
	for v, holds := range in {
		if holds && ctlOneShot[v] {
			out[v] = true
		}
	}
	return out
}

// ctlArrived reports a one-shot value in in that was not in before.
func ctlArrived(before map[ctlValue]bool, in ctlInputs) bool {
	for v, holds := range in {
		if holds && ctlOneShot[v] && !before[v] {
			return true
		}
	}
	return false
}

func actionNames(as []action) string {
	names := make([]string, len(as))
	for i, a := range as {
		names[i] = fmt.Sprint(a)
	}
	return "[" + strings.Join(names, " ") + "]"
}

// check lists each one-shot value in receives that a state neither uses,
// ignores nor defers: the holes a full state x input grid would show.
func (t ctlTable[S]) check(receives []ctlValue) []string {
	var holes []string
	for name, st := range t {
		for _, v := range receives {
			if st.uses(v) || slices.Contains(st.Ignore, v) || slices.Contains(st.Defer, v) {
				continue
			}
			holes = append(holes, fmt.Sprintf("%v: %v is not handled, ignored or deferred", name, v))
		}
	}
	slices.Sort(holes)
	return holes
}

func (st ctlState[S]) uses(v ctlValue) bool {
	conds := make([]cond, 0, len(st.Input)+len(st.Next))
	for _, ia := range st.Input {
		conds = append(conds, ia.When)
	}
	for _, tr := range st.Next {
		conds = append(conds, tr.When)
	}
	return slices.ContainsFunc(conds, func(c cond) bool {
		return slices.ContainsFunc(c, func(t []ctlValue) bool { return slices.Contains(t, v) })
	})
}
