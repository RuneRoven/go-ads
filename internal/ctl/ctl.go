package ctl

import (
	"fmt"
	"slices"
	"strings"
)

// Package ctl runs per-state tables after Wagner et al.: a machine tests named
// control values, never raw events, and data stays outside it. A is the action type.

// Value is a control value: a named fact a machine tests, such as Link_Up.
// There is no NOT; the opposite fact gets its own name.
type Value string

// Inputs is the set of control values that hold now.
type Inputs map[Value]bool

// oneShot holds the values a condition uses up when it fires: commands,
// results, timer expiry. Facts stay until they stop being true.
var oneShot = map[Value]bool{}

// Once declares a one-shot value; call it only from package-level var blocks.
func Once(name string) Value {
	v := Value(name)
	oneShot[v] = true
	return v
}

// Cond holds when all values of any one of its terms hold.
type Cond [][]Value

// When is one term: all of vs must hold.
func When(vs ...Value) Cond { return Cond{vs} }

// Either holds when any of cs holds.
func Either(cs ...Cond) Cond { return slices.Concat(cs...) }

// Term returns the first term of c that holds, or nil.
func (c Cond) Term(in Inputs) []Value {
	for _, t := range c {
		if !slices.ContainsFunc(t, func(v Value) bool { return !in[v] }) {
			return t
		}
	}
	return nil
}

func (c Cond) String() string {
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

// Input runs Do while the machine stays in its state.
type Input[A any] struct {
	When Cond
	Do   []A
}

// Transition moves to To; in a state the first one that holds wins.
type Transition[S comparable] struct {
	When Cond
	To   S
}

// State is one state, read on its own. A one-shot value no condition used is
// dropped at the end: silently if in Ignore, kept if in Defer, else reported.
type State[S comparable, A any] struct {
	Entry  []A
	Exit   []A
	Input  []Input[A]
	Next   []Transition[S]
	Ignore []Value
	Defer  []Value
}

// Table is a whole machine.
type Table[S comparable, A any] map[S]State[S, A]

// maxRounds bounds the rounds one change may take; more is a loop in the
// table, which the table tests must never reach.
const maxRounds = 8

// Machine runs a Table.
type Machine[S comparable, A any] struct {
	Name       string
	State      S
	Table      Table[S, A]
	Trace      func(line string)      // every input action and transition
	Unexpected func(state S, v Value) // a one-shot value nothing expected
}

// Settle reacts to a change of in. Each round runs the due input actions, then
// the first due transition; run executes actions and brings in up to date.
func (m *Machine[S, A]) Settle(in Inputs, run func([]A)) error {
	for range maxRounds {
		var acts []A
		for _, ia := range m.Table[m.State].Input {
			if t := ia.When.Term(in); t != nil {
				consume(in, t)
				acts = append(acts, ia.Do...)
				m.trace("%s: %v does %s because %v", m.Name, m.State, actionNames(ia.Do), Cond{t})
			}
		}
		before := oneShots(in) // a one-shot that appears from here is new
		run(acts)
		if m.transition(in, run) || arrived(before, in) {
			continue
		}
		m.leftovers(in)
		return nil
	}
	return fmt.Errorf("%s: transitions loop at %v", m.Name, m.State)
}

// transition fires the first due transition, if any.
func (m *Machine[S, A]) transition(in Inputs, run func([]A)) bool {
	for _, tr := range m.Table[m.State].Next {
		t := tr.When.Term(in)
		if t == nil {
			continue
		}
		from := m.State
		consume(in, t)
		m.State = tr.To
		m.trace("%s: %v -> %v because %v", m.Name, from, tr.To, Cond{t})
		run(slices.Concat(m.Table[from].Exit, m.Table[tr.To].Entry))
		return true
	}
	return false
}

// leftovers drops the one-shot values the state did not use, unless it defers
// them, and reports those it does not ignore.
func (m *Machine[S, A]) leftovers(in Inputs) {
	st := m.Table[m.State]
	for v, holds := range in {
		if !holds || !oneShot[v] || slices.Contains(st.Defer, v) {
			continue
		}
		delete(in, v)
		if !slices.Contains(st.Ignore, v) && m.Unexpected != nil {
			m.Unexpected(m.State, v)
		}
	}
}

func (m *Machine[S, A]) trace(format string, args ...any) {
	if m.Trace != nil {
		m.Trace(fmt.Sprintf(format, args...))
	}
}

func consume(in Inputs, term []Value) {
	for _, v := range term {
		if oneShot[v] {
			delete(in, v)
		}
	}
}

func oneShots(in Inputs) map[Value]bool {
	out := map[Value]bool{}
	for v, holds := range in {
		if holds && oneShot[v] {
			out[v] = true
		}
	}
	return out
}

// arrived reports a one-shot value in in that was not in before.
func arrived(before map[Value]bool, in Inputs) bool {
	for v, holds := range in {
		if holds && oneShot[v] && !before[v] {
			return true
		}
	}
	return false
}

func actionNames[A any](as []A) string {
	names := make([]string, len(as))
	for i, a := range as {
		names[i] = fmt.Sprint(a)
	}
	return "[" + strings.Join(names, " ") + "]"
}

// Check lists each one-shot value in receives that a state neither uses,
// ignores nor defers: the holes a full state x input grid would show.
func (t Table[S, A]) Check(receives []Value) []string {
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

func (st State[S, A]) uses(v Value) bool {
	conds := make([]Cond, 0, len(st.Input)+len(st.Next))
	for _, ia := range st.Input {
		conds = append(conds, ia.When)
	}
	for _, tr := range st.Next {
		conds = append(conds, tr.When)
	}
	return slices.ContainsFunc(conds, func(c Cond) bool {
		return slices.ContainsFunc(c, func(t []Value) bool { return slices.Contains(t, v) })
	})
}
