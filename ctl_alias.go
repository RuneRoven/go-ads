package ads

import "github.com/RuneRoven/go-ads/v2/internal/ctl"

// The tables are written in these local types and run by the engine in
// internal/ctl; engine() converts a table when a machine is built.
type (
	ctlValue                 = ctl.Value
	ctlInputs                = ctl.Inputs
	cond                     = ctl.Cond
	ctlMachine[S comparable] = ctl.Machine[S, action]
)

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

// ctlState is one state, read on its own (see ctl.State).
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

// engine is t in the engine's types.
func (t ctlTable[S]) engine() ctl.Table[S, action] {
	out := make(ctl.Table[S, action], len(t))
	for s, st := range t {
		e := ctl.State[S, action]{Entry: st.Entry, Exit: st.Exit, Ignore: st.Ignore, Defer: st.Defer}
		for _, ia := range st.Input {
			e.Input = append(e.Input, ctl.Input[action]{When: ia.When, Do: ia.Do})
		}
		for _, tr := range st.Next {
			e.Next = append(e.Next, ctl.Transition[S]{When: tr.When, To: tr.To})
		}
		out[s] = e
	}
	return out
}

// Check lists the holes of t (see ctl.Table.Check).
func (t ctlTable[S]) Check(receives []ctlValue) []string { return t.engine().Check(receives) }

// once declares a one-shot value; call it only from package-level var blocks.
func once(name string) ctlValue { return ctl.Once(name) }

// when is one term: all of vs must hold.
func when(vs ...ctlValue) cond { return ctl.When(vs...) }

// either holds when any of cs holds.
func either(cs ...cond) cond { return ctl.Either(cs...) }

// do lists actions; it only makes tables read better.
func do(as ...action) []action { return as }
