package ads

import (
	"fmt"
	"strings"
	"time"
)

// The state machines are pure: Step takes an event and the current instant and
// returns actions for the shell to run. They do no I/O and read no clock.

// action is something a machine asks the shell to do.
type action interface{ isAction() }

// timerKind names a timer's purpose, so a fire meant for one state is never
// taken for another's.
type timerKind int

// actSetTimer arms the timer of kind Kind to fire at At, replacing an armed one.
type actSetTimer struct {
	Kind timerKind
	At   time.Time
}

// actStopTimer disarms the timer of kind Kind.
type actStopTimer struct{ Kind timerKind }

// actLogUnexpected reports an event the table drops; the machine's own bug or
// a late result, never something the caller caused.
type actLogUnexpected struct{ Reason string }

func (actSetTimer) isAction()      {}
func (actStopTimer) isAction()     {}
func (actLogUnexpected) isAction() {}

// fsmTimers remembers which timers a machine armed and when they are due.
type fsmTimers map[timerKind]time.Time

// arm records the timer and returns the action that sets it.
func (t fsmTimers) arm(kind timerKind, at time.Time) action {
	t[kind] = at
	return actSetTimer{Kind: kind, At: at}
}

// stop forgets the timer and returns the action that cancels it, or nil when
// it was not armed.
func (t fsmTimers) stop(kind timerKind) []action {
	if _, ok := t[kind]; !ok {
		return nil
	}
	delete(t, kind)
	return []action{actStopTimer{Kind: kind}}
}

// fire reports whether a fire of kind at now is the one armed, and disarms it.
// Anything else raced a re-arm or a stop and is stale.
func (t fsmTimers) fire(kind timerKind, now time.Time) bool {
	at, ok := t[kind]
	if !ok || now.Before(at) {
		return false
	}
	delete(t, kind)
	return true
}

// fsmCell is one guarded transition. The last cell of every row has no guard.
type fsmCell[M any, S ~int, E any] struct {
	Label string
	Guard func(m *M, now time.Time, ev E) bool // must not mutate m
	Next  S                                    // zero: stay, no Exit or Entry
	Do    func(m *M, now time.Time, ev E) []action
}

// fsmState is one state's Entry and Exit actions and its row per event kind.
type fsmState[M any, S ~int, E any] struct {
	Enter, Exit func(m *M, now time.Time) []action
	Rows        [][]fsmCell[M, S, E]
}

// fsmDef is a machine's whole specification.
type fsmDef[M any, S ~int, E any] struct {
	Name      string
	States    []fsmState[M, S, E] // indexed by S; index 0 is the unset state
	Kinds     []string            // event kind names, indexed by kindOf
	StateName func(S) string
	KindOf    func(E) int
	// TimerOf names the timer an event is a fire of; nil when the machine has none.
	TimerOf func(E) (timerKind, bool)
	Timers  func(m *M) fsmTimers
}

// fsmStep advances m from state *s by ev: Input actions, then Exit, then Entry.
func fsmStep[M any, S ~int, E any](d *fsmDef[M, S, E], m *M, s *S, now time.Time, ev E) []action {
	if d.TimerOf != nil {
		if kind, ok := d.TimerOf(ev); ok && !d.Timers(m).fire(kind, now) {
			return nil
		}
	}
	def := &d.States[*s]
	for _, c := range def.Rows[d.KindOf(ev)] {
		if c.Guard != nil && !c.Guard(m, now, ev) {
			continue
		}
		var out []action
		if c.Do != nil {
			out = append(out, c.Do(m, now, ev)...)
		}
		if c.Next == 0 || c.Next == *s {
			return out
		}
		if def.Exit != nil {
			out = append(out, def.Exit(m, now)...)
		}
		*s = c.Next
		if enter := d.States[c.Next].Enter; enter != nil {
			out = append(out, enter(m, now)...)
		}
		return out
	}
	// Unreachable while the completeness check passes; reported, not panicked.
	return []action{actLogUnexpected{Reason: fmt.Sprintf("%s: no cell for %s/%s", d.Name, d.StateName(*s), d.Kinds[d.KindOf(ev)])}}
}

// fsmProblems lists what makes a table incomplete: a missing row, a row whose
// last cell is guarded, or a cell without a label. Empty means complete.
func fsmProblems[M any, S ~int, E any](d *fsmDef[M, S, E]) []string {
	var out []string
	for i := 1; i < len(d.States); i++ {
		st := d.StateName(S(i))
		if len(d.States[i].Rows) != len(d.Kinds) {
			out = append(out, fmt.Sprintf("%s: %d rows, want one per event kind (%d)", st, len(d.States[i].Rows), len(d.Kinds)))
			continue
		}
		for k, row := range d.States[i].Rows {
			if len(row) == 0 {
				out = append(out, fmt.Sprintf("%s/%s: empty row", st, d.Kinds[k]))
				continue
			}
			if row[len(row)-1].Guard != nil {
				out = append(out, fmt.Sprintf("%s/%s: last cell is guarded", st, d.Kinds[k]))
			}
			for j, c := range row {
				if c.Label == "" {
					out = append(out, fmt.Sprintf("%s/%s: cell %d has no label", st, d.Kinds[k], j))
				}
			}
		}
	}
	return out
}

// fsmGrid renders the table as text, one line per state, one column per kind;
// a doc comment quotes it so the specification can be read at a glance.
func fsmGrid[M any, S ~int, E any](d *fsmDef[M, S, E]) string {
	var b strings.Builder
	fmt.Fprintf(&b, "%s: state | %s\n", d.Name, strings.Join(d.Kinds, " | "))
	for i := 1; i < len(d.States); i++ {
		cols := make([]string, len(d.States[i].Rows))
		for k, row := range d.States[i].Rows {
			labels := make([]string, len(row))
			for j, c := range row {
				labels[j] = c.Label
			}
			cols[k] = strings.Join(labels, " / ")
		}
		fmt.Fprintf(&b, "%s | %s\n", d.StateName(S(i)), strings.Join(cols, " | "))
	}
	return b.String()
}
