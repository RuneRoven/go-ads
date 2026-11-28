package ads

import (
	"time"
)

// The machines are pure: handle takes an event and the current instant and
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
