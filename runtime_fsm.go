package ads

import "time"

// The runtime machine follows the PLC runtime's state through a periodic read
// of the system service. Its grid, generated from the table below:
//
// grid:begin
// runtime: state | start | poll | answered | refused | no answer | ttl | poll now | stop | observed
// Unknown | read | read | late / -> Run / -> NotServing / -> Other | late / refused, 5 -> Off / refused | late / re-arm poll | stale | read | stop timers | -> Run / -> NotServing / -> Other
// Run | read | read | late / same: re-arm ttl / -> NotServing / -> Other | late / refused, 5 -> Off / refused -> Unknown | late / re-arm poll | -> Unknown | read | -> Unknown | same: re-arm ttl / -> NotServing / -> Other
// NotServing | read | read | late / same: re-arm ttl / -> Run / -> Other | late / refused, 5 -> Off / refused -> Unknown | late / re-arm poll | -> Unknown | read | -> Unknown | same: re-arm ttl / -> Run / -> Other
// Other | read | read | late / same: re-arm ttl / -> Run / -> NotServing | late / refused, 5 -> Off / refused -> Unknown | late / re-arm poll | -> Unknown | read | -> Unknown | same: re-arm ttl / -> Run / -> NotServing
// Off | ignore | stale | stale | stale | stale | stale | ignore | ignore | ignore
// grid:end

type rtState int

const (
	rtUnknown rtState = iota + 1
	rtRun
	rtNotServing // CONFIG or RECONFIG: gated calls are refused
	rtOther
	rtOff // the device has no system service; nothing is polled again
)

func (s rtState) String() string {
	switch s {
	case rtUnknown:
		return "Unknown"
	case rtRun:
		return "Run"
	case rtNotServing:
		return "NotServing"
	case rtOther:
		return "Other"
	case rtOff:
		return "Off"
	default:
		return "?"
	}
}

const (
	rtKindStart = iota
	rtKindPoll
	rtKindAnswered
	rtKindRefused
	rtKindNoAnswer
	rtKindTTL
	rtKindPollNow
	rtKindStop
	rtKindObserved // a state read outside the poll, such as by Connect
)

const (
	rtTimerPoll timerKind = iota + 1
	rtTimerTTL
)

// rtRefusalsToOff is how many refused reads in a row mean the device has no
// system service. Only answers count; a timeout is no evidence.
const rtRefusalsToOff = 5

// rtStateTTL is how long a reading may be acted on without a fresh one.
const rtStateTTL = 30 * time.Second

// rtEvent is one input of the runtime machine. Gen ties a read's result to the
// connection it was sent on.
type rtEvent struct {
	Kind  int
	Gen   uint64
	State ADSState // for rtKindAnswered and rtKindObserved
}

// runtimeMachine is the extended state of the runtime table.
type runtimeMachine struct {
	timers   fsmTimers
	interval time.Duration
	gen      uint64
	inFlight bool     // a read was asked for and its result not yet taken
	refusals int      // refused reads in a row
	last     ADSState // the last state the PLC answered, Invalid before any
}

func newRuntimeMachine(interval time.Duration) *runtimeMachine {
	return &runtimeMachine{timers: fsmTimers{}, interval: interval}
}

// actReadState asks the shell to read the runtime state on connection Gen.
type actReadState struct{ Gen uint64 }

// actRuntimeChanged reports a state the PLC answered that differs from the last.
type actRuntimeChanged struct{ From, To ADSState }

// actZeroSymbolHandles asks for every symbol handle to be resolved again: a
// runtime that left or entered RUN invalidated them.
type actZeroSymbolHandles struct{}

// actRuntimeOff reports that the device has no system service.
type actRuntimeOff struct{ Refusals int }

func (actReadState) isAction()         {}
func (actRuntimeChanged) isAction()    {}
func (actZeroSymbolHandles) isAction() {}
func (actRuntimeOff) isAction()        {}

// rtStateFor sorts an answered state: only CONFIG and RECONFIG are known not to
// serve, so anything else unfamiliar is permitted.
func rtStateFor(s ADSState) rtState {
	switch s {
	case ADSStateRun:
		return rtRun
	case ADSStateConfig, ADSStateReconfig:
		return rtNotServing
	default:
		return rtOther
	}
}

// rtPermits reports whether a call gated on the runtime may go to the PLC.
func rtPermits(s rtState) bool { return s != rtNotServing }

type rtCell = fsmCell[runtimeMachine, rtState, rtEvent]

func (m *runtimeMachine) read() []action {
	m.inFlight = true
	return []action{actReadState{Gen: m.gen}}
}

func (m *runtimeMachine) rearmPoll(now time.Time) []action {
	return []action{m.timers.arm(rtTimerPoll, now.Add(m.interval))}
}

// take accepts a result of the read in flight on the current connection.
func (m *runtimeMachine) take(ev rtEvent) bool { return m.inFlight && ev.Gen == m.gen }

// answered takes the poll's answer and schedules the next poll.
func (m *runtimeMachine) answered(now time.Time, ev rtEvent) []action {
	m.inFlight, m.refusals = false, 0
	return append(m.rearmPoll(now), m.record(ev.State)...)
}

// record notes a state the PLC answered: a change is reported, and one that
// enters or leaves RUN invalidates the symbol handles.
func (m *runtimeMachine) record(state ADSState) []action {
	var out []action
	if m.last != ADSStateInvalid && m.last != state {
		out = append(out, actRuntimeChanged{From: m.last, To: state})
		if (m.last == ADSStateRun) != (state == ADSStateRun) {
			out = append(out, actZeroSymbolHandles{})
		}
	}
	m.last = state
	return out
}

func (m *runtimeMachine) stopAll() []action {
	m.inFlight = false
	return append(m.timers.stop(rtTimerPoll), m.timers.stop(rtTimerTTL)...)
}

var (
	rtLate = rtCell{
		Label: "late",
		Guard: func(m *runtimeMachine, _ time.Time, ev rtEvent) bool { return !m.take(ev) },
	}
	rtIgnore = []rtCell{{Label: "ignore"}}
	rtStale  = []rtCell{{Label: "stale"}}
	// rtStartRead takes a new connection and reads at once.
	rtStartRead = []rtCell{{Label: "read", Do: func(m *runtimeMachine, _ time.Time, ev rtEvent) []action {
		m.gen, m.inFlight = ev.Gen, false
		return m.read()
	}}}
	rtRead  = []rtCell{{Label: "read", Do: func(m *runtimeMachine, _ time.Time, _ rtEvent) []action { return m.read() }}}
	rtNoAns = []rtCell{rtLate, {Label: "re-arm poll", Do: func(m *runtimeMachine, now time.Time, _ rtEvent) []action {
		m.inFlight = false
		return m.rearmPoll(now)
	}}}
)

// rtRefused counts a refusal; the fifth in a row turns polling off. In a known
// state a refusal also drops the reading, as a stale one would be.
func rtRefused(fromKnown bool) []rtCell {
	refused := rtCell{Label: "refused", Do: func(m *runtimeMachine, now time.Time, _ rtEvent) []action {
		m.inFlight = false
		return m.rearmPoll(now)
	}}
	if fromKnown {
		refused.Label, refused.Next = "refused -> Unknown", rtUnknown
	}
	return []rtCell{
		rtLate,
		{
			Label: "refused, 5 -> Off", Next: rtOff,
			Guard: func(m *runtimeMachine, _ time.Time, _ rtEvent) bool { return m.refusals+1 >= rtRefusalsToOff },
			Do: func(m *runtimeMachine, _ time.Time, _ rtEvent) []action {
				m.refusals++
				return append(m.stopAll(), actRuntimeOff{Refusals: m.refusals})
			},
		},
		{Label: refused.Label, Next: refused.Next, Do: func(m *runtimeMachine, now time.Time, ev rtEvent) []action {
			m.refusals++
			return refused.Do(m, now, ev)
		}},
	}
}

// rtKnownState is the table of Run, NotServing and Other: Entry arms the TTL,
// Exit stops it, an answer for another state moves there.
func rtKnownState(self rtState) fsmState[runtimeMachine, rtState, rtEvent] {
	return fsmState[runtimeMachine, rtState, rtEvent]{
		Enter: func(m *runtimeMachine, now time.Time) []action {
			return []action{m.timers.arm(rtTimerTTL, now.Add(rtStateTTL))}
		},
		Exit: func(m *runtimeMachine, _ time.Time) []action { return m.timers.stop(rtTimerTTL) },
		Rows: [][]rtCell{
			rtKindStart:    rtStartRead,
			rtKindPoll:     rtRead,
			rtKindAnswered: rtAnswerCells(self),
			rtKindRefused:  rtRefused(true),
			rtKindNoAnswer: rtNoAns,
			rtKindTTL:      {{Label: "-> Unknown", Next: rtUnknown}},
			rtKindPollNow:  rtRead,
			rtKindStop:     {{Label: "-> Unknown", Next: rtUnknown, Do: rtStopDo}},
			rtKindObserved: rtObservedCells(self),
		},
	}
}

func rtAnsweredDo(m *runtimeMachine, now time.Time, ev rtEvent) []action { return m.answered(now, ev) }

// observed records a state read outside the poll; the poll and the refusal
// count are left alone.
func (m *runtimeMachine) observed(_ time.Time, ev rtEvent) []action { return m.record(ev.State) }

// rtAnswerCells moves to the state an answer names; in that state already, it
// re-arms the TTL instead. An observed state does the same without a read.
func rtAnswerCells(self rtState) []rtCell {
	return rtStateCells(self, true)
}

func rtObservedCells(self rtState) []rtCell {
	return rtStateCells(self, false)
}

func rtStateCells(self rtState, polled bool) []rtCell {
	take := rtAnsweredDo
	if !polled {
		take = func(m *runtimeMachine, now time.Time, ev rtEvent) []action { return m.observed(now, ev) }
	}
	var cells []rtCell
	if polled {
		cells = append(cells, rtLate)
	}
	if self != rtUnknown {
		cells = append(cells, rtCell{
			Label: "same: re-arm ttl",
			Guard: func(_ *runtimeMachine, _ time.Time, ev rtEvent) bool { return rtStateFor(ev.State) == self },
			Do: func(m *runtimeMachine, now time.Time, ev rtEvent) []action {
				return append(take(m, now, ev), m.timers.arm(rtTimerTTL, now.Add(rtStateTTL)))
			},
		})
	}
	var targets []rtState
	for _, t := range []rtState{rtRun, rtNotServing, rtOther} {
		if t != self {
			targets = append(targets, t)
		}
	}
	for i, t := range targets {
		c := rtCell{Label: "-> " + t.String(), Next: t, Do: take}
		if i < len(targets)-1 {
			c.Guard = func(_ *runtimeMachine, _ time.Time, ev rtEvent) bool { return rtStateFor(ev.State) == t }
		}
		cells = append(cells, c)
	}
	return cells
}

func rtStopDo(m *runtimeMachine, _ time.Time, _ rtEvent) []action { return m.stopAll() }

func runtimeDef() *fsmDef[runtimeMachine, rtState, rtEvent] {
	return &fsmDef[runtimeMachine, rtState, rtEvent]{
		Name:      "runtime",
		Kinds:     []string{"start", "poll", "answered", "refused", "no answer", "ttl", "poll now", "stop", "observed"},
		StateName: rtState.String,
		KindOf:    func(e rtEvent) int { return e.Kind },
		TimerOf: func(e rtEvent) (timerKind, bool) {
			switch e.Kind {
			case rtKindPoll:
				return rtTimerPoll, true
			case rtKindTTL:
				return rtTimerTTL, true
			default:
				return 0, false
			}
		},
		Timers: func(m *runtimeMachine) fsmTimers { return m.timers },
		States: []fsmState[runtimeMachine, rtState, rtEvent]{
			{},
			rtUnknown: {Rows: [][]rtCell{
				rtKindStart:    rtStartRead,
				rtKindPoll:     rtRead,
				rtKindAnswered: rtAnswerCells(rtUnknown),
				rtKindRefused:  rtRefused(false),
				rtKindNoAnswer: rtNoAns,
				rtKindTTL:      rtStale,
				rtKindPollNow:  rtRead,
				rtKindStop:     {{Label: "stop timers", Do: rtStopDo}},
				rtKindObserved: rtObservedCells(rtUnknown),
			}},
			rtRun:        rtKnownState(rtRun),
			rtNotServing: rtKnownState(rtNotServing),
			rtOther:      rtKnownState(rtOther),
			rtOff: {Rows: [][]rtCell{
				rtKindStart: rtIgnore, rtKindPoll: rtStale, rtKindAnswered: rtStale, rtKindRefused: rtStale,
				rtKindNoAnswer: rtStale, rtKindTTL: rtStale, rtKindPollNow: rtIgnore, rtKindStop: rtIgnore,
				rtKindObserved: rtIgnore,
			}},
		},
	}
}
