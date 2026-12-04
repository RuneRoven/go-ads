package ads

import "time"

// The runtime check follows the PLC runtime state through a periodic read of
// the system service. It is a health check: it reports a reading, never acts.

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
	// Cycles is the first task's cycle counter, read with a RUN answer.
	Cycles     uint32
	HaveCycles bool
}

// Control values of the runtime check, for the tables to test.
const (
	rtValUnknown    ctlValue = "Rt_Unknown"
	rtValRun        ctlValue = "Rt_Run"
	rtValNotServing ctlValue = "Rt_NotServing"
	rtValOther      ctlValue = "Rt_Other"
	rtValOff        ctlValue = "Rt_Off"
)

// runtimeCheck holds the reading and what it takes to keep it fresh.
type runtimeCheck struct {
	timers   fsmTimers
	interval time.Duration
	state    rtState
	gen      uint64
	inFlight bool     // a read was asked for and its result not yet taken
	refusals int      // refused reads in a row
	last     ADSState // the last state the PLC answered, Invalid before any
	// cycles is the first task's counter at the last RUN answer on this connection.
	cycles     uint32
	haveCycles bool
}

func newRuntimeCheck(interval time.Duration) *runtimeCheck {
	return &runtimeCheck{timers: fsmTimers{}, interval: interval, state: rtUnknown}
}

// value is the reading as a control value.
func (c *runtimeCheck) value() ctlValue {
	switch c.state {
	case rtRun:
		return rtValRun
	case rtNotServing:
		return rtValNotServing
	case rtOther:
		return rtValOther
	case rtOff:
		return rtValOff
	default:
		return rtValUnknown
	}
}

// handle takes one event and returns what the shell must do. A device with no
// system service (Off) is never read again.
func (c *runtimeCheck) handle(now time.Time, ev rtEvent) []action {
	if c.state == rtOff {
		return nil
	}
	switch ev.Kind {
	case rtKindStart:
		c.gen, c.inFlight, c.haveCycles = ev.Gen, false, false
		return c.read()
	case rtKindPoll, rtKindTTL:
		return c.timerFired(now, ev.Kind)
	case rtKindPollNow:
		return c.read()
	case rtKindObserved:
		return c.observe(now, ev.State)
	case rtKindStop:
		out := c.stopAll()
		return append(out, c.moveTo(now, rtUnknown)...)
	case rtKindAnswered, rtKindRefused, rtKindNoAnswer:
		if !c.inFlight || ev.Gen != c.gen {
			return nil // late: another connection's read, or taken after Stop
		}
		c.inFlight = false
		return c.result(now, ev)
	default:
		return []action{actLogUnexpected{Reason: "runtime check: unknown event"}}
	}
}

// timerFired reads on the poll timer and forgets the reading on the TTL; a fire
// that raced a re-arm or a stop is stale.
func (c *runtimeCheck) timerFired(now time.Time, kind int) []action {
	timer := rtTimerPoll
	if kind == rtKindTTL {
		timer = rtTimerTTL
	}
	if !c.timers.fire(timer, now) {
		return nil
	}
	if timer == rtTimerTTL {
		return c.moveTo(now, rtUnknown)
	}
	return c.read()
}

// result takes the answer to the read in flight. Only answers count towards
// Off; a timeout is no evidence.
func (c *runtimeCheck) result(now time.Time, ev rtEvent) []action {
	switch ev.Kind {
	case rtKindAnswered:
		c.refusals = 0
		out := append(c.rearmPoll(now), c.restartedUnseen(ev)...)
		return append(out, c.observe(now, ev.State)...)
	case rtKindRefused:
		c.refusals++
		if c.refusals >= rtRefusalsToOff {
			out := c.stopAll()
			c.state = rtOff
			return append(out, actRuntimeOff{Refusals: c.refusals})
		}
		// A refusal drops the reading, as a stale one would be.
		return append(c.rearmPoll(now), c.moveTo(now, rtUnknown)...)
	default:
		return c.rearmPoll(now)
	}
}

// restartedUnseen reports a restart between two RUN answers: the first task's
// cycle counter ran backwards, beyond what a 32-bit wrap explains.
func (c *runtimeCheck) restartedUnseen(ev rtEvent) []action {
	prev, had := c.cycles, c.haveCycles && c.last == ADSStateRun
	c.cycles, c.haveCycles = ev.Cycles, ev.HaveCycles && ev.State == ADSStateRun
	if !had || !c.haveCycles || ev.Cycles >= prev {
		return nil
	}
	if prev > 0xF000_0000 && ev.Cycles < 0x1000_0000 {
		return nil // wrapped
	}
	return []action{actRuntimeRestarted{Before: prev, After: ev.Cycles}}
}

// observe takes a state the PLC answered, by the poll or by a read elsewhere:
// a change is reported, and one that crosses RUN invalidates symbol handles.
func (c *runtimeCheck) observe(now time.Time, state ADSState) []action {
	var out []action
	if c.last != ADSStateInvalid && c.last != state {
		out = append(out, actRuntimeChanged{From: c.last, To: state})
		if (c.last == ADSStateRun) != (state == ADSStateRun) {
			out = append(out, actZeroSymbolHandles{})
		}
	}
	c.last = state
	to := rtStateFor(state)
	if to == c.state {
		return append(out, c.timers.arm(rtTimerTTL, now.Add(rtStateTTL)))
	}
	return append(out, c.moveTo(now, to)...)
}

// moveTo changes the reading; a known reading lives for rtStateTTL.
func (c *runtimeCheck) moveTo(now time.Time, to rtState) []action {
	if to == c.state {
		return nil
	}
	out := c.timers.stop(rtTimerTTL)
	c.state = to
	if to == rtRun || to == rtNotServing || to == rtOther {
		out = append(out, c.timers.arm(rtTimerTTL, now.Add(rtStateTTL)))
	}
	return out
}

func (c *runtimeCheck) read() []action {
	c.inFlight = true
	return []action{actReadState{Gen: c.gen}}
}

func (c *runtimeCheck) rearmPoll(now time.Time) []action {
	return []action{c.timers.arm(rtTimerPoll, now.Add(c.interval))}
}

func (c *runtimeCheck) stopAll() []action {
	c.inFlight = false
	return append(c.timers.stop(rtTimerPoll), c.timers.stop(rtTimerTTL)...)
}

// actReadState asks the shell to read the runtime state on connection Gen.
type actReadState struct{ Gen uint64 }

// actRuntimeChanged reports a state the PLC answered that differs from the last.
type actRuntimeChanged struct{ From, To ADSState }

// actZeroSymbolHandles asks for every symbol handle to be resolved again: a
// runtime that left or entered RUN invalidated them.
type actZeroSymbolHandles struct{}

// actRuntimeRestarted reports a restart no state poll saw: handles are stale.
type actRuntimeRestarted struct{ Before, After uint32 }

// actRuntimeOff reports that the device has no system service.
type actRuntimeOff struct{ Refusals int }

func (actReadState) isAction()         {}
func (actRuntimeChanged) isAction()    {}
func (actZeroSymbolHandles) isAction() {}
func (actRuntimeRestarted) isAction()  {}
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
