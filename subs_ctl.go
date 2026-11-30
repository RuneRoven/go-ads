package ads

import (
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// The subs table on the control engine: each state says what it does on entry
// and which values move it on. Events become one-shot values; work is subsOp.

// One-shot values: the events the shell hands in, and what the ops report.
var (
	svRestore     = once("Restore")
	svSuspend     = once("Suspend")
	svAdd         = once("Add")
	svDelete      = once("Delete")
	svItem        = once("Item")
	svItemLate    = once("Item_Late")
	svChunkDone   = once("Chunk_Done")
	svChunkLate   = once("Chunk_Late")
	svDeleteDone  = once("Delete_Done")
	svDeleteLate  = once("Delete_Late")
	svBeatDone    = once("Beat_Done")
	svBeatLate    = once("Beat_Late")
	svTick        = once("Ti_Tick") // the detector's timer
	svBackoffOver = once("Ti_Backoff_Over")
	svChanged     = once("Changed")
	svPause       = once("Pause")
	svResume      = once("Resume")
	svOrphan      = once("Orphan")
	svCancel      = once("Cancel")
	svClose       = once("Close")
	svReleased    = once("Released")
	svRelease     = once("Cmd_Release")
	svUnknown     = once("Unknown_Event") // no state expects it: reported

	svPassCheck   = once("Pass_Check")   // an op made work possible: start a pass if there is any
	svRestoreDone = once("Restore_Done") // a new connection was taken
	svRetryDue    = once("Retry_Due")    // the backoff ran out
	svNotifStale  = once("Notif_Stale")  // the notifications check found subscriptions lost
	svCloseAsked  = once("Close_Asked")  // a Close was recorded
)

// The one-shot values of events, and of op outcomes; a state may get any.
var (
	subsEventValues = []ctlValue{
		svRestore, svSuspend, svAdd, svDelete, svItem, svItemLate, svChunkDone, svChunkLate,
		svDeleteDone, svDeleteLate, svBeatDone, svBeatLate, svTick, svBackoffOver,
		svChanged, svPause, svResume, svOrphan, svCancel, svClose, svReleased, svRelease,
	}
	subsOutcomeValues = []ctlValue{svPassCheck, svRestoreDone, svRetryDue, svNotifStale, svCloseAsked}
	subsReceives      = slices.Concat(subsEventValues, subsOutcomeValues)
)

// Facts the ledger and options keep true.
const (
	svWorkWanted  ctlValue = "Work_Wanted"  // a pass would do something
	svPassIdle    ctlValue = "Pass_Idle"    // nothing in flight and nothing left in the pass
	svRetryNone   ctlValue = "Retry_None"   // no entry waits for a retry
	svHoldsNone   ctlValue = "Holds_None"   // nothing in flight, nothing held on the PLC
	svModeObserve ctlValue = "Mode_Observe" // WithHeartbeatRecovery(Observe): report a loss only
	svBeatRecover ctlValue = "Beat_Recover" // any other mode: re-subscribe what was lost
)

// subsOp is work a subs state asks of the ledger and the detector; it reads
// the step's time and event from the machine.
type subsOp struct {
	name string
	do   func(m *subsMachine) []action
}

func (*subsOp) isAction()        {}
func (o *subsOp) String() string { return o.name }

func subsDo(name string, do func(m *subsMachine) []action) *subsOp {
	return &subsOp{name: name, do: do}
}

func subsReply(err error) func(m *subsMachine) []action {
	return func(m *subsMachine) []action { return []action{actReply{ReqID: m.ev.ReqID, Err: err}} }
}

var (
	soAskPass = subsDo("ask for a pass", func(m *subsMachine) []action {
		m.emit(svPassCheck)
		return nil
	})
	soRestore = subsDo("take the connection", func(m *subsMachine) []action {
		m.restore(m.ev)
		return nil
	})
	soRestored = subsDo("restored", func(m *subsMachine) []action {
		m.emit(svRestoreDone)
		return nil
	})
	soAccept       = subsDo("accept", func(m *subsMachine) []action { return m.accept(m.ev) })
	soAcceptPaused = subsDo("accept, pending until RUN", func(m *subsMachine) []action { return m.acceptPaused(m.ev) })
	soUnwant       = subsDo("unwant", func(m *subsMachine) []action { return m.unwant(m.ev) })
	soUnwantNow    = subsDo("unwant, owed", func(m *subsMachine) []action { return m.unwantNow(m.ev) })
	soRefuseDown   = subsDo("refuse: disconnected", subsReply(newError(CodeSessionDisconnected, "", ErrDisconnected)))
	soRefuseClosed = subsDo("refuse: closed", subsReply(errSessionClosed))
	soItem         = subsDo("bind", func(m *subsMachine) []action { return m.item(m.ev.Item) })
	soOweLate      = subsDo("owe late handle", func(m *subsMachine) []action {
		m.reclaim(m.ev.Item, true)
		return nil
	})
	soReclaim = subsDo("delete late handle", func(m *subsMachine) []action {
		m.reclaim(m.ev.Item, false)
		return nil
	})
	soChunkSettle = subsDo("settle chunk", func(m *subsMachine) []action {
		m.chunkDone(m.now, m.ev)
		return m.continuePass()
	})
	soDeleteSettle = subsDo("settle deletes", func(m *subsMachine) []action {
		return append(m.deleteDone(m.ev), m.continuePass()...)
	})
	soBeatSettle = subsDo("settle beat", func(m *subsMachine) []action {
		m.beatDone(m.ev)
		return m.continuePass()
	})
	soBeatLate    = subsDo("release late beat", func(m *subsMachine) []action { return m.beatLate(m.ev) })
	soDetect      = subsDo("detect", func(m *subsMachine) []action { return m.detect() })
	soMergeBeat   = subsDo("detect, merge loss", func(m *subsMachine) []action { return m.mergeBeat(m.now, m.ev) })
	soRearmBeat   = subsDo("re-arm", func(m *subsMachine) []action { return []action{m.armBeat(m.now)} })
	soRecoverLost = subsDo("re-subscribe lost", func(m *subsMachine) []action {
		out := m.lossReport(m.lost, m.silence)
		if m.silence {
			out = append(out, m.dropBeat()...)
		}
		if m.oldDropped {
			out = append(out, m.dropCanary()...)
		}
		return append(out, m.markSuspect(m.lost)...)
	})
	soReportStale = subsDo("report lost", func(m *subsMachine) []action {
		if m.notif.reported {
			return nil
		}
		m.notif.reported = true
		return append(m.lossReport(m.lost, m.silence),
			actLog{
				Level: slog.LevelError, Code: CodeNotifHeartbeatObserveOnly,
				Msg: "subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe))",
			},
			actVersionCallback{Reason: ReasonHeartbeatSilent})
	})
	soChanged  = subsDo("wake", func(m *subsMachine) []action { return m.changed(m.ev) })
	soPlanPass = subsDo("plan pass", func(m *subsMachine) []action {
		m.planPass()
		return nil
	})
	soResume = subsDo("all suspect, beats after a settle delay", func(m *subsMachine) []action {
		m.pauseSaid, m.beatWait = false, beatSettleTicks
		return m.markSuspect(nil)
	})
	soOrphan = subsDo("queue orphan", func(m *subsMachine) []action { return m.orphan(m.ev) })
	soCancel = subsDo("drop waiter", func(m *subsMachine) []action {
		delete(m.waiters, m.ev.ReqID)
		return nil
	})
	soClose = subsDo("record close", func(m *subsMachine) []action {
		m.closeReqs, m.closing = append(m.closeReqs, m.ev.ReqID), true
		m.emit(svCloseAsked)
		return nil
	})
	soCloseOffline = subsDo("record close offline", func(m *subsMachine) []action {
		m.emit(svCloseAsked)
		return m.closeOffline(m.ev)
	})
	soCloseWait = subsDo("wait", func(m *subsMachine) []action {
		m.closeReqs = append(m.closeReqs, m.ev.ReqID)
		return nil
	})
	soClosedAlready = subsDo("closed already", subsReply(nil))
	soReleased      = subsDo("settle owed", func(m *subsMachine) []action { return m.released(m.ev) })
	soRelease       = subsDo("release owed", func(m *subsMachine) []action { return m.releaseOwed() })
	soRetry         = subsDo("retry", func(m *subsMachine) []action {
		m.emit(svRetryDue)
		return nil
	})
	soReleaseHeld = subsDo("release what is held", func(m *subsMachine) []action {
		if m.pass.busy {
			return nil // released when the work in flight ends
		}
		return m.releaseIfHeld()
	})
	soClosingChunk = subsDo("settle, release", func(m *subsMachine) []action {
		m.chunkDone(m.now, m.ev)
		return m.releaseIfHeld()
	})
	soClosingDelete = subsDo("settle, release the rest", func(m *subsMachine) []action {
		return append(m.deleteDone(m.ev), m.releaseIfHeld()...)
	})
	soClosingBeat = subsDo("settle beat, release", func(m *subsMachine) []action {
		m.closeBeat(m.ev)
		return m.releaseIfHeld()
	})
	soClosingBeatLate = subsDo("release late beat", func(m *subsMachine) []action {
		out := m.beatLate(m.ev)
		if m.pass.busy {
			return out // released with the work in flight
		}
		return append(out, m.release()...)
	})
)

// Entry and exit work.
var (
	soEnterSuspended   = subsDo("owe live handles", func(m *subsMachine) []action { return m.enterSuspended(m.now) })
	soEnterConverged   = subsDo("arm detector", func(m *subsMachine) []action { return m.ensureBeat(m.now) })
	soEnterReconciling = subsDo("plan pass", func(m *subsMachine) []action {
		m.pass.canaryTried = false
		m.planPass()
		return append(m.ensureBeat(m.now), m.next(m.now)...)
	})
	soExitReconciling = subsDo("cancel worker", func(m *subsMachine) []action { return m.exitReconciling(m.now) })
	soEnterBackingOff = subsDo("arm backoff", func(m *subsMachine) []action {
		ticks := heartbeatAllowedTicks(m.opts.baseTicks, m.streak.failures, m.opts.cycle, m.opts.ceiling)
		return []action{m.timers.arm(subsTimerBackoff, m.now.Add(time.Duration(ticks)*m.opts.cycle))}
	})
	soExitBackingOff = subsDo("stop backoff", func(m *subsMachine) []action { return m.timers.stop(subsTimerBackoff) })
	soEnterPaused    = subsDo("drop beat", func(m *subsMachine) []action {
		m.silenceHeld = nil
		out := m.pause(m.ev)
		if m.pauseSaid {
			return out
		}
		m.pauseSaid = true
		return append(out, actLog{
			Level: slog.LevelInfo, Code: CodeRuntimeNotRunning,
			Msg: "subscriptions wait for the PLC runtime to return to RUN",
		})
	})
	soEnterClosing = subsDo("release all", func(m *subsMachine) []action {
		out := append(m.timers.stop(subsTimerBeat), m.timers.stop(subsTimerBackoff)...)
		if m.pass.busy {
			return out // the chunk in flight is bound, then released
		}
		return append(out, m.release()...)
	})
	soEnterClosed = subsDo("fail waiters", func(m *subsMachine) []action {
		out := append(m.failAll(errSessionClosed), m.timers.stop(subsTimerBeat)...)
		out = append(out, m.timers.stop(subsTimerBackoff)...)
		for _, id := range m.closeReqs {
			out = append(out, actReply{ReqID: id})
		}
		m.closeReqs = nil
		return out
	})
)

// Rows several states share.
var (
	svIgnoreResults = []ctlValue{
		svItem, svItemLate, svChunkDone, svChunkLate, svDeleteDone, svDeleteLate,
	}
	subsCancelRow = inputAction{when(svCancel), do(soCancel)}
	subsBeatDone  = inputAction{either(when(svBeatDone), when(svBeatLate)), do(soBeatLate)}
	subsLeaveLive = []transition[subsState]{
		{when(svSuspend), subsSuspended},
		{when(svCloseAsked, svHoldsNone), subsClosed},
		{when(svCloseAsked), subsClosing},
	}
)

// subsIdle is Converged and BackingOff: a request, a change or a detected
// loss starts a pass when there is work; BackingOff merges a loss and waits.
func subsIdle(self subsState) ctlState[subsState] {
	st := ctlState[subsState]{
		Input: []inputAction{
			{when(svRestore), do(soRestore, soAskPass)},
			{when(svAdd), do(soAccept, soAskPass)},
			{when(svDelete), do(soUnwant, soAskPass)},
			{when(svChanged), do(soChanged, soAskPass)},
			{when(svOrphan), do(soOrphan, soAskPass)},
			{when(svClose), do(soClose)},
			{either(when(svBeatDone), when(svBeatLate)), do(soBeatLate, soAskPass)},
			subsCancelRow,
			{when(svItemLate), do(soReclaim, soAskPass)},
			{when(svReleased), do(soReleased, soAskPass)},
		},
		Next: slices.Concat(subsLeaveLive, []transition[subsState]{
			{when(svPause), subsPaused},
			{when(svPassCheck, svWorkWanted), subsReconciling},
		}),
		Ignore: slices.Concat(svIgnoreResults, []ctlValue{
			svSuspend, svResume, svBackoffOver, svRelease, svPassCheck, svRestoreDone, svRetryDue,
			svNotifStale,
		}),
	}
	switch self {
	case subsConverged:
		st.Entry = do(soEnterConverged)
		st.Input = append(st.Input,
			inputAction{when(svTick), do(soDetect)},
			inputAction{when(svNotifStale, svBeatRecover), do(soRecoverLost, soAskPass)},
			inputAction{when(svNotifStale, svModeObserve), do(soReportStale)})
	case subsBackingOff:
		st.Entry, st.Exit = do(soEnterBackingOff), do(soExitBackingOff)
		st.Input[4] = inputAction{when(svOrphan), do(soOrphan)}
		st.Input[6] = subsBeatDone
		st.Input[8] = inputAction{when(svItemLate), do(soReclaim)} // deleted with the next pass
		st.Input = append(st.Input,
			inputAction{when(svTick), do(soMergeBeat)},
			inputAction{when(svBackoffOver), do(soRetry, soAskPass)})
		st.Next = append(st.Next, transition[subsState]{when(svRetryDue), subsConverged})
	default:
	}
	return st
}

// subsTable is the subs machine. Transitions are in priority order.
var subsTable = ctlTable[subsState]{
	subsSuspended: {
		Entry: do(soEnterSuspended),
		Input: []inputAction{
			{when(svRestore), do(soRestore, soAskPass, soRestored)},
			{when(svAdd), do(soRefuseDown)},
			{when(svDelete), do(soUnwantNow)},
			{when(svChanged), do(soChanged)},
			{when(svClose), do(soCloseOffline)},
			{when(svReleased), do(soReleased)},
			{when(svRelease), do(soRelease)},
			{when(svItemLate), do(soOweLate)},
			subsBeatDone,
			subsCancelRow,
		},
		Next: []transition[subsState]{
			{when(svCloseAsked), subsClosed},
			{when(svPassCheck, svWorkWanted), subsReconciling},
			{when(svRestoreDone), subsConverged},
		},
		Ignore: slices.Concat(svIgnoreResults, []ctlValue{
			svSuspend, svTick, svBackoffOver, svPause, svResume, svOrphan,
			svPassCheck, svRetryDue, svNotifStale,
		}),
	},
	subsConverged:  subsIdle(subsConverged),
	subsBackingOff: subsIdle(subsBackingOff),
	subsReconciling: {
		Entry: do(soEnterReconciling),
		Exit:  do(soExitReconciling),
		Input: []inputAction{
			{when(svAdd), do(soAccept)},
			{when(svDelete), do(soUnwant)},
			{when(svItem), do(soItem)},
			{when(svItemLate), do(soReclaim)},
			{when(svChunkDone), do(soChunkSettle)},
			{when(svDeleteDone), do(soDeleteSettle)},
			{when(svBeatDone), do(soBeatSettle)},
			{when(svBeatLate), do(soBeatLate)},
			{when(svTick), do(soMergeBeat)},
			{when(svChanged), do(soChanged, soPlanPass)},
			{when(svOrphan), do(soOrphan)},
			{when(svReleased), do(soReleased)},
			{when(svClose), do(soClose)},
			subsCancelRow,
		},
		Next: slices.Concat(subsLeaveLive, []transition[subsState]{
			{when(svPause), subsPaused},
			{when(svPassIdle, svRetryNone), subsConverged},
			{when(svPassIdle), subsBackingOff},
		}),
		Ignore: []ctlValue{
			svRestore, svItemLate, svChunkLate, svDeleteLate, svBackoffOver, svResume,
			svRelease, svPassCheck, svRestoreDone, svRetryDue, svNotifStale,
		},
	},
	subsPaused: {
		Entry: do(soEnterPaused),
		Input: []inputAction{
			{when(svAdd), do(soAcceptPaused)},
			{when(svItemLate), do(soReclaim)},
			{when(svDelete), do(soUnwantNow)},
			{when(svTick), do(soRearmBeat)},
			{when(svChanged), do(soChanged)},
			{when(svResume), do(soResume, soAskPass)},
			{when(svReleased), do(soReleased)},
			{when(svClose), do(soClose)},
			subsBeatDone,
			subsCancelRow,
		},
		Next: slices.Concat(subsLeaveLive, []transition[subsState]{
			{when(svPassCheck), subsReconciling}, // only Resume asks
		}),
		Ignore: slices.Concat(svIgnoreResults, []ctlValue{
			svRestore, svBackoffOver, svPause, svOrphan, svRelease, svRestoreDone,
			svRetryDue, svNotifStale,
		}),
	},
	subsClosing: {
		Entry: do(soEnterClosing),
		Input: []inputAction{
			{either(when(svAdd), when(svDelete)), do(soRefuseClosed)},
			{when(svItem), do(soItem)}, // bound, then released with the rest
			{when(svItemLate), do(soReclaim, soReleaseHeld)},
			{when(svChunkDone), do(soClosingChunk)},
			{when(svDeleteDone), do(soClosingDelete)},
			{when(svBeatDone), do(soClosingBeat)},
			{when(svBeatLate), do(soClosingBeatLate)},
			{when(svReleased), do(soReleased)},
			{when(svClose), do(soCloseWait)},
			subsCancelRow,
		},
		Next: []transition[subsState]{{when(svHoldsNone), subsClosed}},
		Ignore: []ctlValue{
			svRestore, svSuspend, svItemLate, svChunkLate, svDeleteLate, svTick,
			svBackoffOver, svChanged, svPause, svResume, svOrphan, svRelease, svPassCheck,
			svRestoreDone, svRetryDue, svNotifStale, svCloseAsked,
		},
	},
	subsClosed: {
		Entry: do(soEnterClosed),
		Input: []inputAction{
			{either(when(svAdd), when(svDelete)), do(soRefuseClosed)},
			{when(svClose), do(soClosedAlready)},
			subsCancelRow,
		},
		Ignore: slices.DeleteFunc(slices.Clone(subsReceives), func(v ctlValue) bool {
			return v == svAdd || v == svDelete || v == svClose || v == svCancel
		}),
	},
}

// subsKindValue is each event's one-shot value; a worker's result for another
// connection or pass gets its _Late twin.
var (
	subsKindValue = map[int]ctlValue{
		subsKindRestore: svRestore, subsKindSuspend: svSuspend, subsKindAdd: svAdd,
		subsKindDelete: svDelete, subsKindItem: svItem, subsKindChunkDone: svChunkDone,
		subsKindDeleteDone: svDeleteDone, subsKindBeatDone: svBeatDone, subsKindBeat: svTick,
		subsKindBackoff: svBackoffOver, subsKindChanged: svChanged, subsKindPause: svPause,
		subsKindResume: svResume, subsKindOrphan: svOrphan, subsKindCancel: svCancel,
		subsKindClose: svClose, subsKindReleased: svReleased, subsKindRelease: svRelease,
	}
	subsLate = map[ctlValue]ctlValue{
		svItem: svItemLate, svChunkDone: svChunkLate, svDeleteDone: svDeleteLate, svBeatDone: svBeatLate,
	}
)

func (m *subsMachine) subsValue(ev subsEvent) ctlValue {
	v, ok := subsKindValue[ev.Kind]
	if !ok {
		return svUnknown
	}
	if late, result := subsLate[v]; result && !m.current(ev) {
		return late
	}
	return v
}

// handle takes one event: a timer fire that raced a re-arm or a stop is stale.
func (m *subsMachine) handle(now time.Time, ev subsEvent) []action {
	switch ev.Kind {
	case subsKindBeat:
		if !m.timers.fire(subsTimerBeat, now) {
			return nil
		}
	case subsKindBackoff:
		if !m.timers.fire(subsTimerBackoff, now) {
			return nil
		}
	default:
	}
	m.now, m.ev, m.out = now, ev, nil
	m.in[m.subsValue(ev)] = true
	m.refresh()
	if err := m.ctl.Settle(m.in, m.run); err != nil {
		m.out = append(m.out, actLogUnexpected{Reason: err.Error()})
	}
	return m.out
}

// state is where the table stands.
func (m *subsMachine) state() subsState { return m.ctl.State }

func (m *subsMachine) unexpected(st subsState, v ctlValue) {
	m.out = append(m.out, actLogUnexpected{Reason: fmt.Sprintf("subs: %v got %v", st, v)})
}

// refresh brings the facts up to date.
func (m *subsMachine) refresh() {
	m.in[svWorkWanted] = m.hasWork()
	m.in[svPassIdle] = !m.pass.busy && !m.moreWork()
	m.in[svRetryNone] = !m.retryable()
	m.in[svHoldsNone] = !m.pass.busy && !m.holdsAny()
	m.in[svModeObserve] = m.opts.mode == HeartbeatRecoveryObserve
	m.in[svBeatRecover] = !m.in[svModeObserve]
}

// run does the table's actions: ops here, the rest by the shell.
func (m *subsMachine) run(acts []action) {
	for _, a := range acts {
		o, ok := a.(*subsOp)
		if !ok {
			m.out = append(m.out, a)
			continue
		}
		m.out = append(m.out, o.do(m)...)
	}
	m.refresh()
}

// emit reports an op's outcome as a one-shot value.
func (m *subsMachine) emit(v ctlValue) { m.in[v] = true }

// continuePass sends the pass's next piece, or ends it.
func (m *subsMachine) continuePass() []action {
	if m.moreWork() {
		return append(m.next(m.now), m.replies()...)
	}
	return append(m.passEnded(), m.replies()...)
}

// releaseIfHeld releases what is still held; with nothing held Closing ends.
func (m *subsMachine) releaseIfHeld() []action {
	if !m.holdsAny() {
		return nil
	}
	return m.release()
}

// detect runs the notifications check. A silence first polls the runtime (out of
// RUN no beat flows, and the pause handles it); the loss is taken a tick later.
func (m *subsMachine) detect() []action {
	prev := m.notif.lastBeats
	m.lost, m.silence, m.oldDropped = m.beat(m.ev.Beat)
	out := []action{m.armBeat(m.now)}
	switch {
	case m.silenceHeld != nil && m.ev.Beat.Beats != prev:
		m.silenceHeld = nil // the beat came back
	case m.silenceHeld != nil:
		m.lost, m.silence, m.silenceHeld = m.silenceHeld, true, nil
	case m.silence:
		m.silenceHeld, m.lost, m.silence = m.lost, nil, false
		out = append(out, actPollRuntime{})
	default:
	}
	if len(m.lost) == 0 {
		m.emit(svPassCheck)
	} else {
		m.emit(svNotifStale)
	}
	return out
}

// actVersionCallback runs the caller's version callback with Reason.
type actVersionCallback struct{ Reason Reason }

func (actVersionCallback) isAction() {}

func (m *subsMachine) restore(ev subsEvent) {
	m.gen = ev.Gen
	m.wake()
}

// unwantNow deletes offline: ours are owed to the next connection; a handle
// naming none of ours needs the PLC, so the request is refused.
func (m *subsMachine) unwantNow(ev subsEvent) []action {
	ours := slices.DeleteFunc(slices.Clone(ev.Handles), func(h uint32) bool {
		_, isAlias := m.alias[h]
		_, isLive := m.live[h]
		return !isAlias && !isLive
	})
	if len(ours) < len(ev.Handles) {
		// Ours go now, under no caller; the caller hears the refusal.
		out := m.unwant(subsEvent{Kind: ev.Kind, Handles: ours})
		delete(m.waiters, 0)
		return append(out, actReply{ReqID: ev.ReqID, Err: newError(CodeSessionDisconnected, "", ErrDisconnected)})
	}
	out := m.unwant(ev)
	for _, h := range ev.Handles {
		m.fillDelete(h, ReturnCodeNoErrors)
	}
	return append(out, m.replies()...)
}

func (m *subsMachine) changed(ev subsEvent) []action {
	m.wake()
	keys := ev.Keys
	if ev.All {
		keys = nil
	}
	return m.markSuspect(keys)
}

// orphan queues the delete of a handle the PLC pushes and nobody owns.
func (m *subsMachine) orphan(ev subsEvent) []action {
	for _, h := range ev.Handles {
		if _, ours := m.live[h]; !ours && !slices.Contains(m.pass.deletes, h) {
			m.pass.deletes = append(m.pass.deletes, h)
		}
	}
	return nil
}

// closeOffline closes with no connection: owed deletes cannot go out.
func (m *subsMachine) closeOffline(ev subsEvent) []action {
	m.closeReqs = append(m.closeReqs, ev.ReqID)
	if len(m.owed) == 0 {
		return nil
	}
	return []action{actLog{
		Level: slog.LevelWarn, Code: CodeNotifReleaseFailed,
		Msg:   "closed without a connection; handles of an earlier connection were not deleted",
		Attrs: []any{"handles", len(m.owed)},
	}}
}

// beatLate releases a beat that came back too late to be used: a cancelled
// worker or an old connection registered it, and the PLC keeps pushing it.
func (m *subsMachine) beatLate(ev subsEvent) []action {
	if ev.Handle == 0 {
		return nil
	}
	m.suspect[ev.Handle] = true
	return []action{actForgetBeat{Handle: ev.Handle}}
}
