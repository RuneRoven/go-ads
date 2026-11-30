package ads

import (
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// The conn table on the control engine. Events become one-shot values; a
// result of an earlier connection becomes its _Late twin at intake.
var (
	cvConnect    = once("Cmd_Connect")
	cvReconnect  = once("Cmd_Reconnect")
	cvClose      = once("Cmd_Close")
	cvCancel     = once("Cancel")
	cvStepOk     = once("Step_Ok")
	cvStepFail   = once("Step_Fail")
	cvStepLate   = once("Step_Late")
	cvDrop       = once("Drop")
	cvDropLate   = once("Drop_Late")
	cvTiStep     = once("Ti_Step")
	cvTiBackoff  = once("Ti_Backoff")
	cvTiCooldown = once("Ti_Cooldown")
	cvRuntime    = once("Runtime")
	cvSubs       = once("Subs_Report")
	cvRequest    = once("Request")
	cvStale      = once("Stale")
	cvCounter    = once("Counter")
	cvUnknown    = once("Unknown_Event") // no state expects it: reported

	cvCloseAsked = once("Close_Asked") // a Close was recorded
	cvGo         = once("Go")          // a caller waits: dial now
	cvFailFirst  = once("Fail_First")  // Connect's own connection failed: return the error
	cvFailQuiet  = once("Fail_Unserved")
	cvFailRetry  = once("Fail_Retry")
	cvDropped    = once("Dropped")      // the connection was lost
	cvRestart    = once("Restart")      // Reconnect on a working connection
	cvRedial     = once("Redial_Taken") // the route asked for a fresh socket
	cvAbandoned  = once("Abandoned")    // the last caller gave up and nobody else retries
	cvReady      = once("Ready_Now")    // restore or check is over
	cvGaveUp     = once("Gave_Up")      // the attempts are used up
	cvRecheck    = once("Recheck")
	cvBackToLink = once("Back_To_Link") // restored out of RUN: the link waits for RUN again
)

var (
	connEventValues = []ctlValue{
		cvConnect, cvReconnect, cvClose, cvCancel, cvStepOk, cvStepFail, cvStepLate, cvDrop,
		cvDropLate, cvTiStep, cvTiBackoff, cvTiCooldown, cvRuntime, cvSubs, cvRequest, cvStale,
		cvCounter,
	}
	connOutcomeValues = []ctlValue{
		cvCloseAsked, cvGo, cvFailFirst, cvFailQuiet, cvFailRetry, cvDropped, cvRestart, cvRedial,
		cvAbandoned, cvReady, cvGaveUp, cvRecheck, cvBackToLink, cvLinkUp,
	}
	connReceives = slices.Concat(connEventValues, connOutcomeValues)
)

// Facts of the machine, and of the event in hand (Ev_*). Pairs are complements,
// so input actions never depend on their order.
const (
	cvFirst        ctlValue = "First"     // Connect's own connection: it fails to its caller
	cvNotFirst     ctlValue = "Not_First" //
	cvAuto         ctlValue = "Auto_Reconnect"
	cvManual       ctlValue = "Manual_Reconnect"
	cvExhausted    ctlValue = "Attempts_Spent"
	cvAttemptsLeft ctlValue = "Attempts_Left"
	cvAgain        ctlValue = "Again" // an online change came during the check
	cvNotAgain     ctlValue = "Not_Again"
	cvTriesLeft    ctlValue = "Check_Tries_Left"
	cvTriesSpent   ctlValue = "Check_Tries_Spent"
	cvRtNotServing ctlValue = "Rt_NotServing"
	cvRtRun        ctlValue = "Rt_Run"

	cvEvNotRunning ctlValue = "Ev_NotRunning" // the step failed because the runtime is not in RUN
	cvEvRunning    ctlValue = "Ev_Running"    //
	cvEvRedialOk   ctlValue = "Ev_Redial_Left"
	cvEvNoRedial   ctlValue = "Ev_No_Redial" // no redial asked, or none left
	cvEvPeriodic   ctlValue = "Ev_Periodic"  // a timed look, not an online-change signal
	cvEvSignaled   ctlValue = "Ev_Signaled"  //
	cvEvLastWaiter ctlValue = "Ev_Last_Waiter"
	cvEvNotLast    ctlValue = "Ev_Not_Last_Waiter"
	cvEvSettled    ctlValue = "Ev_Subs_Settled" // subs converged or backing off
	cvEvPaused     ctlValue = "Ev_Subs_Paused"
	cvEvClosed     ctlValue = "Ev_Subs_Closed"
)

// connOp is work a conn state asks for; it reads the step's time and event.
type connOp struct {
	name string
	do   func(m *connMachine) []action
}

func (*connOp) isAction()        {}
func (o *connOp) String() string { return o.name }

func connDo(name string, do func(m *connMachine) []action) *connOp {
	return &connOp{name: name, do: do}
}

func connReply(err error) func(m *connMachine) []action {
	return func(m *connMachine) []action { return []action{actConnReply{ReqID: m.ev.ReqID, Err: err}} }
}

var (
	coInProgress  = connDo("reply: in progress", connReply(errConnectInProgress))
	coJoin        = connDo("reply: already reconnecting", connReply(nil))
	coRefuseDown  = connDo("refuse: not connected", connReply(newError(CodeSessionNotConnected, "", nil)))
	coRefuseClose = connDo("refuse: closed", connReply(errSessionClosed))
	coClosedYet   = connDo("reply: closed already", connReply(nil))
	coAddCloser   = connDo("record close", func(m *connMachine) []action {
		m.closers = append(m.closers, m.ev.ReqID)
		m.emit(cvCloseAsked)
		return nil
	})
	coCloseWait = connDo("wait for closed", func(m *connMachine) []action {
		m.closers = append(m.closers, m.ev.ReqID)
		return nil
	})
	coWait = connDo("wait for ready", func(m *connMachine) []action {
		m.waiters = append(m.waiters, m.ev.ReqID)
		m.emit(cvGo)
		return nil
	})
	coWaitRedial = connDo("wait for ready, reconnecting", func(m *connMachine) []action {
		m.waiters, m.redial = append(m.waiters, m.ev.ReqID), true
		m.emit(cvGo)
		return nil
	})
	coDropWaiter = connDo("drop waiter", func(m *connMachine) []action { return connDropWaiter(m, m.now, m.ev) })
	coAbandon    = connDo("drop last waiter, stop", func(m *connMachine) []action {
		m.emit(cvAbandoned)
		return append(connDropWaiter(m, m.now, m.ev), actSubsCmd{Ev: subsEvent{Kind: subsKindSuspend}})
	})
	coFail = connDo("record failure", func(m *connMachine) []action { return m.fail(true) })
	coDrop = connDo("record drop", func(m *connMachine) []action {
		m.emit(cvDropped)
		return m.drop(m.now, m.ev)
	})
	coRestart = connDo("reconnect now", func(m *connMachine) []action {
		m.waiters = append(m.waiters, m.ev.ReqID)
		out := m.drop(m.now, connEvent{Unserved: false})
		m.wait = 0
		m.emit(cvRestart)
		return out
	})
	coForward  = connDo("forward to subs", func(m *connMachine) []action { return m.forward(m.now, m.ev) })
	coRePoll   = connDo("poll the runtime again", func(m *connMachine) []action { return m.rePoll() })
	coSlowDone = connDo("restore slow: go on", func(m *connMachine) []action {
		m.emit(cvReady)
		return []action{actLog{
			Level: slog.LevelWarn, Code: CodeSessionRestoreSlow,
			Msg:   "subscriptions are still being restored; the session is ready and the rest follow",
			Attrs: []any{"budget", m.opts.restore},
		}}
	})
	coOweStale   = connDo("remember stale", func(m *connMachine) []action { return connRemember(m, m.now, m.ev) })
	coOweCounter = connDo("remember online change", func(m *connMachine) []action {
		m.counterOwed = true
		return nil
	})
	coStale = connDo("auto-reload", func(m *connMachine) []action {
		m.stale = true
		m.emit(cvRecheck)
		return nil
	})
	coCounter = connDo("online change", func(m *connMachine) []action {
		m.periodic, m.counted = m.ev.Periodic, !m.ev.Periodic
		m.emit(cvRecheck)
		return nil
	})
	coStaleAgain = connDo("one more round", func(m *connMachine) []action {
		m.again, m.stale = true, true
		return nil
	})
	coCounterAgain = connDo("one more round", func(m *connMachine) []action {
		m.again, m.periodic, m.counted = true, false, true
		return nil
	})
	coRecheckNow = connDo("re-check", func(m *connMachine) []action {
		m.again, m.tries = false, 0
		return []action{m.startCheck()}
	})
	coApply = connDo("apply check", func(m *connMachine) []action {
		m.emit(cvReady)
		return m.checkApplied(m.now, m.ev)
	})
	coCheckOutOfRun = connDo("check outside RUN: reload on RUN", func(m *connMachine) []action {
		m.checked = true
		m.emit(cvReady)
		return nil
	})
	coRetryCheck  = connDo("retry check 1, 2, 4 s", func(m *connMachine) []action { return m.retryCheck() })
	coCheckFailed = connDo("check and reload failed", func(m *connMachine) []action {
		m.checked = true
		m.emit(cvReady)
		return []action{actLog{
			Level: slog.LevelError, Code: CodeSymbolReloadFailed, Err: m.ev.Err,
			Msg: "the online-change check failed and so did the full reload; symbols stay as they were",
		}}
	})
	coCheckAgain = connDo("check again", func(m *connMachine) []action { return []action{m.startCheck()} })
	coGiveUp     = connDo("give up", func(m *connMachine) []action {
		m.emit(cvGaveUp)
		return m.giveUp(m.now, m.ev)
	})
	coCloseSlow = connDo("close: release cut short", func(m *connMachine) []action {
		m.emit(cvReady)
		return []action{actLog{
			Level: slog.LevelWarn, Code: CodeSessionCloseTimeout,
			Msg:   "close: releasing PLC resources took too long; closing without waiting",
			Attrs: []any{"budget", m.opts.closeBudget},
		}}
	})
)

// Entry and exit work.
var (
	coEnterDisconnected = connDo("tell disconnected", func(m *connMachine) []action {
		m.redial = false
		return append([]action{actCloseClient{First: m.first()}, actPublish{State: SessionStateDisconnected}, connSuspendSubs},
			m.replyAll(m.lastErr)...)
	})
	coEnterDialing = connDo("dial", func(m *connMachine) []action { return m.enterDialing(m.now) })
	coEnterRouting = connDo("ensure route", func(m *connMachine) []action {
		heal := m.heal
		m.heal = false
		r := actRoute{Gen: m.gen, Heal: heal, First: m.first(), Resume: routeResume{Phase: m.route.phase, Deadline: m.route.deadline}}
		return m.startStep(r, m.opts.step)
	})
	coEnterReloading = connDo("release owed, reload symbols", func(m *connMachine) []action {
		out := m.startStep(actReload{Gen: m.gen, First: m.first()}, m.opts.step)
		if m.first() {
			return out
		}
		return append(out, actSubsCmd{Ev: subsEvent{Kind: subsKindRelease}})
	})
	coExitStep    = connDo("stop step, cancel worker", func(m *connMachine) []action { return append(m.timers.stop(connTimerStep), actCancelWorker{}) })
	coEnterRedial = connDo("close socket, wait", func(m *connMachine) []action {
		return []action{m.connecting(), actCloseClient{}, m.timers.arm(connTimerBackoff, m.now.Add(m.wait))}
	})
	coStopBackoff  = connDo("stop backoff", func(m *connMachine) []action { return m.timers.stop(connTimerBackoff) })
	coStopStep     = connDo("stop step timer", func(m *connMachine) []action { return m.timers.stop(connTimerStep) })
	coEnterWaitRun = connDo("poll the runtime", func(m *connMachine) []action {
		return append([]action{m.connecting()}, m.rePoll()...)
	})
	coEnterRestoring = connDo("restore subscriptions", func(m *connMachine) []action {
		return []action{
			m.connecting(),
			actSubsCmd{Ev: subsEvent{Kind: subsKindRestore, Gen: m.gen}},
			m.timers.arm(connTimerStep, m.now.Add(m.opts.restore)),
		}
	})
	coEnterReady    = connDo("tell connected", func(m *connMachine) []action { return m.enterReady(m.now) })
	coEnterChecking = connDo("start check", func(m *connMachine) []action { return []action{m.startCheck()} })
	coExitChecking  = connDo("end check", func(m *connMachine) []action {
		m.tries, m.again, m.periodic, m.stale, m.counted = 0, false, false, false, false
		return append(m.timers.stop(connTimerStep), actCancelWorker{})
	})
	coEnterBackoff = connDo("close socket, back off", func(m *connMachine) []action {
		return []action{actCloseClient{}, connSuspendSubs, actPublish{State: SessionStateReconnecting}, m.timers.arm(connTimerBackoff, m.now.Add(m.wait))}
	})
	coEnterCooldown = connDo("close socket, cool down", func(m *connMachine) []action {
		return []action{actCloseClient{}, connSuspendSubs, actPublish{State: SessionStateReconnecting}, m.timers.arm(connTimerCooldown, m.now.Add(m.opts.cooldown))}
	})
	coStopCooldown = connDo("stop cooldown", func(m *connMachine) []action { return m.timers.stop(connTimerCooldown) })
	coEnterClosing = connDo("close subs", func(m *connMachine) []action {
		return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindClose}}, m.timers.arm(connTimerStep, m.now.Add(m.opts.closeBudget))}
	})
	coEnterClosed = connDo("answer everyone", func(m *connMachine) []action { return m.enterClosed(m.now) })
)

// connSuspendSubs: every way off a connection suspends subs, a step failure
// in Restoring too; a repeat is ignored.
var connSuspendSubs = actSubsCmd{Ev: subsEvent{Kind: subsKindSuspend}}

// Rows several states share.
var (
	connLate      = []ctlValue{cvStepLate, cvDropLate}
	connNoWork    = []ctlValue{cvStepOk, cvStepFail, cvStepLate, cvDrop, cvDropLate}
	connTimers    = []ctlValue{cvTiStep, cvTiBackoff, cvTiCooldown}
	connQuiet     = []ctlValue{cvRuntime, cvSubs, cvStale, cvCounter}
	connCloseRow  = inputAction{when(cvClose), do(coAddCloser)}
	connBusyCalls = []inputAction{
		{when(cvConnect), do(coInProgress)},
		{when(cvReconnect), do(coJoin)},
		{when(cvRequest), do(coRefuseDown)},
		connCloseRow,
		{when(cvCancel, cvEvLastWaiter), do(coAbandon)},
		{when(cvCancel, cvEvNotLast), do(coDropWaiter)},
	}
	// connFailed is where a failure leads: Connect's own connection fails to
	// its caller, three unserved attempts go quiet, the rest retry.
	connFailed = []transition[connState]{
		{when(cvCloseAsked), connClosing},
		{when(cvAbandoned), connDisconnected},
		{when(cvFailFirst), connDisconnected},
		{when(cvFailQuiet), connCooldown},
		{when(cvFailRetry), connBackoff},
	}
	connOutcomes = connOutcomeValues // an outcome no transition took is spent
)

// connRetrying is Backoff and Cooldown: no worker, one timer.
func connRetrying(entry *connOp, exit *connOp, calls []inputAction, next ...transition[connState]) ctlState[connState] {
	return ctlState[connState]{
		Entry: do(entry),
		Exit:  do(exit),
		Input: slices.Concat(calls, []inputAction{
			{when(cvRequest), do(coRefuseDown)},
			connCloseRow,
			{when(cvCancel, cvEvLastWaiter), do(coAbandon)},
			{when(cvCancel, cvEvNotLast), do(coDropWaiter)},
		}),
		Next: slices.Concat([]transition[connState]{
			{when(cvCloseAsked), connClosing},
			{when(cvAbandoned), connDisconnected},
		}, next),
		Ignore: slices.Concat(connNoWork, connTimers, connQuiet, connOutcomes),
	}
}

// connConnected is Ready and Checking.
func connConnected(self connState) ctlState[connState] {
	st := ctlState[connState]{
		Input: []inputAction{
			{when(cvConnect), do(coInProgress)},
			{when(cvReconnect), do(coRestart)},
			{when(cvDrop), do(coDrop)},
			{when(cvRequest), do(coForward)},
			{when(cvStale), do(coStale)},
			{when(cvCounter), do(coCounter)},
			connCloseRow,
			{when(cvCancel), do(coDropWaiter)},
		},
		Next: []transition[connState]{
			{when(cvCloseAsked), connClosing},
			{when(cvRestart), connBackoff},
			{when(cvDropped, cvAuto), connBackoff},
			{when(cvDropped), connDisconnected},
			{when(cvRecheck), connChecking},
		},
		Ignore: slices.Concat(connNoWork, connTimers, []ctlValue{cvRuntime, cvSubs}, connOutcomes),
	}
	if self == connReady {
		st.Entry = do(coEnterReady)
		return st
	}
	st.Entry, st.Exit = do(coEnterChecking), do(coExitChecking)
	st.Ignore = append(st.Ignore, cvCounter) // a timed look while a check runs
	st.Input[4] = inputAction{when(cvStale), do(coStaleAgain)}
	st.Input[5] = inputAction{when(cvCounter, cvEvSignaled), do(coCounterAgain)} // a timed look waits
	st.Input = append(st.Input,
		inputAction{when(cvStepOk, cvAgain), do(coRecheckNow)},
		inputAction{when(cvStepOk, cvNotAgain), do(coApply)},
		inputAction{when(cvStepFail, cvEvNotRunning), do(coCheckOutOfRun)},
		inputAction{when(cvStepFail, cvEvRunning, cvTriesLeft), do(coRetryCheck)},
		inputAction{when(cvStepFail, cvEvRunning, cvTriesSpent), do(coCheckFailed)},
		inputAction{when(cvTiStep), do(coCheckAgain)})
	st.Next = []transition[connState]{
		{when(cvCloseAsked), connClosing},
		{when(cvRestart), connBackoff},
		{when(cvDropped, cvAuto), connBackoff},
		{when(cvDropped), connDisconnected},
		{when(cvReady), connReady},
	}
	return st
}

// connTable is the conn machine. Transitions are in priority order.
var connTable = ctlTable[connState]{
	connDisconnected: {
		Entry: do(coEnterDisconnected),
		Input: []inputAction{
			{when(cvConnect), do(coWait)},
			{when(cvReconnect), do(coWaitRedial)},
			{when(cvRequest), do(coRefuseDown)},
			connCloseRow,
			{when(cvCancel), do(coDropWaiter)},
		},
		Next: []transition[connState]{
			{when(cvCloseAsked), connClosed},
			{when(cvGo), connConnecting},
		},
		Ignore: slices.Concat(connNoWork, connTimers, connQuiet, connOutcomes),
	},
	// Connecting runs the link; how a failure ends is the session's to decide.
	connConnecting: {
		Entry:  do(coLinkGo),
		Exit:   do(coLinkStop),
		Input:  connBusyCalls,
		Next:   slices.Concat(connFailed, []transition[connState]{{when(cvLinkUp), connRestoring}}),
		Ignore: slices.Concat(connNoWork, connTimers, connQuiet, connOutcomes),
	},
	connRestoring: {
		Entry: do(coEnterRestoring),
		Exit:  do(coStopStep),
		Input: slices.Concat(connBusyCalls, []inputAction{
			{when(cvDrop), do(coFail)},
			{when(cvTiStep), do(coSlowDone)},
			{when(cvStale), do(coOweStale)},
			{when(cvCounter, cvEvSignaled), do(coOweCounter)}, // a timed look is dropped
			{when(cvSubs, cvEvPaused, cvNotFirst), do(coWaitRun)},
		}),
		Next: slices.Concat(connFailed, []transition[connState]{
			{when(cvReady), connReady},
			{when(cvSubs, cvEvSettled), connReady},
			{when(cvSubs, cvEvPaused, cvFirst), connReady},
			{when(cvBackToLink), connConnecting},
		}),
		Ignore: slices.Concat(connLate, []ctlValue{cvStepOk, cvStepFail, cvTiBackoff, cvTiCooldown},
			[]ctlValue{cvRuntime, cvSubs, cvCounter}, connOutcomes),
	},
	connReady:    connConnected(connReady),
	connChecking: connConnected(connChecking),
	connBackoff: connRetrying(coEnterBackoff, coStopBackoff,
		[]inputAction{
			{when(cvConnect), do(coWait)},
			{when(cvReconnect), do(coWait)},
			{when(cvTiBackoff, cvExhausted), do(coGiveUp)},
		},
		transition[connState]{When: when(cvGaveUp), To: connClosing},
		transition[connState]{When: either(when(cvGo), when(cvTiBackoff, cvAttemptsLeft)), To: connConnecting}),
	connCooldown: connRetrying(coEnterCooldown, coStopCooldown,
		[]inputAction{{when(cvConnect), do(coWait)}, {when(cvReconnect), do(coWait)}},
		transition[connState]{When: either(when(cvGo), when(cvTiCooldown)), To: connConnecting}),
	connClosing: {
		Entry: do(coEnterClosing),
		Exit:  do(coStopStep),
		Input: []inputAction{
			{either(when(cvConnect), when(cvReconnect), when(cvRequest)), do(coRefuseClose)},
			{when(cvClose), do(coCloseWait)},
			{when(cvTiStep), do(coCloseSlow)},
			{when(cvCancel), do(coDropWaiter)},
		},
		Next: []transition[connState]{
			{when(cvReady), connClosed},
			{when(cvSubs, cvEvClosed), connClosed},
		},
		Ignore: slices.Concat(connNoWork, []ctlValue{cvTiBackoff, cvTiCooldown}, connQuiet, connOutcomes),
	},
	connClosed: {
		Entry: do(coEnterClosed),
		Input: []inputAction{
			{either(when(cvConnect), when(cvReconnect), when(cvRequest)), do(coRefuseClose)},
			{when(cvClose), do(coClosedYet)},
			{when(cvCancel), do(coDropWaiter)},
		},
		Ignore: slices.Concat(connNoWork, connTimers, connQuiet, connOutcomes),
	},
}

var connKindValue = map[int]ctlValue{
	connKindConnect: cvConnect, connKindReconnect: cvReconnect, connKindStepOK: cvStepOk,
	connKindStepFail: cvStepFail, connKindTransportError: cvDrop, connKindStep: cvTiStep,
	connKindBackoff: cvTiBackoff, connKindCooldown: cvTiCooldown, connKindRuntime: cvRuntime,
	connKindSubs: cvSubs, connKindRequest: cvRequest, connKindStale: cvStale,
	connKindCounter: cvCounter, connKindClose: cvClose, connKindCancel: cvCancel,
}

func (m *connMachine) connValue(ev connEvent) ctlValue {
	v, ok := connKindValue[ev.Kind]
	switch {
	case !ok:
		return cvUnknown
	case (v == cvStepOk || v == cvStepFail) && !m.current(ev):
		return cvStepLate
	case v == cvDrop && !m.current(ev):
		return cvDropLate
	default:
		return v
	}
}

// handle takes one event: a timer fire that raced a re-arm or a stop is stale.
func (m *connMachine) handle(now time.Time, ev connEvent) []action {
	var timer timerKind
	switch ev.Kind {
	case connKindStep:
		timer = connTimerStep
	case connKindBackoff:
		timer = connTimerBackoff
	case connKindCooldown:
		timer = connTimerCooldown
	default:
	}
	if timer != 0 && !m.timers.fire(timer, now) {
		return nil
	}
	if ev.Kind == connKindRuntime {
		m.rt = ev.Runtime
	}
	if ev.Kind == connKindStepFail && ev.Redial != nil && !m.mayRedial(now, ev.Redial) {
		ev.Err = newError(CodeRouteActivationFailed, "", fmt.Errorf("redial budget spent and the transport is gone: %w", ev.Redial.Err))
		ev.Redial = nil
	}
	m.now, m.ev, m.out = now, ev, nil
	if m.forLink(ev) {
		m.linkCmd(m.linkValue(ev))
		if ev.Kind != connKindRuntime {
			return m.settleSession()
		}
	}
	m.in[m.connValue(ev)] = true
	return m.settleSession()
}

// forLink reports whether ev is the link's: a step result, drop or timer of
// the connection it works on, or the runtime state it may wait for.
func (m *connMachine) forLink(ev connEvent) bool {
	if m.ctl.State != connConnecting || !m.link.State.busy() || m.linkValue(ev) == cvUnknown {
		return false
	}
	switch ev.Kind {
	case connKindStepOK, connKindStepFail, connKindTransportError:
		return m.current(ev) // a late one is the session's to drop
	default:
		return true
	}
}

func (m *connMachine) settleSession() []action {
	m.refresh()
	if err := m.ctl.Settle(m.in, m.run); err != nil {
		m.out = append(m.out, actLogUnexpected{Reason: err.Error()})
	}
	return m.out
}

func (m *connMachine) state() connState { return m.ctl.State }

func (m *connMachine) unexpected(st connState, v ctlValue) {
	m.out = append(m.out, actLogUnexpected{Reason: fmt.Sprintf("conn: %v got %v", st, v)})
}

func (m *connMachine) emit(v ctlValue) { m.in[v] = true }

// pair sets a fact and its complement, for the session and the link.
func (m *connMachine) pair(yes ctlValue, no ctlValue, holds bool) {
	m.in[yes], m.in[no] = holds, !holds
	m.lin[yes], m.lin[no] = holds, !holds
}

func (m *connMachine) refresh() {
	ev := m.ev
	m.pair(cvFirst, cvNotFirst, m.first())
	m.pair(cvAuto, cvManual, m.opts.autoReconnect)
	m.pair(cvExhausted, cvAttemptsLeft, m.exhausted())
	m.pair(cvAgain, cvNotAgain, m.again)
	m.pair(cvTriesLeft, cvTriesSpent, m.tries <= connCheckRetries)
	m.in[cvRtNotServing], m.in[cvRtRun] = m.rt == rtNotServing, m.rt == rtRun
	m.lin[cvRtNotServing], m.lin[cvRtRun] = m.rt == rtNotServing, m.rt == rtRun
	m.pair(cvEvNotRunning, cvEvRunning, ev.NotRunning)
	m.pair(cvEvRedialOk, cvEvNoRedial, ev.Redial != nil)
	m.pair(cvEvPeriodic, cvEvSignaled, ev.Periodic)
	last := (!m.opts.autoReconnect || m.first()) && len(m.waiters) == 1 && m.waiters[0] == ev.ReqID
	m.pair(cvEvLastWaiter, cvEvNotLast, last)
	m.in[cvEvSettled] = ev.Subs == subsConverged || ev.Subs == subsBackingOff
	m.in[cvEvPaused], m.in[cvEvClosed] = ev.Subs == subsPaused, ev.Subs == subsClosed
}

func (m *connMachine) run(acts []action) {
	for _, a := range acts {
		o, ok := a.(*connOp)
		if !ok {
			m.out = append(m.out, a)
			continue
		}
		m.out = append(m.out, o.do(m)...)
	}
	m.refresh()
}

// fail records a failed, timed-out or dropped step and says where it leads.
// counted false: the next dial is not an attempt (R-RECON-004).
func (m *connMachine) fail(counted bool) []action {
	ev := m.ev
	m.lastErr = ev.Err
	if m.lastErr == nil {
		m.lastErr = newError(CodeSessionReconnectFailed, "", errStepBudget)
	}
	if !counted {
		m.noCount = true
	}
	switch {
	case m.first():
		m.emit(cvFailFirst)
		return nil
	case ev.Unserved && m.unserved+1 >= unservedAttemptsBeforeCooldown:
		m.emit(cvFailQuiet)
		m.unserved, m.heal = 0, true
		return []action{actLog{
			Level: slog.LevelError, Code: CodeRouteSilent, Err: ev.Err,
			Msg:   "PLC accepted the connection but answered nothing; backing off completely before trying again",
			Attrs: []any{"unservedAttempts", unservedAttemptsBeforeCooldown, "cooldown", m.opts.cooldown},
		}}
	default:
		m.emit(cvFailRetry)
		if ev.Unserved {
			m.unserved++
		} else {
			m.unserved = 0
		}
		m.wait = m.opts.backoffFor(max(m.attempts, 1))
		return []action{actLog{
			Level: slog.LevelWarn, Code: CodeSessionReconnectFailed, Err: ev.Err,
			Msg: "reconnect step failed, retrying", Attrs: []any{"attempt", m.attempts, "servedNothing", ev.Unserved},
		}}
	}
}

func (m *connMachine) startStep(start action, budget time.Duration) []action {
	return []action{m.connecting(), start, m.timers.arm(connTimerStep, m.now.Add(budget))}
}

func (m *connMachine) rePoll() []action {
	return []action{actRuntimeCmd{Ev: rtEvent{Kind: rtKindPollNow}}, m.timers.arm(connTimerStep, m.now.Add(m.opts.waitRun))}
}

func (m *connMachine) retryCheck() []action {
	m.tries++
	wait := time.Second << (m.tries - 1)
	if m.tries > connCheckRetries {
		wait = 0
	}
	return []action{m.timers.arm(connTimerStep, m.now.Add(wait))}
}
