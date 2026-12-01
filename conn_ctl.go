package ads

import (
	"context"
	"errors"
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
			Attrs: []any{"attempt", m.attempts, "servedNothing", ev.Unserved},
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

// The conn machine owns the connection: dial, route, reload, wait for RUN,
// restore, and the way back after a drop.

type connState int

const (
	connDisconnected connState = iota + 1
	connRestoring
	connReady
	connChecking
	connBackoff
	connCooldown
	connClosing
	connClosed
	connConnecting // the link runs
)

func (s connState) String() string {
	switch s {
	case connDisconnected:
		return "Disconnected"
	case connRestoring:
		return "Restoring"
	case connReady:
		return "Ready"
	case connChecking:
		return "Checking"
	case connBackoff:
		return "Backoff"
	case connCooldown:
		return "Cooldown"
	case connClosing:
		return "Closing"
	case connClosed:
		return "Closed"
	case connConnecting:
		return "Connecting"
	default:
		return "?"
	}
}

const (
	connKindConnect = iota
	connKindReconnect
	connKindStepOK
	connKindStepFail
	connKindTransportError
	connKindStep // the busy state's budget, or Checking's retry
	connKindBackoff
	connKindCooldown
	connKindRuntime
	connKindSubs
	connKindRequest
	connKindStale
	connKindCounter
	connKindClose
	connKindCancel
)

const (
	connTimerStep timerKind = iota + 1
	connTimerBackoff
	connTimerCooldown
)

// connCheckRetries is how often a failed online-change check is retried, after
// 1, 2 and 4 s, before everything is reloaded (R-CACHE-010).
const connCheckRetries = 3

// checkMode is what one check looks at.
type checkMode int

const (
	checkSignalled checkMode = iota + 1 // the online-change counter moved
	checkPeriodic                       // a PLC without the counter, looked at on a timer
	checkStale                          // an auto-reload: a request found the cache stale
	checkFull                           // the checks kept failing: reload everything
)

// connOpts are the settings the machine reads; the shell fills them once.
type connOpts struct {
	autoReconnect bool
	maxAttempts   int // 0: no limit
	backoff       BackoffConfig
	cooldown      time.Duration // the quiet period after unserved attempts
	step          time.Duration // budget of Dialing, Routing, Reloading and a check
	restore       time.Duration // budget of Restoring
	waitRun       time.Duration // re-poll while waiting for RUN
	closeBudget   time.Duration // budget of Closing (R-SES-023)
	activation    time.Duration // how long a registered route may take to be served
}

// connEvent is one input of the conn machine. Gen ties a worker's result or a
// transport error to the connection it is about.
type connEvent struct {
	Kind       int
	Gen        uint64
	ReqID      uint64
	Err        error
	Unserved   bool    // step fail, transport error: the socket carried no frame
	NotRunning bool    // reload fail: the runtime is out of RUN
	Runtime    rtState // runtime
	Subs       subsState
	Periodic   bool // counter: a timed look, not an online-change signal
	Request    subsEvent
	Redial     *routeRedial // step fail: a route step asks for a fresh connection
}

// connMachine is the extended state of the conn table.
type connMachine struct {
	timers       fsmTimers
	opts         connOpts
	gen          uint64
	attempts     int  // dials since the last Ready
	noCount      bool // the next dial is a deferral, not an attempt (R-RECON-004)
	unserved     int  // attempts in a row the PLC accepted and served nothing
	flap         int
	readyAt      time.Time // the last entry into Ready
	everReady    bool
	heal         bool // the next route may register again after a cooldown
	wait         time.Duration
	rt           rtState
	staleOwed    bool     // a stale report came during Restoring
	counterOwed  bool     // an online change came during Restoring
	tries        int      // failed checks in a row
	again        bool     // an online change came during the check in flight
	periodic     bool     // the check in flight is a timed look
	stale        bool     // the check in flight is an auto-reload
	counted      bool     // the counter moved for the check in flight
	checked      bool     // Ready is entered from a check: same connection
	waiters      []uint64 // Connect and Reconnect calls awaiting Ready or an end
	closers      []uint64 // Close calls awaiting Closed
	lastErr      error
	gaveUp       *Error // set when the attempts ran out
	redial       bool   // a Reconnect asked for this dial: a failure retries
	tookAttempts int    // dials the last way to Ready took
	route        routeWindow
	redialing    bool // the next dial is a route step's redial, not an attempt

	ctl     ctlMachine[connState] // the table and where it stands
	in      ctlInputs
	link    ctlMachine[lnState] // the part that makes one connection usable
	lin     ctlInputs
	waitRun bool      // the link goes back to waiting for RUN, not to a new dial
	now     time.Time // the step in progress, for the ops
	ev      connEvent
	out     []action
}

func newConnMachine(opts connOpts) *connMachine {
	m := &connMachine{timers: fsmTimers{}, opts: opts, rt: rtUnknown, in: ctlInputs{}, lin: ctlInputs{}}
	m.ctl = ctlMachine[connState]{Name: "conn", State: connDisconnected, Table: connTable.engine(), Unexpected: m.unexpected}
	m.link = ctlMachine[lnState]{Name: "link", State: lnIdle, Table: linkTable.engine(), Unexpected: m.linkUnexpected}
	return m
}

// Actions the conn machine asks the shell for.
type (
	// actDial, actRoute and actReload start the worker of that step on Gen.
	// First marks Connect's own connection, which has steps of its own.
	actDial struct {
		Gen    uint64
		First  bool
		Redial bool // a route step's fresh connection: the socket only
	}
	actRoute struct {
		Gen    uint64
		Heal   bool // registering again is allowed: a cooldown just ended
		First  bool
		Resume routeResume
	}
	actReload struct {
		Gen   uint64
		First bool
	}
	// actCheck starts the online-change check.
	actCheck struct {
		Gen  uint64
		Mode checkMode
	}
	// actCheckApplied reports a check that ran to its end.
	actCheckApplied struct{ Counted, Stale bool }
	// actCloseClient closes the transport of the current connection; First:
	// Connect failed, so the inbound listener it bound goes too.
	actCloseClient struct{ First bool }
	// actRuntimeCmd and actSubsCmd hand an event to that machine.
	actRuntimeCmd struct{ Ev rtEvent }
	actSubsCmd    struct{ Ev subsEvent }
	// actConnReply answers a Connect, Reconnect, Close or refused request.
	actConnReply struct {
		ReqID uint64
		Err   error
	}
	// actPublish sets the public session state.
	actPublish struct{ State SessionState }
	// actPost queues an event for conn itself, after this step.
	actPost struct{ Ev connEvent }
)

func (actDial) isAction()         {}
func (actRoute) isAction()        {}
func (actReload) isAction()       {}
func (actCheck) isAction()        {}
func (actCheckApplied) isAction() {}
func (actCloseClient) isAction()  {}
func (actRuntimeCmd) isAction()   {}
func (actSubsCmd) isAction()      {}
func (actConnReply) isAction()    {}
func (actPublish) isAction()      {}
func (actPost) isAction()         {}

// backoffFor is the wait before attempt n of the tiers (1-indexed).
func (o connOpts) backoffFor(n int) time.Duration {
	cfg := o.backoff
	switch {
	case n <= cfg.InitialAttempts:
		return cfg.InitialInterval
	case n <= cfg.InitialAttempts+cfg.MidAttempts:
		return cfg.MidInterval
	case n <= cfg.InitialAttempts+cfg.MidAttempts+cfg.SlowAttempts:
		return cfg.SlowInterval
	default:
		return cfg.MaxInterval
	}
}

func (m *connMachine) current(ev connEvent) bool { return ev.Gen == m.gen }

// first reports whether this is Connect's connection: never ready, and no
// Reconnect asked for it. It succeeds out of RUN and fails on its first error.
func (m *connMachine) first() bool { return !m.everReady && !m.redial }

// connecting is the public state of a busy step: the first connection or a
// way back.
func (m *connMachine) connecting() actPublish {
	if m.everReady {
		return actPublish{State: SessionStateReconnecting}
	}
	return actPublish{State: SessionStateConnecting}
}

func (m *connMachine) replyAll(err error) []action {
	out := make([]action, 0, len(m.waiters))
	for _, id := range m.waiters {
		out = append(out, actConnReply{ReqID: id, Err: err})
	}
	m.waiters = nil
	return out
}

func (m *connMachine) exhausted() bool {
	return m.opts.maxAttempts > 0 && m.attempts >= m.opts.maxAttempts
}

func connDropWaiter(m *connMachine, _ time.Time, ev connEvent) []action {
	m.waiters = slices.DeleteFunc(m.waiters, func(id uint64) bool { return id == ev.ReqID })
	return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindCancel, ReqID: ev.ReqID}}}
}

func (m *connMachine) enterDialing(now time.Time) []action {
	redial := m.redialing
	m.redialing = false
	if !redial {
		if !m.noCount {
			m.attempts++
		}
		m.route = routeWindow{}
	}
	m.noCount = false
	m.gen++
	return []action{m.connecting(), actDial{Gen: m.gen, First: m.first(), Redial: redial}, m.timers.arm(connTimerStep, now.Add(m.opts.step))}
}

// mayRedial reports whether the route window r belongs to has a redial left.
func (m *connMachine) mayRedial(now time.Time, r *routeRedial) bool {
	if r.Free {
		return true
	}
	w := m.route
	if w.phase != r.Phase {
		return now.Before(r.Since.Add(routeWindowBudget(r.Phase, m.opts.activation)))
	}
	return now.Before(w.deadline) && (r.Phase == routePhaseProbe || w.redials < maxRouteActivationRedials)
}

func (m *connMachine) takeRedial(r *routeRedial) {
	m.redialing = true
	if r.Free || m.route.phase != r.Phase {
		m.route = routeWindow{phase: r.Phase, deadline: r.Since.Add(routeWindowBudget(r.Phase, m.opts.activation))}
	}
	if r.Free {
		m.wait = 0
		return
	}
	m.wait = redialWait(r.Phase, m.route.redials)
	m.route.redials++
}

// drop takes a lost connection out of the connected states: subs suspends, the
// caller hears of it, and the flap count decides the first wait.
func (m *connMachine) drop(now time.Time, ev connEvent) []action {
	m.flap = nextFlapCount(m.flap, m.readyAt, now, ev.Unserved)
	m.attempts, m.unserved, m.lastErr = 0, 0, ev.Err
	m.wait = 0
	out := []action{
		actSubsCmd{Ev: subsEvent{Kind: subsKindSuspend}},
		actEmit{Event: Event{Kind: EventReconnecting, Err: asError(ev.Err, CodeSessionDisconnected)}},
	}
	if m.flap > 0 {
		m.wait = m.opts.backoffFor(m.flap)
		out = append(out, actLog{
			Level: slog.LevelWarn, Code: CodeSessionFlapping, Attrs: []any{"flapCount", m.flap, "delay", m.wait, "lastConnectedAgo", now.Sub(m.readyAt), "lastDropServedNothing", ev.Unserved},
		})
	}
	return out
}

// asError wraps err with code unless it already is an *Error.
func asError(err error, code Code) *Error {
	var e *Error
	if errors.As(err, &e) {
		return e
	}
	return newError(code, "", err)
}

func (m *connMachine) forward(_ time.Time, ev connEvent) []action {
	return []action{actSubsCmd{Ev: ev.Request}}
}

func (m *connMachine) startCheck() action {
	switch {
	case m.tries > connCheckRetries:
		return actCheck{Gen: m.gen, Mode: checkFull}
	case m.stale:
		return actCheck{Gen: m.gen, Mode: checkStale}
	case m.periodic:
		return actCheck{Gen: m.gen, Mode: checkPeriodic}
	default:
		return actCheck{Gen: m.gen, Mode: checkSignalled}
	}
}

func (m *connMachine) checkApplied(_ time.Time, _ connEvent) []action {
	m.checked = true
	return []action{actCheckApplied{Counted: m.counted, Stale: m.stale}}
}

func (m *connMachine) enterReady(now time.Time) []action {
	if m.checked {
		m.checked = false
		return m.owedChecks()
	}
	out := []action{actPublish{State: SessionStateConnected}}
	if m.everReady {
		out = append(out, actEmit{Event: Event{Kind: EventReconnected}})
	}
	m.everReady, m.readyAt, m.redial = true, now, false
	m.tookAttempts = m.attempts
	m.attempts, m.unserved, m.lastErr = 0, 0, nil
	out = append(out, m.replyAll(nil)...)
	return append(out, m.owedChecks()...)
}

// owedChecks starts the checks remembered while Ready could not run them.
func (m *connMachine) owedChecks() []action {
	var out []action
	if m.counterOwed {
		m.counterOwed = false
		out = append(out, actPost{Ev: connEvent{Kind: connKindCounter}})
	}
	if m.staleOwed {
		m.staleOwed = false
		out = append(out, actPost{Ev: connEvent{Kind: connKindStale}})
	}
	return out
}

func (m *connMachine) enterClosed(_ time.Time) []action {
	err := errSessionClosed
	if m.gaveUp != nil {
		err = m.gaveUp
	}
	out := make([]action, 0, 3+len(m.waiters)+len(m.closers))
	out = append(out, actCloseClient{}, actRuntimeCmd{Ev: rtEvent{Kind: rtKindStop}}, actPublish{State: SessionStateClosed})
	out = append(out, m.replyAll(err)...)
	for _, id := range m.closers {
		out = append(out, actConnReply{ReqID: id})
	}
	m.closers = nil
	return out
}

func connRemember(m *connMachine, _ time.Time, _ connEvent) []action {
	m.staleOwed = true
	return nil
}

// giveUp ends reconnecting: the attempts are used up, and Close's release runs.
func (m *connMachine) giveUp(_ time.Time, _ connEvent) []action {
	m.gaveUp = newError(CodeSessionReconnectExhausted, "Reconnect", m.lastErr)
	return []action{
		actLog{
			Level: slog.LevelError, Code: CodeSessionReconnectExhausted, Err: m.lastErr,
			Attrs: []any{"maxAttempts", m.opts.maxAttempts},
		},
		actEmit{Event: Event{Kind: EventReconnectGaveUp, Err: m.gaveUp}},
	}
}

// connSteps are the slow steps the conn table asks for; each runs on a worker
// and must return once ctx is done.
type connSteps interface {
	dial(ctx context.Context, gen uint64, first bool, redial bool) error
	route(ctx context.Context, heal bool, first bool, resume routeResume) error
	reload(ctx context.Context, first bool) error
	check(ctx context.Context, mode checkMode, snap *staleSnapshot) error
	closeClient(first bool)
	servedNone() bool // the current connection carried no frame
}

// initConn puts the session's connection on the conn table.
func (sh *shell) initConn(opts connOpts, steps connSteps) {
	sh.conn = newConnMachine(opts)
	sh.connTimers = map[timerKind]*time.Timer{}
	sh.connReplies = map[uint64]chan error{}
	sh.steps = steps
}

func (sh *shell) handleConn(msg shellMsg) {
	ev := *msg.conn
	if sh.conn == nil {
		if msg.connReply != nil {
			msg.connReply <- newError(CodeSessionNotConnected, "", nil)
		}
		return
	}
	if msg.connReply != nil {
		sh.connReplies[ev.ReqID] = msg.connReply
	}
	sh.stepConn(ev)
}

func (sh *shell) stepConn(ev connEvent) {
	was := sh.conn.state()
	for _, a := range sh.conn.handle(time.Now(), ev) {
		sh.runConn(a)
	}
	// Reads wait for a check until it ends or the table drops it: a reconnect
	// reloads everything anyway.
	left := was == connChecking && sh.conn.state() != connChecking
	if (left || ev.Kind == connKindCounter && sh.conn.state() != connChecking) && !sh.conn.counterOwed {
		sh.sess.endOnlineChangeCheck()
	}
	if (left || ev.Kind == connKindStale && sh.conn.state() != connChecking) && !sh.conn.staleOwed {
		sh.staleSnap = nil
		sh.sess.reloadInProgress.Store(false)
	}
}

func (sh *shell) runConn(a action) {
	sess := sh.sess
	switch a := a.(type) {
	case actSetTimer:
		kind := a.Kind
		sh.arm(sh.connTimers, a, func() { sh.connTimerFired(kind) })
	case actStopTimer:
		disarm(sh.connTimers, a.Kind)
	case actCancelWorker:
		sh.stopConnWorker()
	case actDial:
		sh.connDialed, sh.connFirst = true, a.First
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			return sh.stepResult(sh.steps.dial(ctx, a.Gen, a.First, a.Redial), false)
		})
	case actRoute:
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			return sh.stepResult(sh.steps.route(ctx, a.Heal, a.First, a.Resume), true)
		})
	case actReload:
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			ev := sh.stepResult(sh.steps.reload(ctx, a.First), true)
			// Waiting for RUN needs the runtime poll; without it a retry finds out.
			ev.NotRunning = errors.Is(ev.Err, CodeRuntimeNotRunning) && !sess.stateWatchDisabled
			return ev
		})
	case actCheck:
		if a.Mode == checkStale && sh.staleSnap == nil {
			sh.staleSnap = sess.newStaleSnapshot(sh.requestedNames()) // kept for retries until the check ends
		}
		snap := sh.staleSnap
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			ev := sh.stepResult(sh.steps.check(ctx, a.Mode, snap), true)
			ev.NotRunning = errors.Is(ev.Err, errReloadParked)
			return ev
		})
	case actCheckApplied:
		sess.onlineChangeApplied(a.Counted)
		if a.Stale {
			logCode(context.Background(), sess.logger, slog.LevelInfo, CodeSymbolReloadDone, nil)
			sess.tellReconnect()
		}
	case actCloseClient:
		if a.First {
			sess.lifecycle.toldDrop.Store(false) // a failed Connect reports no drop again
		}
		sh.closeConn(a.First)
	case actRuntimeCmd:
		sh.rtLater = append(sh.rtLater, a.Ev)
	case actSubsCmd:
		ev := a.Ev
		if ev.Kind == subsKindRestore {
			ev.Gen = sess.subsGen.Add(1) // subs numbers its connections itself
		}
		sh.later = append(sh.later, ev)
	case actPost:
		sh.connLater = append(sh.connLater, a.Ev)
	case actConnReply:
		ch := sh.connReplies[a.ReqID]
		if ch == nil {
			return
		}
		delete(sh.connReplies, a.ReqID)
		// After a teardown, so a failed Connect leaves nothing bound behind it.
		if td := sh.teardown; td != nil {
			sh.lateReplies.Add(1)
			go func() { defer sh.lateReplies.Done(); <-td; ch <- a.Err }()
			return
		}
		ch <- a.Err
	case actPublish:
		sess.lifecycle.state.set(a.State)
		sh.connPublished(a.State)
	case actLog:
		level := a.Level
		if a.Code == CodeSessionReconnectFailed {
			level = sh.reconnectLog.level(time.Now()) // Warn, then Error while it lasts
		}
		logCode(context.Background(), sess.logger, level, a.Code, a.Err, a.Attrs...)
	case actEmit:
		sh.connEmitted(a.Event)
		sess.emit(a.Event)
	case actLogUnexpected:
		sess.logger.Debug("state table: unexpected event", "reason", a.Reason)
	default:
		sess.logger.Debug("state table: unknown action", "action", a)
	}
}

// connEmitted fires the legacy callbacks, which predate the events.
func (sh *shell) connEmitted(ev Event) {
	sess := sh.sess
	switch ev.Kind {
	case EventReconnecting:
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSessionDisconnected, ev.Err, "autoReconnect", sh.conn.opts.autoReconnect)
		if !sess.lifecycle.toldDrop.Swap(false) {
			sess.tellDisconnect()
		}
	case EventReconnected:
		sess.tellReconnect()
	default:
	}
}

// stepResult turns a step's error into its event; the gen is set by connWork.
// served: the step ran on an open connection, whose silence counts.
func (sh *shell) stepResult(err error, served bool) connEvent {
	if err == nil {
		return connEvent{Kind: connKindStepOK}
	}
	ev := connEvent{Kind: connKindStepFail, Err: err, Unserved: isUnservedError(err) || (served && sh.steps.servedNone())}
	if r, ok := asRouteRedial(err); ok {
		ev.Redial, ev.Unserved = r, false // a redial is the route step's own business
	}
	return ev
}

// closeConn tears the connection down off the shell: the teardown waits for
// workers that may post to it. The next step waits for the teardown.
func (sh *shell) closeConn(first bool) {
	sess := sh.sess
	if sh.conn.state() == connClosed {
		if gaveUp := sh.conn.gaveUp; gaveUp != nil {
			_ = sess.giveUpReconnecting(gaveUp) // before the callers hear of it
		}
		return // Close shuts the transport down itself
	}
	prev, done := sh.teardown, make(chan struct{})
	sh.teardown = done
	go func() {
		defer close(done)
		if prev != nil {
			<-prev
		}
		sh.steps.closeClient(first)
	}()
}

// connPublished keeps reconnectDone open while the session reconnects, and
// finishes a connection the table dialed itself.
func (sh *shell) connPublished(state SessionState) {
	sess := sh.sess
	l := sess.lifecycle
	switch {
	case state == SessionStateReconnecting && sh.reconnectDone == nil:
		sh.reconnectDone = make(chan struct{})
	case state != SessionStateReconnecting && sh.reconnectDone != nil:
		close(sh.reconnectDone)
		sh.reconnectDone = nil
	default:
	}
	if state != SessionStateConnected || !sh.connDialed {
		return
	}
	sh.connDialed = false
	l.strictReconnectFailures = 0
	sess.forgetOnlineChangeWatch()
	l.connectedGen.Add(1)
	if sh.connFirst {
		// Only a Connect that worked may overwrite what an earlier one learned.
		sess.forgetPeerRouteHostIfUnused()
	} else {
		sh.reconnectLog.reset()
		logCode(context.Background(), sess.logger, slog.LevelInfo, CodeSessionReconnected, nil, "attempts", sh.conn.tookAttempts, "flapCount", sh.conn.flap)
	}
	sh.startDiagnostics()
	sh.watchCounter()
	// A drop during Connect was left to its steps; one they did not meet is
	// reported now.
	if c := sess.client.Load(); c != nil && c.tx.disconnected.Load() {
		sh.connLater = append(sh.connLater, connEvent{Kind: connKindTransportError, Gen: sh.conn.gen, Err: transportClosed(), Unserved: !c.wasEstablished()})
	}
}

// connTimerFired posts the event of a conn timer.
func (sh *shell) connTimerFired(kind timerKind) {
	ev := connEvent{}
	switch kind {
	case connTimerStep:
		ev.Kind = connKindStep
	case connTimerBackoff:
		ev.Kind = connKindBackoff
	case connTimerCooldown:
		ev.Kind = connKindCooldown
	default:
		return
	}
	sh.postAsync(shellMsg{conn: &ev})
}

// connWork runs fn as the conn worker for connection gen; one at a time.
func (sh *shell) connWork(gen uint64, fn func(ctx context.Context) connEvent) {
	sh.stopConnWorker()
	ctx, cancel := context.WithCancel(context.Background())
	sh.connCancel = cancel
	teardown := sh.teardown
	sh.spawn(func() {
		defer cancel()
		if teardown != nil {
			<-teardown
		}
		ev := fn(ctx)
		ev.Gen = gen
		sh.postAsync(shellMsg{conn: &ev})
	})
}

func (sh *shell) stopConnWorker() {
	if sh.connCancel != nil {
		sh.connCancel()
		sh.connCancel = nil
	}
}
