package ads

import (
	"errors"
	"log/slog"
	"slices"
	"time"
)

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

var errStepBudget = errors.New("the step ran out of its time budget")

var errConnectInProgress = errors.New("ads: Connect already in progress or session past Constructed state")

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
	m.ctl = ctlMachine[connState]{Name: "conn", State: connDisconnected, Table: connTable, Unexpected: m.unexpected}
	m.link = ctlMachine[lnState]{Name: "link", State: lnIdle, Table: linkTable, Unexpected: m.linkUnexpected}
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
			Level: slog.LevelWarn, Code: CodeSessionFlapping, Msg: "connection flapping, applying cross-cycle cooldown before reconnect",
			Attrs: []any{"flapCount", m.flap, "delay", m.wait, "lastConnectedAgo", now.Sub(m.readyAt), "lastDropServedNothing", ev.Unserved},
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
			Msg: "max reconnect attempts exhausted, closing session", Attrs: []any{"maxAttempts", m.opts.maxAttempts},
		},
		actEmit{Event: Event{Kind: EventReconnectGaveUp, Err: m.gaveUp}},
	}
}
