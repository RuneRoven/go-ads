package ads

import (
	"errors"
	"log/slog"
	"slices"
	"time"
)

// The conn machine owns the connection: dial, route, reload, wait for RUN,
// restore, and the way back after a drop. Its grid, generated from the table:
//
// grid:begin
// conn: state | connect | reconnect | step ok | step fail | transport error | step timer | backoff | cooldown | liveness | runtime | subs | request | stale | counter | close | cancel
// Disconnected | -> Dialing | -> Dialing | stale | stale | stale | stale | stale | stale | stale | record | ignore | not connected | ignore | ignore | -> Closed | drop waiter
// Dialing | in progress | already reconnecting | late / -> Routing | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | stale | stale | stale | record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// Routing | in progress | already reconnecting | late / -> Reloading | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | stale | stale | stale | record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// Reloading | in progress | already reconnecting | late / NotServing: -> WaitingForRun / -> Restoring | late / not running: -> WaitingForRun / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | stale | stale | stale | record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// WaitingForRun | in progress | already reconnecting | stale | stale | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | re-poll | stale | stale | stale | Run: -> Reloading / record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// Restoring | in progress | already reconnecting | stale | stale | late / first connect: -> Disconnected / unserved x3 -> Cooldown / -> Backoff | budget out: -> Ready | stale | stale | stale | record | settled: -> Ready / Paused: -> WaitingForRun / ignore | not connected | remember | remember | -> Closing | drop waiter
// Ready | already connected | -> Backoff (no wait) | stale | stale | late / -> Backoff / -> Disconnected | stale | stale | stale | frameless x2 -> Backoff / frameless x2 -> Disconnected / re-arm | NotServing: pause / Run: resume / record | ignore | forward | AutoReload: -> Checking / Close: -> Closing / Ignore | -> Checking | -> Closing | drop waiter
// Checking | already connected | -> Backoff (no wait) | late / again: re-check / apply: -> Ready | late / retry 1, 2, 4 s, then reload all / reload failed: -> Ready | late / -> Backoff / -> Disconnected | check again | stale | stale | frameless x2 -> Backoff / frameless x2 -> Disconnected / re-arm | NotServing: pause / Run: resume / record | ignore | forward | one more round | one more round | -> Closing | drop waiter
// Backoff | -> Dialing (skip wait) | -> Dialing | stale | stale | stale | stale | attempts used: -> Closing / -> Dialing | stale | stale | record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// Cooldown | -> Dialing | -> Dialing | stale | stale | stale | stale | stale | -> Dialing | stale | record | ignore | not connected | ignore | ignore | -> Closing | drop waiter
// Closing | closed | closed | stale | stale | ignore | release cut short: -> Closed | stale | stale | stale | record | subs Closed: -> Closed / ignore | closed | ignore | ignore | wait | drop waiter
// Closed | closed | closed | stale | stale | stale | stale | stale | stale | stale | ignore | ignore | closed | ignore | ignore | closed already | drop waiter
// grid:end

type connState int

const (
	connDisconnected connState = iota + 1
	connDialing
	connRouting
	connReloading
	connWaitingForRun
	connRestoring
	connReady
	connChecking
	connBackoff
	connCooldown
	connClosing
	connClosed
)

func (s connState) String() string {
	switch s {
	case connDisconnected:
		return "Disconnected"
	case connDialing:
		return "Dialing"
	case connRouting:
		return "Routing"
	case connReloading:
		return "Reloading"
	case connWaitingForRun:
		return "WaitingForRun"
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
	connKindLiveness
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
	connTimerLiveness
)

// connCheckRetries is how often a failed online-change check is retried, after
// 1, 2 and 4 s, before everything is reloaded (R-CACHE-010).
const connCheckRetries = 3

// connFramelessWindows is how many liveness windows without a frame count as a
// dead link while the socket still looks open (R-NOT-027).
const connFramelessWindows = 2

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
	liveness      time.Duration // one frameless window
	onStale       SymbolVersionStrategy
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
	Frames     uint64   // liveness: frames received so far
	Changed    []subKey // check ok: the symbols an online change moved
	ResetAll   bool     // check ok: everything was reloaded
	Request    subsEvent
}

// connMachine is the extended state of the conn table.
type connMachine struct {
	timers    fsmTimers
	opts      connOpts
	gen       uint64
	attempts  int  // dials since the last Ready
	noCount   bool // the next dial is a deferral, not an attempt (R-RECON-004)
	unserved  int  // attempts in a row the PLC accepted and served nothing
	flap      int
	readyAt   time.Time // the last entry into Ready
	everReady bool
	heal      bool // the next route may register again after a cooldown
	wait      time.Duration
	rt        rtState
	paused    bool // subs was told the runtime left RUN
	staleOwed bool // a stale report came during Restoring
	tries     int  // failed checks in a row
	again     bool // a stale report came during the check in flight
	frames    uint64
	frameless int
	waiters   []uint64 // Connect and Reconnect calls awaiting Ready or an end
	closers   []uint64 // Close calls awaiting Closed
	lastErr   error
	gaveUp    *Error // set when the attempts ran out
}

func newConnMachine(opts connOpts) *connMachine {
	return &connMachine{timers: fsmTimers{}, opts: opts, rt: rtUnknown}
}

// Actions the conn machine asks the shell for.
type (
	// actDial, actRoute and actReload start the worker of that step on Gen.
	actDial  struct{ Gen uint64 }
	actRoute struct {
		Gen  uint64
		Heal bool // registering again is allowed: a cooldown just ended
	}
	actReload struct{ Gen uint64 }
	// actCheck starts the online-change check; Full reloads every symbol.
	actCheck struct {
		Gen  uint64
		Full bool
	}
	// actCloseClient closes the transport of the current connection.
	actCloseClient struct{}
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

func (actDial) isAction()        {}
func (actRoute) isAction()       {}
func (actReload) isAction()      {}
func (actCheck) isAction()       {}
func (actCloseClient) isAction() {}
func (actRuntimeCmd) isAction()  {}
func (actSubsCmd) isAction()     {}
func (actConnReply) isAction()   {}
func (actPublish) isAction()     {}
func (actPost) isAction()        {}

type connCell = fsmCell[connMachine, connState, connEvent]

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

var (
	connStale  = []connCell{{Label: "stale"}}
	connIgnore = []connCell{{Label: "ignore"}}
	connLate   = connCell{
		Label: "late",
		Guard: func(m *connMachine, _ time.Time, ev connEvent) bool { return !m.current(ev) },
	}
	connRefuseDown = []connCell{{Label: "not connected", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
		return []action{actConnReply{ReqID: ev.ReqID, Err: newError(CodeSessionNotConnected, "", nil)}}
	}}}
	connRefuseClosed = []connCell{{Label: "closed", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
		return []action{actConnReply{ReqID: ev.ReqID, Err: errSessionClosed}}
	}}}
	connInProgress = []connCell{{Label: "in progress", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
		return []action{actConnReply{ReqID: ev.ReqID, Err: errConnectInProgress}}
	}}}
	// connJoin: a Reconnect while one runs returns at once, as it always has.
	connJoin = []connCell{{Label: "already reconnecting", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
		return []action{actConnReply{ReqID: ev.ReqID}}
	}}}
	connWait = func(label string, next connState) []connCell {
		return []connCell{{Label: label, Next: next, Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
			m.waiters = append(m.waiters, ev.ReqID)
			return nil
		}}}
	}
	connToClosing = []connCell{{Label: "-> Closing", Next: connClosing, Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
		m.closers = append(m.closers, ev.ReqID)
		return nil
	}}}
	connCancel = []connCell{{Label: "drop waiter", Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
		m.waiters = slices.DeleteFunc(m.waiters, func(id uint64) bool { return id == ev.ReqID })
		return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindCancel, ReqID: ev.ReqID}}}
	}}}
)

// connRuntime records the runtime's state in every state, then runs more; a
// guard reads the new state from the event.
func connRuntime(more ...connCell) []connCell {
	record := func(m *connMachine, _ time.Time, ev connEvent) { m.rt = ev.Runtime }
	if len(more) == 0 {
		more = []connCell{{Label: "record"}}
	}
	out := make([]connCell, len(more))
	for i, c := range more {
		do := c.Do
		c.Do = func(m *connMachine, now time.Time, ev connEvent) []action {
			record(m, now, ev)
			if do == nil {
				return nil
			}
			return do(m, now, ev)
		}
		out[i] = c
	}
	return out
}

// connFail: a failed, timed-out or dropped step. A first Connect fails to its
// caller (R-SES-002), three unserved attempts go quiet (R-RECON-011).
func connFail(counted bool) []connCell {
	fail := func(m *connMachine, ev connEvent) {
		m.lastErr = ev.Err
		if m.lastErr == nil {
			m.lastErr = newError(CodeSessionReconnectFailed, "", errStepBudget)
		}
		if !counted {
			m.noCount = true
		}
	}
	return []connCell{
		{
			Label: "first connect: -> Disconnected", Next: connDisconnected,
			Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return !m.everReady },
			Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
				fail(m, ev)
				return nil
			},
		},
		{
			Label: "unserved x3 -> Cooldown", Next: connCooldown,
			Guard: func(m *connMachine, _ time.Time, ev connEvent) bool {
				return ev.Unserved && m.unserved+1 >= unservedAttemptsBeforeCooldown
			},
			Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
				fail(m, ev)
				m.unserved, m.heal = 0, true
				return []action{actLog{
					Level: slog.LevelError, Code: CodeRouteSilent, Err: ev.Err,
					Msg:   "PLC accepted the connection but answered nothing; backing off completely before trying again",
					Attrs: []any{"unservedAttempts", unservedAttemptsBeforeCooldown, "cooldown", m.opts.cooldown},
				}}
			},
		},
		{Label: "-> Backoff", Next: connBackoff, Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
			fail(m, ev)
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
		}},
	}
}

// connBusyFail is a result or transport error on a busy step: stale unless it
// is about the current connection.
func connBusyFail(counted bool) []connCell { return append([]connCell{connLate}, connFail(counted)...) }

// connBusy is the table of a step that runs one worker under the step budget.
func connBusy(start func(m *connMachine) action, budget func(o connOpts) time.Duration, ok []connCell, failRow []connCell) fsmState[connMachine, connState, connEvent] {
	return fsmState[connMachine, connState, connEvent]{
		Enter: func(m *connMachine, now time.Time) []action {
			return []action{m.connecting(), start(m), m.timers.arm(connTimerStep, now.Add(budget(m.opts)))}
		},
		Exit: func(m *connMachine, _ time.Time) []action {
			return append(m.timers.stop(connTimerStep), actCancelWorker{})
		},
		Rows: [][]connCell{
			connKindConnect:        connInProgress,
			connKindReconnect:      connJoin,
			connKindStepOK:         append([]connCell{connLate}, ok...),
			connKindStepFail:       failRow,
			connKindTransportError: connBusyFail(true),
			connKindStep:           connFail(true),
			connKindBackoff:        connStale,
			connKindCooldown:       connStale,
			connKindLiveness:       connStale,
			connKindRuntime:        connRuntime(),
			connKindSubs:           connIgnore,
			connKindRequest:        connRefuseDown,
			connKindStale:          connIgnore,
			connKindCounter:        connIgnore,
			connKindClose:          connToClosing,
			connKindCancel:         connCancel,
		},
	}
}

func stepBudget(o connOpts) time.Duration { return o.step }

func (m *connMachine) enterDialing(now time.Time) []action {
	if !m.noCount {
		m.attempts++
	}
	m.noCount = false
	m.gen++
	return []action{m.connecting(), actDial{Gen: m.gen}, m.timers.arm(connTimerStep, now.Add(m.opts.step))}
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

// connDropCells: a drop of the current connection reconnects, or ends at
// Disconnected when the caller reconnects by hand.
func connDropCells() []connCell {
	return []connCell{
		connLate,
		{
			Label: "-> Backoff", Next: connBackoff,
			Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.opts.autoReconnect },
			Do:    (*connMachine).drop,
		},
		{Label: "-> Disconnected", Next: connDisconnected, Do: (*connMachine).drop},
	}
}

// connLivenessCells: two windows without a frame are a dead link.
func connLivenessCells() []connCell {
	dead := func(m *connMachine, ev connEvent) bool {
		return ev.Frames == m.frames && m.frameless+1 >= connFramelessWindows
	}
	dropDo := func(m *connMachine, now time.Time, ev connEvent) []action {
		ev.Err = newError(CodeTCPLinkSilent, "", nil)
		ev.Unserved = false
		return m.drop(now, ev)
	}
	return []connCell{
		{
			Label: "frameless x2 -> Backoff", Next: connBackoff,
			Guard: func(m *connMachine, _ time.Time, ev connEvent) bool { return dead(m, ev) && m.opts.autoReconnect },
			Do:    dropDo,
		},
		{
			Label: "frameless x2 -> Disconnected", Next: connDisconnected,
			Guard: func(m *connMachine, _ time.Time, ev connEvent) bool { return dead(m, ev) },
			Do:    dropDo,
		},
		{Label: "re-arm", Do: func(m *connMachine, now time.Time, ev connEvent) []action {
			if ev.Frames == m.frames {
				m.frameless++
			} else {
				m.frameless, m.frames = 0, ev.Frames
			}
			return []action{m.timers.arm(connTimerLiveness, now.Add(m.opts.liveness))}
		}},
	}
}

// connPauseCells pauses subs while the runtime is out of RUN and resumes it
// after; anything else is only recorded.
func connPauseCells() []connCell {
	return connRuntime(
		connCell{
			Label: "NotServing: pause",
			Guard: func(m *connMachine, _ time.Time, ev connEvent) bool { return ev.Runtime == rtNotServing && !m.paused },
			Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
				m.paused = true
				return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindPause}}}
			},
		},
		connCell{
			Label: "Run: resume",
			Guard: func(m *connMachine, _ time.Time, ev connEvent) bool { return ev.Runtime == rtRun && m.paused },
			Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
				m.paused = false
				return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindResume}}}
			},
		},
		connCell{Label: "record"},
	)
}

func (m *connMachine) forward(_ time.Time, ev connEvent) []action {
	return []action{actSubsCmd{Ev: ev.Request}}
}

// connStaleCells: under AutoReload a stale report starts a check, under Close
// it ends the session, under Ignore nothing happens here.
func connStaleCells() []connCell {
	return []connCell{
		{
			Label: "AutoReload: -> Checking", Next: connChecking,
			Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.opts.onStale == SymbolVersionAutoReload },
		},
		{
			Label: "Close: -> Closing", Next: connClosing,
			Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.opts.onStale == SymbolVersionClose },
		},
		{Label: "Ignore"},
	}
}

func (m *connMachine) startCheck() action {
	return actCheck{Gen: m.gen, Full: m.tries > connCheckRetries}
}

// checkDone hands the check's outcome to subs.
func (m *connMachine) checkDone(ev connEvent) []action {
	if ev.ResetAll || m.tries > connCheckRetries {
		return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindChanged, All: true}}}
	}
	if len(ev.Changed) == 0 {
		return nil
	}
	return []action{actSubsCmd{Ev: subsEvent{Kind: subsKindChanged, Keys: ev.Changed}}}
}

// connConnected is the table shared by Ready and Checking.
func connConnected(self connState) [][]connCell {
	stale := connStaleCells()
	counter := []connCell{{Label: "-> Checking", Next: connChecking}}
	if self == connChecking {
		merge := []connCell{{Label: "one more round", Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
			m.again = true
			return nil
		}}}
		stale, counter = merge, merge
	}
	return [][]connCell{
		connKindConnect: {{Label: "already connected", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
			return []action{actConnReply{ReqID: ev.ReqID, Err: errConnectInProgress}}
		}}},
		connKindReconnect: {{Label: "-> Backoff (no wait)", Next: connBackoff, Do: func(m *connMachine, now time.Time, ev connEvent) []action {
			m.waiters = append(m.waiters, ev.ReqID)
			out := m.drop(now, connEvent{Unserved: false})
			m.wait = 0
			return out
		}}},
		connKindStepOK:         connStale,
		connKindStepFail:       connStale,
		connKindTransportError: connDropCells(),
		connKindStep:           connStale,
		connKindBackoff:        connStale,
		connKindCooldown:       connStale,
		connKindLiveness:       connLivenessCells(),
		connKindRuntime:        connPauseCells(),
		connKindSubs:           connIgnore,
		connKindRequest:        {{Label: "forward", Do: (*connMachine).forward}},
		connKindStale:          stale,
		connKindCounter:        counter,
		connKindClose:          connToClosing,
		connKindCancel:         connCancel,
	}
}

func (m *connMachine) armLiveness(now time.Time) action {
	m.frameless = 0
	return m.timers.arm(connTimerLiveness, now.Add(m.opts.liveness))
}

func (m *connMachine) enterReady(now time.Time) []action {
	out := []action{actPublish{State: SessionStateConnected}, m.armLiveness(now)}
	if m.everReady {
		out = append(out, actEmit{Event: Event{Kind: EventReconnected}})
	}
	m.everReady, m.readyAt = true, now
	m.attempts, m.unserved, m.lastErr = 0, 0, nil
	out = append(out, m.replyAll(nil)...)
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

func connDef() *fsmDef[connMachine, connState, connEvent] {
	return &fsmDef[connMachine, connState, connEvent]{
		Name: "conn",
		Kinds: []string{
			"connect", "reconnect", "step ok", "step fail", "transport error", "step timer", "backoff",
			"cooldown", "liveness", "runtime", "subs", "request", "stale", "counter", "close", "cancel",
		},
		StateName: connState.String,
		KindOf:    func(e connEvent) int { return e.Kind },
		TimerOf: func(e connEvent) (timerKind, bool) {
			switch e.Kind {
			case connKindStep:
				return connTimerStep, true
			case connKindBackoff:
				return connTimerBackoff, true
			case connKindCooldown:
				return connTimerCooldown, true
			case connKindLiveness:
				return connTimerLiveness, true
			default:
				return 0, false
			}
		},
		Timers: func(m *connMachine) fsmTimers { return m.timers },
		States: []fsmState[connMachine, connState, connEvent]{
			{},
			connDisconnected: {
				Enter: func(m *connMachine, _ time.Time) []action {
					return append([]action{actCloseClient{}, actPublish{State: SessionStateDisconnected}}, m.replyAll(m.lastErr)...)
				},
				Rows: [][]connCell{
					connKindConnect:        connWait("-> Dialing", connDialing),
					connKindReconnect:      connWait("-> Dialing", connDialing),
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connStale,
					connKindStep:           connStale,
					connKindBackoff:        connStale,
					connKindCooldown:       connStale,
					connKindLiveness:       connStale,
					connKindRuntime:        connRuntime(),
					connKindSubs:           connIgnore,
					connKindRequest:        connRefuseDown,
					connKindStale:          connIgnore,
					connKindCounter:        connIgnore,
					connKindClose: {{Label: "-> Closed", Next: connClosed, Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
						m.closers = append(m.closers, ev.ReqID)
						return nil
					}}},
					connKindCancel: connCancel,
				},
			},
			connDialing: func() fsmState[connMachine, connState, connEvent] {
				st := connBusy(nil, stepBudget, []connCell{{Label: "-> Routing", Next: connRouting}}, connBusyFail(true))
				st.Enter = (*connMachine).enterDialing
				return st
			}(),
			connRouting: connBusy(func(m *connMachine) action {
				heal := m.heal
				m.heal = false
				return actRoute{Gen: m.gen, Heal: heal}
			}, stepBudget, []connCell{{Label: "-> Reloading", Next: connReloading}}, connBusyFail(true)),
			connReloading: connBusy(func(m *connMachine) action { return actReload{Gen: m.gen} }, stepBudget,
				[]connCell{
					{
						Label: "NotServing: -> WaitingForRun", Next: connWaitingForRun,
						Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.rt == rtNotServing },
					},
					{Label: "-> Restoring", Next: connRestoring},
				},
				append([]connCell{
					connLate,
					{
						Label: "not running: -> WaitingForRun", Next: connWaitingForRun,
						Guard: func(_ *connMachine, _ time.Time, ev connEvent) bool { return ev.NotRunning },
					},
				}, connFail(true)...)),
			connWaitingForRun: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{m.connecting(), actRuntimeCmd{Ev: rtEvent{Kind: rtKindPollNow}}, m.timers.arm(connTimerStep, now.Add(m.opts.waitRun))}
				},
				Exit: func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerStep) },
				Rows: [][]connCell{
					connKindConnect:        connInProgress,
					connKindReconnect:      connJoin,
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connBusyFail(false),
					connKindStep: {{Label: "re-poll", Do: func(m *connMachine, now time.Time, _ connEvent) []action {
						return []action{actRuntimeCmd{Ev: rtEvent{Kind: rtKindPollNow}}, m.timers.arm(connTimerStep, now.Add(m.opts.waitRun))}
					}}},
					connKindBackoff:  connStale,
					connKindCooldown: connStale,
					connKindLiveness: connStale,
					connKindRuntime: connRuntime(
						connCell{
							Label: "Run: -> Reloading", Next: connReloading,
							Guard: func(_ *connMachine, _ time.Time, ev connEvent) bool { return ev.Runtime == rtRun },
						},
						connCell{Label: "record"},
					),
					connKindSubs:    connIgnore,
					connKindRequest: connRefuseDown,
					connKindStale:   connIgnore,
					connKindCounter: connIgnore,
					connKindClose:   connToClosing,
					connKindCancel:  connCancel,
				},
			},
			connRestoring: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{
						m.connecting(),
						actSubsCmd{Ev: subsEvent{Kind: subsKindRestore, Gen: m.gen}},
						m.timers.arm(connTimerStep, now.Add(m.opts.restore)),
					}
				},
				Exit: func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerStep) },
				Rows: [][]connCell{
					connKindConnect:        connInProgress,
					connKindReconnect:      connJoin,
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connBusyFail(true),
					connKindStep: {{Label: "budget out: -> Ready", Next: connReady, Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
						return []action{actLog{
							Level: slog.LevelWarn, Code: CodeSessionRestoreSlow,
							Msg: "subscriptions are still being restored; the session is ready and the rest follow", Attrs: []any{"budget", m.opts.restore},
						}}
					}}},
					connKindBackoff:  connStale,
					connKindCooldown: connStale,
					connKindLiveness: connStale,
					connKindRuntime:  connRuntime(),
					connKindSubs: {
						{
							Label: "settled: -> Ready", Next: connReady,
							Guard: func(_ *connMachine, _ time.Time, ev connEvent) bool {
								return ev.Subs == subsConverged || ev.Subs == subsBackingOff || ev.Subs == subsObserving
							},
						},
						{
							Label: "Paused: -> WaitingForRun", Next: connWaitingForRun,
							Guard: func(_ *connMachine, _ time.Time, ev connEvent) bool { return ev.Subs == subsPaused },
						},
						{Label: "ignore"},
					},
					connKindRequest: connRefuseDown,
					connKindStale:   {{Label: "remember", Do: connRemember}},
					connKindCounter: {{Label: "remember", Do: connRemember}},
					connKindClose:   connToClosing,
					connKindCancel:  connCancel,
				},
			},
			connReady: {
				Enter: (*connMachine).enterReady,
				Exit:  func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerLiveness) },
				Rows:  connConnected(connReady),
			},
			connChecking: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{m.startCheck(), m.armLiveness(now)}
				},
				Exit: func(m *connMachine, _ time.Time) []action {
					m.tries, m.again = 0, false
					return append(append(m.timers.stop(connTimerLiveness), m.timers.stop(connTimerStep)...), actCancelWorker{})
				},
				Rows: func() [][]connCell {
					rows := connConnected(connChecking)
					rows[connKindStepOK] = []connCell{
						connLate,
						{
							Label: "again: re-check",
							Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.again },
							Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
								m.again = false
								return append(m.checkDone(ev), m.startCheck())
							},
						},
						{Label: "apply: -> Ready", Next: connReady, Do: func(m *connMachine, _ time.Time, ev connEvent) []action { return m.checkDone(ev) }},
					}
					rows[connKindStepFail] = []connCell{
						connLate,
						{
							Label: "retry 1, 2, 4 s, then reload all",
							Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.tries <= connCheckRetries },
							Do: func(m *connMachine, now time.Time, _ connEvent) []action {
								m.tries++
								wait := time.Second << (m.tries - 1)
								if m.tries > connCheckRetries {
									wait = 0
								}
								return []action{m.timers.arm(connTimerStep, now.Add(wait))}
							},
						},
						{Label: "reload failed: -> Ready", Next: connReady, Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
							return []action{actLog{
								Level: slog.LevelError, Code: CodeSymbolReloadFailed, Err: ev.Err,
								Msg: "the online-change check failed and so did the full reload; symbols stay as they were",
							}}
						}},
					}
					rows[connKindStep] = []connCell{{Label: "check again", Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
						return []action{m.startCheck()}
					}}}
					return rows
				}(),
			},
			connBackoff: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{actCloseClient{}, actPublish{State: SessionStateReconnecting}, m.timers.arm(connTimerBackoff, now.Add(m.wait))}
				},
				Exit: func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerBackoff) },
				Rows: [][]connCell{
					connKindConnect:        connWait("-> Dialing (skip wait)", connDialing),
					connKindReconnect:      connWait("-> Dialing", connDialing),
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connStale,
					connKindStep:           connStale,
					connKindBackoff: {
						{
							Label: "attempts used: -> Closing", Next: connClosing,
							Guard: func(m *connMachine, _ time.Time, _ connEvent) bool { return m.exhausted() },
							Do:    (*connMachine).giveUp,
						},
						{Label: "-> Dialing", Next: connDialing},
					},
					connKindCooldown: connStale,
					connKindLiveness: connStale,
					connKindRuntime:  connRuntime(),
					connKindSubs:     connIgnore,
					connKindRequest:  connRefuseDown,
					connKindStale:    connIgnore,
					connKindCounter:  connIgnore,
					connKindClose:    connToClosing,
					connKindCancel:   connCancel,
				},
			},
			connCooldown: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{actCloseClient{}, actPublish{State: SessionStateReconnecting}, m.timers.arm(connTimerCooldown, now.Add(m.opts.cooldown))}
				},
				Exit: func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerCooldown) },
				Rows: [][]connCell{
					connKindConnect:        connWait("-> Dialing", connDialing),
					connKindReconnect:      connWait("-> Dialing", connDialing),
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connStale,
					connKindStep:           connStale,
					connKindBackoff:        connStale,
					connKindCooldown:       {{Label: "-> Dialing", Next: connDialing}},
					connKindLiveness:       connStale,
					connKindRuntime:        connRuntime(),
					connKindSubs:           connIgnore,
					connKindRequest:        connRefuseDown,
					connKindStale:          connIgnore,
					connKindCounter:        connIgnore,
					connKindClose:          connToClosing,
					connKindCancel:         connCancel,
				},
			},
			connClosing: {
				Enter: func(m *connMachine, now time.Time) []action {
					return []action{
						actPublish{State: SessionStateClosed},
						actSubsCmd{Ev: subsEvent{Kind: subsKindClose}},
						m.timers.arm(connTimerStep, now.Add(m.opts.closeBudget)),
					}
				},
				Exit: func(m *connMachine, _ time.Time) []action { return m.timers.stop(connTimerStep) },
				Rows: [][]connCell{
					connKindConnect:        connRefuseClosed,
					connKindReconnect:      connRefuseClosed,
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connIgnore,
					connKindStep: {{Label: "release cut short: -> Closed", Next: connClosed, Do: func(m *connMachine, _ time.Time, _ connEvent) []action {
						return []action{actLog{
							Level: slog.LevelWarn, Code: CodeSessionCloseTimeout,
							Msg: "close: releasing PLC resources took too long; closing without waiting", Attrs: []any{"budget", m.opts.closeBudget},
						}}
					}}},
					connKindBackoff:  connStale,
					connKindCooldown: connStale,
					connKindLiveness: connStale,
					connKindRuntime:  connRuntime(),
					connKindSubs: {
						{
							Label: "subs Closed: -> Closed", Next: connClosed,
							Guard: func(_ *connMachine, _ time.Time, ev connEvent) bool { return ev.Subs == subsClosed },
						},
						{Label: "ignore"},
					},
					connKindRequest: connRefuseClosed,
					connKindStale:   connIgnore,
					connKindCounter: connIgnore,
					connKindClose: {{Label: "wait", Do: func(m *connMachine, _ time.Time, ev connEvent) []action {
						m.closers = append(m.closers, ev.ReqID)
						return nil
					}}},
					connKindCancel: connCancel,
				},
			},
			connClosed: {
				Enter: (*connMachine).enterClosed,
				Rows: [][]connCell{
					connKindConnect:        connRefuseClosed,
					connKindReconnect:      connRefuseClosed,
					connKindStepOK:         connStale,
					connKindStepFail:       connStale,
					connKindTransportError: connStale,
					connKindStep:           connStale,
					connKindBackoff:        connStale,
					connKindCooldown:       connStale,
					connKindLiveness:       connStale,
					connKindRuntime:        connIgnore,
					connKindSubs:           connIgnore,
					connKindRequest:        connRefuseClosed,
					connKindStale:          connIgnore,
					connKindCounter:        connIgnore,
					connKindClose: {{Label: "closed already", Do: func(_ *connMachine, _ time.Time, ev connEvent) []action {
						return []action{actConnReply{ReqID: ev.ReqID}}
					}}},
					connKindCancel: connCancel,
				},
			},
		},
	}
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
