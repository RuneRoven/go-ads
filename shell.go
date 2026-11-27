package ads

import (
	"context"
	"sync"
	"time"
)

// shell runs the session's state tables on one goroutine, one event at a time. It hosts
// runtime, subs and, once initConn ran, conn.
type shell struct {
	sess   *Session
	events chan shellMsg
	done   chan struct{} // closed when the loop has ended

	rt       *runtimeMachine
	rtState  rtState
	rtDef    *fsmDef[runtimeMachine, rtState, rtEvent]
	rtTimers map[timerKind]*time.Timer

	subs       *subsMachine
	subsState  subsState
	subsDef    *fsmDef[subsMachine, subsState, subsEvent]
	subsTimers map[timerKind]*time.Timer
	replies    map[uint64]chan actReply // callers waiting on a subs request
	settled    []chan struct{}          // restores waiting for subs to settle
	resolved   map[uint32]resolvedItem  // what the add worker resolved, by handle
	cancel     context.CancelFunc       // the subs worker in flight
	later      []subsEvent              // subs events raised while running actions
	beat       beatKeeper
	rewatch    bool           // a silence took the online-change counter too
	retired    []retiredBatch // replaced symbol handles waiting for a pass to end
	counter    bool           // a counter registration runs
	counterRe  bool           // a rewatch arrived while it ran
	rtLater    []rtEvent      // runtime events raised while running actions

	conn        *connMachine // nil until initConn
	connState   connState
	connDef     *fsmDef[connMachine, connState, connEvent]
	connTimers  map[timerKind]*time.Timer
	connReplies map[uint64]chan error // Connect, Reconnect and Close calls waiting
	connCancel  context.CancelFunc    // the conn worker in flight
	connLater   []connEvent           // conn events raised while running actions
	connDialed  bool                  // a dial ran since the last Ready
	connFirst   bool                  // it was Connect's first connection
	teardown    chan struct{}         // closed when the last teardown ended
	lateReplies sync.WaitGroup        // replies waiting for a teardown
	steps       connSteps
}

// shellMsg is one event for the shell; ack, when set, is closed once it ran.
type shellMsg struct {
	rt     *rtEvent
	subs   *subsEvent
	item   resolvedItem    // subs item: what the worker resolved
	reply  chan actReply   // subs add or delete: where the answer goes (cap 1)
	ch     chan *Update    // subs add: the caller's channel
	settle chan struct{}   // subs restore: closed once subs settles
	do     func(sh *shell) // runs on the shell, for reads of its state
	conn   *connEvent
	// connReply is where a conn request's answer goes (cap 1).
	connReply chan error
	ack       chan struct{}
}

// shellQueue bounds the events waiting for the shell; senders wait beyond it.
const shellQueue = 64

func newShell(sess *Session) *shell {
	sh := &shell{
		sess:       sess,
		events:     make(chan shellMsg, shellQueue),
		done:       make(chan struct{}),
		rt:         newRuntimeMachine(sess.stateWatchCycle()),
		rtState:    rtUnknown,
		rtDef:      runtimeDef(),
		rtTimers:   map[timerKind]*time.Timer{},
		subs:       newSubsMachine(sess.subsOpts()),
		subsState:  subsSuspended,
		subsDef:    subsDef(),
		subsTimers: map[timerKind]*time.Timer{},
		replies:    map[uint64]chan actReply{},
		resolved:   map[uint32]resolvedItem{},
	}
	sh.initConn(sess.connOpts(), &sessSteps{sess: sess})
	return sh
}

// startShell starts the shell once, unless the session is closed; it returns
// nil then.
func (sess *Session) startShell() *shell {
	sess.shellOnce.Do(func() {
		sh := newShell(sess)
		if sess.trackGoroutineOn(&sess.wg, sh.loop) {
			sess.sh.Store(sh)
		}
	})
	return sess.sh.Load()
}

// post hands ev to the runtime table and waits until it ran. It returns at once
// when the session is closed.
func (sess *Session) post(ev rtEvent) {
	if sh := sess.startShell(); sh != nil {
		sh.postWait(shellMsg{rt: &ev})
	}
}

// send queues msg; false when the shell has ended.
func (sh *shell) send(msg shellMsg) bool {
	select {
	case <-sh.done:
		return false // its buffer may have room, but nothing reads it
	default:
	}
	select {
	case sh.events <- msg:
		return true
	case <-sh.done:
		return false
	}
}

// postAsync queues msg without waiting for it to run.
func (sh *shell) postAsync(msg shellMsg) { sh.send(msg) }

// postWait queues msg and waits until the shell ran it, so what follows sees it.
func (sh *shell) postWait(msg shellMsg) {
	msg.ack = make(chan struct{})
	if !sh.send(msg) {
		return
	}
	select {
	case <-msg.ack:
	case <-sh.done:
	}
}

func (sh *shell) loop() {
	defer close(sh.done)
	defer sh.stopTimers()
	closed := sh.sess.lifecycle.closedCh
	for {
		select {
		case <-closed:
			sh.stopWorker()
			sh.stopConnWorker()
			return
		case msg := <-sh.events:
			sh.handle(msg)
			if msg.ack != nil {
				close(msg.ack)
			}
		}
	}
}

func (sh *shell) handle(msg shellMsg) {
	switch {
	case msg.rt != nil:
		sh.stepRuntime(*msg.rt)
	case msg.subs != nil:
		sh.handleSubs(msg)
	case msg.conn != nil:
		sh.handleConn(msg)
	default:
	}
	if msg.do != nil {
		msg.do(sh) // after the event, so it reads the state the event left
	}
	sh.drainLater()
}

func (sh *shell) stepRuntime(ev rtEvent) {
	from := sh.rtState
	acts := fsmStep(sh.rtDef, sh.rt, &sh.rtState, time.Now(), ev)
	sh.sess.publishRuntime(sh.rtState, sh.rt.last)
	for _, a := range acts {
		sh.runRuntime(a)
	}
	sh.runtimeMoved(from, sh.rtState)
	if sh.conn != nil && from != sh.rtState {
		sh.connLater = append(sh.connLater, connEvent{Kind: connKindRuntime, Runtime: sh.rtState})
	}
}

func (sh *shell) runRuntime(a action) {
	sess := sh.sess
	switch a := a.(type) {
	case actSetTimer:
		kind := rtKindPoll
		if a.Kind == rtTimerTTL {
			kind = rtKindTTL
		}
		sh.arm(sh.rtTimers, a, func() { sh.postAsync(shellMsg{rt: &rtEvent{Kind: kind}}) })
	case actStopTimer:
		disarm(sh.rtTimers, a.Kind)
	case actReadState:
		sess.trackGoroutineOn(&sess.wg, func() { sh.pollState(a.Gen) })
	case actRuntimeChanged:
		sess.runtimeChanged(a.From, a.To)
	case actZeroSymbolHandles:
		// A system restart invalidates every handle and TC3 hands the numbers out
		// again, so an old one can read another variable; re-resolve by name.
		sess.runtimeLeftRun.Store(true)
		sess.cache.lock.Lock()
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.lock.Unlock()
		sess.forgetOnlineChangeWatch()
	case actRuntimeOff:
		sess.logger.Info("this device does not answer on the system service port; runtime-state reporting is off for this session, and symbol calls will be attempted as before",
			"port", uint32(PortSystemService), "attempts", a.Refusals)
	case actLogUnexpected:
		sess.logger.Debug("state table: unexpected event", "reason", a.Reason)
	default:
		sess.logger.Debug("state table: unknown action", "action", a)
	}
}

// runtimeMoved pauses subs while the runtime is known not to serve, also on a
// first reading. It resumes in RUN only: an add in STOP dies at RUN.
func (sh *shell) runtimeMoved(from rtState, to rtState) {
	switch {
	case from == to:
	case to == rtNotServing:
		sh.later = append(sh.later, subsEvent{Kind: subsKindPause, State: sh.rt.last})
	case to == rtRun, to == rtUnknown && from == rtNotServing:
		sh.later = append(sh.later, subsEvent{Kind: subsKindResume})
	default:
	}
}

// arm sets a timer whose fire calls fire.
func (sh *shell) arm(timers map[timerKind]*time.Timer, a actSetTimer, fire func()) {
	disarm(timers, a.Kind)
	timers[a.Kind] = time.AfterFunc(time.Until(a.At), fire)
}

func disarm(timers map[timerKind]*time.Timer, kind timerKind) {
	if t := timers[kind]; t != nil {
		t.Stop()
		delete(timers, kind)
	}
}

func (sh *shell) stopTimers() {
	for _, timers := range []map[timerKind]*time.Timer{sh.rtTimers, sh.subsTimers, sh.connTimers} {
		for k := range timers {
			disarm(timers, k)
		}
	}
}

// pollState reads the runtime state for connection gen and posts the result.
// Only an answer is evidence; a timeout or a missing client is no answer.
func (sh *shell) pollState(gen uint64) {
	sess := sh.sess
	c := sess.client.Load()
	if sess.lifecycle.state.load() != SessionStateConnected || c == nil || (c.ctx != nil && c.ctx.Err() != nil) {
		sh.postAsync(shellMsg{rt: &rtEvent{Kind: rtKindNoAnswer, Gen: gen}})
		return
	}
	// requestTimeout, not the poll period: a device answering slower than one
	// period would otherwise never be heard.
	timeout := max(sess.requestTimeout, sess.stateWatchCycle())
	ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), timeout)
	defer cancel()
	// Quietly: on a device with no system service every poll fails.
	c.beginHandshake()
	state, err := c.ReadStateOnPort(ctx, PortSystemService)
	c.endHandshake()
	switch {
	case err == nil:
		sh.postWait(shellMsg{rt: &rtEvent{Kind: rtKindAnswered, Gen: gen, State: state.ADSState}})
		if state.ADSState == ADSStateRun {
			sh.postAsync(shellMsg{do: (*shell).watchCounter})
		}
	case isDeviceAnswer(err):
		sess.logger.Debug("the system service refused the runtime-state read", "error", err)
		sh.postAsync(shellMsg{rt: &rtEvent{Kind: rtKindRefused, Gen: gen}})
	default:
		sess.logger.Debug("runtime-state poll did not get an answer; not counting it against the device", "error", err)
		sh.postAsync(shellMsg{rt: &rtEvent{Kind: rtKindNoAnswer, Gen: gen}})
	}
}

// runtimeChanged reports a change the PLC answered, and acts on a return to RUN.
func (sess *Session) runtimeChanged(from ADSState, to ADSState) {
	sess.logger.Info("PLC runtime state changed", "from", from, "to", to)
	switch {
	case from == ADSStateRun:
		sess.emit(Event{Kind: EventRuntimeLeftRun, State: to, Err: newError(CodeRuntimeNotRunning, "", nil)})
	case to == ADSStateRun:
		sess.emit(Event{Kind: EventRuntimeReturnedToRun, State: to})
	default:
	}
	if to == ADSStateRun && sess.reloadOnRun.CompareAndSwap(true, false) &&
		sess.reloadInProgress.CompareAndSwap(false, true) {
		sess.startAutoReload(ReasonSymbolVersionInvalid)
	}
}

// publishRuntime makes the runtime table's state readable without the shell.
func (sess *Session) publishRuntime(s rtState, last ADSState) {
	sess.runtimeView.Store(uint64(s)<<32 | uint64(last))
}

// watchCounter registers the online-change counter unless that is done or
// running; only the shell starts it, so concurrent triggers make one.
func (sh *shell) watchCounter() { sh.runCounter(false) }

// rewatchCounter replaces a registration that died; one arriving while a
// registration runs is done after it.
func (sh *shell) rewatchCounter() { sh.runCounter(true) }

func (sh *shell) runCounter(rewatch bool) {
	if sh.counter {
		sh.counterRe = sh.counterRe || rewatch
		return
	}
	sess := sh.sess
	parent := sess.currentLifecycleCtx()
	if parent == nil {
		return // no connection: the next one triggers it
	}
	sh.counter = true
	started := sess.trackGoroutineOn(&sess.wg, func() {
		// Each request carries the client's timeout; parent ends with the connection.
		if rewatch {
			sess.rewatchOnlineChanges(parent)
		} else {
			sess.watchOnlineChanges(parent)
		}
		sh.postAsync(shellMsg{do: (*shell).counterDone})
	})
	if !started {
		sh.counter = false
	}
}

func (sh *shell) counterDone() {
	sh.counter = false
	if sh.counterRe {
		sh.counterRe = false
		sh.rewatchCounter()
	}
}
