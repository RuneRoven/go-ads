package ads

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/RuneRoven/go-ads/v2/internal/ctl"
)

// shell runs the session's state tables on one goroutine, one event at a time. It hosts
// runtime, subs and, once initConn ran, conn.
type shell struct {
	sess   *Session
	events chan shellMsg
	done   chan struct{} // closed when the loop has ended

	rt       *runtimeCheck
	rtTimers map[timerKind]*time.Timer

	subs       *subsMachine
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
	connTimers  map[timerKind]*time.Timer
	connReplies map[uint64]chan error // Connect, Reconnect and Close calls waiting
	connCancel  context.CancelFunc    // the conn worker in flight
	connLater   []connEvent           // conn events raised while running actions
	connDialed  bool                  // a dial ran since the last Ready
	connFirst   bool                  // it was Connect's first connection
	teardown    chan struct{}         // closed when the last teardown ended
	lateReplies sync.WaitGroup        // replies waiting for a teardown
	steps       connSteps
	// reconnectDone is open while the session reconnects; reads wait on it.
	reconnectDone chan struct{}
	reloads       reloadCap      // auto-reloads let through, for the cap
	staleSnap     *staleSnapshot // what the running auto-reload checks
	staleKick     chan struct{}  // a request found the cache stale
	countKick     chan struct{}  // the online-change counter moved
	// reconnectLog sets the level of the failed reconnect attempts of one outage.
	reconnectLog persistLog
	router       RouterStatus // the last router reading; zero Size: none yet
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
		staleKick:  make(chan struct{}, 1),
		countKick:  make(chan struct{}, 1),
		rt:         newRuntimeCheck(sess.stateWatchCycle()),
		rtTimers:   map[timerKind]*time.Timer{},
		subs:       newSubsMachine(sess.subsOpts()),
		subsTimers: map[timerKind]*time.Timer{},
		replies:    map[uint64]chan actReply{},
		resolved:   map[uint32]resolvedItem{},
	}
	sh.initConn(sess.connOpts(), &sessSteps{sess: sess})
	return sh
}

// startShell starts the shell once, unless the session is closed; it returns
// nil then. Close takes shellOnce too, so this Add always precedes its Wait.
func (sess *Session) startShell() *shell {
	sess.shellOnce.Do(func() {
		select {
		case <-sess.lifecycle.closedCh:
			return
		default:
		}
		sh := newShell(sess)
		sess.wg.Add(1)
		go func() { defer sess.wg.Done(); sh.loop() }()
		sess.sh.Store(sh)
	})
	return sess.sh.Load()
}

// spawn starts fn as a session goroutine. Only the shell calls it: the shell is
// counted in sess.wg, so this Add cannot race Close's Wait.
func (sh *shell) spawn(fn func()) {
	sh.sess.wg.Add(1)
	go func() { defer sh.sess.wg.Done(); fn() }()
}

// goViaShell has the shell start fn; false once the shell has ended.
func (sess *Session) goViaShell(fn func()) bool {
	sh := sess.sh.Load()
	if sh == nil {
		return false
	}
	ran := make(chan bool, 1)
	sh.postWait(shellMsg{do: func(sh *shell) { sh.spawn(fn); ran <- true }})
	select {
	case ok := <-ran:
		return ok
	default:
		return false // the shell ended before it ran
	}
}

// kick asks the shell for one more round of a trigger; pending kicks merge, so
// the reader never waits for the shell.
func kick(c chan struct{}) {
	select {
	case c <- struct{}{}:
	default:
	}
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

// trySend queues msg unless the queue is full or the shell has ended.
func (sh *shell) trySend(msg shellMsg) bool {
	select {
	case <-sh.done:
		return false
	case sh.events <- msg:
		return true
	default:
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
		case <-sh.staleKick:
			sh.handle(shellMsg{conn: &connEvent{Kind: connKindStale}})
		case <-sh.countKick:
			sh.handle(shellMsg{conn: &connEvent{Kind: connKindCounter}})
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
	from := sh.rt.state
	acts := sh.rt.handle(time.Now(), ev)
	sh.sess.publishRuntime(sh.rt.state, sh.rt.last)
	for _, a := range acts {
		sh.runRuntime(a)
	}
	sh.runtimeMoved(from, sh.rt.state)
	if sh.conn != nil && from != sh.rt.state {
		sh.connLater = append(sh.connLater, connEvent{Kind: connKindRuntime, Runtime: sh.rt.state})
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
		sh.spawn(func() { sh.pollState(a.Gen) })
	case actRuntimeChanged:
		sess.runtimeChanged(a.From, a.To)
	case actZeroSymbolHandles:
		// A system restart invalidates every handle and TC3 hands the numbers out
		// again, so an old one can read another variable; re-resolve by name.
		sess.cache.lock.Lock()
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.lock.Unlock()
		sess.forgetOnlineChangeWatch()
	case actRuntimeRestarted:
		logCode(sess.lifecycle.ctx, sess.logger, slog.LevelWarn, CodeRuntimeRestartUnseen, nil, "cyclesBefore", a.Before, "cyclesNow", a.After)
		sess.cache.lock.Lock()
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.lock.Unlock()
		sess.forgetOnlineChangeWatch()
	case actRuntimeOff:
		logCode(sess.lifecycle.ctx, sess.logger, slog.LevelInfo, CodeRuntimeStateUnavailable, nil, "port", uint32(PortSystemService), "attempts", a.Refusals)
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
	var cycles uint32
	var haveCycles bool
	if err == nil && state.ADSState == ADSStateRun {
		cycles, haveCycles = sess.firstTaskCycles(ctx, c)
	}
	c.endHandshake()
	switch {
	case err == nil:
		sh.postWait(shellMsg{rt: &rtEvent{Kind: rtKindAnswered, Gen: gen, State: state.ADSState, Cycles: cycles, HaveCycles: haveCycles}})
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
	logCode(context.Background(), sess.logger, slog.LevelInfo, CodeRuntimeStateChanged, nil, "from", from, "to", to, "toCode", uint16(to))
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
	sh.spawn(func() {
		// Each request carries the client's timeout; parent ends with the connection.
		if rewatch {
			sess.rewatchOnlineChanges(parent)
		} else {
			sess.watchOnlineChanges(parent)
		}
		sh.postAsync(shellMsg{do: (*shell).counterDone})
	})
}

func (sh *shell) counterDone() {
	sh.counter = false
	if sh.counterRe {
		sh.counterRe = false
		sh.rewatchCounter()
	}
}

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

// The tables are written in these local types and run by the engine in
// internal/ctl; engine() converts a table when a machine is built.
type (
	ctlValue                 = ctl.Value
	ctlInputs                = ctl.Inputs
	cond                     = ctl.Cond
	ctlMachine[S comparable] = ctl.Machine[S, action]
)

// inputAction runs Do while the machine stays in its state.
type inputAction struct {
	When cond
	Do   []action
}

// transition moves to To; in a state the first one that holds wins.
type transition[S comparable] struct {
	When cond
	To   S
}

// ctlState is one state, read on its own (see ctl.State).
type ctlState[S comparable] struct {
	Entry  []action
	Exit   []action
	Input  []inputAction
	Next   []transition[S]
	Ignore []ctlValue
	Defer  []ctlValue
}

// ctlTable is a whole machine.
type ctlTable[S comparable] map[S]ctlState[S]

// engine is t in the engine's types.
func (t ctlTable[S]) engine() ctl.Table[S, action] {
	out := make(ctl.Table[S, action], len(t))
	for s, st := range t {
		e := ctl.State[S, action]{Entry: st.Entry, Exit: st.Exit, Ignore: st.Ignore, Defer: st.Defer}
		for _, ia := range st.Input {
			e.Input = append(e.Input, ctl.Input[action]{When: ia.When, Do: ia.Do})
		}
		for _, tr := range st.Next {
			e.Next = append(e.Next, ctl.Transition[S]{When: tr.When, To: tr.To})
		}
		out[s] = e
	}
	return out
}

// Check lists the holes of t (see ctl.Table.Check).
func (t ctlTable[S]) Check(receives []ctlValue) []string { return t.engine().Check(receives) }

// once declares a one-shot value; call it only from package-level var blocks.
func once(name string) ctlValue { return ctl.Once(name) }

// when is one term: all of vs must hold.
func when(vs ...ctlValue) cond { return ctl.When(vs...) }

// either holds when any of cs holds.
func either(cs ...cond) cond { return ctl.Either(cs...) }

// do lists actions; it only makes tables read better.
func do(as ...action) []action { return as }
