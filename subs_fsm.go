package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

// The subs machine keeps the caller's requested subscriptions bound to PLC
// handles: passes add what is missing, the detector reports losses.

type subsState int

const (
	subsSuspended subsState = iota + 1 // no connection
	subsConverged
	subsReconciling // a pass runs
	subsBackingOff
	subsPaused // the runtime is out of RUN
	subsClosing
	subsClosed
)

func (s subsState) String() string {
	switch s {
	case subsSuspended:
		return "Suspended"
	case subsConverged:
		return "Converged"
	case subsReconciling:
		return "Reconciling"
	case subsBackingOff:
		return "BackingOff"
	case subsPaused:
		return "Paused"
	case subsClosing:
		return "Closing"
	case subsClosed:
		return "Closed"
	default:
		return "?"
	}
}

const (
	subsKindRestore = iota
	subsKindSuspend
	subsKindAdd
	subsKindDelete
	subsKindItem
	subsKindChunkDone
	subsKindDeleteDone
	subsKindBeat
	subsKindBackoff
	subsKindChanged
	subsKindPause
	subsKindResume
	subsKindOrphan
	subsKindCancel
	subsKindClose
	subsKindBeatDone
	subsKindReleased
	subsKindRelease
)

// beatSettleTicks is how long the beats wait after the runtime returns to RUN:
// a CX7000 dropped the registrations made around a beat registered at RUN.
const beatSettleTicks = 3

const (
	subsTimerBeat timerKind = iota + 1
	subsTimerBackoff
)

// subKey names a requested subscription: the symbol name, case folded.
type subKey string

type subStatus int

const (
	subPending subStatus = iota + 1 // a transient failure; retried every pass, never expires
	subLive
	subFailed  // a refusal about the symbol; retried resubscribeMaxAttempts times
	subDormant // failed attempts used up; retried only after an event that can change the answer
)

func (s subStatus) String() string {
	switch s {
	case subPending:
		return "pending"
	case subLive:
		return "live"
	case subFailed:
		return "failed"
	case subDormant:
		return "dormant"
	default:
		return "?"
	}
}

// requestedSub is one subscription the caller asked for and has not deleted.
type requestedSub struct {
	cfg        NotificationConfig
	status     subStatus
	failures   int    // failed attempts since the count was last reset
	alias      uint32 // the first handle the caller was given; 0 before the first bind
	handle     uint32 // the live handle; 0 when not live
	collisions int    // first binds refused for an alias collision
	err        error  // the last failure
	saidHeld   bool   // the never-bound Error was logged
}

// owedHandle is a registration the PLC may still hold for a connection we lost.
type owedHandle struct {
	handle uint32
	tries  int
}

// owedTries is how many connections an owed delete is tried on before it is
// left to the orphan path.
const owedTries = 3

// aliasCollisionTries is how often a first bind is re-added after the PLC
// handed out a number the caller already holds for another key.
const aliasCollisionTries = 3

// statusFor sorts a failed add: a verdict about the symbol is failed, anything
// about the PLC or the link is pending.
func statusFor(err error) subStatus {
	var rc ReturnCode
	if !errors.As(err, &rc) {
		return subPending
	}
	switch rc {
	case ReturnCodeDeviceNoMoreHandles, ReturnCodeDeviceNotifyHandleInvalid, ReturnCodeDeviceClientUnknown,
		ReturnCodeDeviceSymbolVersionInvalid, ReturnCodeDeviceNotReady, ReturnCodeDeviceBusy,
		ReturnCodeDeviceTimeout, ReturnCodeDevicePending, ReturnCodeDeviceSymbolNotActive:
		return subPending
	default:
		return subFailed
	}
}

// subsOpts are the settings the machine reads; the shell fills them once.
type subsOpts struct {
	cycle     time.Duration // detector tick
	baseTicks int           // silent ticks before a loss, unbacked
	mode      HeartbeatRecovery
	ceiling   time.Duration // longest backoff
	heartbeat bool          // silence is detectable
}

// beatSnapshot is what the shell read for one detector tick.
type beatSnapshot struct {
	Beats      uint64   // heartbeat samples seen so far
	FirstBeats uint64   // samples of the first beat, registered before the subscriptions
	Stalled    []uint32 // live handles of cyclic subscriptions that stopped
	Blind      bool     // the transport is gone, so silence says nothing
}

// subsItem is one add's outcome. Err nil means Handle is bound on the PLC.
type subsItem struct {
	Key    subKey
	Handle uint32
	Err    error
}

// subsEvent is one input of the subs machine.
type subsEvent struct {
	Kind      int
	Gen       uint64
	Chunk     uint64
	ReqID     uint64
	Configs   []NotificationConfig  // add
	Handles   []uint32              // delete, orphan
	Keys      []subKey              // changed; nil with All
	All       bool                  // changed: every live subscription
	Item      subsItem              // item result
	Err       error                 // chunk done
	Codes     map[uint32]ReturnCode // delete done: the PLC's answer per handle
	Unreached []uint32              // delete done: handles no delete reached
	Beat      beatSnapshot          // beat
	State     ADSState              // pause: the state the runtime is in
	Handle    uint32                // beat done: the heartbeat's handle
	First     bool                  // beat done: of the first beat
}

// subsWaiter is a caller's add or delete awaiting its outcome.
type subsWaiter struct {
	keys    []subKey // add: in request order
	results map[subKey]SumNotificationResult
	handles []uint32          // delete: in request order
	via     map[uint32]uint32 // delete: live number -> the alias the caller named
	codes   map[uint32]ReturnCode
	err     error // delete: some handle was not reached
}

// passPlan is the work of the pass in progress.
type passPlan struct {
	deletes     []uint32        // owed and suspect handles, released before any add (I2)
	queue       []subKey        // keys still to add, user keys first
	chunk       []subKey        // the chunk in flight
	chunkID     uint64          //
	size        int             // the next chunk's size
	sentAt      time.Time       // when the chunk in flight was sent
	deleting    []uint32        // the delete in flight
	busy        bool            // a worker runs
	got         map[subKey]bool // keys of the chunk in flight that have a result
	beat        bool            // the heartbeat registration is in flight
	canary      bool            // the first beat's registration is in flight
	canaryTried bool            // this pass tried the first beat
	didUser     bool            // the pass added or deleted something of the caller's
}

// subsMachine is the extended state of the subs table: the ledger it keeps,
// and what the table needs to decide (detector, backoff, timers, flags).
type subsMachine struct {
	subsLedger
	timers        fsmTimers
	pausedIn      ADSState // the runtime state that paused the table
	sinceRecovery int      // detector ticks since a recovery pass ended
	opts          subsOpts
	streak        recoveryStreak
	notif         notifCheck
	closeReqs     []uint64 // the Close calls waiting for Closed
	closing       bool     // set before Reconciling's Exit, so it keeps the worker
	pauseSaid     bool     // Paused logged its Info for this episode
	recovering    bool     // the pass in progress restores lost subscriptions
	partialSaid   bool     // a short restore was logged for this episode
	beatWait      int      // detector ticks before the beat is tried again
	beatTries     int      // failed beat registrations in a row

	ctl ctlMachine[subsState] // the table and where it stands
	in  ctlInputs
	now time.Time // the step in progress, for the ops
	ev  subsEvent
	out []action

	silenceHeld []subKey // a silence waiting for the runtime poll's answer
	lost        []subKey // the notifications check's finding on this tick
	silence     bool
	oldDropped  bool
}

func newSubsMachine(opts subsOpts) *subsMachine {
	m := &subsMachine{
		subsLedger: newSubsLedger(),
		timers:     fsmTimers{}, opts: opts,
		streak: recoveryStreak{stableTicks: 2 * max(opts.baseTicks, 1)},
		in:     ctlInputs{},
	}
	m.ctl = ctlMachine[subsState]{Name: "subs", State: subsSuspended, Table: subsTable.engine(), Unexpected: m.unexpected}
	return m
}

// Actions the subs machine asks the shell for.
type (
	// actAddChunk starts the worker that adds Configs on connection Gen.
	actAddChunk struct {
		Gen     uint64
		Chunk   uint64
		Configs []NotificationConfig
	}
	// actDeleteHandles starts the worker that deletes Handles on connection Gen.
	actDeleteHandles struct {
		Gen     uint64
		Handles []uint32
		Release bool // owed handles of a lost connection; answered as Released
	}
	// actCancelWorker cancels the worker in flight; its late results are stale.
	actCancelWorker struct{}
	// actBind makes Handle deliver to the caller as Key.
	actBind struct {
		Handle uint32
		Key    subKey
		Cfg    NotificationConfig
	}
	// actUnbind stops Handle delivering.
	actUnbind struct{ Handle uint32 }
	// actUnbindAll stops every handle delivering.
	actUnbindAll struct{}
	// actReply answers a caller's add (Results, in request order) or delete (Codes).
	actReply struct {
		ReqID   uint64
		Results []SumNotificationResult
		Codes   []ReturnCode
		Err     error
	}
	// actLog writes one record through logCode.
	actLog struct {
		Level slog.Level
		Code  Code
		Err   error
		Msg   string
		Attrs []any
	}
	// actEmit hands an event to the callbacks goroutine.
	actEmit struct{ Event Event }
	// actChannelFree releases the caller's channel: nothing is requested any more.
	actChannelFree struct{}
	// actAddBeat starts the worker that registers the heartbeat on connection Gen.
	actAddBeat struct {
		Gen   uint64
		First bool // the first beat, registered before the subscriptions
	}
	// actForgetBeat stops dispatch reading Handle as the beat, if it still is.
	actForgetBeat struct{ Handle uint32 }
	// actPollRuntime asks the runtime check to read the state now.
	actPollRuntime struct{}
)

func (actAddChunk) isAction()      {}
func (actAddBeat) isAction()       {}
func (actPollRuntime) isAction()   {}
func (actForgetBeat) isAction()    {}
func (actDeleteHandles) isAction() {}
func (actCancelWorker) isAction()  {}
func (actBind) isAction()          {}
func (actUnbind) isAction()        {}
func (actUnbindAll) isAction()     {}
func (actReply) isAction()         {}
func (actLog) isAction()           {}
func (actEmit) isAction()          {}
func (actChannelFree) isAction()   {}

// --- the requested model ---

// hasWork reports whether a pass would do anything.
func (m *subsMachine) hasWork() bool {
	if len(m.owed) > 0 || len(m.suspect) > 0 || len(m.pass.deletes) > 0 || m.beatWanted() {
		return true
	}
	for _, r := range m.requested {
		if r.status == subPending || r.status == subFailed {
			return true
		}
	}
	return false
}

// canaryWanted reports whether the pass should register the first beat now:
// once per pass, before it adds subscriptions.
func (m *subsMachine) canaryWanted() bool {
	if !m.opts.heartbeat || m.canary != 0 || m.pass.canaryTried || m.beatWait > 0 {
		return false
	}
	return slices.ContainsFunc(m.pass.queue, func(k subKey) bool {
		r := m.requested[k]
		return r != nil && (r.status == subPending || r.status == subFailed)
	})
}

// beatWanted reports whether a pass should register the heartbeat now: it
// guards the caller's subscriptions, so only while there are some.
func (m *subsMachine) beatWanted() bool {
	return m.opts.heartbeat && m.beatHandle == 0 && m.beatWait == 0 && !m.pass.beat && len(m.requested) > 0
}

// beatDone records the registration's outcome; a failure waits a backoff.
// The worker published a handle as soon as the PLC answered.
func (m *subsMachine) beatDone(ev subsEvent) {
	if ev.First {
		m.pass.canary, m.pass.busy = false, false
		if ev.Err == nil {
			m.canary = ev.Handle
		}
		return
	}
	m.pass.beat, m.pass.busy = false, false
	if ev.Err != nil || ev.Handle == 0 {
		m.beatTries++
		m.beatWait = heartbeatAllowedTicks(m.opts.baseTicks, m.beatTries, m.opts.cycle, m.opts.ceiling)
		return
	}
	m.beatHandle, m.beatTries = ev.Handle, 0
}

// --- the pass ---

// next starts the pass's next piece of work, or returns nil when the pass is done.
func (m *subsMachine) next(now time.Time) []action {
	if len(m.pass.deletes) > 0 {
		m.pass.deleting, m.pass.deletes = m.pass.deletes, nil
		m.pass.busy = true
		m.pass.didUser = true
		return []action{actDeleteHandles{Gen: m.gen, Handles: m.pass.deleting}}
	}
	// The first beat goes before the subscriptions: older than them, it dies
	// with them when an overloaded PLC drops its oldest registrations.
	if m.canaryWanted() {
		m.pass.canary, m.pass.canaryTried, m.pass.busy = true, true, true
		return []action{actAddBeat{Gen: m.gen, First: true}}
	}
	for len(m.pass.queue) > 0 {
		n := min(m.pass.size, len(m.pass.queue))
		chunk := m.pass.queue[:n:n]
		m.pass.queue = m.pass.queue[n:]
		var cfgs []NotificationConfig
		var keys []subKey
		for _, k := range chunk {
			if r := m.requested[k]; r != nil && r.status != subLive && r.status != subDormant {
				cfgs, keys = append(cfgs, r.cfg), append(keys, k)
			}
		}
		if len(keys) == 0 {
			continue
		}
		m.nextChunk++
		m.pass.chunk, m.pass.chunkID, m.pass.sentAt, m.pass.busy = keys, m.nextChunk, now, true
		m.pass.got = map[subKey]bool{}
		m.pass.didUser = true
		return []action{actAddChunk{Gen: m.gen, Chunk: m.pass.chunkID, Configs: cfgs}}
	}
	// The beat goes last: registered first at RUN, a CX7000 dropped every
	// registration made around it.
	if m.beatWanted() {
		m.pass.beat, m.pass.busy = true, true
		return []action{actAddBeat{Gen: m.gen}}
	}
	return nil
}

// failResult is the per-item result of a failed add: the PLC's verdict when it
// gave one, the library's reason otherwise.
func failResult(err error) SumNotificationResult {
	var rc ReturnCode
	var coded *Error
	if errors.As(err, &rc) && !errors.As(err, &coded) {
		return SumNotificationResult{Error: rc}
	}
	return SumNotificationResult{Skipped: err}
}

// chunkTimedOut reports a chunk the PLC did not answer in time.
func chunkTimedOut(err error) bool {
	return errors.Is(err, context.DeadlineExceeded) && !isDeviceAnswer(err)
}

func notAttempted(cause error) error {
	if cause == nil {
		return newError(CodeNotifAddTransportFailed, "", errors.New("not attempted"))
	}
	return newError(CodeNotifAddTransportFailed, "", cause)
}

// moreWork reports whether the pass in progress has work left; pure, for guards.
func (m *subsMachine) moreWork() bool {
	if len(m.pass.deletes) > 0 || m.beatWanted() {
		return true
	}
	return slices.ContainsFunc(m.pass.queue, func(k subKey) bool {
		r := m.requested[k]
		return r != nil && (r.status == subPending || r.status == subFailed)
	})
}

// passEnded reports a finished pass. A recovery counts toward the backoff, as
// does a pass that leaves entries to retry; a short restore is an Error once.
func (m *subsMachine) passEnded() []action {
	requested, live, pending, failed := m.counts()
	if m.recovering || m.retryable() {
		m.streak.attempt()
		m.sinceRecovery = 0
	}
	m.recovering = false
	if !m.pass.didUser {
		return nil // only the beat was added: nothing of the caller's changed
	}
	m.pass.didUser = false
	out := []action{actEmit{Event: Event{
		Kind: EventSubscriptionsRestored, Requested: requested,
		Live: live, Pending: pending, Failed: failed,
	}}}
	short := m.lostOnce()
	switch {
	case short == 0:
		m.partialSaid = false
	case !m.partialSaid:
		m.partialSaid = true
		out = append(out, actLog{
			Level: slog.LevelError, Code: CodeNotifResubscribePartial,
			Msg:   "subscriptions were restored only partly; the missing ones deliver nothing until a later pass restores them",
			Attrs: []any{"missing", short, "live", live, "requested", requested},
		})
	default:
	}
	return out
}

// --- waiters ---

// --- caller commands ---

func (m *subsMachine) pause(ev subsEvent) []action {
	m.pausedIn = ev.State
	return m.dropBeat()
}

// acceptPaused records an add while the runtime is out of RUN: the keys are
// requested and pending, and the caller learns so at once.
func (m *subsMachine) acceptPaused(ev subsEvent) []action {
	out := m.accept(ev)
	for _, cfg := range ev.Configs {
		key := subKey(symbolKey(cfg.SymbolName))
		if r := m.requested[key]; r != nil && r.status != subLive {
			r.status = subPending
			m.fill(key, SumNotificationResult{Skipped: newError(CodeRuntimeNotRunning, "",
				fmt.Errorf("ADS state %d; subscribed once it returns to RUN", uint16(m.pausedIn)))})
		}
	}
	return append(out, m.replies()...)
}

// --- the detector ---

// beat runs one detector tick. It returns the keys lost and whether the loss is
// a silence of the whole set; nil keys means nothing was lost.
func (m *subsMachine) beat(snap beatSnapshot) (lost []subKey, silence bool, oldDropped bool) {
	if snap.Blind {
		return nil, false, false
	}
	if m.beatWait > 0 {
		m.beatWait--
	}
	m.sinceRecovery++
	// A stall soon after a recovery waits for the backoff window, as silence does.
	allowed := heartbeatAllowedTicks(m.opts.baseTicks, m.streak.failures, m.opts.cycle, m.opts.ceiling)
	wait := 0
	if m.streak.failures > 0 {
		wait = allowed
	}
	v := m.notif.look(snap, notifLook{
		beating: m.opts.heartbeat && m.beatHandle != 0, canary: m.canary != 0, live: m.live,
		since: m.sinceRecovery, wait: wait, allowed: allowed,
		confirm: m.opts.mode == HeartbeatRecoveryConfirm,
	})
	m.notif.judge(v, allowed)
	switch v.health {
	case notifHealthy:
		m.streak.healthyTick()
	case notifUnhealthy:
		m.streak.unhealthyTick()
	default:
	}
	return v.lost, v.silence, v.oldDropped
}

func (m *subsMachine) armBeat(now time.Time) action {
	return m.timers.arm(subsTimerBeat, now.Add(m.opts.cycle))
}

// lossReport logs and reports subscriptions that stopped delivering: each
// collapse loses the caller's data, so each is an Error.
func (m *subsMachine) lossReport(lost []subKey, silence bool) []action {
	m.recovering = true
	requested, live, _, _ := m.counts()
	code, msg := CodeNotifCyclicStalled, "cyclic subscriptions stopped delivering while the heartbeat arrives; re-subscribing them"
	attrs := []any{"lost", len(lost)}
	if r := m.requested[lost[0]]; r != nil {
		attrs = append(attrs, "example", r.cfg.SymbolName)
	}
	if m.oldDropped {
		code, msg = CodeNotifOldDropped, "the first heartbeat stopped while the last one arrives: the PLC dropped its older registrations; re-subscribing them"
	}
	if silence {
		code, msg = CodeNotifHeartbeatSilent, "no notification heartbeat within the allowed window; treating this session's subscriptions as dead and re-subscribing"
		if m.streak.failures > 0 {
			msg = "the PLC dropped the subscriptions again soon after they were restored"
			attrs = append(attrs, "retry", m.streak.failures)
		}
	}
	emit := actEmit{Event: Event{
		Kind: EventSubscriptionsLost, Lost: len(lost), Live: live, Requested: requested,
		Err: newError(code, "", nil),
	}}
	if m.opts.mode == HeartbeatRecoveryObserve {
		return []action{emit} // the stale report logs its Error once per episode
	}
	return []action{actLog{Level: slog.LevelError, Code: code, Msg: msg, Attrs: attrs}, emit}
}

// --- the table ---

// mergeBeat runs the detector where a loss cannot start a pass of its own.
func (m *subsMachine) mergeBeat(now time.Time, ev subsEvent) []action {
	lost, silence, old := m.beat(ev.Beat)
	m.oldDropped = old
	out := []action{m.armBeat(now)}
	if len(lost) == 0 {
		return out
	}
	out = append(out, m.lossReport(lost, silence)...)
	if m.opts.mode == HeartbeatRecoveryObserve {
		return out
	}
	if silence {
		out = append(out, m.dropBeat()...)
	}
	if old {
		out = append(out, m.dropCanary()...)
	}
	out = append(out, m.markSuspect(lost)...)
	m.planPass()
	return out
}

// ensureBeat arms the detector unless it runs already: it ticks across the
// connected states.
func (m *subsMachine) ensureBeat(now time.Time) []action {
	if _, armed := m.timers[subsTimerBeat]; armed {
		return nil
	}
	return []action{m.armBeat(now)}
}

// enterSuspended parks everything for the next connection: live handles become
// owed, and waiting callers learn their keys are pending.
func (m *subsMachine) enterSuspended(_ time.Time) []action {
	out := append(m.timers.stop(subsTimerBeat), m.timers.stop(subsTimerBackoff)...)
	if len(m.live) > 0 {
		out = append(out, actUnbindAll{})
	}
	for h, k := range m.live {
		m.owed = append(m.owed, owedHandle{handle: h})
		if r := m.requested[k]; r != nil {
			r.status, r.handle = subPending, 0
		}
	}
	for h := range m.suspect {
		m.owed = append(m.owed, owedHandle{handle: h})
	}
	for _, h := range m.pass.deletes {
		m.owed = append(m.owed, owedHandle{handle: h})
	}
	clear(m.live)
	clear(m.suspect)
	m.pass = passPlan{size: m.pass.size}
	m.notif.reset()
	m.silenceHeld = nil
	if m.beatHandle != 0 {
		m.owed = append(m.owed, owedHandle{handle: m.beatHandle})
		out = append(out, actForgetBeat{Handle: m.beatHandle})
	}
	if m.canary != 0 {
		m.owed = append(m.owed, owedHandle{handle: m.canary})
		out = append(out, actForgetBeat{Handle: m.canary})
	}
	m.beatHandle, m.canary, m.beatWait, m.beatTries = 0, 0, 0, 0
	for _, w := range m.waiters {
		for _, k := range w.keys {
			if _, done := w.results[k]; !done {
				w.results[k] = SumNotificationResult{Skipped: newError(CodeSessionDisconnected, "", ErrDisconnected)}
			}
		}
		for _, h := range w.handles {
			if _, done := w.codes[h]; !done {
				w.codes[h] = ReturnCodeNoErrors
			}
		}
	}
	return append(out, m.replies()...)
}

// exitReconciling cancels the worker in flight unless the session is closing,
// which waits for it; the keys it carried stay pending.
func (m *subsMachine) exitReconciling(_ time.Time) []action {
	if m.closing || !m.pass.busy {
		return nil
	}
	for _, k := range m.pass.chunk {
		if r := m.requested[k]; r != nil && !m.pass.got[k] {
			r.status = subPending
		}
	}
	m.owed = append(m.owed, ownedOf(m.pass.deleting)...)
	m.pass.chunk, m.pass.deleting, m.pass.busy, m.pass.queue = nil, nil, false, nil
	m.pass.beat, m.pass.canary = false, false
	return []action{actCancelWorker{}}
}

func ownedOf(hs []uint32) []owedHandle {
	out := make([]owedHandle, 0, len(hs))
	for _, h := range hs {
		out = append(out, owedHandle{handle: h})
	}
	return out
}
