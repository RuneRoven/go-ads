package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"time"
)

// The subs machine keeps the caller's requested subscriptions bound to PLC
// handles: passes add what is missing, the detector reports losses. Its grid:
//
// grid:begin
// subs: state | restore | suspend | add | delete | item | chunk done | delete done | beat | backoff | changed | pause | resume | orphan | cancel | close | beat done | released
// Suspended | restore -> Reconciling / restore | ignore | ErrDisconnected | unwant, owed | stale | stale | stale | stale | stale | wake | ignore | ignore | ignore | drop waiter | -> Closed | late: release | settle owed
// Converged | new gen -> Reconciling / new gen | -> Suspended | add -> Reconciling / add | unwant -> Reconciling / unwant | stale | stale | stale | loss, Observe -> Observing / detect -> Reconciling / detect | stale | changed -> Reconciling / changed | -> Paused | ignore | orphan -> Reconciling / orphan | drop waiter | -> Closed / -> Closing | late: release -> Reconciling / late: release | stale
// Reconciling | ignore | -> Suspended | merge ahead | unwant | stale / bind / status | stale / chunk; next / chunk; done -> Converged / chunk; done -> BackingOff | stale / deletes; next / deletes; done -> Converged / deletes; done -> BackingOff | detect; loss merged | stale | merge | -> Paused | ignore | queue | drop waiter | -> Closed / -> Closing | late: release / stale / beat; next / beat; done -> Converged / beat; done -> BackingOff | stale
// BackingOff | new gen -> Reconciling / new gen | -> Suspended | add -> Reconciling / add | unwant -> Reconciling / unwant | stale | stale | stale | detect; loss merged | retry -> Reconciling / retry | changed -> Reconciling / changed | -> Paused | ignore | queue | drop waiter | -> Closed / -> Closing | late: release | stale
// Paused | ignore | -> Suspended | pending: not in RUN | unwant | stale | stale | stale | re-arm | stale | wake | ignore | all suspect -> Reconciling | ignore | drop waiter | -> Closed / -> Closing | late: release | stale
// Observing | new gen -> Reconciling / new gen | -> Suspended | add -> Reconciling / add | unwant -> Reconciling / unwant | stale | stale | stale | beat back -> Converged / detect | stale | changed -> Reconciling / changed | -> Paused | ignore | orphan -> Reconciling / orphan | drop waiter | -> Closed / -> Closing | late: release -> Reconciling / late: release | stale
// Closing | ignore | ignore | errSessionClosed | errSessionClosed | stale / bind for release | stale / release / -> Closed | stale / release the rest / -> Closed | ignore | stale | ignore | ignore | ignore | ignore | drop waiter | wait | late: release / release / -> Closed | stale
// Closed | ignore | ignore | errSessionClosed | errSessionClosed | stale | stale | stale | stale | stale | ignore | ignore | ignore | ignore | drop waiter | closed already | stale | stale
// grid:end

type subsState int

const (
	subsSuspended subsState = iota + 1 // no connection
	subsConverged
	subsReconciling // a pass runs
	subsBackingOff
	subsPaused // the runtime is out of RUN
	subsObserving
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
	case subsObserving:
		return "Observing"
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
)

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
	Beats   uint64   // heartbeat samples seen so far
	Stalled []uint32 // live handles of cyclic subscriptions that stopped
	Blind   bool     // the transport is gone, so silence says nothing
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
	deletes  []uint32        // owed and suspect handles, released before any add (I2)
	queue    []subKey        // keys still to add, user keys first
	chunk    []subKey        // the chunk in flight
	chunkID  uint64          //
	size     int             // the next chunk's size
	sentAt   time.Time       // when the chunk in flight was sent
	deleting []uint32        // the delete in flight
	busy     bool            // a worker runs
	got      map[subKey]bool // keys of the chunk in flight that have a result
	beat     bool            // the heartbeat registration is in flight
	didUser  bool            // the pass added or deleted something of the caller's
}

// subsMachine is the extended state of the subs table.
type subsMachine struct {
	timers        fsmTimers
	pausedIn      ADSState // the runtime state that paused the table
	sinceRecovery int      // detector ticks since a recovery pass ended
	opts          subsOpts
	gen           uint64
	requested     map[subKey]*requestedSub
	live          map[uint32]subKey
	alias         map[uint32]subKey
	suspect       map[uint32]bool
	owed          []owedHandle
	pass          passPlan
	streak        recoveryStreak
	lastBeats     uint64
	quiet         int  // detector ticks without a beat
	silent        int  // silent windows in a row (Confirm)
	observed      bool // Observing logged its Error for this episode
	nextChunk     uint64
	waiters       map[uint64]*subsWaiter
	tally         deleteTally
	tries         map[uint32]int // connections an owed delete was tried on
	closeReqs     []uint64       // the Close calls waiting for Closed
	closing       bool           // set before Reconciling's Exit, so it keeps the worker
	pauseSaid     bool           // Paused logged its Info for this episode
	recovering    bool           // the pass in progress restores lost subscriptions
	partialSaid   bool           // a short restore was logged for this episode
	beatHandle    uint32         // the live heartbeat; 0 when there is none
	beatWait      int            // detector ticks before the beat is tried again
	beatTries     int            // failed beat registrations in a row
}

func newSubsMachine(opts subsOpts) *subsMachine {
	return &subsMachine{
		timers: fsmTimers{}, opts: opts,
		requested: map[subKey]*requestedSub{}, live: map[uint32]subKey{}, alias: map[uint32]subKey{},
		suspect: map[uint32]bool{}, waiters: map[uint64]*subsWaiter{}, tries: map[uint32]int{},
		streak: recoveryStreak{stableTicks: 2 * max(opts.baseTicks, 1)},
	}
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
	actAddBeat struct{ Gen uint64 }
	// actForgetBeat stops dispatch reading Handle as the beat, if it still is.
	actForgetBeat struct{ Handle uint32 }
)

func (actAddChunk) isAction()      {}
func (actAddBeat) isAction()       {}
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

// counts reports the requested set by status, for events and logs.
func (m *subsMachine) counts() (requested int, live int, pending int, failed int) {
	for _, r := range m.requested {
		switch r.status {
		case subLive:
			live++
		case subPending:
			pending++
		case subFailed, subDormant:
			failed++
		default:
		}
	}
	return len(m.requested), live, pending, failed
}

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

// beatWanted reports whether a pass should register the heartbeat now: it
// guards the caller's subscriptions, so only while there are some.
func (m *subsMachine) beatWanted() bool {
	return m.opts.heartbeat && m.beatHandle == 0 && m.beatWait == 0 && !m.pass.beat && len(m.requested) > 0
}

// dropBeat forgets a heartbeat that died with the subscriptions; its handle is
// released with them, so its number cannot be read as a beat once reused.
func (m *subsMachine) dropBeat() []action {
	if m.beatHandle == 0 {
		return nil
	}
	h := m.beatHandle
	m.suspect[h] = true
	m.beatHandle = 0
	return []action{actForgetBeat{Handle: h}}
}

// beatDone records the registration's outcome; a failure waits a backoff.
func (m *subsMachine) beatDone(ev subsEvent) []action {
	m.pass.beat, m.pass.busy = false, false
	if ev.Err != nil || ev.Handle == 0 {
		m.beatTries++
		m.beatWait = heartbeatAllowedTicks(m.opts.baseTicks, m.beatTries, m.opts.cycle, m.opts.ceiling)
		return nil
	}
	m.beatHandle, m.beatTries = ev.Handle, 0
	return nil // the worker published it as soon as the PLC answered
}

// wake gives dormant entries a fresh count: something happened that can
// change the PLC's answer.
func (m *subsMachine) wake() {
	for _, r := range m.requested {
		if r.status == subDormant {
			r.status, r.failures = subFailed, 0
		}
	}
}

// markSuspect marks the live handles of keys (all when keys is nil) for release
// and re-add on the next pass.
func (m *subsMachine) markSuspect(keys []subKey) []action {
	var out []action
	for h, k := range m.live {
		if keys != nil && !slices.Contains(keys, k) {
			continue
		}
		m.suspect[h] = true
		delete(m.live, h)
		out = append(out, actUnbind{Handle: h})
		if r := m.requested[k]; r != nil {
			r.status, r.handle = subPending, 0
		}
	}
	return out
}

// --- the pass ---

// planPass collects the deletes and the keys of a new pass; user keys already
// queued stay ahead.
func (m *subsMachine) planPass() {
	for _, o := range m.owed {
		m.pass.deletes = append(m.pass.deletes, o.handle)
		m.tries[o.handle] = o.tries
	}
	m.owed = nil
	for h := range m.suspect {
		m.pass.deletes = append(m.pass.deletes, h)
	}
	clear(m.suspect)
	var keys []subKey
	for k, r := range m.requested {
		if (r.status == subPending || r.status == subFailed) && !slices.Contains(m.pass.queue, k) {
			keys = append(keys, k)
		}
	}
	slices.Sort(keys)
	m.pass.queue = append(m.pass.queue, keys...)
	if m.pass.size == 0 {
		m.pass.size = subscribeChunk
	}
}

// next starts the pass's next piece of work, or returns nil when the pass is done.
func (m *subsMachine) next(now time.Time) []action {
	if len(m.pass.deletes) > 0 {
		m.pass.deleting, m.pass.deletes = m.pass.deletes, nil
		m.pass.busy = true
		m.pass.didUser = true
		return []action{actDeleteHandles{Gen: m.gen, Handles: m.pass.deleting}}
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

// current reports whether a worker result belongs to the work in flight.
func (m *subsMachine) current(ev subsEvent) bool {
	if ev.Gen != m.gen || !m.pass.busy {
		return false
	}
	switch ev.Kind {
	case subsKindItem, subsKindChunkDone:
		return ev.Chunk == m.pass.chunkID && m.pass.chunk != nil
	case subsKindDeleteDone:
		return m.pass.deleting != nil
	case subsKindBeatDone:
		return m.pass.beat
	default:
		return false
	}
}

// item records one add's outcome.
func (m *subsMachine) item(it subsItem) []action {
	m.pass.got[it.Key] = true
	r := m.requested[it.Key]
	if it.Err == nil {
		return m.bind(it.Key, r, it.Handle)
	}
	if r == nil {
		return nil
	}
	m.fill(it.Key, failResult(it.Err))
	r.err = it.Err
	if statusFor(it.Err) == subPending {
		r.status = subPending // retried; a pass that ends short says so once
		return nil
	}
	out := m.heldUntilClose(r)
	r.failures++
	r.status = subFailed
	if r.failures < resubscribeMaxAttempts {
		return out
	}
	r.status = subDormant
	return append(out, actLog{
		Level: slog.LevelError, Code: CodeSymbolNotFound, Err: it.Err,
		Msg:   "a subscription stopped being retried after its attempts were refused; it stays requested",
		Attrs: []any{"symbol", r.cfg.SymbolName, "attempts", r.failures},
	}, actEmit{Event: Event{Kind: EventSubscriptionsDormant, Count: 1, Err: newError(CodeSymbolNotFound, "", it.Err)}})
}

// heldUntilClose says once that an entry never bound stays requested: with no
// handle to name it, only Close removes it.
func (m *subsMachine) heldUntilClose(r *requestedSub) []action {
	if r.alias != 0 || r.saidHeld {
		return nil
	}
	r.saidHeld = true
	return []action{actLog{
		Level: slog.LevelError, Code: CodeNotifAddRefused, Err: r.err,
		Msg:   "a subscription was accepted but not bound; it stays requested and is retried until Close",
		Attrs: []any{"symbol", r.cfg.SymbolName},
	}}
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

// bind makes a successful add live, or releases it when the key was deleted
// meanwhile or its number would collide with another key's alias.
func (m *subsMachine) bind(key subKey, r *requestedSub, h uint32) []action {
	if r == nil {
		m.pass.deletes = append(m.pass.deletes, h)
		return nil
	}
	if other, taken := m.alias[h]; taken && other != key && r.alias == 0 {
		m.pass.deletes = append(m.pass.deletes, h)
		r.collisions++
		out := []action{actLog{
			Level: slog.LevelWarn, Code: CodeNotifAliasCollision,
			Msg:   "the PLC handed out a handle number the caller holds for another subscription; adding again",
			Attrs: []any{"symbol", r.cfg.SymbolName, "handle", h, "attempt", r.collisions},
		}}
		if r.collisions >= aliasCollisionTries {
			r.status = subPending
			m.fill(key, SumNotificationResult{Skipped: newError(CodeNotifAliasCollision, "", nil)})
			return out
		}
		m.pass.queue = append([]subKey{key}, m.pass.queue...)
		return out
	}
	r.status, r.handle, r.failures, r.collisions, r.err = subLive, h, 0, 0, nil
	if r.alias == 0 {
		r.alias = h
		m.alias[h] = key
	}
	m.live[h] = key
	m.fill(key, SumNotificationResult{Handle: r.alias})
	return []action{actBind{Handle: h, Key: key, Cfg: r.cfg}}
}

// chunkDone settles the chunk in flight: keys without a result were not
// attempted and stay pending. Then the next chunk is sized from this one.
func (m *subsMachine) chunkDone(now time.Time, ev subsEvent) {
	// Too many for this PLC in one request: send the unanswered keys again in
	// halves; the size halves each time, so this ends.
	if chunkTimedOut(ev.Err) && len(m.pass.chunk) > subscribeChunkMin {
		rest := slices.DeleteFunc(slices.Clone(m.pass.chunk), func(k subKey) bool { return m.pass.got[k] })
		m.pass.size = max(subscribeChunkMin, len(m.pass.chunk)/2)
		m.pass.queue = slices.Concat(rest, m.pass.queue)
		m.pass.chunk, m.pass.busy = nil, false
		return
	}
	for _, k := range m.pass.chunk {
		if m.pass.got[k] {
			continue
		}
		if r := m.requested[k]; r != nil {
			r.status = subPending
			r.err = notAttempted(ev.Err)
			m.fill(k, SumNotificationResult{Skipped: r.err})
		}
	}
	m.pass.size = nextSubscribeChunk(m.pass.size, now.Sub(m.pass.sentAt))
	m.pass.chunk, m.pass.busy = nil, false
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

// deleteDone counts the PLC's answers (I4) and keeps what no delete reached as
// owed for the next connection.
func (m *subsMachine) deleteDone(ev subsEvent) []action {
	var t deleteTally
	for _, h := range m.pass.deleting {
		code, answered := ev.Codes[h]
		if answered {
			t.add(code)
			delete(m.tries, h)
		}
		m.fillDelete(h, code)
	}
	m.tally.deleted += t.deleted
	m.tally.handleGone += t.handleGone
	m.tally.clientGone += t.clientGone
	m.pass.deleting, m.pass.busy = nil, false
	out := m.oweUnreached(ev.Unreached)
	out = append(out, actLog{
		Level: slog.LevelInfo, Code: CodeNotifHandlesReleased,
		Msg:   "released PLC notification handles",
		Attrs: []any{"deleted", t.deleted, "handleGone", t.handleGone, "clientGone", t.clientGone, "unreached", len(ev.Unreached)},
	})
	if t.clientGone > 0 {
		out = append(out, actEmit{Event: Event{
			Kind: EventClientDropped, Count: t.clientGone,
			Err: newError(CodeNotifClientUnknown, "", nil),
		}})
	}
	return out
}

// owedHandles lists the registrations owed to the PLC, for the conn worker to
// delete before the reload.
func (m *subsMachine) owedHandles() []uint32 {
	out := make([]uint32, 0, len(m.owed))
	for _, o := range m.owed {
		out = append(out, o.handle)
	}
	return out
}

// subsReleased settles the owed deletes the conn worker sent: answered ones
// are done, unreached ones cost a try (R-RECON-018).
func subsReleased(m *subsMachine, _ time.Time, ev subsEvent) []action {
	var t deleteTally
	var unreached []uint32
	keep := m.owed[:0]
	for _, o := range m.owed {
		if code, ok := ev.Codes[o.handle]; ok {
			t.add(code)
			delete(m.tries, o.handle)
			continue
		}
		if slices.Contains(ev.Unreached, o.handle) {
			m.tries[o.handle] = o.tries
			unreached = append(unreached, o.handle)
			continue
		}
		keep = append(keep, o)
	}
	m.owed = keep
	m.tally.deleted += t.deleted
	m.tally.handleGone += t.handleGone
	m.tally.clientGone += t.clientGone
	out := m.oweUnreached(unreached)
	return append(out, actLog{
		Level: slog.LevelInfo, Code: CodeNotifHandlesReleased,
		Msg:   "released the lost connection's notification handles",
		Attrs: []any{"deleted", t.deleted, "handleGone", t.handleGone, "clientGone", t.clientGone, "unreached", len(unreached)},
	})
}

// oweUnreached keeps deletes no request reached for the next connection; after
// owedTries connections they are left to the orphan path (R-RECON-018).
func (m *subsMachine) oweUnreached(hs []uint32) []action {
	notReached := newError(CodeNotifReleaseFailed, "", errors.New("no delete reached the PLC"))
	dropped := 0
	for _, h := range hs {
		for _, w := range m.waiters {
			if w.codes != nil && slices.Contains(w.handles, h) {
				w.err = notReached
			}
		}
		m.tries[h]++
		if m.tries[h] >= owedTries {
			delete(m.tries, h)
			dropped++
			continue
		}
		m.owed = append(m.owed, owedHandle{handle: h, tries: m.tries[h]})
	}
	if dropped == 0 {
		return nil
	}
	return []action{actLog{
		Level: slog.LevelWarn, Code: CodeNotifReleaseFailed,
		Msg:   "gave up deleting handles of an earlier connection; the orphan path deletes them if they stream",
		Attrs: []any{"handles", dropped},
	}}
}

// retryable reports whether an entry is left that a pass would add again.
func (m *subsMachine) retryable() bool {
	for _, r := range m.requested {
		if r.status == subPending || r.status == subFailed {
			return true
		}
	}
	return false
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

// lostOnce counts entries that were live once and have no handle now.
func (m *subsMachine) lostOnce() int {
	n := 0
	for _, r := range m.requested {
		if r.alias != 0 && r.status != subLive {
			n++
		}
	}
	return n
}

// --- waiters ---

// fill records key's result in every add waiting for it.
func (m *subsMachine) fill(key subKey, res SumNotificationResult) {
	for _, w := range m.waiters {
		if w.results == nil || !slices.Contains(w.keys, key) {
			continue
		}
		if _, done := w.results[key]; !done {
			w.results[key] = res
		}
	}
}

func (m *subsMachine) fillDelete(h uint32, code ReturnCode) {
	for _, w := range m.waiters {
		if named, ok := w.via[h]; ok {
			h = named
		}
		if w.codes == nil || !slices.Contains(w.handles, h) {
			continue
		}
		if _, done := w.codes[h]; !done {
			w.codes[h] = code
		}
	}
}

// replies answers every waiter whose outcome is complete.
func (m *subsMachine) replies() []action {
	// A pass registering the beat answers after it: the caller's data is
	// guarded from the moment its add returns.
	if m.pass.beat {
		return nil
	}
	var out []action
	ids := make([]uint64, 0, len(m.waiters))
	for id := range m.waiters {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		w := m.waiters[id]
		if w.results != nil && len(w.results) == len(w.keys) {
			res := make([]SumNotificationResult, len(w.keys))
			for i, k := range w.keys {
				res[i] = w.results[k]
			}
			out = append(out, actReply{ReqID: id, Results: res})
			delete(m.waiters, id)
		}
		if w.codes != nil && len(w.codes) == len(w.handles) {
			codes := make([]ReturnCode, len(w.handles))
			for i, h := range w.handles {
				codes[i] = w.codes[h]
			}
			out = append(out, actReply{ReqID: id, Codes: codes, Err: w.err})
			delete(m.waiters, id)
		}
	}
	return out
}

// failAll answers every waiter with err.
func (m *subsMachine) failAll(err error) []action {
	ids := make([]uint64, 0, len(m.waiters))
	for id := range m.waiters {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	out := make([]action, 0, len(ids))
	for _, id := range ids {
		out = append(out, actReply{ReqID: id, Err: err})
	}
	clear(m.waiters)
	return out
}

// --- caller commands ---

// accept records an add: a key already live is a duplicate and is not
// recorded; any other key is requested and will be added by the next pass.
func (m *subsMachine) accept(ev subsEvent) []action {
	w := &subsWaiter{results: map[subKey]SumNotificationResult{}}
	var mine []subKey
	for _, cfg := range ev.Configs {
		key := subKey(symbolKey(cfg.SymbolName))
		w.keys = append(w.keys, key)
		r := m.requested[key]
		switch {
		case r != nil && r.status == subLive:
			w.results[key] = SumNotificationResult{Skipped: newError(CodeNotifDuplicate, "", fmt.Errorf("symbol %q", cfg.SymbolName))}
			continue
		case r == nil:
			r = &requestedSub{status: subPending}
			m.requested[key] = r
		case r.status == subDormant:
			r.status, r.failures = subFailed, 0
		default:
		}
		r.cfg = cfg
		if !slices.Contains(mine, key) {
			mine = append(mine, key)
		}
	}
	m.waiters[ev.ReqID] = w
	rest := slices.DeleteFunc(m.pass.queue, func(k subKey) bool { return slices.Contains(mine, k) })
	m.pass.queue = slices.Concat(mine, rest)
	return m.replies()
}

func subsPause(m *subsMachine, _ time.Time, ev subsEvent) []action {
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

// unwant removes the keys a delete names (I3), queues their handles for
// release, and answers handles that name nothing of ours with a raw delete.
func (m *subsMachine) unwant(ev subsEvent) []action {
	w := &subsWaiter{handles: slices.Clone(ev.Handles), codes: map[uint32]ReturnCode{}, via: map[uint32]uint32{}}
	m.waiters[ev.ReqID] = w
	var out []action
	for _, h := range ev.Handles {
		key, isAlias := m.alias[h]
		if !isAlias {
			if k, live := m.live[h]; live {
				// A re-bind number is not a name (rule 4): released, the key stays.
				delete(m.live, h)
				if r := m.requested[k]; r != nil {
					r.status, r.handle = subPending, 0
				}
			}
			out = append(out, actUnbind{Handle: h})
			m.pass.deletes = append(m.pass.deletes, h)
			continue
		}
		r := m.requested[key]
		delete(m.alias, h)
		delete(m.requested, key)
		m.pass.queue = slices.DeleteFunc(m.pass.queue, func(k subKey) bool { return k == key })
		if r == nil || r.handle == 0 {
			w.codes[h] = ReturnCodeNoErrors
			continue
		}
		delete(m.live, r.handle)
		out = append(out, actUnbind{Handle: r.handle})
		m.pass.deletes = append(m.pass.deletes, r.handle)
		if r.handle != h {
			w.via[r.handle] = h // the caller hears the answer for the live number
		}
	}
	if len(m.requested) == 0 {
		out = append(out, actChannelFree{})
	}
	return append(out, m.replies()...)
}

// --- the detector ---

// beat runs one detector tick. It returns the keys lost and whether the loss is
// a silence of the whole set; nil keys means nothing was lost.
func (m *subsMachine) beat(snap beatSnapshot) (lost []subKey, silence bool) {
	if snap.Blind {
		return nil, false
	}
	if m.beatWait > 0 {
		m.beatWait--
	}
	m.sinceRecovery++
	// A stall soon after a recovery waits for the backoff window, as silence does.
	wait := 0
	if m.streak.failures > 0 {
		wait = heartbeatAllowedTicks(m.opts.baseTicks, m.streak.failures, m.opts.cycle, m.opts.ceiling)
	}
	// A quiet beat means the client is gone, not the data: silence handles that.
	// With no beat registered there is nothing to be quiet.
	beating := m.opts.heartbeat && m.beatHandle != 0
	beatQuiet := beating && snap.Beats == m.lastBeats
	stalled := false
	for _, h := range snap.Stalled {
		if k, ok := m.live[h]; ok && !beatQuiet {
			stalled = true
			if m.sinceRecovery >= wait {
				lost = append(lost, k)
			}
		}
	}
	if !beating || len(m.live) == 0 {
		m.lastBeats, m.quiet = snap.Beats, 0
		return lost, false
	}
	if snap.Beats != m.lastBeats {
		m.lastBeats, m.quiet, m.silent = snap.Beats, 0, 0
		if stalled {
			m.streak.unhealthyTick() // the beat flows, the data does not
		} else {
			m.streak.healthyTick()
		}
		return lost, false
	}
	m.quiet++
	m.streak.unhealthyTick()
	allowed := heartbeatAllowedTicks(m.opts.baseTicks, m.streak.failures, m.opts.cycle, m.opts.ceiling)
	if m.quiet < allowed {
		return lost, false
	}
	m.quiet = 0
	m.silent++
	if m.opts.mode == HeartbeatRecoveryConfirm && m.silent < 2 {
		return lost, false
	}
	m.silent = 0
	for _, k := range m.live {
		lost = append(lost, k)
	}
	slices.Sort(lost)
	return slices.Compact(lost), true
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
		return []action{emit} // Observing logs its own Error once per episode
	}
	return []action{actLog{Level: slog.LevelError, Code: code, Msg: msg, Attrs: attrs}, emit}
}

// --- the table ---

type subsCell = fsmCell[subsMachine, subsState, subsEvent]

// actVersionCallback runs the caller's version callback with Reason.
type actVersionCallback struct{ Reason Reason }

func (actVersionCallback) isAction() {}

func subsWith(label string, next subsState, do func(*subsMachine, time.Time, subsEvent) []action) []subsCell {
	return []subsCell{{Label: label, Next: next, Do: do}}
}

// subsWork moves to Reconciling after do when a pass has work, else to idle.
func subsWork(label string, idle subsState, do func(*subsMachine, time.Time, subsEvent) []action) []subsCell {
	return []subsCell{
		{
			Label: label + " -> Reconciling", Next: subsReconciling, Do: do,
			Guard: func(m *subsMachine, now time.Time, ev subsEvent) bool { return m.workAfter(now, ev, do) },
		},
		{Label: label, Next: idle, Do: do},
	}
}

// workAfter reports whether do would leave a pass with work, without effects:
// do runs on a copy of the extended state.
func (m *subsMachine) workAfter(now time.Time, ev subsEvent, do func(*subsMachine, time.Time, subsEvent) []action) bool {
	c := m.clone()
	if do != nil {
		do(c, now, ev)
	}
	return c.hasWork()
}

// clone copies the state a guard may run a Do on.
func (m *subsMachine) clone() *subsMachine {
	c := *m
	c.timers = maps.Clone(m.timers)
	c.requested = make(map[subKey]*requestedSub, len(m.requested))
	for k, r := range m.requested {
		rc := *r
		c.requested[k] = &rc
	}
	c.live, c.alias, c.suspect = maps.Clone(m.live), maps.Clone(m.alias), maps.Clone(m.suspect)
	c.owed = slices.Clone(m.owed)
	c.pass.deletes, c.pass.queue = slices.Clone(m.pass.deletes), slices.Clone(m.pass.queue)
	c.waiters = map[uint64]*subsWaiter{}
	c.tries = maps.Clone(m.tries)
	return &c
}

var (
	subsIgnore = []subsCell{{Label: "ignore"}}
	subsStale  = []subsCell{{Label: "stale"}}
	subsLate   = subsCell{Label: "stale", Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool { return !m.current(ev) }}
	// subsCancel drops a caller's waiter; what it asked for stays requested.
	subsCancel = subsWith("drop waiter", 0, func(m *subsMachine, _ time.Time, ev subsEvent) []action {
		delete(m.waiters, ev.ReqID)
		return nil
	})
	subsRefuse = subsWith("errSessionClosed", 0, func(_ *subsMachine, _ time.Time, ev subsEvent) []action {
		return []action{actReply{ReqID: ev.ReqID, Err: errSessionClosed}}
	})
	subsRefuseDown = subsWith("ErrDisconnected", 0, func(_ *subsMachine, _ time.Time, ev subsEvent) []action {
		return []action{actReply{ReqID: ev.ReqID, Err: newError(CodeSessionDisconnected, "", ErrDisconnected)}}
	})
)

func subsAccept(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.accept(ev) }
func subsUnwant(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.unwant(ev) }

// subsUnwantNow deletes offline: ours are owed to the next connection; a handle
// naming none of ours needs the PLC, so the request is refused.
func subsUnwantNow(m *subsMachine, _ time.Time, ev subsEvent) []action {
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

func subsChanged(m *subsMachine, _ time.Time, ev subsEvent) []action {
	m.wake()
	keys := ev.Keys
	if ev.All {
		keys = nil
	}
	return m.markSuspect(keys)
}

func subsOrphan(m *subsMachine, _ time.Time, ev subsEvent) []action {
	for _, h := range ev.Handles {
		if _, ours := m.live[h]; !ours && !slices.Contains(m.pass.deletes, h) {
			m.pass.deletes = append(m.pass.deletes, h)
		}
	}
	return nil
}

func subsRestore(m *subsMachine, _ time.Time, ev subsEvent) []action {
	m.gen = ev.Gen
	m.wake()
	return nil
}

// subsCloseOffline closes with no connection: owed deletes cannot go out.
func subsCloseOffline(m *subsMachine, _ time.Time, ev subsEvent) []action {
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

// subsClose goes to Closing, or to Closed with nothing in flight or held.
func subsClose() []subsCell {
	do := func(m *subsMachine, _ time.Time, ev subsEvent) []action {
		m.closeReqs, m.closing = append(m.closeReqs, ev.ReqID), true
		return nil
	}
	return []subsCell{
		{
			Label: "-> Closed", Next: subsClosed, Do: do,
			Guard: func(m *subsMachine, _ time.Time, _ subsEvent) bool { return !m.pass.busy && !m.holdsAny() },
		},
		{Label: "-> Closing", Next: subsClosing, Do: do},
	}
}

// holdsAny reports whether any registration is ours to release.
func (m *subsMachine) holdsAny() bool {
	return len(m.live) > 0 || len(m.owed) > 0 || len(m.suspect) > 0 || len(m.pass.deletes) > 0 || m.beatHandle != 0
}

// subsBeat runs the detector; a loss goes through the mode gate. Observe only
// reports it; the other modes release the lost handles and add them again.
func subsBeat(idle subsState) []subsCell {
	loss := func(m *subsMachine, now time.Time, ev subsEvent) []action {
		lost, silence := m.beat(ev.Beat)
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
		return append(out, m.markSuspect(lost)...)
	}
	observe := subsCell{
		Label: "loss, Observe -> Observing", Next: subsObserving, Do: loss,
		Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool {
			return m.opts.mode == HeartbeatRecoveryObserve && m.losesOn(ev.Beat)
		},
	}
	return slices.Concat([]subsCell{observe}, subsWork("detect", idle, loss))
}

// losesOn reports whether a tick with snap would report a loss; pure.
func (m *subsMachine) losesOn(snap beatSnapshot) bool {
	lost, _ := m.clone().beat(snap)
	return len(lost) > 0
}

// subsMerge runs do inside a pass: what it leaves to do joins the plan.
func subsMerge(label string, do func(*subsMachine, time.Time, subsEvent) []action) []subsCell {
	return subsWith(label, 0, func(m *subsMachine, now time.Time, ev subsEvent) []action {
		out := do(m, now, ev)
		m.planPass()
		return out
	})
}

// subsContinue starts the pass's next work, or ends the pass.
func subsContinue(label string, settle func(*subsMachine, time.Time, subsEvent) []action) []subsCell {
	return []subsCell{
		subsLate,
		{
			Label: label + "; next", Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
				out := settle(m, now, ev)
				out = append(out, m.next(now)...)
				return append(out, m.replies()...)
			},
			Guard: func(m *subsMachine, now time.Time, ev subsEvent) bool {
				c := m.clone()
				settle(c, now, ev)
				return c.moreWork()
			},
		},
		{
			Label: label + "; done -> Converged", Next: subsConverged,
			Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
				out := append(settle(m, now, ev), m.passEnded()...)
				return append(out, m.replies()...)
			},
			Guard: func(m *subsMachine, now time.Time, ev subsEvent) bool {
				c := m.clone()
				settle(c, now, ev)
				return !c.retryable()
			},
		},
		{Label: label + "; done -> BackingOff", Next: subsBackingOff, Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
			out := append(settle(m, now, ev), m.passEnded()...)
			return append(out, m.replies()...)
		}},
	}
}

// closeBeat ends the beat registration in flight at Close; its handle is
// released with the rest.
func (m *subsMachine) closeBeat(ev subsEvent) {
	m.pass.beat, m.pass.busy = false, false
	m.beatHandle = ev.Handle
}

// subsBeatLate releases a beat that came back too late to be used: a cancelled
// worker or an old connection registered it, and the PLC keeps pushing it.
var subsBeatLate = subsCell{
	Label: "late: release",
	Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool { return !m.current(ev) },
	Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
		if ev.Handle == 0 {
			return nil
		}
		m.suspect[ev.Handle] = true
		return []action{actForgetBeat{Handle: ev.Handle}}
	},
}

// subsBeatOrphan is subsBeatLate where no beat can be in flight.
var subsBeatOrphan = subsCell{Label: "late: release", Do: subsBeatLate.Do}

func subsBeatSettle(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.beatDone(ev) }

// subsItemDo records one result; callers are answered when the chunk ends, so
// the add's window is closed and its heartbeat in place by then.
func subsItemDo(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.item(ev.Item) }

func subsChunkSettle(m *subsMachine, now time.Time, ev subsEvent) []action {
	m.chunkDone(now, ev)
	return nil
}

func subsDeleteSettle(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.deleteDone(ev) }

// subsRelease starts the delete of everything the session holds, for Close.
func (m *subsMachine) release() []action {
	var hs []uint32
	for h := range m.live {
		hs = append(hs, h)
	}
	for _, o := range m.owed {
		hs = append(hs, o.handle)
	}
	for h := range m.suspect {
		hs = append(hs, h)
	}
	hs = append(hs, m.pass.deletes...)
	var out []action
	if m.beatHandle != 0 {
		hs = append(hs, m.beatHandle)
		out = append(out, actForgetBeat{Handle: m.beatHandle})
		m.beatHandle = 0
	}
	slices.Sort(hs)
	hs = slices.Compact(hs)
	clear(m.live)
	clear(m.suspect)
	m.owed, m.pass.deletes = nil, nil
	if len(hs) == 0 {
		return out
	}
	m.pass.deleting, m.pass.busy = hs, true
	return append(out, actUnbindAll{}, actDeleteHandles{Gen: m.gen, Handles: hs})
}

func subsDef() *fsmDef[subsMachine, subsState, subsEvent] {
	// Bind what a chunk in flight returns, then release it all with the rest.
	closingItem := []subsCell{subsLate, {Label: "bind for release", Do: subsItemDo}}
	closingChunk := []subsCell{
		subsLate,
		{
			Label: "release", Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
				m.chunkDone(now, ev)
				return m.release()
			},
			Guard: func(m *subsMachine, now time.Time, ev subsEvent) bool {
				c := m.clone()
				c.chunkDone(now, ev)
				return c.holdsAny()
			},
		},
		{Label: "-> Closed", Next: subsClosed, Do: subsChunkSettle},
	}
	// A beat registered while closing is released with everything else.
	closingBeat := []subsCell{
		{
			Label: "late: release", Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool { return !m.current(ev) },
			Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
				var out []action
				if ev.Handle != 0 {
					m.suspect[ev.Handle] = true
					out = append(out, actForgetBeat{Handle: ev.Handle})
				}
				if m.pass.busy {
					return out // released with the work in flight
				}
				return append(out, m.release()...)
			},
		},
		{
			Label: "release", Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
				m.closeBeat(ev)
				return m.release()
			},
			Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool {
				c := m.clone()
				c.closeBeat(ev)
				return c.holdsAny()
			},
		},
		{Label: "-> Closed", Next: subsClosed, Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
			m.closeBeat(ev)
			return nil
		}},
	}
	return &fsmDef[subsMachine, subsState, subsEvent]{
		Name: "subs",
		Kinds: []string{
			"restore", "suspend", "add", "delete", "item", "chunk done", "delete done",
			"beat", "backoff", "changed", "pause", "resume", "orphan", "cancel", "close",
			"beat done",
			"released",
		},
		StateName: subsState.String,
		KindOf:    func(e subsEvent) int { return e.Kind },
		TimerOf: func(e subsEvent) (timerKind, bool) {
			switch e.Kind {
			case subsKindBeat:
				return subsTimerBeat, true
			case subsKindBackoff:
				return subsTimerBackoff, true
			default:
				return 0, false
			}
		},
		Timers: func(m *subsMachine) fsmTimers { return m.timers },
		States: []fsmState[subsMachine, subsState, subsEvent]{
			{},
			subsSuspended: {
				Enter: (*subsMachine).enterSuspended,
				Rows: [][]subsCell{
					subsKindRestore:    subsWork("restore", subsConverged, subsRestore),
					subsKindSuspend:    subsIgnore,
					subsKindAdd:        subsRefuseDown,
					subsKindDelete:     subsWith("unwant, owed", 0, subsUnwantNow),
					subsKindItem:       subsStale,
					subsKindChunkDone:  subsStale,
					subsKindDeleteDone: subsStale,
					subsKindBeat:       subsStale,
					subsKindBackoff:    subsStale,
					subsKindChanged:    subsWith("wake", 0, subsChanged),
					subsKindPause:      subsIgnore,
					subsKindResume:     subsIgnore,
					subsKindOrphan:     subsIgnore,
					subsKindCancel:     subsCancel,
					subsKindClose:      subsWith("-> Closed", subsClosed, subsCloseOffline),
					subsKindBeatDone:   {subsBeatOrphan},
					subsKindReleased:   subsWith("settle owed", 0, subsReleased),
				},
			},
			subsConverged: {
				Enter: func(m *subsMachine, now time.Time) []action { return m.ensureBeat(now) },
				Rows:  subsIdleRows(subsConverged),
			},
			subsReconciling: {
				Enter: func(m *subsMachine, now time.Time) []action {
					m.planPass()
					return append(m.ensureBeat(now), m.next(now)...)
				},
				Exit: (*subsMachine).exitReconciling,
				Rows: [][]subsCell{
					subsKindRestore:    subsIgnore,
					subsKindSuspend:    subsWith("-> Suspended", subsSuspended, nil),
					subsKindAdd:        subsWith("merge ahead", 0, subsAccept),
					subsKindDelete:     subsWith("unwant", 0, subsUnwant),
					subsKindItem:       {subsLate, {Label: "bind / status", Do: subsItemDo}},
					subsKindChunkDone:  subsContinue("chunk", subsChunkSettle),
					subsKindDeleteDone: subsContinue("deletes", subsDeleteSettle),
					subsKindBeat:       subsWith("detect; loss merged", 0, subsMergeBeat),
					subsKindBackoff:    subsStale,
					subsKindChanged:    subsMerge("merge", subsChanged),
					subsKindPause:      subsWith("-> Paused", subsPaused, subsPause),
					subsKindResume:     subsIgnore,
					subsKindOrphan:     subsWith("queue", 0, subsOrphan),
					subsKindCancel:     subsCancel,
					subsKindClose:      subsClose(),
					subsKindBeatDone:   slices.Concat([]subsCell{subsBeatLate}, subsContinue("beat", subsBeatSettle)),
					subsKindReleased:   subsStale,
				},
			},
			subsBackingOff: {
				Enter: func(m *subsMachine, now time.Time) []action {
					ticks := heartbeatAllowedTicks(m.opts.baseTicks, m.streak.failures, m.opts.cycle, m.opts.ceiling)
					return []action{m.timers.arm(subsTimerBackoff, now.Add(time.Duration(ticks)*m.opts.cycle))}
				},
				Exit: func(m *subsMachine, _ time.Time) []action { return m.timers.stop(subsTimerBackoff) },
				Rows: subsIdleRows(subsBackingOff),
			},
			subsPaused: {
				Enter: func(m *subsMachine, _ time.Time) []action {
					if m.pauseSaid {
						return nil
					}
					m.pauseSaid = true
					return []action{actLog{
						Level: slog.LevelInfo, Code: CodeRuntimeNotRunning,
						Msg: "subscriptions wait for the PLC runtime to return to RUN",
					}}
				},
				Rows: [][]subsCell{
					subsKindRestore:    subsIgnore,
					subsKindSuspend:    subsWith("-> Suspended", subsSuspended, nil),
					subsKindAdd:        subsWith("pending: not in RUN", 0, func(m *subsMachine, _ time.Time, ev subsEvent) []action { return m.acceptPaused(ev) }),
					subsKindDelete:     subsWith("unwant", 0, subsUnwantNow),
					subsKindItem:       subsStale,
					subsKindChunkDone:  subsStale,
					subsKindDeleteDone: subsStale,
					subsKindBeat:       subsWith("re-arm", 0, func(m *subsMachine, now time.Time, _ subsEvent) []action { return []action{m.armBeat(now)} }),
					subsKindBackoff:    subsStale,
					subsKindChanged:    subsWith("wake", 0, subsChanged),
					subsKindPause:      subsIgnore,
					subsKindResume: subsWith("all suspect -> Reconciling", subsReconciling, func(m *subsMachine, _ time.Time, _ subsEvent) []action {
						m.pauseSaid = false
						return m.markSuspect(nil)
					}),
					subsKindOrphan:   subsIgnore,
					subsKindCancel:   subsCancel,
					subsKindClose:    subsClose(),
					subsKindBeatDone: {subsBeatOrphan},
					subsKindReleased: subsStale,
				},
			},
			subsObserving: {
				Enter: func(m *subsMachine, _ time.Time) []action {
					if m.observed {
						return nil
					}
					m.observed = true
					return []action{
						actLog{
							Level: slog.LevelError, Code: CodeNotifHeartbeatObserveOnly,
							Msg: "subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe))",
						},
						actVersionCallback{Reason: ReasonHeartbeatSilent},
					}
				},
				Rows: subsObservingRows(),
			},
			subsClosing: {
				Enter: func(m *subsMachine, _ time.Time) []action {
					out := append(m.timers.stop(subsTimerBeat), m.timers.stop(subsTimerBackoff)...)
					if m.pass.busy {
						return out // the chunk in flight is bound, then released (M2)
					}
					return append(out, m.release()...)
				},
				Rows: [][]subsCell{
					subsKindRestore:   subsIgnore,
					subsKindSuspend:   subsIgnore,
					subsKindAdd:       subsRefuse,
					subsKindDelete:    subsRefuse,
					subsKindItem:      closingItem,
					subsKindChunkDone: closingChunk,
					subsKindDeleteDone: {
						subsLate,
						{
							Label: "release the rest",
							Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool {
								c := m.clone()
								c.deleteDone(ev)
								return c.holdsAny()
							},
							Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
								return append(m.deleteDone(ev), m.release()...)
							},
						},
						{Label: "-> Closed", Next: subsClosed, Do: subsDeleteSettle},
					},
					subsKindBeat:    subsIgnore,
					subsKindBackoff: subsStale,
					subsKindChanged: subsIgnore,
					subsKindPause:   subsIgnore,
					subsKindResume:  subsIgnore,
					subsKindOrphan:  subsIgnore,
					subsKindCancel:  subsCancel,
					subsKindClose: {{Label: "wait", Do: func(m *subsMachine, _ time.Time, ev subsEvent) []action {
						m.closeReqs = append(m.closeReqs, ev.ReqID)
						return nil
					}}},
					subsKindBeatDone: closingBeat,
					subsKindReleased: subsStale,
				},
			},
			subsClosed: {
				Enter: func(m *subsMachine, _ time.Time) []action {
					out := append(m.failAll(errSessionClosed), m.timers.stop(subsTimerBeat)...)
					out = append(out, m.timers.stop(subsTimerBackoff)...)
					for _, id := range m.closeReqs {
						out = append(out, actReply{ReqID: id})
					}
					m.closeReqs = nil
					return out
				},
				Rows: [][]subsCell{
					subsKindRestore: subsIgnore, subsKindSuspend: subsIgnore, subsKindAdd: subsRefuse, subsKindDelete: subsRefuse,
					subsKindItem: subsStale, subsKindChunkDone: subsStale, subsKindDeleteDone: subsStale,
					subsKindBeat: subsStale, subsKindBackoff: subsStale, subsKindChanged: subsIgnore,
					subsKindPause: subsIgnore, subsKindResume: subsIgnore, subsKindOrphan: subsIgnore,
					subsKindCancel: subsCancel, subsKindBeatDone: subsStale, subsKindReleased: subsStale,
					subsKindClose: {{Label: "closed already", Do: func(_ *subsMachine, _ time.Time, ev subsEvent) []action {
						return []action{actReply{ReqID: ev.ReqID}}
					}}},
				},
			},
		},
	}
}

// subsIdleRows is the table of Converged and BackingOff: anything to do starts
// a pass, except a loss or change in BackingOff, which waits for the timer.
func subsIdleRows(self subsState) [][]subsCell {
	rows := [][]subsCell{
		subsKindRestore:    subsWork("new gen", self, subsRestore),
		subsKindSuspend:    subsWith("-> Suspended", subsSuspended, nil),
		subsKindAdd:        subsWork("add", self, subsAccept),
		subsKindDelete:     subsWork("unwant", self, subsUnwant),
		subsKindItem:       subsStale,
		subsKindChunkDone:  subsStale,
		subsKindDeleteDone: subsStale,
		subsKindBeat:       subsBeat(self),
		subsKindBackoff:    subsStale,
		subsKindChanged:    subsWork("changed", self, subsChanged),
		subsKindPause:      subsWith("-> Paused", subsPaused, subsPause),
		subsKindResume:     subsIgnore,
		subsKindOrphan:     subsWork("orphan", self, subsOrphan),
		subsKindCancel:     subsCancel,
		subsKindClose:      subsClose(),
		subsKindBeatDone:   subsWork("late: release", self, subsBeatOrphan.Do),
		subsKindReleased:   subsStale,
	}
	if self == subsBackingOff {
		rows[subsKindBeat] = subsWith("detect; loss merged", 0, subsMergeBeat)
		rows[subsKindOrphan] = subsWith("queue", 0, subsOrphan)
		rows[subsKindBeatDone] = []subsCell{subsBeatOrphan}
		rows[subsKindBackoff] = subsWork("retry", subsConverged, nil)
	}
	return rows
}

func subsObservingRows() [][]subsCell {
	rows := subsIdleRows(subsObserving)
	rows[subsKindBeat] = []subsCell{
		{
			Label: "beat back -> Converged", Next: subsConverged,
			Guard: func(m *subsMachine, _ time.Time, ev subsEvent) bool { return ev.Beat.Beats != m.lastBeats },
			Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
				m.beat(ev.Beat)
				m.observed = false
				return []action{m.armBeat(now)}
			},
		},
		{Label: "detect", Do: func(m *subsMachine, now time.Time, ev subsEvent) []action {
			m.beat(ev.Beat)
			return []action{m.armBeat(now)}
		}},
	}
	return rows
}

// subsMergeBeat runs the detector where a loss cannot start a pass of its own.
func subsMergeBeat(m *subsMachine, now time.Time, ev subsEvent) []action {
	lost, silence := m.beat(ev.Beat)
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
	m.lastBeats, m.quiet, m.silent = 0, 0, 0
	if m.beatHandle != 0 {
		m.owed = append(m.owed, owedHandle{handle: m.beatHandle})
		out = append(out, actForgetBeat{Handle: m.beatHandle})
	}
	m.beatHandle, m.beatWait, m.beatTries = 0, 0, 0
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
	m.pass.beat = false
	return []action{actCancelWorker{}}
}

func ownedOf(hs []uint32) []owedHandle {
	out := make([]owedHandle, 0, len(hs))
	for _, h := range hs {
		out = append(out, owedHandle{handle: h})
	}
	return out
}
