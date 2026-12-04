package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"time"
)

// subsFakePLC answers the workers the rig runs for the subs machine.
type subsFakePLC struct {
	next      uint32
	refuse    map[string]error // symbol -> the add's error
	numbers   []uint32         // handles to hand out first, in order
	hold      bool             // leave add chunks unanswered
	slowAbove int              // chunks larger than this time out with no result
	cutAfter  int              // chunks larger than this answer that many, then time out
	chunks    []int            // size of each add chunk, in order
	adds      []string
	deletes   []uint32
	deleteC   ReturnCode
	unreached bool     // deletes reach no PLC
	beats     []uint32 // heartbeat handles handed out, in order
	beatErr   error    // the next heartbeat registrations fail with this
}

// subsRig drives the subs table and runs its workers on a fake PLC at once.
type subsRig struct {
	t       *testing.T
	m       *subsMachine
	s       subsState
	now     time.Time
	plc     *subsFakePLC
	acts    []action
	replies map[uint64]actReply
	queue   []subsEvent
	held    []subsEvent // results of a held chunk
	req     uint64
}

func newSubsRig(t *testing.T, mode HeartbeatRecovery) *subsRig {
	opts := subsOpts{cycle: time.Second, baseTicks: 3, mode: mode, ceiling: 30 * time.Second, heartbeat: true}
	return &subsRig{
		t: t, m: newSubsMachine(opts), s: subsSuspended, now: time.Unix(1000, 0),
		plc: &subsFakePLC{next: 100, refuse: map[string]error{}}, replies: map[uint64]actReply{},
	}
}

func (r *subsRig) step(ev subsEvent) {
	r.run(r.m.handle(r.now, ev))
	r.s = r.m.state()
	r.drain()
}

// drain steps the worker results queued so far, and those they cause.
func (r *subsRig) drain() {
	for len(r.queue) > 0 {
		next := r.queue[0]
		r.queue = r.queue[1:]
		r.run(r.m.handle(r.now, next))
		r.s = r.m.state()
	}
}

func (r *subsRig) run(acts []action) {
	for _, a := range acts {
		r.acts = append(r.acts, a)
		switch a := a.(type) {
		case actLogUnexpected:
			r.t.Errorf("in %v: %s", r.m.state(), a.Reason)
		case actAddChunk:
			r.plc.chunks = append(r.plc.chunks, len(a.Configs))
			if r.plc.slowAbove > 0 && len(a.Configs) > r.plc.slowAbove {
				r.queue = append(r.queue, subsEvent{Kind: subsKindChunkDone, Gen: a.Gen, Chunk: a.Chunk, Err: context.DeadlineExceeded})
				continue
			}
			var out []subsEvent
			cut := r.plc.cutAfter > 0 && len(a.Configs) > r.plc.cutAfter
			for i, cfg := range a.Configs {
				if cut && i == r.plc.cutAfter {
					break
				}
				r.plc.adds = append(r.plc.adds, cfg.SymbolName)
				it := subsItem{Key: subKey(symbolKey(cfg.SymbolName)), Err: r.plc.refuse[cfg.SymbolName]}
				if it.Err == nil {
					it.Handle = r.plc.hand()
				}
				out = append(out, subsEvent{Kind: subsKindItem, Gen: a.Gen, Chunk: a.Chunk, Item: it})
			}
			done := subsEvent{Kind: subsKindChunkDone, Gen: a.Gen, Chunk: a.Chunk}
			if cut {
				done.Err = context.DeadlineExceeded
			}
			out = append(out, done)
			if r.plc.hold {
				r.held = append(r.held, out...)
				continue
			}
			r.queue = append(r.queue, out...)
		case actDeleteHandles:
			codes := map[uint32]ReturnCode{}
			var unreached []uint32
			for _, h := range a.Handles {
				if r.plc.unreached {
					unreached = append(unreached, h)
					continue
				}
				r.plc.deletes = append(r.plc.deletes, h)
				codes[h] = r.plc.deleteC
			}
			kind := subsKindDeleteDone
			if a.Release {
				kind = subsKindReleased
			}
			r.queue = append(r.queue, subsEvent{Kind: kind, Gen: a.Gen, Codes: codes, Unreached: unreached})
		case actAddBeat:
			done := subsEvent{Kind: subsKindBeatDone, Gen: a.Gen, Err: r.plc.beatErr, First: a.First}
			if done.Err == nil {
				done.Handle = 900 + uint32(len(r.plc.beats))
				r.plc.beats = append(r.plc.beats, done.Handle)
			}
			r.queue = append(r.queue, done)
		case actReply:
			r.replies[a.ReqID] = a
		default:
		}
	}
}

// lastBeatAdds counts registrations of the last beat, the one after the chunks.
func lastBeatAdds(r *subsRig) int {
	n := 0
	for _, a := range r.acts {
		if b, ok := a.(actAddBeat); ok && !b.First {
			n++
		}
	}
	return n
}

// actsOf counts the actions of type T so far.
func actsOf[T action](r *subsRig) int {
	n := 0
	for _, a := range r.acts {
		if _, ok := a.(T); ok {
			n++
		}
	}
	return n
}

func (p *subsFakePLC) hand() uint32 {
	if len(p.numbers) > 0 {
		h := p.numbers[0]
		p.numbers = p.numbers[1:]
		return h
	}
	p.next++
	return p.next
}

// release answers the chunk held back.
func (r *subsRig) release() {
	r.plc.hold = false
	r.queue, r.held = append(r.queue, r.held...), nil
	r.drain()
}

func (r *subsRig) restore(gen uint64) { r.step(subsEvent{Kind: subsKindRestore, Gen: gen}) }

func (r *subsRig) add(names ...string) actReply {
	r.t.Helper()
	r.req++
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange}
	}
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: cfgs})
	return r.replies[r.req]
}

func (r *subsRig) del(handles ...uint32) actReply {
	r.req++
	r.step(subsEvent{Kind: subsKindDelete, ReqID: r.req, Handles: handles})
	return r.replies[r.req]
}

// backoff lets the backoff timer fire.
func (r *subsRig) backoff() {
	r.t.Helper()
	at, ok := r.m.timers[subsTimerBackoff]
	if !ok {
		r.t.Fatalf("in %v no backoff is armed", r.s)
	}
	r.now = at
	r.step(subsEvent{Kind: subsKindBackoff})
}

// tick lets the detector timer fire with snap.
func (r *subsRig) tick(snap beatSnapshot) {
	r.t.Helper()
	at, ok := r.m.timers[subsTimerBeat]
	if !ok {
		r.t.Fatalf("in %v no detector tick is armed", r.s)
	}
	r.now = at
	r.step(subsEvent{Kind: subsKindBeat, Beat: snap})
}

func (r *subsRig) status(name string) subStatus {
	r.t.Helper()
	e := r.m.requested[subKey(symbolKey(name))]
	if e == nil {
		return 0
	}
	return e.status
}

func (r *subsRig) addsOf(name string) int {
	n := 0
	for _, a := range r.plc.adds {
		if a == name {
			n++
		}
	}
	return n
}

// fake PLC verdicts
var (
	errNotFound = ReturnCodeDeviceSymbolNoFound
	errLinkGone = newError(CodeTCPClosed, "", nil)
	errPoolFull = ReturnCodeDeviceNoMoreHandles
)

func TestSubsTableHasNoHoles(t *testing.T) {
	if holes := subsTable.Check(subsReceives); len(holes) > 0 {
		t.Errorf("subs table holes: %v", holes)
	}
}

// The detector tick lives across the connected states by design; Suspended,
// Closing and Closed stop it on Entry.
func TestSubsEntryStopsTheDetector(t *testing.T) {
	for _, st := range []subsState{subsSuspended, subsClosing, subsClosed} {
		m := newSubsMachine(subsOpts{cycle: time.Second, baseTicks: 3})
		m.timers.arm(subsTimerBeat, time.Unix(2000, 0))
		m.now = time.Unix(1000, 0)
		m.run(subsTable[st].Entry)
		if _, armed := m.timers[subsTimerBeat]; armed {
			t.Errorf("%v: Entry leaves the detector tick armed", st)
		}
	}
}

// BackingOff arms its timer on Entry and stops it on Exit.
func TestSubsBackoffTimerPaired(t *testing.T) {
	m := newSubsMachine(subsOpts{cycle: time.Second, baseTicks: 3})
	m.run(subsTable[subsBackingOff].Entry)
	if _, armed := m.timers[subsTimerBackoff]; !armed {
		t.Fatal("BackingOff Entry arms no backoff")
	}
	m.run(subsTable[subsBackingOff].Exit)
	if _, armed := m.timers[subsTimerBackoff]; armed {
		t.Error("BackingOff Exit leaves the backoff armed")
	}
}

func TestStatusFor_Table(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want subStatus
	}{
		{name: "symbol not found", err: ReturnCodeDeviceSymbolNoFound, want: subFailed},
		{name: "wrong size", err: ReturnCodeDeviceInvalidSize, want: subFailed},
		{name: "handle pool full", err: ReturnCodeDeviceNoMoreHandles, want: subPending},
		{name: "client unknown", err: ReturnCodeDeviceClientUnknown, want: subPending},
		{name: "handle invalid", err: ReturnCodeDeviceNotifyHandleInvalid, want: subPending},
		{name: "version changed", err: ReturnCodeDeviceSymbolVersionInvalid, want: subPending},
		{name: "link gone", err: errLinkGone, want: subPending},
		{name: "router full", err: newError(CodeRouterMemoryLow, "", nil), want: subPending},
		{name: "runtime not in RUN", err: AMSError{Code: ReturnCodeGlobalTargetPortNotFound}, want: subPending},
		{name: "coded not found", err: newError(CodeSymbolNotFound, "", ReturnCodeDeviceSymbolNoFound), want: subFailed},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := statusFor(tt.err); got != tt.want {
				t.Errorf("statusFor(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

func TestSubs_AddBindsAndRepliesWithHandle(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	rep := r.add("MAIN.a", "MAIN.b")
	if len(rep.Results) != 2 || rep.Results[0].Handle == 0 || rep.Results[1].Handle == 0 {
		t.Fatalf("reply = %+v, want two handles", rep)
	}
	if r.s != subsConverged || r.status("MAIN.a") != subLive {
		t.Errorf("state %v, MAIN.a %v; want Converged, live", r.s, r.status("MAIN.a"))
	}
}

// Validates: §3.3 first add. A refusal about the symbol is returned, and the
// entry stays requested with status failed.
func TestSubs_FirstAddPermanentFailureStaysRequested(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.gone"] = errNotFound
	rep := r.add("MAIN.gone")
	if len(rep.Results) != 1 || rep.Results[0].Error != ReturnCodeDeviceSymbolNoFound {
		t.Fatalf("reply = %+v, want the PLC's 0x710", rep)
	}
	if got := r.status("MAIN.gone"); got != subFailed {
		t.Errorf("status = %v, want failed", got)
	}
	if !slices.ContainsFunc(r.acts, func(a action) bool {
		l, ok := a.(actLog)
		return ok && l.Code == CodeNotifAddUnbound
	}) {
		t.Error("a never-bound entry was not logged at Error")
	}
}

func TestSubs_TransientFailureIsPendingAndRetried(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.a"] = errPoolFull
	rep := r.add("MAIN.a")
	if rep.Results[0].Error != ReturnCodeDeviceNoMoreHandles || r.status("MAIN.a") != subPending {
		t.Fatalf("reply %+v, status %v; want 0x716 and pending", rep, r.status("MAIN.a"))
	}
	if r.s != subsBackingOff {
		t.Fatalf("state = %v, want BackingOff", r.s)
	}
	delete(r.plc.refuse, "MAIN.a")
	r.backoff()
	if r.status("MAIN.a") != subLive || r.s != subsConverged {
		t.Errorf("after the backoff: status %v, state %v; want live, Converged", r.status("MAIN.a"), r.s)
	}
}

// A transient failure is retried; it is not logged per symbol at Error (the
// pass that ends short says so once).
func TestSubs_TransientFailureIsNotAnErrorPerSymbol(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.a"] = errLinkGone
	r.plc.refuse["MAIN.b"] = errLinkGone
	r.add("MAIN.a", "MAIN.b")
	for _, a := range r.acts {
		if l, ok := a.(actLog); ok && l.Level == slog.LevelError && slices.Contains(l.Attrs, any("symbol")) {
			t.Errorf("transient failure logged per symbol at Error: %s %v", l.Code, l.Attrs)
		}
	}
}

// Validates: §3.3. Three refused attempts make an entry dormant, which keeps it
// requested but stops retrying; a pending failure never counts.
func TestSubs_FailedGoesDormantAfterThreeAttempts(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.gone"] = errNotFound
	r.add("MAIN.gone")
	r.backoff()
	r.backoff()
	if got := r.status("MAIN.gone"); got != subDormant {
		t.Fatalf("after 3 attempts: status %v, want dormant", got)
	}
	if r.s != subsConverged {
		t.Errorf("state = %v, want Converged: nothing left to retry", r.s)
	}
	if n := r.addsOf("MAIN.gone"); n != 3 {
		t.Errorf("the PLC saw %d adds, want 3", n)
	}
	if !slices.ContainsFunc(r.acts, func(a action) bool { e, ok := a.(actEmit); return ok && e.Event.Kind == EventSubscriptionsDormant }) {
		t.Error("no EventSubscriptionsDormant")
	}
}

func TestSubs_PendingNeverCountsTowardThree(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.a"] = errPoolFull
	r.add("MAIN.a")
	for range 6 {
		r.backoff()
	}
	if got := r.status("MAIN.a"); got != subPending {
		t.Errorf("after 7 transient failures: status %v, want pending", got)
	}
}

// Dormant entries get a fresh count on any event that can change the PLC's
// answer: an online change, a reload, a new connection, or subscribing again.
func TestSubs_DormantResumes(t *testing.T) {
	wakes := []struct {
		name string
		wake func(r *subsRig)
	}{
		{name: "online change", wake: func(r *subsRig) {
			r.step(subsEvent{Kind: subsKindChanged, Keys: []subKey{"main.gone"}})
		}},
		{name: "reload", wake: func(r *subsRig) { r.step(subsEvent{Kind: subsKindChanged, All: true}) }},
		{name: "reconnect", wake: func(r *subsRig) {
			r.step(subsEvent{Kind: subsKindSuspend})
			r.restore(2)
		}},
		{name: "resubscribe", wake: func(r *subsRig) { r.add("MAIN.gone") }},
		{name: "new connection without a drop", wake: func(r *subsRig) { r.restore(2) }},
	}
	for _, w := range wakes {
		t.Run(w.name, func(t *testing.T) {
			r := newSubsRig(t, HeartbeatRecoveryImmediate)
			r.restore(1)
			r.plc.refuse["MAIN.gone"] = errNotFound
			r.add("MAIN.gone")
			r.backoff()
			r.backoff()
			delete(r.plc.refuse, "MAIN.gone")
			w.wake(r)
			if got := r.status("MAIN.gone"); got != subLive {
				t.Errorf("after %s: status %v, want live", w.name, got)
			}
		})
	}
}

func TestSubs_DuplicateOnlyWhenLive(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	if rep := r.add("MAIN.a"); !errors.Is(rep.Results[0].Skipped, ErrNotificationDuplicate) {
		t.Errorf("second add of a live key = %+v, want a duplicate", rep)
	}
	r.plc.refuse["MAIN.b"] = errPoolFull
	r.add("MAIN.b")
	delete(r.plc.refuse, "MAIN.b")
	if rep := r.add("MAIN.b"); rep.Results[0].Skipped != nil || rep.Results[0].Handle == 0 {
		t.Errorf("subscribing a pending key again = %+v, want it added", rep)
	}
}

// Validates: I3, I5. Only a delete removes a key, and the first handle the
// caller saw names it after any number of recoveries.
func TestSubs_DeleteByFirstHandleAfterRecovery(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	first := r.add("MAIN.a").Results[0].Handle
	for gen := uint64(2); gen < 5; gen++ {
		r.step(subsEvent{Kind: subsKindSuspend})
		r.restore(gen)
	}
	live := r.m.requested["main.a"].handle
	if live == first {
		t.Fatalf("the fake PLC reused handle %d; the test needs a new number", first)
	}
	rep := r.del(first)
	if rep.Err != nil || len(rep.Codes) != 1 {
		t.Fatalf("delete by the first handle = %+v", rep)
	}
	if r.status("MAIN.a") != 0 {
		t.Error("the key is still requested after its delete")
	}
	if !slices.Contains(r.plc.deletes, live) {
		t.Errorf("the live handle %d was not released; deletes %v", live, r.plc.deletes)
	}
}

// A delete while down removes our own entry; a foreign number needs the PLC,
// so the caller hears ErrDisconnected and nothing is queued for later.
func TestSubs_DeleteWhileDownRefusesForeignHandle(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	ours := r.add("MAIN.a").Results[0].Handle
	r.step(subsEvent{Kind: subsKindSuspend})
	const foreign = 0xBEEF
	rep := r.del(ours, foreign)
	if !errors.Is(rep.Err, ErrDisconnected) {
		t.Errorf("delete with a foreign handle while down: err = %v, want ErrDisconnected", rep.Err)
	}
	if r.status("MAIN.a") != 0 {
		t.Error("our own entry is still requested")
	}
	r.restore(2)
	if slices.Contains(r.plc.deletes, foreign) {
		t.Errorf("the refused foreign handle was deleted later: %v", r.plc.deletes)
	}
}

// Validates: I2. Handles owed from an earlier connection are deleted before
// the new connection's first add.
func TestPass_OwedDeletedBeforeFirstAdd(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	old := r.add("MAIN.a").Results[0].Handle
	r.step(subsEvent{Kind: subsKindSuspend})
	r.acts = nil
	r.restore(2)
	var order []string
	for _, a := range r.acts {
		switch a := a.(type) {
		case actDeleteHandles:
			if slices.Contains(a.Handles, old) {
				order = append(order, "delete")
			}
		case actAddChunk:
			order = append(order, "add")
		default:
		}
	}
	if !slices.Equal(order, []string{"delete", "add"}) {
		t.Errorf("order on the new connection = %v, want delete before add", order)
	}
}

// R-RECON-018: owed deletes the release sent early are not sent again; an
// unreached one stays owed and costs a try.
func TestPass_EarlyReleaseSettlesOwed(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.m.owed = []owedHandle{{handle: 1}, {handle: 2}, {handle: 3, tries: owedTries - 1}}
	r.m.handle(r.now, subsEvent{Kind: subsKindRelease}) // answered below
	r.step(subsEvent{Kind: subsKindReleased, Codes: map[uint32]ReturnCode{1: ReturnCodeNoErrors}, Unreached: []uint32{2, 3}})
	if want := []owedHandle{{handle: 2, tries: 1}}; !slices.Equal(r.m.owed, want) {
		t.Errorf("owed after the early release = %v, want %v (3 is out of tries)", r.m.owed, want)
	}
	r.acts = nil
	r.restore(1)
	var deleted []uint32
	for _, a := range r.acts {
		if d, ok := a.(actDeleteHandles); ok {
			deleted = append(deleted, d.Handles...)
		}
	}
	if !slices.Equal(deleted, []uint32{2}) {
		t.Errorf("the pass deletes %v, want only the unreached 2", deleted)
	}
}

// Validates: H1. A chunk that fails keeps the chunks committed before it; the
// failed keys stay requested and pending.
func TestPass_FailedChunkKeepsCommitted(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.m.pass.size = 2
	r.plc.hold = true
	r.req++
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: []NotificationConfig{
		{SymbolName: "A.1"}, {SymbolName: "A.2"}, {SymbolName: "A.3"}, {SymbolName: "A.4"},
	}})
	// Answer the first chunk; the second is sent and held.
	r.queue, r.held = r.held, nil
	r.drain()
	second := r.m.pass.chunkID
	r.held = nil
	r.step(subsEvent{Kind: subsKindChunkDone, Gen: 1, Chunk: second, Err: errLinkGone})
	for _, n := range []string{"A.1", "A.2"} {
		if r.status(n) != subLive {
			t.Errorf("%s: %v, want live: a later chunk's failure undid it", n, r.status(n))
		}
	}
	for _, n := range []string{"A.3", "A.4"} {
		if r.status(n) != subPending {
			t.Errorf("%s: %v, want pending", n, r.status(n))
		}
	}
}

// Validates: H1. A caller's add during a recovery pass is merged, and survives
// the pass.
func TestPass_UserAddDuringPassSurvives(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.plc.hold = true
	r.step(subsEvent{Kind: subsKindChanged, All: true})
	if r.s != subsReconciling {
		t.Fatalf("state = %v, want Reconciling", r.s)
	}
	r.req++
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: []NotificationConfig{{SymbolName: "MAIN.b"}}})
	r.plc.hold = false
	r.release()
	if r.status("MAIN.a") != subLive || r.status("MAIN.b") != subLive {
		t.Errorf("after the pass: a %v, b %v; want both live", r.status("MAIN.a"), r.status("MAIN.b"))
	}
	if rep, ok := r.replies[r.req]; !ok || rep.Results[0].Handle == 0 {
		t.Errorf("the caller's add got %+v, want its handle", rep)
	}
}

// Validates: I1. A live number is deleted only by a delete of its subscription.
func TestPass_LiveNumberNeverDeleted(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	a := r.add("MAIN.a").Results[0].Handle
	r.plc.refuse["MAIN.b"] = errPoolFull
	r.add("MAIN.b")
	for range 3 {
		r.backoff()
	}
	if slices.Contains(r.plc.deletes, a) {
		t.Errorf("live handle %d was deleted by a pass for another key", a)
	}
}

func TestRecovery_SilenceReAddsInImmediate(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	before := r.addsOf("MAIN.a")
	for range 3 + 1 { // a window, then the tick after the runtime poll
		r.tick(beatSnapshot{Beats: 0})
	}
	if r.addsOf("MAIN.a") != before+1 {
		t.Errorf("silence: %d adds, want one re-add", r.addsOf("MAIN.a")-before)
	}
}

// Validates: H4, Q2. Observe reports a loss and never re-adds for it, from
// silence or a stall; a reconnect still restores everything.
func TestRecovery_ObserveNeverReAddsOnLoss(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryObserve)
	r.restore(1)
	h := r.add("MAIN.a").Results[0].Handle
	before := r.addsOf("MAIN.a")
	r.tick(beatSnapshot{Stalled: []uint32{h}})
	for range 6 {
		r.tick(beatSnapshot{Beats: 0})
	}
	if r.addsOf("MAIN.a") != before || len(r.plc.deletes) != 0 {
		t.Errorf("Observe re-added %d times and deleted %v", r.addsOf("MAIN.a")-before, r.plc.deletes)
	}
	if r.s != subsConverged {
		t.Errorf("state = %v, want Converged", r.s)
	}
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2)
	if r.addsOf("MAIN.a") != before+1 {
		t.Error("Observe did not restore after a reconnect")
	}
}

func TestRecovery_ConfirmNeedsTwoWindows(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryConfirm)
	r.restore(1)
	r.add("MAIN.a")
	before := r.addsOf("MAIN.a")
	for range 3 {
		r.tick(beatSnapshot{Beats: 0})
	}
	if r.addsOf("MAIN.a") != before {
		t.Fatal("Confirm re-added after one silent window")
	}
	for range 3 + 1 { // the second window, then the tick after the runtime poll
		r.tick(beatSnapshot{Beats: 0})
	}
	if r.addsOf("MAIN.a") != before+1 {
		t.Errorf("Confirm: %d re-adds after two windows, want 1", r.addsOf("MAIN.a")-before)
	}
}

// Validates: §5.3 rule 2. A first bind that returns another key's alias is
// released and added again; three in a row leave the key pending.
func TestAlias_CollisionAtFirstBindReAdds(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	a := r.add("MAIN.a").Results[0].Handle
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2) // MAIN.a re-binds under a new number; a stays its alias
	r.plc.numbers = []uint32{a}
	rep := r.add("MAIN.b")
	if b := rep.Results[0].Handle; b == 0 || b == a {
		t.Errorf("MAIN.b got %d, want a number other than MAIN.a's alias %d", b, a)
	}
	if !slices.Contains(r.plc.deletes, a) {
		t.Error("the colliding registration was not released")
	}
}

func TestAlias_ThreeCollisionsLeavePending(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	a := r.add("MAIN.a").Results[0].Handle
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2)
	r.plc.numbers = []uint32{a, a, a}
	rep := r.add("MAIN.b")
	if !errors.Is(rep.Results[0].Skipped, CodeNotifAliasCollision) || r.status("MAIN.b") != subPending {
		t.Errorf("after 3 collisions: %+v, status %v; want alias_collision and pending", rep, r.status("MAIN.b"))
	}
}

// Validates: §5.3 rule 4. A re-bind number the caller never saw is not a name:
// deleting it releases that registration and the key stays requested.
func TestAlias_RebindNumberIsNotAName(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2)
	rebind := r.m.requested["main.a"].handle
	r.del(rebind)
	if r.status("MAIN.a") == 0 {
		t.Error("deleting a re-bind number removed the key")
	}
}

// Validates: M2. Close waits for the chunk in flight, binds it, and releases it
// with everything else the session holds.
func TestSubsClose_ReleasesChunkInFlight(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	a := r.add("MAIN.a").Results[0].Handle
	r.plc.hold = true
	r.req++
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: []NotificationConfig{{SymbolName: "MAIN.b"}}})
	r.req++
	closeReq := r.req
	r.step(subsEvent{Kind: subsKindClose, ReqID: closeReq})
	if r.s != subsClosing {
		t.Fatalf("state = %v, want Closing while the chunk is in flight", r.s)
	}
	r.release()
	if r.s != subsClosed {
		t.Fatalf("state = %v, want Closed", r.s)
	}
	b := r.m.requested["main.b"].alias
	for _, h := range []uint32{a, b} {
		if !slices.Contains(r.plc.deletes, h) {
			t.Errorf("handle %d not released on Close; deletes %v", h, r.plc.deletes)
		}
	}
	if _, ok := r.replies[closeReq]; !ok {
		t.Error("the Close was not answered")
	}
}

// Every Close is answered: one arriving while Closing waits for Closed, one
// after Closed returns at once.
func TestSubsClose_EveryCloseAnswered(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.plc.hold = true
	r.req++
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: []NotificationConfig{{SymbolName: "MAIN.b"}}})
	first, second, third := r.req+1, r.req+2, r.req+3
	r.req += 3
	r.step(subsEvent{Kind: subsKindClose, ReqID: first})
	r.step(subsEvent{Kind: subsKindClose, ReqID: second})
	r.release()
	r.step(subsEvent{Kind: subsKindClose, ReqID: third})
	for _, id := range []uint64{first, second, third} {
		if _, ok := r.replies[id]; !ok {
			t.Errorf("Close %d not answered", id)
		}
	}
}

func TestSubs_PausedAddIsPendingAndResumes(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.step(subsEvent{Kind: subsKindPause})
	rep := r.add("MAIN.a")
	if !errors.Is(rep.Results[0].Skipped, ErrRuntimeNotRunning) || len(r.plc.adds) != 0 {
		t.Fatalf("add while paused = %+v, adds %v; want not-running and no add", rep, r.plc.adds)
	}
	r.step(subsEvent{Kind: subsKindResume})
	if r.status("MAIN.a") != subLive {
		t.Errorf("after resume: %v, want live", r.status("MAIN.a"))
	}
}

func TestSubs_StaleResultsDropped(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.hold = true
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2) // re-adds on gen 2, held too
	stale := r.held[:2]
	r.held = r.held[2:]
	r.queue = append(r.queue, stale...)
	r.drain()
	if r.status("MAIN.a") == subLive {
		t.Error("a result from connection 1 bound the key on connection 2")
	}
}

// logsOf returns the actLog records the rig saw with code.
func (r *subsRig) logsOf(code Code) []actLog {
	var out []actLog
	for _, a := range r.acts {
		if l, ok := a.(actLog); ok && l.Code == code {
			out = append(out, l)
		}
	}
	return out
}

// B22: every collapse loses the caller's data, so each one is an Error; a
// stall names a symbol.
func TestRecovery_LossLogsErrorEveryCollapse(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	for range 3 + 1 + 6 + 1 { // a window, the poll's tick; the second backed off to 6 ticks
		r.tick(beatSnapshot{Beats: 0})
	}
	silent := append(r.logsOf(CodeNotifHeartbeatSilent), r.logsOf(CodeNotifDroppedAfterRestore)...)
	if len(silent) != 2 || silent[0].Level != slog.LevelError || silent[1].Level != slog.LevelError {
		t.Errorf("silence records %+v, want two at Error", silent)
	}
	live := r.m.requested[subKey(symbolKey("MAIN.a"))].handle
	for b := range uint64(r.m.streak.stableTicks) { // healthy again; a stall right away waits
		r.tick(beatSnapshot{Beats: 10 + b})
	}
	r.tick(beatSnapshot{Beats: 99, Stalled: []uint32{live}})
	if stalled := r.logsOf(CodeNotifCyclicStalled); len(stalled) != 1 || stalled[0].Level != slog.LevelError {
		t.Errorf("stall records %+v, want one at Error", stalled)
	}
}

// A pass that leaves an entry that was live once without its handle reports
// it at Error, once per episode.
func TestPass_EndingShortLogsPartialOnce(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a", "MAIN.b")
	r.plc.refuse["MAIN.b"] = ReturnCodeDeviceNoMoreHandles
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2)
	for range 3 {
		r.backoff()
	}
	partial := r.logsOf(CodeNotifResubscribePartial)
	if len(partial) != 1 || partial[0].Level != slog.LevelError {
		t.Errorf("partial records %+v, want one at Error", partial)
	}
}

// A chunk the PLC did not answer in time, with nothing bound, goes out again in
// halves down to the smallest chunk; the caller waits for the outcome.
func TestPass_TimedOutChunkIsSentAgainSmaller(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.slowAbove = subscribeChunkMin
	names := make([]string, subscribeChunk)
	for i := range names {
		names[i] = fmt.Sprintf("MAIN.n%d", i)
	}
	rep := r.add(names...)
	want := []int{subscribeChunk, subscribeChunk / 2, subscribeChunkMin, subscribeChunkMin, subscribeChunkMin, subscribeChunkMin}
	if !slices.Equal(r.plc.chunks, want) {
		t.Errorf("chunk sizes %v, want %v", r.plc.chunks, want)
	}
	for i, res := range rep.Results {
		if res.Skipped != nil || res.Handle == 0 {
			t.Fatalf("result %d = %+v, want bound", i, res)
		}
	}
}

// A chunk that times out partway sends its unanswered keys again at half size
// in the same pass, so the caller sees them bound (R-NOT-033).
func TestPass_PartlyAnsweredTimeoutSendsTheRestAgain(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.cutAfter = 84
	names := make([]string, subscribeChunk)
	for i := range names {
		names[i] = fmt.Sprintf("MAIN.n%d", i)
	}
	rep := r.add(names...)
	if want := []int{subscribeChunk, subscribeChunk - 84}; !slices.Equal(r.plc.chunks, want) {
		t.Errorf("chunk sizes %v, want %v", r.plc.chunks, want)
	}
	for i, res := range rep.Results {
		if res.Skipped != nil || res.Handle == 0 {
			t.Fatalf("result %d = %+v, want bound", i, res)
		}
	}
}

// A stall soon after a re-add waits for the backoff window, as silence does:
// re-adding every stall at once kept a TwinCAT 2 dropping its client.
func TestRecovery_RepeatedStallBacksOff(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	beats := uint64(1)
	stall := func() {
		beats++
		r.tick(beatSnapshot{Beats: beats, Stalled: []uint32{r.m.requested["main.a"].handle}})
	}
	healthy := func() {
		beats++
		r.tick(beatSnapshot{Beats: beats})
	}
	stall() // the first stall is re-added at once
	if n := r.addsOf("MAIN.a"); n != 2 {
		t.Fatalf("%d adds after the first stall, want 2", n)
	}
	stall() // stalled again right after the re-add
	if n := r.addsOf("MAIN.a"); n != 2 {
		t.Fatalf("%d adds after a stall right after the re-add, want 2 (wait for the backoff)", n)
	}
	for range r.m.opts.baseTicks * 2 {
		healthy()
	}
	stall()
	if n := r.addsOf("MAIN.a"); n != 3 {
		t.Errorf("%d adds once the backoff window passed, want 3", n)
	}
}

// When the beat stops too, a stall is a dead client, not a data stall: it must
// end as silence so the beat is added again (a TwinCAT 2 drops both at once).
func TestRecovery_StallWithQuietBeatIsSilence(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	beats := uint64(1)
	silences := func() int {
		return len(r.logsOf(CodeNotifHeartbeatSilent)) + len(r.logsOf(CodeNotifDroppedAfterRestore))
	}
	for i := 0; i < 100 && silences() == 0; i++ {
		r.tick(beatSnapshot{Beats: beats}) // client dropped: re-added after the silence
	}
	for range 3 {
		beats++
		r.tick(beatSnapshot{Beats: beats})
	}
	stalls, before := len(r.logsOf(CodeNotifCyclicStalled)), silences()
	for i := 0; i < 200 && silences() == before; i++ {
		r.tick(beatSnapshot{Beats: beats, Stalled: []uint32{r.m.requested["main.a"].handle}})
	}
	if n := len(r.logsOf(CodeNotifCyclicStalled)); n != stalls {
		t.Errorf("%d cyclic-stall reports while the beat was quiet, want none", n-stalls)
	}
	if silences() == before {
		t.Error("no silence reported for a quiet beat with stalled data")
	}
}

// The beat is a registration of the table: it goes last in a pass, after the
// caller's adds (a CX7000 dropped its registrations when it came first at RUN),
// and only one is ever made while it lives.
func TestSys_BeatRegisteredAfterTheChunks(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	beat, chunk := -1, -1
	for i, a := range r.acts {
		switch a := a.(type) {
		case actAddBeat:
			if beat < 0 && !a.First {
				beat = i
			}
		case actAddChunk:
			if chunk < 0 {
				chunk = i
			}
		default:
		}
	}
	if beat < 0 || chunk < 0 || beat < chunk {
		t.Fatalf("beat add at %d, first chunk at %d; want the beat after the chunks", beat, chunk)
	}
	r.add("MAIN.b")
	if n := lastBeatAdds(r); n != 1 {
		t.Errorf("%d beat registrations for two adds, want 1", n)
	}
	if !slices.Contains(r.plc.beats, r.m.beatHandle) || r.m.beatHandle == r.m.canary {
		t.Errorf("table holds beat %d of %v (first beat %d); want the last registered", r.m.beatHandle, r.plc.beats, r.m.canary)
	}
}

// A silence means the beat died with the rest: its handle is deleted and the
// recovery pass registers a new one.
func TestSys_SilenceDropsAndReAddsTheBeat(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	old := r.m.beatHandle
	for i := 0; i < 100 && len(r.logsOf(CodeNotifHeartbeatSilent)) == 0; i++ {
		r.tick(beatSnapshot{Beats: 0})
	}
	if !slices.Contains(r.plc.deletes, old) {
		t.Errorf("deletes %v, want the dead beat %d", r.plc.deletes, old)
	}
	if n := lastBeatAdds(r); n != 2 {
		t.Errorf("%d beat registrations, want 2 (first, after the silence)", n)
	}
	if r.m.beatHandle == old || r.m.beatHandle == 0 {
		t.Errorf("beat %d after the recovery, want a new one", r.m.beatHandle)
	}
}

// A drop leaves the beat owed like the caller's handles: the next connection
// deletes it before any add, once, and registers a new one.
func TestSys_DropOwesTheBeat(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	old := r.m.beatHandle
	r.acts = nil
	r.step(subsEvent{Kind: subsKindSuspend})
	if n := actsOf[actForgetBeat](r); n != 2 {
		t.Errorf("%d beat forgets on the drop, want 2 (first and last beat)", n)
	}
	r.restore(2)
	n := 0
	for _, h := range r.plc.deletes {
		if h == old {
			n++
		}
	}
	if n != 1 {
		t.Errorf("old beat %d deleted %d times on the new connection, want once (deletes %v)", old, n, r.plc.deletes)
	}
	if r.m.beatHandle == 0 || r.m.beatHandle == old {
		t.Errorf("beat %d after the restore, want a new one", r.m.beatHandle)
	}
}

// Out of RUN the beat is dead (a runtime restart reuses its number on TC3);
// it comes back with the Resume pass, never while Paused.
func TestSys_PauseDropsTheBeatUntilResume(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindPause, State: ADSStateConfig})
	if r.m.beatHandle != 0 {
		t.Errorf("beat %d while Paused, want none", r.m.beatHandle)
	}
	for range 5 {
		r.tick(beatSnapshot{})
	}
	if n := lastBeatAdds(r); n != 1 {
		t.Errorf("%d beat registrations while Paused, want only the first", n)
	}
	r.step(subsEvent{Kind: subsKindResume})
	if n := lastBeatAdds(r); n != 1 {
		t.Errorf("%d beat registrations right after Resume, want none new (settle delay)", n)
	}
	for range beatSettleTicks {
		r.tick(beatSnapshot{})
	}
	if n := lastBeatAdds(r); n != 2 {
		t.Errorf("%d beat registrations %d ticks after Resume, want 2", n, beatSettleTicks)
	}
	if !slices.Contains(r.plc.deletes, r.plc.beats[0]) {
		t.Errorf("deletes %v, want the old beat %d", r.plc.deletes, r.plc.beats[0])
	}
}

// A pass at the return to RUN adds the subscriptions without the first beat:
// a CX7000 drops the registrations around a beat registered first at RUN.
func TestSys_ResumePassSkipsTheFirstBeat(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindPause, State: ADSStateConfig})
	r.acts = nil
	r.step(subsEvent{Kind: subsKindResume})
	for range beatSettleTicks + 2 {
		r.tick(beatSnapshot{})
	}
	for _, a := range r.acts {
		if b, ok := a.(actAddBeat); ok && b.First {
			t.Fatal("the first beat was registered after Resume")
		}
	}
	if r.status("MAIN.a") != subLive {
		t.Errorf("MAIN.a %v after Resume, want live", r.status("MAIN.a"))
	}
}

// A silent heartbeat asks for the runtime state first; the loss is acted on a
// tick later, unless the runtime left RUN meanwhile.
func TestRecovery_SilenceChecksTheRuntimeFirst(t *testing.T) {
	for _, paused := range []bool{false, true} {
		r := newSubsRig(t, HeartbeatRecoveryImmediate)
		r.restore(1)
		r.add("MAIN.a")
		before := r.addsOf("MAIN.a")
		r.acts = nil
		for range 3 {
			r.tick(beatSnapshot{Beats: 0})
		}
		if actsOf[actPollRuntime](r) != 1 || r.addsOf("MAIN.a") != before {
			t.Fatalf("silence: %d runtime polls, %d re-adds; want 1, 0", actsOf[actPollRuntime](r), r.addsOf("MAIN.a")-before)
		}
		if paused {
			r.step(subsEvent{Kind: subsKindPause, State: ADSStateConfig})
			r.step(subsEvent{Kind: subsKindResume})
			before = r.addsOf("MAIN.a")
		}
		r.tick(beatSnapshot{Beats: 0})
		want := before + 1
		if paused {
			want = before // the pause already re-added: no second recovery
		}
		if got := r.addsOf("MAIN.a"); got != want {
			t.Errorf("paused=%v: %d re-adds a tick after the poll, want %d", paused, got-before, want-before)
		}
	}
}

// A refused beat does not hold up the caller's adds; it is tried again after
// a backoff counted in detector ticks.
func TestSys_FailedBeatRetriesAfterBackoff(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.beatErr = ReturnCodeDeviceServiceNotSupported
	rep := r.add("MAIN.a")
	if rep.Err != nil || r.status("MAIN.a") != subLive {
		t.Fatalf("add with a refused beat: err %v status %v, want live", rep.Err, r.status("MAIN.a"))
	}
	r.tick(beatSnapshot{Beats: 1})
	if n := lastBeatAdds(r); n != 1 {
		t.Errorf("%d beat registrations one tick after a refusal, want 1 (backoff)", n)
	}
	r.plc.beatErr = nil
	for i := 0; i < 100 && r.m.beatHandle == 0; i++ {
		r.tick(beatSnapshot{Beats: uint64(i + 2)})
	}
	if r.m.beatHandle == 0 {
		t.Error("beat never registered again after the backoff")
	}
}

// Silence is judged only against a live beat: while none is registered (after
// a resume it comes last; a refused one waits a backoff) quiet ticks prove
// nothing, and the live subscriptions must not be torn down for them.
func TestSys_NoSilenceWithoutALiveBeat(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.beatErr = ReturnCodeDeviceServiceNotSupported
	r.add("MAIN.a")
	if r.status("MAIN.a") != subLive || r.m.beatHandle != 0 {
		t.Fatalf("setup: status %v beat %d, want live without a beat", r.status("MAIN.a"), r.m.beatHandle)
	}
	for range 4 {
		r.tick(beatSnapshot{Beats: 0})
	}
	if n := len(r.logsOf(CodeNotifHeartbeatSilent)); n != 0 {
		t.Errorf("%d silences with no beat registered, want 0", n)
	}
	if n := r.addsOf("MAIN.a"); n != 1 {
		t.Errorf("%d adds of MAIN.a, want 1: no re-add for a silence nobody could hear", n)
	}
}

// A backoff that runs out with nothing left to retry returns to Converged.
func TestSubs_BackoffWithNothingLeftConverges(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	h := r.add("MAIN.a").Results[0].Handle
	r.plc.refuse["MAIN.a"] = errPoolFull
	r.tick(beatSnapshot{Beats: 1, Stalled: []uint32{h}})
	if r.s != subsBackingOff || r.status("MAIN.a") != subPending {
		t.Fatalf("after a refused re-add: state %v, status %v; want BackingOff, pending", r.s, r.status("MAIN.a"))
	}
	r.del(h)
	r.backoff()
	if r.s != subsConverged {
		t.Errorf("backoff over with nothing to retry: state %v, want Converged", r.s)
	}
}

// Observe stays Converged and reports a loss once per episode: an Error and
// the version callback; a beat that moves again ends the episode.
func TestRecovery_ObserveReportsOncePerEpisode(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryObserve)
	r.restore(1)
	r.add("MAIN.a")
	reports := func() int {
		n := 0
		for _, a := range r.acts {
			if l, ok := a.(actLog); ok && l.Code == CodeNotifHeartbeatObserveOnly {
				n++
			}
		}
		if cb := actsOf[actVersionCallback](r); cb != n {
			t.Fatalf("%d Error logs but %d version callbacks", n, cb)
		}
		return n
	}
	for range 9 {
		r.tick(beatSnapshot{Beats: 0})
	}
	if n := reports(); n != 1 || r.s != subsConverged {
		t.Fatalf("after three silent windows: %d reports, state %v; want 1, Converged", n, r.s)
	}
	r.tick(beatSnapshot{Beats: 1})
	for range 3 + 1 { // a window, then the tick after the runtime poll
		r.tick(beatSnapshot{Beats: 1})
	}
	if n := reports(); n != 2 {
		t.Errorf("a second episode after the beat moved: %d reports, want 2", n)
	}
}

// A change reported during a pass joins that pass: the key is added again
// before the pass ends, not on a later tick.
func TestPass_ChangeDuringAPassJoinsIt(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	before := r.addsOf("MAIN.a")
	r.plc.hold = true
	r.req++
	r.step(subsEvent{Kind: subsKindAdd, ReqID: r.req, Configs: []NotificationConfig{{SymbolName: "MAIN.b"}}})
	r.step(subsEvent{Kind: subsKindChanged, Keys: []subKey{subKey(symbolKey("MAIN.a"))}})
	r.release()
	if r.addsOf("MAIN.a") != before+1 || r.s != subsConverged {
		t.Errorf("after the pass: %d re-adds of MAIN.a, state %v; want 1, Converged", r.addsOf("MAIN.a")-before, r.s)
	}
}

// Every state settles under every event, op outcome and fact combination.
func TestSubsTableHasNoLoops(t *testing.T) {
	facts := []ctlValue{svWorkWanted, svPassIdle, svRetryNone, svHoldsNone, svModeObserve}
	groups := make([][]ctlValue, 0, 2+len(facts))
	groups = append(groups,
		slices.Concat([]ctlValue{""}, subsEventValues),
		slices.Concat([]ctlValue{""}, subsOutcomeValues))
	for _, f := range facts {
		groups = append(groups, []ctlValue{"", f})
	}
	if n := ctlNoLoops(t, "subs", subsTable, groups); n == 0 {
		t.Fatal("explored nothing")
	}
}

// A handle the PLC pushes that nobody owns is deleted at once from Converged.
func TestPass_OrphanDeletedAtOnce(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindOrphan, Handles: []uint32{999}})
	if !slices.Contains(r.plc.deletes, 999) || r.s != subsConverged {
		t.Errorf("deletes %v, state %v; want 999 deleted, Converged", r.plc.deletes, r.s)
	}
}

// A beat registered for an old connection that answers while idle is deleted.
func TestSys_LateBeatWhileIdleIsDeleted(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindBeatDone, Gen: 0, Handle: 777})
	if !slices.Contains(r.plc.deletes, 777) {
		t.Errorf("deletes %v; want the late beat 777 deleted", r.plc.deletes)
	}
}

// ACT: an add answered after its connection was dropped still holds a handle
// on the PLC. It is reclaimed, deleted on the next connection, never dropped.
func TestSubs_LateAddResultIsReclaimed(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.hold = true
	r.add("MAIN.a")
	late := slices.Clone(r.held)
	r.held = nil
	r.step(subsEvent{Kind: subsKindSuspend})
	r.queue = append(r.queue, late...)
	r.drain()
	r.plc.hold = false
	r.restore(2)
	h := late[0].Item.Handle
	if !slices.Contains(r.plc.deletes, h) {
		t.Errorf("late handle %d from the dropped connection never deleted; deletes %v", h, r.plc.deletes)
	}
}

// A late add result that arrives while connected is deleted at once.
func TestSubs_LateAddResultDeletedWhileConnected(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindItem, Gen: 0, Item: subsItem{Key: "main.x", Handle: 555}})
	if !slices.Contains(r.plc.deletes, 555) || r.s != subsConverged {
		t.Errorf("deletes %v, state %v; want 555 deleted, Converged", r.plc.deletes, r.s)
	}
}

// The first beat registers before the first chunk; the last after the last.
func TestSys_FirstBeatBeforeTheChunks(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	first, chunk := -1, -1
	for i, a := range r.acts {
		switch a := a.(type) {
		case actAddBeat:
			if a.First && first < 0 {
				first = i
			}
		case actAddChunk:
			if chunk < 0 {
				chunk = i
			}
		default:
		}
	}
	if first < 0 || first > chunk || r.m.canary == 0 {
		t.Errorf("first beat at %d, first chunk at %d, canary %d; want the first beat first", first, chunk, r.m.canary)
	}
}

// The first beat stops while the last flows: every subscription is re-added,
// and the first beat is registered again ahead of them.
func TestRecovery_OldDroppedReAddsAll(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	before, canary := r.addsOf("MAIN.a"), r.m.canary
	for i := range 4 {
		r.tick(beatSnapshot{Beats: uint64(i + 1), FirstBeats: 0})
	}
	if r.addsOf("MAIN.a") != before+1 || len(r.logsOf(CodeNotifOldDropped)) != 1 {
		t.Fatalf("first beat silent: %d re-adds, %d old-dropped logs; want 1, 1", r.addsOf("MAIN.a")-before, len(r.logsOf(CodeNotifOldDropped)))
	}
	if r.m.canary == 0 || r.m.canary == canary || !slices.Contains(r.plc.deletes, canary) {
		t.Errorf("first beat %d -> %d, deletes %v; want a new one and the old deleted", canary, r.m.canary, r.plc.deletes)
	}
}

// While suspended, a release deletes what the lost connection holds; the
// answers settle the owed list.
func TestSubs_ReleaseDeletesOwedWhileSuspended(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindSuspend})
	owed := r.m.owedHandles()
	if len(owed) == 0 {
		t.Fatal("suspend left nothing owed")
	}
	r.step(subsEvent{Kind: subsKindRelease})
	for _, h := range owed {
		if !slices.Contains(r.plc.deletes, h) {
			t.Errorf("owed handle %d not deleted by the release", h)
		}
	}
	if left := r.m.owedHandles(); len(left) != 0 || r.s != subsSuspended {
		t.Errorf("after the release: owed %v, state %v; want none, Suspended", left, r.s)
	}
}

// A restore while the release still runs leaves its handles to it: the pass
// deletes nothing twice, and the late answer still settles them.
func TestSubs_RestoreDuringReleaseDeletesEachOnce(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindSuspend})
	owed := r.m.owedHandles()
	r.m.handle(r.now, subsEvent{Kind: subsKindRelease}) // its answer comes later
	r.restore(2)
	for _, h := range owed {
		if slices.Contains(r.plc.deletes, h) {
			t.Errorf("the pass deleted handle %d the release is deleting", h)
		}
	}
	codes := map[uint32]ReturnCode{}
	for _, h := range owed {
		codes[h] = ReturnCodeNoErrors
	}
	r.step(subsEvent{Kind: subsKindReleased, Codes: codes})
	if r.m.holdsAny() && len(r.m.releasing) > 0 {
		t.Errorf("the late answer left %d handles releasing", len(r.m.releasing))
	}
}

// A PLC that drops every restore at once is flapping: the backoff grows to the ceiling, but
// the table must keep re-adding at that pace, never stop for good.
func TestRecovery_FlappingKeepsRetryingAtTheCeiling(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	maxGap := int(r.m.opts.ceiling/r.m.opts.cycle) + r.m.opts.baseTicks + 2
	last, gaps, ticks := r.addsOf("MAIN.a"), 0, 0
	for gaps < 2*flappingAfter+2 {
		beatAt, beat := r.m.timers[subsTimerBeat]
		backAt, back := r.m.timers[subsTimerBackoff]
		switch {
		case back && (!beat || backAt.Before(beatAt)):
			r.backoff()
		case beat:
			r.tick(beatSnapshot{Beats: 1}) // the beat never moves again
			ticks++
		default:
			t.Fatalf("in %v after %d re-adds no timer is armed: recovery stopped for good", r.s, gaps)
		}
		if n := r.addsOf("MAIN.a"); n > last {
			last, gaps, ticks = n, gaps+1, 0
		}
		if ticks > maxGap {
			t.Fatalf("no re-add for %d ticks after %d re-adds (ceiling %v): recovery stopped",
				ticks, gaps, r.m.opts.ceiling)
		}
	}
}

// rebound subscribes MAIN.a, reconnects so it re-binds under a new number, and
// returns the caller's alias and the live number.
func rebound(t *testing.T) (*subsRig, uint32, uint32) {
	t.Helper()
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	a := r.add("MAIN.a").Results[0].Handle
	r.step(subsEvent{Kind: subsKindSuspend})
	r.restore(2)
	live := r.m.requested["main.a"].handle
	if live == a || live == 0 {
		t.Fatalf("MAIN.a live %d, alias %d: want a re-bind under a new number", live, a)
	}
	return r, a, live
}

// Two deletes in one batch, one by alias and one by the live number it maps to,
// are both answered, whichever waiter is checked first.
func TestDelete_AliasAndLiveNumberInOneBatchBothAnswered(t *testing.T) {
	for range 20 { // waiters live in a map: try both orders
		r, a, live := rebound(t)
		r.plc.hold = true
		r.add("MAIN.b") // keeps the pass busy, so both deletes share a batch
		r.del(a)
		byAlias := r.req
		r.del(live)
		byLive := r.req
		r.release()
		for _, id := range []uint64{byAlias, byLive} {
			if _, ok := r.replies[id]; !ok {
				t.Fatalf("delete request %d never answered", id)
			}
		}
	}
}

// A delete by alias whose live registration no request reached reports that,
// not success.
func TestDelete_ByAliasUnreachedReportsIt(t *testing.T) {
	r, a, _ := rebound(t)
	r.plc.unreached = true
	rep := r.del(a)
	if !errors.Is(rep.Err, CodeNotifReleaseFailed) {
		t.Errorf("delete of alias %d no request reached: err = %v, want CodeNotifReleaseFailed", a, rep.Err)
	}
}

// A late add result that carries a handle and an error still holds a PLC
// registration: it is owed to the next connection, not dropped.
func TestLateItem_HandleWithErrorIsOwed(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.hold = true
	r.add("MAIN.a")
	r.step(subsEvent{Kind: subsKindSuspend})
	r.step(subsEvent{Kind: subsKindItem, Gen: 1, Chunk: 1, Item: subsItem{Key: "main.a", Handle: 77, Err: ReturnCodeDeviceInvalidSize}})
	if !slices.ContainsFunc(r.m.owed, func(o owedHandle) bool { return o.handle == 77 }) {
		t.Errorf("owed = %+v, want handle 77 owed", r.m.owed)
	}
}

// Owed deletes finishing during BackingOff do not cut the backoff short.
func TestBackingOff_ReleasedWaitsForTheBackoff(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.plc.refuse["MAIN.a"] = errPoolFull
	r.add("MAIN.a")
	if r.s != subsBackingOff {
		t.Fatalf("state = %v, want BackingOff", r.s)
	}
	adds := len(r.plc.adds)
	r.step(subsEvent{Kind: subsKindReleased, Codes: map[uint32]ReturnCode{7: ReturnCodeNoErrors}})
	if r.s != subsBackingOff || len(r.plc.adds) != adds {
		t.Errorf("after Released: state %v, %d new adds; want BackingOff and none until the backoff", r.s, len(r.plc.adds)-adds)
	}
}

// The first beat stops, but every subscription is cyclic and still delivering:
// none is re-added, the first beat is let go, and no loss is reported.
func TestRecovery_OldDroppedKeepsDeliveringCyclic(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	h := r.add("MAIN.a").Results[0].Handle
	live := r.m.requested["main.a"].handle
	before, canary := r.addsOf("MAIN.a"), r.m.canary
	if canary == 0 {
		t.Fatal("no first beat registered")
	}
	for i := range 4 {
		r.tick(beatSnapshot{Beats: uint64(i + 1), FirstBeats: 0, Watched: []uint32{live}})
	}
	if r.addsOf("MAIN.a") != before || len(r.logsOf(CodeNotifOldDropped)) != 0 {
		t.Errorf("handle %d delivering: %d re-adds, %d old-dropped logs; want 0, 0", h, r.addsOf("MAIN.a")-before, len(r.logsOf(CodeNotifOldDropped)))
	}
	if r.m.canary == canary {
		t.Errorf("first beat %d still held after it went quiet", canary)
	}
	if r.m.requested["main.a"].handle != live {
		t.Errorf("MAIN.a re-bound %d -> %d; want it kept", live, r.m.requested["main.a"].handle)
	}
}

// In BackingOff the first beat going quiet with every subscription delivering
// lets the first beat go there too, without a pass of its own.
func TestBackingOff_OldDroppedKeepsDeliveringCyclic(t *testing.T) {
	r := newSubsRig(t, HeartbeatRecoveryImmediate)
	r.restore(1)
	r.add("MAIN.a")
	live, canary := r.m.requested["main.a"].handle, r.m.canary
	r.plc.refuse["MAIN.b"] = errPoolFull
	r.add("MAIN.b")
	if r.s != subsBackingOff {
		t.Fatalf("state = %v, want BackingOff", r.s)
	}
	before := r.addsOf("MAIN.a")
	for i := 0; r.m.canary == canary && i < 100; i++ { // a failure widens the window
		r.tick(beatSnapshot{Beats: uint64(i + 1), FirstBeats: 0, Watched: []uint32{live}})
	}
	if r.addsOf("MAIN.a") != before || r.m.canary == canary || r.s != subsBackingOff {
		t.Errorf("re-adds %d, first beat %d -> %d, state %v; want 0, let go, BackingOff", r.addsOf("MAIN.a")-before, canary, r.m.canary, r.s)
	}
	if r.m.requested["main.a"].handle != live || r.status("MAIN.a") != subLive {
		t.Errorf("MAIN.a handle %d, status %v; want %d kept live", r.m.requested["main.a"].handle, r.status("MAIN.a"), live)
	}
}
