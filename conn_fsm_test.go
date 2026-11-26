package ads

import (
	"errors"
	"testing"
	"time"
)

// connRig drives the conn table with a hand-held clock.
type connRig struct {
	t    *testing.T
	d    *fsmDef[connMachine, connState, connEvent]
	m    *connMachine
	s    connState
	now  time.Time
	acts []action // everything the last step returned
}

func testConnOpts() connOpts {
	return connOpts{
		autoReconnect: true, maxAttempts: 3, backoff: DefaultBackoffConfig(),
		cooldown: 30 * time.Second, step: 10 * time.Second, restore: time.Minute,
		waitRun: 5 * time.Second, closeBudget: 10 * time.Second, liveness: 10 * time.Second,
	}
}

func newConnRig(t *testing.T, opts connOpts) *connRig {
	return &connRig{t: t, d: connDef(), m: newConnMachine(opts), s: connDisconnected, now: time.Unix(1000, 0)}
}

func (r *connRig) step(ev connEvent) []action {
	r.acts = fsmStep(r.d, r.m, &r.s, r.now, ev)
	return r.acts
}

// fire lets timer kind fire at its due time.
func (r *connRig) fire(kind timerKind, ev int) []action {
	r.t.Helper()
	at, ok := r.m.timers[kind]
	if !ok {
		r.t.Fatalf("in %v timer %d is not armed", r.s, kind)
	}
	r.now = at
	return r.step(connEvent{Kind: ev})
}

func (r *connRig) ok() []action { return r.step(connEvent{Kind: connKindStepOK, Gen: r.m.gen}) }

func (r *connRig) fail(unserved bool) []action {
	return r.step(connEvent{Kind: connKindStepFail, Gen: r.m.gen, Err: errors.New("x"), Unserved: unserved})
}

// toReady connects and walks every step to Ready.
func (r *connRig) toReady() {
	r.t.Helper()
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.ok() // dial
	r.ok() // route
	r.ok() // reload
	r.step(connEvent{Kind: connKindSubs, Subs: subsConverged})
	if r.s != connReady {
		r.t.Fatalf("state after a clean connect = %v, want Ready", r.s)
	}
}

func replyFor(acts []action, id uint64) (actConnReply, bool) {
	for _, a := range acts {
		if rep, ok := a.(actConnReply); ok && rep.ReqID == id {
			return rep, true
		}
	}
	return actConnReply{}, false
}

func firstAction[A action](acts []action) (A, bool) {
	for _, a := range acts {
		if x, ok := a.(A); ok {
			return x, true
		}
	}
	var zero A
	return zero, false
}

func TestConnTableComplete(t *testing.T) {
	if p := fsmProblems(connDef()); len(p) != 0 {
		t.Errorf("conn table problems: %v", p)
	}
}

func TestConnTimerArmedAndStoppedTogether(t *testing.T) {
	checkTimersPaired(t, connDef(), func() *connMachine { return newConnMachine(testConnOpts()) })
}

func TestConnGridMatchesTable(t *testing.T) {
	checkGrid(t, "conn_fsm.go", connDef())
}

// A result or a drop from an earlier connection says nothing about this one.
func TestConn_StaleGenIgnored(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	old := r.m.gen
	r.step(connEvent{Kind: connKindTransportError, Gen: old - 1})
	if r.s != connReady {
		t.Fatalf("a drop of an older connection moved Ready to %v", r.s)
	}
	r.step(connEvent{Kind: connKindTransportError, Gen: old})
	if r.s != connBackoff {
		t.Fatalf("a drop of the current connection: state %v, want Backoff", r.s)
	}
	r.fire(connTimerBackoff, connKindBackoff)
	r.step(connEvent{Kind: connKindStepOK, Gen: old})
	if r.s != connDialing {
		t.Errorf("the old connection's dial result moved Dialing to %v", r.s)
	}
}

// Outside Ready an add or delete fails at once: nothing is queued.
func TestConn_RequestOutsideReadyFails(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	req := connEvent{Kind: connKindRequest, ReqID: 7, Request: subsEvent{Kind: subsKindAdd, ReqID: 7}}
	rep, ok := replyFor(r.step(req), 7)
	if !ok || !errors.Is(rep.Err, ErrDisconnected) {
		t.Errorf("request while Disconnected: reply %+v, want ErrDisconnected", rep)
	}
	r.toReady()
	acts := r.step(req)
	if _, replied := replyFor(acts, 7); replied || !hasAction[actSubsCmd](acts) {
		t.Errorf("request in Ready: actions %#v, want it forwarded to subs", acts)
	}
	r.step(connEvent{Kind: connKindClose, ReqID: 9})
	if rep, _ := replyFor(r.step(req), 7); !errors.Is(rep.Err, errSessionClosed) {
		t.Errorf("request while Closing: reply %+v, want the closed error", rep)
	}
}

// R-SES-002: the first Connect reports its failure instead of retrying.
func TestConn_FirstConnectFailureReturns(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.ok()
	acts := r.fail(false)
	if rep, ok := replyFor(acts, 1); r.s != connDisconnected || !ok || rep.Err == nil {
		t.Errorf("first connect failing in Routing: state %v, reply %+v; want Disconnected with the error", r.s, rep)
	}
}

// R-RECON-011: three attempts the PLC accepted and served nothing go quiet, and
// the next route may register again.
func TestConn_UnservedThriceCoolsDown(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.m.opts.maxAttempts = 0
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen})
	for i := range unservedAttemptsBeforeCooldown {
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
		r.fail(true)
		if want := connBackoff; i < unservedAttemptsBeforeCooldown-1 && r.s != want {
			t.Fatalf("unserved attempt %d: state %v, want %v", i+1, r.s, want)
		}
	}
	if r.s != connCooldown {
		t.Fatalf("after %d unserved attempts: state %v, want Cooldown", unservedAttemptsBeforeCooldown, r.s)
	}
	r.fire(connTimerCooldown, connKindCooldown)
	acts := r.ok()
	if route, ok := firstAction[actRoute](acts); !ok || !route.Heal {
		t.Errorf("route after the cooldown: actions %#v, want one that may register again", acts)
	}
}

// The attempts run out: the session closes through Closing, and a Reconnect
// waiting on it hears the exhausted error.
func TestConn_GiveUpClosesWithExhausted(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindReconnect, ReqID: 5})
	for range r.m.opts.maxAttempts {
		r.fire(connTimerBackoff, connKindBackoff)
		r.fail(false)
	}
	acts := r.fire(connTimerBackoff, connKindBackoff)
	if r.s != connClosing || !hasAction[actEmit](acts) {
		t.Fatalf("attempts used: state %v, actions %#v; want Closing and the gave-up event", r.s, acts)
	}
	acts = r.step(connEvent{Kind: connKindSubs, Subs: subsClosed})
	rep, ok := replyFor(acts, 5)
	var e *Error
	if r.s != connClosed || !ok || !errors.As(rep.Err, &e) || e.Code != CodeSessionReconnectExhausted {
		t.Errorf("closed after give-up: state %v, reply %+v; want Closed and %s", r.s, rep, CodeSessionReconnectExhausted)
	}
}

// R-RECON-004: waiting for RUN uses no attempt.
func TestConn_RuntimeDeferralNotCounted(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen})
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok()
	r.ok()
	r.step(connEvent{Kind: connKindStepFail, Gen: r.m.gen, NotRunning: true})
	if r.s != connWaitingForRun {
		t.Fatalf("reload refused for a stopped runtime: state %v, want WaitingForRun", r.s)
	}
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen})
	r.fire(connTimerBackoff, connKindBackoff)
	if r.m.attempts != 1 {
		t.Errorf("attempts after a drop while waiting for RUN = %d, want 1", r.m.attempts)
	}
	r.ok()
	r.ok()
	r.step(connEvent{Kind: connKindRuntime, Runtime: rtNotServing})
	r.ok()
	if r.s != connWaitingForRun {
		t.Fatalf("reload with the runtime in CONFIG: state %v, want WaitingForRun", r.s)
	}
	r.step(connEvent{Kind: connKindRuntime, Runtime: rtRun})
	if r.s != connReloading {
		t.Errorf("runtime back in RUN: state %v, want Reloading", r.s)
	}
}

// R-NOT-027: two liveness windows without a frame are a dead link.
func TestConn_FramelessTwiceDrops(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	tick := func() {
		r.now = r.m.timers[connTimerLiveness]
		r.step(connEvent{Kind: connKindLiveness, Frames: 5})
	}
	tick() // frames moved from 0 to 5: alive
	tick()
	if r.s != connReady {
		t.Fatalf("one frameless window dropped the connection: %v", r.s)
	}
	tick()
	if r.s != connBackoff {
		t.Errorf("two frameless windows: state %v, want Backoff", r.s)
	}
}

// R-CACHE-010: a failing check is retried after 1, 2 and 4 s, then everything
// is reloaded.
func TestConn_CheckRetriesThenReloadsAll(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindCounter})
	if r.s != connChecking {
		t.Fatalf("counter moved: state %v, want Checking", r.s)
	}
	for i := range connCheckRetries + 1 {
		r.fail(false)
		want := time.Second << i
		if i == connCheckRetries {
			want = 0
		}
		if due := r.m.timers[connTimerStep].Sub(r.now); due != want {
			t.Errorf("retry %d due in %v, want %v", i+1, due, want)
		}
		chk, _ := firstAction[actCheck](r.fire(connTimerStep, connKindStep))
		if chk.Full != (i == connCheckRetries) {
			t.Errorf("check after failure %d: Full=%v", i+1, chk.Full)
		}
	}
	acts := r.ok()
	cmd, _ := firstAction[actSubsCmd](acts)
	if r.s != connReady || !cmd.Ev.All {
		t.Errorf("full reload done: state %v, actions %#v; want Ready and subs told all changed", r.s, acts)
	}
}
