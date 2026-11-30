package ads

import (
	"errors"
	"slices"
	"testing"
	"time"
)

// connRig drives the conn table with a hand-held clock.
type connRig struct {
	t    *testing.T
	m    *connMachine
	s    connState
	l    lnState // the link's state, while the session connects
	now  time.Time
	acts []action // everything the last step returned
}

func testConnOpts() connOpts {
	return connOpts{
		autoReconnect: true, maxAttempts: 3, backoff: DefaultBackoffConfig(),
		cooldown: 30 * time.Second, step: 10 * time.Second, restore: time.Minute,
		waitRun: 5 * time.Second, closeBudget: 10 * time.Second, activation: 10 * time.Second,
	}
}

func newConnRig(t *testing.T, opts connOpts) *connRig {
	return &connRig{t: t, m: newConnMachine(opts), s: connDisconnected, now: time.Unix(1000, 0)}
}

func (r *connRig) step(ev connEvent) []action {
	r.acts = r.m.handle(r.now, ev)
	r.s, r.l = r.m.state(), r.m.link.State
	for _, a := range r.acts {
		if u, ok := a.(actLogUnexpected); ok {
			r.t.Errorf("in %v: %s", r.s, u.Reason)
		}
	}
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

func TestConnTableHasNoHoles(t *testing.T) {
	if holes := connTable.Check(connReceives); len(holes) > 0 {
		t.Errorf("conn table holes: %v", holes)
	}
}

// A timer a state arms on Entry is stopped by its Exit.
func TestConnTimerArmedAndStoppedTogether(t *testing.T) {
	for st, def := range connTable {
		m := newConnMachine(testConnOpts())
		m.now = time.Unix(1000, 0)
		m.run(def.Entry)
		m.run(def.Exit)
		if len(m.timers) > 0 && st != connClosed {
			t.Errorf("%v: Entry then Exit leaves timers %v armed", st, m.timers)
		}
	}
}

// Every state settles under every event, outcome and fact combination.
func TestConnTableHasNoLoops(t *testing.T) {
	facts := []ctlValue{
		cvFirst, cvAuto, cvExhausted, cvAgain, cvTriesLeft, cvRtNotServing,
		cvRtRun, cvEvNotRunning, cvEvRedialOk, cvEvPeriodic, cvEvLastWaiter, cvEvSettled, cvEvPaused,
	}
	groups := make([][]ctlValue, 0, 2+len(facts))
	groups = append(groups,
		slices.Concat([]ctlValue{""}, connEventValues),
		slices.Concat([]ctlValue{""}, connOutcomeValues))
	for _, f := range facts {
		groups = append(groups, []ctlValue{"", f})
	}
	if n := ctlNoLoops(t, "conn", connTable, groups); n == 0 {
		t.Fatal("explored nothing")
	}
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
	if r.l != lnDialing {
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
	if r.l != lnWaitingRun {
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
	if r.l != lnWaitingRun {
		t.Fatalf("reload with the runtime in CONFIG: state %v, want WaitingForRun", r.s)
	}
	r.step(connEvent{Kind: connKindRuntime, Runtime: rtRun})
	if r.l != lnLoading {
		t.Errorf("runtime back in RUN: state %v, want Reloading", r.s)
	}
}

// A check ends on the same connection: back in Ready it reports no reconnect
// and publishes nothing.
func TestConn_CheckEndsWithoutAReconnect(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	for _, kind := range []int{connKindCounter, connKindStale} {
		r.step(connEvent{Kind: kind})
		acts := r.ok()
		if r.s != connReady {
			t.Fatalf("after the check: state %v, want Ready", r.s)
		}
		if e, ok := firstAction[actEmit](acts); ok {
			t.Errorf("kind %d: the check ended with %v", kind, e.Event.Kind)
		}
		if p, ok := firstAction[actPublish](acts); ok {
			t.Errorf("kind %d: the check published %v", kind, p.State)
		}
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
		if full := chk.Mode == checkFull; full != (i == connCheckRetries) {
			t.Errorf("check after failure %d: mode %v", i+1, chk.Mode)
		}
	}
	acts := r.ok()
	if _, applied := firstAction[actCheckApplied](acts); r.s != connReady || !applied {
		t.Errorf("full reload done: state %v, actions %#v; want Ready and the check reported", r.s, acts)
	}
}

// A Reconnect by hand on a session never connected retries like any other:
// only Connect fails on its first error.
func TestConn_ReconnectByHandRetries(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.step(connEvent{Kind: connKindReconnect, ReqID: 1})
	r.fail(false)
	if r.s != connBackoff {
		t.Errorf("failed dial of a Reconnect: state %v, want Backoff", r.s)
	}
}

// Without auto-reconnect, canceling the only Reconnect waiting stops the
// retries; with it, the session keeps trying.
func TestConn_CancelledReconnect(t *testing.T) {
	for _, auto := range []bool{false, true} {
		o := testConnOpts()
		o.autoReconnect = auto
		r := newConnRig(t, o)
		r.step(connEvent{Kind: connKindReconnect, ReqID: 1})
		r.fail(false)
		r.step(connEvent{Kind: connKindCancel, ReqID: 1})
		want := connDisconnected
		if auto {
			want = connBackoff
		}
		if r.s != want {
			t.Errorf("auto-reconnect %v: state after the cancel = %v, want %v", auto, r.s, want)
		}
		r.step(connEvent{Kind: connKindCancel, ReqID: 9})
		if r.s != want {
			t.Errorf("auto-reconnect %v: a cancel of no waiter moved the state to %v", auto, r.s)
		}
	}
}

// A connection that drops soon after it came up counts as a flap, and the
// count carries into the next cycle's first wait.
func TestConn_FlapAccumulatesAcrossCycles(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	waits := make([]time.Duration, 0, 3)
	for range 3 {
		r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("reset")})
		waits = append(waits, r.m.timers[connTimerBackoff].Sub(r.now))
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
		r.ok()
		r.ok()
		r.step(connEvent{Kind: connKindSubs, Subs: subsConverged})
		if r.s != connReady {
			t.Fatalf("cycle did not reach Ready: %v", r.s)
		}
	}
	if r.m.flap < 3 || waits[0] == 0 || waits[2] < waits[0] {
		t.Errorf("flap count %d, first waits %v; want a growing count and wait", r.m.flap, waits)
	}
}

// Connect succeeds against a runtime out of RUN: it neither waits for RUN nor
// for paused subscriptions.
func TestConn_FirstConnectReadyOutOfRun(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.ok()
	r.step(connEvent{Kind: connKindRuntime, Runtime: rtNotServing})
	r.ok()
	r.ok()
	if r.s != connRestoring {
		t.Fatalf("Connect out of RUN went to %v, want Restoring", r.s)
	}
	acts := r.step(connEvent{Kind: connKindSubs, Subs: subsPaused})
	if rep, ok := replyFor(acts, 1); r.s != connReady || !ok || rep.Err != nil {
		t.Errorf("state %v, reply %v (%v); want Ready and nil", r.s, rep.Err, ok)
	}
}

// During Connect a drop is left to the step, which names the likely cause.
func TestConn_FirstConnectDropLeftToTheStep(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.ok()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("reset")})
	if r.l != lnRouting {
		t.Fatalf("drop during Connect moved the table to %v, want Routing", r.s)
	}
	stepErr := errors.New("route not served")
	acts := r.step(connEvent{Kind: connKindStepFail, Gen: r.m.gen, Err: stepErr})
	if rep, ok := replyFor(acts, 1); r.s != connDisconnected || !ok || !errors.Is(rep.Err, stepErr) {
		t.Errorf("state %v, reply %v; want Disconnected and the step's error", r.s, rep.Err)
	}
}

// A cancelled Connect stops, auto-reconnect or not: there is no session yet
// to keep alive.
func TestConn_CancelledConnectStops(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.step(connEvent{Kind: connKindCancel, ReqID: 1})
	if r.s != connDisconnected {
		t.Errorf("state after a cancelled Connect = %v, want Disconnected", r.s)
	}
}

// A reconnect's own fresh connection dropping is that reconnect's failure:
// it stays Reconnecting and tries again.
func TestConn_DropDuringReconnectRetries(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("reset")})
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok()
	acts := r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("reset again")})
	if r.s != connBackoff {
		t.Fatalf("drop during the reconnect's route: state %v, want Backoff", r.s)
	}
	if p, ok := firstAction[actPublish](acts); !ok || p.State != SessionStateReconnecting {
		t.Errorf("published %v, want Reconnecting", p.State)
	}
}

// --- route redials (plan 2.3: only the table dials) ---

// toRouting connects and lets the dial succeed.
func (r *connRig) toRouting() {
	r.t.Helper()
	r.step(connEvent{Kind: connKindConnect, ReqID: 1})
	r.ok()
	if r.l != lnRouting {
		r.t.Fatalf("after the dial: state %v, want Routing", r.s)
	}
}

func (r *connRig) askRedial(phase routePhase, free bool) []action {
	rd := &routeRedial{Phase: phase, Since: r.now, Free: free, Err: errors.New("EOF")}
	return r.step(connEvent{Kind: connKindStepFail, Gen: r.m.gen, Err: rd, Redial: rd})
}

// A route step that asks for a fresh connection gets one from the table: close, wait,
// dial the socket only, then the route step resumes its window.
func TestConn_RouteRedialGoesThroughTheTable(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRouting()
	since := r.now
	acts := r.askRedial(routePhaseActivate, false)
	if r.l != lnRedialing {
		t.Fatalf("redial asked: state %v, want Redialing", r.s)
	}
	if c, ok := firstAction[actCloseClient](acts); !ok || c.First {
		t.Errorf("Redialing must close the connection and keep the listener: %v", acts)
	}
	if due := r.m.timers[connTimerBackoff].Sub(r.now); due != redialBackoff(0) {
		t.Errorf("first redial waits %v, want %v", due, redialBackoff(0))
	}
	dial, _ := firstAction[actDial](r.fire(connTimerBackoff, connKindBackoff))
	if !dial.Redial || r.m.attempts != 1 {
		t.Errorf("redial dial = %+v after %d attempts; want the socket only, not a counted attempt", dial, r.m.attempts)
	}
	route, _ := firstAction[actRoute](r.ok())
	if route.Resume.Phase != routePhaseActivate || !route.Resume.Deadline.Equal(since.Add(10*time.Second)) {
		t.Errorf("route resumes %+v, want the activation window ending %v", route.Resume, since.Add(10*time.Second))
	}
}

// Activation redials are capped per window; once spent, the step fails as a route failure.
func TestConn_RouteActivationRedialsAreCapped(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRouting()
	for i := range maxRouteActivationRedials {
		r.askRedial(routePhaseActivate, false)
		if r.l != lnRedialing {
			t.Fatalf("redial %d refused: state %v", i+1, r.s)
		}
		if due := r.m.timers[connTimerBackoff].Sub(r.now); due != redialBackoff(i) {
			t.Errorf("redial %d waits %v, want %v", i+1, due, redialBackoff(i))
		}
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
	}
	r.askRedial(routePhaseActivate, false)
	if r.s != connDisconnected {
		t.Fatalf("redial past the cap: state %v, want Disconnected (Connect fails)", r.s)
	}
	var e *Error
	if !errors.As(r.m.lastErr, &e) || e.Code != CodeRouteActivationFailed {
		t.Errorf("Connect fails with %v, want %s", r.m.lastErr, CodeRouteActivationFailed)
	}
}

// Probe redials have no count, only the grace: a route the PLC may hold is re-probed on
// fresh connections until the grace ends.
func TestConn_RouteProbeRedialsLastTheGrace(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRouting()
	start := r.now
	for r.now.Before(start.Add(routeProbeGrace - time.Second)) {
		r.askRedial(routePhaseProbe, false)
		if r.l != lnRedialing {
			t.Fatalf("probe redial at +%v refused", r.now.Sub(start))
		}
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
	}
	r.now = start.Add(routeProbeGrace)
	r.askRedial(routePhaseProbe, false)
	if r.l == lnRedialing {
		t.Error("a probe redial was granted after the grace")
	}
}

// The reconnect right after a registration is free: no wait, and the activation window
// that follows still has all its redials.
func TestConn_RedialAfterRegistrationIsNotCounted(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRouting()
	r.askRedial(routePhaseActivate, true)
	if due := r.m.timers[connTimerBackoff].Sub(r.now); due != 0 {
		t.Errorf("the reconnect after a registration waits %v, want 0", due)
	}
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok()
	for i := range maxRouteActivationRedials {
		r.askRedial(routePhaseActivate, false)
		if r.l != lnRedialing {
			t.Fatalf("activation redial %d refused after the free one", i+1)
		}
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
	}
}

// Close while waiting to redial dials nothing more.
func TestConn_CloseWhileRedialingDialsNothing(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRouting()
	r.askRedial(routePhaseActivate, false)
	acts := r.step(connEvent{Kind: connKindClose, ReqID: 9})
	if r.s != connClosing {
		t.Fatalf("Close while Redialing: state %v, want Closing", r.s)
	}
	if _, armed := r.m.timers[connTimerBackoff]; armed {
		t.Error("the redial timer is still armed after Close")
	}
	if _, ok := firstAction[actDial](acts); ok {
		t.Error("Close while Redialing dialed")
	}
}

// On the way back (not Connect) a spent window is an ordinary failed attempt: back off.
func TestConn_RouteRedialsSpentOnReconnectBacksOff(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen})
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok() // dial
	for range maxRouteActivationRedials {
		r.askRedial(routePhaseActivate, false)
		r.fire(connTimerBackoff, connKindBackoff)
		r.ok()
	}
	r.askRedial(routePhaseActivate, false)
	if r.s != connBackoff {
		t.Errorf("spent window on a reconnect: state %v, want Backoff", r.s)
	}
}

// toRestoringAgain drops a ready connection and walks the reconnect to Restoring.
func (r *connRig) toRestoringAgain() {
	r.t.Helper()
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("drop")})
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok() // dial
	r.ok() // route
	r.ok() // reload
	if r.s != connRestoring {
		r.t.Fatalf("reconnect: state %v, want Restoring", r.s)
	}
}

// An online change during a check runs one more round before Ready.
func TestConn_ChangeDuringACheckChecksAgain(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindCounter})
	r.step(connEvent{Kind: connKindCounter})
	if _, again := firstAction[actCheck](r.ok()); !again || r.s != connChecking {
		t.Fatalf("first round done with a change pending: state %v, check started %v; want Checking, true", r.s, again)
	}
	r.ok()
	if r.s != connReady {
		t.Errorf("second round done: state %v, want Ready", r.s)
	}
}

// An online change while subscriptions are restored is checked once Ready.
func TestConn_ChangeDuringRestoreIsCheckedAfter(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRestoringAgain()
	r.step(connEvent{Kind: connKindCounter})
	acts := r.step(connEvent{Kind: connKindSubs, Subs: subsConverged})
	post, ok := firstAction[actPost](acts)
	if r.s != connReady || !ok || post.Ev.Kind != connKindCounter {
		t.Errorf("restore done: state %v, post %+v (%v); want Ready and the owed check", r.s, post, ok)
	}
}

// A reconnect whose subscriptions pause out of RUN waits for RUN.
func TestConn_RestorePausedWaitsForRun(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRestoringAgain()
	r.step(connEvent{Kind: connKindSubs, Subs: subsPaused})
	if r.l != lnWaitingRun {
		t.Errorf("subs paused during a reconnect: state %v, want WaitingForRun", r.s)
	}
}

// A connection lost while subscriptions are restored suspends them, as any
// drop does: else the handles bound on it stay live on a dead connection.
func TestConn_DropDuringRestoreSuspendsSubs(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toRestoringAgain()
	acts := r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("drop")})
	suspended := false
	for _, a := range acts {
		if c, ok := a.(actSubsCmd); ok && c.Ev.Kind == subsKindSuspend {
			suspended = true
		}
	}
	if r.s != connBackoff || !suspended {
		t.Errorf("drop during Restoring: state %v, subs suspended %v; want Backoff, true", r.s, suspended)
	}
}

func TestLinkTableHasNoHoles(t *testing.T) {
	if holes := linkTable.Check(linkReceives); len(holes) > 0 {
		t.Errorf("link table holes: %v", holes)
	}
}

// A timer a link state arms on Entry is stopped by its Exit.
func TestLinkTimerArmedAndStoppedTogether(t *testing.T) {
	for st, def := range linkTable {
		m := newConnMachine(testConnOpts())
		m.now = time.Unix(1000, 0)
		m.run(def.Entry)
		m.run(def.Exit)
		if len(m.timers) > 0 {
			t.Errorf("%v: Entry then Exit leaves timers %v armed", st, m.timers)
		}
	}
}

// A served route on a reconnect asks subs to release what the lost connection
// still holds, before the reload: a reload that keeps failing then leaks nothing.
func TestConn_ReloadAsksSubsToRelease(t *testing.T) {
	r := newConnRig(t, testConnOpts())
	r.toReady()
	r.step(connEvent{Kind: connKindTransportError, Gen: r.m.gen, Err: errors.New("drop")})
	r.fire(connTimerBackoff, connKindBackoff)
	r.ok()         // dial
	acts := r.ok() // route
	released := false
	for _, a := range acts {
		if c, ok := a.(actSubsCmd); ok && c.Ev.Kind == subsKindRelease {
			released = true
		}
	}
	if !released {
		t.Errorf("route served on a reconnect: no release asked of subs in %v", acts)
	}
}
