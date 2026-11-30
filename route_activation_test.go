package ads

import (
	"context"
	"testing"
	"time"
)

// route_activation_test.go — the route step's activation wait and its redials, which only the
// conn table makes (plan step 2.3).

// TestCurrentLifecycleCtx_FollowsTheConnection: the helper returns the live
// connection's context, and the session's between connections.
func TestCurrentLifecycleCtx_FollowsTheConnection(t *testing.T) {
	sessCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &Session{
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{}), parentCtx: context.Background(), ctx: sessCtx, shutdown: cancel},
		logger:    getDefaultLogger(),
	}
	first := newClient(nil, clientConfig{logger: sess.logger, parent: sessCtx})
	sess.client.Store(first)
	if got := sess.currentLifecycleCtx(); got != first.ctx {
		t.Fatal("with a live connection the helper must return its context")
	}
	first.cancel() // the connection is torn down
	if got := sess.currentLifecycleCtx(); got != sessCtx {
		t.Error("between connections the helper must return the session's context, not the dead one")
	}
	second := newClient(nil, clientConfig{logger: sess.logger, parent: sessCtx})
	defer second.cancel()
	sess.client.Store(second)
	if got := sess.currentLifecycleCtx(); got != second.ctx {
		t.Error("after a redial the helper must return the new connection's context")
	}
}

// TestAwaitRouteActive_RestoresClientState: the ondrop handler and the
// handshaking flag must both be put back however the call ends, or a later
// transport fault is either ignored or logged at the wrong level for the rest
// of the session.
func TestAwaitRouteActive_RestoresClientState(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	sess.route = &routeManager{name: "go-ads-test", activationTimeout: time.Second}
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{3}
	})

	if _, err := sess.awaitRouteActive(context.Background(), time.Time{}); err != nil {
		t.Fatalf("awaitRouteActive: %v", err)
	}
	if c.handshaking.Load() != 0 {
		t.Error("handshaking count non-zero after return — later real faults would log at Debug")
	}
	c.ondropMu.RLock()
	restored := c.ondrop != nil
	c.ondropMu.RUnlock()
	if !restored {
		t.Error("ondrop not restored after return — a later drop would not trigger reconnect")
	}
}

// TestRouteActivationBudget covers the derived per-probe timeout, including the
// clamps that keep a shortened total coherent.
func TestRouteActivationBudget(t *testing.T) {
	tests := []struct {
		name       string
		configured time.Duration
		wantTotal  time.Duration
		wantProbe  time.Duration
	}{
		{name: "default", configured: 0, wantTotal: defaultRouteActivationTimeout, wantProbe: 2 * time.Second},
		{name: "short total clamps probe to floor", configured: time.Second, wantTotal: time.Second, wantProbe: minRouteActivationProbe},
		{name: "long total clamps probe to ceiling", configured: time.Minute, wantTotal: time.Minute, wantProbe: maxRouteActivationProbe},
		{name: "mid total divides by four", configured: 4 * time.Second, wantTotal: 4 * time.Second, wantProbe: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := &Session{lifecycle: newTestLifecycle(), route: &routeManager{activationTimeout: tt.configured}}
			total, probe := sess.routeActivationBudget()
			if total != tt.wantTotal {
				t.Errorf("total = %v, want %v", total, tt.wantTotal)
			}
			if probe != tt.wantProbe {
				t.Errorf("probe = %v, want %v", probe, tt.wantProbe)
			}
			if probe > total {
				t.Errorf("probe %v exceeds total %v — one attempt would overrun the budget", probe, total)
			}
		})
	}
}

// --- redial storm bound (P1a) ---

// TestRedialBackoff pins the arithmetic. A loop that waits the wrong amount is
// invisible from outside — it just retries at the wrong rate — which is why this
// is a pure function with its own test rather than arithmetic inline in the loop.
func TestRedialBackoff(t *testing.T) {
	tests := []struct {
		name string
		n    int
		want time.Duration
	}{
		{name: "first redial waits the base", n: 0, want: 250 * time.Millisecond},
		{name: "second doubles", n: 1, want: 500 * time.Millisecond},
		{name: "third doubles again", n: 2, want: time.Second},
		{name: "fourth would be 2s, which is also the cap", n: 3, want: 2 * time.Second},
		{name: "beyond the cap stays at the cap", n: 9, want: 2 * time.Second},
		{name: "negative is treated as the first redial", n: -1, want: 250 * time.Millisecond},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := redialBackoff(tc.n); got != tc.want {
				t.Errorf("redialBackoff(%d) = %v, want %v", tc.n, got, tc.want)
			}
		})
	}
}

// activationTestSession builds a session really dialed via dialAndStart, so its Client comes from
// publishWiredClient. newWiredTestSession cannot redial: closeClient waits on its workers.
func activationTestSession(t *testing.T, srv *scriptableServer, budget time.Duration) *Session {
	t.Helper()
	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	sess.route = &routeManager{name: "go-ads-test", activationTimeout: budget}
	if err := sess.dialAndStart(context.Background()); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })
	return sess
}

// The conn table gives up on a route step by canceling its ctx and moving on to its own dial.
// A route worker that keeps redialing past that publishes Clients nobody closes.
func TestRouteStep_StopsRedialingWhenCancelled(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 5*time.Second)
	sess.route.markRegistered() // straight to waiting for activation
	srv.dropConnAlways(CommandIDRead)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- (&sessSteps{sess: sess}).route(ctx, false, false, routeResume{}) }()
	time.Sleep(150 * time.Millisecond)
	cancel()
	afterCancel := srv.accepts()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the route step kept running after its ctx was cancelled")
	}
	if extra := srv.accepts() - afterCancel; extra > 0 {
		t.Errorf("%d TCP connection(s) opened after the route step was cancelled", extra)
	}
}

// One live Client per session: publishing a new one closes the one it replaces, so a stale
// publisher cannot leave a Client and its workers running unreferenced.
func TestPublishWiredClient_ClosesTheClientItReplaces(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, time.Second)
	old := sess.client.Load()

	conn, err := sess.dialTCP()
	if err != nil {
		t.Fatalf("dialTCP: %v", err)
	}
	c := sess.publishWiredClient(conn)
	defer func() { _ = c.Close() }()

	if old.ctx.Err() == nil {
		t.Error("the replaced Client is still running")
	}
}

// The conn table owns every dial (plan step 2.3): a route step whose transport dies asks the
// table for a fresh connection instead of dialing one itself.
func TestRouteStep_NeverDials(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	sess.route.markRegistered() // straight to waiting for activation
	srv.dropConnAlways(CommandIDRead)
	// The dial returns at the handshake; the server may count that accept a moment later.
	waitUntil(t, time.Second, "the setup accept", func() bool { return srv.accepts() >= 1 })
	before := srv.accepts()

	err := (&sessSteps{sess: sess}).route(context.Background(), false, false, routeResume{})
	r, ok := asRouteRedial(err)
	if !ok {
		t.Fatalf("route step returned %v, want a request for a fresh connection", err)
	}
	if r.Phase != routePhaseActivate {
		t.Errorf("phase = %d, want activation", r.Phase)
	}
	if extra := srv.accepts() - before; extra > 0 {
		t.Errorf("the route step opened %d TCP connection(s) itself", extra)
	}
}

// After the table's redial the step resumes its activation window on the new connection and
// returns the winning probe's version, so Connect need not read it again.
func TestRouteStep_ResumesActivationOnTheNewConnection(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	sess.route.markRegistered()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	if err := sess.redialForRoute(context.Background(), 2); err != nil {
		t.Fatalf("redialForRoute: %v", err)
	}
	resume := routeResume{Phase: routePhaseActivate, Deadline: time.Now().Add(3 * time.Second)}
	if err := (&sessSteps{sess: sess}).route(context.Background(), false, false, resume); err != nil {
		t.Fatalf("resumed route step: %v", err)
	}
}

// A window whose deadline has passed reports the failure instead of asking for another redial.
func TestAwaitRouteActive_PastTheDeadlineAsksForNoRedial(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	srv.dropConnAlways(CommandIDRead)

	_, err := sess.awaitRouteActive(context.Background(), time.Now().Add(-time.Second))
	if err == nil {
		t.Fatal("awaitRouteActive succeeded on a transport that drops every probe")
	}
	if _, redial := asRouteRedial(err); redial {
		t.Errorf("asked for a redial after its window closed: %v", err)
	}
}
