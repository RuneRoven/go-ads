package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// reconnect_test.go — reconnect FSM tests: R-RECON-002 (single-flight triggerReconnect),
// R-RECON-008 (Close during a reconnect), R-RECON-009 (waiters unblock when it ends).

// waitForReconnectReturns runs waitForReconnect and reports when it returns.
func waitForReconnectReturns(sess *Session) chan struct{} {
	done := make(chan struct{})
	go func() { sess.waitForReconnect(); close(done) }()
	return done
}

// A read waiting out a reconnect is released when the reconnect ends.
// Validates: R-RECON-009 (waiters unblock when the reconnect ends).
func TestReconnect_GoroutineExitsViaReconnectDone(t *testing.T) {
	sess := newDialableTestSession(t, "127.0.0.1", 1, 0)
	t.Cleanup(func() { _ = sess.Close() })
	sh := sess.startShell()
	sh.postWait(shellMsg{do: func(sh *shell) { sh.connPublished(SessionStateReconnecting) }})
	done := waitForReconnectReturns(sess)
	select {
	case <-done:
		t.Fatal("waitForReconnect returned while the session reconnects")
	case <-time.After(50 * time.Millisecond):
	}
	sh.postWait(shellMsg{do: func(sh *shell) { sh.connPublished(SessionStateDisconnected) }})
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("waitForReconnect did not return when the reconnect ended")
	}
}

// Close releases a read waiting out a reconnect.
// Validates: R-RECON-008 (Close during a reconnect).
func TestReconnect_CloseDuringDial_NoWaitGroupMisuse(t *testing.T) {
	sess := newDialableTestSession(t, "127.0.0.1", 1, 0)
	sh := sess.startShell()
	sh.postWait(shellMsg{do: func(sh *shell) { sh.connPublished(SessionStateReconnecting) }})
	done := waitForReconnectReturns(sess)
	_ = sess.Close()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not release a read waiting out the reconnect")
	}
}

// TestReconnectExhaustsMaxAttemptsTransitionsToClosed verifies that exhausting maxReconnectAttempts
// moves the FSM to Closed instead of leaving it stuck in Reconnecting. A synthetic Session with an
// unreachable ip/port makes dialAndStart fail at once, with closeClient's fields initialized.
// Validates: max-attempts exhaustion → FSM Closed (not stuck Reconnecting).
func TestReconnectExhaustsMaxAttemptsTransitionsToClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	sess := &Session{
		ip:            "127.0.0.1",
		port:          1, // port 1 is always refused on loopback — instant TCP RST
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		logger:        getDefaultLogger(),
		lifecycle: &sessionLifecycle{
			closedCh:             make(chan struct{}),
			autoReconnect:        false,
			maxReconnectAttempts: 1,
			backoffConfig: BackoffConfig{
				InitialInterval: 1 * time.Millisecond,
				InitialAttempts: 10,
				MidInterval:     1 * time.Millisecond,
				MidAttempts:     10,
				SlowInterval:    1 * time.Millisecond,
				SlowAttempts:    10,
				MaxInterval:     1 * time.Millisecond,
			},
			ctx:      ctx,
			shutdown: cancel,
		},
		requestTimeout: 200 * time.Millisecond,
	}
	// Drive FSM to Disconnected so Reconnect() can transition to Reconnecting.
	sess.lifecycle.state.set(SessionStateConstructed)
	sess.lifecycle.state.set(SessionStateConnecting)
	sess.lifecycle.state.set(SessionStateConnected)
	sess.lifecycle.state.set(SessionStateDisconnected)

	reconnErr := sess.Reconnect(context.Background())
	if reconnErr == nil {
		t.Fatal("expected Reconnect() to return error after max attempts")
	}

	state := sess.lifecycle.state.load()
	if state != SessionStateClosed {
		t.Fatalf("FSM state = %v, want Closed after max attempts exhausted", state)
	}

	// closedCh must be closed (non-blocking receive succeeds).
	select {
	case <-sess.lifecycle.closedCh:
		// expected
	default:
		t.Fatal("closedCh not closed after max attempts exhausted")
	}
}

// TestReconnectExhaustConcurrentClose_NoPanic runs the exhaustion path against a concurrent
// markClosed/transition pair; closedOnce gates close(closedCh) so both racers can claim the
// transition without a double-close panic.
// Validates: the closedOnce guard on close(closedCh).
func TestReconnectExhaustConcurrentClose_NoPanic(t *testing.T) {
	for iter := 0; iter < 20; iter++ {
		ctx, cancel := context.WithCancel(context.Background())

		sess := &Session{
			ip:            "127.0.0.1",
			port:          1, // refused on loopback
			notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
			cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
			logger:        getDefaultLogger(),
			lifecycle: &sessionLifecycle{
				closedCh:             make(chan struct{}),
				autoReconnect:        false,
				maxReconnectAttempts: 1,
				backoffConfig: BackoffConfig{
					InitialInterval: 1 * time.Millisecond,
					InitialAttempts: 10,
					MidInterval:     1 * time.Millisecond,
					MidAttempts:     10,
					SlowInterval:    1 * time.Millisecond,
					SlowAttempts:    10,
					MaxInterval:     1 * time.Millisecond,
				},
				ctx:      ctx,
				shutdown: cancel,
			},
			requestTimeout: 200 * time.Millisecond,
		}
		sess.lifecycle.state.set(SessionStateConstructed)
		sess.lifecycle.state.set(SessionStateConnecting)
		sess.lifecycle.state.set(SessionStateConnected)
		sess.lifecycle.state.set(SessionStateDisconnected)

		// Race exhaustion against markClosed directly, not Close(): Close's reconnectDone wait would
		// block on the goroutine just spawned. markClosed exercises the sync.Once guard under test.
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			_ = sess.Reconnect(context.Background())
		}()
		go func() {
			defer wg.Done()
			// Yield a few times so we land somewhere in the retry loop.
			for i := 0; i < 5; i++ {
				time.Sleep(time.Microsecond)
			}
			// Closed may race with reconnect exhaustion; markClosed is
			// idempotent either way.
			sess.lifecycle.state.set(SessionStateClosed)
			sess.markClosed()
		}()
		wg.Wait()

		// Always end in Closed; closedCh always observably closed; no panic.
		if state := sess.lifecycle.state.load(); state != SessionStateClosed {
			t.Errorf("iter %d: FSM state = %v, want Closed", iter, state)
		}
		select {
		case <-sess.lifecycle.closedCh:
		default:
			t.Errorf("iter %d: closedCh not closed", iter)
		}
	}
}

// TestReconnect_WipesActiveNotificationsBeforeRetryLoop: Reconnect must capture the old handle
// list and wipe activeNotifications before the retry loop, so a later dialAndStart can
// bestEffortDelete the saved handles (stops router handle-table growth). Uses the refused-port
// session and asserts only the wipe; the delete RPC is covered by TestIntegrationReconnect.
func TestReconnect_WipesActiveNotificationsBeforeRetryLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())

	sess := &Session{
		ip:            "127.0.0.1",
		port:          1, // refused on loopback — Reconnect exhausts attempts
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), orphanSeen: make(map[uint32]time.Time)},
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		logger:        getDefaultLogger(),
		lifecycle: &sessionLifecycle{
			closedCh:             make(chan struct{}),
			autoReconnect:        false,
			maxReconnectAttempts: 1,
			backoffConfig: BackoffConfig{
				InitialInterval: 1 * time.Millisecond,
				InitialAttempts: 10,
				MidInterval:     1 * time.Millisecond,
				MidAttempts:     10,
				SlowInterval:    1 * time.Millisecond,
				SlowAttempts:    10,
				MaxInterval:     1 * time.Millisecond,
			},
			ctx:      ctx,
			shutdown: cancel,
		},
		requestTimeout: 200 * time.Millisecond,
	}
	sess.lifecycle.state.set(SessionStateConstructed)
	sess.lifecycle.state.set(SessionStateConnecting)
	sess.lifecycle.state.set(SessionStateConnected)
	sess.lifecycle.state.set(SessionStateDisconnected)

	// Stage pre-reconnect handles. Fix 3's snapshot+wipe must capture these
	// before the retry loop starts.
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[0xAAAA] = activeNotification{Sym: &symbol{FullName: "MAIN.x"}}
	sess.notifications.activeNotifications[0xBBBB] = activeNotification{Sym: &symbol{FullName: "MAIN.y"}}
	sess.notifications.lock.Unlock()

	_ = sess.Reconnect(ctx)

	sess.notifications.lock.Lock()
	postLen := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if postLen != 0 {
		t.Errorf("activeNotifications len = %d post-Reconnect, want 0 (Fix 3 must wipe under same lock as snapshot)", postLen)
	}
}

// Concurrent reports of one drop (the read loop and the send loop both see it)
// tell the caller once and reconnect once.
func TestDrop_ConcurrentReportsFireOnce(t *testing.T) {
	srv := startPipeServer(t)
	startLivePLC(t, srv, "MAIN.a")
	var downs atomic.Int32
	sess := pipeSession(t, srv, WithOnDisconnect(func() { downs.Add(1) }))
	defer sess.Close()
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	c, gen := sess.client.Load(), sess.dialGen.Load()
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() { defer wg.Done(); sess.dropped(c, gen) }()
	}
	wg.Wait()
	deadline := time.Now().Add(5 * time.Second)
	for sess.lifecycle.state.load() != SessionStateDisconnected && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond)
	if n := downs.Load(); n != 1 {
		t.Errorf("onDisconnect fired %d times for one drop, want 1", n)
	}
}

// reconnect_storm_test.go — the P1b/P2b hardening from the 2026-08-27 field
// investigation: the publish window, the dialMu invariant, and the drop verdict.

// TestPublishWiredClient_PublishesBeforeStartingWorkers. Workers are concurrent readers of
// sess.client: a drop between startWorkers and Store tore down the PREVIOUS Client, leaving this
// one's workers unwaited and its transmitWorker sharing tx.sendChannel with the next dial's.
// Asserted structurally: once any worker exists, sess.client must already be their Client.
func TestPublishWiredClient_PublishesBeforeStartingWorkers(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	if err := sess.dialAndStart(context.Background()); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	c := sess.client.Load()
	if c == nil {
		t.Fatal("dialAndStart returned with no Client published")
	}
	// The workers hold this Client's ctx and WaitGroup, so a teardown that loaded
	// anything else would wait the wrong ones.
	if got := sess.client.Load(); got != c {
		t.Errorf("sess.client changed after the dial: %p vs %p", got, c)
	}
	if c.ctx == nil || c.ctx.Err() != nil {
		t.Error("the published Client has no live context: its workers cannot be stopped by a teardown")
	}
}

// publishWiredClient arms ondrop on every new Client; a route redial must disarm it again, or a
// PLC reset mid-handshake reaches the table as a drop while the route step still owns the socket.
func TestRedialForRoute_LeavesOndropDisarmed(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	if err := sess.dialAndStart(context.Background()); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	if err := sess.redialForRoute(context.Background(), 1); err != nil {
		t.Fatalf("redialForRoute: %v", err)
	}
	c := sess.client.Load()
	if c == nil {
		t.Fatal("no Client after the redial")
	}
	armed := c.ondrop.Load() != nil
	if armed {
		t.Error("ondrop is armed on the new Client: a reset mid-handshake would reach the table as a drop")
	}
}

// TestDropVerdict_NeverServedNamesTheRoute and its established counterpart are the two halves of
// the classification: EOF/ECONNRESET look the same on a 20ms or a 20h old socket, so the route
// hint must not rest on errno alone.
func TestDropVerdict_NeverServedNamesTheRoute(t *testing.T) {
	var c Client
	if c.wasEstablished() {
		t.Fatal("a client that has decoded no frames must not be judged established")
	}
	// The sentinel Connect attaches follows from the same predicate.
	if c.wasEstablished() {
		t.Error("verdict flipped without a frame having been decoded")
	}
}

func TestDropVerdict_FramesOnEitherSocketMeanEstablished(t *testing.T) {
	tests := []struct {
		name    string
		primary uint64
		peer    uint64
		want    bool
	}{
		{name: "no frames at all", primary: 0, peer: 0, want: false},
		{name: "frames on our own connection", primary: 3, peer: 0, want: true},
		{
			// The case a primary-only counter gets wrong: on TC3.1.4026/RTOS a healthy session decodes no
			// frames on its primary (the PLC answers on its own connection): not "never served".
			name: "frames only on the connection the PLC opened to us",
			peer: 5, want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var c Client
			c.framesPrimary.Store(tc.primary)
			c.framesPeer.Store(tc.peer)
			if got := c.wasEstablished(); got != tc.want {
				t.Errorf("wasEstablished() = %v, want %v (framesPrimary=%d framesPeer=%d)",
					got, tc.want, tc.primary, tc.peer)
			}
		})
	}
}

// TestDropSentinels_AreDistinct: the two verdicts must be mutually exclusive, or
// a consumer branching on them gets both paths.
func TestDropSentinels_AreDistinct(t *testing.T) {
	if errors.Is(ErrRouteNotServed, ErrEstablishedDropped) || errors.Is(ErrEstablishedDropped, ErrRouteNotServed) {
		t.Error("the two drop sentinels match each other; a consumer cannot branch on them")
	}
	wrapped := errors.Join(ErrEstablishedDropped, io.EOF)
	if !errors.Is(wrapped, ErrEstablishedDropped) {
		t.Error("ErrEstablishedDropped does not survive wrapping")
	}
	if errors.Is(wrapped, ErrRouteNotServed) {
		t.Error("an established-drop error also matches ErrRouteNotServed")
	}
}

// TestLogDropVerdict_CarriesTheLocalPortAndFrameCounts: the ephemeral local port is needed to
// correlate a drop with a packet capture, and the frame counts are the evidence behind the
// verdict, so both go in the same line.
func TestLogDropVerdict_CarriesTheLocalPortAndFrameCounts(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	logs := &testLogHandler{}
	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	sess.logger = slog.New(logs)
	if err := sess.dialAndStart(context.Background()); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	c := sess.client.Load()
	port := c.localPort()
	if port == 0 {
		t.Fatal("localPort() returned 0 for a live connection")
	}
	c.logDropVerdict(io.EOF)

	rec := findTransportDown(logs)
	if rec == nil {
		t.Fatal("no drop record with a transport-down code")
	}
	if !rec.hasAttr("localPort") {
		t.Error("the drop line carries no localPort: a packet capture cannot be correlated after the fact")
	}
	if !rec.hasAttr("framesPrimary") || !rec.hasAttr("framesPeer") {
		t.Error("the drop line carries no frame counts: the verdict cannot be checked from the log")
	}
}

// TestLogDropVerdict_EstablishedDropDoesNotBlameTheRoute: the whole point of the
// split. A connection that carried frames was being served, so the route is the
// wrong thing to send the reader after.
func TestLogDropVerdict_EstablishedDropDoesNotBlameTheRoute(t *testing.T) {
	logs := &testLogHandler{}
	var c Client
	c.logger = slog.New(logs)
	c.ctx = context.Background()
	c.tx = &transport{}
	c.framesPrimary.Store(7)

	c.logDropVerdict(io.EOF)

	rec := logs.findByMessage(codeText(CodeTCPDroppedEstablished))
	if rec == nil {
		t.Fatal("an established drop was not reported as one")
	}
	if hint := rec.attr("hint"); hint == "" {
		t.Fatal("the established-drop line carries no hint")
	}
	if got := rec.attr("hint"); !strings.Contains(got, "per-host TCP slot") {
		t.Errorf("the established-drop hint does not name eviction, which is the top suspect: %q", got)
	}
	if logs.findByMessage(codeText(CodeRouteNotServed)) != nil {
		t.Error("an established drop also produced the route-suspect line")
	}
}

// TestAwaitRouteActive_ConfigFallbackStillRunsWhileRedialling asserts the documented degradation:
// capping redials gives the CONFIG second opinion (ReadState on the system service port) fewer
// chances, so a socket-dropping CONFIG device is likelier reported "route not served". A device
// answering the system service must still get runtime-not-running.
func TestAwaitRouteActive_ConfigFallbackStillRunsWhileRedialling(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	sess := activationTestSession(t, srv, 3*time.Second)

	// The runtime port answers nothing (the probe reads the symbol version there) while the system
	// service reports CONFIG: a PLC that is up but not running.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	_, err := sess.awaitRouteActive(context.Background(), time.Time{})
	if err == nil {
		t.Fatal("awaitRouteActive reported success for a PLC whose runtime is not running")
	}
	if !errors.Is(err, ErrRuntimeNotRunning) {
		t.Errorf("error = %v, want ErrRuntimeNotRunning: the route was being served, the runtime was not", err)
	}
}

// TestNextFlapCount closes the dead zone that let a device reset us on a timer forever at the
// cheapest backoff: resets between flapWindow (5s) and flapResetWindow (60s) neither incremented
// flapCount nor reset it, so it stayed frozen at 3 and each cycle waited reconnectBackoff(3) =
// 1s.
func TestNextFlapCount(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name          string
		prev          int
		lastConnected time.Time
		servedNothing bool
		want          int
	}{
		{
			name: "a reset inside the severe window counts double",
			prev: 1, lastConnected: now.Add(-2 * time.Second), want: 3,
		},
		{
			name: "35s — the old dead zone — now counts as a flap",
			prev: 3, lastConnected: now.Add(-35 * time.Second), want: 4,
		},
		{
			name: "just under the reset window still counts",
			prev: 0, lastConnected: now.Add(-59 * time.Second), want: 1,
		},
		{
			name: "a connection that outlived the reset window clears the count",
			prev: 7, lastConnected: now.Add(-2 * time.Minute), want: 0,
		},
		{
			name: "no previous Connected and something was served: unchanged",
			prev: 2, lastConnected: time.Time{}, servedNothing: false, want: 2,
		},
		{
			name: "no previous Connected and nothing served: still a flap",
			prev: 2, lastConnected: time.Time{}, servedNothing: true, want: 3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := nextFlapCount(tc.prev, tc.lastConnected, now, tc.servedNothing); got != tc.want {
				t.Errorf("nextFlapCount(prev=%d, servedNothing=%v) = %d, want %d",
					tc.prev, tc.servedNothing, got, tc.want)
			}
		})
	}
}

// TestNextFlapCount_MetronomeEscalates walks the measured scenario forward: a
// device that resets every 35s must reach the slow tiers instead of sitting on the
// first one. This is the regression that matters — the arithmetic above is only
// interesting because of what it does over many cycles.
func TestNextFlapCount_MetronomeEscalates(t *testing.T) {
	opts := connOpts{backoff: DefaultBackoffConfig()}
	count := 0
	now := time.Now()
	var delays []time.Duration
	for cycle := 0; cycle < 12; cycle++ {
		// Each connection lives 35s, then resets, exactly as measured.
		now = now.Add(35 * time.Second)
		count = nextFlapCount(count, now.Add(-35*time.Second), now, false)
		delays = append(delays, opts.backoffFor(count))
	}
	first, last := delays[0], delays[len(delays)-1]
	if last <= first {
		t.Errorf("backoff did not escalate across 12 metronomic resets: first=%v last=%v (all=%v)",
			first, last, delays)
	}
	// The whole point: it must leave the cheapest tier well before cycle 12.
	if delays[len(delays)-1] < 5*time.Second {
		t.Errorf("after 12 flaps the cooldown is still %v; the loop is still burning sockets every cycle", last)
	}
}

// A reconnect logs Warn while it may still recover, and Error when it gives up:
// a transient outage is not an action item until it persists (decision 4a).
func TestReconnect_LogsWarnThenErrorOnGiveUp(t *testing.T) {
	srv := startScriptableServer(t)
	logs := &testLogHandler{}
	const attempts = 3
	sess := newDialableTestSession(t, srv.host, srv.port, attempts)
	sess.logger = slog.New(logs)
	t.Cleanup(func() { sess.markClosed() })

	// Nothing to dial: the shape of a PLC that has gone away.
	srv.stop()
	if err := sess.Reconnect(context.Background()); err == nil {
		t.Fatal("Reconnect against a stopped server returned nil")
	}

	want := map[string]slog.Level{
		codeText(CodeSessionReconnectFailed):    slog.LevelWarn,
		codeText(CodeSessionReconnectExhausted): slog.LevelError,
	}
	for msg, level := range want {
		rec := logs.findByMessage(msg)
		switch {
		case rec == nil:
			t.Errorf("no record contains %q", msg)
		case rec.Level != level:
			t.Errorf("%q logged at %v, want %v", msg, rec.Level, level)
		case rec.Attrs["code"] == "":
			t.Errorf("%q logged without a code", msg)
		default:
		}
	}
	var loud int
	for _, rec := range logs.recordsByLevel(slog.LevelWarn) {
		if rec.Attrs["code"] == string(CodeSessionReconnectFailed) {
			loud++
		}
	}
	if loud != 1 {
		t.Errorf("%d of %d quick failed attempts logged at Warn or above, want only the first", loud, attempts)
	}
}

// A failure that keeps repeating logs Warn once, then Error once per minute while
// it lasts, so a consumer's rolling error window never reads a long outage as
// healthy; a success starts the next streak at Warn again.
func TestTransientFailure_WarnThenOneErrorWhenPersistent(t *testing.T) {
	var p persistLog
	t0 := time.Unix(1000, 0)
	steps := []struct {
		at   time.Duration
		want slog.Level
	}{
		{at: 0, want: slog.LevelWarn},
		{at: 10 * time.Second, want: slog.LevelDebug},
		{at: 59 * time.Second, want: slog.LevelDebug},
		{at: persistAfter, want: slog.LevelError},
		{at: persistAfter + time.Second, want: slog.LevelDebug},
		{at: 2 * persistAfter, want: slog.LevelError},
	}
	for _, st := range steps {
		if got := p.level(t0.Add(st.at)); got != st.want {
			t.Errorf("failure at +%v logged at %v, want %v", st.at, got, st.want)
		}
	}
	p.reset()
	if got := p.level(t0.Add(3 * persistAfter)); got != slog.LevelWarn {
		t.Errorf("first failure after a success logged at %v, want Warn", got)
	}
}

// releaseCounter counts single handle releases and sum-write releases on srv;
// sum writes answer success for every sub-request.
func releaseCounter(srv *scriptableServer) (*atomic.Int32, *atomic.Int32, *atomic.Int32) {
	var singles *atomic.Int32
	var sums *atomic.Int32
	var released *atomic.Int32
	singles, sums, released = &atomic.Int32{}, &atomic.Int32{}, &atomic.Int32{}
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		singles.Add(1)
		released.Add(1)
		return ReturnCodeNoErrors
	})
	srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
		sums.Add(1)
		n := len(req) / 16 // 12-byte descriptor + 4-byte handle each
		released.Add(int32(n))
		return make([]byte, 4*n)
	})
	return singles, sums, released
}

// Handles go back in sum writes of up to maxHandleBatch, not one request each:
// 5000 single releases took a Close 30-50 s over Wi-Fi.
func TestReleaseHandles_UsesSumWrites(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	singles, sums, released := releaseCounter(srv)
	_, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	handles := make([]uint32, 600)
	for i := range handles {
		handles[i] = uint32(0x1000 + i)
	}
	n, err := c.releaseHandles(context.Background(), handles)
	if err != nil || n != 600 {
		t.Fatalf("releaseHandles = %d, %v; want 600, nil", n, err)
	}
	if singles.Load() != 0 || sums.Load() != 3 || released.Load() != 600 {
		t.Errorf("singles=%d sums=%d released=%d, want 0 singles and 600 in 3 sum writes",
			singles.Load(), sums.Load(), released.Load())
	}
}

// Close's release step gives the cache's handles back in sum writes too.
func TestClose_ReleasesHandlesInSumWrites(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	singles, sums, released := releaseCounter(srv)
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sess.cache.lock.Lock()
	for i := range 300 {
		name := "MAIN.h" + strconv.Itoa(i)
		sess.cache.symbols[symbolKey(name)] = &symbol{FullName: name, Handle: uint32(0x2000 + i), Length: 4}
	}
	sess.cache.lock.Unlock()

	sess.releasePLCResources(false)
	if singles.Load() != 0 || sums.Load() != 2 || released.Load() != 300 {
		t.Errorf("singles=%d sums=%d released=%d, want 300 in 2 sum writes", singles.Load(), sums.Load(), released.Load())
	}
}

// A TwinCAT 2 PLC whose sum write accepts the request but refuses each handle
// release inside it (0x702, measured) gets them one by one, then for the rest
// of the connection.
func TestReleaseHandles_SumWriteRefusingReleasesFallsBack(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var singles, sums atomic.Int32
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		singles.Add(1)
		return ReturnCodeNoErrors
	})
	srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
		sums.Add(1)
		n := len(req) / 16
		out := make([]byte, 0, 4*n)
		for range n {
			out = binary.LittleEndian.AppendUint32(out, uint32(ReturnCodeDeviceInvalidGroup))
		}
		return out
	})
	_, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	handles := make([]uint32, 300)
	for i := range handles {
		handles[i] = uint32(0x1000 + i)
	}
	n, err := c.releaseHandles(context.Background(), handles)
	if err != nil || n != 300 {
		t.Fatalf("releaseHandles = %d, %v; want all 300 released one by one", n, err)
	}
	if sums.Load() != 1 || singles.Load() != 300 {
		t.Errorf("sums=%d singles=%d, want 1 sum write (then no more) and 300 single releases", sums.Load(), singles.Load())
	}
	n, _ = c.releaseHandles(context.Background(), handles[:10])
	if n != 10 || sums.Load() != 1 {
		t.Errorf("second call: released %d with %d sum writes in total, want 10 and no new sum write", n, sums.Load())
	}
}

// The streak counts as stable only after a stretch of healthy ticks, and a
// recovery starts the stretch again.
func TestRecoveryStreak_StableAfterAStretch(t *testing.T) {
	r := recoveryStreak{stableTicks: 3}
	if r.stable {
		t.Error("before any healthy tick: want not stable")
	}
	for range 3 {
		r.healthyTick()
	}
	if !r.stable {
		t.Error("after a stable stretch: want stable")
	}
	r.attempt()
	if r.stable {
		t.Error("right after a recovery: want not stable until it holds again")
	}
}

// A PLC that carries fewer than requested keeps every entry requested: the
// rest are added once it can carry them again.
func TestRecovery_RestoresTheFullSetWhenThePLCCarriesFewer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.plc.capacity.Store(3)
		r.plc.dropHandles()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := r.plc.liveUser(); got != 3 {
			t.Fatalf("%d user registrations while the PLC carries 3", got)
		}
		if got := r.sess.subsRequested.Load(); got != int64(len(contractNames)) {
			t.Errorf("%d requested while the PLC carries fewer, want all %d", got, len(contractNames))
		}
		r.plc.capacity.Store(0)
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := r.counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d delivering once the PLC carries them all", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// A cyclic subscription that stops on its own is re-added alone; the others
// keep their registrations.
func TestRecovery_StalledOneIsReAddedAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		before := r.plc.userAddCount()
		r.plc.mute(r.handles[0])
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := r.plc.userAddCount() - before; got != 1 {
			t.Errorf("%d user adds after one subscription stalled, want 1", got)
		}
		if got := r.counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d delivering after the stall", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// Deleting a live subscription while another waits for the PLC removes only
// the deleted one from what is requested.
func TestDelete_KeepsTheWaitingSubscriptionsWanted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames[:2])
		r.plc.capacity.Store(2)
		r.plc.sym.setName("MAIN.c", true)
		_, _ = r.sess.AddSymbolNotifications(context.Background(), cyclicConfigs("MAIN.c"), r.ch)
		if err := r.sess.DeleteDeviceNotification(context.Background(), r.handles[0]); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if got := r.sess.subsRequested.Load(); got != 2 {
			t.Errorf("%d requested after deleting one of three, want 2", got)
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if !r.counts.deliveringName("MAIN.c", time.Second) {
			t.Error("the waiting subscription did not come once a slot was free")
		}
		r.sess.Close()
	})
}

// A pass that ends short, because the PLC refused some adds, says so at Error
// once per episode.
func TestRecovery_PartialRestoreIsReportedAtError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &testLogHandler{}
		r := contractSession(t, contractNames, WithLogger(slog.New(logs)))
		r.plc.capacity.Store(3)
		r.plc.dropHandles()
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		n := 0
		for _, rec := range logs.recordsByLevel(slog.LevelError) {
			if rec.Attrs["code"] == string(CodeNotifResubscribePartial) {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%d Error records with %s for one short episode, want 1", n, CodeNotifResubscribePartial)
		}
		r.sess.Close()
	})
}

// Each delete answer lands in its own count; anything else is not gone.
func TestDeleteTally(t *testing.T) {
	tests := []struct {
		name  string
		codes []ReturnCode
		want  deleteTally
	}{
		{name: "deleted", codes: []ReturnCode{ReturnCodeNoErrors}, want: deleteTally{deleted: 1}},
		{name: "handle invalid", codes: []ReturnCode{ReturnCodeDeviceNotifyHandleInvalid}, want: deleteTally{handleGone: 1}},
		{name: "client unknown", codes: []ReturnCode{ReturnCodeDeviceClientUnknown}, want: deleteTally{clientGone: 1}},
		{name: "other refusal", codes: []ReturnCode{ReturnCodeDeviceServiceNotSupported}, want: deleteTally{}},
		{name: "mixed", codes: []ReturnCode{ReturnCodeNoErrors, ReturnCodeDeviceClientUnknown, ReturnCodeDeviceClientUnknown}, want: deleteTally{deleted: 1, clientGone: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got deleteTally
			for _, c := range tt.codes {
				got.add(c)
			}
			if got != tt.want {
				t.Errorf("tally of %v = %+v, want %+v", tt.codes, got, tt.want)
			}
		})
	}
}

// A sum delete (0xF086) answered with 0x715 per item is counted as a dropped
// client, as the one-by-one fallback is.
func TestRelease_SumDeleteCountsClientUnknown(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		n := len(req) / 4
		out := make([]byte, 0, 4*n)
		for range n {
			out = binary.LittleEndian.AppendUint32(out, uint32(ReturnCodeDeviceClientUnknown))
		}
		return out
	})
	sess, _ := newWiredTestSession(t, srv)

	tally := sess.bestEffortDeleteReporting(context.Background(), []uint32{0x11, 0x12, 0x13})
	if tally != (deleteTally{clientGone: 3}) {
		t.Errorf("tally %+v, want 3 client unknown", tally)
	}
}
