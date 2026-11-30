package ads

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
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
