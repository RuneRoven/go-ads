package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// reconnect_lifecycle_test.go — how a reconnect ends, and the rule that it can
// never end in a state nobody can get out of.
//
// The consumer contract this protects: benthos-umh never calls Reconnect and
// never inspects the FSM. It polls IsClosed(), and on true it drops the session
// and builds a new one (read.go:109/154). So a session that is neither connected
// nor closed is invisible to it — no data flows, nothing rebuilds, forever.
// Every exit from Reconnect must therefore leave the session Connected or Closed.

// fastBackoff keeps a reconnect loop quick without making the delays the thing
// under test. Slow enough that an ignored cancellation is visibly slower than an
// honoured one.
func fastBackoff() BackoffConfig {
	return BackoffConfig{
		InitialInterval: 50 * time.Millisecond,
		InitialAttempts: 100,
		MidInterval:     50 * time.Millisecond,
		MidAttempts:     100,
		SlowInterval:    50 * time.Millisecond,
		SlowAttempts:    100,
		MaxInterval:     50 * time.Millisecond,
	}
}

func newTestNotificationManager() *notificationManager {
	return &notificationManager{
		activeNotifications: make(map[uint32]activeNotification),
		configsByKey:        make(map[string]struct{}),
		orphanSeen:          make(map[uint32]time.Time),
		orphanSem:           make(chan struct{}, orphanDeleteMaxConcurrency),
	}
}

// newDialableTestSession builds a Session the reconnect loop can drive against a
// real address.
//
// Deliberately NOT newWiredTestSession: that helper's Client comes from Dial,
// which gives it a Background context of its own, so tearDownAndReset's wait for
// the worker goroutines never returns. Production Clients take the session's
// context (see publishWiredClient), which is what lets a teardown stop them.
func newDialableTestSession(t *testing.T, host string, port int, maxAttempts int) *Session {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	sess := &Session{
		ip:   host,
		port: port,
		tx: &transport{
			sendChannel:    make(chan []byte),
			systemResponse: make(chan []byte, 1),
			recvQueue:      make(chan []byte, recvQueueSize),
			activeRequests: map[uint32]chan amsReply{},
		},
		notifications: newTestNotificationManager(),
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		// Production always has one; ensureRoute dereferences it unconditionally.
		route:          &routeManager{},
		logger:         getDefaultLogger(),
		requestTimeout: 500 * time.Millisecond,
		lifecycle: &sessionLifecycle{
			closedCh:             make(chan struct{}),
			parentCtx:            context.Background(),
			maxReconnectAttempts: maxAttempts,
			backoffConfig:        fastBackoff(),
			ctx:                  ctx,
			shutdown:             cancel,
		},
	}
	sess.lifecycle.state.transitionTo(SessionStateConstructed)
	sess.lifecycle.state.transitionTo(SessionStateConnecting)
	sess.lifecycle.state.transitionTo(SessionStateConnected)
	return sess
}

// unreachableSession is newReconnectTestSession pointed at port 1 on loopback,
// where every dial is refused instantly.
func unreachableSession(t *testing.T, maxAttempts int) *Session {
	t.Helper()
	sess := newDialableTestSession(t, "127.0.0.1", 1, maxAttempts)
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	return sess
}

// TestReconnect_CancelledCtxClosesSession: cancelling the context handed to
// Reconnect must end the attempt promptly AND leave the session closed.
//
// Closed rather than merely stopped, because Reconnecting has no exit to
// Disconnected (FSM table rows 21-24) — returning early any other way parks the
// session in Reconnecting, where the single-flight gate turns every later
// Reconnect into a no-op and the consumer never learns anything is wrong.
func TestReconnect_CancelledCtxClosesSession(t *testing.T) {
	// 60 attempts x 50ms: ignoring the ctx takes seconds, honouring it is
	// immediate, so the two outcomes are unambiguous.
	sess := unreachableSession(t, 60)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- sess.Reconnect(ctx) }()

	time.Sleep(120 * time.Millisecond) // let a dial fail and a backoff start
	cancelledAt := time.Now()
	cancel()

	var err error
	select {
	case err = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Reconnect never returned")
	}
	if elapsed := time.Since(cancelledAt); elapsed > 400*time.Millisecond {
		t.Errorf("Reconnect took %v to return after cancellation — it ran on through the attempt budget",
			elapsed.Round(time.Millisecond))
	}
	if !errors.Is(err, context.Canceled) {
		t.Errorf("Reconnect returned %v, want an error wrapping context.Canceled", err)
	}
	if !sess.IsClosed() {
		t.Error("session not closed after a cancelled reconnect — IsClosed is the consumer's only signal, so it would never rebuild")
	}
	if got := sess.lifecycle.state.load(); got != SessionStateClosed {
		t.Errorf("state = %v, want Closed", got)
	}
}

// TestReconnect_EveryExitLeavesConnectedOrClosed is the invariant itself, driven
// over each way a reconnect can end.
func TestReconnect_EveryExitLeavesConnectedOrClosed(t *testing.T) {
	cases := []struct {
		name string
		run  func(t *testing.T) *Session
	}{
		{
			name: "attempts exhausted",
			run: func(t *testing.T) *Session {
				sess := unreachableSession(t, 2)
				_ = sess.Reconnect(context.Background())
				return sess
			},
		},
		{
			name: "context cancelled",
			run: func(t *testing.T) *Session {
				sess := unreachableSession(t, 60)
				ctx, cancel := context.WithCancel(context.Background())
				done := make(chan struct{})
				go func() { _ = sess.Reconnect(ctx); close(done) }()
				time.Sleep(80 * time.Millisecond)
				cancel()
				waitFor(t, done, 5*time.Second, "Reconnect after cancellation")
				return sess
			},
		},
		{
			name: "session closed mid-attempt",
			run: func(t *testing.T) *Session {
				sess := unreachableSession(t, 60)
				done := make(chan struct{})
				go func() { _ = sess.Reconnect(context.Background()); close(done) }()
				time.Sleep(80 * time.Millisecond)
				// The real API, not markClosed: Close is what a consumer calls,
				// and it also drives the FSM transition.
				_ = sess.Close()
				waitFor(t, done, 5*time.Second, "Reconnect after close")
				return sess
			},
		},
		{
			name: "abandoned Reconnecting state",
			run: func(t *testing.T) *Session {
				sess := unreachableSession(t, 2)
				// Nobody owns this state: an earlier attempt ended without
				// resolving it. Reconnect must take it over, not decline it.
				sess.lifecycle.state.value.Store(uint32(SessionStateReconnecting))
				_ = sess.Reconnect(context.Background())
				return sess
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess := tc.run(t)
			switch got := sess.lifecycle.state.load(); got {
			case SessionStateClosed, SessionStateConnected:
			default:
				t.Errorf("state after %q = %v; a session left in %v is invisible to a consumer polling IsClosed()",
					tc.name, got, got)
			}
		})
	}
}

func waitFor(t *testing.T, done <-chan struct{}, d time.Duration, what string) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(d):
		t.Fatalf("%s did not return within %v", what, d)
	}
}

// TestReconnect_CleanupKeepsTheUserChannel is the bug a power-cycle found on
// hardware and no stub test had caught.
//
// Reconnect wipes activeNotifications up front, then issues a best-effort delete
// for the handles it snapshotted. Session.SumDeleteDeviceNotification clears
// notificationChannel whenever activeNotifications is empty — a rule that exists
// so a user who deletes their last subscription can subscribe again with a
// different channel. During a reconnect that map is empty by construction, so the
// internal cleanup nils the channel, and resubscribeNotifications then returns
// early on savedChannel == nil without a single log line.
//
// Observed consequence on a power-cycled TC2: reconnect reported success, the FSM
// said Connected, IsClosed() stayed false, and not one notification ever arrived
// again. A consumer polling IsClosed() has no way to notice.
func TestReconnect_CleanupKeepsTheUserChannel(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	// One Add per symbol, which is also what a TC2 does — the shape this bug was
	// found on.
	if !c.capabilities.SumAddNotifStateCAS(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		return buildSumDeleteNotifPayload(make([]ReturnCode, len(req)/4))
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	// State as it stands when a reconnect begins: one subscription, and the
	// config + channel that a resubscribe will need.
	const handle = 0xAB01
	sym := preSeedTypedSymbol(sess, "MAIN.keepchan", 0xE300)
	ch := make(chan *Update, 4)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.notificationChannel = ch
	sess.notifications.addConfig(NotificationConfig{SymbolName: "MAIN.keepchan", TransmissionMode: TransModeServerOnChange})
	sess.notifications.lock.Unlock()

	// Exactly what Reconnect does: snapshot the handles, wipe the map, then
	// release the old registrations.
	sess.notifications.lock.Lock()
	saved := []uint32{handle}
	sess.notifications.activeNotifications = make(map[uint32]activeNotification)
	sess.notifications.lock.Unlock()
	sess.bestEffortDeleteNotifications(context.Background(), saved)

	sess.notifications.lock.Lock()
	gotCh := sess.notifications.notificationChannel
	pending := len(sess.notifications.pending)
	sess.notifications.lock.Unlock()

	if gotCh == nil {
		t.Error("cleanup cleared notificationChannel; resubscribeNotifications will return early and no notification will ever be restored")
	}
	if pending == 0 {
		t.Error("cleanup dropped the saved configs; there is nothing left to resubscribe")
	}

	// And the end-to-end consequence: a resubscribe must actually reach the PLC.
	var adds atomic.Int32
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: 0xAB02}
	})
	if err := sess.resubscribeNotifications(); err != nil {
		t.Fatalf("resubscribeNotifications: %v", err)
	}
	if adds.Load() == 0 {
		t.Error("resubscribe issued no Add — the subscription is gone for the life of the session")
	}
}

// TestReconnect_FailedHandleReleaseIsRetried: the pre-reconnect snapshot is the
// only record of handles that still exist on the PLC, so it must not be thrown
// away on a release that did not land.
//
// Found by flapping the link against a real TC2 through the proxy: with route
// registration skipped (a pre-registered route, which is common) the release
// attempt runs before anything has proved the transport works, reports
// "requested=3 deleted=0", and the snapshot is cleared anyway. Every flap then
// leaves another three registrations in the PLC's notification table — the
// accumulation this cleanup exists to prevent, reintroduced by moving the release
// earlier.
func TestReconnect_FailedHandleReleaseIsRetried(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const attempts = 3
	sess := newDialableTestSession(t, srv.host, srv.port, attempts)

	var releaseAttempts atomic.Int32
	// Refuse every delete with a code that is NOT success-equivalent, so no
	// attempt ever lands and the snapshot must survive for the next one.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		releaseAttempts.Add(1)
		codes := make([]ReturnCode, len(req)/4)
		for i := range codes {
			codes[i] = ReturnCodeDeviceError
		}
		return buildSumDeleteNotifPayload(codes)
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		releaseAttempts.Add(1)
		return ReturnCodeDeviceError
	})
	// Route probe fine, reload always fails: the loop runs its full budget.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	srv.onRead(GroupSymbolUploadInfo, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	sess.notifications.lock.Lock()
	sym := &symbol{FullName: "MAIN.retryrelease", Name: "MAIN.retryrelease", DataType: "INT", Length: 2, Handle: 0xE400}
	sess.notifications.activeNotifications[0xBE01] = activeNotification{Sym: sym, Ch: make(chan *Update, 1)}
	sess.notifications.lock.Unlock()

	// Full discovery had been done, so the reload path really runs — and fails
	// against the stub above, which is what makes the loop take every attempt.
	sess.cache.lock.Lock()
	sess.cache.symbolsFullyLoaded = true
	sess.cache.lock.Unlock()

	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	_ = sess.Reconnect(context.Background())

	if got := releaseAttempts.Load(); got < 2 {
		t.Errorf("release attempted %d time(s) across %d reconnect attempts; a release that did not land must be retried, not discarded",
			got, attempts)
	}
}

// TestReconnect_HandleReleaseRetryIsBounded: retrying is right, retrying forever
// is not. Production runs with unbounded reconnect attempts by default, so a PLC
// that keeps rejecting the delete would be asked once per attempt for the life of
// the session. After a few rounds the handles are better left to the orphan
// reaper, which deletes them if they ever stream again.
func TestReconnect_HandleReleaseRetryIsBounded(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// More reconnect attempts than release attempts, so the cap is what limits it.
	sess := newDialableTestSession(t, srv.host, srv.port, preReconnectReleaseAttempts+4)

	var releaseAttempts atomic.Int32
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		releaseAttempts.Add(1)
		codes := make([]ReturnCode, len(req)/4)
		for i := range codes {
			codes[i] = ReturnCodeDeviceError
		}
		return buildSumDeleteNotifPayload(codes)
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		releaseAttempts.Add(1)
		return ReturnCodeDeviceError
	})
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	srv.onRead(GroupSymbolUploadInfo, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	sess.notifications.lock.Lock()
	sym := &symbol{FullName: "MAIN.bounded", Name: "MAIN.bounded", DataType: "INT", Length: 2, Handle: 0xE500}
	sess.notifications.activeNotifications[0xBE02] = activeNotification{Sym: sym, Ch: make(chan *Update, 1)}
	sess.notifications.lock.Unlock()
	sess.cache.lock.Lock()
	sess.cache.symbolsFullyLoaded = true
	sess.cache.lock.Unlock()

	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	_ = sess.Reconnect(context.Background())

	// Two-sided on purpose. "at most N" alone passed with the release removed from
	// the reconnect loop entirely (0 <= 3), which is the opposite defect and was
	// only caught by a sibling test. The session is given more reconnect attempts
	// than the release cap, so the count is exactly the cap.
	if got := int(releaseAttempts.Load()); got != preReconnectReleaseAttempts {
		t.Errorf("release attempted %d times, want exactly %d — fewer means the retry was dropped, more means an unreleasable "+
			"handle is retried on every reconnect attempt forever",
			got, preReconnectReleaseAttempts)
	}
}

// TestReconnect_PreReconnectHandlesReleasedWhenTransportIsUp: Reconnect empties
// activeNotifications up front and keeps the handles only in a local snapshot,
// releasing them at a point reached only after BOTH the route probe and the
// symbol reload have succeeded. A reconnect whose dial and route come up but
// whose reload keeps failing therefore has a live, routed transport on every
// attempt and still never issues those deletes — the handles stay in the PLC's
// notification table, and a session flapping this way accumulates them, which is
// the table exhaustion (Beckhoff #268) the cleanup exists to prevent.
//
// What this does NOT claim: once the loop gives up the transport is gone, so
// nothing can be deleted then. The fix is to release while the transport is
// usable, not to keep trying afterwards.
func TestReconnect_PreReconnectHandlesReleasedWhenTransportIsUp(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess := newDialableTestSession(t, srv.host, srv.port, 2)

	var deletedMu sync.Mutex
	var deleted []uint32
	// The release goes out as a sum-delete; record the handles it carries.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		deletedMu.Lock()
		for i := 0; i+4 <= len(req); i += 4 {
			deleted = append(deleted, binary.LittleEndian.Uint32(req[i:i+4]))
		}
		deletedMu.Unlock()
		codes := make([]ReturnCode, len(req)/4)
		return buildSumDeleteNotifPayload(codes)
	})
	// Per-handle fallback, in case the sum path is unavailable.
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		deletedMu.Lock()
		deleted = append(deleted, h)
		deletedMu.Unlock()
		return ReturnCodeNoErrors
	})
	// Route probe succeeds every attempt, so the transport is routed and usable;
	// the symbol reload is what fails, so the loop exhausts.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	srv.onRead(GroupSymbolUploadInfo, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	// A subscription for Reconnect to snapshot.
	sess.notifications.lock.Lock()
	sym := &symbol{FullName: "MAIN.flap", Name: "MAIN.flap", DataType: "INT", Length: 2, Handle: 0xE200}
	sess.notifications.activeNotifications[0xBEEF] = activeNotification{Sym: sym, Ch: make(chan *Update, 1)}
	sess.notifications.lock.Unlock()

	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	_ = sess.Reconnect(context.Background())

	deletedMu.Lock()
	got := append([]uint32(nil), deleted...)
	deletedMu.Unlock()
	if !slices.Contains(got, 0xBEEF) {
		t.Errorf("pre-reconnect handle 0xBEEF was never released (deletes seen: %v) — it stays in the PLC notification table while the session keeps reconnecting", got)
	}
}

// TestReconnect_UnservedPLCTriggersCooldown: a PLC that accepts the TCP
// connection and then answers nothing must not be hammered.
//
// This is the .224 shape, seen in this lab for months: connect succeeds, the
// route registers "successfully", and every request times out. Beckhoff's own
// maintainer describes the mechanism — the TwinCAT router expects exactly one TCP
// connection per remote IP and drops the older one whenever a new connection is
// accepted (Beckhoff/ADS#85) — so a client that redials every backoff sustains
// the fight rather than resolving it. Field observation matches: the device often
// serves again once something stops trying entirely for a while.
//
// So after a few consecutive unserved attempts the loop must go quiet: no
// sockets, no route registration, for a cooldown period. Distinguishing feature
// of "unserved" is that the dial SUCCEEDS and the request then times out —
// unreachable hosts (refused dials) are a different failure and keep their fast
// retries.
func TestReconnect_UnservedPLCTriggersCooldown(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// Accept the connection, then answer nothing at all — the .224 shape. The
	// silence has to land on a step AFTER the dial, so route registration is
	// skipped (it is UDP and there is no responder here, which would be a
	// different failure) and the symbol reload is what goes unanswered.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolUploadInfo), time.Hour)
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolUploadInfo), time.Hour)

	sess := newDialableTestSession(t, srv.host, srv.port, 0) // unbounded attempts
	sess.route = &routeManager{skipRegistration: true}
	sess.requestTimeout = 200 * time.Millisecond
	sess.cache.symbolsFullyLoaded = true
	sess.lifecycle.unservedCooldown = 2 * time.Second
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

	done := make(chan struct{})
	go func() { _ = sess.Reconnect(context.Background()); close(done) }()
	t.Cleanup(func() { _ = sess.Close(); <-done })

	// Let it burn through the unserved-attempt allowance, then watch it hold off.
	time.Sleep(3 * time.Second)
	duringCooldown := srv.accepts()
	time.Sleep(1500 * time.Millisecond)
	afterQuiet := srv.accepts()

	t.Logf("dials: %d by the time the cooldown started, %d after a further 1.5s", duringCooldown, afterQuiet)
	if afterQuiet-duringCooldown > 2 {
		t.Errorf("%d further dials during a %v cooldown — an unserved PLC is being hammered, which is what keeps the router losing",
			afterQuiet-duringCooldown, sess.lifecycle.unservedCooldown)
	}
	if duringCooldown == 0 {
		t.Error("never dialed at all; the test did not exercise the path")
	}
}

// TestReconnect_RefusedDialKeepsFastRetries: the cooldown must not slow down the
// ordinary case. A refused dial means the PLC is down or unreachable, and the
// router is not in a bad state, so retries stay on the configured backoff.
func TestReconnect_RefusedDialKeepsFastRetries(t *testing.T) {
	sess := unreachableSession(t, 0)            // port 1: instantly refused, unbounded attempts
	sess.lifecycle.unservedCooldown = time.Hour // would be catastrophic if applied here

	done := make(chan struct{})
	go func() { _ = sess.Reconnect(context.Background()); close(done) }()
	t.Cleanup(func() { _ = sess.Close(); <-done })

	// fastBackoff is 50ms, so 5 attempts is ~250ms of work. Polled rather than
	// slept: the assertion is the attempt count, and a fixed second spent waiting
	// for it proves nothing the poll does not.
	deadline := time.Now().Add(time.Second)
	var got int64
	for time.Now().Before(deadline) {
		if got = sess.lifecycle.reconnectAttemptsForTest(); got >= 5 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Errorf("only %d attempts in 1s against a refused port; a refused dial must not enter the unserved cooldown", got)
}

// TestConnect_VerifiesTheLinkAnswersEvenWithoutRouteRegistration: Connect must
// never report success against a PLC that accepts the socket and answers nothing.
//
// The liveness check used to live inside the route-registration branch, so a
// caller with a pre-registered route (no WithRoute, or WithSkipRouteRegistration)
// got no check at all. Measured against a TC/RTOS device in this state: Connect
// returned nil in 5.01s, IsClosed() false, FSM Connected — and every subsequent
// request timed out. That is the invisible-stuck state a consumer polling
// IsClosed() cannot detect.
func TestConnect_VerifiesTheLinkAnswersEvenWithoutRouteRegistration(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// Accepts the connection; answers nothing.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Hour)

	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(300*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		// No WithRoute: the route is assumed to exist already, so registration —
		// and with it the old liveness check — is skipped.
		//
		// WithoutAmsPeerFallback matters here: without it this test silently bound
		// 0.0.0.0:48898, the host's real AMS port. On a machine running TwinCAT the
		// bind fails and the test still passes (it only asserts err != nil), so the
		// collision is invisible. It also made the fallback part of what this test
		// exercised, which belongs in the peer-route tests.
		WithoutAmsPeerFallback(),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	err = sess.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect reported success against a PLC that answered nothing; the session is deaf but looks healthy")
	}
	// The error has to name what was tried, or the operator cannot tell a deaf PLC
	// from a misconfigured one. Asserting only err != nil let the whole liveness
	// check — the second-opinion ReadState and the peer fallback — be deleted with
	// this test still green.
	for _, want := range []string{"GetSymbolVersion", "ReadState"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not mention %s; it should say which services were tried", err, want)
		}
	}
	if state := sess.lifecycle.state.load(); state == SessionStateConnected {
		t.Error("session left Connected after a failed connect")
	}
	sess.peerMu.Lock()
	ln := sess.peerLn
	sess.peerMu.Unlock()
	if ln != nil {
		t.Error("a listener was bound although the fallback is disabled")
	}
}

// TestReconnect_DoesNotReRegisterRouteEveryAttempt: a session registers its route
// at most once, however many times it reconnects.
//
// ensureRoute registers whenever its probe fails, and the probe fails on every
// attempt against a PLC that answers nothing — so an unbounded reconnect loop
// registered the same route dozens of times. On a TC/RTOS device in this lab that
// left the runtime route table holding TWO entries for our NetID where the
// persisted config has one, after which the router began answering on a
// connection it opened to us instead of ours, and the session stopped working
// entirely. Registering once is enough; if the route is registered and the PLC
// still will not talk, more registrations cannot help.
func TestReconnect_DoesNotReRegisterRouteEveryAttempt(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// The PLC accepts TCP and answers no ADS request, so every probe fails.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Hour)

	sess := newDialableTestSession(t, srv.host, srv.port, 6)
	sess.routerPort = router.port
	sess.route = &routeManager{
		name:              "go-ads-test",
		username:          "Administrator",
		password:          secret("1"),
		activationTimeout: 300 * time.Millisecond,
	}
	sess.requestTimeout = 200 * time.Millisecond
	sess.lifecycle.unservedCooldown = 300 * time.Millisecond
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

	_ = sess.Reconnect(context.Background())

	// One per unserved episode, not one per attempt. Re-registering the correct
	// route is the measured recovery for a mute router, so a session that has
	// concluded the PLC is silent is allowed one more — but a plain retry loop
	// must not register every time round.
	got := router.registrations()
	if got == 0 {
		t.Error("no registration at all; the route was never established")
	}
	if got >= 6 {
		t.Errorf("route registered %d times across 6 reconnect attempts — that is once per attempt, which is the storm this guards against", got)
	}
	t.Logf("route registered %d time(s) across 6 attempts", got)
}

// TestReconnect_ReRegistersRouteToHealAMuteDevice: re-registering our own route is
// the measured way back from a router that has stopped answering, so a reconnect
// loop that has concluded the PLC is silent must be allowed to try it.
//
// The state, measured on TC3.1.4024 and TC3.1.4026: a foreign NetID claimed the
// address the PLC routes to us, and TC3 keys its route table by ADDRESS, so the
// device answered nothing at all — not on our connection, not on one it opened.
// One registration of our own NetID for our own address rebound it and both
// devices returned to normal service immediately.
//
// So the rule is neither "register every attempt" (which is how the address gets
// contested in the first place) nor "register once per session, ever" (which locks
// out the recovery). It is once per unserved episode.
func TestReconnect_ReRegistersRouteToHealAMuteDevice(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// The device answers only once it has seen a SECOND registration: the first is
	// the session establishing its route, the second is the healing one.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		if router.registrations() < 2 {
			// Outlast the client's request timeout without answering: silence, not
			// a malformed reply, is what a router in this state produces — and only
			// a plain deadline counts as "unserved".
			time.Sleep(400 * time.Millisecond)
		}
		return ReturnCodeNoErrors, []byte{12}
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 40)
	sess.routerPort = router.port
	sess.route = &routeManager{
		name:              "go-ads-test",
		username:          "Administrator",
		password:          secret("1"),
		activationTimeout: 500 * time.Millisecond,
	}
	sess.callbackIP = "192.168.3.52"
	sess.requestTimeout = 200 * time.Millisecond
	sess.lifecycle.unservedCooldown = 300 * time.Millisecond
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

	done := make(chan error, 1)
	go func() { done <- sess.Reconnect(context.Background()) }()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("reconnect never recovered: %v (registrations=%d)", err, router.registrations())
		}
	case <-time.After(30 * time.Second):
		t.Fatalf("reconnect did not finish; registrations=%d", router.registrations())
	}

	if got := router.registrations(); got < 2 {
		t.Errorf("registrations = %d, want at least 2: the session must be allowed one healing re-registration after concluding the PLC is silent", got)
	} else {
		t.Logf("recovered after %d registrations", got)
	}
	if state := sess.lifecycle.state.load(); state != SessionStateConnected {
		t.Errorf("state = %v, want Connected after recovery", state)
	}
}

// TestReconnect_ForceRegistrationRegistersOnEveryReconnect: WithForceRouteRegistration
// promises registration on every Connect AND every Reconnect, so a session that
// sets it must register again on each reconnect.
//
// The option was honoured unconditionally on Connect and then overruled by the
// once-per-session latch on Reconnect, so "always re-register" meant "register
// once, then stop" — which fails exactly the case its godoc names: a device with
// non-persistent routes that forgets its route table on reboot is reconnected to
// without a re-registration, and the session then waits out awaitRouteActive on a
// route the PLC no longer has.
//
// Three reconnects, not one: asserting a single re-registration would also pass
// against the latch, whose one healing registration per unserved-cooldown episode
// is a different mechanism (see TestReconnect_ReRegistersRouteToHealAMuteDevice).
// The probe here always succeeds, so no unserved episode can occur and every
// registration observed is the option's own doing.
func TestReconnect_ForceRegistrationRegistersOnEveryReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// Always answered, so the probe and awaitRouteActive both succeed: this
	// isolates the force flag from the probe-failure fallback path.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{12}
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 6)
	sess.routerPort = router.port
	sess.route = &routeManager{
		name:                   "go-ads-test",
		username:               "Administrator",
		password:               secret("1"),
		forceRouteRegistration: true,
		activationTimeout:      300 * time.Millisecond,
	}
	t.Cleanup(func() { sess.Close() })

	const reconnects = 3
	for i := 1; i <= reconnects; i++ {
		sess.lifecycle.state.transitionTo(SessionStateDisconnected)
		if err := sess.Reconnect(context.Background()); err != nil {
			t.Fatalf("reconnect %d of %d: %v (registrations=%d)", i, reconnects, err, router.registrations())
		}
	}

	if got := router.registrations(); got != reconnects {
		t.Errorf("WithForceRouteRegistration: registrations = %d after %d reconnects, want %d (the godoc and R-ROUTE-005 both say every Connect and Reconnect)",
			got, reconnects, reconnects)
	}
}

// gateOnLog pins the goroutine that logs a chosen message until the test releases
// it, which is how these tests reach a window that is otherwise nanoseconds wide.
//
// Reconnect's tail — mark the transport live, transition to Connected, log
// "reconnect successful", return, run the defers — has no seam a test can drive:
// the whole stretch is CPU-only, so a drop injected from outside lands after the
// defers essentially every time. The log call inside that stretch is the one place
// the session hands control to something the test owns.
//
// Only the FIRST match gates. Later ones pass straight through, so the recovery
// this pins the way open for is free to log the same line.
// watch is the shared state, so handlers cloned by WithAttrs/WithGroup gate on the
// same channels as the original.
type gateWatch struct {
	match     string
	reached   chan struct{}
	release   chan struct{}
	gateOnce  sync.Once
	signal    string
	signalled chan struct{}
	sigOnce   sync.Once
}

type gateOnLog struct {
	inner slog.Handler
	w     *gateWatch
}

// newGateOnLog gates the goroutine that logs `match`, and separately signals —
// without blocking — when some other goroutine logs `signal`.
func newGateOnLog(match, signal string) *gateOnLog {
	return &gateOnLog{
		inner: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn}),
		w: &gateWatch{
			match:     match,
			reached:   make(chan struct{}),
			release:   make(chan struct{}),
			signal:    signal,
			signalled: make(chan struct{}),
		},
	}
}

func (g *gateOnLog) Enabled(context.Context, slog.Level) bool { return true }

func (g *gateOnLog) Handle(ctx context.Context, r slog.Record) error {
	if g.w.signal != "" && strings.Contains(r.Message, g.w.signal) {
		g.w.sigOnce.Do(func() { close(g.w.signalled) })
	}
	if strings.Contains(r.Message, g.w.match) {
		first := false
		g.w.gateOnce.Do(func() { first = true })
		if first {
			close(g.w.reached)
			<-g.w.release
		}
	}
	return g.inner.Handle(ctx, r)
}

func (g *gateOnLog) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &gateOnLog{inner: g.inner.WithAttrs(attrs), w: g.w}
}

func (g *gateOnLog) WithGroup(name string) slog.Handler {
	return &gateOnLog{inner: g.inner.WithGroup(name), w: g.w}
}

// TestReconnect_DropWhileFinishingIsNotLost: a drop that lands while a reconnect
// is finishing must still be recovered.
//
// Reconnect holds reconnectOwner until its deferred release runs, which is AFTER
// it has marked the transport live and gone Connected. A drop in that gap takes
// the session to Disconnected and spawns a Reconnect that loses the ownership CAS
// and returns immediately — so the drop is acknowledged by the FSM and then
// dropped on the floor. Nothing retries: the owner is on its way out, and
// heartbeatWatch skips while disconnected.
//
// The session then sits Disconnected with IsClosed() false and no retry loop,
// which is precisely the state a consumer polling IsClosed() cannot see (see this
// file's header). The same gap orphans a reconnectDone that Close() waits on
// unconditionally, so Close() hangs too — asserted here as well, since it is the
// same root cause.
func TestReconnect_DropWhileFinishingIsNotLost(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 40)
	gate := newGateOnLog("reconnect successful", "reconnect already in progress")
	sess.logger = slog.New(gate)
	// The drop we inject is delivered the way the read loop delivers one, so the
	// auto path has to be the thing that recovers it.
	sess.lifecycle.autoReconnect = true
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

	first := make(chan error, 1)
	go func() { first <- sess.Reconnect(context.Background()) }()

	select {
	case <-gate.w.reached:
	case err := <-first:
		t.Fatalf("reconnect finished without reaching the success log: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("reconnect never reached the success log")
	}

	// Pinned inside the window: transport live, state Connected, owner still held.
	if got := sess.lifecycle.state.load(); got != SessionStateConnected {
		t.Fatalf("state = %v at the success log, want Connected — the gate is in the wrong place", got)
	}
	if !sess.lifecycle.reconnectOwner.Load() {
		t.Fatal("reconnectOwner is already released at the success log — the gate is in the wrong place")
	}

	// The drop lands here, exactly as callOnDrop would deliver it.
	sess.triggerReconnect()

	// Wait for the reconnect it spawned to actually LOSE the ownership CAS before
	// releasing the gate. Without this the test is a race it usually wins: the
	// owner is released microseconds after triggerReconnect returns, so the new
	// goroutine's CAS normally succeeds and the window is never exercised.
	select {
	case <-gate.w.signalled:
	case <-time.After(10 * time.Second):
		t.Fatal("the drop's reconnect never reported losing the ownership CAS; the window was not exercised")
	}
	close(gate.w.release)

	if err := <-first; err != nil {
		t.Fatalf("first reconnect returned %v, want nil", err)
	}

	// The session must end up Connected (recovered) or Closed (gave up loudly).
	// Disconnected forever is the failure this test exists for.
	deadline := time.Now().Add(15 * time.Second)
	for {
		state := sess.lifecycle.state.load()
		if state == SessionStateConnected || state == SessionStateClosed {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("session parked in %v with IsClosed()=%v and no reconnect owner (%v): "+
				"the drop that landed while the previous reconnect was finishing was acknowledged and then abandoned",
				state, sess.IsClosed(), sess.lifecycle.reconnectOwner.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Same root cause, second symptom: triggerReconnect may have installed a fresh
	// reconnectDone that no owner will ever close, and Close() waits on it with no
	// timeout.
	closed := make(chan struct{})
	go func() { defer close(closed); sess.Close() }()
	select {
	case <-closed:
	case <-time.After(10 * time.Second):
		t.Fatal("Close() hung: reconnectDone was orphaned by the abandoned drop")
	}
}

// TestConnect_FailedRouteActivationLeavesNothingRunning: a Connect that reports
// failure must not leave a live transport behind.
//
// Both route-stage error returns in Connect skipped tearDownAndReset, unlike every
// sibling path in the same function. The socket stayed open, the Client's workers
// (listen, transmit, recvWorkers) kept running, and the deferred re-arm restored
// onDrop — so when the PLC eventually closed that abandoned socket, the session
// silently began reconnecting a Connect the caller had been told failed. If it
// then succeeded, the caller holds a Session it believes is dead and never reads
// from, while a second Client publishes a second transmitWorker onto the same
// shared tx.sendChannel and frames go to whichever socket wins.
func TestConnect_FailedRouteActivationLeavesNothingRunning(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// The router ACKs the registration, but the device never serves the route:
	// silence, which is what awaitRouteActive is there to catch.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		time.Sleep(400 * time.Millisecond)
		return ReturnCodeNoErrors, []byte{3}
	})

	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(150*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		WithRoute("go-ads-test", "Administrator", "1"),
		WithHostIP("127.0.0.1"),
		WithRouteActivationTimeout(600*time.Millisecond),
		WithoutAmsPeerFallback(),
		WithBackoff(fastBackoff()),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	sess.routerPort = router.port
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err == nil {
		t.Fatal("Connect reported success although the route never activated")
	}

	// The Client that was published during the attempt must be finished with.
	if c := sess.client.Load(); c != nil && c.ctx != nil && c.ctx.Err() == nil {
		t.Error("the Client published during the failed Connect is still live: its workers are running on an open socket")
	}

	// A retry is explicitly allowed from here (the rollback leaves Disconnected,
	// and Disconnected -> Connecting is a legal edge). It must not end up with two
	// Clients on the shared transport: the first one's transmitWorker would still
	// be competing for tx.sendChannel and writing to a socket that is gone.
	before := srv.accepts()
	_ = sess.Connect(context.Background())
	if got := srv.accepts() - before; got != 1 {
		t.Errorf("the retry produced %d new connections, want 1: the abandoned transport was never closed, "+
			"so the route stage redialed on top of it", got)
	}
}

// TestTrackGoroutine_RefusesAfterClose: registering a background goroutine and
// deciding whether the session is closed must be one atomic step.
//
// A bare isClosed() check before waitGroup.Add is a TOCTOU. Close can run to
// completion in the gap — its Wait returns with the counter at 0 — and the late Add
// is then exactly what sync.WaitGroup reports as "Add called concurrently with
// Wait", which panics the process rather than failing anything gracefully. The
// orphan-delete path reaches this from a USER goroutine (AddSymbolNotification ->
// endSubscribe -> replayEarlySamples -> dispatchSample -> tryOrphanDelete), so it
// is not confined to internal timing.
func TestTrackGoroutine_RefusesAfterClose(t *testing.T) {
	sess := &Session{
		logger:    getDefaultLogger(),
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
	}

	ran := make(chan struct{}, 1)
	if !sess.trackGoroutine(func() { ran <- struct{}{} }) {
		t.Fatal("refused to start a goroutine on a live session")
	}
	select {
	case <-ran:
	case <-time.After(2 * time.Second):
		t.Fatal("tracked goroutine never ran")
	}
	sess.lifecycle.waitGroup.Wait()

	sess.markClosed()
	if sess.trackGoroutine(func() { t.Error("goroutine started on a closed session") }) {
		t.Error("trackGoroutine started a goroutine after the session was closed: the Add can land after Close's Wait has " +
			"already returned, which is WaitGroup misuse and panics the process")
	}
}

// TestOrphanDelete_NotStartedAfterClose: the orphan reaper is the path that reaches
// trackGoroutine from a user goroutine, so it gets its own check — including that a
// refusal releases what it reserved, or a genuinely leaked handle stays locked out
// of the reaper for the whole throttle window.
func TestOrphanDelete_NotStartedAfterClose(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var deletes atomic.Int32
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	sess.markClosed()

	const unknown = uint32(0xDEAD10CC)
	sess.tryOrphanDelete(unknown)
	time.Sleep(300 * time.Millisecond)

	if got := deletes.Load(); got != 0 {
		t.Errorf("%d orphan delete(s) issued after the session was closed", got)
	}
	sess.notifications.orphanMu.Lock()
	_, throttled := sess.notifications.orphanSeen[unknown]
	sess.notifications.orphanMu.Unlock()
	if throttled {
		t.Error("the refused attempt left its throttle entry behind: a genuinely leaked handle would go unreaped for the " +
			"whole window because it happened to fire as the session closed")
	}
	if len(sess.notifications.orphanSem) != 0 {
		t.Errorf("the refused attempt leaked a semaphore slot (%d held)", len(sess.notifications.orphanSem))
	}
}

// TestReconnect_RuntimeNotRunningDoesNotBurnAttempts: a PLC in CONFIG must not walk
// the session through its reconnect budget.
//
// The RUN gate on AddSymbolNotifications fires inside the reconnect loop's
// resubscribe, and an instant refusal costs no network time — so the whole attempt
// budget burns at the backoff rate and giveUpReconnecting CLOSES a session whose
// only problem is a runtime that is not running. That is the opposite of the
// contract: stay up, keep polling, resume when it returns.
func TestReconnect_RuntimeNotRunningDoesNotBurnAttempts(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{4}
	})
	// The resubscribe uses the batch path, so this group has to answer or the second
	// phase fails on a parse error long before reaching the behaviour under test —
	// the same stub gap that made three earlier tests pass for the wrong reason.
	var nextHandle atomic.Uint32
	nextHandle.Store(0x4200)
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		items := make([]sumNotifResponse, len(req)/40)
		for i := range items {
			items[i] = sumNotifResponse{Error: ReturnCodeNoErrors, Handle: nextHandle.Add(1)}
		}
		return buildSumAddNotifPayload(items)
	})
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		codes := make([]ReturnCode, len(req)/4)
		for i := range codes {
			codes[i] = ReturnCodeNoErrors
		}
		return buildSumDeleteNotifPayload(codes)
	})

	const attempts = 3
	sess := newDialableTestSession(t, srv.host, srv.port, attempts)

	// A subscription on file, and a runtime that is not running: the resubscribe
	// inside the reconnect loop is refused by the gate every time.
	ch := make(chan *Update, 4)
	preSeedTypedSymbol(sess, "MAIN.waiting", 0x4100)
	sess.notifications.lock.Lock()
	sess.notifications.notificationChannel = ch
	sess.notifications.addConfig(NotificationConfig{SymbolName: "MAIN.waiting", TransmissionMode: TransModeServerOnChange})
	sess.notifications.lock.Unlock()
	sess.recordRuntimeState(ADSStateConfig)

	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	done := make(chan error, 1)
	go func() { done <- sess.Reconnect(context.Background()) }()

	// Long enough that an attempt-consuming loop would exhaust 3 attempts at the
	// 50ms test backoff and close the session many times over.
	select {
	case err := <-done:
		t.Fatalf("Reconnect returned %v while the runtime was not running; it should keep waiting", err)
	case <-time.After(2 * time.Second):
	}
	if sess.IsClosed() {
		t.Error("the session closed itself because the PLC was in CONFIG: a runtime that is not running is not a reconnect failure")
	}

	// And it recovers by itself once the runtime is back, without being rebuilt.
	sess.recordRuntimeState(ADSStateRun)
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Reconnect after the runtime returned: %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("Reconnect never completed after the runtime returned to RUN")
	}
	if state := sess.lifecycle.state.load(); state != SessionStateConnected {
		t.Errorf("state = %v, want Connected", state)
	}
}

// TestPeerListener_NotBoundAfterStop: once teardown has stopped the listener, a
// Connect that was on its way to binding must not.
//
// stopPeerListener read peerLn, unlocked, then waited on an empty peerWG. A Connect
// descheduled just before its bind would then bind AFTER Close returned, leaving
// 48898 and an accept loop held for the life of the process — in a session the
// caller believes is fully closed. The accept loop's own isClosed() escape only runs
// once a connection arrives, which on a dead PLC never happens.
func TestPeerListener_NotBoundAfterStop(t *testing.T) {
	sess := &Session{
		logger:    getDefaultLogger(),
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
	}
	sess.peerListenPort = freeLocalPort(t)

	sess.stopPeerListener()
	if err := sess.startPeerListener(); err == nil {
		sess.peerMu.Lock()
		ln := sess.peerLn
		sess.peerMu.Unlock()
		if ln != nil {
			_ = ln.Close()
		}
		t.Error("bound the inbound AMS port after the listener had been stopped: a Connect racing Close can leave the port and " +
			"an accept loop held for the process lifetime")
	}
}

// TestTearDownAndReset_ReleasesWaitersImmediately: a session-initiated teardown must
// fail in-flight requests with the reason, not let them sit out their timeout.
//
// readFrames returns on ctx.Done() without calling callOnDrop, so nothing else
// closed the Client's `dropped` channel on this path — the very signal `dropped`
// exists to provide.
func TestTearDownAndReset_ReleasesWaitersImmediately(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	// Answers nothing, so the request is still in flight when teardown happens.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Hour)

	sess := newDialableTestSession(t, srv.host, srv.port, 1)
	sess.requestTimeout = 30 * time.Second // far longer than this test may take
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	c := sess.client.Load()

	errCh := make(chan error, 1)
	go func() {
		_, err := c.GetSymbolVersion(context.Background())
		errCh <- err
	}()
	time.Sleep(200 * time.Millisecond) // let the request reach the wire

	go sess.tearDownAndReset()

	select {
	case err := <-errCh:
		if !errors.Is(err, ErrTransportClosed) {
			t.Logf("in-flight request returned %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("an in-flight request was not released by the teardown: it will wait out its full request timeout instead of " +
			"learning the transport is gone")
	}
}

// TestGiveUpReconnecting_TearsDownTheTransport: giving up must actually tear the
// session down, not merely flip the FSM to Closed.
//
// The bug this pins: giveUpReconnecting released PLC-side resources only, gated on
// winning the transition to Closed — no context cancel, no socket close, no peer
// listener release. The user's later Close() then found the FSM already Closed and
// returned nil having done nothing, so port 48898, the transmit worker and every
// recv worker stayed alive for the life of the process. Reachable from any
// WithMaxReconnectAttempts session whose PLC does not come back.
func TestGiveUpReconnecting_TearsDownTheTransport(t *testing.T) {
	srv := startScriptableServer(t)
	sess := newDialableTestSession(t, srv.host, srv.port, 1)
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	c := sess.client.Load()

	// A bound listener stands in for the inbound-route port: the observable proof
	// that stopPeerListener ran, without needing a real PLC to connect back.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	sess.peerMu.Lock()
	sess.peerLn = ln
	sess.peerMu.Unlock()

	// Nothing to reconnect to: one attempt, one refusal, then give up.
	srv.stop()
	sess.transitionState(SessionStateDisconnected)
	if rerr := sess.Reconnect(context.Background()); rerr == nil {
		t.Fatalf("Reconnect = nil, want an error after exhausting attempts")
	}

	if lctx := sess.currentLifecycleCtx(); lctx.Err() == nil {
		t.Error("lifecycle context is still live after giving up: nothing keyed on it will ever stop")
	}
	// Deadline so a listener that is still open fails the assertion instead of
	// blocking here until the whole test binary times out.
	if tl, ok := ln.(*net.TCPListener); ok {
		_ = tl.SetDeadline(time.Now().Add(2 * time.Second))
	}
	if _, aerr := ln.Accept(); !errors.Is(aerr, net.ErrClosed) {
		t.Errorf("peer listener Accept = %v, want net.ErrClosed: the inbound port is still bound", aerr)
	}
	if !sess.IsClosed() {
		t.Error("IsClosed() = false after giving up: the consumer's only signal never fires")
	}

	// And the user's Close must still complete the blocking half.
	done := make(chan error, 1)
	go func() { done <- sess.Close() }()
	select {
	case cerr := <-done:
		if cerr != nil {
			t.Errorf("Close after giving up = %v, want nil", cerr)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung after giving up")
	}

	workers := make(chan struct{})
	go func() { c.waitGroup.Wait(); close(workers) }()
	select {
	case <-workers:
	case <-time.After(5 * time.Second):
		t.Error("client workers still running after give-up + Close")
	}
}

// TestConnect_ResetDuringLivenessProbeSpawnsNoRivalReconnect: a drop that lands
// while Connect is probing the link must not spawn a Reconnect that rebuilds the
// transport under Connect - and the consumer must still be told about the drop.
//
// Connect owns sess.tx / sess.client from the first publishWiredClient to the
// Connected transition, but ondrop is armed across most of that: the local
// handshake, the GetSymbolVersion/ReadState liveness probe, and the runtime-state
// read. (The route stage is not exposed - it disarms - and its two helpers re-arm
// from a defer in the MIDDLE of Connect, which is how the hole got there.) A RST
// in the armed window spawned a Reconnect that ran tearDownAndReset against the
// same tx while Connect was still building it: each cancelled the other's context
// and closed the other's socket, and after a Connect the caller was told had
// failed the session sat Connected on a second connection with IsClosed() false -
// a leaked socket, the Client's workers, the runtime watcher and an unbounded
// reconnect loop, per failed Connect. Unrecoverable in place, too: a retry gets
// "Connect already in progress".
//
// The other half of the invariant, and the reason the fix is not just "suppress
// the spawn": suppressing the rival goroutine must not suppress the drop SIGNAL.
// WithOnDisconnect is the only channel a consumer that neither polls IsClosed()
// nor inspects the FSM has, and the callback fires once - on the CAS's first
// detector - so a suppression placed above it loses it permanently rather than
// delaying it. Hence onDisconnect == 1 here.
func TestConnect_ResetDuringLivenessProbeSpawnsNoRivalReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	// A rival reconnect has to be able to SUCCEED, or "no second dial" and "a
	// second dial that failed" would look the same from the outside.
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})
	// Close without answering the very GetSymbolVersion the liveness probe issues:
	// a real reset inside the armed window, not a timeout. Disarms afterwards, so
	// the reconnect this used to spawn gets a working link.
	srv.dropConnAfter(CommandIDRead, 1)

	// "attempting reconnect" is logged before the rival's tearDownAndReset, so
	// gating on it parks the rival at the start of the damage instead of leaving
	// the interleaving to chance.
	gate := newGateOnLog("attempting reconnect", "reconnect successful")

	var disconnects atomic.Int64
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(500*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		// No WithRoute: that is what routes Connect through the armed liveness
		// block rather than the disarmed route stage.
		WithoutAmsPeerFallback(),
		WithBackoff(fastBackoff()),
		WithOnDisconnect(func() { disconnects.Add(1) }),
		WithLogger(slog.New(gate)),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if cerr := sess.Connect(context.Background()); cerr == nil {
		t.Fatal("Connect reported success although the link was reset during the liveness probe")
	}

	// If a rival was spawned it is parked at the gate. Let it run to completion
	// before asserting, so what gets asserted on is the finished leak rather than
	// a half-built one.
	spawned := false
	select {
	case <-gate.w.reached:
		spawned = true
		close(gate.w.release)
		select {
		case <-gate.w.signalled:
		case <-time.After(10 * time.Second):
			t.Fatal("a rival reconnect was spawned but never finished; cannot assert on a half-built transport")
		}
	case <-time.After(1500 * time.Millisecond):
	}
	// Reported, not asserted: the invariants below are what must hold, and the
	// test should not encode the buggy mechanism.
	t.Logf("rival reconnect spawned: %v", spawned)

	if state := sess.lifecycle.state.load(); state == SessionStateConnected {
		t.Errorf("state = %v after a Connect that returned an error: a rival Reconnect finished the job underneath it", state)
	}
	if got := srv.accepts(); got != 1 {
		t.Errorf("the server accepted %d connections, want 1: a second one was dialled while Connect still owned the transport", got)
	}
	if c := sess.client.Load(); c != nil && c.ctx != nil && c.ctx.Err() == nil {
		t.Error("the Client published during the failed Connect is still live: its workers are running on an open socket")
	}

	// The drop signal survives the suppression. Polled, because the callback runs
	// in its own goroutine.
	deadline := time.Now().Add(2 * time.Second)
	for disconnects.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("WithOnDisconnect never fired for a drop during Connect: the consumer is told the Connect failed and nothing else, " +
				"so a suppression placed above the callback dispatch has silently taken away its only drop signal")
		}
		time.Sleep(5 * time.Millisecond)
	}
	if got := disconnects.Load(); got != 1 {
		t.Errorf("onDisconnect fired %d times, want 1", got)
	}

	// And the session is still retryable, on one new connection - the contract
	// Connect's own doc states. Connect never cleared tx.disconnected, which only
	// ever worked because the suppressed Reconnect's dialAndStart did it: with the
	// spawn gone, the stale flag failed every request on the retry's perfectly
	// good socket.
	before := srv.accepts()
	if rerr := sess.Connect(context.Background()); rerr != nil {
		t.Fatalf("retry after the failed Connect returned %v, want nil: the session is neither reconnectable nor retryable", rerr)
	}
	if got := srv.accepts() - before; got != 1 {
		t.Errorf("the retry produced %d new connections, want 1", got)
	}
}

// TestReconnect_DropDuringTheTailIsNotErased: a drop observed while a reconnect
// is finishing must not be forgotten by the reconnect that is finishing.
//
// Sibling of TestReconnect_DropWhileFinishingIsNotLost above, one step earlier in
// the tail. That test injects the drop after "reconnect successful" is logged;
// this one lands it before, while the pre-reconnect handle cleanup is still
// running - i.e. before Reconnect stores disconnected=false on its way out.
//
// The bug: that store is a no-op on the happy path, because dialAndStart already
// cleared the flag once the workers were up. Its only effect is to erase a drop
// that landed in between - and tx.disconnected is the SOLE record of it, since
// the FSM has no Reconnecting->Disconnected edge. Erased, the adopt check in the
// deferred hand-off sees a healthy transport, nothing redials, and the session
// sits Connected on a dead socket with IsClosed() false: no data, and no signal
// the consumer can act on.
func TestReconnect_DropDuringTheTailIsNotErased(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 40)
	sess.lifecycle.autoReconnect = true
	// One saved handle, so takeNotificationHandles returns non-empty and the
	// cleanup below logs from inside the window we need to pin.
	sess.notifications.heartbeatHandle.Store(4242)
	gate := newGateOnLog("cleaned up pre-reconnect notification handles", "reconnect already in progress")
	sess.logger = slog.New(gate)
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	t.Cleanup(func() { _ = sess.Close() })

	first := make(chan error, 1)
	go func() { first <- sess.Reconnect(context.Background()) }()

	select {
	case <-gate.w.reached:
	case err := <-first:
		t.Fatalf("reconnect finished without reaching the cleanup log: %v", err)
	case <-time.After(15 * time.Second):
		t.Fatal("reconnect never reached the cleanup log")
	}

	// The gate sits after dialAndStart, so the flag is already clear here. If it
	// is not, the drop below would be indistinguishable from the state we started
	// in and the test would prove nothing.
	if sess.tx.disconnected.Load() {
		t.Fatal("transport still marked disconnected at the cleanup log — the gate is in the wrong place")
	}
	before := srv.accepts()

	// A real drop, delivered the way the read loop delivers one.
	srv.closeClientConns()

	// Poll until the drop is RECORDED, not merely injected. This is what makes the
	// ordering deterministic instead of hopeful: the erasing store is downstream of
	// the gate, so the flag must be observably true before the gate is released.
	deadline := time.Now().Add(10 * time.Second)
	for !sess.tx.disconnected.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the injected drop was never recorded on the transport; the window was not exercised")
		}
		time.Sleep(5 * time.Millisecond)
	}

	select {
	case <-gate.w.signalled:
	case <-time.After(10 * time.Second):
		t.Fatal("the drop's reconnect never reported losing the ownership CAS; the window was not exercised")
	}
	close(gate.w.release)

	if err := <-first; err != nil {
		t.Fatalf("first reconnect returned %v, want nil", err)
	}

	// The invariant, not the interleaving: a drop observed during a reconnect must
	// be adopted and redialled.
	deadline = time.Now().Add(15 * time.Second)
	for srv.accepts() <= before {
		if time.Now().After(deadline) {
			t.Fatalf("no redial after a drop during the reconnect tail (accepts stayed at %d): "+
				"state=%v IsClosed=%v disconnected=%v — the drop was erased on the way out",
				before, sess.lifecycle.state.load(), sess.IsClosed(), sess.tx.disconnected.Load())
		}
		time.Sleep(20 * time.Millisecond)
	}

	// And never Connected over a Client that has already been dropped.
	if state := sess.lifecycle.state.load(); state == SessionStateConnected {
		if c := sess.client.Load(); c != nil && c.ctx != nil && c.ctx.Err() != nil {
			t.Error("session reports Connected over a client whose context is already cancelled")
		}
	}
}

// TestConnect_ResetNamesTheRouteAsALikelyCause: the error a caller RECEIVES has to
// carry the diagnosis, not just the log line.
//
// Measured against 192.168.3.118 with its route table wiped: discovery resolved
// the target correctly, Connect then failed, and the caller got
// "transport dropped during connect: ... client transport closed" — nothing about
// routes. The useful sentence existed only in a log record at ERROR, so a consumer
// that surfaces err (which is what the Benthos plugin does) was back to guessing at
// exactly the failure this library exists to make legible.
func TestConnect_ResetNamesTheRouteAsALikelyCause(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	// Accept the TCP connection, then drop it on the first request — the wire
	// signature of a PLC with no route for our NetID.
	srv.dropConnAfter(CommandIDRead, 1)

	sess := newDialableTestSession(t, srv.host, srv.port, 1)
	t.Cleanup(func() { _ = sess.Close() })
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

	err := sess.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect succeeded against a stub that drops the first request")
	}
	msg := err.Error()
	for _, want := range []string{"route", "NetID"} {
		if !strings.Contains(msg, want) {
			t.Errorf("Connect error does not mention %q: %v\n"+
				"a caller that logs only this error cannot tell a missing route from a dead PLC", want, err)
		}
	}
}

// A PLC whose TCP stays up while ADS answers nothing must not hold Close for
// one request timeout per cached symbol handle.
func TestClose_UnresponsivePLCCostsOneTimeout(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWrite(GroupSymbolReleaseHandle, func(_, _ uint32, _ []byte) ReturnCode { return ReturnCodeNoErrors })
	srv.delayBefore(CommandIDWrite, uint32(GroupSymbolReleaseHandle), time.Minute)

	sess := newDialableTestSession(t, srv.host, srv.port, 5)
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("initial reconnect: %v", err)
	}
	const handles = 20
	for i := range handles {
		preSeedTypedSymbol(sess, fmt.Sprintf("MAIN.n%d", i), uint32(0x100+i))
	}

	done := make(chan struct{})
	start := time.Now()
	go func() {
		sess.Close()
		close(done)
	}()
	limit := 3 * sess.requestTimeout
	select {
	case <-done:
		t.Logf("Close returned after %s", time.Since(start).Round(time.Millisecond))
	case <-time.After(limit):
		t.Errorf("Close still blocked after %s with %d handles and a %s request timeout", limit, handles, sess.requestTimeout)
		<-done
		t.Logf("Close returned after %s", time.Since(start).Round(time.Millisecond))
	}
}

// A system restart (CONFIG and back) invalidates every symbol handle and TC3
// hands the numbers out again, so the cached handles must go; a steady RUN keeps them.
func TestRuntimeState_LeavingOrReturningToRunDropsSymbolHandles(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sym := &symbol{FullName: "GVL.a", Handle: 0x1800001}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("GVL.a")] = sym
	sess.cache.lock.Unlock()
	handle := func() uint32 {
		sess.cache.lock.Lock()
		defer sess.cache.lock.Unlock()
		return sym.Handle
	}

	sess.recordRuntimeState(ADSStateRun)
	sess.recordRuntimeState(ADSStateRun)
	if h := handle(); h != 0x1800001 {
		t.Fatalf("handle %#x after a steady RUN, want it kept", h)
	}
	sess.recordRuntimeState(ADSStateConfig)
	if h := handle(); h != 0 {
		t.Errorf("handle %#x after the system left RUN, want 0", h)
	}
	sess.cache.lock.Lock()
	sym.Handle = 0x1800002 // re-acquired while not serving
	sess.cache.lock.Unlock()
	sess.recordRuntimeState(ADSStateRun)
	if h := handle(); h != 0 {
		t.Errorf("handle %#x after the system returned to RUN, want 0", h)
	}
}
