package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// reconnect_lifecycle_test.go: every exit from Reconnect must leave the session Connected or
// Closed; consumers poll IsClosed() and never inspect the FSM, so anything else is invisible.

// fastBackoff keeps the loop quick, yet slow enough that an ignored cancellation is visibly
// slower than an honored one.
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
		orphanSeen:          make(map[uint32]time.Time),
		orphanSem:           make(chan struct{}, orphanDeleteMaxConcurrency),
	}
}

// newDialableTestSession builds a Session the reconnect loop can drive against a real address.
// Not newWiredTestSession: its Dial Client has a Background context, so teardown never returns.
func newDialableTestSession(t *testing.T, host string, port int, maxAttempts int) *Session {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	sess := &Session{
		ip:            host,
		port:          port,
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
	sess.lifecycle.state.set(SessionStateConstructed)
	sess.lifecycle.state.set(SessionStateConnecting)
	sess.lifecycle.state.set(SessionStateConnected)
	return sess
}

// unreachableSession is newReconnectTestSession pointed at port 1 on loopback,
// where every dial is refused instantly.
func unreachableSession(t *testing.T, maxAttempts int) *Session {
	t.Helper()
	sess := newDialableTestSession(t, "127.0.0.1", 1, maxAttempts)
	sess.lifecycle.state.set(SessionStateDisconnected)
	return sess
}

// A cancelled Reconnect returns at once; without auto-reconnect nothing keeps
// running and the session is Disconnected.
func TestReconnect_CancelledCtxStopsTheCallOnly(t *testing.T) {
	// 60 attempts x 50ms: ignoring the ctx takes seconds, honoring it is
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
	if sess.IsClosed() {
		t.Error("session closed by a cancelled Reconnect; only Close ends a session")
	}
	if got := sess.lifecycle.state.load(); got != SessionStateDisconnected {
		t.Errorf("state = %v, want Disconnected", got)
	}
	before := sess.lifecycle.reconnectAttempts.Load()
	time.Sleep(200 * time.Millisecond)
	if n := sess.lifecycle.reconnectAttempts.Load() - before; n != 0 {
		t.Errorf("%d dials after the cancel; without auto-reconnect nothing retries", n)
	}
}

// TestReconnect_EveryExitLeavesConnectedOrClosed is the invariant itself, driven
// over each way a reconnect can end. A cancelled call is not an end: see
// TestReconnect_CancelledCtxStopsTheCallOnly.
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

// TestReconnect_CleanupKeepsTheUserChannel: Reconnect wipes activeNotifications, so the
// cleanup delete empties it and SumDeleteDeviceNotification nils notificationChannel;
// resubscribe then returns silently on savedChannel == nil and no notification ever arrives.
// The session still reports Connected and IsClosed() false.
func TestReconnect_CleanupKeepsTheUserChannel(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	// One Add per symbol, which is also what a TC2 does — the shape this bug was
	// found on.
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		return buildSumDeleteNotifPayload(make([]ReturnCode, len(req)/4))
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	// State as it stands when a reconnect begins: one subscription, and the
	// config + channel that a resubscribe will need.
	const handle = 0xAB01
	ch := make(chan *Update, 4)
	seedLiveNotification(sess, "MAIN.keepchan", handle, ch)

	// What Reconnect does: park the subscriptions, then release the heartbeat.
	sess.suspendSubscriptions()
	sess.bestEffortDeleteNotifications(context.Background(), sess.takeNotificationHandles(false))

	sess.notifications.lock.Lock()
	gotCh := sess.notifications.notificationChannel
	sess.notifications.lock.Unlock()
	pending := sess.subsRequested.Load()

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
	if err := sess.restoreSubscriptions(); err != nil {
		t.Fatalf("restoreSubscriptions: %v", err)
	}
	if adds.Load() == 0 {
		t.Error("resubscribe issued no Add — the subscription is gone for the life of the session")
	}
}

// oweOnSubs makes the subs table owe hs, as a lost connection leaves them.
func oweOnSubs(sess *Session, hs ...uint32) {
	sess.startShell().postWait(shellMsg{do: func(sh *shell) {
		for _, h := range hs {
			sh.subs.owed = append(sh.subs.owed, owedHandle{handle: h})
		}
	}})
}

// releaseRig is a server whose reload always fails, so Reconnect runs its whole
// budget; deletes counts each delete per handle.
type releaseRig struct {
	srv  *scriptableServer
	sess *Session
	mu   sync.Mutex
	dels map[uint32]int
}

func newReleaseRig(t *testing.T, attempts int, reloadFails bool) *releaseRig {
	r := &releaseRig{srv: startScriptableServer(t), dels: map[uint32]int{}}
	t.Cleanup(r.srv.stop)
	r.sess = newDialableTestSession(t, r.srv.host, r.srv.port, attempts)
	// Single deletes only, so each handle is one recorded request.
	r.srv.onWriteReadCode(GroupSumupDeleteDeviceNotification, func([]byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceServiceNotSupported, nil
	})
	r.srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		r.mu.Lock()
		r.dels[h]++
		r.mu.Unlock()
		return ReturnCodeNoErrors
	})
	r.srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	if reloadFails {
		r.srv.onRead(GroupSymbolUploadInfo, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
			return ReturnCodeDeviceError, nil
		})
		r.sess.cache.symbolsFullyLoaded = true
	}
	r.sess.lifecycle.state.set(SessionStateDisconnected)
	t.Cleanup(func() { _ = r.sess.Close() })
	return r
}

// releaseTries counts the delete requests for h the server received.
func releaseTries(srv *scriptableServer, h uint32) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if len(body) < 36 || CommandID(binary.LittleEndian.Uint16(body[16:18])) != CommandIDDeleteDeviceNotification {
			continue
		}
		if binary.LittleEndian.Uint32(body[32:36]) == h {
			n++
		}
	}
	return n
}

func (r *releaseRig) deletes(h uint32) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.dels[h]
}

// A reconnect deletes each owed handle once, even when the lost connection's
// dispatch entries are still in place when it is torn down.
func TestReconnect_ReleasesEachOwedHandleOnce(t *testing.T) {
	r := newReleaseRig(t, 2, false)
	sym := &symbol{FullName: "MAIN.once", Name: "MAIN.once", DataType: "INT", Length: 2, Handle: 0xE100}
	r.sess.notifications.lock.Lock()
	r.sess.notifications.activeNotifications[0xBE01] = activeNotification{Sym: sym, Ch: make(chan *Update, 1)}
	r.sess.notifications.lock.Unlock()
	r.sess.notifications.heartbeatHandle.Store(0xBE02)
	oweOnSubs(r.sess, 0xBE01, 0xBE02)

	if err := r.sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	// The subs pass runs after Connected; let it.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && (r.deletes(0xBE01) == 0 || r.deletes(0xBE02) == 0) {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(200 * time.Millisecond)
	for _, h := range []uint32{0xBE01, 0xBE02} {
		if n := r.deletes(h); n != 1 {
			t.Errorf("handle 0x%X deleted %d times, want once", h, n)
		}
	}
}

// R-RECON-018: owed handles go before the reload, so a reload that keeps
// failing does not leave them on the PLC.
func TestReconnect_PreReconnectHandlesReleasedWhenTransportIsUp(t *testing.T) {
	r := newReleaseRig(t, 2, true)
	oweOnSubs(r.sess, 0xBEEF)
	_ = r.sess.Reconnect(context.Background())
	if r.deletes(0xBEEF) == 0 {
		t.Error("owed handle 0xBEEF was never released while the reload kept failing")
	}
}

// A delete no request reached is tried again on the next connection.
func TestReconnect_FailedHandleReleaseIsRetried(t *testing.T) {
	r := newReleaseRig(t, 3, true)
	r.srv.dropConnAlways(CommandIDDeleteDeviceNotification)
	oweOnSubs(r.sess, 0xBE01)
	_ = r.sess.Reconnect(context.Background())
	if got := releaseTries(r.srv, 0xBE01); got < 2 {
		t.Errorf("unreached delete tried on %d connection(s), want a retry on the next one", got)
	}
}

// Retries stop after owedTries connections; the orphan path takes over.
func TestReconnect_HandleReleaseRetryIsBounded(t *testing.T) {
	r := newReleaseRig(t, owedTries+4, true)
	r.srv.dropConnAlways(CommandIDDeleteDeviceNotification)
	oweOnSubs(r.sess, 0xBE02)
	_ = r.sess.Reconnect(context.Background())
	// Two-sided: fewer drops the retry, more retries an unreachable handle forever.
	if got := releaseTries(r.srv, 0xBE02); got != owedTries {
		t.Errorf("release tried on %d connections, want exactly %d", got, owedTries)
	}
}

// TestReconnect_UnservedPLCTriggersCooldown: a PLC that accepts TCP and answers nothing must
// not be hammered. The TwinCAT router keeps one TCP connection per remote IP, so redialing
// each backoff sustains the fight. After a few unserved attempts (dial succeeds, request
// times out; refused dials keep fast retries) the loop goes quiet for a cooldown.
func TestReconnect_UnservedPLCTriggersCooldown(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// Accept, then answer nothing. The silence must land after the dial: route registration
	// is UDP with no responder here, so the symbol reload is what goes unanswered.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolUploadInfo), time.Hour)
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolUploadInfo), time.Hour)

	sess := newDialableTestSession(t, srv.host, srv.port, 0) // unbounded attempts
	sess.route = &routeManager{skipRegistration: true}
	sess.requestTimeout = 200 * time.Millisecond
	sess.cache.symbolsFullyLoaded = true
	sess.lifecycle.unservedCooldown = 2 * time.Second
	sess.lifecycle.state.set(SessionStateDisconnected)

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

	// Polled rather than slept: the assertion is the attempt count, not elapsed time.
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

// TestConnect_VerifiesTheLinkAnswersEvenWithoutRouteRegistration: Connect must not report
// success against a PLC that accepts the socket and answers nothing. The liveness check
// once ran only inside route registration, so a pre-registered route skipped it.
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
		// No WithRoute: the route is assumed to exist, so registration and its liveness check
		// are skipped. WithoutAmsPeerFallback keeps the test off the host's real AMS port 48898.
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
	// The error must name what was tried (second-opinion ReadState, peer fallback) so an operator
	// can tell a deaf PLC from a misconfigured one; err != nil alone lets the check be deleted.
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

// TestReconnect_DoesNotReRegisterRouteEveryAttempt: a session registers its route at most
// once per unserved episode. The probe fails on every attempt against a mute PLC, and
// repeated registration left two route-table entries for our NetID on a TC/RTOS device.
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
	sess.lifecycle.state.set(SessionStateDisconnected)

	_ = sess.Reconnect(context.Background())

	// One per unserved episode, not per attempt: re-registering is the recovery for a mute
	// router, so one more is allowed, but a plain retry loop must not register every round.
	got := router.registrations()
	if got == 0 {
		t.Error("no registration at all; the route was never established")
	}
	if got >= 6 {
		t.Errorf("route registered %d times across 6 reconnect attempts — that is once per attempt, which is the storm this guards against", got)
	}
	t.Logf("route registered %d time(s) across 6 attempts", got)
}

// TestReconnect_ReRegistersRouteToHealAMuteDevice: a reconnect loop that has concluded the
// PLC is silent may re-register once. TC3 keys its route table by address, so a foreign NetID
// claiming ours makes the device answer nothing; one registration of ours rebinds it.
// Rule: once per unserved episode, not every attempt and not once per session.
func TestReconnect_ReRegistersRouteToHealAMuteDevice(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// The device answers only once it has seen a SECOND registration: the first is
	// the session establishing its route, the second is the healing one.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		if router.registrations() < 2 {
			// Silence, not a malformed reply, is what such a router produces; only a plain
			// deadline counts as "unserved".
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
	sess.lifecycle.state.set(SessionStateDisconnected)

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

// TestReconnect_ForceRegistrationRegistersOnEveryReconnect: WithForceRouteRegistration must
// register on every Connect and Reconnect; the once-per-session latch must not overrule it.
// Three reconnects, since one would also pass against the latch's heal registration. The probe
// always succeeds, so every registration seen is the option's own.
func TestReconnect_ForceRegistrationRegistersOnEveryReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// Always answered, so the probe and awaitRouteActive both succeed: this
	// isolates the force flag from the probe-failure fallback path.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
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
		sess.lifecycle.state.set(SessionStateDisconnected)
		if err := sess.Reconnect(context.Background()); err != nil {
			t.Fatalf("reconnect %d of %d: %v (registrations=%d)", i, reconnects, err, router.registrations())
		}
	}

	if got := router.registrations(); got != reconnects {
		t.Errorf("WithForceRouteRegistration: registrations = %d after %d reconnects, want %d (the godoc and R-ROUTE-005 both say every Connect and Reconnect)",
			got, reconnects, reconnects)
	}
}

// gateOnLog parks the goroutine logging a chosen message until released; only the FIRST match
// gates. Reconnect's tail has no other seam. gateWatch is shared so cloned handlers gate alike.
type gateWatch struct {
	match    string
	reached  chan struct{}
	release  chan struct{}
	gateOnce sync.Once
	signal   string
	signaled chan struct{}
	sigOnce  sync.Once
}

type gateOnLog struct {
	inner slog.Handler
	w     *gateWatch
}

// newGateOnLog gates the goroutine that logs `match`, and separately signals —
// without blocking — when some other goroutine logs `signal`.
func newGateOnLog(match string, signal string) *gateOnLog {
	return &gateOnLog{
		inner: slog.NewTextHandler(io.Discard, &slog.HandlerOptions{Level: slog.LevelWarn}),
		w: &gateWatch{
			match:    match,
			reached:  make(chan struct{}),
			release:  make(chan struct{}),
			signal:   signal,
			signaled: make(chan struct{}),
		},
	}
}

func (g *gateOnLog) Enabled(context.Context, slog.Level) bool { return true }

func (g *gateOnLog) Handle(ctx context.Context, r slog.Record) error {
	if g.w.signal != "" && strings.Contains(r.Message, g.w.signal) {
		g.w.sigOnce.Do(func() { close(g.w.signaled) })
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

// TestConnect_FailedRouteActivationLeavesNothingRunning: a failed Connect must leave no live
// transport. Both route-stage error returns skipped tearDownAndReset, so the abandoned socket's
// later close started a reconnect for a Connect reported as failed, with a second Client's
// transmitWorker on the shared tx.sendChannel.
func TestConnect_FailedRouteActivationLeavesNothingRunning(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	router := startRouteResponder(t)

	// The router ACKs the registration, but the device never serves the route:
	// silence, which is what awaitRouteActive is there to catch.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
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

	// A retry is allowed (rollback leaves Disconnected) and must not end up with two live
	// Clients.
	before := srv.accepts()
	_ = sess.Connect(context.Background())
	if got := srv.accepts() - before; got != 1 {
		t.Errorf("the retry produced %d new connections, want 1: the abandoned transport was never closed, "+
			"so the route stage redialed on top of it", got)
	}
}

// TestTrackGoroutine_RefusesAfterClose: registering a goroutine and checking isClosed must be
// one atomic step, else a late waitGroup.Add racing Close's Wait panics. Reachable from user
// goroutines via AddSymbolNotification -> ... -> tryOrphanDelete.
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

// TestReconnect_RuntimeNotRunningDoesNotBurnAttempts: a PLC in CONFIG must not exhaust the
// reconnect budget. The RUN gate refuses instantly inside resubscribe, so giveUpReconnecting
// would CLOSE the session; it must stay up and resume when the runtime returns.
func TestReconnect_RuntimeNotRunningDoesNotBurnAttempts(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{4}
	})
	// The resubscribe uses the batch path, so this group must answer or phase two fails on a
	// parse error before reaching the behavior under test.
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
	seedLiveNotification(sess, "MAIN.waiting", 0x4101, ch)
	sess.recordRuntimeState(ADSStateConfig)

	sess.lifecycle.state.set(SessionStateDisconnected)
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

// TestPeerListener_NotBoundAfterStop: a Connect descheduled before its bind must not bind
// after teardown stopped the listener, which would leave 48898 and an accept loop held
// after Close.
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

// TestTearDownAndReset_ReleasesWaitersImmediately: a session-initiated teardown must fail
// in-flight requests at once; readFrames returns on ctx.Done() without callOnDrop, so
// nothing else closed the Client's `dropped` channel.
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

// TestGiveUpReconnecting_TearsDownTheTransport: giving up must tear the session down, not just
// flip the FSM to Closed. Otherwise a later Close() finds it Closed, does nothing, and port
// 48898, the transmit worker and recv workers live on. Hits any WithMaxReconnectAttempts session.
func TestGiveUpReconnecting_TearsDownTheTransport(t *testing.T) {
	srv := startScriptableServer(t)
	sess := newDialableTestSession(t, srv.host, srv.port, 1)
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	c := sess.client.Load()

	// A bound listener stands in for the inbound-route port: the observable proof
	// that stopPeerListener ran, without needing a real PLC to connect back.
	ln, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	sess.peerMu.Lock()
	sess.peerLn = ln
	sess.peerMu.Unlock()

	// Nothing to reconnect to: one attempt, one refusal, then give up.
	srv.stop()
	sess.lifecycle.state.set(SessionStateDisconnected)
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

// TestConnect_ResetDuringLivenessProbeSpawnsNoRivalReconnect: a drop while Connect probes the
// link must not spawn a Reconnect rebuilding the transport under Connect (ondrop is armed
// there), yet WithOnDisconnect, which fires once at the CAS's first detector, must still
// fire: suppressing above it would lose the signal. Hence onDisconnect == 1.
func TestConnect_ResetDuringLivenessProbeSpawnsNoRivalReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	// A rival reconnect has to be able to SUCCEED, or "no second dial" and "a
	// second dial that failed" would look the same from the outside.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})
	// Close without answering the liveness probe's GetSymbolVersion: a real reset inside the
	// armed window. Disarms afterwards so a reconnect would get a working link.
	srv.dropConnAfter(CommandIDRead, 1)

	// "attempting reconnect" is logged before the rival's tearDownAndReset, so gating on it
	// parks the rival at the start of the damage.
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

	// A rival would be parked at the gate; let it finish so the assertion sees the finished
	// leak, not a half-built one.
	spawned := false
	select {
	case <-gate.w.reached:
		spawned = true
		close(gate.w.release)
		select {
		case <-gate.w.signaled:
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
		t.Errorf("the server accepted %d connections, want 1: a second one was dialed while Connect still owned the transport", got)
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

	// The session is still retryable on one new connection: Connect must clear
	// tx.disconnected, or the stale flag fails every request on the retry's good socket.
	before := srv.accepts()
	if rerr := sess.Connect(context.Background()); rerr != nil {
		t.Fatalf("retry after the failed Connect returned %v, want nil: the session is neither reconnectable nor retryable", rerr)
	}
	if got := srv.accepts() - before; got != 1 {
		t.Errorf("the retry produced %d new connections, want 1", got)
	}
}

// TestReconnect_DropDuringTheTailIsNotErased: a drop landing while the pre-reconnect handle
// cleanup runs, before Reconnect stores disconnected=false, must not be erased. That store is
// a no-op on the happy path and tx.disconnected is the sole record of the drop (the FSM has no
// Reconnecting->Disconnected edge); erased, the session sits Connected on a dead socket.
func TestReconnect_DropDuringTheTailIsNotErased(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 40)
	sess.lifecycle.autoReconnect = true
	// One owed handle, so the release logs from inside the window we need to pin.
	oweOnSubs(sess, 4242)
	gate := newGateOnLog("reconnect: releasing the lost connection's notification handles", "reconnect already in progress")
	sess.logger = slog.New(gate)
	sess.lifecycle.state.set(SessionStateDisconnected)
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

	// The gate sits after dialAndStart, so the flag must already be clear or the test proves
	// nothing.
	if sess.client.Load().tx.disconnected.Load() {
		t.Fatal("transport still marked disconnected at the cleanup log — the gate is in the wrong place")
	}
	before := srv.accepts()

	// A real drop, delivered the way the read loop delivers one.
	srv.closeClientConns()

	// Poll until the drop is RECORDED: the erasing store is downstream of the gate, so the flag
	// must be observably true before the gate is released.
	deadline := time.Now().Add(10 * time.Second)
	for !sess.client.Load().tx.disconnected.Load() {
		if time.Now().After(deadline) {
			t.Fatal("the injected drop was never recorded on the transport; the window was not exercised")
		}
		time.Sleep(5 * time.Millisecond)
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
				before, sess.lifecycle.state.load(), sess.IsClosed(), sess.client.Load().tx.disconnected.Load())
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

// TestConnect_ResetNamesTheRouteAsALikelyCause: the error a caller receives, not only the log
// line, must carry the route diagnosis. Without it a consumer surfacing err (as the Benthos
// plugin does) only sees "transport dropped during connect: ... client transport closed".
func TestConnect_ResetNamesTheRouteAsALikelyCause(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	// Accept the TCP connection, then drop it on the first request — the wire
	// signature of a PLC with no route for our NetID.
	srv.dropConnAfter(CommandIDRead, 1)

	sess := newDialableTestSession(t, srv.host, srv.port, 1)
	t.Cleanup(func() { _ = sess.Close() })
	sess.lifecycle.state.set(SessionStateDisconnected)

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
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode { return ReturnCodeNoErrors })
	srv.delayBefore(CommandIDWrite, uint32(GroupSymbolReleaseHandle), time.Minute)

	sess := newDialableTestSession(t, srv.host, srv.port, 5)
	sess.lifecycle.state.set(SessionStateDisconnected)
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
