package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// TestZeroOldSymbolHandles: callers may hold *symbol pointers into the OLD map after
// loadSymbols swaps it; zeroOldSymbolHandles must clear Handle, Value, Valid,
// ValueParsed and LastUpdateTime so stale data cannot leak post-reconnect.
// Validates: R-CACHE-004.
func TestZeroOldSymbolHandles(t *testing.T) {
	t0 := time.Now()
	oldMap := map[string]*symbol{
		"a": {
			Name:           "a",
			Handle:         0x1234,
			Value:          "42",
			Valid:          true,
			ValueParsed:    true,
			LastUpdateTime: t0,
		},
		"b": {
			Name:           "b",
			Handle:         0x5678,
			Value:          "hello",
			Valid:          true,
			ValueParsed:    true,
			LastUpdateTime: t0,
		},
		"c": {Name: "c"}, // already zero across all fields
	}
	pa := oldMap["a"]
	pb := oldMap["b"]
	pc := oldMap["c"]

	zeroOldSymbolHandles(oldMap)

	for _, p := range []*symbol{pa, pb, pc} {
		if p.Handle != 0 {
			t.Errorf("%s.Handle = 0x%X, want 0", p.Name, p.Handle)
		}
		if p.Value != "" {
			t.Errorf("%s.Value = %q, want empty string", p.Name, p.Value)
		}
		if p.Valid {
			t.Errorf("%s.Valid = true, want false", p.Name)
		}
		if p.ValueParsed {
			t.Errorf("%s.ValueParsed = true, want false", p.Name)
		}
		if !p.LastUpdateTime.IsZero() {
			t.Errorf("%s.LastUpdateTime = %v, want zero", p.Name, p.LastUpdateTime)
		}
	}
}

// Nil and empty input must not panic and a nil map ENTRY must be skipped. Mutation:
// deleting the `if s != nil` guard fails this; a real entry pins that every field clears.
// Validates: R-CACHE-004 (defensive).
func TestZeroOldSymbolHandles_NilSafe(t *testing.T) {
	zeroOldSymbolHandles(nil)
	zeroOldSymbolHandles(map[string]*symbol{})

	sym := &symbol{Handle: 7, Value: "1", Valid: true, ValueParsed: true, LastUpdateTime: time.Now()}
	zeroOldSymbolHandles(map[string]*symbol{"gone": nil, "MAIN.x": sym})
	if sym.Handle != 0 || sym.Value != "" || sym.Valid || sym.ValueParsed || !sym.LastUpdateTime.IsZero() {
		t.Errorf("stale symbol not fully zeroed: %+v", sym)
	}
}

// TestNewSession_TotalConstruction: NewSession does no I/O, spawns no goroutines, leaves
// Session.client nil and applies defaults (5s timeout, port 10500, Constructed state).
// Validates: R-SES-001 (NewSession total).
func TestNewSession_TotalConstruction(t *testing.T) {
	// Allow runtime to settle.
	for i := 0; i < 5; i++ {
		runtime.Gosched()
	}
	baseline := runtime.NumGoroutine()

	sess, err := NewSession(context.Background(), testEndpoint())
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	// No goroutines should have been spawned (allow ±1 noise).
	for i := 0; i < 5; i++ {
		runtime.Gosched()
	}
	got := runtime.NumGoroutine()
	if got > baseline+1 {
		t.Errorf("NewSession spawned goroutines: baseline=%d, after=%d", baseline, got)
	}

	if sess.client.Load() != nil {
		t.Error("client should be nil before Connect()")
	}
	if sess.requestTimeout != 5*time.Second {
		t.Errorf("requestTimeout = %v, want 5s default", sess.requestTimeout)
	}
	// Default local AMS port is random in [32768, 49151] so each Session is a distinct
	// AMS client identity; WithLocalAMS overrides it.
	if sess.sourceAddr().Port < 32768 || sess.sourceAddr().Port > 49151 {
		t.Errorf("localPort = %d, want random in [32768, 49151]", sess.sourceAddr().Port)
	}
	if state := sess.lifecycle.state.load(); state != SessionStateConstructed {
		t.Errorf("FSM state = %v, want Constructed", state)
	}
}

// TestNewSession_OptionsApplied confirms WithRequestTimeout and friends
// override defaults; values <= 0 fall through to defaults.
//
// Validates: R-SES-001, R-SES-006 (option apply-time validation).
func TestNewSession_OptionsApplied(t *testing.T) {
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithLocalAMS(AMSAddress{Port: 1234}),
		WithRequestTimeout(11*time.Second))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()

	if sess.requestTimeout != 11*time.Second {
		t.Errorf("requestTimeout = %v, want 11s", sess.requestTimeout)
	}
	if sess.sourceAddr().Port != 1234 {
		t.Errorf("localPort = %d, want 1234", sess.sourceAddr().Port)
	}
}

// TestSession_OptionValidation_NoOpOnZeroValues: WithLogger(nil), WithRequestTimeout(0),
// WithRoute("","",""), WithBackoff(zero) leave the NewSession defaults in place.
// Validates: R-SES-006 (option apply-time validation).
func TestSession_OptionValidation_NoOpOnZeroValues(t *testing.T) {
	customLogger := slog.New(&testLogHandler{})
	// Apply real options first via NewSession; then re-construct with
	// zero-valued options and assert they did NOT clobber the default.
	defaultBackoff := DefaultBackoffConfig()

	// Fully-specified BackoffConfig, since Validate() rejects partial configs. Only the
	// fields that differ are overridden; Initial <= Mid <= Slow <= Max must hold.
	customBackoff := DefaultBackoffConfig()
	customBackoff.InitialAttempts = 9
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithLogger(customLogger),
		WithBackoff(customBackoff),
	)
	if err != nil {
		t.Fatalf("NewSession real: %v", err)
	}
	defer sess.Close()

	// Now apply zero-valued options to a SEPARATE sess and confirm defaults survive.
	sess2, err := NewSession(context.Background(), testEndpoint(),
		WithLogger(nil),
		WithRequestTimeout(0),
		WithRoute("", "", ""),
	)
	if err != nil {
		t.Fatalf("NewSession zero-options: %v", err)
	}
	defer sess2.Close()

	if sess2.logger == nil {
		t.Error("WithLogger(nil) should leave logger non-nil (default)")
	}
	if sess2.requestTimeout != 5*time.Second {
		t.Errorf("WithRequestTimeout(0): requestTimeout = %v, want 5s default", sess2.requestTimeout)
	}
	if sess2.route.name != "" || sess2.route.username != "" || sess2.route.password != "" {
		t.Errorf("WithRoute(\"\",\"\",\"\") populated fields unexpectedly: name=%q user=%q pwSet=%v",
			sess2.route.name, sess2.route.username, sess2.route.password != "")
	}

	// Sanity: the real WithBackoff IS applied (production WithBackoff stores raw), so the
	// session value must differ from the zero-config sample.
	if sess.lifecycle.backoffConfig.InitialAttempts != 9 {
		t.Errorf("WithBackoff did not apply: InitialAttempts = %d, want 9",
			sess.lifecycle.backoffConfig.InitialAttempts)
	}
	// Defaults document — sanity-check the constants are stable.
	if defaultBackoff.InitialInterval != 1*time.Second {
		t.Errorf("DefaultBackoffConfig changed: InitialInterval = %v", defaultBackoff.InitialInterval)
	}
}

// TestSession_WithMaxReconnectAttempts_NegativeNoOp: a negative value is accepted, not
// rejected (zero means infinite retries). Pins the observable behavior.
// Validates: R-SES-006 (option validation, observable behavior).
func TestSession_WithMaxReconnectAttempts_NegativeNoOp(t *testing.T) {
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithRequestTimeout(time.Second),
		WithMaxReconnectAttempts(-1))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	// -1 is stored verbatim; the reconnect loop's "n>0 && attempts > n" guard makes it the
	// same as 0 (infinite). A future change that rejects negatives will fail here.
	if sess.lifecycle.maxReconnectAttempts != -1 {
		t.Errorf("maxReconnectAttempts = %d, want -1 (stored verbatim)",
			sess.lifecycle.maxReconnectAttempts)
	}
}

// TestSession_ConnectAfterCloseRejected: Connect on a closed Session must not reach
// Connected; Closed is terminal in allowedTransitions. Asserts the state, not an error string.
// Validates: R-SES-005 (Connect after Close rejected).
func TestSession_ConnectAfterCloseRejected(t *testing.T) {
	ep := testEndpoint()
	ep.Port = 1
	sess, err := NewSession(context.Background(), ep, WithRequestTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	// Close without a prior Connect — the FSM transitions Constructed → Closed.
	sess.Close()

	if state := sess.lifecycle.state.load(); state != SessionStateClosed {
		t.Fatalf("post-Close state = %v, want Closed", state)
	}

	// Port 1 makes the dial fail fast even if the FSM allowed the transition; either path
	// leaves state Closed.
	_ = sess.Connect(context.Background())

	if state := sess.lifecycle.state.load(); state != SessionStateClosed {
		t.Errorf("after Connect post-Close: state = %v, want Closed (no transition out of terminal)", state)
	}
	// Should not have spawned client workers.
	if c := sess.client.Load(); c != nil && c.tx != nil && c.tx.connection != nil {
		t.Error("Connect post-Close created a live transport")
	}
	// Sanity: at least one of these must be true.
	_ = errors.New
}

// TestSession_HandleStaleDetection_NoMatch validates that non-stale
// ReturnCodes are a no-op for the dispatcher.
//
// Validates: R-CACHE-009 dispatch (negative path).
func TestSession_HandleStaleDetection_NoMatch(t *testing.T) {
	sess := &Session{
		lifecycle:       newTestLifecycle(),
		versionStrategy: SymbolVersionIgnore,
		logger:          getDefaultLogger(),
	}
	stale, reason := sess.handleStaleDetection(context.Background(), ReturnCodeNoErrors)
	if stale || reason != "" {
		t.Errorf("got (%v, %q), want (false, \"\")", stale, reason)
	}
}

// TestSession_HandleStaleDetection_Ignore_FiresCallback: Ignore fires the callback in a
// goroutine, returns the expected reason and leaves Session state unchanged.
// Validates: R-CACHE-012 (Ignore) + R-NOT-016 (callback reason).
func TestSession_HandleStaleDetection_Ignore_FiresCallback(t *testing.T) {
	cbReason := make(chan Reason, 1)
	sess := &Session{
		lifecycle:       newTestLifecycle(),
		versionStrategy: SymbolVersionIgnore,
		versionCallback: func(r Reason) { cbReason <- r },
		logger:          getDefaultLogger(),
	}

	stale, reason := sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	if !stale || reason != ReasonSymbolVersionInvalid {
		t.Errorf("got (%v, %q), want (true, %q)", stale, reason, ReasonSymbolVersionInvalid)
	}
	select {
	case r := <-cbReason:
		if r != ReasonSymbolVersionInvalid {
			t.Errorf("callback got %q, want %q", r, ReasonSymbolVersionInvalid)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback not invoked")
	}
}

// TestSession_HandleStaleDetection_NilCallbackOK: with no callback the dispatcher still
// classifies the code without panicking.
// Validates: R-SES-011 (nil-callback safety).
func TestSession_HandleStaleDetection_NilCallbackOK(t *testing.T) {
	sess := &Session{
		lifecycle:       newTestLifecycle(),
		versionStrategy: SymbolVersionIgnore,
		versionCallback: nil,
		logger:          getDefaultLogger(),
	}
	stale, _ := sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	if !stale {
		t.Error("expected stale=true")
	}
}

// TestSession_HandleStaleDetection_Close: against the scriptable stub, the Close strategy
// spawns closeOnStaleDetection, which fires onDisconnect and drives the FSM to Closed.
// Validates: R-CACHE-011 (Close strategy terminates session, notifies observers).
func TestSession_HandleStaleDetection_Close(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	disconnected := make(chan struct{})
	sess, _ := newWiredTestSession(t, srv,
		WithSymbolVersionStrategy(SymbolVersionClose),
		WithOnDisconnect(func() { close(disconnected) }),
	)

	// Close strategy runs closeOnStaleDetection in a goroutine: wait for the disconnect
	// signal rather than asserting immediately.
	stale, reason := sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	if !stale || reason != ReasonSymbolVersionInvalid {
		t.Errorf("handleStaleDetection = (%v, %q), want (true, %q)",
			stale, reason, ReasonSymbolVersionInvalid)
	}

	select {
	case <-disconnected:
		// pass
	case <-time.After(3 * time.Second):
		t.Fatal("Close strategy did not fire onDisconnect within 3s")
	}

	// Close() runs synchronously in the callback's goroutine, so once it returns isClosed()
	// must be true; allow a short grace window.
	deadline := time.Now().Add(2 * time.Second)
	for !sess.isClosed() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !sess.isClosed() {
		t.Error("session not in Closed state after Close strategy")
	}
}

// TestSession_TryRecordReloadAttempt_CapEnforced: tryRecordReloadAttempt returns true
// until the per-window cap is reached, false after. Pure unit.
// Validates: R-CACHE-013 (sliding-window cap).
func TestSession_TryRecordReloadAttempt_CapEnforced(t *testing.T) {
	var r reloadCap
	now := time.Unix(1000, 0)
	if !r.try(now, 2, 10*time.Second) {
		t.Error("attempt 1 must succeed")
	}
	if !r.try(now, 2, 10*time.Second) {
		t.Error("attempt 2 must succeed")
	}
	if r.try(now, 2, 10*time.Second) {
		t.Error("attempt 3 must be rejected (cap=2)")
	}
}

// TestSession_TryRecordReloadAttempt_SlidingWindow validates that entries
// older than reloadWindow are pruned, freeing capacity for new attempts.
//
// Validates: R-CACHE-013 (sliding window).
func TestSession_TryRecordReloadAttempt_SlidingWindow(t *testing.T) {
	var r reloadCap
	now := time.Unix(1000, 0)
	if !r.try(now, 2, 50*time.Millisecond) {
		t.Fatal("attempt 1")
	}
	if !r.try(now, 2, 50*time.Millisecond) {
		t.Fatal("attempt 2")
	}
	// The window slides past both.
	if !r.try(now.Add(80*time.Millisecond), 2, 50*time.Millisecond) {
		t.Error("attempt after window slide must succeed")
	}
}

// TestSession_MarkAllHandlesStale: used by the Ignore branch and the AutoReload
// pre-reload window; every active handle gets a one-shot Stale flag with the reason.
// Validates: R-NOT-017 (markAllHandlesStale fans the flag across handles).
func TestSession_MarkAllHandlesStale(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sess.notifications.activeNotifications[42] = activeNotification{Sym: &symbol{}}
	sess.notifications.activeNotifications[99] = activeNotification{Sym: &symbol{}}

	sess.markAllHandlesStale(ReasonReloadInProgress)

	if r, ok := sess.consumeStaleFlag(42); !ok || r != ReasonReloadInProgress {
		t.Errorf("h=42: reason=%q ok=%v, want (%q, true)", r, ok, ReasonReloadInProgress)
	}
	if r, ok := sess.consumeStaleFlag(99); !ok || r != ReasonReloadInProgress {
		t.Errorf("h=99: reason=%q ok=%v, want (%q, true)", r, ok, ReasonReloadInProgress)
	}
	// Idempotency check: second consume returns ok=false.
	if _, ok := sess.consumeStaleFlag(42); ok {
		t.Error("flag should be one-shot — second consume should return ok=false")
	}
}

// TestSession_MarkAllHandlesStale_NilNotificationsSafe validates the
// nil-guard for unit-test bare Session{} construction.
func TestSession_MarkAllHandlesStale_NilNotificationsSafe(_ *testing.T) {
	sess := &Session{lifecycle: newTestLifecycle(), logger: getDefaultLogger()}
	// Must not panic even without notifications manager.
	sess.markAllHandlesStale(ReasonReloadInProgress)
}

// TestSession_AutoReload_BumpsEpoch: AutoReload bumps the epoch (R-CACHE-003) before the
// reload, so it passes even when LoadSymbols() errors against the partial stub.
// Validates: R-CACHE-010 (AutoReload bumps epoch + invalidates handles).
func TestSession_AutoReload_BumpsEpoch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, _ := newWiredTestSession(t, srv,
		WithSymbolVersionStrategy(SymbolVersionAutoReload),
		WithMaxSymbolVersionReloadAttempts(3),
		WithSymbolVersionReloadWindow(60*time.Second),
	)
	readyConnTable(sess)

	preEpoch := sess.epoch()

	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)

	deadline := time.After(5 * time.Second)
	for sess.epoch() == preEpoch {
		select {
		case <-deadline:
			t.Fatal("AutoReload did not bump epoch within 5s")
		default:
			time.Sleep(50 * time.Millisecond)
		}
	}
}

// TestSession_AutoReload_CapExhaustion_FiresCallback: past the sliding-window cap the
// callback fires with ReasonReloadCapExhausted and no further reload is attempted.
// Validates: R-CACHE-013 (cap exhaustion fires callback w/ specific reason).
func TestSession_AutoReload_CapExhaustion_FiresCallback(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	exhausted := make(chan Reason, 4)
	cb := func(reason Reason) {
		if reason == ReasonReloadCapExhausted {
			select {
			case exhausted <- reason:
			default:
			}
		}
	}

	sess, _ := newWiredTestSession(t, srv,
		WithSymbolVersionStrategy(SymbolVersionAutoReload),
		WithMaxSymbolVersionReloadAttempts(2),
		WithSymbolVersionReloadWindow(10*time.Second),
		WithOnSymbolVersionChanged(cb))

	for i := 0; i < 4; i++ {
		sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
		time.Sleep(50 * time.Millisecond)
	}

	select {
	case <-exhausted:
		// pass
	case <-time.After(3 * time.Second):
		t.Fatal("cap exhaustion did not fire callback w/ ReasonReloadCapExhausted within 3s")
	}
}

// TestSession_AutoReload_SingleFlight validates that when N stale events fire
// concurrently under SymbolVersionAutoReload, only one reload goroutine runs
// (R-CACHE-010). The single-flight guard (reloadInProgress CAS) must prevent
// duplicate concurrent bumpEpoch calls.
func TestSession_AutoReload_SingleFlight(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, _ := newWiredTestSession(t, srv,
		WithSymbolVersionStrategy(SymbolVersionAutoReload),
		WithMaxSymbolVersionReloadAttempts(10),
		WithSymbolVersionReloadWindow(60*time.Second),
	)
	readyConnTable(sess)

	// Make the reload outlast the window in which the N detections arrive, so the guard
	// is exercised deterministically instead of depending on goroutine overlap.
	srv.delayBefore(CommandIDRead, uint32(GroupSymbolUploadInfo), 300*time.Millisecond)
	// A symbol in use gives the reload a lookup to make; the stub refuses it, so
	// the reload waits out its retry delay.
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.a")] = &symbol{Name: "MAIN.a", FullName: "MAIN.a", DataType: "INT", Length: 2, Handle: 0x77}
	sess.cache.lock.Unlock()

	preEpoch := sess.epoch()

	const N = 5
	var wg sync.WaitGroup
	for range N {
		wg.Add(1)
		go func() {
			defer wg.Done()
			sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
		}()
	}
	wg.Wait()

	// Give goroutines time to complete the reload path.
	deadline := time.After(3 * time.Second)
	for {
		select {
		case <-deadline:
			t.Fatal("epoch never bumped within 3s")
		default:
		}
		if sess.epoch() > preEpoch {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Allow the one in-flight goroutine to complete before sampling epoch.
	time.Sleep(200 * time.Millisecond)

	got := int(sess.epoch() - preEpoch)
	if got > 1 {
		t.Errorf("epoch bumped %d times, want 1 (single-flight guard failed)", got)
	}
}

// TestSession_ReadFromSymbol_LengthMismatchTriggersDetection: a TC3 online change can shrink
// a symbol with no ReturnCode; readFromSymbolRetry must detect the Length mismatch BEFORE
// parse, fire handleStaleDetection and return 0x705 (errors.As).
// Validates: R-CACHE-009 + R-NOT-016 (ReasonInvalidSize).
func TestSession_ReadFromSymbol_LengthMismatchTriggersDetection(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const fakeHandle uint32 = 0xCAFEBABE
	// PLC returns 2 bytes (post-change INT) while the cache holds Length=8 (pre-change
	// LREAL): the mismatch is the trigger.
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, offset uint32, length uint32) (ReturnCode, []byte) {
		if offset != fakeHandle {
			return ReturnCodeDeviceInvalidParam, nil
		}
		_ = length // requested length is 8 (cached LREAL); we deliberately ship 2.
		return ReturnCodeNoErrors, []byte{0x05, 0x00}
	})

	cbReason := make(chan Reason, 1)
	sess, _ := newWiredTestSession(t, srv,
		WithSymbolVersionStrategy(SymbolVersionIgnore),
		WithOnSymbolVersionChanged(func(r Reason) { cbReason <- r }),
	)

	// Pre-seed a stale LREAL (Length=8) symbol with a resolved handle so getSymbol returns it
	// without network, emulating the post-online-change state.
	const symName = "MAIN_DP1.nProbeA"
	sess.cache.symbols[symbolKey(symName)] = &symbol{
		FullName: symName,
		Name:     symName,
		Handle:   fakeHandle,
		Length:   8,
		DataType: "LREAL",
	}

	_, err := sess.ReadFromSymbol(context.Background(), symName)
	if err == nil {
		t.Fatal("expected error from ReadFromSymbol on length mismatch, got nil")
	}
	var rc ReturnCode
	if !errors.As(err, &rc) {
		t.Fatalf("error is not ReturnCode-typed: %v", err)
	}
	if rc != ReturnCodeDeviceInvalidSize {
		t.Errorf("rc = 0x%X, want 0x%X (ReturnCodeDeviceInvalidSize)", uint32(rc), uint32(ReturnCodeDeviceInvalidSize))
	}

	select {
	case r := <-cbReason:
		if r != ReasonInvalidSize {
			t.Errorf("callback reason = %q, want %q", r, ReasonInvalidSize)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("onSymbolVersionChanged callback did not fire within 2s on Length mismatch")
	}
}

// TestSession_IsClosed_FalseBeforeClose: IsClosed is false on a fresh session. It wraps
// the private FSM probe.
func TestSession_IsClosed_FalseBeforeClose(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	if sess.IsClosed() {
		t.Error("IsClosed=true on fresh session, want false")
	}
}

// TestSession_IsClosed_TrueAfterClose: IsClosed is true once the FSM is Closed. Drives
// the FSM directly: newTestConnection's Session lacks the machinery Close() needs.
func TestSession_IsClosed_TrueAfterClose(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sess.lifecycle.state.set(SessionStateClosed)
	if !sess.IsClosed() {
		t.Error("IsClosed=false after transition to Closed, want true")
	}
}

// TestReleasePLCResources_NotificationCleanup: calls releasePLCResources directly, since
// Close blocks on the Client waitGroup in these harnesses. It is the shared helper of
// Close() and the Reconnect-exhaustion path. Validates: PLC-side delete per staged handle.
func TestReleasePLCResources_NotificationCleanup(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const stagedHandle uint32 = 0xC0DE
	var deletes atomic.Int32
	// releasePLCResources prefers SumDeleteDeviceNotification: register that handler so the
	// sum path completes, and count the handles passed.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		nItems := len(req) / 4
		codes := make([]ReturnCode, nItems)
		for i := 0; i < nItems; i++ {
			h := binary.LittleEndian.Uint32(req[i*4:])
			if h == stagedHandle {
				deletes.Add(1)
			}
			codes[i] = ReturnCodeNoErrors
		}
		return buildSumDeleteNotifPayload(codes)
	})

	sess, _ := newWiredTestSession(t, srv)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[stagedHandle] = activeNotification{Sym: &symbol{FullName: "MAIN.x"}}
	sess.notifications.lock.Unlock()

	sess.releasePLCResources(false)

	if got := deletes.Load(); got < 1 {
		t.Errorf("staged handle delivered to SumDelete = %d, want >= 1 (must release PLC subscriptions)", got)
	}
}

// TestReleasePLCResources_SymbolHandleRelease_SkippedWhenDisconnected: with
// wasDisconnected=true no PLC Write may be issued, or Close would block for
// requestTimeout per staged handle. Validates: wasDisconnected gate.
func TestReleasePLCResources_SymbolHandleRelease_SkippedWhenDisconnected(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var writes atomic.Int32
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		writes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, _ := newWiredTestSession(t, srv)
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.x")] = &symbol{
		FullName: "MAIN.x", Name: "MAIN.x", Handle: 0x12345678,
	}
	sess.cache.lock.Unlock()

	sess.releasePLCResources(true) // wasDisconnected=true

	if got := writes.Load(); got != 0 {
		t.Errorf("GroupSymbolReleaseHandle writes = %d, want 0 (must skip when disconnected)", got)
	}
}

// TestReleasePLCResources_SymbolHandleRelease_FiredWhenConnected: with the
// transport alive, the helper must issue ReleaseHandle for every cached
// symbol with a non-zero Handle.
func TestReleasePLCResources_SymbolHandleRelease_FiredWhenConnected(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const stagedHandle uint32 = 0xABCD0001
	var writes atomic.Int32
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		writes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, _ := newWiredTestSession(t, srv)
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.x")] = &symbol{
		FullName: "MAIN.x", Name: "MAIN.x", Handle: stagedHandle,
	}
	sess.cache.lock.Unlock()

	sess.releasePLCResources(false) // wasDisconnected=false

	if got := writes.Load(); got < 1 {
		t.Errorf("ReleaseHandle writes = %d, want >= 1 (alive transport must release)", got)
	}
}

// TestHandleStaleDetection_Ignore_FiresCallbackPerTrigger: under Ignore, N concurrent
// detections fire N callbacks; only AutoReload gates on the reloadInProgress CAS, as
// Ignore callers dedup themselves. Inverse of TestSession_AutoReload_SingleFlight.
func TestHandleStaleDetection_Ignore_FiresCallbackPerTrigger(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sess.versionStrategy = SymbolVersionIgnore

	var callbacks atomic.Int32
	sess.versionCallback = func(_ Reason) {
		callbacks.Add(1)
	}

	// Every detection reaches the callback while the queue has room; a flood
	// behind a slow callback coalesces (TestCallbacks_VersionCallbacksCoalescePerReason).
	const N = 25
	for i := range N {
		sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
		deadline := time.Now().Add(2 * time.Second)
		for callbacks.Load() < int32(i+1) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	}
	if got := callbacks.Load(); got != int32(N) {
		t.Errorf("Ignore strategy: %d callbacks for %d triggers, want %d (every detection must be observable)", got, N, N)
	}
}

// TestNewSession_DefaultRandomLocalPort_InRange: NewSession picks a local AMS port in
// [32768, 49151]; random ports avoid PLC notification-table collisions (indexed by NetID+port).
func TestNewSession_DefaultRandomLocalPort_InRange(t *testing.T) {
	for i := 0; i < 10; i++ {
		sess, err := NewSession(context.Background(), testEndpoint())
		if err != nil {
			t.Fatalf("iter %d: NewSession: %v", i, err)
		}
		if sess.sourceAddr().Port < 32768 || sess.sourceAddr().Port > 49151 {
			t.Errorf("iter %d: port=%d, want [32768, 49151]", i, sess.sourceAddr().Port)
		}
		_ = sess.Close()
	}
}

// TestNewSession_DefaultRandomLocalPort_Distribution catches a regression
// where the random source is mis-seeded and produces a constant port across
// constructions. 100 sessions should observe at least 50 distinct ports.
func TestNewSession_DefaultRandomLocalPort_Distribution(t *testing.T) {
	seen := map[uint16]struct{}{}
	const N = 100
	for i := 0; i < N; i++ {
		sess, err := NewSession(context.Background(), testEndpoint())
		if err != nil {
			t.Fatalf("iter %d: NewSession: %v", i, err)
		}
		seen[sess.sourceAddr().Port] = struct{}{}
		_ = sess.Close()
	}
	if len(seen) < 50 {
		t.Errorf("only %d distinct ports across %d sessions — random source may be constant-seeded", len(seen), N)
	}
}

// TestNewSession_WithLocalAMS_ZeroPort_KeepsRandomDefault verifies that
// WithLocalAMS(AMSAddress{Port: 0}) does NOT clobber the random default port.
// Port == 0 is the zero value; treating it as "explicit override to 0" would
// produce an invalid AMS source. WithLocalAMS guards Port != 0 explicitly.
func TestNewSession_WithLocalAMS_ZeroPort_KeepsRandomDefault(t *testing.T) {
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithLocalAMS(AMSAddress{NetID: [6]byte{10, 20, 30, 40, 1, 1}, Port: 0}),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	if sess.sourceAddr().Port < 32768 || sess.sourceAddr().Port > 49151 {
		t.Errorf("port=%d, want random default (Port=0 in WithLocalAMS must not override)", sess.sourceAddr().Port)
	}
	if sess.sourceAddr().NetID != ([6]byte{10, 20, 30, 40, 1, 1}) {
		t.Errorf("NetID override lost: got %v", sess.sourceAddr().NetID)
	}
}

// TestAutoReload_NoOldHandles_SkipsDelete validates the empty-snapshot path:
// when reloadSymbolsAndResubscribe runs with no pre-existing handles, no
// SumDelete RPC must fire (avoids a useless wire round-trip on first reload).
func TestAutoReload_NoOldHandles_SkipsDelete(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var deleteCalls atomic.Int32
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(_ []byte) []byte {
		deleteCalls.Add(1)
		return buildSumDeleteNotifPayload([]ReturnCode{ReturnCodeNoErrors})
	})

	sess, _ := newWiredTestSession(t, srv)
	// activeNotifications is empty by construction.
	_ = sess.reloadSymbolsAndResubscribe(context.Background())

	if got := deleteCalls.Load(); got != 0 {
		t.Errorf("SumDelete called %d times with empty active set, want 0", got)
	}
}

// TestIsProbeRetryable_TransportLevel verifies the predicate identifies
// transport-level probe errors (RST/EOF/timeout/closed) as retryable, so
// ensureRouteOnConnect's redial-retry path engages on transient PLC slot
// conflicts instead of spuriously firing AddRoute.
func TestIsTransportDead_TransportLevel(t *testing.T) {
	connResetOp := &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: &net.OpError{Err: syscall.ECONNRESET},
	}
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil → not retryable", nil, false},
		{"closed transport", transportClosed(), true},
		{"wrapped closed transport", fmt.Errorf("send: %w", transportClosed()), true},
		{"closed session", errSessionClosed, true},
		{"bare io.EOF", io.EOF, true},
		{"wrapped io.EOF", fmt.Errorf("recv: %w", io.EOF), true},
		{"context.DeadlineExceeded → not retryable (caller-ctx)", context.DeadlineExceeded, false},
		{"wrapped DeadlineExceeded → not retryable", fmt.Errorf("probe: %w", context.DeadlineExceeded), false},
		{"bare ECONNRESET", syscall.ECONNRESET, true},
		{"wrapped net.OpError with ECONNRESET", fmt.Errorf("listen: %w", connResetOp), true},
		{"unrelated error → not retryable", errors.New("ads: ReturnCodeRouterNotInitialized"), false},
		{"context.Canceled → not retryable", context.Canceled, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isTransportDead(tc.err); got != tc.want {
				t.Errorf("isTransportDead(%v) = %v, want %v", tc.err, got, tc.want)
			}
		})
	}
}

// TestReadFromSymbol_SymbolNotFoundReResolvesTheCachedHandle: after a TC3 restart the PLC
// refuses a cached handle with 0x710 and, unlike TC2 (0x711), does NOT bump the symbol version.
// Wiring: 0x710 on read-by-handle, handleStaleDetection, AutoReload zeroes handles, next read
// re-resolves via GetHandleByName. Symbol upload is refused so recovery must be on-demand.
func TestReadFromSymbol_SymbolNotFoundReResolvesTheCachedHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const (
		staleHandle uint32 = 0x1111
		freshHandle uint32 = 0x2222
	)
	var handleLookups, staleReads atomic.Int32
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		handleLookups.Add(1)
		return buildHandlePayload(freshHandle)
	})
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, offset uint32, _ uint32) (ReturnCode, []byte) {
		if offset == staleHandle {
			staleReads.Add(1)
			return ReturnCodeDeviceSymbolNoFound, nil
		}
		return ReturnCodeNoErrors, []byte{7, 0}
	})
	// A TC3 restart does not bump the symbol version, so the version must never be
	// what rescues this. Refuse the upload too, so the reload cannot rescue it either.
	srv.onRead(GroupSymbolUploadInfo, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	sess, _ := newWiredTestSession(t, srv)
	readyConnTable(sess)
	// Mirrors NewSession's defaults: maxReloadAttempts=0 would exhaust the cap on the first
	// attempt and skip the invalidation.
	sess.maxReloadAttempts = 3
	sess.reloadWindow = 60 * time.Second

	sym := &symbol{
		Name: "MAIN.a", FullName: "MAIN.a", DataType: "INT",
		Length: 2, Handle: staleHandle, Value: "1", Valid: true,
	}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.a")] = sym
	sess.cache.lock.Unlock()

	ctx := context.Background()
	// The first read fails with 0x710, or, when the reload wins the race, its
	// stale-handle retry already reads through the re-resolved handle.
	first, firstErr := sess.ReadFromSymbol(ctx, "MAIN.a")
	if got := staleReads.Load(); got != 1 {
		t.Fatalf("reads against the stale handle = %d, want 1", got)
	}
	if firstErr == nil {
		if first != "7" {
			t.Errorf("value after retry = %q, want %q", first, "7")
		}
		if n := handleLookups.Load(); n != 1 {
			t.Errorf("GetHandleByName calls = %d, want 1", n)
		}
		return
	}

	// The invalidation is asynchronous (handleStaleDetection spawns the reload), so
	// poll — but bounded, and short: this must never lean on the package timeout.
	deadline := time.Now().Add(5 * time.Second)
	for {
		sess.cache.lock.Lock()
		h := sym.Handle
		sess.cache.lock.Unlock()
		if h == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("cached handle is still 0x%X after a 0x710 read: nothing invalidates it, "+
				"and since TC3 does not bump the symbol version every later read repeats the same dead handle", h)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// And the recovery has to be real: the next read re-resolves and succeeds.
	got, err := sess.ReadFromSymbol(ctx, "MAIN.a")
	if err != nil {
		t.Fatalf("read after invalidation: %v", err)
	}
	if got != "7" {
		t.Errorf("value after re-resolve = %q, want %q", got, "7")
	}
	if n := handleLookups.Load(); n != 1 {
		t.Errorf("GetHandleByName calls = %d, want 1 (the handle must be re-resolved exactly once)", n)
	}
}

// TestConnect_LocalModeKeepsCallerNetID: a usermode runtime behind the local router has its
// own NetID; WithLocalMode must not overwrite one the caller supplied, or requests misroute.
func TestConnect_LocalModeKeepsCallerNetID(t *testing.T) {
	ep := testEndpoint() // AMS.NetID = {1, 2, 3, 4, 1, 1}
	// Nothing serves TCP port 1 on loopback, so the dial fails at once. The NetID is
	// assigned before the dial, so it is still observable.
	ep.Port = 1

	sess, err := NewSession(context.Background(), ep,
		WithLocalMode(),
		WithAutoReconnect(false),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a closed port")
	}
	if want := [6]byte{1, 2, 3, 4, 1, 1}; sess.target.NetID != want {
		t.Errorf("target NetID = %s, want %s (caller-supplied NetID overwritten)",
			sess.target.NetIDString(), AMSAddress{NetID: want}.NetIDString())
	}
}

// TestConnect_LocalModeDefaultsNetIDWhenUnset: with no target NetID supplied,
// local mode must still fall back to the system service's well-known
// 127.0.0.1.1.1, exactly as before the caller-supplied-NetID fix.
func TestConnect_LocalModeDefaultsNetIDWhenUnset(t *testing.T) {
	ep := AMSEndpoint{IP: "127.0.0.1", Port: 1} // AMS left zero
	sess, err := NewSession(context.Background(), ep,
		WithLocalMode(),
		WithAutoReconnect(false),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a closed port")
	}
	if want := [6]byte{127, 0, 0, 1, 1, 1}; sess.target.NetID != want {
		t.Errorf("target NetID = %s, want %s (no fallback applied)",
			sess.target.NetIDString(), AMSAddress{NetID: want}.NetIDString())
	}
}

// Once the reload cap is spent, AutoReload degrades to Ignore: every active
// handle's next sample must carry the stale flag.
func TestSession_AutoReload_CapExhaustedMarksHandlesStale(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sess.versionStrategy = SymbolVersionAutoReload
	sess.maxReloadAttempts = 1
	sess.reloadWindow = time.Minute
	sess.startShell().postWait(shellMsg{do: func(sh *shell) {
		sh.reloads.attempts = []time.Time{time.Now()} // the cap is already spent
	}})

	const h1, h2 uint32 = 11, 22
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[h1] = activeNotification{Sym: &symbol{FullName: "a"}}
	sess.notifications.activeNotifications[h2] = activeNotification{Sym: &symbol{FullName: "b"}}
	sess.notifications.lock.Unlock()

	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	deadline := time.Now().Add(2 * time.Second)
	for sess.reloadInProgress.Load() && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}

	for _, h := range []uint32{h1, h2} {
		if _, ok := sess.consumeStaleFlag(h); !ok {
			t.Errorf("handle %d: no stale flag after the reload cap was exhausted", h)
		}
	}
}

// Every path that replaces the symbol table clears the old records, so code still
// holding one cannot use its handle or value after the swap (R-CACHE-004).
func TestCacheSwap_EveryPathClearsOldRecords(t *testing.T) {
	cases := []struct {
		name string
		swap func(*Session) error
	}{
		{"LoadSymbolsSlow", func(s *Session) error { return s.LoadSymbolsSlow(context.Background(), SlowDiscoveryConfig{}) }},
		{"LoadSymbolList", func(s *Session) error { return s.LoadSymbolList(context.Background(), SlowDiscoveryConfig{}) }},
		{"on-demand reset", func(s *Session) error { return s.reloadSymbols(context.Background()) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			srv.onRead(GroupSymbolUploadInfo2, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, make([]byte, 24) })
			srv.onRead(GroupSymbolUpload, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, nil })
			srv.onRead(GroupSymbolDataTypeUpload, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, nil })
			sess, c := newWiredTestSession(t, srv)
			c.requestTimeout = 200 * time.Millisecond
			old := &symbol{FullName: "MAIN.a", Handle: 0x1800001, Value: "7", Valid: true}
			sess.cache.lock.Lock()
			sess.cache.symbols[symbolKey("MAIN.a")] = old
			sess.cache.onDemandSymbols["MAIN.a"] = true
			sess.cache.lock.Unlock()

			_ = tc.swap(sess) // the on-demand lookup may fail here; the swap still happened

			sess.cache.lock.Lock()
			defer sess.cache.lock.Unlock()
			if old.Handle != 0 || old.Valid {
				t.Errorf("old record after %s: handle %#x, valid %v; want 0 and false", tc.name, old.Handle, old.Valid)
			}
		})
	}
}

// Every ReadFromSymbol asks the PLC: a value read 50 ms earlier was served from
// cache, so a caller polling faster saw the same value again with nothing to
// say it was old, while ReadMultipleSymbols always read the PLC.
func TestReadFromSymbol_AlwaysReadsThePLC(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var reads atomic.Int32
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		n := reads.Add(1)
		return ReturnCodeNoErrors, intSample(uint16(n))
	})
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionIgnore))
	preSeedTypedSymbol(sess, "MAIN.n", 0x77)

	first, err := sess.ReadFromSymbol(context.Background(), "MAIN.n")
	if err != nil {
		t.Fatalf("first read: %v", err)
	}
	second, err := sess.ReadFromSymbol(context.Background(), "MAIN.n")
	if err != nil {
		t.Fatalf("second read: %v", err)
	}
	if reads.Load() != 2 || first == second {
		t.Errorf("two reads 0 ms apart gave %q and %q from %d PLC reads, want two PLC reads", first, second, reads.Load())
	}
}

// sessionCalls is every public call that needs the PLC, each returning its error.
// want is the sentinel every entry of a batch result must carry.
func sessionCalls(ctx context.Context, want error) map[string]func(s *Session) error {
	cfg := SlowDiscoveryConfig{}
	return map[string]func(s *Session) error{
		"AddSymbolNotifications": func(s *Session) error {
			// A batch reports per entry; every entry must carry the refusal.
			res, err := s.AddSymbolNotifications(ctx, []NotificationConfig{{SymbolName: "MAIN.a"}, {SymbolName: "MAIN.b"}}, make(chan *Update, 1))
			if err != nil {
				return err
			}
			for _, r := range res {
				if !errors.Is(r.Skipped, want) {
					return r.Skipped
				}
			}
			return res[0].Skipped
		},
		"AddSymbolNotification": func(s *Session) error {
			_, err := s.AddSymbolNotification(ctx, "MAIN.a", 0, time.Second, TransModeServerCycle, make(chan *Update, 1))
			return err
		},
		"ReadFromSymbol":      func(s *Session) error { _, err := s.ReadFromSymbol(ctx, "MAIN.a"); return err },
		"WriteToSymbol":       func(s *Session) error { return s.WriteToSymbol(ctx, "MAIN.a", "1") },
		"ReadMultipleSymbols": func(s *Session) error { _, err := s.ReadMultipleSymbols(ctx, []string{"MAIN.a", "MAIN.b"}); return err },
		"WriteMultipleSymbols": func(s *Session) error {
			_, err := s.WriteMultipleSymbols(ctx, map[string]string{"MAIN.a": "1"})
			return err
		},
		"GetSymbol":                   func(s *Session) error { _, err := s.GetSymbol(ctx, "MAIN.a"); return err },
		"LoadSymbols":                 func(s *Session) error { return s.LoadSymbols(ctx) },
		"LoadSymbolsSlow":             func(s *Session) error { return s.LoadSymbolsSlow(ctx, cfg) },
		"LoadSymbolList":              func(s *Session) error { return s.LoadSymbolList(ctx, cfg) },
		"LoadDataTypes":               func(s *Session) error { return s.LoadDataTypes(ctx, cfg) },
		"RefreshSymbols":              func(s *Session) error { return s.RefreshSymbols(ctx) },
		"CheckSymbolVersion":          func(s *Session) error { _, err := s.CheckSymbolVersion(ctx); return err },
		"RuntimeState":                func(s *Session) error { _, err := s.RuntimeState(ctx); return err },
		"RouterStatus":                func(s *Session) error { _, err := s.RouterStatus(ctx); return err },
		"DeleteDeviceNotification":    func(s *Session) error { return s.DeleteDeviceNotification(ctx, 1) },
		"SumDeleteDeviceNotification": func(s *Session) error { _, err := s.SumDeleteDeviceNotification(ctx, []uint32{1}); return err },
	}
}

// Every call that needs the PLC returns ErrDisconnected on a session that was
// never connected, instead of dereferencing the missing client.
func TestSession_CallsBeforeConnectReturnErrDisconnected(t *testing.T) {
	ctx := context.Background()
	for name, call := range sessionCalls(ctx, ErrDisconnected) {
		t.Run(name, func(t *testing.T) {
			target, err := NewAMSAddress("127.0.0.1.1.1", 851)
			if err != nil {
				t.Fatal(err)
			}
			s, err := NewSession(ctx, AMSEndpoint{IP: "127.0.0.1", Port: 1, AMS: target}, WithAutoReconnect(false))
			if err != nil {
				t.Fatalf("NewSession: %v", err)
			}
			defer s.Close()
			defer func() {
				if r := recover(); r != nil {
					t.Errorf("panicked: %v", r)
				}
			}()
			if err := call(s); !errors.Is(err, ErrDisconnected) {
				t.Errorf("err = %v, want ErrDisconnected", err)
			}
		})
	}
}

// After Close every call fails at once with an error that is both
// ErrDisconnected and ErrTransportClosed, not with a lookup failure.
func TestSession_CallsAfterCloseReturnClosed(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := newDialableTestSession(t, srv.host, srv.port, 5)
	sess.lifecycle.state.set(SessionStateDisconnected)
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}
	if err := sess.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	ctx := context.Background()
	calls := sessionCalls(ctx, ErrTransportClosed)
	calls["Reconnect"] = func(s *Session) error { return s.Reconnect(ctx) }
	calls["Connect"] = func(s *Session) error { return s.Connect(ctx) }
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			err := call(sess)
			if !errors.Is(err, ErrDisconnected) || !errors.Is(err, ErrTransportClosed) {
				t.Errorf("err = %v, want both ErrDisconnected and ErrTransportClosed", err)
			}
			if err != nil && strings.Contains(err.Error(), "not found") {
				t.Errorf("err = %v, want no lookup failure in the message", err)
			}
		})
	}
}
