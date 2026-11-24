package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// notifications_test.go — Session.AddSymbolNotification(s) + DeleteDeviceNotification
// + bestEffortDelete unit tests.
//
// Covers:
//   - R-NOT-001 (channel-mismatch rejected — pre-roundtrip)
//   - R-NOT-002 (duplicate-symbol rejected: single, in-batch, cross-batch)
//   - R-NOT-003 (TOCTOU re-check on subscribe — partial; full path needs stub Client)
//   - R-NOT-004 (generation bump mid-roundtrip → stranded-symbol detected)
//   - R-NOT-008 (DeleteDeviceNotification clears state — partial; live transport needed)
//   - R-NOT-010 (channel set only on first success)
//   - R-NOT-013 (resubscribe retry up to max — TODO, depends on stub Client)
//   - R-NOT-015 (bestEffortDelete handles mixed success — TODO, depends on stub Client)

// newNotifTestSession is a synthetic Session with cache + notifications +
// lifecycle. No client; tests that need network use the echo helper.
func newNotifTestSession() *Session {
	return &Session{
		cache:         &symbolCache{symbols: map[string]*symbol{}, onDemandSymbols: map[string]bool{}},
		notifications: &notificationManager{activeNotifications: make(map[uint32]activeNotification), configsByKey: make(map[string]struct{}), orphanSeen: make(map[uint32]time.Time), orphanSem: make(chan struct{}, orphanDeleteMaxConcurrency)},
		lifecycle:     &sessionLifecycle{closedCh: make(chan struct{})},
		logger:        getDefaultLogger(),
	}
}

// preSeedSymbol primes the cache with a symbol that has a non-zero handle
// so getSymbol returns immediately without taking the GetHandleByName
// network path.
func preSeedSymbol(sess *Session, name string) *symbol {
	sym := &symbol{
		FullName: name,
		Name:     name,
		DataType: "INT",
		Length:   2,
		Handle:   0xC0DE,
	}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(name)] = sym
	sess.cache.lock.Unlock()
	return sym
}

// seedLiveNotification stages a symbol as fully subscribed: a committed handle in
// activeNotifications plus its entry on file, which is what makes a further
// subscribe of that symbol a duplicate.
//
// Staging the config alone is NOT enough and never was a duplicate in any sense the
// API claims — an entry with no handle is a resubscribe retry the caller is entitled
// to re-declare (see notificationManager.hasLiveNotification).
func seedLiveNotification(sess *Session, name string, handle uint32, ch chan *Update) {
	sym := preSeedSymbol(sess, name)
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.addConfig(NotificationConfig{SymbolName: name})
}

// TestAddSymbolNotification_ChannelMismatchRejected pre-seeds a notifications
// channel, then calls AddSymbolNotification with a DIFFERENT channel. The
// pre-check inside AddSymbolNotification (under notifications.lock, BEFORE
// any PLC roundtrip) rejects with an error.
//
// Validates: R-NOT-001 (single channel per Connection).
func TestAddSymbolNotification_ChannelMismatchRejected(t *testing.T) {
	sess := newNotifTestSession()
	preSeedSymbol(sess, "MAIN.x")
	preSeedSymbol(sess, "MAIN.y")

	// Pre-set the notifications channel to chA.
	chA := make(chan *Update, 1)
	sess.notifications.lock.Lock()
	sess.notifications.notificationChannel = chA
	sess.notifications.lock.Unlock()

	// Attempt AddSymbolNotification with chB ≠ chA.
	chB := make(chan *Update, 1)
	_, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, chB)
	if err == nil {
		t.Fatal("AddSymbolNotification with mismatched channel: err = nil, want error")
	}
	if !strings.Contains(err.Error(), "same updateReceiver channel") {
		t.Errorf("err = %v, want channel-mismatch message", err)
	}
}

// TestAddSymbolNotifications_DuplicateRejected exercises three paths
// (single-call duplicate, in-batch duplicate, cross-batch duplicate) at
// the pre-check stage that does NOT require a working Client. The
// production code marks the duplicate result.Skipped and continues.
//
// (a) Cross-batch — pre-existing config rejects the second.
// (b) In-batch — same name twice in one configs[] slice.
// (c) Single-call — direct AddSymbolNotification after a prior one is
//
//	covered by R-NOT-001 (channel-mismatch) elsewhere; here we use
//	the pre-existing-config pre-check inside AddSymbolNotifications.
//
// Validates: R-NOT-002 (duplicate-symbol rejected).
func TestAddSymbolNotifications_DuplicateRejected(t *testing.T) {
	t.Run("cross_batch_existing", func(t *testing.T) {
		sess := newNotifTestSession()

		ch := make(chan *Update, 1)
		// Pre-stage one LIVE subscription so the pre-check rejects the second batch.
		seedLiveNotification(sess, "MAIN.x", 0x1001, ch)

		results, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{
			{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange},
		}, ch)
		if err != nil {
			t.Fatalf("AddSymbolNotifications: %v", err)
		}
		if len(results) != 1 {
			t.Fatalf("results len = %d, want 1", len(results))
		}
		if results[0].Skipped == nil {
			t.Errorf("Skipped = nil, want duplicate-rejection error")
		} else if !strings.Contains(results[0].Skipped.Error(), "already subscribed") {
			t.Errorf("Skipped = %v, want 'already subscribed'", results[0].Skipped)
		}
	})

	t.Run("in_batch", func(t *testing.T) {
		sess := newNotifTestSession()

		ch := make(chan *Update, 1)
		// Pre-seed a LIVE subscription so the FIRST entry is rejected as
		// already-subscribed; the second entry hits the in-batch dup
		// branch. Both are Skipped at the pre-check stage so requests[]
		// stays empty and SumAddDeviceNotification is not invoked
		// (nil client would panic).
		seedLiveNotification(sess, "MAIN.dup", 0x1002, ch)

		results, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{
			{SymbolName: "MAIN.dup", TransmissionMode: TransModeServerOnChange},
			{SymbolName: "MAIN.dup", TransmissionMode: TransModeServerOnChange},
		}, ch)
		if err != nil {
			t.Fatalf("AddSymbolNotifications: %v", err)
		}
		if len(results) != 2 {
			t.Fatalf("results len = %d, want 2", len(results))
		}
		// Both entries Skipped: first by existing-config, second by either
		// existing-config or in-batch-dup. Spec asks the in-batch path to
		// be flagged; the production code currently flags it as
		// "already subscribed" because the existing pre-check fires first.
		// Either branch yields a non-nil Skipped — that is the user-
		// observable contract.
		for i, r := range results {
			if r.Skipped == nil {
				t.Errorf("results[%d].Skipped = nil, want duplicate rejection", i)
			}
		}
	})

	t.Run("channel_mismatch", func(t *testing.T) {
		sess := newNotifTestSession()
		preSeedSymbol(sess, "MAIN.x")

		// Pre-set the channel.
		chA := make(chan *Update, 1)
		sess.notifications.lock.Lock()
		sess.notifications.notificationChannel = chA
		sess.notifications.lock.Unlock()

		chB := make(chan *Update, 1)
		_, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{
			{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange},
		}, chB)
		if err == nil {
			t.Errorf("AddSymbolNotifications with mismatched channel: err = nil, want error")
		}
	})
}

// TestAddSymbolNotification_StrandedSymbol_DetectedByEpoch drives the
// post-roundtrip stranded-symbol detection in AddSymbolNotification
// (notification_api.go). Two production branches detect strands:
//
//	(a) fresh == nil: cache.symbols no longer contains the key after roundtrip.
//	    Returns "removed from cache during subscribe (likely online change
//	    or LoadSymbols)" and releases the just-acquired PLC handle.
//
//	(b) epoch != cacheGen: another reload landed AFTER the post-roundtrip
//	    cache.lock release but BEFORE notifications.lock acquire (the
//	    residual race window). Returns "stranded by concurrent cache reload
//	    during subscribe" and releases the handle.
//
// This test exercises (a), the deterministic vanish path: pre-seed cache,
// kick off AddSymbolNotification, and during the in-flight roundtrip
// delete the symbol from cache + bumpEpoch (mimicking loadSymbols). After
// the network roundtrip, fresh is nil → branch (a) fires.
//
// Branch (b) is a narrow race window (between two specific lock release/
// acquire points) and is not deterministically reproducible from a test;
// branch (a) fully exercises the orphan-handle release path that R-NOT-004
// guards.
//
// Validates: R-NOT-004 (post-roundtrip stranded-symbol detected; handle released).
func TestAddSymbolNotification_StrandedSymbol_DetectedByEpoch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const fakeHandle uint32 = 0xBEEF0001

	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: fakeHandle, Error: ReturnCodeNoErrors}
	})
	// 100ms server-side delay gives the test goroutine time to bump epoch
	// + delete the symbol before the response is sent.
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 100*time.Millisecond)

	var deletes atomic.Int32
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		if h == fakeHandle {
			deletes.Add(1)
		}
		return ReturnCodeNoErrors
	})

	sess, _ := newWiredTestSession(t, srv)
	preSeedSymbol(sess, "MAIN.x")

	ch := make(chan *Update, 1)
	addErr := make(chan error, 1)
	go func() {
		_, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
		addErr <- err
	}()

	// Mid-roundtrip: simulate loadSymbols swap by deleting MAIN.x and
	// bumping the epoch. After the response returns, the post-roundtrip
	// re-fetch finds nil → fresh==nil branch fires.
	time.Sleep(30 * time.Millisecond)
	sess.cache.lock.Lock()
	delete(sess.cache.symbols, symbolKey("MAIN.x"))
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	select {
	case err := <-addErr:
		if err == nil {
			t.Fatal("AddSymbolNotification: err = nil, want vanished-cache error")
		}
		// Accept either branch's wording; both are valid R-NOT-004 outcomes.
		if !strings.Contains(err.Error(), "removed from cache") &&
			!strings.Contains(err.Error(), "stranded by concurrent cache reload") {
			t.Errorf("AddSymbolNotification err = %v, want 'removed from cache' OR 'stranded by concurrent cache reload'", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("AddSymbolNotification: timeout (>5s)")
	}

	// Production releases the orphaned PLC handle. Wait briefly for the
	// async-issued DeleteDeviceNotification to land.
	deadline := time.Now().Add(2 * time.Second)
	for deletes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := deletes.Load(); got < 1 {
		t.Errorf("DeleteDeviceNotification calls = %d, want at least 1 (handle release after stranding)", got)
	}

	// activeNotifications must NOT contain the stranded handle.
	sess.notifications.lock.Lock()
	_, present := sess.notifications.activeNotifications[fakeHandle]
	sess.notifications.lock.Unlock()
	if present {
		t.Errorf("activeNotifications still contains stranded handle 0x%X", fakeHandle)
	}
}

// TestAddSymbolNotification_TOCTOURecheck drives the post-roundtrip duplicate
// re-check (R-NOT-003) in AddSymbolNotification. Two concurrent calls for the
// same symbol must both pass the pre-check but only one can commit; the loser
// observes the duplicate-already-subscribed re-check and returns an error
// after releasing the just-acquired PLC handle.
//
// Strategy: server adds 100ms delay before each AddDeviceNotification response.
// Both goroutines enter the roundtrip, both pass the pre-check (no existing
// config), the PLC issues both handles. The first to reach the post-roundtrip
// check commits; the second re-check finds the duplicate and rejects.
//
// Validates: R-NOT-003 (TOCTOU re-check after PLC roundtrip).
func TestAddSymbolNotification_TOCTOURecheck(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var nextHandle atomic.Uint32
	nextHandle.Store(0xAB000001)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		h := nextHandle.Add(1) - 1
		return addNotifResponse{Handle: h, Error: ReturnCodeNoErrors}
	})
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 100*time.Millisecond)

	var deletes atomic.Int32
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, _ := newWiredTestSession(t, srv)
	preSeedSymbol(sess, "MAIN.x")

	ch := make(chan *Update, 4)
	type result struct {
		handle uint32
		err    error
	}
	resCh := make(chan result, 2)
	for i := 0; i < 2; i++ {
		go func() {
			h, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
			resCh <- result{handle: h, err: err}
		}()
	}

	res := make([]result, 2)
	for i := 0; i < 2; i++ {
		select {
		case r := <-resCh:
			res[i] = r
		case <-time.After(5 * time.Second):
			t.Fatalf("AddSymbolNotification[%d] timeout", i)
		}
	}

	// One success, one duplicate-rejection error.
	successes, errors := 0, 0
	var errStr string
	for _, r := range res {
		if r.err == nil {
			successes++
		} else {
			errors++
			errStr = r.err.Error()
		}
	}
	if successes != 1 || errors != 1 {
		t.Fatalf("results: successes=%d errors=%d (want 1/1); res=%+v", successes, errors, res)
	}
	if !strings.Contains(errStr, "already has an active notification") {
		t.Errorf("loser err = %q, want 'already has an active notification'", errStr)
	}
	// Loser must release its just-acquired PLC handle.
	deadline := time.Now().Add(2 * time.Second)
	for deletes.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := deletes.Load(); got < 1 {
		t.Errorf("DeleteDeviceNotification calls = %d, want at least 1 (loser releases handle)", got)
	}

	// Exactly one entry in activeNotifications.
	sess.notifications.lock.Lock()
	got := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if got != 1 {
		t.Errorf("activeNotifications size = %d, want 1", got)
	}
}

// TestDeleteDeviceNotification_ClearsState pins the cleanup contract:
// after a successful DeleteDeviceNotification, the activeNotifications entry
// is removed, the corresponding notificationConfigs entry is removed, and
// when the last subscription dies notificationChannel is reset to nil.
//
// Variant (handle_invalid): when the PLC returns ReturnCodeDeviceNotifyHandleInvalid
// (0x714), Session.DeleteDeviceNotification surfaces the error to the caller
// and does NOT clean up state — only the success path clears state. This
// preserves caller signal that something was wrong.
//
// Validates: R-NOT-008 (DeleteDeviceNotification clears state on success).
func TestDeleteDeviceNotification_ClearsState(t *testing.T) {
	t.Run("success_clears_state", func(t *testing.T) {
		srv := startScriptableServer(t)
		defer srv.stop()

		const fakeHandle uint32 = 0x11110001
		srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
			return addNotifResponse{Handle: fakeHandle, Error: ReturnCodeNoErrors}
		})
		srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
			return ReturnCodeNoErrors
		})

		sess, _ := newWiredTestSession(t, srv)
		preSeedSymbol(sess, "MAIN.x")

		ch := make(chan *Update, 1)
		h, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
		if err != nil {
			t.Fatalf("AddSymbolNotification: %v", err)
		}
		if h != fakeHandle {
			t.Fatalf("handle = 0x%X, want 0x%X", h, fakeHandle)
		}
		// Sanity: state populated.
		sess.notifications.lock.Lock()
		_, hasNotif := sess.notifications.activeNotifications[h]
		nConfigs := len(sess.notifications.pending)
		hasChan := sess.notifications.notificationChannel != nil
		sess.notifications.lock.Unlock()
		if !hasNotif || nConfigs != 1 || !hasChan {
			t.Fatalf("post-add: hasNotif=%v configs=%d chanSet=%v", hasNotif, nConfigs, hasChan)
		}

		if err := sess.DeleteDeviceNotification(context.Background(), h); err != nil {
			t.Fatalf("DeleteDeviceNotification: %v", err)
		}

		sess.notifications.lock.Lock()
		_, stillThere := sess.notifications.activeNotifications[h]
		nConfigs = len(sess.notifications.pending)
		chanNil := sess.notifications.notificationChannel == nil
		sess.notifications.lock.Unlock()
		if stillThere {
			t.Errorf("activeNotifications still contains 0x%X after delete", h)
		}
		if nConfigs != 0 {
			t.Errorf("notificationConfigs len = %d, want 0", nConfigs)
		}
		if !chanNil {
			t.Errorf("notificationChannel not nil after last delete")
		}
	})

	t.Run("handle_invalid_surfaces_error", func(t *testing.T) {
		// Production behavior pinned (Session.DeleteDeviceNotification at
		// cmd_notification.go:109): when the underlying client RPC returns
		// a non-success code, the wrapper returns the error before running
		// activeNotifications cleanup. So state survives the call.
		// This is what production does today; if the contract changes to
		// treat 0x714 as success-equivalent (matching SumDeleteDeviceNotification),
		// this assertion will surface the divergence.
		srv := startScriptableServer(t)
		defer srv.stop()

		const fakeHandle uint32 = 0x22220001
		srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
			return addNotifResponse{Handle: fakeHandle, Error: ReturnCodeNoErrors}
		})
		srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
			return ReturnCodeDeviceNotifyHandleInvalid
		})

		sess, _ := newWiredTestSession(t, srv)
		preSeedSymbol(sess, "MAIN.x")

		ch := make(chan *Update, 1)
		h, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 0, TransModeServerOnChange, ch)
		if err != nil {
			t.Fatalf("AddSymbolNotification: %v", err)
		}
		err = sess.DeleteDeviceNotification(context.Background(), h)
		if err == nil {
			t.Errorf("DeleteDeviceNotification with 0x714: err = nil, want non-nil (Session wrapper surfaces RPC error)")
		}
	})
}

// TestNotificationChannel_SetOnFirstSuccess pins the invariant that
// notificationChannel is set ONLY on first successful subscribe. The
// production code at notification_api.go:382 sets `notificationChannel = ch`
// only when `successes > 0`. With no successes (all-Skipped batch), the
// field MUST stay nil.
//
// We drive this by passing an empty configs slice and an all-duplicate
// batch — both result in 0 successes, channel must stay nil.
//
// Validates: R-NOT-010 (channel set only on first success).
func TestNotificationChannel_SetOnFirstSuccess(t *testing.T) {
	t.Run("empty_configs_no_change", func(t *testing.T) {
		sess := newNotifTestSession()
		ch := make(chan *Update, 1)

		_, err := sess.AddSymbolNotifications(context.Background(), nil, ch)
		if err != nil {
			t.Fatalf("AddSymbolNotifications nil configs: %v", err)
		}
		sess.notifications.lock.Lock()
		got := sess.notifications.notificationChannel
		sess.notifications.lock.Unlock()
		if got != nil {
			t.Errorf("notificationChannel = %v, want nil after empty batch", got)
		}
	})

	t.Run("all_skipped_no_channel_set", func(t *testing.T) {
		sess := newNotifTestSession()

		// Pre-stage a live subscription so every config is rejected as duplicate.
		// Its channel is not the one under test below.
		seedLiveNotification(sess, "MAIN.dup", 0x1003, make(chan *Update, 1))
		ch := make(chan *Update, 1)

		_, _ = sess.AddSymbolNotifications(context.Background(), []NotificationConfig{
			{SymbolName: "MAIN.dup", TransmissionMode: TransModeServerOnChange},
		}, ch)
		// Channel was never set by AddSymbolNotifications since all entries
		// were Skipped pre-flight (no roundtrip even occurred — len(requests)==0
		// short-circuits). Confirm nil.
		sess.notifications.lock.Lock()
		got := sess.notifications.notificationChannel
		sess.notifications.lock.Unlock()
		if got != nil {
			t.Errorf("notificationChannel = %v, want nil — no successful subscribes", got)
		}
	})

	t.Run("concurrent_calls_no_channel_race", func(t *testing.T) {
		sess := newNotifTestSession()

		// Pre-set channel + pre-stage a LIVE subscription so every
		// concurrent AddSymbolNotifications call results in all-Skipped
		// (no PLC roundtrip needed). The race detector watches the
		// notificationChannel field for torn writes during the
		// concurrent pre-checks.
		ch := make(chan *Update, 1)
		seedLiveNotification(sess, "MAIN.x", 0x1004, ch)
		sess.notifications.lock.Lock()
		sess.notifications.notificationChannel = ch
		sess.notifications.lock.Unlock()

		var wg sync.WaitGroup
		for i := 0; i < 20; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				_, _ = sess.AddSymbolNotifications(context.Background(), []NotificationConfig{
					{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange},
				}, ch)
			}()
		}
		wg.Wait()

		sess.notifications.lock.Lock()
		got := sess.notifications.notificationChannel
		sess.notifications.lock.Unlock()
		if got != ch {
			t.Errorf("notificationChannel changed under concurrent calls: got %v, want %v", got, ch)
		}
	})
}

// A re-subscribe skipped because the PLC as a whole did not answer (router read
// unanswered during a network blackhole) is not a refusal of that symbol: the
// config stays on file however often it happens. Counting it toward the cap
// dropped all 550 subscriptions of a session for good after one 60 s outage.
func TestResubscribeRetry_UnansweredRouterNeverDropsTheConfig(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(Group(1), func(_, _, _ uint32) (ReturnCode, []byte) {
		time.Sleep(300 * time.Millisecond) // past the request timeout below
		return ReturnCodeNoErrors, make([]byte, 32)
	})
	sess, _ := newWiredTestSession(t, srv, WithRequestTimeout(100*time.Millisecond))
	preSeedSymbol(sess, "MAIN.x")
	sess.notifications.lock.Lock()
	sess.notifications.pending = []pendingNotification{
		{Config: NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange}},
	}
	sess.notifications.configsByKey[symbolKey("MAIN.x")] = struct{}{}
	sess.notifications.notificationChannel = make(chan *Update, 1)
	sess.notifications.lock.Unlock()

	for range resubscribeMaxAttempts + 2 {
		_ = sess.resubscribeNotifications()
	}
	sess.notifications.lock.Lock()
	kept := sess.notifications.hasConfig("MAIN.x")
	sess.notifications.lock.Unlock()
	if !kept {
		t.Errorf("after %d attempts against a PLC that does not answer, the config was dropped; want it kept",
			resubscribeMaxAttempts+2)
	}
}

// A connection that flaps right after an outage fails the symbol lookups with
// a closed transport; three quick flaps used up every attempt and dropped all
// 550 configs. Only a refusal of the symbol itself may count.
func TestSkippedForThePLC(t *testing.T) {
	lookup := func(err error) error {
		inner := fmt.Errorf("GetSymbolInfoByName(MAIN.x) failed: %w", err)
		outer := fmt.Errorf("symbol %q not found and on-demand lookup failed: %w", "MAIN.x", inner)
		return fmt.Errorf("resolve symbol %q: %w", "MAIN.x", outer)
	}
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "router unanswered", err: fmt.Errorf("x: %w", ErrRouterUnresponsive), want: true},
		{name: "router memory low", err: fmt.Errorf("x: %w", ErrRouterMemoryLow), want: true},
		{name: "batch transport failure", err: fmt.Errorf("%w: eof", ErrNotificationTransportFailure), want: true},
		{name: "lookup on a closed transport", err: lookup(ErrTransportClosed), want: true},
		{name: "lookup while disconnected", err: lookup(ErrDisconnected), want: true},
		{name: "established connection dropped", err: lookup(ErrEstablishedDropped), want: true},
		{name: "route not served", err: lookup(ErrRouteNotServed), want: true},
		{name: "symbol not found on the PLC", err: lookup(errors.New("ads error 0x710")), want: false},
		{name: "duplicate", err: fmt.Errorf("symbol %q: %w", "MAIN.x", ErrNotificationDuplicate), want: false},
		{name: "no error", err: nil, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := skippedForThePLC(tt.err); got != tt.want {
				t.Errorf("skippedForThePLC(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// TestResubscribeRetry_UpToMax exercises the resubscribeMaxAttempts cap path.
// On each call to resubscribeNotifications, configs that come back as Skipped
// have their counter incremented and are re-queued until counter >= max,
// at which point they are dropped with a WARN log.
//
// Drive Skipped: server returns SumAddDeviceNotification success with valid
// handles, but the test's onWriteRead handler removes the symbol from cache
// during the request. The post-roundtrip re-fetch finds nil → Skipped+Handle
// fires. Then we restore the symbol so the next iteration's filter keeps it.
//
// Counts WARN log emissions and confirms the config is dropped at the cap.
//
// Validates: R-NOT-013 (resubscribe retry-up-to-max with cap enforcement).
func TestResubscribeRetry_UpToMax(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	logHandler := &testLogHandler{}
	logger := slog.New(logHandler)

	sess, _ := newWiredTestSession(t, srv)
	sess.logger = logger
	preSeedSymbol(sess, "MAIN.x")
	// Pre-populate config + channel so resubscribe has work to do.
	ch := make(chan *Update, 1)
	sess.notifications.lock.Lock()
	sess.notifications.pending = []pendingNotification{
		{Config: NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange}},
	}
	sess.notifications.configsByKey[symbolKey("MAIN.x")] = struct{}{}
	sess.notifications.notificationChannel = ch
	sess.notifications.lock.Unlock()

	var sumHandle atomic.Uint32
	sumHandle.Store(0xCC000001)

	// Sum-add request: respond with a fresh handle but FIRST swap the cache
	// to empty so the post-roundtrip re-fetch finds nil and Skipped fires.
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		sess.cache.lock.Lock()
		sess.cache.symbols = map[string]*symbol{}
		sess.cache.lock.Unlock()
		h := sumHandle.Add(1) - 1
		return buildSumAddNotifPayload([]sumNotifResponse{{Handle: h, Error: ReturnCodeNoErrors}})
	})
	// bestEffortDelete after Skipped+Handle uses SumDeleteDeviceNotification.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		// One handle per request (4 bytes). Always succeed.
		nItems := len(req) / 4
		codes := make([]ReturnCode, nItems)
		for i := range codes {
			codes[i] = ReturnCodeNoErrors
		}
		return buildSumDeleteNotifPayload(codes)
	})

	// Run resubscribeMaxAttempts (=3) iterations. Each attempt must be
	// preceded by re-seeding the symbol so filterValidNotificationConfigs
	// keeps it. After each, the config is re-queued with attempts++ until
	// the cap is reached.
	for i := 0; i < resubscribeMaxAttempts; i++ {
		preSeedSymbol(sess, "MAIN.x")
		// Re-pin the channel since resubscribe clears it when there are no
		// valid configs at the start.
		sess.notifications.lock.Lock()
		sess.notifications.notificationChannel = ch
		sess.notifications.lock.Unlock()

		if err := sess.resubscribeNotifications(); err != nil {
			t.Fatalf("iter %d: resubscribeNotifications: %v", i, err)
		}
	}

	// After resubscribeMaxAttempts iterations: the config must be DROPPED,
	// not requeued.
	sess.notifications.lock.Lock()
	leftover := len(sess.notifications.pending)
	sess.notifications.lock.Unlock()
	if leftover != 0 {
		t.Errorf("after %d retries: notificationConfigs still has %d entries, want 0 (dropped at cap)",
			resubscribeMaxAttempts, leftover)
	}

	// At least one WARN log about dropping configs after max retries.
	if logHandler.findByMessage("dropping configs after max retries") == nil {
		t.Errorf("expected WARN log 'dropping configs after max retries' was not emitted")
	}
}

// TestBestEffortDeleteNotifications_MixedSuccess pins the helper's
// counting + logging behavior with mixed PLC return codes. The helper
// relies on Session.SumDeleteDeviceNotification → Client.SumDeleteDeviceNotification
// for the actual PLC call; without a stub we cannot drive the mixed
// success/0x714/error response.
//
// We at least exercise the empty-handles path here (zero items returns 0).
//
// Validates: R-NOT-015 (partial — empty path; mixed-success is TODO).
func TestBestEffortDeleteNotifications_MixedSuccess(t *testing.T) {
	t.Run("empty_returns_zero", func(t *testing.T) {
		sess := newNotifTestSession()
		got := sess.bestEffortDeleteNotifications(context.Background(), nil)
		if got != 0 {
			t.Errorf("empty handles: got %d, want 0", got)
		}
	})

	t.Run("mixed_results", func(t *testing.T) {
		srv := startScriptableServer(t)
		defer srv.stop()

		// Sum-delete returns [NoErrors, NotifyHandleInvalid, DeviceError].
		// Per bestEffortDeleteNotifications: NoErrors + NotifyHandleInvalid
		// count as success (handle gone PLC-side); DeviceError does NOT.
		srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(_ []byte) []byte {
			return buildSumDeleteNotifPayload([]ReturnCode{
				ReturnCodeNoErrors,
				ReturnCodeDeviceNotifyHandleInvalid,
				ReturnCodeDeviceError,
			})
		})

		logHandler := &testLogHandler{}
		sess, _ := newWiredTestSession(t, srv)
		sess.logger = slog.New(logHandler)

		got := sess.bestEffortDeleteNotifications(context.Background(), []uint32{1, 2, 3})
		if got != 2 {
			t.Errorf("deleted count = %d, want 2 (NoErrors + handle-invalid)", got)
		}
		// One handle did not clean up, so there must be a WARN log
		// reporting the partial cleanup.
		if logHandler.findByMessage("some handles not cleaned up") == nil {
			t.Errorf("expected WARN 'some handles not cleaned up' (mixed-success path)")
		}
	})
}

// Sanity: TransModeServerOnChange is a valid mode; we use it in tests to
// ensure pre-checks fire BEFORE the in-context-mode auto-fallback (which
// would emit a Warn log otherwise).
var _ TransMode = TransModeServerOnChange

// Compile-anchor for atomic + errors: keep imports honest if any
// path above is later trimmed.
var (
	_ = atomic.Int32{}
	_ = errors.New
)

// TestSumNotificationResultTriState drives the production
// Session.AddSymbolNotifications path through the scriptable PLC stub
// and asserts the three+TOCTOU classification of the
// SumNotificationResult struct returned to the caller:
//
//  1. success — Handle != 0, Error == NoErrors, Skipped == nil.
//  2. PLC error — Handle == 0, Error != NoErrors, Skipped == nil.
//  3. library skip (duplicate name in batch) — Skipped != nil.
//  4. TOCTOU loss (PLC accepted, library found stranded *symbol
//     post-roundtrip) — Skipped != nil, Handle may be non-zero so
//     caller must release.
//
// Validates: R-NOT-009 (per-config result contract) / R-SUM-004
// (sum-batch tri-state).
func TestSumNotificationResultTriState(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv)

	// Three symbols cached up-front: x, y, z.
	for _, name := range []string{"MAIN.x", "MAIN.y", "MAIN.z"} {
		sess.cache.symbols[symbolKey(name)] = &symbol{
			FullName:    name,
			DataType:    "INT",
			Length:      2,
			Handle:      0xA1B2C3D4, // any non-zero handle so symbolSumAddress takes the handle path
			ContextMask: 0,
		}
	}

	// Sum-add response: per-item shape based on inbound count. Item 0
	// (x) succeeds with handle 0x1001. Item 1 (y) returns PLC error.
	// Item 2 (z) succeeds with handle 0x1003 — but the test mutates
	// the cache mid-handler so the post-roundtrip re-fetch finds the
	// orphan and reports Skipped+Handle (TOCTOU race).
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		// Mid-roundtrip: delete z from the cache so the post-roundtrip
		// re-resolve fails for that handle, triggering the TOCTOU branch.
		sess.cache.lock.Lock()
		delete(sess.cache.symbols, symbolKey("MAIN.z"))
		sess.cache.lock.Unlock()
		return buildSumAddNotifPayload([]sumNotifResponse{
			{Handle: 0x1001, Error: ReturnCodeNoErrors},
			{Handle: 0, Error: ReturnCodeDeviceInvalidParam},
			{Handle: 0x1003, Error: ReturnCodeNoErrors},
		})
	})
	// bestEffortDelete uses SumDelete for the orphan release.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		nItems := len(req) / 4
		codes := make([]ReturnCode, nItems)
		for i := range codes {
			codes[i] = ReturnCodeNoErrors
		}
		return buildSumDeleteNotifPayload(codes)
	})

	ch := make(chan *Update, 4)
	configs := []NotificationConfig{
		{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange},
		// Library-skip case: duplicate name within the batch.
		{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange},
		{SymbolName: "MAIN.y", TransmissionMode: TransModeServerOnChange},
		{SymbolName: "MAIN.z", TransmissionMode: TransModeServerOnChange},
	}

	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	if len(results) != len(configs) {
		t.Fatalf("got %d results, want %d", len(results), len(configs))
	}

	// Assert: configs[0] success
	r0 := results[0]
	if r0.Skipped != nil || r0.Error != ReturnCodeNoErrors || r0.Handle == 0 {
		t.Errorf("config[0] (success): got Handle=%d Error=%v Skipped=%v",
			r0.Handle, r0.Error, r0.Skipped)
	}
	// Assert: configs[1] library-skip duplicate (Skipped != nil)
	r1 := results[1]
	if r1.Skipped == nil {
		t.Errorf("config[1] (duplicate): Skipped should be non-nil; got %+v", r1)
	}
	// Assert: configs[2] PLC error (Skipped nil, Error != NoErrors, Handle == 0)
	r2 := results[2]
	if r2.Skipped != nil || r2.Error == ReturnCodeNoErrors || r2.Handle != 0 {
		t.Errorf("config[2] (PLC error): got Handle=%d Error=%v Skipped=%v",
			r2.Handle, r2.Error, r2.Skipped)
	}
	// Assert: configs[3] TOCTOU loss (Skipped != nil, Handle non-zero from
	// the PLC because the cache vanished mid-roundtrip — caller MUST
	// release this handle on the PLC side via DeleteDeviceNotification).
	r3 := results[3]
	if r3.Skipped == nil {
		t.Errorf("config[3] (TOCTOU): Skipped should be non-nil; got %+v", r3)
	}
}

// TestResubscribeNotifications_RollbackOnError verifies that when
// AddSymbolNotifications returns an outer error mid-resubscribe, the rollback
// path restores notificationConfigs and notificationChannel from the
// pre-call snapshot. Without rollback, the configs would be left empty
// after a failed retry and subsequent reconnects would have nothing to
// resubscribe (user notification subscriptions silently dropped).
//
// Drives the error by registering a SumAddDeviceNotification handler that
// returns a too-short response so executeSumCommand's length validation
// fails — surfaces as outer err to AddSymbolNotifications.
//
// Validates: resubscribeNotifications save/restore via resetConfigs.
func TestResubscribeNotifications_RollbackOnError(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// Truncated response: claims n=1 item but returns 0 bytes of item data.
	// executeSumCommand asserts len(resp) >= n*itemReadSize (n*8 for Add).
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		return []byte{} // too short — outer parse will fail
	})

	sess, _ := newWiredTestSession(t, srv)
	preSeedSymbol(sess, "MAIN.x")
	ch := make(chan *Update, 1)
	saved := []pendingNotification{
		{Config: NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange, MaxDelay: 0, CycleTime: 0}},
	}

	sess.notifications.lock.Lock()
	sess.notifications.resetConfigs(saved)
	sess.notifications.notificationChannel = ch
	sess.notifications.lock.Unlock()

	// resubscribeNotifications runs the AddSymbolNotifications path. With the
	// truncated-response handler installed, the call errors out and rollback
	// must restore both fields.
	err := sess.resubscribeNotifications()

	// Rollback restored — savedConfigs is back in place.
	sess.notifications.lock.Lock()
	got := sess.notifications.pending
	gotChannel := sess.notifications.notificationChannel
	sess.notifications.lock.Unlock()

	if len(got) != 1 || got[0].Config.SymbolName != "MAIN.x" {
		t.Errorf("pending after rollback = %+v, want 1 entry for MAIN.x", got)
	}
	if gotChannel != ch {
		t.Errorf("notificationChannel after rollback = %v, want %v (saved channel)", gotChannel, ch)
	}
	if !sess.notifications.hasConfig("MAIN.x") {
		t.Errorf("configsByKey mirror not rebuilt by resetConfigs on rollback")
	}
	// AddSymbolNotifications may return err or nil depending on whether the
	// SumAddNotifState CAS landed on unsupported (triggering fallback). Either
	// is acceptable for the rollback contract — we care about the restoration.
	_ = err
}

// TestResubscribe_NilChannelKeepsTheDeclaredIntent: a re-subscribe that has no
// channel to deliver to is a no-op, and a no-op must not destroy the caller's
// declared subscriptions.
//
// resubscribeNotificationsLocked cleared pending BEFORE its "nothing to do" guard
// and then returned nil, so M symbols the caller never cancelled were dropped from
// the resubscribe set silently, with a "reconnect successful" logged over the top.
// The state is reachable: a resubscribe re-queues entries the PLC refused with a
// retryable reason (they have no handle), and the caller then deletes its remaining
// LIVE subscriptions by handle — the last delete nils notificationChannel while
// those re-queued entries are still on file.
func TestResubscribe_NilChannelKeepsTheDeclaredIntent(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv)

	// Declared intent with no channel bound and nothing live — exactly the state a
	// re-queued entry plus a full user teardown leaves behind.
	sess.notifications.lock.Lock()
	sess.notifications.addPending(pendingNotification{Config: NotificationConfig{SymbolName: "MAIN.stranded"}})
	sess.notifications.notificationChannel = nil
	sess.notifications.lock.Unlock()

	if err := sess.resubscribeNotifications(); err != nil {
		t.Fatalf("resubscribe with no bound channel = %v, want nil: a no-op must still report success", err)
	}

	sess.notifications.lock.Lock()
	pending := len(sess.notifications.pending)
	mirrored := sess.notifications.hasConfig("MAIN.stranded")
	sess.notifications.lock.Unlock()
	if pending != 1 {
		t.Errorf("pending = %d after a resubscribe with no bound channel, want 1: the caller's declared intent must survive a no-op resubscribe", pending)
	}
	if !mirrored {
		t.Error("configsByKey no longer mirrors pending: the two must move in lockstep")
	}
}

// TestAddSymbolNotification_DeclaredButNotLiveSymbolIsNotADuplicate: a symbol that
// is on file but has no live handle must still be subscribable.
//
// This is the other half of the nil-channel fix, and a defect in its own right.
// pending is the declared intent and legitimately outlives a handle — a resubscribe
// re-queues whatever the PLC refused for a retryable reason — but the duplicate
// check asked pending, not activeNotifications. So a re-queued entry answered
// "symbol already has an active notification" for a symbol with no notification at
// all, and DeleteDeviceNotification works by handle, so the caller had no way to
// clear it: the symbol was soft-locked for the life of the session.
//
// Retaining the intent (the test above) is what makes this state persist rather
// than being accidentally cleaned up, so the two must land together.
func TestAddSymbolNotification_DeclaredButNotLiveSymbolIsNotADuplicate(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	const fakeHandle uint32 = 0x22220002
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: fakeHandle, Error: ReturnCodeNoErrors}
	})

	sess, _ := newWiredTestSession(t, srv)
	preSeedSymbol(sess, "MAIN.stranded")

	// On file, nothing live, no channel: the state a re-queued entry leaves.
	sess.notifications.lock.Lock()
	sess.notifications.addPending(pendingNotification{Config: NotificationConfig{SymbolName: "MAIN.stranded"}})
	sess.notifications.lock.Unlock()

	ch := make(chan *Update, 1)
	h, err := sess.AddSymbolNotification(context.Background(), "MAIN.stranded", 0, 0, TransModeServerOnChange, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotification on a declared-but-not-live symbol: %v — the caller cannot clear a pending-only entry, so this is a permanently dead symbol", err)
	}
	if h != fakeHandle {
		t.Fatalf("handle = 0x%X, want 0x%X", h, fakeHandle)
	}

	sess.notifications.lock.Lock()
	pending := len(sess.notifications.pending)
	_, live := sess.notifications.activeNotifications[h]
	boundChannel := sess.notifications.notificationChannel
	sess.notifications.lock.Unlock()
	if !live {
		t.Error("the handle was never committed to activeNotifications")
	}
	// One entry, not two: configsByKey cannot hold a second entry for one symbol,
	// and a duplicated pending entry would make the next resubscribe register the
	// symbol twice on the PLC.
	if pending != 1 {
		t.Errorf("pending = %d after re-declaring a symbol already on file, want 1", pending)
	}
	if boundChannel != ch {
		t.Errorf("notificationChannel = %v, want the channel this subscribe supplied", boundChannel)
	}

	// And a genuine duplicate — the symbol now HAS a live handle — must still be
	// refused, or this fix has simply deleted the duplicate check.
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.stranded", 0, 0, TransModeServerOnChange, ch); err == nil {
		t.Error("a second subscribe of a LIVE symbol succeeded; duplicate detection is gone")
	}
}

// seedStaleSymbol wires the scriptable stub for the TC3 runtime-restart case and
// returns a live Session plus the cached symbol carrying the dead handle.
//
// The stub answers every AddDeviceNotification that carries staleHandle with
// 0x710 and counts it, resolves the name to freshHandle and counts that, and
// REFUSES the symbol upload so a reload can never be what rescues the session —
// recovery has to come from the on-demand re-resolve. reloadsStarted makes the
// no-storm assertions.
// reloadsStarted counts the reloads the session has let through its cap.
func reloadsStarted(sess *Session) int {
	sess.reloadMu.Lock()
	defer sess.reloadMu.Unlock()
	return len(sess.reloadAttempts)
}

func seedStaleSymbol(t *testing.T, srv *scriptableServer, handleLookups, staleAdds, uploadInfoReads *atomic.Int32, opts ...SessionOption) (*Session, *symbol) {
	t.Helper()
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		handleLookups.Add(1)
		return buildHandlePayload(staleTestFreshHandle)
	})
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if req.Offset == staleTestStaleHandle {
			staleAdds.Add(1)
			return addNotifResponse{Error: ReturnCodeDeviceSymbolNoFound}
		}
		return addNotifResponse{Handle: staleTestNotifHandle}
	})
	srv.onRead(GroupSymbolUploadInfo, func(_, _, _ uint32) (ReturnCode, []byte) {
		uploadInfoReads.Add(1)
		return ReturnCodeDeviceError, nil
	})

	// The heartbeat is off so the only AddDeviceNotification traffic in the test is
	// the caller's: the internal beat subscribes on GroupSymbolVersion, which would
	// add a second registration and a second failure path to reason about here.
	sess, _ := newWiredTestSession(t, srv, append([]SessionOption{WithoutNotificationHeartbeat()}, opts...)...)
	// Mirrors NewSession's defaults (session.go): the helper leaves them zero, and
	// maxReloadAttempts=0 means the cap is exhausted on the first attempt, which
	// would skip the invalidation for a reason that never happens in production.
	sess.maxReloadAttempts = 3
	sess.reloadWindow = 60 * time.Second

	sym := &symbol{
		Name: "MAIN.a", FullName: "MAIN.a", DataType: "INT",
		Length: 2, Handle: staleTestStaleHandle, Valid: true,
	}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.a")] = sym
	sess.cache.lock.Unlock()
	return sess, sym
}

const (
	staleTestStaleHandle uint32 = 0x1111
	staleTestFreshHandle uint32 = 0x2222
	staleTestNotifHandle uint32 = 0x9001
)

// awaitHandleZeroed polls the cached handle until it is invalidated, bounded and
// short so a regression fails fast instead of hanging to the package timeout.
func awaitHandleZeroed(t *testing.T, sess *Session, sym *symbol) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		sess.cache.lock.Lock()
		h := sym.Handle
		sess.cache.lock.Unlock()
		if h == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("cached handle is still 0x%X after a 0x710 on AddDeviceNotification: nothing invalidates it, "+
				"and since TC3 does not bump the symbol version every later subscribe repeats the same dead handle", h)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestAddSymbolNotification_SymbolNotFoundInvalidatesTheCachedHandle pins the
// TC3 runtime-restart case on the SINGLE-symbol subscribe path.
//
// Measured on hardware: after a TC3 restart the PLC refuses a cached symbol
// handle with 0x710 (symbol not found) and does NOT bump the symbol version. So
// nothing version-driven can save the session — not checkSymbolVersion, not the
// heartbeat watcher. The 0x710 on the subscribe itself is the only signal there
// is, and if it does not invalidate the handle, every later AddSymbolNotification
// repeats the same doomed request forever, with no callback and no Update.
//
// The wiring under test: AddDeviceNotification gets 0x710 → handleStaleDetection
// → AutoReload zeroes the cached handles → the next AddSymbolNotification sees
// Handle==0 and re-resolves via GetHandleByName.
//
// Detection only, no retry: subscribe is not idempotent, so the first caller
// after the restart still legitimately gets the error — the reload is async.
// Self-healing lands on the NEXT call. That two-call shape is the contract, and
// it is what this test asserts.
func TestAddSymbolNotification_SymbolNotFoundInvalidatesTheCachedHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var handleLookups, staleAdds, uploadInfoReads atomic.Int32
	sess, sym := seedStaleSymbol(t, srv, &handleLookups, &staleAdds, &uploadInfoReads)

	ctx := context.Background()
	ch := make(chan *Update, 1)

	_, err := sess.AddSymbolNotification(ctx, "MAIN.a", 0, time.Second, TransModeServerOnChange, ch)
	if err == nil {
		t.Fatal("subscribe against the stale handle succeeded; the stub was supposed to refuse it with 0x710")
	}
	var rc ReturnCode
	if !errors.As(err, &rc) || rc != ReturnCodeDeviceSymbolNoFound {
		t.Fatalf("first subscribe error = %v, want one carrying %v", err, ReturnCodeDeviceSymbolNoFound)
	}
	if got := staleAdds.Load(); got != 1 {
		t.Fatalf("subscribes against the stale handle = %d, want 1", got)
	}

	awaitHandleZeroed(t, sess, sym)

	// And the recovery has to be real: the next subscribe re-resolves and succeeds.
	handle, err := sess.AddSymbolNotification(ctx, "MAIN.a", 0, time.Second, TransModeServerOnChange, ch)
	if err != nil {
		t.Fatalf("subscribe after invalidation: %v", err)
	}
	if handle != staleTestNotifHandle {
		t.Errorf("notification handle = 0x%X, want 0x%X", handle, staleTestNotifHandle)
	}
	if n := handleLookups.Load(); n != 1 {
		t.Errorf("GetHandleByName calls = %d, want 1 (the handle must be re-resolved exactly once)", n)
	}
	if n := staleAdds.Load(); n != 1 {
		t.Errorf("subscribes against the stale handle = %d, want 1 (the second one must carry the fresh handle)", n)
	}
	// No reload storm: N triggers collapse to one reload via the reloadInProgress
	// CAS, and the 3-per-60s cap bounds anything landing after it.
	if n := reloadsStarted(sess); n != 1 {
		t.Errorf("reloads started = %d, want 1 (one reload, not a storm)", n)
	}
}

// TestAddSymbolNotifications_SymbolNotFoundInvalidatesTheCachedHandle is the
// batch half of the same scenario. It is green before the single-symbol fix and
// documents the asymmetry that motivated it: a caller using the batch API
// recovered on its next call while a caller subscribing one symbol at a time was
// stuck forever. Kept alongside so a later refactor cannot level the two paths
// down instead of up.
func TestAddSymbolNotifications_SymbolNotFoundInvalidatesTheCachedHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var handleLookups, staleAdds, uploadInfoReads atomic.Int32
	sess, sym := seedStaleSymbol(t, srv, &handleLookups, &staleAdds, &uploadInfoReads)

	var sumAdds atomic.Int32
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		if sumAdds.Add(1) == 1 {
			return buildSumAddNotifPayload([]sumNotifResponse{{Error: ReturnCodeDeviceSymbolNoFound}})
		}
		return buildSumAddNotifPayload([]sumNotifResponse{{Handle: staleTestNotifHandle}})
	})

	ctx := context.Background()
	ch := make(chan *Update, 1)
	cfg := NotificationConfig{SymbolName: "MAIN.a", CycleTime: time.Second, TransmissionMode: TransModeServerOnChange}

	results, err := sess.AddSymbolNotifications(ctx, []NotificationConfig{cfg}, ch)
	if err != nil {
		t.Fatalf("batch subscribe: %v", err)
	}
	if len(results) != 1 || results[0].Error != ReturnCodeDeviceSymbolNoFound {
		t.Fatalf("batch results = %+v, want one entry carrying %v", results, ReturnCodeDeviceSymbolNoFound)
	}

	awaitHandleZeroed(t, sess, sym)

	results, err = sess.AddSymbolNotifications(ctx, []NotificationConfig{cfg}, ch)
	if err != nil {
		t.Fatalf("batch subscribe after invalidation: %v", err)
	}
	if len(results) != 1 || results[0].Error != ReturnCodeNoErrors || results[0].Handle != staleTestNotifHandle {
		t.Fatalf("batch results after invalidation = %+v, want one committed entry with handle 0x%X", results, staleTestNotifHandle)
	}
	if n := handleLookups.Load(); n != 1 {
		t.Errorf("GetHandleByName calls = %d, want 1", n)
	}
	if n := reloadsStarted(sess); n != 1 {
		t.Errorf("reloads started = %d, want 1 (one reload, not a storm)", n)
	}
}

// TestAddSymbolNotification_SymbolNotFoundIgnoreKeepsTheCachedHandle guards the
// strategy contract, which is the easy thing to break when someone later
// "simplifies" the detection into an unconditional invalidation.
//
// SymbolVersionIgnore means the PLC error surfaces verbatim and the handles are
// left alone (samples get flagged Stale instead) — that is its documented
// meaning, not a bug. So: callback fires, handle unchanged, no reload.
func TestAddSymbolNotification_SymbolNotFoundIgnoreKeepsTheCachedHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	reasons := make(chan Reason, 4)
	var handleLookups, staleAdds, uploadInfoReads atomic.Int32
	sess, sym := seedStaleSymbol(t, srv, &handleLookups, &staleAdds, &uploadInfoReads,
		WithSymbolVersionStrategy(SymbolVersionIgnore),
		WithOnSymbolVersionChanged(func(r Reason) { reasons <- r }))

	ch := make(chan *Update, 1)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, time.Second, TransModeServerOnChange, ch); err == nil {
		t.Fatal("subscribe against the stale handle succeeded; the stub was supposed to refuse it with 0x710")
	}

	// Wait on the callback rather than a sleep: it is the observable proof that
	// detection ran, so what follows is not a race against work not yet done.
	select {
	case got := <-reasons:
		if got != ReasonSymbolNotFound {
			t.Errorf("callback reason = %q, want %q", got, ReasonSymbolNotFound)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("SymbolVersionIgnore: OnSymbolVersionChanged never fired after a 0x710 subscribe")
	}

	sess.cache.lock.Lock()
	h := sym.Handle
	sess.cache.lock.Unlock()
	if h != staleTestStaleHandle {
		t.Errorf("cached handle = 0x%X, want it left at 0x%X: SymbolVersionIgnore must not invalidate", h, staleTestStaleHandle)
	}
	if n := reloadsStarted(sess); n != 0 {
		t.Errorf("reloads started = %d, want 0: SymbolVersionIgnore must not reload", n)
	}
	if n := handleLookups.Load(); n != 0 {
		t.Errorf("GetHandleByName calls = %d, want 0: nothing should be re-resolved under Ignore", n)
	}
}

func TestIsBestEffortDeleteSuccess(t *testing.T) {
	cases := []struct {
		name string
		code ReturnCode
		want bool
	}{
		{"NoErrors", ReturnCodeNoErrors, true},
		{"NotifyHandleInvalid", ReturnCodeDeviceNotifyHandleInvalid, true},
		{"DeviceClientUnknown", ReturnCodeDeviceClientUnknown, true},
		{"DeviceError", ReturnCodeDeviceError, false},
		{"DeviceNotReady", ReturnCodeDeviceNotReady, false},
		{"GlobalTargetNotFound", ReturnCodeGlobalTargetNotFound, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := isBestEffortDeleteSuccess(tc.code); got != tc.want {
				t.Errorf("isBestEffortDeleteSuccess(%v) = %v, want %v", tc.code, got, tc.want)
			}
		})
	}
}

// TestAddSymbolNotifications_StaleItemLogsAtWarnNotError: a per-item code that the
// library is about to recover from on its own belongs at Warn; one nobody can fix
// without a human belongs at Error.
//
// Measured on 192.168.3.118: restarting the TwinCAT runtime made a routine
// resubscribe emit 22 ERROR lines in one second, one per stale handle, for a
// condition that healed a second later — the same log-flood shape as the 1468-line
// episode this branch already fixed elsewhere. The per-item code reaches the caller
// in the results either way, so nothing is lost by demoting it.
//
// Asserts BOTH directions on purpose: a blanket demotion to Warn would satisfy the
// first half and quietly gag the codes an operator does need to see.
func TestAddSymbolNotifications_StaleItemLogsAtWarnNotError(t *testing.T) {
	cases := []struct {
		name      string
		code      ReturnCode
		wantLevel slog.Level
		why       string
	}{
		{
			name:      "stale handle after a runtime restart",
			code:      ReturnCodeDeviceSymbolNoFound, // 0x710, in the stale-detection set
			wantLevel: slog.LevelWarn,
			why:       "the library invalidates the handle and the next call re-resolves it",
		},
		{
			name:      "symbol version invalid",
			code:      ReturnCodeDeviceSymbolVersionInvalid, // 0x711, also self-healing
			wantLevel: slog.LevelWarn,
			why:       "same: detection fires and the cache reloads",
		},
		{
			name:      "service not supported",
			code:      ReturnCodeDeviceServiceNotSupported, // 0x701, not recoverable here
			wantLevel: slog.LevelError,
			why:       "nothing in the library can make this succeed; an operator has to look",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()

			logs := &testLogHandler{}
			var handleLookups, staleAdds, uploadInfoReads atomic.Int32
			sess, _ := seedStaleSymbol(t, srv, &handleLookups, &staleAdds, &uploadInfoReads,
				WithLogger(slog.New(logs)))

			srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
				return buildSumAddNotifPayload([]sumNotifResponse{{Error: tc.code}})
			})

			ch := make(chan *Update, 1)
			cfg := NotificationConfig{SymbolName: "MAIN.a", CycleTime: time.Second, TransmissionMode: TransModeServerOnChange}
			if _, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, ch); err != nil {
				t.Fatalf("batch subscribe: %v", err)
			}

			rec := logs.findByMessage("error adding notification in batch")
			if rec == nil {
				rec = logs.findByMessage("notification batch: item rejected")
			}
			if rec == nil {
				t.Fatalf("no per-item log record for code %v; the code still reaches the caller in the results, "+
					"but the operator-facing signal disappeared entirely", tc.code)
			}
			if rec.Level != tc.wantLevel {
				t.Errorf("per-item log for %v logged at %v, want %v — %s",
					tc.code, rec.Level, tc.wantLevel, tc.why)
			}
		})
	}
}

// For the in-context modes the PLC reads the cycle-time field as the task
// context number; the other modes, and a fallback, carry the cycle time.
var inContextCases = []struct {
	name      string
	mode      TransMode
	ctxMask   uint8
	wantMode  TransMode
	wantCycle uint32
}{
	{name: "cycle2 sends the task context", mode: TransModeServerCycle2, ctxMask: 1, wantMode: TransModeServerCycle2, wantCycle: 1},
	{name: "onchange2 sends the task context", mode: TransModeServerOnChange2, ctxMask: 2, wantMode: TransModeServerOnChange2, wantCycle: 2},
	{name: "cycle2 without context falls back with the cycle time", mode: TransModeServerCycle2, ctxMask: 0, wantMode: TransModeServerCycle, wantCycle: 100000},
	{name: "cycle keeps the cycle time", mode: TransModeServerCycle, ctxMask: 1, wantMode: TransModeServerCycle, wantCycle: 100000},
}

func seedContextSymbol(sess *Session, name string, ctxMask uint8) {
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(name)] = &symbol{
		FullName: name, Name: name, DataType: "INT", Length: 2, Handle: 0xC0DE, ContextMask: ctxMask,
	}
	sess.cache.lock.Unlock()
}

func TestAddSymbolNotification_InContextSendsTaskContext(t *testing.T) {
	for _, tc := range inContextCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			got := make(chan addNotifRequest, 1)
			srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
				got <- req
				return addNotifResponse{Handle: 0x1001, Error: ReturnCodeNoErrors}
			})
			sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			seedContextSymbol(sess, "MAIN.x", tc.ctxMask)

			ch := make(chan *Update, 1)
			if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.x", 0, 10*time.Millisecond, tc.mode, ch); err != nil {
				t.Fatalf("AddSymbolNotification: %v", err)
			}
			req := <-got
			if TransMode(req.TransMode) != tc.wantMode || req.CycleTime != tc.wantCycle {
				t.Errorf("sent mode %v cycle field %d, want %v and %d", TransMode(req.TransMode), req.CycleTime, tc.wantMode, tc.wantCycle)
			}
		})
	}
}

func TestAddSymbolNotifications_InContextSendsTaskContext(t *testing.T) {
	for _, tc := range inContextCases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			got := make(chan []byte, 1)
			srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
				got <- append([]byte(nil), req...)
				return buildSumAddNotifPayload([]sumNotifResponse{{Handle: 0x1001, Error: ReturnCodeNoErrors}})
			})
			sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			seedContextSymbol(sess, "MAIN.x", tc.ctxMask)

			ch := make(chan *Update, 1)
			cfg := NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: tc.mode, CycleTime: 10 * time.Millisecond}
			if _, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, ch); err != nil {
				t.Fatalf("AddSymbolNotifications: %v", err)
			}
			req := <-got
			mode := TransMode(binary.LittleEndian.Uint32(req[12:]))
			cycle := binary.LittleEndian.Uint32(req[20:])
			if mode != tc.wantMode || cycle != tc.wantCycle {
				t.Errorf("sent mode %v cycle field %d, want %v and %d", mode, cycle, tc.wantMode, tc.wantCycle)
			}
		})
	}
}

func seedTasks(sess *Session, c *Client, tasks map[int]plcTask) {
	sess.plcTasks = plcTasks{client: c, tasks: tasks, warned: map[string]bool{}}
}

const (
	warnSlow    = "faster than the PLC's first task"
	warnRepeat  = "most samples repeat the previous value"
	warnIgnored = "ignore the CycleTime"
	warnSubMs   = "maxDelay 0"

	warnFastLongDelay = "sample faster than the first task with a long MaxDelay"
	warnUnbatchedFast = "MaxDelay 0 at fast cycles"
	warnOnChangeLoad  = "on-change subscriptions are checked every first-task cycle"
)

// Each cycle the PLC's tasks cannot honour is warned about once per connection.
func TestSubscribe_WarnsAboutCyclesTheTasksCannotMeet(t *testing.T) {
	slowFirst := map[int]plcTask{1: {name: "RouterTask", cycle: 10 * time.Millisecond}, 2: {name: "SoakTask", cycle: time.Millisecond}}
	fastFirst := map[int]plcTask{1: {name: "SoakTask", cycle: time.Millisecond}, 2: {name: "PlcTask", cycle: 10 * time.Millisecond}}
	subMsFirst := map[int]plcTask{1: {name: "FastTask", cycle: 500 * time.Microsecond}}
	cases := []struct {
		name     string
		tasks    map[int]plcTask
		mode     TransMode
		ctx      uint8
		cycle    time.Duration
		maxDelay time.Duration
		want     string // "" = no warning
	}{
		{name: "maxDelay 0 on a sub-ms first task", tasks: subMsFirst, mode: TransModeServerOnChange, want: warnSubMs},
		{name: "maxDelay 0 at the sub-ms task's cycle", tasks: subMsFirst, mode: TransModeServerCycle, cycle: 500 * time.Microsecond, want: warnSubMs},
		{name: "maxDelay 10ms on a sub-ms first task", tasks: subMsFirst, mode: TransModeServerOnChange, maxDelay: 10 * time.Millisecond},
		{name: "maxDelay 0 at a 1ms cycle on a sub-ms first task", tasks: subMsFirst, mode: TransModeServerCycle, cycle: time.Millisecond},
		{name: "maxDelay 0 on a 1ms first task", tasks: fastFirst, mode: TransModeServerOnChange},
		{name: "cycle faster than the first task", tasks: slowFirst, mode: TransModeServerCycle, cycle: time.Millisecond, want: warnSlow},
		{name: "onchange faster than the first task", tasks: slowFirst, mode: TransModeServerOnChange, cycle: 5 * time.Millisecond, want: warnSlow},
		{name: "cycle equal to the first task", tasks: slowFirst, mode: TransModeServerCycle, cycle: 10 * time.Millisecond},
		{name: "cycle zero means every task cycle", tasks: slowFirst, mode: TransModeServerCycle},
		{name: "cycle faster than the writing task repeats", tasks: fastFirst, mode: TransModeServerCycle, ctx: 1, cycle: time.Millisecond, want: warnRepeat},
		{name: "onchange faster than the writing task sends no repeats", tasks: fastFirst, mode: TransModeServerOnChange, ctx: 1, cycle: time.Millisecond},
		{name: "cycle matching the writing task", tasks: fastFirst, mode: TransModeServerCycle, ctx: 1, cycle: 10 * time.Millisecond},
		{name: "in-context longer than the owning task is ignored", tasks: slowFirst, mode: TransModeServerCycle2, ctx: 1, cycle: 100 * time.Millisecond, want: warnIgnored},
		{name: "in-context at the owning task's cycle", tasks: slowFirst, mode: TransModeServerCycle2, ctx: 1, cycle: time.Millisecond},
		{name: "no task table, as on TwinCAT 2", tasks: map[int]plcTask{}, mode: TransModeServerCycle, cycle: time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
				return addNotifResponse{Handle: 0x1001, Error: ReturnCodeNoErrors}
			})
			sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			var buf bytes.Buffer
			sess.logger = slog.New(slog.NewTextHandler(&buf, nil))
			seedTasks(sess, c, tc.tasks)

			ch := make(chan *Update, 4)
			for _, name := range []string{"MAIN.x", "MAIN.y"} {
				seedContextSymbol(sess, name, tc.ctx)
				if _, err := sess.AddSymbolNotification(context.Background(), name, tc.maxDelay, tc.cycle, tc.mode, ch); err != nil {
					t.Fatalf("AddSymbolNotification: %v", err)
				}
			}
			log := buf.String()
			for _, w := range []string{warnSlow, warnRepeat, warnIgnored, warnSubMs} {
				want := 0
				if w == tc.want {
					want = 1
				}
				if got := strings.Count(log, w); got != want {
					t.Errorf("%q logged %d times, want %d; log: %s", w, got, want, log)
				}
			}
		})
	}
}

// A batch warns once and counts the subscriptions that ask for too much.
func TestAddSymbolNotifications_WarnsOnceForTheBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		items := make([]sumNotifResponse, len(req)/40)
		for i := range items {
			items[i] = sumNotifResponse{Handle: uint32(0x2000 + i), Error: ReturnCodeNoErrors}
		}
		return buildSumAddNotifPayload(items)
	})
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	var buf bytes.Buffer
	sess.logger = slog.New(slog.NewTextHandler(&buf, nil))
	seedTasks(sess, c, map[int]plcTask{1: {name: "PlcTask", cycle: 10 * time.Millisecond}})
	cfgs := make([]NotificationConfig, 0, 3)
	for i, cycle := range []time.Duration{time.Millisecond, 2 * time.Millisecond, 100 * time.Millisecond} {
		name := fmt.Sprintf("MAIN.v%d", i)
		seedContextSymbol(sess, name, 0)
		cfgs = append(cfgs, NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerCycle, CycleTime: cycle})
	}
	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 4)); err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	log := buf.String()
	if strings.Count(log, "faster than the PLC's first task") != 1 || !strings.Contains(log, "affectedSubscriptions=2") || !strings.Contains(log, "requested=1ms") {
		t.Errorf("want one warning for 2 subscriptions, fastest 1ms; log: %s", log)
	}
}

// A large batch goes to the PLC in chunks, each committed before the next, so
// the first handles stream while the rest are still being registered.
func TestAddSymbolNotifications_SubscribesInChunks(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var mu sync.Mutex
	var sizes []int
	next := uint32(0x4000)
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		mu.Lock()
		defer mu.Unlock()
		items := make([]sumNotifResponse, len(req)/40)
		sizes = append(sizes, len(items))
		for i := range items {
			next++
			items[i] = sumNotifResponse{Handle: next, Error: ReturnCodeNoErrors}
		}
		return buildSumAddNotifPayload(items)
	})
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	cfgs := make([]NotificationConfig, 250)
	for i := range cfgs {
		name := fmt.Sprintf("MAIN.v%d", i)
		seedContextSymbol(sess, name, 0)
		cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}
	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	bound := 0
	for _, r := range results {
		if r.Skipped == nil && r.Error == ReturnCodeNoErrors && r.Handle != 0 {
			bound++
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if fmt.Sprint(sizes) != "[100 100 50]" || bound != 250 || len(results) != 250 {
		t.Errorf("requests %v, bound %d of %d results; want [100 100 50] and 250", sizes, bound, len(results))
	}
}

func TestNextSubscribeChunk(t *testing.T) {
	cases := []struct {
		size int
		took time.Duration
		want int
	}{
		{size: 100, took: time.Second, want: 100},
		{size: 100, took: 3 * time.Second, want: 50},
		{size: 50, took: 3 * time.Second, want: 25},
		{size: 25, took: 3 * time.Second, want: 25},
	}
	for _, tc := range cases {
		if got := nextSubscribeChunk(tc.size, tc.took); got != tc.want {
			t.Errorf("nextSubscribeChunk(%d, %v) = %d, want %d", tc.size, tc.took, got, tc.want)
		}
	}
}

// A PLC that answers a delete with 0x715 no longer knows this client, so every
// other handle of it is gone as well: deleting them one by one only costs time.
func TestBestEffortDeleteNotifications_ClientUnknownEndsTheFallback(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var deletes atomic.Int32
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeDeviceClientUnknown
	})
	logs := &testLogHandler{}
	sess, c := newWiredTestSession(t, srv)
	sess.logger = slog.New(logs)
	c.logger = slog.New(logs)
	if !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum delete into the unsupported state")
	}

	handles := make([]uint32, 40)
	for i := range handles {
		handles[i] = uint32(i + 1)
	}
	if got := sess.bestEffortDeleteNotifications(context.Background(), handles); got != len(handles) {
		t.Errorf("released %d of %d handles, want all: 0x715 means none of them exists any more", got, len(handles))
	}
	if n := deletes.Load(); n > fallbackWindow {
		t.Errorf("sent %d deletes after the PLC said it no longer knows this client, want at most the %d already in flight", n, fallbackWindow)
	}
	if w := len(logs.recordsByLevel(slog.LevelWarn)); w != 0 {
		t.Errorf("%d warnings for handles the PLC had already dropped, want 0", w)
	}
}

// A release that cannot reach the PLC must not forget the handles: the PLC keeps
// serving them, so the next release (a reconnect, a recovery, Close) tries again.
func TestReleaseNotificationHandles_KeepsWhatTheTransportNeverDelivered(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.dropConnAlways(CommandIDDeleteDeviceNotification)
	sess, c := newWiredTestSession(t, srv)
	if !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum delete into the unsupported state")
	}
	sess.notifications.lock.Lock()
	for _, h := range []uint32{0x11, 0x12, 0x13} {
		sess.notifications.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: "MAIN.n"}}
	}
	sess.notifications.lock.Unlock()

	if deleted := sess.releaseNotificationHandles(context.Background(), sess.takeNotificationHandles(true), "test").gone(); deleted != 0 {
		t.Fatalf("deleted %d over a dead transport", deleted)
	}
	got := sess.takeNotificationHandles(false)
	slices.Sort(got)
	if want := []uint32{0x11, 0x12, 0x13}; !slices.Equal(got, want) {
		t.Errorf("handles handed out for the next release = %x, want %x", got, want)
	}
	if again := sess.takeNotificationHandles(false); len(again) != 0 {
		t.Errorf("handles handed out twice: %x", again)
	}
}

// A chunk the PLC did not answer in time is retried in smaller chunks instead of
// failing the whole subscribe: a slow PLC manages less per request.
func TestAddSymbolNotifications_TimedOutChunkIsRetriedSmaller(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var sizes []int
	var mu sync.Mutex
	var nextHandle atomic.Uint32
	nextHandle.Store(0x5000)
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 40
		mu.Lock()
		sizes = append(sizes, n)
		mu.Unlock()
		if n > subscribeChunk/2 {
			time.Sleep(400 * time.Millisecond) // too many for this PLC: past the timeout
		}
		items := make([]sumNotifResponse, n)
		for i := range items {
			items[i] = sumNotifResponse{Handle: nextHandle.Add(1)}
		}
		return buildSumAddNotifPayload(items)
	})
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.requestTimeout = 300 * time.Millisecond
	cfgs := make([]NotificationConfig, subscribeChunk)
	for i := range cfgs {
		name := fmt.Sprintf("MAIN.slow%d", i)
		preSeedTypedSymbol(sess, name, 0x6000+uint32(i))
		cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}

	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 1))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v (chunk sizes sent: %v)", err, sizes)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Fatalf("results[%d]: Skipped=%v Error=0x%X", i, r.Skipped, uint32(r.Error))
		}
	}
	t.Logf("chunk sizes sent: %v", sizes)
}

// Only a chunk the PLC left unanswered, with nothing committed, is worth resending.
func TestChunkTimedOut(t *testing.T) {
	timeout := fmt.Errorf("sum command failed: %w", context.DeadlineExceeded)
	lost := SumNotificationResult{Skipped: fmt.Errorf("%w: %w", ErrNotificationTransportFailure, timeout)}
	done, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  error
		res  []SumNotificationResult
		want bool
	}{
		{name: "nothing committed", ctx: context.Background(), err: timeout, res: []SumNotificationResult{lost, lost}, want: true},
		{name: "refused before sending", ctx: context.Background(), err: timeout, want: true},
		{name: "some committed", ctx: context.Background(), err: timeout, res: []SumNotificationResult{{Handle: 1}, lost}},
		{name: "the PLC answered", ctx: context.Background(), err: ReturnCodeDeviceBusy, res: []SumNotificationResult{lost}},
		{name: "the caller gave up", ctx: done, err: timeout, res: []SumNotificationResult{lost}},
		{name: "transport closed", ctx: context.Background(), err: ErrTransportClosed, res: []SumNotificationResult{lost}},
	} {
		if got := chunkTimedOut(tc.ctx, tc.err, tc.res); got != tc.want {
			t.Errorf("%s: chunkTimedOut = %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A PLC that answers no lookup at all must cost a subscribe a few timeouts, not
// one per tag: the per-name fallback is for PLCs without batches, not hung ones.
func TestAddSymbolNotifications_UnansweredLookupsEndTheBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSumupReadWrite), time.Hour)
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), time.Hour)
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.requestTimeout = 100 * time.Millisecond
	cfgs := make([]NotificationConfig, 20)
	for i := range cfgs {
		cfgs[i] = NotificationConfig{SymbolName: fmt.Sprintf("MAIN.gone%d", i), TransmissionMode: TransModeServerOnChange}
	}

	start := time.Now()
	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 1))
	took := time.Since(start)
	if err == nil {
		t.Error("a subscribe against a PLC that answers nothing reported success")
	}
	for i, r := range results {
		if r.Skipped == nil {
			t.Errorf("results[%d] not skipped", i)
		}
	}
	if took > 1500*time.Millisecond {
		t.Errorf("took %v against an unanswering PLC, want a few timeouts, not one per tag", took.Round(time.Millisecond))
	}
}

// A short last chunk that times out is halved from its own length: resending it
// at the same size would cost another timeout for nothing.
func TestAddSymbolNotifications_ShortChunkIsHalvedFromItsLength(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var sizes []int
	var mu sync.Mutex
	var nextHandle atomic.Uint32
	nextHandle.Store(0x7000)
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 40
		mu.Lock()
		sizes = append(sizes, n)
		first := len(sizes) == 1
		mu.Unlock()
		if !first && n > subscribeChunkMin {
			time.Sleep(400 * time.Millisecond) // past the timeout
		}
		items := make([]sumNotifResponse, n)
		for i := range items {
			items[i] = sumNotifResponse{Handle: nextHandle.Add(1)}
		}
		return buildSumAddNotifPayload(items)
	})
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.requestTimeout = 300 * time.Millisecond
	cfgs := make([]NotificationConfig, subscribeChunk+2*subscribeChunkMin)
	for i := range cfgs {
		name := fmt.Sprintf("MAIN.short%d", i)
		preSeedTypedSymbol(sess, name, 0x8000+uint32(i))
		cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}

	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 1)); err != nil {
		t.Fatalf("AddSymbolNotifications: %v (sizes %v)", err, sizes)
	}
	want := []int{subscribeChunk, 2 * subscribeChunkMin, subscribeChunkMin, subscribeChunkMin}
	if !slices.Equal(sizes, want) {
		t.Errorf("chunk sizes sent = %v, want %v", sizes, want)
	}
}

// A config the PLC refuses during a re-subscribe stays on file for the next
// attempt; dropping it left "want" above "have" with nothing ever retrying it.
func TestResubscribe_PLCRefusalStaysOnFile(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		return buildSumAddNotifPayload([]sumNotifResponse{
			{Error: ReturnCodeDeviceInvalidOffset}, // stale handle after a restart
			{Handle: 0x7001},
		})
	})
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	preSeedTypedSymbol(sess, "MAIN.refused", 0x8001)
	preSeedTypedSymbol(sess, "MAIN.ok", 0x8002)
	sess.notifications.lock.Lock()
	sess.notifications.addPending(pendingNotification{Config: NotificationConfig{SymbolName: "MAIN.refused", TransmissionMode: TransModeServerOnChange}})
	sess.notifications.addPending(pendingNotification{Config: NotificationConfig{SymbolName: "MAIN.ok", TransmissionMode: TransModeServerOnChange}})
	sess.notifications.notificationChannel = make(chan *Update, 4)
	sess.notifications.lock.Unlock()

	_ = sess.resubscribeNotifications()

	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	if !sess.notifications.hasConfig("MAIN.refused") {
		t.Error("the config the PLC refused is no longer on file; no later attempt can restore it")
	}
}

// Subscribing many symbols without a task context warns once per session with
// a count; each symbol, and every later batch, is logged at Debug.
func TestAddSymbolNotifications_InContextFallbackWarnsOncePerSession(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 24
		resp := make([]sumNotifResponse, n)
		for i := range resp {
			resp[i] = sumNotifResponse{Handle: 0x1001 + uint32(i), Error: ReturnCodeNoErrors}
		}
		return buildSumAddNotifPayload(resp)
	})
	logs := &testLogHandler{}
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), WithLogger(slog.New(logs)))
	ch := make(chan *Update, 8)
	for _, batch := range [][]string{{"MAIN.a", "MAIN.b"}, {"MAIN.c", "MAIN.d"}} {
		cfgs := make([]NotificationConfig, len(batch))
		for i, name := range batch {
			seedContextSymbol(sess, name, 0)
			cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerCycle2, CycleTime: 10 * time.Millisecond}
		}
		if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch); err != nil {
			t.Fatalf("AddSymbolNotifications %v: %v", batch, err)
		}
	}

	var warns []logRecord
	for _, r := range logs.root().records {
		if strings.Contains(r.Message, "in-context mode not possible") && r.Level >= slog.LevelWarn {
			warns = append(warns, r)
		}
	}
	if len(warns) != 1 || warns[0].Attrs["symbols"] != "2" {
		t.Errorf("InContext warnings %+v, want one with symbols=2", warns)
	}
}

// A global whose CycleTime matches no task stays in the plain mode, and the
// warning names the task cycles that would have worked.
func TestAddSymbolNotifications_InContextFallbackNamesTaskCycles(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		resp := make([]sumNotifResponse, len(req)/24)
		for i := range resp {
			resp[i] = sumNotifResponse{Handle: 0x1001 + uint32(i), Error: ReturnCodeNoErrors}
		}
		return buildSumAddNotifPayload(resp)
	})
	logs := &testLogHandler{}
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), WithLogger(slog.New(logs)))
	seedTasks(sess, c, map[int]plcTask{
		1: {exists: true, name: "Fast", cycle: time.Millisecond},
		2: {exists: true, name: "PlcTask", cycle: 10 * time.Millisecond},
		3: {exists: false},
	})
	seedContextSymbol(sess, "GVL.a", 0)
	cfgs := []NotificationConfig{{SymbolName: "GVL.a", TransmissionMode: TransModeServerOnChange2, CycleTime: 5 * time.Millisecond}}
	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 1)); err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}

	for _, r := range logs.root().records {
		if strings.Contains(r.Message, "in-context mode not possible") && r.Level >= slog.LevelWarn {
			if got := r.Attrs["taskCycles"]; got != "[1ms 10ms]" {
				t.Errorf("taskCycles = %q, want [1ms 10ms]", got)
			}
			return
		}
	}
	t.Error("no warning that the in-context mode fell back")
}

// The largest symbols of a batch are registered first: a TwinCAT 2 PLC that
// gets its first large notification while hundreds of small ones already
// stream drops every notification of the connection. Results keep the
// caller's order.
func TestAddSymbolNotifications_LargestFirst(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.b", "MAIN.big", "MAIN.c"}
	f := newFakeCounterPLC(t, srv, names...)
	_ = f
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	for _, n := range names {
		f.seedAt(sess, n, "DINT", 4)
	}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.big")].Length = 18150
	sess.cache.lock.Unlock()
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: 100 * time.Millisecond}
	}

	var lengths []uint32
	srv.onWriteReadCode(GroupSumupAddDeviceNotification, func(req []byte) (ReturnCode, []byte) {
		resp := make([]sumNotifResponse, len(req)/40)
		for i := range resp {
			lengths = append(lengths, binary.LittleEndian.Uint32(req[i*40+8:]))
			resp[i] = sumNotifResponse{Handle: 0x7000 + uint32(i), Error: ReturnCodeNoErrors}
		}
		return ReturnCodeNoErrors, buildSumAddNotifPayload(resp)
	})

	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if len(lengths) != 4 || lengths[0] != 18150 {
		t.Fatalf("sent lengths %v, want the 18150-byte symbol first", lengths)
	}
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	for i, r := range res {
		e, ok := sess.notifications.activeNotifications[r.Handle]
		if r.Skipped != nil || !ok || e.Sym.FullName != names[i] {
			t.Errorf("result %d = %+v, want the handle of %s", i, r, names[i])
		}
	}
}

// Combinations that overloaded TwinCAT 3 PLCs in tests are warned about once per
// connection at subscribe, with the projected rate; ordinary settings are not.
func TestCheckNotificationCycles_WarnsAboutOverloadingCombinations(t *testing.T) {
	ms := time.Millisecond
	fast := map[int]plcTask{1: {exists: true, name: "SoakTask", cycle: ms}}
	many := func(n int, r notifRequest) []notifRequest {
		out := make([]notifRequest, n)
		for i := range out {
			out[i] = r
			out[i].name = fmt.Sprintf("MAIN.v%d", i)
		}
		return out
	}
	cases := []struct {
		name string
		reqs []notifRequest
		want string // "" = none of the three
	}{
		{name: "CycleTime 0 with a long MaxDelay", reqs: many(60, notifRequest{mode: TransModeServerCycle, maxDelay: 100 * ms}), want: warnFastLongDelay},
		{name: "few CycleTime 0 with a long MaxDelay", reqs: many(20, notifRequest{mode: TransModeServerCycle, maxDelay: 100 * ms})},
		{name: "MaxDelay 0 at 10 ms", reqs: many(150, notifRequest{mode: TransModeServerCycle, cycle: 10 * ms}), want: warnUnbatchedFast},
		{name: "MaxDelay 0 at 100 ms", reqs: many(150, notifRequest{mode: TransModeServerCycle, cycle: 100 * ms})},
		{name: "many on-change on a 1 ms first task", reqs: many(250, notifRequest{mode: TransModeServerOnChange, cycle: 100 * ms, maxDelay: 100 * ms}), want: warnOnChangeLoad},
		{name: "default benthos settings", reqs: many(150, notifRequest{mode: TransModeServerCycle, cycle: 100 * ms, maxDelay: 100 * ms})},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			var buf bytes.Buffer
			sess.logger = slog.New(slog.NewTextHandler(&buf, nil))
			seedTasks(sess, c, fast)
			sess.checkNotificationCycles(context.Background(), tc.reqs)
			sess.checkNotificationCycles(context.Background(), tc.reqs) // once per connection
			log := buf.String()
			for _, w := range []string{warnFastLongDelay, warnUnbatchedFast, warnOnChangeLoad} {
				want := 0
				if w == tc.want {
					want = 1
				}
				if got := strings.Count(log, w); got != want {
					t.Errorf("%q logged %d times, want %d; log: %s", w, got, want, log)
				}
			}
		})
	}
}
