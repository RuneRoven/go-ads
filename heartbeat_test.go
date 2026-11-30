package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// heartbeat_test.go: noticing dead subscriptions without asking the PLC. TC3 CONFIG -> RUN keeps
// TCP and symbol version, so a cyclic beat subscription's silence is the conclusive signal.

// TestHeartbeat_ResubscribesWhenBeatsStop is the requirement: data must come back
// once the PLC serves again, with nobody rebuilding the session.
func TestHeartbeat_ResubscribesWhenBeatsStop(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x700)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(150*time.Millisecond, 3))
	c.SetNotificationHandler(sess.handleNotification)
	// The stub speaks individual Add/Delete, not the sum groups.
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) || !c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.beat", 0xF300)

	ch := make(chan *Update, 16)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.beat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	afterSetup := adds.Load()
	if afterSetup < 2 {
		t.Fatalf("Add calls = %d; expected the caller's subscription plus a cyclic heartbeat", afterSetup)
	}
	hb := sess.notifications.heartbeatHandle.Load()
	if hb == 0 {
		t.Fatal("no heartbeat handle established")
	}

	// While the PLC beats, nothing may be re-subscribed: churning subscriptions
	// costs handle-table slots and loses samples across the gap.
	for i := 0; i < 6; i++ {
		if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1})); err != nil {
			t.Fatalf("drivePacket: %v", err)
		}
		time.Sleep(60 * time.Millisecond)
	}
	if got := adds.Load(); got != afterSetup {
		t.Fatalf("re-subscribed while beats were arriving (%d -> %d)", afterSetup, got)
	}

	// Now the beats stop, as they did on hardware after CONFIG -> RUN.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if adds.Load() > afterSetup {
			t.Logf("re-subscribed after the beats stopped (%d -> %d Add calls)", afterSetup, adds.Load())
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("beats stopped and nothing re-subscribed within 4s; a notification-only session would stay silent forever")
}

// TestHeartbeat_NotDeliveredToTheCaller: the heartbeat is the library's own
// business. A consumer must not see samples for something it never subscribed to.
func TestHeartbeat_NotDeliveredToTheCaller(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0x800)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	var deletedMu sync.Mutex
	var deleted []uint32
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		deletedMu.Lock()
		deleted = append(deleted, h)
		deletedMu.Unlock()
		return ReturnCodeNoErrors
	})

	// A cycle long enough that the watcher cannot fire during the test.
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(5*time.Second, 3))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.quiet", 0xF400)
	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.quiet", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	hb := sess.notifications.heartbeatHandle.Load()
	if hb == 0 {
		t.Fatal("no heartbeat handle")
	}

	// The beat must be RECORDED (else the watchdog fires spuriously and churns every
	// subscription) and the reaper must not delete our own handle as a leaked one.
	before := sess.notifications.heartbeatBeats.Load()
	if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1})); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}
	select {
	case u := <-ch:
		t.Errorf("heartbeat sample delivered to the caller: %+v", u)
	case <-time.After(300 * time.Millisecond):
	}
	if got := sess.notifications.heartbeatBeats.Load(); got <= before {
		t.Errorf("beat not recorded: beats %d -> %d; the watchdog would conclude the beats had stopped", before, got)
	}
	// The reaper must delete a stray handle and spare the heartbeat. The first half matters:
	// dispatchSample consumes the heartbeat before the reaper, so the second alone passes vacuously.
	const strayHandle = uint32(0xBADBEEF)
	sess.notifications.lastSubscribeNs.Store(0) // no subscribe race to hide behind
	if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(strayHandle, 0, []byte{2})); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for {
		deletedMu.Lock()
		sawStray := slices.Contains(deleted, strayHandle)
		killedOwnHeartbeat := slices.Contains(deleted, hb)
		deletedMu.Unlock()
		if killedOwnHeartbeat {
			t.Fatal("the orphan reaper deleted our own heartbeat handle")
		}
		if sawStray {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the reaper never deleted a handle belonging to nobody (%d), so this test cannot tell whether it runs at all", strayHandle)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestHeartbeat_OptOut: the heartbeat costs a handle in the PLC's table and a
// cyclic sample per interval, so it has to be refusable.
func TestHeartbeat_OptOut(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x900)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.nohb", 0xF500)
	ch := make(chan *Update, 4)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.nohb", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	if got := adds.Load(); got != 1 {
		t.Errorf("Add calls = %d with the heartbeat disabled, want 1 (the caller's subscription only)", got)
	}
	if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 {
		t.Errorf("heartbeat handle %d established although disabled", hb)
	}
}

// TestHeartbeat_CarriesSymbolVersionChange: the beat's payload IS the symbol
// version, so an online change shows up without any extra request.
func TestHeartbeat_CarriesSymbolVersionChange(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0xA00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	// The reload cap defaults to 0 in this helper, which degrades AutoReload to
	// Ignore — set it so the strategy can actually run.
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(5*time.Second, 3),
		WithMaxSymbolVersionReloadAttempts(5),
		WithSymbolVersionReloadWindow(time.Minute))
	c.SetNotificationHandler(sess.handleNotification)
	readyConnTable(sess)
	preSeedTypedSymbol(sess, "MAIN.ver", 0xF600)
	ch := make(chan *Update, 4)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.ver", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	sess.cache.lock.Lock()
	sess.cache.symbolVersion = 7
	sess.cache.lock.Unlock()

	before := sess.epoch()
	hb := sess.notifications.heartbeatHandle.Load()
	if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{8})); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if sess.epoch() != before {
			return // stale detection fired, which is the existing reload path
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Error("a heartbeat carrying a different symbol version did not trigger stale-cache handling")
}

// TestHeartbeat_ReEstablishedAfterReconnect: a reconnect must leave a live heartbeat. The sweep
// skips heartbeatHandle, and a stale one makes establishHeartbeat a no-op. Also asserted: the
// pre-drop registration is deleted, and the stale handle number is no longer swallowed as a beat.
func TestHeartbeat_ReEstablishedAfterReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var nextHandle atomic.Uint32
	nextHandle.Store(0x900)
	var mu sync.Mutex
	var heartbeatAdds []uint32 // handles issued for a cyclic add on the version group
	var deleted []uint32

	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		h := nextHandle.Add(1)
		if Group(req.Group) == GroupSymbolVersion && req.TransMode == uint32(TransModeServerCycle) {
			mu.Lock()
			heartbeatAdds = append(heartbeatAdds, h)
			mu.Unlock()
		}
		return addNotifResponse{Handle: h}
	})
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		mu.Lock()
		deleted = append(deleted, h)
		mu.Unlock()
		return ReturnCodeNoErrors
	})
	// The resubscribe goes through the batch path, which tries the sum command first.
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		return buildSumAddNotifPayload([]sumNotifResponse{{Error: ReturnCodeNoErrors, Handle: nextHandle.Add(1)}})
	})
	// Releases go through the sum group too, so record them there or the leak
	// assertion below can never be satisfied by any implementation.
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		codes := make([]ReturnCode, len(req)/4)
		mu.Lock()
		for i := range codes {
			deleted = append(deleted, binary.LittleEndian.Uint32(req[i*4:]))
			codes[i] = ReturnCodeNoErrors
		}
		mu.Unlock()
		return buildSumDeleteNotifPayload(codes)
	})
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	// A reconnect drops cached handles, so the symbol is looked up again.
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		return buildHandlePayload(0xF300)
	})

	sess := newDialableTestSession(t, srv.host, srv.port, 5)
	// Long enough that the watchdog never fires during the test: this is about the
	// reconnect path re-establishing the beat, not about detection.
	sess.heartbeatInterval = 30 * time.Second
	sess.lifecycle.state.set(SessionStateDisconnected)

	// First reconnect just gives us a live Client, so everything below is built by
	// product code rather than by hand.
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("initial reconnect: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	preSeedTypedSymbol(sess, "MAIN.beat", 0xF300)
	ch := make(chan *Update, 16)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.beat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	oldHB := sess.notifications.heartbeatHandle.Load()
	if oldHB == 0 {
		t.Fatal("no heartbeat established by the first subscribe")
	}

	// Now the drop and the reconnect that has to restore everything.
	sess.lifecycle.state.set(SessionStateDisconnected)
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("reconnect: %v", err)
	}

	newHB := sess.notifications.heartbeatHandle.Load()
	if newHB == 0 {
		t.Fatal("no heartbeat handle after the reconnect: the session cannot notice its subscriptions dying")
	}
	if newHB == oldHB {
		t.Errorf("heartbeat handle is still the pre-drop %d after a reconnect: establishHeartbeat short-circuits on the stale "+
			"handle, so no beat was registered on the new connection and the stale number stays armed in consumeHeartbeat", oldHB)
	}
	mu.Lock()
	hbAdds := append([]uint32(nil), heartbeatAdds...)
	dels := append([]uint32(nil), deleted...)
	mu.Unlock()
	if len(hbAdds) < 2 {
		t.Errorf("cyclic adds on the version group = %d, want 2 (one per connection): the PLC was never asked to beat again", len(hbAdds))
	}
	if !slices.Contains(dels, oldHB) {
		t.Errorf("pre-drop heartbeat handle %d was never released (deleted=%v): it is not in activeNotifications, so the "+
			"reconnect sweep does not snapshot it and one handle leaks per reconnect", oldHB, dels)
	}
}

// TestDeleteNotification_AlreadyGoneStillCleansUpBookkeeping: 0x714 NotifyHandleInvalid and
// 0x715 DeviceClientUnknown mean the registration is gone; the entry and config must go too,
// else a reconnect re-subscribes a deleted symbol. The batch path already treats them as success.
func TestDeleteNotification_AlreadyGoneStillCleansUpBookkeeping(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0xB00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	// The PLC no longer knows this registration.
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		return ReturnCodeDeviceNotifyHandleInvalid
	})

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.gone", 0xF600)
	ch := make(chan *Update, 4)
	handle, err := sess.AddSymbolNotification(context.Background(), "MAIN.gone", 0, 0,
		TransModeServerOnChange, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	// The error is still reported — the caller asked for a delete and it did not
	// happen the way they asked — but the state must not be stranded.
	_ = sess.DeleteDeviceNotification(context.Background(), handle)

	sess.notifications.lock.Lock()
	_, stillActive := sess.notifications.activeNotifications[handle]
	stillConfigured := sess.subsRequested.Load() > 0
	sess.notifications.lock.Unlock()

	if stillActive {
		t.Errorf("handle %d still in activeNotifications after the PLC reported it already gone: "+
			"every retry gets the same code, so the caller can never remove it", handle)
	}
	if stillConfigured {
		t.Error("config for MAIN.gone still on file after a delete the PLC confirmed as already gone: " +
			"the next reconnect re-subscribes a symbol the caller deleted")
	}
}

// TestDeleteNotification_ForeignHandleKeepsTheSubscriptionChannel: deleting an unowned handle must
// not clear notificationChannel (it is empty after a sweep), or resubscribeNotifications returns
// early on a nil channel and every subscription is silently dropped.
func TestDeleteNotification_ForeignHandleKeepsTheSubscriptionChannel(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)

	// The state a sweep leaves: nothing bound yet, but the caller's intent and
	// channel are on file for the re-subscribe that follows.
	ch := make(chan *Update, 4)
	seedLiveNotification(sess, "MAIN.keepme", 0x77, ch)

	if err := sess.DeleteDeviceNotification(context.Background(), 0xDEAD); err != nil {
		t.Fatalf("delete of a foreign handle: %v", err)
	}

	sess.notifications.lock.Lock()
	channel := sess.notifications.notificationChannel
	configs := sess.subsRequested.Load()
	sess.notifications.lock.Unlock()
	if channel == nil {
		t.Errorf("notificationChannel was cleared by deleting a handle this session never owned, with %d config(s) still on file: "+
			"resubscribeNotifications returns early on a nil channel while the reconnect reports success", configs)
	}
}

// TestHeartbeat_SymbolVersionChangeDetectedOnce: a symbol version change in the beat must fire
// handleStaleDetection once, not every beat. consumeHeartbeat must write the new version back,
// else SymbolVersionIgnore re-fires it each interval.
func TestHeartbeat_SymbolVersionChangeDetectedOnce(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0xC00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	var detections atomic.Int32
	// A long cycle so the watchdog cannot interfere; the beats here are driven by
	// hand.
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(5*time.Second, 3),
		WithSymbolVersionStrategy(SymbolVersionIgnore),
		WithOnSymbolVersionChanged(func(Reason) { detections.Add(1) }),
	)
	c.SetNotificationHandler(sess.handleNotification)
	sess.cache.lock.Lock()
	sess.cache.symbolVersion = 4
	sess.cache.lock.Unlock()

	preSeedTypedSymbol(sess, "MAIN.ver", 0xF700)
	ch := make(chan *Update, 16)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.ver", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	hb := sess.notifications.heartbeatHandle.Load()
	if hb == 0 {
		t.Fatal("no heartbeat handle")
	}

	// Five beats all reporting the same NEW version: one change, one detection.
	for i := 0; i < 5; i++ {
		if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{9})); err != nil {
			t.Fatalf("drivePacket: %v", err)
		}
	}
	time.Sleep(300 * time.Millisecond) // the callback is dispatched on its own goroutine

	if got := detections.Load(); got != 1 {
		t.Errorf("symbol-version change detected %d times across 5 beats reporting the same version, want 1: "+
			"the cached version is never advanced, so every subsequent beat re-detects the same change", got)
	}
	sess.cache.lock.Lock()
	cached := sess.cache.symbolVersion
	sess.cache.lock.Unlock()
	if cached != 9 {
		t.Errorf("cache.symbolVersion = %d after the beat reported 9: the detection never records what it saw", cached)
	}
}

// TestHeartbeat_DoesNotSpinWhenTheTransportIsGone: a dead transport is the reconnect path's
// problem. Asserts no silence warning or retry while it is closed, and watcher exit once the
// session is closed (else it spins at the heartbeat interval forever).
func TestHeartbeat_DoesNotSpinWhenTheTransportIsGone(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0xE00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	logs := &testLogHandler{}
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(50*time.Millisecond, 2),
		WithLogger(slog.New(logs)))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.spin", 0xF900)
	ch := make(chan *Update, 4)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.spin", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	// The transport dies without the session being closed — the state the reconnect
	// path exists to resolve.
	_ = c.Close()

	// ~30 ticks at 50ms. One complaint is fine; one per tick is the bug.
	time.Sleep(1500 * time.Millisecond)
	// Zero, not "a few": a bounded count would pass on backoff alone and leave the
	// transport check untested.
	if got := logs.countByMessage("no notification heartbeat within the allowed window"); got != 0 {
		t.Errorf("watcher complained %d time(s) in ~30 ticks against a closed transport: it is retrying a resubscribe that cannot "+
			"work, and would keep doing so for the life of the process", got)
	}

	// And it must stop for good once the session is closed.
	sess.markClosed()
	time.Sleep(300 * time.Millisecond)
	before := logs.countByMessage("no notification heartbeat within the allowed window")
	time.Sleep(500 * time.Millisecond)
	if after := logs.countByMessage("no notification heartbeat within the allowed window"); after != before {
		t.Errorf("watcher logged %d more time(s) after the session was closed: the goroutine outlives its session", after-before)
	}
}

// TestRuntimeState_RefusesSymbolWorkOutsideRun: when the system service says the runtime is not
// in RUN, symbol and subscription calls must refuse and say why. TC3 in CONFIG answers AMS
// ErrorCode 6 on port 851 while port 10000 reports ADSState=15.
func TestRuntimeState_RefusesSymbolWorkOutsideRun(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0x1234)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	var lookups atomic.Int32
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte {
		return buildHandlePayload(uint32(0xFD00 + lookups.Add(1)))
	})

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.cfg", 0xFC00)
	preSeedTypedSymbol(sess, "MAIN.cfg2", 0xFC01)
	preSeedTypedSymbol(sess, "MAIN.cfg3", 0xFC02)
	ch := make(chan *Update, 4)

	// No reading yet: the gate must permit, or every device that does not serve the
	// system service port would stop working.
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.cfg", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("subscribe refused with no runtime-state reading: %v", err)
	}

	// Now the system service reports CONFIG.
	sess.recordRuntimeState(ADSStateConfig)
	_, err := sess.AddSymbolNotification(context.Background(), "MAIN.cfg2", 0, 0,
		TransModeServerOnChange, ch)
	if err == nil {
		t.Error("subscribe succeeded although the runtime is in CONFIG: the runtime port does not exist in that state, so this " +
			"can only fail later and obscurely")
	}
	if !errors.Is(err, ErrRuntimeNotRunning) {
		t.Errorf("error = %v, want one wrapping ErrRuntimeNotRunning so callers can branch on it", err)
	}
	if err != nil && !strings.Contains(err.Error(), "15") {
		t.Errorf("error %q does not name the state; the operator needs to know it is CONFIG, not just that something failed", err)
	}
	if lerr := sess.LoadSymbols(context.Background()); !errors.Is(lerr, ErrRuntimeNotRunning) {
		t.Errorf("LoadSymbols error = %v, want ErrRuntimeNotRunning", lerr)
	}

	// Back to RUN: work is allowed again, on a handle looked up after the restart.
	sess.recordRuntimeState(ADSStateRun)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.cfg3", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Errorf("subscribe still refused after the runtime returned to RUN: %v", err)
	}
	if lookups.Load() == 0 {
		t.Error("subscribed after the restart on the handle cached before it; want a fresh lookup")
	}
}

// TestRuntimeState_PollReportsTheState: the session must discover the state itself. It polls
// because in CONFIG the runtime port that would carry a notification does not exist.
func TestRuntimeState_PollReportsTheState(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	// WithRuntimeStateWatch, not WithNotificationHeartbeat: the poll interval is independent
	// of the heartbeat (defaultStateWatchInterval) and this test wants a fast poll.
	sess, _ := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(100*time.Millisecond, 3),
		WithRuntimeStateWatch(100*time.Millisecond))
	if state, known := sess.knownRuntimeState(); known {
		t.Fatalf("state already known before polling: %v", state)
	}
	sess.startRuntimeStateWatch()

	deadline := time.Now().Add(3 * time.Second)
	for {
		if state, known := sess.knownRuntimeState(); known {
			if state != ADSStateConfig {
				t.Errorf("polled state = %v, want CONFIG", state)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the runtime state was never polled: the session cannot tell CONFIG from a broken device")
		}
		time.Sleep(20 * time.Millisecond)
	}

	// And it must notice the way back.
	srv.setADSState(ADSStateRun)
	deadline = time.Now().Add(3 * time.Second)
	for {
		if state, _ := sess.knownRuntimeState(); state == ADSStateRun {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the poll never saw the return to RUN, so the session would refuse subscriptions forever")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestHeartbeat_DetectionSurvivesABackwardClockStep: silence is measured in ticks, not wall time,
// since a clock step would blind the watchdog (backward) or kill live subscriptions (forward).
// A future timestamp reproduces a backward step deterministically.
func TestHeartbeat_DetectionSurvivesABackwardClockStep(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xFD00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) || !c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.clock", 0xFD10)
	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.clock", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	afterSetup := adds.Load()

	// Silence is counted in watcher ticks, not compared against a stored wall-clock
	// time, so a clock step has nothing to corrupt.

	// Beats stop. The detector must still fire, because it counts ticks.
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if adds.Load() > afterSetup {
			return // re-subscribed despite the clock being wrong
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("beats stopped but nothing was re-subscribed within 4s while the stored timestamp sat in the future: "+
		"detection is still keyed on the wall clock, so a backward step blinds it (Adds stayed at %d)", afterSetup)
}

// TestHeartbeat_OneBeatUnderConcurrentAdds: two subscribes racing on a fresh
// session leave exactly one cyclic registration on the PLC. Only the subs table
// registers the beat, so there is no loser to release.
func TestHeartbeat_OneBeatUnderConcurrentAdds(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var cyclicAdds atomic.Int32
	var deletes atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xFE00)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) == GroupSymbolVersion && req.TransMode == uint32(TransModeServerCycle) {
			cyclicAdds.Add(1)
			time.Sleep(150 * time.Millisecond) // both callers inside the round-trip
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(10*time.Second, 3))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.one", 0xA1)
	preSeedTypedSymbol(sess, "MAIN.two", 0xA2)
	ch := make(chan *Update, 8)
	var wg sync.WaitGroup
	for _, name := range []string{"MAIN.one", "MAIN.two"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := sess.AddSymbolNotification(context.Background(), name, 0, 0, TransModeServerOnChange, ch); err != nil {
				t.Errorf("AddSymbolNotification %s: %v", name, err)
			}
		}()
	}
	wg.Wait()

	if sess.notifications.heartbeatHandle.Load() == 0 {
		t.Fatal("no heartbeat after two subscribes")
	}
	if got := cyclicAdds.Load(); got != 2 {
		t.Errorf("%d cyclic registrations, want 2 (first and last beat)", got)
	}
	if got := deletes.Load(); got != 0 {
		t.Errorf("%d deletes, want 0: no redundant beat to release", got)
	}
}

// TestHeartbeat_RetriesAfterAFailedEstablish: a refused first establish must not leave the session
// without a watchdog for life, so the watcher must start regardless. No known firmware refuses
// the cyclic subscribe on 0xF008; the failure is silent, so it is guarded anyway.
func TestHeartbeat_RetriesAfterAFailedEstablish(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var refuse atomic.Bool
	refuse.Store(true)
	var cyclicAttempts atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xFF00)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) == GroupSymbolVersion && req.TransMode == uint32(TransModeServerCycle) {
			cyclicAttempts.Add(1)
			if refuse.Load() {
				return addNotifResponse{Error: ReturnCodeDeviceServiceNotSupported}
			}
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.nobeat", 0xFF10)
	ch := make(chan *Update, 4)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.nobeat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	if sess.notifications.heartbeatHandle.Load() != 0 {
		t.Fatal("the stub was supposed to refuse the cyclic subscribe")
	}
	if cyclicAttempts.Load() == 0 {
		t.Fatal("no cyclic subscribe was attempted; the test proves nothing")
	}

	// The PLC starts accepting it. Nobody subscribes again, so only a watcher can
	// pick this up.
	refuse.Store(false)
	deadline := time.Now().Add(4 * time.Second)
	for {
		if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the heartbeat was never re-attempted after the first refusal (%d cyclic attempts): the session has no "+
				"watchdog and will not notice its subscriptions dying", cyclicAttempts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// TestRuntimeState_RefusesOnlyMeasuredStates: the gate refuses only where a runtime port provably
// does not serve: CONFIG and RECONFIG. STOP is unmeasured, and refusing there with no PLC error
// to explain it is worse than attempting the call.
func TestRuntimeState_RefusesOnlyMeasuredStates(t *testing.T) {
	refuse := []ADSState{ADSStateConfig, ADSStateReconfig}
	permit := []ADSState{ADSStateRun, ADSStateStop, ADSStateShutdown, ADSStateIdle, ADSStateStart, ADSStateInvalid, ADSState(99)}

	for _, state := range refuse {
		if !runtimeDefinitelyNotServing(state) {
			t.Errorf("state %d should be refused: it is measured to have no serving runtime port", uint16(state))
		}
	}
	for _, state := range permit {
		if runtimeDefinitelyNotServing(state) {
			t.Errorf("state %d is refused on inference rather than evidence; attempting the call and letting the PLC answer is "+
				"the safer default", uint16(state))
		}
	}
}

// TestRuntimeState_ReadingExpires: a reading must not outlive its usefulness. A
// session that saw CONFIG and lost the system service would otherwise refuse for life.
func TestRuntimeState_ReadingExpires(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sess := newTestConnection()
		defer sess.lifecycle.shutdown()

		sess.recordRuntimeState(ADSStateConfig)
		if _, known := sess.knownRuntimeState(); !known {
			t.Fatal("a fresh reading is not known")
		}
		if err := sess.requireRunningRuntime("probe"); err == nil {
			t.Fatal("a fresh CONFIG reading must refuse")
		}

		time.Sleep(rtStateTTL + time.Second)
		synctest.Wait()
		if _, known := sess.knownRuntimeState(); known {
			t.Error("a reading past its TTL is still known: nothing refreshes it once the poll has given up")
		}
		if err := sess.requireRunningRuntime("probe"); err != nil {
			t.Errorf("a stale reading still refuses: %v", err)
		}
	})
}

// A runtime known to be out of RUN is no collapse, even when CONFIG is the first
// state read; on hardware each 10 s window of a CONFIG logged an Error.
func TestHeartbeat_ConfigPausesSubscriptions(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x5000)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	logs := &testLogHandler{}
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(100*time.Millisecond, 2),
		WithLogger(slog.New(logs)))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.deferred", 0x5100)
	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.deferred", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	sess.recordRuntimeState(ADSStateConfig)
	before := adds.Load()
	time.Sleep(1500 * time.Millisecond)

	if got := adds.Load() - before; got != 0 {
		t.Errorf("%d adds while the runtime was known to be in CONFIG, want none", got)
	}
	for _, r := range logs.recordsByLevel(slog.LevelError) {
		t.Errorf("Error logged while the runtime was known to be in CONFIG: %q", r.Message)
	}
	if n := logs.countByAttr("step", "subscriptions wait"); n != 1 {
		t.Errorf("%d pause messages during one CONFIG phase, want 1", n)
	}
}

// TestHeartbeat_ReconnectDoesNotInheritStaleQuietTicks: a reconnect replaces every subscription, so
// the silence count must reset, else a just-rebuilt session is declared dead and may end up
// Connected with no subscriptions. The interval is short so the watcher is live across the gap.
func TestHeartbeat_ReconnectDoesNotInheritStaleQuietTicks(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xA00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	// allowed == 8 ticks of 100ms: wide enough that ±2 ticks of scheduler jitter
	// under -race cannot flip either assertion below.
	const cycle = 100 * time.Millisecond
	const allowed = 8
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(cycle, allowed))
	c.SetNotificationHandler(sess.handleNotification)
	// The stub speaks individual Add/Delete, not the sum groups.
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) || !c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.beat", 0xF300)

	ch := make(chan *Update, 16)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.beat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	hb := sess.notifications.heartbeatHandle.Load()
	if hb == 0 {
		t.Fatal("no heartbeat handle established")
	}
	if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1})); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}
	afterSetup := adds.Load()

	// Silence to just short of the threshold: ~6 of the 8 allowed ticks.
	time.Sleep(6*cycle + cycle/2)
	if got := adds.Load(); got != afterSetup {
		t.Fatalf("recovery fired before the drop (%d -> %d Add calls); the test needs the counter"+
			" short of its threshold, so the timings above no longer hold", afterSetup, got)
	}

	// The drop and the reconnect, as the conn table tells subs: suspend, then
	// restore on the same transport (the stub keeps serving).
	sh := sess.sh.Load()
	sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindSuspend}})
	time.Sleep(3 * cycle)
	sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindRestore, Gen: sess.subsGen.Add(1)}})
	time.Sleep(cycle) // the restore pass re-adds and registers the beat again
	addsAtReconnect := adds.Load()

	// A rebuilt session gets its full silence window; an inherited count of 6 trips on tick two.
	time.Sleep(4 * cycle)
	if got := adds.Load(); got != addsAtReconnect {
		t.Fatalf("re-subscribed %d time(s) within %v of a completed reconnect: the silence count survived the gap",
			got-addsAtReconnect, 4*cycle)
	}

	// The inverse: the reset must delay detection, not disable it. Keep withholding
	// beats past the full window and recovery must still happen.
	deadline := time.Now().Add(time.Duration(allowed+8) * cycle)
	for time.Now().Before(deadline) {
		if adds.Load() > addsAtReconnect {
			return
		}
		time.Sleep(cycle / 4)
	}
	t.Errorf("no re-subscribe after %d silent ticks following the reconnect (%d Add calls throughout);"+
		" a genuinely dead subscription set is no longer recovered", allowed+8, adds.Load())
}

// TestHeartbeatAllowedTicks pins the recovery backoff arithmetic, invisible from outside. The cap
// is a duration in ticks: at long cycles it can undercut the base window, and past the budget it
// truncates to zero (cap skipped, window grows to base*64). Rows cover both.
func TestHeartbeatAllowedTicks(t *testing.T) {
	tests := []struct {
		name                string
		base                int
		consecutiveFailures int
		cycle               time.Duration
		ceiling             time.Duration // 0: maxHeartbeatRecoveryBackoff
		want                int
	}{{
		name:                "with sum commands the window stops at 30 seconds",
		base:                5,
		consecutiveFailures: maxFailureBackoffShift,
		cycle:               2 * time.Second,
		ceiling:             sumRecoveryBackoff,
		want:                15,
	}, {
		name:                "no failures leaves the base window untouched",
		base:                5,
		consecutiveFailures: 0,
		cycle:               2 * time.Second,
		want:                5,
	}, {
		name:                "default cycle doubles on the first failure",
		base:                5,
		consecutiveFailures: 1,
		cycle:               2 * time.Second,
		want:                10,
	}, {
		name:                "the default 2s cycle doubles up to a 5 minute window",
		base:                5,
		consecutiveFailures: maxFailureBackoffShift,
		cycle:               2 * time.Second,
		want:                150, // 5<<6 = 320 ticks, capped at 300s/2s
	}, {
		name:                "a cycle of a third of the cap: the first failure must not shrink the window below the base",
		base:                5,
		consecutiveFailures: 1,
		cycle:               maxHeartbeatRecoveryBackoff / 3,
		want:                5, // cap is 3 ticks here; flooring at base keeps the window, not the cap
	}, {
		name:                "cycle exactly at the cap boundary still floors at the base",
		base:                5,
		consecutiveFailures: 3,
		cycle:               maxHeartbeatRecoveryBackoff,
		want:                5, // cap is 1 tick
	}, {
		name:                "a cycle past the cap: the cap still binds even though it truncates to zero ticks",
		base:                5,
		consecutiveFailures: 1,
		cycle:               maxHeartbeatRecoveryBackoff + time.Second,
		want:                5, // without the floor the cap is skipped and this is 10
	}, {
		name:                "a cycle past the cap, many failures: bounded, not base*64",
		base:                5,
		consecutiveFailures: 20,
		cycle:               maxHeartbeatRecoveryBackoff + time.Second,
		want:                5, // 5<<6 = 320 ticks of 5 minutes each if the cap is skipped
	}, {
		name:                "failures beyond the shift limit stop doubling",
		base:                5,
		consecutiveFailures: maxFailureBackoffShift + 4,
		cycle:               10 * time.Millisecond,
		want:                320, // 5<<6; the wall-clock cap is not reached
	}, {
		name:                "at the shift limit itself the answer is the same",
		base:                5,
		consecutiveFailures: maxFailureBackoffShift,
		cycle:               10 * time.Millisecond,
		want:                320,
	}, {
		name:                "the wall-clock cap binds before the shift limit",
		base:                5,
		consecutiveFailures: 4,
		cycle:               maxHeartbeatRecoveryBackoff / 30,
		want:                30, // 5<<4 = 80 ticks, capped at 30 ticks
	}, {
		name:                "sub-base cap and no failures is still the base",
		base:                7,
		consecutiveFailures: 0,
		cycle:               time.Minute,
		want:                7,
	}, {
		name:                "a non-positive cycle cannot divide, so no backoff is applied",
		base:                5,
		consecutiveFailures: 3,
		cycle:               0,
		want:                5,
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ceiling := tt.ceiling
			if ceiling == 0 {
				ceiling = maxHeartbeatRecoveryBackoff
			}
			got := heartbeatAllowedTicks(tt.base, tt.consecutiveFailures, tt.cycle, ceiling)
			if got != tt.want {
				t.Errorf("heartbeatAllowedTicks(base=%d, failures=%d, cycle=%v) = %d, want %d",
					tt.base, tt.consecutiveFailures, tt.cycle, got, tt.want)
			}
			// The window may never shrink below the base: that is backoff running
			// backwards, and it is what the missing floor did at long cycles.
			if got < tt.base {
				t.Errorf("heartbeatAllowedTicks(base=%d, failures=%d, cycle=%v) = %d, want >= base %d",
					tt.base, tt.consecutiveFailures, tt.cycle, got, tt.base)
			}
			// And it may never exceed the wall-clock budget by more than the one tick
			// the base floor is allowed to cost.
			if wall := time.Duration(got) * tt.cycle; tt.cycle > 0 && wall > ceiling &&
				got > tt.base {
				t.Errorf("heartbeatAllowedTicks(base=%d, failures=%d, cycle=%v) = %d ticks = %v, want <= %v",
					tt.base, tt.consecutiveFailures, tt.cycle, got, wall, ceiling)
			}
		})
	}
}

// TestHeartbeat_RetriesAfterAHandleCollision: a handle already used by a caller's subscription is
// refused (its samples would be swallowed as beats), but the watcher must still start. No real
// firmware does this, so only a test covers the branch.
func TestHeartbeat_RetriesAfterAHandleCollision(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// The caller's NOTIFICATION handle, which the stub hands back for the beat; the collision
	// check looks in activeNotifications, so a symbol handle would not do.
	const collidingHandle = 0xAB01

	var collide atomic.Bool
	collide.Store(true)
	var cyclicAttempts atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xCD00)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) == GroupSymbolVersion && req.TransMode == uint32(TransModeServerCycle) {
			cyclicAttempts.Add(1)
			if collide.Load() {
				// The caller's own notification handle, handed back for the beat.
				return addNotifResponse{Handle: collidingHandle}
			}
			return addNotifResponse{Handle: nextHandle.Add(1)}
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.collide", 0xFF10)
	ch := make(chan *Update, 4)
	// The subscription must already be COMMITTED: establishHeartbeat runs before the caller's
	// own handle reaches activeNotifications, so a first subscribe never collides with itself.
	seedLiveNotification(sess, "MAIN.already", collidingHandle, ch)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.collide", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	if got := sess.notifications.heartbeatHandle.Load(); got != 0 {
		t.Fatalf("heartbeatHandle = 0x%X, want 0: the colliding handle was supposed to be refused", got)
	}
	if cyclicAttempts.Load() == 0 {
		t.Fatal("no cyclic subscribe was attempted; the test proves nothing")
	}

	// The PLC stops colliding. Nobody subscribes again, so only a watcher can pick
	// this up — which is the whole point.
	collide.Store(false)
	deadline := time.Now().Add(4 * time.Second)
	for {
		if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 && hb != collidingHandle {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("the heartbeat was never re-attempted after the collision (%d cyclic attempts): the session has no "+
				"watchdog and will not notice its subscriptions dying", cyclicAttempts.Load())
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// --- P3: silence as a duration, selectable recovery, decoupled state watch ---

// TestNormalizeHeartbeatOptions_SilenceToMissed pins the conversion. It is resolved once after the
// option loop, not lazily: the watcher reads heartbeatAllowedMisses() every tick, so a lazy write
// would be a data race.
func TestNormalizeHeartbeatOptions_SilenceToMissed(t *testing.T) {
	tests := []struct {
		name    string
		silence time.Duration
		cycle   time.Duration
		want    int
	}{
		{name: "30s at the 2s default cycle", silence: 30 * time.Second, want: 15},
		{name: "10s at a 2s cycle", silence: 10 * time.Second, cycle: 2 * time.Second, want: 5},
		{name: "rounds up rather than concluding early", silence: 5 * time.Second, cycle: 2 * time.Second, want: 3},
		{name: "floored at 2, a single late beat proves nothing", silence: time.Second, cycle: 2 * time.Second, want: 2},
		{name: "a cycle longer than the timeout still floors at 2", silence: time.Second, cycle: time.Minute, want: 2},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var sess Session
			sess.heartbeatSilence = tc.silence
			sess.heartbeatInterval = tc.cycle
			sess.normalizeHeartbeatOptions()
			if got := sess.heartbeatAllowedMisses(); got != tc.want {
				t.Errorf("allowed misses = %d, want %d (silence=%v cycle=%v)",
					got, tc.want, tc.silence, sess.heartbeatCycle())
			}
		})
	}
}

// TestHeartbeatOptions_LastWins: two ways of saying the same thing, so the one the
// caller wrote later decides.
func TestHeartbeatOptions_LastWins(t *testing.T) {
	t.Run("silence timeout after the missed argument", func(t *testing.T) {
		var sess Session
		WithNotificationHeartbeat(time.Second, 9)(&sess)
		WithNotificationSilenceTimeout(4 * time.Second)(&sess)
		sess.normalizeHeartbeatOptions()
		if got := sess.heartbeatAllowedMisses(); got != 4 {
			t.Errorf("allowed misses = %d, want 4 (the later option must win)", got)
		}
	})
	t.Run("missed argument after the silence timeout", func(t *testing.T) {
		var sess Session
		WithNotificationSilenceTimeout(4 * time.Second)(&sess)
		WithNotificationHeartbeat(time.Second, 9)(&sess)
		sess.normalizeHeartbeatOptions()
		if got := sess.heartbeatAllowedMisses(); got != 9 {
			t.Errorf("allowed misses = %d, want 9 (the later option must win)", got)
		}
	})
}

// TestWithHeartbeatRecovery_Modes: the default must not move, and a typo must not
// silently turn recovery off.
func TestWithHeartbeatRecovery_Modes(t *testing.T) {
	t.Run("default is immediate", func(t *testing.T) {
		var sess Session
		if got := sess.heartbeatRecoveryMode(); got != HeartbeatRecoveryImmediate {
			t.Errorf("default mode = %v, want immediate", got)
		}
	})
	for _, mode := range []HeartbeatRecovery{HeartbeatRecoveryImmediate, HeartbeatRecoveryConfirm, HeartbeatRecoveryObserve} {
		t.Run("accepts "+mode.String(), func(t *testing.T) {
			var sess Session
			WithHeartbeatRecovery(mode)(&sess)
			if got := sess.heartbeatRecoveryMode(); got != mode {
				t.Errorf("mode = %v, want %v", got, mode)
			}
		})
	}
	t.Run("an unrecognized mode keeps the default", func(t *testing.T) {
		sess := Session{logger: getDefaultLogger()}
		WithHeartbeatRecovery(HeartbeatRecovery(99))(&sess)
		if got := sess.heartbeatRecoveryMode(); got != HeartbeatRecoveryImmediate {
			t.Errorf("mode = %v, want immediate — a typo must not disable recovery", got)
		}
	})
}

// TestRuntimeStateWatch_DefaultIsIndependentOfTheHeartbeat: WithNotificationHeartbeat must not
// change the state poll interval. The only assertion on the default; the poller test pins its own.
func TestRuntimeStateWatch_DefaultIsIndependentOfTheHeartbeat(t *testing.T) {
	var sess Session
	if got := sess.stateWatchCycle(); got != defaultStateWatchInterval {
		t.Errorf("default state watch cycle = %v, want %v", got, defaultStateWatchInterval)
	}
	WithNotificationHeartbeat(30*time.Second, 3)(&sess)
	if got := sess.stateWatchCycle(); got != defaultStateWatchInterval {
		t.Errorf("state watch cycle = %v after a 30s heartbeat, want %v — the coupling is back",
			got, defaultStateWatchInterval)
	}
	WithRuntimeStateWatch(750 * time.Millisecond)(&sess)
	if got := sess.stateWatchCycle(); got != 750*time.Millisecond {
		t.Errorf("state watch cycle = %v after WithRuntimeStateWatch, want 750ms", got)
	}
}

// TestWithoutRuntimeStateWatch_StartsNoPoller: with the watch off nothing polls,
// and with no reading the gates permit; turning it on later still starts a poll.
func TestWithoutRuntimeStateWatch_StartsNoPoller(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	sess, _ := newWiredTestSession(t, srv, WithoutRuntimeStateWatch())
	sess.startRuntimeStateWatch()

	time.Sleep(200 * time.Millisecond)
	if state, known := sess.knownRuntimeState(); known {
		t.Errorf("runtime state became known (%v) although the watch is disabled", state)
	}

	sess.stateWatchDisabled = false
	// An explicit fast interval: the 5s default would not tick before the deadline, making the
	// assertion below vacuous.
	sess.stateWatchInterval = 100 * time.Millisecond
	sess.startRuntimeStateWatch()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, known := sess.knownRuntimeState(); known {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("no poller started after re-enabling the watch")
}

// A recovery that is followed by another failure before delivery has stayed
// healthy is a flapping PLC: the backoff must keep growing, not restart.
func TestRecoveryStreak_FlappingKeepsBackingOff(t *testing.T) {
	r := recoveryStreak{stableTicks: 4}
	for want := 1; want <= 3; want++ {
		r.attempt() // a recovery that "succeeds"
		r.healthyTick()
		r.healthyTick() // alive for less than stableTicks
		r.unhealthyTick()
		if r.failures != want {
			t.Fatalf("after %d flaps failures=%d, want %d", want, r.failures, want)
		}
	}
	for range 4 {
		r.healthyTick()
	}
	if r.failures != 0 {
		t.Errorf("failures=%d after a stable stretch, want 0", r.failures)
	}
	if got := heartbeatAllowedTicks(5, 3, 2*time.Second, maxHeartbeatRecoveryBackoff); got != 40 {
		t.Errorf("allowed ticks after 3 flaps = %d, want 40 (80s, still doubling)", got)
	}
}

// A subscribe in flight owns the subscription set: a silence must not start a
// re-subscribe underneath it, and must do so once it has finished.
func TestHeartbeat_WaitsForAnInFlightSubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x900)
	hold := make(chan struct{})
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if req.Offset == 0xF301 {
			<-hold
		}
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(150*time.Millisecond, 3))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) || !c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.beat", 0xF300)
	preSeedTypedSymbol(sess, "MAIN.slow", 0xF301)
	ch := make(chan *Update, 16)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.beat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	afterSetup := adds.Load()

	// A slow subscribe is still registering while the beats have stopped.
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = sess.AddSymbolNotification(context.Background(), "MAIN.slow", 0, 0, TransModeServerOnChange, ch)
	}()
	time.Sleep(1500 * time.Millisecond) // three times the silence that triggers recovery
	got := adds.Load()
	close(hold)
	<-done
	if got != afterSetup {
		t.Fatalf("re-subscribed under an in-flight subscribe (%d -> %d Add calls)", afterSetup, got)
	}

	waitUntil(t, 4*time.Second, "a re-subscribe after the subscribe finished", func() bool {
		return adds.Load() > afterSetup+1
	})
}

// A PLC that keeps losing the subscriptions right after each re-subscribe is
// reported once, as a load problem the caller has to fix, not retried silently.
func TestWarnIfFlapping_ReportsOncePerConnection(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	logs := &testLogHandler{}
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sess.logger = slog.New(logs)
	code := string(CodeNotifRecoveryFlapping)

	sess.warnIfFlapping(flappingAfter - 1)
	if n := logs.countByAttr("code", code); n != 0 {
		t.Fatalf("reported after %d recoveries, before the threshold", flappingAfter-1)
	}
	sess.warnIfFlapping(flappingAfter)
	sess.warnIfFlapping(flappingAfter + 1)
	errs := 0
	for _, r := range logs.recordsByLevel(slog.LevelError) {
		if r.Attrs["code"] == code {
			errs++
		}
	}
	if errs != 1 {
		t.Errorf("%d Error reports for one flapping connection, want 1", errs)
	}
	if n := logs.countByAttr("code", code); n != 2 {
		t.Errorf("%d reports in all, want 2 (the repeat at Debug)", n)
	}
}

// Re-subscribing everything is cheap with sum commands, so recovery retries
// within 30 seconds there; a PLC without them, one request per subscription,
// keeps the 5-minute ceiling.
func TestRecoveryBackoffCeiling(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	if got := sess.recoveryBackoffCeiling(0); got != sumRecoveryBackoff {
		t.Errorf("ceiling before any subscribe = %v, want %v", got, sumRecoveryBackoff)
	}
	// Flapping: the PLC has shown it cannot carry the set, so retry rarely.
	if got := sess.recoveryBackoffCeiling(flappingAfter); got != maxHeartbeatRecoveryBackoff {
		t.Errorf("ceiling while flapping = %v, want %v", got, maxHeartbeatRecoveryBackoff)
	}
	c.capabilities.sumAddNotifState.Store(2)
	if got := sess.recoveryBackoffCeiling(0); got != maxHeartbeatRecoveryBackoff {
		t.Errorf("ceiling without sum commands = %v, want %v", got, maxHeartbeatRecoveryBackoff)
	}
}

// A PLC that drops the restored set again is logged at Error on every loss, not
// only the first: each loss costs the caller data.
func TestHeartbeat_EveryRepeatCollapseIsAnError(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0x7000)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	logs := &testLogHandler{}
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(100*time.Millisecond, 2),
		WithLogger(slog.New(logs)))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.collapsing", 0x5200)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.collapsing", 0, 0,
		TransModeServerOnChange, make(chan *Update, 8)); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	// No beat ever arrives: every restore is lost again at once.
	deadline := time.Now().Add(5 * time.Second)
	collapses := func() int { // a silence report with retry: dropped again soon after a restore
		n := 0
		for _, r := range logs.all() {
			if _, retry := r.Attrs["retry"]; retry && r.Attrs["code"] == string(CodeNotifHeartbeatSilent) {
				n++
			}
		}
		return n
	}
	for time.Now().Before(deadline) && collapses() < 2 {
		time.Sleep(50 * time.Millisecond)
	}
	if n := collapses(); n < 2 {
		t.Errorf("%d repeat-collapse messages in 5 s, want at least 2", n)
	}
	for _, r := range logs.all() {
		if r.Message == "the PLC dropped the subscriptions again soon after they were restored" && r.Level != slog.LevelError {
			t.Errorf("repeat collapse logged at %v, want Error", r.Level)
		}
	}
}

// The runtime goes CONFIG -> STOP -> RUN; a subscription added in STOP dies at
// RUN, so subscriptions resume only once the runtime is in RUN.
func TestHeartbeat_ResumesOnlyInRun(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x5000)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) != GroupSymbolVersion {
			adds.Add(1)
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })
	// Leaving RUN drops the symbol handles; they are looked up again by name.
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte { return buildHandlePayload(0x5200) })
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.r", 0x5100)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.r", 0, 0,
		TransModeServerOnChange, make(chan *Update, 8)); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	sess.recordRuntimeState(ADSStateRun)
	sess.recordRuntimeState(ADSStateConfig)
	if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 {
		t.Errorf("heartbeat handle %d kept across a runtime restart; its number can come back as another subscription", hb)
	}
	before := adds.Load()
	sess.recordRuntimeState(ADSStateStop)
	time.Sleep(500 * time.Millisecond)
	if got := adds.Load() - before; got != 0 {
		t.Fatalf("%d adds while the runtime was in STOP, want none until RUN", got)
	}
	sess.recordRuntimeState(ADSStateRun)
	waitUntil(t, 2*time.Second, "the re-add in RUN", func() bool { return adds.Load() > before })
}

// A session that never learned the symbol version takes the first one it sees,
// so a later change is still detected (M4).
func TestHeartbeat_SeedsVersionWhenUnknown(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	if _, changed := sess.symbolVersionSeen(5); changed {
		t.Fatal("the first version seen was reported as a change")
	}
	if known, changed := sess.symbolVersionSeen(6); !changed || known != 5 {
		t.Errorf("after seeding 5, version 6: known=%d changed=%v; want 5, true", known, changed)
	}
}
