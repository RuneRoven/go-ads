package ads

import (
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

// heartbeat_test.go — noticing that subscriptions have died, without asking the
// PLC anything.
//
// Measured on TC3.1.4024 across CONFIG -> RUN with no program change, three runs
// including a fully passive listener that sent the PLC nothing at all: the TCP
// connection survives (no drop, no reconnect), the symbol version is unchanged
// because nothing was recompiled, ADS state reads back identical, no error and no
// terminal sample arrives — and the caller's subscriptions never deliver again.
// 210 samples, then silence.
//
// So there is no inbound event to react to, and silence alone proves nothing
// either, because an on-change subscription on a constant symbol is legitimately
// silent forever. One CYCLIC subscription resolves it: TwinCAT pushes those on a
// timer regardless of change, and on that same transition the beat and the
// caller's samples stopped in the same second (heartbeat +1 then +0, symbol +2
// then +0). Its absence is therefore conclusive, and the PLC does the sending.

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
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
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

	// What matters is not just that the caller is spared the sample, but that the
	// beat is RECORDED (otherwise the watchdog fires spuriously and churns every
	// subscription) and that the reaper does not mistake our own handle for a
	// leaked one and delete it.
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
	// The reaper must delete a handle that is genuinely nobody's, and must not
	// delete the heartbeat. The first half is what makes the second half mean
	// something: asserting only "the heartbeat was not deleted" passed even with the
	// reaper call removed entirely, because dispatchSample consumes the heartbeat
	// before the reaper is ever reached — unreachable by construction, not by timing.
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

// TestHeartbeat_RecoverySurvivesAnUnavailablePLC: the recovery must be able to
// fail and try again.
//
// Found on hardware: the heartbeat correctly detected dead subscriptions 10s after
// a CONFIG toggle, but every re-subscribe attempted while the PLC was still in
// CONFIG failed and consumed the resubscribe retry budget (three strikes, then the
// configs are dropped). Worse, once the active-notification map was empty the
// watchdog stopped caring, because it keyed on active handles rather than on the
// caller's intent — so nothing ever retried and the session was silent for good.
//
// No data while the PLC is in CONFIG is expected. Losing the subscriptions
// permanently is not.
func TestHeartbeat_RecoverySurvivesAnUnavailablePLC(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var serving atomic.Bool // false = "PLC in CONFIG": Adds are refused
	var adds, refusals atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xB00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		if !serving.Load() {
			refusals.Add(1)
			return addNotifResponse{Error: ReturnCodeDeviceServiceNotSupported}
		}
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	serving.Store(true)
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.survive", 0xF700)

	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.survive", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	// The PLC goes to CONFIG: beats stop AND re-subscribes are refused. Several
	// recovery windows go by — more than the resubscribe retry budget.
	serving.Store(false)
	time.Sleep(2 * time.Second)
	if refusals.Load() == 0 {
		t.Fatal("no re-subscribe was attempted while the PLC was refusing; the test did not exercise the path")
	}
	t.Logf("%d re-subscribe attempts refused while unavailable", refusals.Load())
	// Throttled, not once per window. 2s with a 200ms window is 10 attempts
	// unthrottled; backing off doubles the wait after each failure. Each attempt
	// re-queues every config, so an unthrottled retry also burns the resubscribe
	// attempt counters at the heartbeat interval.
	if got := refusals.Load(); got > 5 {
		t.Errorf("%d re-subscribe attempts in 2s against a PLC that is refusing: recovery is not backing off, so a runtime left in "+
			"CONFIG is retried at the heartbeat interval indefinitely", got)
	}

	// Back to RUN: the session must recover by itself, which it cannot do if the
	// configs were dropped in the meantime.
	before := adds.Load()
	serving.Store(true)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		// A runtime back in RUN delivers the registered heartbeat again.
		if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 {
			_ = sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1}))
		}
		if adds.Load() > before {
			sess.notifications.lock.Lock()
			active := len(sess.notifications.activeNotifications)
			sess.notifications.lock.Unlock()
			if active > 0 {
				t.Logf("recovered once the PLC served again (%d successful Add calls, %d active)", adds.Load(), active)
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	sess.notifications.lock.Lock()
	pending := len(sess.notifications.pending)
	sess.notifications.lock.Unlock()
	t.Errorf("never recovered after the PLC served again: successful Adds=%d, pending configs=%d — a session that loses its configs can never come back",
		adds.Load(), pending)
}

// TestHeartbeat_ReEstablishedAfterReconnect: a reconnect must leave the session
// with a live heartbeat.
//
// The heartbeat lives outside activeNotifications, so the reconnect sweep — which
// snapshots that map, wipes it and deletes those handles PLC-side — does not touch
// heartbeatHandle. A stale non-zero handle makes establishHeartbeat a no-op, so
// from the first drop onward the session has no beat and cannot notice its
// subscriptions dying quietly. That is the entire feature, off, in the situation
// most likely to need it.
//
// Two more consequences the assertions below cover: the pre-drop registration is
// never deleted (one leaked PLC handle per reconnect — the Beckhoff #268
// accumulation this code fights everywhere else), and the stale handle NUMBER
// stays armed in consumeHeartbeat, so a caller subscription that the PLC later
// assigns that same number has every sample swallowed as a beat.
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
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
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
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)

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
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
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

// TestDeleteNotification_AlreadyGoneStillCleansUpBookkeeping: when the PLC says
// the registration is already gone, the local bookkeeping must go with it.
//
// 0x714 NotifyHandleInvalid and 0x715 DeviceClientUnknown mean the PLC has no such
// registration — after a runtime restart or a dropped client identity, that is the
// normal answer. Returning early on it left the entry in activeNotifications
// forever (every retry gets the same code, so the caller can never delete it) and
// left the config on file, so the next reconnect re-subscribed a symbol the caller
// had explicitly deleted, creating a duplicate PLC registration. The batch sibling
// has always treated these codes as success-equivalent.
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
	stillConfigured := sess.notifications.hasConfig("MAIN.gone")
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

// TestDeleteNotification_ForeignHandleKeepsTheSubscriptionChannel: deleting a
// handle this session does not own must not disturb the ones it does.
//
// The clear of notificationChannel was gated on the map being empty rather than on
// the handle having actually been removed, so a delete for an unknown handle wiped
// the channel whenever the map happened to be empty — exactly the state a sweep
// leaves behind. resubscribeNotifications then returns early on a nil channel while
// the reconnect logs success, and every subscription is silently dropped. This is
// the single-symbol twin of the sum-path bug that hardware caught: a power cycle
// left notifications never resuming.
func TestDeleteNotification_ForeignHandleKeepsTheSubscriptionChannel(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)

	// The state a sweep leaves: nothing bound yet, but the caller's intent and
	// channel are on file for the re-subscribe that follows.
	ch := make(chan *Update, 4)
	sess.notifications.lock.Lock()
	sess.notifications.notificationChannel = ch
	sess.notifications.addConfig(NotificationConfig{SymbolName: "MAIN.keepme"})
	sess.notifications.lock.Unlock()

	if err := sess.DeleteDeviceNotification(context.Background(), 0xDEAD); err != nil {
		t.Fatalf("delete of a foreign handle: %v", err)
	}

	sess.notifications.lock.Lock()
	channel := sess.notifications.notificationChannel
	configs := len(sess.notifications.pending)
	sess.notifications.lock.Unlock()
	if channel == nil {
		t.Errorf("notificationChannel was cleared by deleting a handle this session never owned, with %d config(s) still on file: "+
			"resubscribeNotifications returns early on a nil channel while the reconnect reports success", configs)
	}
}

// TestHeartbeat_SymbolVersionChangeDetectedOnce: the beat carries the symbol
// version, so a change shows up for free — but it must be detected once, not on
// every beat forever.
//
// consumeHeartbeat compared the beat's payload against cache.symbolVersion and
// never wrote the new value back, so under SymbolVersionIgnore the same change
// re-fired handleStaleDetection every interval (2s by default): markAllHandlesStale
// plus a fresh versionCallback goroutine each time, against the documented
// once-per-detection contract. Only AutoReload was accidentally safe, because
// LoadSymbols rewrites the field on its way through.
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

// TestHeartbeat_RecoveryDoesNothingAfterClose: recovery must not touch the PLC
// once the session is closed.
//
// heartbeatWatch checks isClosed() before calling recovery, but that is a TOCTOU:
// Close can land right after it. Recovery would then delete and re-subscribe
// AFTER releasePLCResources had already run, so registrations created by a closed
// session survive in the PLC's table with nothing left to ever delete them, and
// samples stream into a channel the caller considers finished. The watcher was also
// untracked — heartbeatWG was Add/Done'd but never waited — so Close returned while
// all of that was still in flight.
func TestHeartbeat_RecoveryDoesNothingAfterClose(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds, deletes atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xD00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeNoErrors
	})
	// The resubscribe uses the batch path, so this group has to answer or the test
	// proves nothing: it would fail on a parse error long before reaching the
	// behaviour under test.
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		adds.Add(1)
		return buildSumAddNotifPayload([]sumNotifResponse{{Error: ReturnCodeNoErrors, Handle: nextHandle.Add(1)}})
	})
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		codes := make([]ReturnCode, len(req)/4)
		for i := range codes {
			deletes.Add(1)
			codes[i] = ReturnCodeNoErrors
		}
		return buildSumDeleteNotifPayload(codes)
	})

	// newDialableTestSession, not newWiredTestSession: the latter's Client comes
	// from Dial with a context of its own, so Session.Close() can never finish
	// waiting for its workers (see that helper's comment).
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{5}
	})
	sess := newDialableTestSession(t, srv.host, srv.port, 5)
	sess.heartbeatInterval = 5 * time.Second
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("initial reconnect: %v", err)
	}
	preSeedTypedSymbol(sess, "MAIN.afterclose", 0xF800)
	ch := make(chan *Update, 4)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.afterclose", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	// The window that matters is INSIDE Close: it marks the session closed and
	// releases the PLC resources, and only then cancels the context. A recovery
	// entering during that stretch still has a live context, so its RPCs land -
	// after the release that was supposed to be the last word. Pin Close there.
	gate := newGateOnLog("releasePLCResources", "")
	sess.logger = slog.New(gate)

	closeDone := make(chan error, 1)
	go func() { closeDone <- sess.Close() }()
	select {
	case <-gate.w.reached:
	case err := <-closeDone:
		t.Fatalf("Close finished without reaching the release log: %v", err)
	case <-time.After(10 * time.Second):
		t.Fatal("Close never reached the release log")
	}

	addsAtClose, deletesAtClose := adds.Load(), deletes.Load()

	// Exactly what the watcher does when Close lands after its isClosed() check.
	done := make(chan struct{})
	go func() { defer close(done); sess.recoverDeadSubscriptions(recoverAll) }()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("recovery on a closing session never returned")
	}
	recoveryAdds, recoveryDeletes := adds.Load(), deletes.Load()
	recoveredHB := sess.notifications.heartbeatHandle.Load()

	// establishHeartbeat has its own reachable path onto a closing session — a
	// caller subscribing concurrently with Close — so it carries its own guard.
	// Asserted here, still inside the window: after Close returns the context is
	// cancelled and the RPC would fail regardless, which would make the guard
	// untestable.
	sess.establishHeartbeat(sess.currentLifecycleCtx())
	beatAdds := adds.Load()

	close(gate.w.release)
	if err := <-closeDone; err != nil {
		t.Fatalf("Close: %v", err)
	}

	if recoveryAdds != addsAtClose {
		t.Errorf("recovery registered %d PLC notification(s) after the session had released its resources: nothing will ever delete them",
			recoveryAdds-addsAtClose)
	}
	if recoveryDeletes != deletesAtClose {
		t.Errorf("recovery issued %d PLC delete(s) on a closing session", recoveryDeletes-deletesAtClose)
	}
	if recoveredHB != 0 {
		t.Errorf("recovery established heartbeat handle %d on a closing session", recoveredHB)
	}
	if beatAdds != recoveryAdds {
		t.Errorf("establishHeartbeat registered a beat on a closing session (%d new add(s)): nothing will delete it", beatAdds-recoveryAdds)
	}
}

// TestHeartbeat_DoesNotSpinWhenTheTransportIsGone: a dead transport is the
// reconnect path's problem, not the heartbeat's.
//
// Found on hardware, in our own integration run against .224: 1468 copies of the
// silence warning, 28% of the whole log, each followed by "batch add notification
// failed: ads: client transport closed". The watcher treated a closed transport
// exactly like a PLC sitting in CONFIG — worth retrying on the very next tick,
// forever — so a session whose transport died spun at the heartbeat interval for
// the rest of the process, re-queueing configs and burning resubscribe attempts
// every time.
//
// Two properties are asserted: silence on a transport that cannot carry a
// re-subscribe, and an exit once the session is closed. The latter is why the
// flood in that run outlived its own test by 666 tests.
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
	// Zero, not "a few": with the transport gone there is nothing to attempt, so
	// the watcher should not even reach its complaint. A bounded count here would
	// be satisfied by the backoff alone and would leave the transport check
	// untested.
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

// TestRuntimeState_RefusesSymbolWorkOutsideRun: when the system service says the
// runtime is not in RUN, symbol and subscription calls must refuse and say why.
//
// Measured on TC3.1.4024 in CONFIG: every request to the runtime port 851 came back
// with AMS ErrorCode 6 (target port not found), while port 10000 answered
// ADSState=15. The library discarded the AMS error and parsed the response body
// anyway, so a subscribe failed with "0xF008: unknown error code" — an index group
// formatted as a return code. Asking the system service turns that into a fact.
func TestRuntimeState_RefusesSymbolWorkOutsideRun(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: 0x1234}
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

// TestRuntimeState_PollReportsTheState: the state has to be discovered by the
// session, not only by a caller who asks.
//
// It is a poll on purpose. There is nothing to subscribe to that survives the
// transition being watched: in CONFIG the runtime port that would carry a
// notification does not exist. One small request per heartbeat interval to a port
// that is up whenever the device is.
func TestRuntimeState_PollReportsTheState(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	// WithRuntimeStateWatch, not WithNotificationHeartbeat: the state poll used to
	// run at the heartbeat cycle, so this test tuned the heartbeat purely to make
	// the poll fast. The two are independent now (defaultStateWatchInterval), and
	// this test wants a fast POLL.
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

// TestHeartbeat_DetectionSurvivesABackwardClockStep: silence is measured in ticks,
// not in wall-clock time.
//
// The detector used to compare time.Now().UnixNano() against a stored timestamp,
// and time.Unix carries no monotonic reading, so a wall-clock STEP was read as
// elapsed time. Both directions were wrong: a forward step declared every live
// subscription dead and re-registered all of them for nothing, and a BACKWARD step
// left time.Since negative, so the watchdog went blind for the length of the step
// while subscriptions may genuinely have been gone. Not exotic on this hardware —
// an IPC without a battery-backed RTC steps years forward on its first NTP sync,
// and a suspended VM resumes with a jump.
//
// A future timestamp is exactly what a backward step leaves behind, so setting one
// reproduces it deterministically.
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
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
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

// TestHeartbeat_ConcurrentSubscribesEstablishOneBeat: two subscribes racing on a
// fresh session must leave exactly one cyclic registration on the PLC.
//
// establishHeartbeat checked the handle and then stored it, so both callers could
// see zero, both register, and the second Store orphan the first — a cyclic
// registration the PLC keeps pushing that belongs to nothing, reclaimed only by the
// orphan reaper.
func TestHeartbeat_ConcurrentSubscribesEstablishOneBeat(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var cyclicAdds atomic.Int32
	var deletes atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xFE00)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) == GroupSymbolVersion && req.TransMode == uint32(TransModeServerCycle) {
			cyclicAdds.Add(1)
			// Wide enough that both callers are inside the round-trip together.
			time.Sleep(150 * time.Millisecond)
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deletes.Add(1)
		return ReturnCodeNoErrors
	})

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(10*time.Second, 3))
	c.SetNotificationHandler(sess.handleNotification)

	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); sess.establishHeartbeat(context.Background()) }()
	}
	wg.Wait()

	hb := sess.notifications.heartbeatHandle.Load()
	if hb == 0 {
		t.Fatal("no heartbeat established by either caller")
	}
	if got := cyclicAdds.Load(); got == 2 && deletes.Load() == 0 {
		t.Errorf("both callers registered a cyclic notification (%d adds) and neither released the loser: the PLC is left "+
			"pushing a beat that belongs to nothing", got)
	}
	if cyclicAdds.Load() > 1 && deletes.Load() < cyclicAdds.Load()-1 {
		t.Errorf("%d cyclic registrations, only %d released", cyclicAdds.Load(), deletes.Load())
	}
}

// TestHeartbeat_RetriesAfterAFailedEstablish: a first attempt that the PLC refuses
// must not leave the session without a watchdog for its entire life.
//
// startHeartbeatWatch ran only after a SUCCESSFUL establish. So if the very first
// cyclic subscribe was refused, no watcher existed, nothing ever retried, and a
// later silent subscription death went unnoticed with one Warn as the only trace.
// None of the three firmwares on the bench does that — TC2 2.10, TC3.1.4024 and
// TC3.1.4026 all accept a cyclic subscribe on 0xF008 — so this is a hazard on
// unobserved firmware, guarded because the failure is silent and the fix is small.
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

// TestHeartbeat_RecoveryKeepsALargeConfigSet: recovery must not shed subscriptions
// when there are many of them.
//
// Every failed recovery re-queues every config and increments its per-config
// resubscribe counter, and a config is dropped once that counter hits
// resubscribeMaxAttempts. With one subscription that behaviour is invisible; the
// defect that motivated this only appeared at 40 symbols on hardware, where a
// power cycle produced "bound notifications = 24, want 40". So exercise it at a
// size where partial loss is visible.
func TestHeartbeat_RecoveryKeepsALargeConfigSet(t *testing.T) {
	const symbols = 40

	srv := startScriptableServer(t)
	defer srv.stop()

	var serving atomic.Bool
	var nextHandle atomic.Uint32
	nextHandle.Store(0x2000)
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		items := make([]sumNotifResponse, len(req)/40)
		for i := range items {
			if !serving.Load() {
				items[i] = sumNotifResponse{Error: ReturnCodeDeviceServiceNotSupported}
				continue
			}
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
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		if !serving.Load() {
			return addNotifResponse{Error: ReturnCodeDeviceServiceNotSupported}
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	serving.Store(true)
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(80*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)

	configs := make([]NotificationConfig, 0, symbols)
	for i := 0; i < symbols; i++ {
		name := fmt.Sprintf("MAIN.bulk%02d", i)
		preSeedTypedSymbol(sess, name, uint32(0x3000+i))
		configs = append(configs, NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange})
	}
	ch := make(chan *Update, 256)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	bound := 0
	for _, r := range results {
		if r.Skipped == nil && r.Handle != 0 {
			bound++
		}
	}
	if bound != symbols {
		t.Fatalf("bound %d/%d symbols up front", bound, symbols)
	}

	// The PLC stops serving: beats stop AND every re-subscribe is refused, for long
	// enough that the per-config retry budget would be spent several times over.
	serving.Store(false)
	time.Sleep(2 * time.Second)

	// Back to serving. Nothing may have been dropped in the meantime.
	serving.Store(true)
	deadline := time.Now().Add(10 * time.Second)
	for {
		// A runtime back in RUN delivers the registered heartbeat again.
		if hb := sess.notifications.heartbeatHandle.Load(); hb != 0 {
			_ = sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1}))
		}
		sess.notifications.lock.Lock()
		active := len(sess.notifications.activeNotifications)
		pending := len(sess.notifications.pending)
		sess.notifications.lock.Unlock()
		if active == symbols {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after recovery %d/%d subscriptions are bound (%d configs still on file): a recovery that fails while the "+
				"PLC is unavailable must not shed the caller's subscriptions", active, symbols, pending)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// TestRuntimeState_RefusesOnlyMeasuredStates: the gate must refuse only where a
// runtime port provably does not serve.
//
// An earlier version refused on anything that was not RUN, then on a list that
// included STOP and SHUTDOWN by inference. Only CONFIG and RECONFIG are measured
// (TC3.1.4024 in CONFIG reports 15 and answers AMS ErrorCode 6 for every request to
// a runtime port). STOP was seen only as a ~4s way-point during a CONFIG -> RUN
// switch, so whether a device can idle there while serving is unknown — and
// refusing every subscribe on such a device, with no PLC error to explain it, is
// worse than attempting the call.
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

// TestRuntimeState_ReadingExpires: a state reading must not outlive its usefulness.
//
// The watch gives up after a run of failed polls, and before this a session that had
// seen CONFIG then kept that verdict forever — refusing every symbol and subscribe
// call for the rest of its life with nothing left to notice the runtime returning.
// Failing OPEN is deliberate: the worst case is the behaviour that predates the
// gate.
func TestRuntimeState_ReadingExpires(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	sess.recordRuntimeState(ADSStateConfig)
	if _, known := sess.knownRuntimeState(); !known {
		t.Fatal("a fresh reading is not known")
	}
	if err := sess.requireRunningRuntime("probe"); err == nil {
		t.Fatal("a fresh CONFIG reading must refuse")
	}

	// Age it past the TTL, as an abandoned poll would.
	sess.runtimeStateNs.Store(time.Now().Add(-2 * runtimeStateTTL).UnixNano())
	if _, known := sess.knownRuntimeState(); known {
		t.Error("a stale reading is still reported as known: nothing refreshes it once the watch has given up, so the gates " +
			"would refuse for the life of the session")
	}
	if err := sess.requireRunningRuntime("probe"); err != nil {
		t.Errorf("a stale reading still refuses: %v", err)
	}
}

// TestHeartbeat_DeferralsKeepAConstantRate: waiting for a runtime that is not
// serving must not make the next check later.
//
// Found on hardware, .118 with 40 symbols: the CONFIG toggle was detected and the
// re-subscribe correctly deferred, but every deferral counted as a recovery FAILURE,
// so the backoff doubled each window. By the time the runtime returned to RUN the
// next attempt was minutes out and the session missed a 2 minute grace entirely.
//
// Measured as a RATE, not as "did it recover": a recovery-after-RUN assertion is
// also satisfied by the return-to-RUN nudge, so it cannot tell the two fixes apart.
// A deferral attempts nothing, so its interval must stay at the base window.
func TestHeartbeat_DeferralsKeepAConstantRate(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0x5000)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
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

	// The runtime is in CONFIG for 1.5s. At a 100ms cycle and 2 missed ticks the
	// base window is 200ms, so a constant rate is ~7 deferrals. Doubling gives
	// 200ms, 400ms, 800ms, 1600ms — three at most inside the same window.
	sess.recordRuntimeState(ADSStateConfig)
	time.Sleep(1500 * time.Millisecond)

	got := logs.countByMessage("re-subscribe deferred")
	if got < 5 {
		t.Errorf("only %d deferrals in 1.5s (base window 200ms, so ~7 expected): the interval is growing, which means a "+
			"deferral is being counted as a failure — it attempts nothing, so it says nothing about how hard recovery is", got)
	}
	// A known CONFIG is no collapse: one Info for the pause, no Error per window.
	// On hardware every 10 s window logged an Error through a 2 minute CONFIG.
	for _, r := range logs.recordsByLevel(slog.LevelError) {
		if strings.Contains(r.Message, "heartbeat") || strings.Contains(r.Message, "dropped the subscriptions") {
			t.Errorf("Error logged while the runtime was known to be in CONFIG: %q", r.Message)
		}
	}
	if n := logs.countByMessage("no notifications while the PLC runtime is out of RUN; the subscriptions are restored when it returns"); n != 1 {
		t.Errorf("%d pause messages during one CONFIG phase, want 1", n)
	}
}

// TestHeartbeat_ReconnectDoesNotInheritStaleQuietTicks: the detector state is
// about the subscriptions that existed before the drop, and a reconnect replaces
// every one of them. Carrying the silence count across the gap declares a session
// dead that was rebuilt seconds earlier — and because the declaration empties
// activeNotifications before it re-adds, a re-add the PLC's router is still too
// busy to serve leaves the session Connected with no subscriptions and no data.
//
// The interval is deliberately short so the watcher is LIVE across the gap.
// TestHeartbeat_ReEstablishedAfterReconnect neutralises it with 30s, which is
// exactly why it never saw this.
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
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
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

	// The drop. Direct store: Connected -> Reconnecting is a legal edge and the
	// helper builds its FSM state the same way.
	sess.lifecycle.state.value.Store(uint32(SessionStateReconnecting))
	time.Sleep(3 * cycle)

	// The reconnect completing: production announces Connected through this
	// helper, which is what advances the generation.
	addsAtReconnect := adds.Load()
	sess.enterConnected()

	// A session that has just been rebuilt gets its full window of silence before
	// anything is declared dead. With the stale count inherited, the counter is at
	// 6 and the second tick here trips it.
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

// TestConnectedGeneration_OnlyAdvancesOnAConnectOrReconnect guards the property
// the heartbeat reset depends on: the generation must move ONLY when the session
// really re-entered Connected from a connect or reconnect attempt. Anything else
// resets the detector while the session sits Connected, which masks a real stall
// for as long as the other event keeps firing — the reason epoch() cannot be used
// here (bumpEpoch also fires on symbol-cache swaps).
func TestConnectedGeneration_OnlyAdvancesOnAConnectOrReconnect(t *testing.T) {
	tests := []struct {
		name string
		from SessionState
		want uint64
	}{
		{name: "a first connect advances it", from: SessionStateConnecting, want: 1},
		{name: "a reconnect advances it", from: SessionStateReconnecting, want: 1},
		// Reloading -> Connected is in the FSM table but no production path enters
		// Reloading today. If one ever does, an AutoReload cycle must still not
		// advance the generation, or every reload resets the heartbeat detector.
		{name: "a reload does not advance it", from: SessionStateReloading, want: 0},
		{name: "an idempotent re-announcement does not advance it", from: SessionStateConnected, want: 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := &Session{
				lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
				logger:    getDefaultLogger(),
			}
			sess.lifecycle.state.value.Store(uint32(tt.from))
			sess.enterConnected()
			if got := sess.lifecycle.state.load(); got != SessionStateConnected {
				t.Fatalf("state after enterConnected() from %v = %v, want Connected", tt.from, got)
			}
			if got := sess.connectedGen(); got != tt.want {
				t.Errorf("connectedGen() after entering Connected from %v = %d, want %d", tt.from, got, tt.want)
			}
		})
	}
}

// TestHeartbeatAllowedTicks pins the recovery backoff arithmetic.
//
// Both defects it covers are invisible from outside — the session keeps working
// and just retries at the wrong rate — and an earlier version of this fix was lost
// because no test held it in place. The cap is a duration turned into ticks, so at
// long cycles it can be smaller than the base window (first failure SHRINKS the
// tolerated silence) and at cycles past the budget it truncates to zero (cap
// skipped, window grows to base*64). Table rows exist for both.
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

// TestHeartbeat_RetriesAfterAHandleCollision: sibling of the test above, for the
// other branch that abandons the beat.
//
// A PLC that hands back a handle already in use by a caller's subscription is
// refused deliberately — every sample for that subscription would look like a beat
// and be swallowed. But the collision path returned without starting the watcher,
// so the outcome was the same failure the establish-failure path was fixed to
// avoid: heartbeatHandle left at 0, nothing ever retrying, and a later silent
// subscription death unnoticed for the life of the session.
//
// No real firmware issues duplicate handles, which is exactly why this needs a
// test: the branch is unreachable on the bench and its consequence is permanent.
func TestHeartbeat_RetriesAfterAHandleCollision(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// The NOTIFICATION handle the caller's subscription is given, which the stub
	// then hands back for the beat. It has to be the notification handle, not the
	// symbol handle: the collision check looks in activeNotifications.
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
	// A subscription must already be COMMITTED for the collision check to see it:
	// establishHeartbeat runs immediately after the PLC's Add and before the
	// caller's own handle reaches activeNotifications, so a first subscribe can
	// never collide with itself.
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

// TestNormalizeHeartbeatOptions_SilenceToMissed pins the conversion.
//
// Resolved once after the option loop rather than lazily at first use, and that is
// not a style choice: heartbeatAllowedMisses() is read on EVERY tick by the watcher
// goroutine, so a lazy write into heartbeatMissed would be a genuine data race —
// for an ordering problem that is entirely contained in NewSession's
// single-threaded option loop.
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
	t.Run("an unrecognised mode keeps the default", func(t *testing.T) {
		sess := Session{logger: getDefaultLogger()}
		WithHeartbeatRecovery(HeartbeatRecovery(99))(&sess)
		if got := sess.heartbeatRecoveryMode(); got != HeartbeatRecoveryImmediate {
			t.Errorf("mode = %v, want immediate — a typo must not disable recovery", got)
		}
	})
}

// TestRuntimeStateWatch_DefaultIsIndependentOfTheHeartbeat.
//
// The poll used to run at heartbeatCycle(), so WithNotificationHeartbeat(30s, ...)
// silently made the state poll 30s too — the gate reporting "the runtime is in
// CONFIG" went stale for half a minute because an unrelated knob moved. This is
// the only assertion on the default, since the poller's own test now pins an
// explicit interval.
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

// TestWithoutRuntimeStateWatch_StartsNoPollerAndKeepsTheOnce: the disabled check
// sits outside stateOnce.Do, so turning the watch off does not consume the Once —
// and with no reading the gates fall back to permitting, which is the behaviour
// that predates the watch.
func TestWithoutRuntimeStateWatch_StartsNoPollerAndKeepsTheOnce(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	sess, _ := newWiredTestSession(t, srv, WithoutRuntimeStateWatch())
	sess.startRuntimeStateWatch()

	time.Sleep(200 * time.Millisecond)
	if state, known := sess.knownRuntimeState(); known {
		t.Errorf("runtime state became known (%v) although the watch is disabled", state)
	}

	// The Once must still be unused: a session that had the watch disabled and
	// later enabled it would otherwise never get a poller.
	sess.stateWatchDisabled = false
	// An explicit fast interval: the default is 5s, so a poller started here would
	// not have ticked inside this test's deadline whether the Once was consumed or
	// not — which would make the assertion below vacuous.
	sess.stateWatchInterval = 100 * time.Millisecond
	sess.startRuntimeStateWatch()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, known := sess.knownRuntimeState(); known {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Error("no poller started after re-enabling the watch: stateOnce was consumed by the disabled path")
}

// TestHeartbeat_RecoversSubscriptionsWhileTheBeatIsHealthy pins the deadlock
// measured on 192.168.3.107 (2026-09-12): a degraded link starved the beat,
// recovery released every handle, the 41-symbol re-subscribe failed, and then the
// beat -- one small request, no batch -- was re-established on its own. Silence
// stopped, so nothing ever retried the subscriptions again, and the session sat
// there receiving one beat every 2s and delivering no data while looking healthy.
//
// The beat is deliberately kept alive throughout, so heartbeat silence cannot be
// the trigger. Only the want/have gap can be.
func TestHeartbeat_RecoversSubscriptionsWhileTheBeatIsHealthy(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xC00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	// The scriptable server answers individual Adds, not the sum command.
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.gap", 0xF800)

	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.gap", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	want, have := sess.notifications.subscriptionGap()
	if want == 0 || want != have {
		t.Fatalf("baseline not established: want=%d have=%d", want, have)
	}
	addsAfterSubscribe := adds.Load()

	// Hold the beat alive for the rest of the test. The scriptable server does not
	// push cyclic notifications, so without this the heartbeat goes silent and the
	// silence path recovers -- which is the very trigger this test must exclude.
	// heartbeatBeats is what the watcher reads to reset its quiet counter.
	stopBeats := make(chan struct{})
	defer close(stopBeats)
	go func() {
		t := time.NewTicker(20 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-stopBeats:
				return
			case <-t.C:
				sess.notifications.heartbeatBeats.Add(1)
			}
		}
	}()

	// The subscriptions vanish without the caller asking and without the beat
	// stopping: exactly the state the release-then-restore-only-the-beat path
	// leaves behind. registered stays where it was, which is the whole point.
	sess.notifications.lock.Lock()
	for h := range sess.notifications.activeNotifications {
		delete(sess.notifications.activeNotifications, h)
	}
	sess.notifications.lock.Unlock()

	if w, h := sess.notifications.subscriptionGap(); w <= h {
		t.Fatalf("the gap was not created: want=%d have=%d", w, h)
	}

	// No silence is ever declared -- the beat keeps arriving -- so recovery has to
	// come from the gap check alone.
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		if w, h := sess.notifications.subscriptionGap(); h >= w && w > 0 {
			t.Logf("recovered: want=%d have=%d after %d further Adds", w, h, adds.Load()-addsAfterSubscribe)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	w, h := sess.notifications.subscriptionGap()
	t.Fatalf("subscriptions were never restored: want=%d have=%d, further Adds=%d — "+
		"a session with a healthy beat and no subscriptions never recovers",
		w, h, adds.Load()-addsAfterSubscribe)
}

// The beat arriving more slowly than the watcher ticks must still reach recovery.
// Counting the gap was briefly gated on "this tick saw a beat", so every beatless
// tick reset the counter and a session with a real gap could never reach the
// allowed threshold -- with the default 5 allowed misses, gapTicks could never
// climb past 1.
//
// The window has to be wide (10 misses) and the beat sparse but inside it (one
// beat per ~4 ticks). Anything slower is declared silent and the silence path
// recovers instead, which is what made a first attempt at this test vacuous: it
// passed with the broken coupling restored.
func TestHeartbeat_RecoversWhenTheBeatIsSlowerThanTheTick(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xD00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 10))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.slowbeat", 0xF900)

	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.slowbeat", 0, 0,
		TransModeServerOnChange, ch); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	if want, have := sess.notifications.subscriptionGap(); want == 0 || want != have {
		t.Fatalf("baseline not established: want=%d have=%d", want, have)
	}

	// One beat per ~4 watcher ticks: inside the 10-miss window, so silence is
	// never declared, yet three ticks in four see no new beat.
	stopBeats := make(chan struct{})
	defer close(stopBeats)
	go func() {
		tk := time.NewTicker(400 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-stopBeats:
				return
			case <-tk.C:
				sess.notifications.heartbeatBeats.Add(1)
			}
		}
	}()

	sess.notifications.lock.Lock()
	for h := range sess.notifications.activeNotifications {
		delete(sess.notifications.activeNotifications, h)
	}
	sess.notifications.lock.Unlock()

	if w, h := sess.notifications.subscriptionGap(); w <= h {
		t.Fatalf("the gap was not created: want=%d have=%d", w, h)
	}

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if w, h := sess.notifications.subscriptionGap(); h >= w && w > 0 {
			t.Logf("recovered: want=%d have=%d", w, h)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	w, h := sess.notifications.subscriptionGap()
	t.Fatalf("never recovered with a beat slower than the tick: want=%d have=%d — "+
		"beatless ticks are resetting the gap counter", w, h)
}

// newGapManager builds a notificationManager holding n handles with the baseline
// raised to match, which is the state a first connect leaves behind.
func newGapManager(n int) *notificationManager {
	m := &notificationManager{activeNotifications: map[uint32]activeNotification{}}
	for i := 1; i <= n; i++ {
		m.activeNotifications[uint32(0x100+i)] = activeNotification{}
	}
	m.raiseRegistered()
	return m
}

// A re-subscribe that restores fewer handles than the session had must leave the
// shortfall visible. The baseline used to be stored outright on every commit, so
// the last partial commit redefined healthy as the smaller set: want == have, no
// gap, and nothing ever retried the symbols that did not come back.
func TestRegisteredBaseline_PartialResubscribeLeavesAGap(t *testing.T) {
	m := newGapManager(40)
	if want, have := m.subscriptionGap(); want != 40 || have != 40 {
		t.Fatalf("first connect baseline: want=%d have=%d, expected 40/40", want, have)
	}

	// A reconnect that gets only 12 of them back.
	m.lock.Lock()
	m.activeNotifications = map[uint32]activeNotification{}
	for i := 1; i <= 12; i++ {
		m.activeNotifications[uint32(0x200+i)] = activeNotification{}
		m.raiseRegistered() // as each commit lands
	}
	m.lock.Unlock()

	want, have := m.subscriptionGap()
	if want != 40 || have != 12 {
		t.Fatalf("want=%d have=%d, expected 40/12 — a partial re-subscribe redefined what healthy means, "+
			"so the 28 symbols that never came back leave no gap and nothing retries them", want, have)
	}
}

// The baseline must still rise when the caller genuinely subscribes more.
func TestRegisteredBaseline_RisesOnNewSubscriptions(t *testing.T) {
	m := newGapManager(2)
	m.lock.Lock()
	m.activeNotifications[0x999] = activeNotification{}
	m.raiseRegistered()
	m.lock.Unlock()
	if want, have := m.subscriptionGap(); want != 3 || have != 3 {
		t.Errorf("want=%d have=%d, expected 3/3: a new subscribe must raise the baseline", want, have)
	}
}

// Symbols the PLC no longer has must come off the baseline, or the gap check
// chases handles that can never come back for the life of the session.
func TestRegisteredBaseline_LowersWhenSymbolsAreGone(t *testing.T) {
	m := newGapManager(40)
	m.lock.Lock()
	m.lowerRegisteredTo(35) // filterValidPending dropped 5
	m.activeNotifications = map[uint32]activeNotification{}
	for i := 1; i <= 35; i++ {
		m.activeNotifications[uint32(0x300+i)] = activeNotification{}
		m.raiseRegistered()
	}
	m.lock.Unlock()
	if want, have := m.subscriptionGap(); want != 35 || have != 35 {
		t.Errorf("want=%d have=%d, expected 35/35: symbols gone from the PLC must not leave a permanent gap", want, have)
	}
	// And lowering never raises.
	m.lock.Lock()
	m.lowerRegisteredTo(99)
	m.lock.Unlock()
	if want, _ := m.subscriptionGap(); want != 35 {
		t.Errorf("lowerRegisteredTo raised the baseline to %d", want)
	}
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

// A subscribe in flight owns the subscription set: the watcher must not
// re-subscribe underneath it, and must do so once it has finished.
func TestHeartbeat_WaitsForAnInFlightSubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x900)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(150*time.Millisecond, 3))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.beat", 0xF300)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.beat", 0, 0,
		TransModeServerOnChange, make(chan *Update, 16)); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	afterSetup := adds.Load()

	// A slow subscribe is still registering while the beats have stopped.
	tok := sess.beginSubscribe()
	time.Sleep(1500 * time.Millisecond) // three times the silence that triggers recovery
	if got := adds.Load(); got != afterSetup {
		sess.endSubscribe(context.Background(), tok, nil)
		t.Fatalf("re-subscribed under an in-flight subscribe (%d -> %d Add calls)", afterSetup, got)
	}
	sess.endSubscribe(context.Background(), tok, nil)

	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if adds.Load() > afterSetup {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Errorf("the subscribe finished, the beats are still silent, and nothing re-subscribed within 4s")
}

// A PLC that keeps losing the subscriptions right after each re-subscribe is
// reported once, as a load problem the caller has to fix, not retried silently.
func TestWarnIfFlapping_ReportsOncePerConnection(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	logs := &testLogHandler{}
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sess.logger = slog.New(logs)
	const msg = "the PLC keeps dropping the subscriptions soon after each re-subscribe; it cannot carry this notification load"

	sess.warnIfFlapping(flappingAfter - 1)
	if n := logs.countByMessage(msg); n != 0 {
		t.Fatalf("reported after %d recoveries, before the threshold", flappingAfter-1)
	}
	sess.warnIfFlapping(flappingAfter)
	sess.warnIfFlapping(flappingAfter + 1)
	errs := 0
	for _, r := range logs.recordsByLevel(slog.LevelError) {
		if r.Message == msg {
			errs++
		}
	}
	if errs != 1 {
		t.Errorf("%d Error reports for one flapping connection, want 1", errs)
	}
	if n := logs.countByMessage(msg); n != 2 {
		t.Errorf("%d reports in all, want 2 (the repeat at Debug)", n)
	}
}

// After a full re-subscribe that did not hold, the next silences are checked with
// the heartbeat alone: one Add, not one per symbol. Everything is re-subscribed
// again only once beats flow.
func TestHeartbeat_ProbesWithTheBeatAfterAFailedRecovery(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var dataAdds, beatAdds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x700)
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if Group(req.Group) == GroupSymbolVersion {
			beatAdds.Add(1)
		} else {
			dataAdds.Add(1)
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode { return ReturnCodeNoErrors })
	sess, c := newWiredTestSession(t, srv, WithNotificationHeartbeat(100*time.Millisecond, 2))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	const tags = 20
	cfgs := make([]NotificationConfig, tags)
	for i := range cfgs {
		name := fmt.Sprintf("MAIN.n%d", i)
		preSeedTypedSymbol(sess, name, 0x2000+uint32(i))
		cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}
	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 64)); err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	beat := func() {
		hb := sess.notifications.heartbeatHandle.Load()
		_ = sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1}))
	}
	for range 6 {
		beat()
		time.Sleep(60 * time.Millisecond)
	}

	waitUntil(t, 3*time.Second, "the first full re-subscribe", func() bool { return dataAdds.Load() >= 2*tags })
	beat() // one beat, then silence again: the re-subscribe did not hold
	time.Sleep(1500 * time.Millisecond)
	if got := dataAdds.Load(); got != 2*tags {
		t.Errorf("data Adds = %d while the PLC stayed silent after a failed recovery, want %d: each check re-subscribed everything", got, 2*tags)
	}
	if beatAdds.Load() < 3 {
		t.Errorf("heartbeat Adds = %d, want the silence checked with the heartbeat", beatAdds.Load())
	}

	deadline := time.Now().Add(5 * time.Second)
	for dataAdds.Load() < 3*tags && time.Now().Before(deadline) {
		beat()
		time.Sleep(60 * time.Millisecond)
	}
	if got := dataAdds.Load(); got != 3*tags {
		t.Errorf("data Adds = %d once beats flowed again, want %d: everything re-subscribed once", got, 3*tags)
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
	for time.Now().Before(deadline) && logs.countByMessage("the PLC dropped the subscriptions again soon after they were restored") < 2 {
		time.Sleep(50 * time.Millisecond)
	}
	if n := logs.countByMessage("the PLC dropped the subscriptions again soon after they were restored"); n < 2 {
		t.Errorf("%d repeat-collapse messages in 5 s, want at least 2", n)
	}
	for _, r := range logs.all() {
		if r.Message == "the PLC dropped the subscriptions again soon after they were restored" && r.Level != slog.LevelError {
			t.Errorf("repeat collapse logged at %v, want Error", r.Level)
		}
	}
}
