package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Subscribe-race regressions: the PLC handle exists when AddDeviceNotification returns, so a first
// sample can precede activeNotifications binding it: dropped (fatal for static symbols) or reaped.

// preSeedTypedSymbol caches a symbol with a non-zero handle so getSymbol skips GetHandleByName;
// INT/2 parses against a nil datatypes map.
func preSeedTypedSymbol(sess *Session, name string, handle uint32) *symbol {
	sym := &symbol{
		FullName: name,
		Name:     name,
		DataType: "INT",
		Length:   2,
		Handle:   handle,
	}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(name)] = sym
	sess.cache.lock.Unlock()
	return sym
}

func intSample(v uint16) []byte {
	b := make([]byte, 2)
	binary.LittleEndian.PutUint16(b, v)
	return b
}

// ageOpenSubscribe backdates an open subscribe's start by age (negative), standing in for an
// RPC that has been in flight for a long time without waiting for one.
func ageOpenSubscribe(sess *Session, tok subscribeToken, age time.Duration) {
	sess.notifications.openMu.Lock()
	defer sess.notifications.openMu.Unlock()
	sess.notifications.openSubscribes[tok] = monoAt(age)
}

// earlySampleCount reports how many handles currently hold a buffered sample.
func earlySampleCount(sess *Session) int {
	sess.notifications.earlyMu.Lock()
	defer sess.notifications.earlyMu.Unlock()
	return len(sess.notifications.earlySamples)
}

// TestSubscribeRace_EarlySampleReplayedAfterCommit drives the exact ordering
// that loses a static symbol: the PLC emits the first (and, for a constant,
// only) sample while AddDeviceNotification is still in flight. The sample
// must be buffered and replayed once the handle is committed, not dropped.
func TestSubscribeRace_EarlySampleReplayedAfterCommit(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var deleted atomic.Int32
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deleted.Add(1)
		return ReturnCodeNoErrors
	})

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.sMachineName", 0xC0DE)

	const plcHandle = 0x1234
	var addSeen atomic.Int32
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		// Only the caller's subscription gets plcHandle and the early sample; the heartbeat (registered
		// first) gets another handle, as a real PLC would.
		if addSeen.Add(1); Group(req.Group) == GroupSymbolVersion {
			return addNotifResponse{Handle: plcHandle + 0x100}
		}
		// Fire the sample BEFORE the Add response goes back on the wire, so
		// the commit into activeNotifications cannot have happened yet.
		if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(plcHandle, 0, intSample(4242))); err != nil {
			t.Errorf("drivePacket from Add handler: %v", err)
		}
		return addNotifResponse{Handle: plcHandle}
	})

	ch := make(chan *Update, 4)
	handle, err := sess.AddSymbolNotification(context.Background(), "MAIN.sMachineName", 0, 0, TransModeServerOnChange, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}
	if handle != plcHandle {
		t.Fatalf("handle = 0x%X, want 0x%X", handle, plcHandle)
	}

	select {
	case u := <-ch:
		if u.Value != "4242" {
			t.Errorf("Update.Value = %q, want %q", u.Value, "4242")
		}
		if u.Variable != "MAIN.sMachineName" {
			t.Errorf("Update.Variable = %q, want %q", u.Variable, "MAIN.sMachineName")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("early sample never delivered: buffered sample was not replayed after commit")
	}

	if got := deleted.Load(); got != 0 {
		t.Errorf("Delete RPC calls = %d, want 0 (our own in-flight handle must never be reaped)", got)
	}
	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples after commit = %d, want 0", got)
	}
}

// TestSubscribeRace_BatchOnSumUnsupportedPLC reproduces TC2: no sum command, so one Add per
// symbol and the batch outlasts subscribeRaceWindow. Every early sample must survive and no
// handle may be reaped.
func TestSubscribeRace_BatchOnSumUnsupportedPLC(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var deleted atomic.Int32
	var deletedHandles []uint32
	var delMu sync.Mutex
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		delMu.Lock()
		deletedHandles = append(deletedHandles, h)
		delMu.Unlock()
		deleted.Add(1)
		return ReturnCodeNoErrors
	})
	// 40ms per Add over 5 symbols puts the batch well past the 100ms window.
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 40*time.Millisecond)

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	// Mark sum unsupported as TC2 does (0x0701 on group 0xF085): SumAddDeviceNotification degrades to
	// one Add per symbol, so the batch outlasts the race window.
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}

	const symbolCount = 5
	names := make([]string, symbolCount)
	configs := make([]NotificationConfig, symbolCount)
	for i := range names {
		names[i] = "MAIN.tag" + string(rune('A'+i))
		preSeedTypedSymbol(sess, names[i], uint32(0xC000+i))
		configs[i] = NotificationConfig{SymbolName: names[i], TransmissionMode: TransModeServerOnChange}
	}

	var nextHandle atomic.Uint32
	nextHandle.Store(0x100)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		h := nextHandle.Add(1)
		// Every symbol emits its one sample immediately, before its own Add
		// response is even sent — the worst case of the race.
		if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(h, 0, intSample(uint16(h)))); err != nil {
			t.Errorf("drivePacket from Add handler: %v", err)
		}
		return addNotifResponse{Handle: h}
	})

	ch := make(chan *Update, 2*symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil {
			t.Fatalf("results[%d] (%s) Skipped = %v", i, names[i], r.Skipped)
		}
		if r.Error != ReturnCodeNoErrors {
			t.Fatalf("results[%d] (%s) Error = 0x%X", i, names[i], uint32(r.Error))
		}
	}

	got := make(map[string]string, symbolCount)
	deadline := time.After(3 * time.Second)
	for len(got) < symbolCount {
		select {
		case u := <-ch:
			got[u.Variable] = u.Value
		case <-deadline:
			t.Fatalf("delivered %d/%d symbols, want all; missing early samples were dropped: got=%v", len(got), symbolCount, got)
		}
	}
	for _, name := range names {
		if _, ok := got[name]; !ok {
			t.Errorf("no Update for %s", name)
		}
	}

	// Give any scheduled reaper goroutine time to fire before asserting.
	time.Sleep(200 * time.Millisecond)
	if n := deleted.Load(); n != 0 {
		delMu.Lock()
		handles := append([]uint32(nil), deletedHandles...)
		delMu.Unlock()
		t.Errorf("Delete RPC calls = %d, want 0 (reaper deleted live subscriptions): handles=%v", n, handles)
	}
}

// TestSubscribeRace_BatchBindsEachHandleBeforeNextAdd pins the per-item bind: on a PLC rejecting
// the sum command each handle must be in activeNotifications before fallbackWindow more Adds go
// out; binding at batch end leaves early handles unrecognizable while the PLC streams into them.
func TestSubscribeRace_BatchBindsEachHandleBeforeNextAdd(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}

	const symbolCount = 3 * fallbackWindow
	names := make([]string, symbolCount)
	configs := make([]NotificationConfig, symbolCount)
	for i := range names {
		names[i] = "MAIN.bind" + string(rune('A'+i))
		preSeedTypedSymbol(sess, names[i], uint32(0xD000+i))
		configs[i] = NotificationConfig{SymbolName: names[i], TransmissionMode: TransModeServerOnChange}
	}

	// Adds run fallbackWindow at a time, so handles follow request arrival order; the guarantee is
	// per item: item i is bound before the Add for item i+fallbackWindow is sent.
	var mu sync.Mutex
	handleOf := make(map[int]uint32) // batch index -> handle the PLC gave it
	var unboundAtNextAdd []uint32
	var nextHandle atomic.Uint32
	nextHandle.Store(0x200)

	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		h := nextHandle.Add(1)
		idx := int(req.Offset) - 0xD000
		if idx < 0 || idx >= symbolCount {
			return addNotifResponse{Handle: h} // the session's own subscriptions
		}
		mu.Lock()
		var due []uint32
		for j := 0; j <= idx-fallbackWindow; j++ {
			if hj, ok := handleOf[j]; ok {
				due = append(due, hj)
			}
		}
		handleOf[idx] = h
		mu.Unlock()
		sess.notifications.lock.Lock()
		for _, hj := range due {
			if _, ok := sess.notifications.activeNotifications[hj]; !ok {
				unboundAtNextAdd = append(unboundAtNextAdd, hj)
			}
		}
		sess.notifications.lock.Unlock()
		return addNotifResponse{Handle: h}
	})

	ch := make(chan *Update, 4*symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Fatalf("results[%d] (%s): Skipped=%v Error=0x%X", i, names[i], r.Skipped, uint32(r.Error))
		}
	}
	if len(unboundAtNextAdd) != 0 {
		t.Errorf("handles still unbound %d Adds later: %v", fallbackWindow, unboundAtNextAdd)
	}

	sess.notifications.lock.Lock()
	active := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if active != symbolCount {
		t.Errorf("activeNotifications = %d, want %d", active, symbolCount)
	}
}

// TestSubscribeRace_PlainSymbolReloadDoesNotStrandBatch: an epoch bump alone is not evidence of a
// stranded batch; a parallel LoadSymbols/RefreshSymbols advances it without touching
// activeNotifications. Teardown must key on an actual notification sweep, not the epoch, or a
// working subscription is destroyed by an unrelated cache refresh.
func TestSubscribeRace_PlainSymbolReloadDoesNotStrandBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}

	const symbolCount = fallbackWindow + 2
	names := make([]string, symbolCount)
	configs := make([]NotificationConfig, symbolCount)
	for i := range names {
		names[i] = "MAIN.plain" + string(rune('A'+i))
		preSeedTypedSymbol(sess, names[i], uint32(0xC100+i))
		configs[i] = NotificationConfig{SymbolName: names[i], TransmissionMode: TransModeServerOnChange}
	}

	var deletedMu sync.Mutex
	var deleted []uint32
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		deletedMu.Lock()
		deleted = append(deleted, h)
		deletedMu.Unlock()
		return ReturnCodeNoErrors
	})

	var nextHandle atomic.Uint32
	nextHandle.Store(0x800)
	var adds atomic.Int32
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		// A concurrent LoadSymbols lands after the first commit: epoch moves,
		// activeNotifications is untouched.
		if adds.Add(1) == 1+fallbackWindow { // item 0 is bound before this Add is sent
			sess.bumpEpoch()
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})

	ch := make(chan *Update, symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}

	// Item 0 was committed before the bump and not swept: it stays a success. Later items are refused
	// because their symbol handles came from the pre-reload cache.
	if results[0].Skipped != nil {
		t.Errorf("results[0] (%s) Skipped = %v; a plain symbol reload strands nothing", names[0], results[0].Skipped)
	}
	if results[0].Handle == 0 {
		t.Errorf("results[0] (%s) has no handle despite committing", names[0])
	}

	sess.notifications.lock.Lock()
	_, stillBound := sess.notifications.activeNotifications[results[0].Handle]
	sess.notifications.lock.Unlock()
	if !stillBound {
		t.Errorf("handle %d is no longer bound; the batch unwound a live subscription", results[0].Handle)
	}
	deletedMu.Lock()
	releasedFirst := slices.Contains(deleted, results[0].Handle)
	deletedMu.Unlock()
	if releasedFirst {
		t.Errorf("handle %d was released PLC-side; the caller still holds it", results[0].Handle)
	}
}

// TestOrphanReaperArmedAfterAbortedBatch: an Add whose reply is lost may leave a PLC registration
// with a handle we never learned; only the orphan reaper can clean it once it streams. The reaper
// must be armed once an aborted batch returns: while the subscribe window is open an unknown
// handle is presumed ours and buffered instead.
func TestOrphanReaperArmedAfterAbortedBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}

	var deletedMu sync.Mutex
	var deleted []uint32
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		deletedMu.Lock()
		deleted = append(deleted, h)
		deletedMu.Unlock()
		return ReturnCodeNoErrors
	})

	const symbolCount = 3
	configs := make([]NotificationConfig, symbolCount)
	for i := range configs {
		name := fmt.Sprintf("MAIN.reaped%d", i)
		preSeedTypedSymbol(sess, name, uint32(0xD600+i))
		configs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}

	var adds atomic.Int32
	var nextHandle atomic.Uint32
	nextHandle.Store(0xC00)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		if adds.Add(1) == 2 {
			// Answer after the caller's deadline: the PLC created a registration whose reply was never used,
			// leaving an unknown handle behind.
			time.Sleep(600 * time.Millisecond)
		}
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	ch := make(chan *Update, symbolCount)
	if _, err := sess.AddSymbolNotifications(ctx, configs, ch); err == nil {
		t.Fatal("batch unexpectedly succeeded; the abort this test needs did not happen")
	}

	// The caller stopped waiting, not the add: the window shuts once the add
	// ends, or the sample below is buffered as "probably ours" for ever.
	for deadline := time.Now().Add(2 * time.Second); openSubscribeCount(sess) != 0 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Fatalf("open subscribes = %d after the add ended; the reaper is still disabled", n)
	}
	// Past the trailing race window too.
	time.Sleep(subscribeRaceWindow + 50*time.Millisecond)

	// The PLC streams the handle nobody recorded.
	const unknown = 0xC0FF
	if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(unknown, 0, intSample(1))); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		deletedMu.Lock()
		seen := slices.Contains(deleted, unknown)
		deletedMu.Unlock()
		if seen || time.Now().After(deadline) {
			if !seen {
				t.Errorf("handle 0x%X was never reaped; an Add whose reply was lost would stay registered on the PLC", unknown)
			}
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestSubscribeRace_ConnectionDropsMidBatch: the link drops after two Adds on a sum-unsupported
// PLC. Every config must get a verdict, none may claim success without a handle, and reported
// successes must match what is bound; results must not lie about the transport being alive.
func TestSubscribeRace_ConnectionDropsMidBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	// Don't let the drop spawn a reconnect that races the assertions.
	c.SetOnDrop(nil)

	const symbolCount = 5
	names := make([]string, symbolCount)
	configs := make([]NotificationConfig, symbolCount)
	for i := range names {
		names[i] = "MAIN.drop" + string(rune('A'+i))
		preSeedTypedSymbol(sess, names[i], uint32(0xF000+i))
		configs[i] = NotificationConfig{SymbolName: names[i], TransmissionMode: TransModeServerOnChange}
	}

	var nextHandle atomic.Uint32
	nextHandle.Store(0x400)
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	// Answer two Adds, then vanish mid-request on the third.
	srv.dropConnAfter(CommandIDAddDeviceNotification, 3)

	ch := make(chan *Update, symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	// An error is acceptable here and so is nil — what matters is the results.
	t.Logf("AddSymbolNotifications returned err=%v", err)

	if len(results) != symbolCount {
		t.Fatalf("results len = %d, want %d", len(results), symbolCount)
	}
	successes := 0
	for i, r := range results {
		switch {
		case r.Skipped != nil:
			// fine: refused, with the handle surfaced if the PLC made one
		case r.Error != ReturnCodeNoErrors:
			// fine: PLC-side rejection
		case r.Handle != 0:
			successes++
		default:
			t.Errorf("results[%d] (%s) is a zero value: no verdict was recorded for it", i, names[i])
		}
	}

	sess.notifications.lock.Lock()
	bound := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if successes != bound {
		t.Errorf("reported %d successes but %d handles are bound — the result set does not match reality", successes, bound)
	}
	t.Logf("after mid-batch link loss: %d reported success, %d bound", successes, bound)

	// The subscribe window must have closed despite the failure, or the orphan
	// reaper stays disabled for the life of the session.
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0 after the batch returned", n)
	}
}

// TestSubscribeRace_ConnectionDropsMidBatchAtScale pins the cost at field size: a dead transport
// is not marked dead (only Client.Close sets tx.disconnected; listen's drop path fires ondrop), so
// each remaining Add waits out its own timeout, holding the subscribe window open and the reaper
// off for a long time.
func TestSubscribeRace_ConnectionDropsMidBatchAtScale(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv, WithRequestTimeout(300*time.Millisecond))
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	c.SetOnDrop(nil)

	const symbolCount = 40
	configs := make([]NotificationConfig, symbolCount)
	for i := range configs {
		name := fmt.Sprintf("MAIN.scale%02d", i)
		preSeedTypedSymbol(sess, name, uint32(0xA000+i))
		configs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}

	var nextHandle atomic.Uint32
	nextHandle.Store(0x500)
	var adds atomic.Int32
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	// Die after the third Add: 37 requests still to go.
	srv.dropConnAfter(CommandIDAddDeviceNotification, 3)

	ch := make(chan *Update, symbolCount)
	start := time.Now()
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	elapsed := time.Since(start)
	t.Logf("40-symbol batch with the link dying at Add 3: took %v, err=%v (answered Adds=%d)",
		elapsed.Round(time.Millisecond), err, adds.Load())

	if len(results) != symbolCount {
		t.Fatalf("results len = %d, want %d", len(results), symbolCount)
	}
	successes, transportFailures, other := 0, 0, 0
	for _, r := range results {
		switch {
		case r.Skipped != nil && errors.Is(r.Skipped, ErrNotificationTransportFailure):
			transportFailures++
		case r.Skipped != nil:
			other++
		case r.Handle != 0 && r.Error == ReturnCodeNoErrors:
			successes++
		default:
			other++
		}
	}
	t.Logf("verdicts: %d success, %d transport-failure, %d other", successes, transportFailures, other)

	// The batch must give up once the transport is confirmed dead, not wait out a timeout per
	// remaining symbol: with a 300ms timeout an honest abort takes well under a second.
	if elapsed > 5*time.Second {
		t.Errorf("batch took %v after the link died — it is timing out per symbol instead of aborting", elapsed)
	}
	// A link failure must not be reported as a PLC-side rejection.
	if transportFailures == 0 {
		t.Errorf("no entry reported ErrNotificationTransportFailure; %d 'other' verdicts hide a link failure as something else", other)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0", n)
	}
}

// TestSubscribeFallback_AMSRouterErrorAbortsBatch: the router stays up but refuses every request
// (TwinCAT in CONFIG: port 851 gone, AMS ErrorCode 0x06). That must not be recorded as a per-item
// PLC verdict (Skipped == nil means Error carries the PLC return code, cmd_sum.go); it must surface
// as ErrNotificationTransportFailure, the retry signal.
func TestSubscribeFallback_AMSRouterErrorAbortsBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	// No heartbeat: its Add would take one of the router's allowed slots.
	sess, c := newWiredTestSession(t, srv, WithRequestTimeout(300*time.Millisecond), WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	c.SetOnDrop(nil)

	const symbolCount = 40
	configs := make([]NotificationConfig, symbolCount)
	for i := range configs {
		name := fmt.Sprintf("MAIN.router%02d", i)
		preSeedTypedSymbol(sess, name, uint32(0xB000+i))
		configs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}

	var nextHandle atomic.Uint32
	nextHandle.Store(0x500)
	var adds atomic.Int32
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		adds.Add(1)
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	// Items 0-2 get handles; from item 3 on, the router refuses. Sticky, as
	// CONFIG mode is.
	srv.amsErrorAfter(CommandIDAddDeviceNotification, 4, ReturnCodeGlobalTargetPortNotFound)

	ch := make(chan *Update, symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	// The entries stay requested and are retried; the caller sees the refusal
	// per item, and an error only when nothing was accepted.
	if err != nil {
		t.Errorf("AddSymbolNotifications returned %v; a refusal mid-batch is reported per item", err)
	}
	if len(results) != symbolCount {
		t.Fatalf("results len = %d, want %d", len(results), symbolCount)
	}
	successes, transportFailures, routerCodeAsVerdict, other := 0, 0, 0, 0
	for _, r := range results {
		switch {
		case r.Skipped != nil && errors.Is(r.Skipped, ErrNotificationTransportFailure):
			transportFailures++
		case r.Skipped == nil && r.Error == ReturnCodeGlobalTargetPortNotFound:
			routerCodeAsVerdict++
		case r.Skipped == nil && r.Handle != 0 && r.Error == ReturnCodeNoErrors:
			successes++
		default:
			other++
		}
	}
	t.Logf("verdicts: %d success, %d transport-failure, %d router-code-as-device-verdict, %d other",
		successes, transportFailures, routerCodeAsVerdict, other)

	// The load-bearing assertion: a router code must never be presented as a
	// per-item PLC verdict.
	if routerCodeAsVerdict != 0 {
		t.Errorf("%d items report the router's 0x06 as a PLC verdict (Skipped == nil), want 0", routerCodeAsVerdict)
	}
	if successes != 3 {
		t.Errorf("successes = %d, want 3", successes)
	}
	if transportFailures != symbolCount-3 {
		t.Errorf("transport failures = %d, want %d", transportFailures, symbolCount-3)
	}
	if other != 0 {
		t.Errorf("%d items have a verdict that is none of the three expected shapes", other)
	}
	// The batch must stop issuing requests at the first refusal instead of
	// sending all 40 against a router that has already said no.
	if got := adds.Load(); got < 4 || got > 3+fallbackWindow {
		t.Errorf("stub answered %d Adds, want 4 to %d (the refused one plus what was in flight) — the batch carried on past the first router refusal", got, 3+fallbackWindow)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0", n)
	}
}

// TestOrphanDeleteAbortReason covers the reaper's last-moment guards directly. Holding the
// subscribe window open and asserting no Delete would pass for the wrong reason: dispatch takes
// the buffer branch and never reaches the reaper.
func TestOrphanDeleteAbortReason(t *testing.T) {
	tests := []struct {
		name       string
		setup      func(sess *Session)
		wantAbort  bool
		wantReason string
	}{
		{
			name:      "unknown handle, nothing in flight",
			setup:     func(*Session) {},
			wantAbort: false,
		},
		{
			name: "handle reappeared in activeNotifications",
			setup: func(sess *Session) {
				sess.notifications.lock.Lock()
				sess.notifications.activeNotifications[0x4242] = activeNotification{Sym: &symbol{FullName: "MAIN.x"}}
				sess.notifications.lock.Unlock()
			},
			wantAbort:  true,
			wantReason: "reappeared",
		},
		{
			name: "a subscribe is in flight",
			setup: func(sess *Session) {
				sess.beginSubscribe()
			},
			wantAbort:  true,
			wantReason: "in flight",
		},
		{
			name: "a wedged subscribe does not disable the reaper",
			setup: func(sess *Session) {
				tok := sess.beginSubscribe()
				mgr := sess.notifications
				mgr.openMu.Lock()
				mgr.openSubscribes[tok] = monoAt(-subscribeRaceMaxOpen - time.Second)
				mgr.openMu.Unlock()
			},
			wantAbort: false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := newNotifTestSession()
			tt.setup(sess)
			reason, abort := sess.orphanDeleteAbortReason(0x4242)
			if abort != tt.wantAbort {
				t.Fatalf("abort = %v, want %v (reason %q)", abort, tt.wantAbort, reason)
			}
			if tt.wantReason != "" && !strings.Contains(reason, tt.wantReason) {
				t.Errorf("reason = %q, want it to mention %q", reason, tt.wantReason)
			}
		})
	}
}

// TestOrphanDelete_BuffersRatherThanReapsWhileSubscribing keeps the behavioral
// half of what the old test was really checking: with a subscribe in flight an
// unknown sample is parked, so the reaper is never even consulted.
func TestOrphanDelete_BuffersRatherThanReapsWhileSubscribing(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	var deleted atomic.Int32
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deleted.Add(1)
		return ReturnCodeNoErrors
	})

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	// Stale timestamp: the old 100ms-window guard alone would let the reaper through.
	sess.notifications.lastSubscribeNs.Store(monoAt(-time.Second))
	sess.beginSubscribe()

	if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(0x7777, 0, intSample(1))); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}

	time.Sleep(200 * time.Millisecond)
	if got := deleted.Load(); got != 0 {
		t.Errorf("Delete RPC calls = %d, want 0 while a subscribe is in flight", got)
	}
	if got := earlySampleCount(sess); got != 1 {
		t.Errorf("buffered samples = %d, want 1 (the sample must be parked, not dropped)", got)
	}
}

// TestSubscribeRace_UncommittedSamplesDiscarded: when the subscribe that
// opened the window commits nothing (PLC rejected the item), the parked
// sample must be discarded rather than retained. A genuinely leaked handle
// keeps firing and its next sample takes the orphan path normally.
func TestSubscribeRace_UncommittedSamplesDiscarded(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.rejected", 0xC0DE)

	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(0x555, 0, intSample(7))); err != nil {
			t.Errorf("drivePacket from Add handler: %v", err)
		}
		return addNotifResponse{Error: ReturnCodeDeviceInvalidParam}
	})

	ch := make(chan *Update, 1)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.rejected", 0, 0, TransModeServerOnChange, ch); err == nil {
		t.Fatal("AddSymbolNotification: err = nil, want PLC rejection")
	}

	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples after failed subscribe = %d, want 0", got)
	}
	select {
	case u := <-ch:
		t.Errorf("unexpected Update %+v for a handle that was never committed", u)
	default:
	}
}

// TestReplayEarlySamples_LeavesUnboundHandleParked: a handle absent from activeNotifications
// stays buffered: its commit may still arrive, and dispatching it would schedule an orphan delete
// on a handle we may be about to own. endSubscribe's discard clears it, not replay.
func TestReplayEarlySamples_LeavesUnboundHandleParked(t *testing.T) {
	sess := newNotifTestSession()
	sess.lifecycle.ctx, sess.lifecycle.shutdown = context.WithCancel(context.Background())
	defer sess.lifecycle.shutdown()
	// Keep the reaper out: it needs a client, which this session has none of.
	sess.beginSubscribe()

	sess.bufferEarlySample(context.Background(), 0x42, 0, intSample(9))
	if got := earlySampleCount(sess); got != 1 {
		t.Fatalf("buffered samples = %d, want 1", got)
	}

	sess.replayEarlySamples(context.Background(), []uint32{0x42})

	if got := earlySampleCount(sess); got != 1 {
		t.Errorf("buffered samples after replaying an unbound handle = %d, want 1 (must stay parked)", got)
	}
}

// TestBufferEarlySample_SelfHealsWhenCommitLandedFirst guards the lost static-symbol sample:
// dispatchSample releases notifications.lock before buffering, so commit and replay can both
// finish in that gap and strand the sample. Buffering re-checks and delivers it itself; the test
// binds the handle first to build that state.
func TestBufferEarlySample_SelfHealsWhenCommitLandedFirst(t *testing.T) {
	sess := newNotifTestSession()
	sess.lifecycle.ctx, sess.lifecycle.shutdown = context.WithCancel(context.Background())
	defer sess.lifecycle.shutdown()
	sess.beginSubscribe()

	const handle = 0x99
	sym := preSeedTypedSymbol(sess, "MAIN.sStaticName", 0xC0DE)
	ch := make(chan *Update, 2)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.lock.Unlock()

	sess.bufferEarlySample(context.Background(), handle, 0, intSample(1234))

	select {
	case u := <-ch:
		if u.Value != "1234" {
			t.Errorf("Update.Value = %q, want %q", u.Value, "1234")
		}
		if u.Variable != "MAIN.sStaticName" {
			t.Errorf("Update.Variable = %q, want %q", u.Variable, "MAIN.sStaticName")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sample never delivered: buffering did not notice the handle was already bound")
	}
	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples = %d, want 0 (the sample must be consumed, not left parked)", got)
	}
}

// TestEndSubscribe_DiscardIsAtomicWithDecrement: a subscribe that begins while
// another is finishing must keep its buffered sample. The decrement and the
// discard have to be one critical section, or the newcomer's sample is wiped by
// the outgoing call.
func TestEndSubscribe_DiscardIsAtomicWithDecrement(t *testing.T) {
	sess := newNotifTestSession()
	ctx := context.Background()

	first := sess.beginSubscribe()
	second := sess.beginSubscribe()
	sess.bufferEarlySample(ctx, 0x1, 0, intSample(1))

	// First subscribe finishes: still one in flight, so nothing may be dropped.
	sess.endSubscribe(ctx, first, nil)
	if got := earlySampleCount(sess); got != 1 {
		t.Fatalf("buffered samples = %d, want 1 while a subscribe is still in flight", got)
	}

	// Last one finishes with nothing committed: now the parked sample goes.
	sess.endSubscribe(ctx, second, nil)
	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples = %d, want 0 after the last subscribe finished", got)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0", n)
	}
}

// TestEndSubscribe_DiscardIsAtomicWithDecrement_Concurrent: closing a subscribe and deciding
// what to discard must be one critical section, or an outgoing endSubscribe wipes a newcomer's
// buffered sample. Ordering is forced, not raced: a raced version passed with the section split
// three ways, since the outgoing side nearly always won with an empty buffer.
func TestEndSubscribe_DiscardIsAtomicWithDecrement_Concurrent(t *testing.T) {
	ctx := context.Background()

	sess := newNotifTestSession()
	outgoing := sess.beginSubscribe()

	buffered := make(chan struct{})
	var newcomer subscribeToken
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		// Only start closing once the newcomer's sample is parked — the state in
		// which discarding it would be a bug.
		<-buffered
		sess.endSubscribe(ctx, outgoing, nil)
	}()
	go func() {
		defer wg.Done()
		newcomer = sess.beginSubscribe()
		sess.bufferEarlySample(ctx, 0x2, 0, intSample(7))
		close(buffered)
	}()
	wg.Wait()

	// The newcomer's window is still open, so its sample must still be there.
	if got := earlySampleCount(sess); got != 1 {
		t.Fatalf("buffered samples = %d, want 1 — the outgoing endSubscribe discarded a sample belonging to a window that was still open", got)
	}
	sess.endSubscribe(ctx, newcomer, nil)
	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples = %d, want 0 once nothing is in flight", got)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0", n)
	}
}

// TestBufferEarlySample_BoundEnforced: the buffer is capped so a flood of
// unknown handles during a subscribe cannot grow it without limit.
func TestBufferEarlySample_BoundEnforced(t *testing.T) {
	sess := newNotifTestSession()
	sess.beginSubscribe()

	for i := 0; i < earlySampleMaxHandles+16; i++ {
		sess.bufferEarlySample(context.Background(), uint32(i), 0, intSample(uint16(i)))
	}
	if got := earlySampleCount(sess); got != earlySampleMaxHandles {
		t.Errorf("buffered samples = %d, want %d (cap)", got, earlySampleMaxHandles)
	}

	// A handle already in the buffer is still updatable at the cap.
	sess.bufferEarlySample(context.Background(), 0, 0, intSample(0xBEEF))
	sess.notifications.earlyMu.Lock()
	s, ok := sess.notifications.earlySamples[0]
	sess.notifications.earlyMu.Unlock()
	if !ok {
		t.Fatal("handle 0 missing from buffer")
	}
	if v := binary.LittleEndian.Uint16(s.content); v != 0xBEEF {
		t.Errorf("buffered content = 0x%X, want 0xBEEF (latest sample wins)", v)
	}
}

// TestBufferEarlySample_CopiesContent: the buffer outlives the dispatch call,
// so it must not alias the caller's slice.
func TestBufferEarlySample_CopiesContent(t *testing.T) {
	sess := newNotifTestSession()

	content := intSample(1)
	sess.bufferEarlySample(context.Background(), 0x11, 0, content)
	binary.LittleEndian.PutUint16(content, 0xFFFF)

	sess.notifications.earlyMu.Lock()
	s := sess.notifications.earlySamples[0x11]
	sess.notifications.earlyMu.Unlock()
	if v := binary.LittleEndian.Uint16(s.content); v != 1 {
		t.Errorf("buffered content = %d, want 1 (buffer aliases caller slice)", v)
	}
}

// TestSubscribeRaceActive covers the two independent triggers and the negative case. Cases go
// through beginSubscribe, not the raw counter, so a case claiming an open subscribe really has one
// (an out-of-band counter raise once hit a fail-open branch returning true).
func TestSubscribeRaceActive(t *testing.T) {
	tests := []struct {
		name      string
		openAt    *time.Duration // when an open subscribe began, nil = none open
		lastSubAt time.Duration  // relative to now, used only when nothing is open
		want      bool
	}{
		{name: "in flight, recently opened", openAt: durPtr(-time.Second), want: true},
		{name: "in flight, opened just inside the cap", openAt: durPtr(-subscribeRaceMaxOpen + 5*time.Second), want: true},
		{name: "in flight, wedged past the cap", openAt: durPtr(-subscribeRaceMaxOpen - time.Second), want: false},
		{name: "idle, recent subscribe", lastSubAt: 0, want: true},
		{name: "idle, stale subscribe", lastSubAt: -time.Second, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := newNotifTestSession()
			if tt.openAt != nil {
				tok := sess.beginSubscribe()
				ageOpenSubscribe(sess, tok, *tt.openAt)
			}
			sess.notifications.lastSubscribeNs.Store(monoAt(tt.lastSubAt))
			if got := sess.subscribeRaceActive(); got != tt.want {
				t.Errorf("subscribeRaceActive() = %v, want %v", got, tt.want)
			}
		})
	}
}

func durPtr(d time.Duration) *time.Duration { return &d }

// TestSubscribeRaceActive_WedgedSubscribeExpires pins both directions of the cap (hence
// per-subscribe start times). A wedged subscribe alone must NOT hold the window open, else ordinary
// traffic pushes the deadline out forever and the reaper stays off. A young subscribe beside a
// wedged one must hold it OPEN, else its first static-symbol sample is orphan-deleted as a leak.
func TestSubscribeRaceActive_WedgedSubscribeExpires(t *testing.T) {
	sess := newNotifTestSession()

	wedged := sess.beginSubscribe()
	if !sess.subscribeRaceActive() {
		t.Fatal("subscribeRaceActive() = false with a subscribe just opened")
	}

	// Age it past the cap.
	ageOpenSubscribe(sess, wedged, -subscribeRaceMaxOpen-time.Second)
	if sess.subscribeRaceActive() {
		t.Error("subscribeRaceActive() = true for a subscribe wedged past subscribeRaceMaxOpen — the reaper is disabled indefinitely")
	}

	// A short subscribe running alongside it keeps the window open on its own
	// merit, then closes — and must not have extended the wedged one's life.
	healthy := sess.beginSubscribe()
	if !sess.subscribeRaceActive() {
		t.Error("window closed while a freshly opened subscribe was in flight")
	}
	sess.endSubscribe(context.Background(), healthy, nil)
	if sess.subscribeRaceActive() {
		t.Error("a later subscribe pushed the wedged one's deadline out again")
	}

	// Once the wedged call finally returns, nothing is tracked and a fresh
	// subscribe starts from its own clock.
	sess.endSubscribe(context.Background(), wedged, nil)
	if _, open := sess.notifications.newestOpenSubscribe(); open {
		t.Error("a subscribe is still tracked after every one closed")
	}
	sess.beginSubscribe()
	if !sess.subscribeRaceActive() {
		t.Error("a fresh subscribe inherited the wedged one's expired clock")
	}
}

// TestEndSubscribe_NestedSubscribesKeepWindowOpen: two concurrent subscribes
// must not have the first one to finish tear down the shared buffer while the
// second is still registering handles.
func TestEndSubscribe_NestedSubscribesKeepWindowOpen(t *testing.T) {
	sess := newNotifTestSession()
	ctx := context.Background()

	first := sess.beginSubscribe()
	second := sess.beginSubscribe()
	sess.bufferEarlySample(context.Background(), 0xABC, 0, intSample(3))

	sess.endSubscribe(ctx, first, nil)
	if got := earlySampleCount(sess); got != 1 {
		t.Errorf("buffered samples with one subscribe still in flight = %d, want 1", got)
	}
	if !sess.subscribeRaceActive() {
		t.Error("subscribeRaceActive() = false while a subscribe is still in flight")
	}

	sess.endSubscribe(ctx, second, nil)
	if got := earlySampleCount(sess); got != 0 {
		t.Errorf("buffered samples after last subscribe finished = %d, want 0", got)
	}
	if n := openSubscribeCount(sess); n != 0 {
		t.Errorf("open subscribes = %d, want 0", n)
	}
}

// TestBufferEarlySample_ByteBudgetEnforced: the handle cap alone does not bound
// memory. A sample is network-sized — struct and array symbols run to tens of KB
// — so the buffer also has to stop counting bytes, and replacing an entry must
// release the bytes it held rather than leaking them.
func TestBufferEarlySample_ByteBudgetEnforced(t *testing.T) {
	sess := newNotifTestSession()
	sess.beginSubscribe()

	big := make([]byte, 1<<20) // 1 MiB per sample
	for i := 0; i < (earlySampleMaxBytes/len(big))+4; i++ {
		sess.bufferEarlySample(context.Background(), uint32(i), 0, big)
	}

	sess.notifications.earlyMu.Lock()
	held := sess.notifications.earlyBytes
	entries := len(sess.notifications.earlySamples)
	sess.notifications.earlyMu.Unlock()

	if held > earlySampleMaxBytes {
		t.Errorf("held %d bytes, over the %d budget", held, earlySampleMaxBytes)
	}
	if entries == 0 {
		t.Error("budget rejected everything; it should admit samples up to the cap")
	}

	// Replacing an entry must not double-count: same handle, same size, so the
	// total has to stay put.
	before := held
	sess.bufferEarlySample(context.Background(), 0, 0, big)
	sess.notifications.earlyMu.Lock()
	after := sess.notifications.earlyBytes
	sess.notifications.earlyMu.Unlock()
	if after != before {
		t.Errorf("byte count moved from %d to %d when replacing an entry of equal size", before, after)
	}
}

// TestReplayEarlySamples_ReleasesBytes: taking a sample out of the buffer has to
// give its bytes back, or a long-lived session leaks the budget one replay at a
// time until nothing can be buffered.
func TestReplayEarlySamples_ReleasesBytes(t *testing.T) {
	sess := newNotifTestSession()
	sess.beginSubscribe()

	const handle = 0x555
	sym := preSeedTypedSymbol(sess, "MAIN.x", 0xC0DE)
	ch := make(chan *Update, 1)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.lock.Unlock()

	// bufferEarlySample self-heals when the handle is already bound, so the
	// sample is consumed and its bytes must be released with it.
	sess.bufferEarlySample(context.Background(), handle, 0, intSample(7))

	sess.notifications.earlyMu.Lock()
	held := sess.notifications.earlyBytes
	sess.notifications.earlyMu.Unlock()
	if held != 0 {
		t.Errorf("earlyBytes = %d after the sample was consumed, want 0", held)
	}
}

// The resubscribe after a reconnect runs while the session is still
// Reconnecting; a first sample arriving before its handle is bound must be
// buffered and replayed like on a first subscribe, not dropped as stale.
func TestSubscribeRace_EarlySampleDuringReconnectResubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var deleted atomic.Int32
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode {
		deleted.Add(1)
		return ReturnCodeNoErrors
	})
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	c.SetNotificationHandler(sess.handleNotification)
	preSeedTypedSymbol(sess, "MAIN.sStatic", 0xC0DE)

	const plcHandle = 0x9000
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(plcHandle, 0, intSample(7))); err != nil {
			t.Errorf("drivePacket from Add handler: %v", err)
		}
		resp := make([]byte, 8)
		binary.LittleEndian.PutUint32(resp[4:], plcHandle)
		return resp
	})
	sess.lifecycle.state.value.Store(uint32(SessionStateReconnecting))

	ch := make(chan *Update, 4)
	cfgs := []NotificationConfig{{SymbolName: "MAIN.sStatic", TransmissionMode: TransModeServerOnChange}}
	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch)
	if err != nil || results[0].Skipped != nil || results[0].Handle != plcHandle {
		t.Fatalf("AddSymbolNotifications = %+v, %v; want handle 0x%X", results, err, plcHandle)
	}
	select {
	case u := <-ch:
		if u.Value != "7" {
			t.Errorf("Update.Value = %q, want %q", u.Value, "7")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("first sample dropped during the reconnect resubscribe; the subscription stays silent")
	}
	if got := deleted.Load(); got != 0 {
		t.Errorf("Delete RPC calls = %d, want 0", got)
	}
}

// A sample older, by PLC timestamp, than one already delivered for its handle
// is dropped: a late replay must not overwrite a newer value at the consumer.
func TestDispatch_OlderSampleThanDeliveredIsDropped(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sym := preSeedTypedSymbol(sess, "MAIN.n", 0xC0DE)
	ch := make(chan *Update, 4)
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[0x42] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.lock.Unlock()

	ctx := context.Background()
	sess.dispatchSample(ctx, 0x42, 2000, intSample(2), true)
	sess.dispatchSample(ctx, 0x42, 1000, intSample(1), false) // a late replay: dropped
	sess.dispatchSample(ctx, 0x42, 2000, intSample(3), true)  // same stamp, still current
	sess.dispatchSample(ctx, 0x42, 500, intSample(4), true)   // PLC clock set back: live, kept

	var got []string
	for len(ch) > 0 {
		got = append(got, (<-ch).Value)
	}
	if fmt.Sprint(got) != "[2 3 4]" {
		t.Errorf("delivered %v, want [2 3 4]: only the stale replay may be dropped", got)
	}
}

// A replayed early sample and a newer live sample for the same handle run on
// different goroutines; the older one must never reach the consumer second.
func TestDispatch_ReplayAndLiveSampleKeepOrder(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	const handle = 0x44
	sym := preSeedTypedSymbol(sess, "MAIN.n", 0xD)
	ctx := context.Background()

	reordered := 0
	const rounds = 50000
	for range rounds {
		ch := make(chan *Update, 4)
		sess.notifications.lock.Lock()
		sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
		sess.notifications.lock.Unlock()
		start := make(chan struct{})
		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); <-start; sess.dispatchSample(ctx, handle, 1000, intSample(1), false) }()
		go func() { defer wg.Done(); <-start; sess.dispatchSample(ctx, handle, 2000, intSample(2), true) }()
		close(start)
		wg.Wait()
		var got []string
		for len(ch) > 0 {
			got = append(got, (<-ch).Value)
		}
		if fmt.Sprint(got) == "[2 1]" {
			reordered++
		}
	}
	if reordered > 0 {
		t.Errorf("older replayed sample delivered after the newer live one in %d of %d rounds", reordered, rounds)
	}
}

// A subscribe that is old but still completing registrations is not wedged: a
// first sample for one of its handles is buffered, not taken for an orphan.
func TestSubscribeRaceActive_ProgressKeepsSlowSubscribeOpen(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	const handle = 0x43
	sym := preSeedTypedSymbol(sess, "MAIN.n", 0xC)
	ch := make(chan *Update, 4)
	ctx := context.Background()

	tok := sess.beginSubscribe()
	ageOpenSubscribe(sess, tok, -subscribeRaceMaxOpen-time.Second)
	sess.subscribeProgress(tok) // an Add just returned
	sess.dispatchSample(ctx, handle, 1000, intSample(7), true)

	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.lock.Unlock()
	sess.endSubscribe(ctx, tok, []uint32{handle})

	if len(ch) == 0 {
		t.Errorf("first sample of a handle from a slow but progressing subscribe was dropped")
	}
}

// With Adds in flight, a handle can stream before it is bound. Its first sample
// must still reach the caller: here the PLC sends it even before the Add's reply.
func TestSubscribeFallback_FirstSampleBeforeBindIsDelivered(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) {
		t.Fatal("could not force SumAddNotif into the unsupported state")
	}
	const symbolCount = 3 * fallbackWindow
	configs := make([]NotificationConfig, symbolCount)
	for i := range configs {
		name := fmt.Sprintf("MAIN.first%d", i)
		preSeedTypedSymbol(sess, name, uint32(0xC000+i))
		configs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerOnChange}
	}
	var nextHandle atomic.Uint32
	nextHandle.Store(0x400)
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		h := nextHandle.Add(1)
		srv.pushNotificationLocked(buildNotificationPacket(h, uint64(h), intSample(uint16(h))))
		return addNotifResponse{Handle: h}
	})

	ch := make(chan *Update, 4*symbolCount)
	results, err := sess.AddSymbolNotifications(context.Background(), configs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Fatalf("results[%d]: Skipped=%v Error=0x%X", i, r.Skipped, uint32(r.Error))
		}
	}
	got := map[string]bool{}
	deadline := time.After(3 * time.Second)
	for len(got) < symbolCount {
		select {
		case u := <-ch:
			got[strings.ToLower(u.Variable)] = true
		case <-deadline:
			t.Fatalf("first samples delivered for %d of %d symbols", len(got), symbolCount)
		}
	}
}

// openSubscribeCount is how many subscribes have opened and not yet closed.
func openSubscribeCount(sess *Session) int {
	sess.notifications.openMu.Lock()
	defer sess.notifications.openMu.Unlock()
	return len(sess.notifications.openSubscribes)
}
