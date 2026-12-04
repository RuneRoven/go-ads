package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"testing"
	"testing/synctest"
	"time"
)

// countReads counts Read requests the fake received for group.
func countReads(srv *scriptableServer, group Group) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if len(body) < 36 || CommandID(binary.LittleEndian.Uint16(body[16:18])) != CommandIDRead {
			continue
		}
		if binary.LittleEndian.Uint32(body[32:36]) == uint32(group) {
			n++
		}
	}
	return n
}

func waitReloadDone(t *testing.T, sess *Session) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); sess.reloadInProgress.Load(); {
		if time.Now().After(deadline) {
			t.Fatal("the reload did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A symbol version change on a session that resolves symbols on demand checks
// the symbols in use, re-subscribes only the changed one, uploads no table, and
// drops the old handles of the rest.
func TestAutoReload_VersionChangeResubscribesOnlyChangedSymbols(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	sess.maxReloadAttempts, sess.reloadWindow = 3, time.Minute
	f.seedAt(sess, "MAIN.a", "INT", 2) // the fake now reports DINT: changed
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	ch := make(chan *Update, 8)
	ha, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe a: %v", err)
	}
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.b", 0, 10*time.Millisecond, TransModeServerCycle, ch); err != nil {
		t.Fatalf("subscribe b: %v", err)
	}
	f.mu.Lock()
	f.adds = nil
	f.mu.Unlock()

	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	waitReloadDone(t, sess)

	f.mu.Lock()
	dels, adds := f.dels, f.adds
	f.mu.Unlock()
	if len(dels) != 1 || dels[0] != ha {
		t.Errorf("deleted %v, want only a's 0x%X", dels, ha)
	}
	if len(adds) != 1 || adds[0].Length != 4 {
		t.Errorf("re-added %+v, want a once with the new 4-byte length", adds)
	}
	if n := countReads(srv, GroupSymbolUploadInfo2) + countReads(srv, GroupSymbolUploadInfo); n != 0 {
		t.Errorf("read the upload info %d times, want no table upload", n)
	}
	sess.cache.lock.Lock()
	b := sess.cache.symbols[symbolKey("MAIN.b")]
	sess.cache.lock.Unlock()
	if b == nil || b.Handle != 0 {
		t.Errorf("unchanged b = %+v, want it cached with its old handle dropped", b)
	}
}

// The full reload, the fallback when a check fails, stays in the session's own
// discovery mode: names in use are resolved again, no table is uploaded.
func TestAutoReload_FallbackKeepsOnDemandDiscovery(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	sess.maxReloadAttempts, sess.reloadWindow = 3, time.Minute
	ch := make(chan *Update, 8)
	for _, n := range []string{"MAIN.a", "MAIN.b"} {
		if _, err := sess.AddSymbolNotification(context.Background(), n, 0, 10*time.Millisecond, TransModeServerCycle, ch); err != nil {
			t.Fatalf("subscribe %s: %v", n, err)
		}
	}
	f.mu.Lock()
	f.adds = nil
	f.mu.Unlock()

	if err := sess.reloadSymbolsAndResubscribe(context.Background()); err != nil {
		t.Fatalf("reload: %v", err)
	}

	if n := countReads(srv, GroupSymbolUploadInfo2) + countReads(srv, GroupSymbolUploadInfo); n != 0 {
		t.Errorf("read the upload info %d times, want no table upload", n)
	}
	f.mu.Lock()
	adds := len(f.adds)
	f.mu.Unlock()
	if adds != 2 {
		t.Errorf("re-added %d subscriptions, want both", adds)
	}
}

// A full reload releases the old handles on the PLC before it adds again, so
// no subscription is carried twice.
func TestAutoReload_DeletesOldHandlesBeforeResubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	ch := make(chan *Update, 8)
	old := make([]uint32, 0, 2)
	for _, n := range []string{"MAIN.a", "MAIN.b"} {
		h, err := sess.AddSymbolNotification(context.Background(), n, 0, 10*time.Millisecond, TransModeServerCycle, ch)
		if err != nil {
			t.Fatalf("subscribe %s: %v", n, err)
		}
		old = append(old, h)
	}

	if err := sess.reloadSymbolsAndResubscribe(context.Background()); err != nil {
		t.Fatalf("reload: %v", err)
	}

	f.mu.Lock()
	dels := slices.Clone(f.dels)
	f.mu.Unlock()
	slices.Sort(dels)
	if !slices.Equal(dels, old) {
		t.Errorf("deleted %v, want the old handles %v", dels, old)
	}
}

// subscribeAB subscribes MAIN.a, changed on the PLC, and MAIN.b, unchanged,
// and forgets those adds.
func subscribeAB(t *testing.T, sess *Session, f *fakeCounterPLC) {
	t.Helper()
	f.seedAt(sess, "MAIN.a", "INT", 2)
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	sess.cache.lock.Lock()
	sess.cache.onDemandSymbols[symbolKey("MAIN.a")] = true
	sess.cache.onDemandSymbols[symbolKey("MAIN.b")] = true
	sess.cache.lock.Unlock()
	ch := make(chan *Update, 8)
	for _, n := range []string{"MAIN.a", "MAIN.b"} {
		if _, err := sess.AddSymbolNotification(context.Background(), n, 0, 10*time.Millisecond, TransModeServerCycle, ch); err != nil {
			t.Fatalf("subscribe %s: %v", n, err)
		}
	}
	f.mu.Lock()
	f.adds = nil
	f.mu.Unlock()
}

func readdedLengths(f *fakeCounterPLC) []uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	l := make([]uint32, 0, len(f.adds))
	for _, a := range f.adds {
		l = append(l, a.Length)
	}
	return l
}

// A version change seen while the PLC is not in RUN waits for RUN instead of
// failing for good, then runs the check.
func TestAutoReload_WaitsForRun(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	sess.maxReloadAttempts, sess.reloadWindow = 3, time.Minute
	subscribeAB(t, sess, f)
	sess.recordRuntimeState(ADSStateRun)
	sess.recordRuntimeState(ADSStateConfig)

	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	waitReloadDone(t, sess)
	if l := readdedLengths(f); len(l) != 0 {
		t.Fatalf("re-added %v outside RUN, want nothing yet", l)
	}

	sess.recordRuntimeState(ADSStateRun)
	time.Sleep(50 * time.Millisecond)
	waitReloadDone(t, sess)
	// Back in RUN every subscription is suspect, so b is added again too; a
	// must arrive with its new length.
	l := readdedLengths(f)
	if len(l) == 0 || slices.Contains(l, 2) {
		t.Errorf("re-added lengths %v after RUN, want a with its new 4 bytes", l)
	}
}

// A reload whose PLC leaves RUN while it retries stops there and resumes on
// RUN: reads do not wait out the retries meanwhile.
func TestAutoReload_LeavingRunParksARunningReload(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	sess.maxReloadAttempts, sess.reloadWindow = 3, time.Minute
	subscribeAB(t, sess, f)
	sess.recordRuntimeState(ADSStateRun)

	f.plc.refuse.Store(true)
	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	time.Sleep(300 * time.Millisecond) // the first pass failed in RUN: a retry is due
	sess.recordRuntimeState(ADSStateConfig)
	for deadline := time.Now().Add(2 * time.Second); sess.reloadInProgress.Load(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the reload kept retrying outside RUN instead of waiting for RUN")
		}
	}

	f.plc.refuse.Store(false)
	sess.recordRuntimeState(ADSStateRun)
	time.Sleep(50 * time.Millisecond)
	waitReloadDone(t, sess)
	if l := readdedLengths(f); len(l) == 0 {
		t.Error("nothing re-added after the PLC returned to RUN")
	}
}

// A check that fails in RUN is tried again.
func TestAutoReload_RetriesAFailedCheck(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionAutoReload))
	sess.maxReloadAttempts, sess.reloadWindow = 3, time.Minute
	subscribeAB(t, sess, f)

	f.plc.refuse.Store(true)
	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	time.Sleep(300 * time.Millisecond)
	f.plc.refuse.Store(false)
	waitReloadDone(t, sess)
	l := readdedLengths(f)
	if len(l) == 0 {
		t.Fatal("nothing re-added after the PLC answered again")
	}
	for _, n := range l {
		if n == 2 {
			t.Errorf("re-added lengths %v: a still has its old 2-byte length", l)
		}
	}
}

// waitReleased waits until the fake has seen n handle releases.
func waitReleased(t *testing.T, f *fakeHandlePLC, n int) []uint32 {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for {
		r := f.releasedHandles()
		if len(r) >= n || time.Now().After(deadline) {
			return r
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// The handle of a symbol an online change replaced is given back to the PLC on
// the connection that took it; the unchanged symbol keeps its handle.
func TestOnlineChange_ReleasesTheReplacedHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	subscribeAB(t, sess, f)
	sess.watchOnlineChanges(context.Background())

	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)

	released := waitReleased(t, f.plc, 1)
	if len(released) != 1 || released[0] != f.plc.handleFor("MAIN.a") {
		t.Errorf("released %x, want only a's old handle 0x%X", released, f.plc.handleFor("MAIN.a"))
	}
}

// Replacing the cache gives back only handles no subscription was added with:
// releasing a subscription's handle ends that subscription on the PLC.
func TestRetiredHandles_KeepsSubscribedHandles(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b", "MAIN.c")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	subscribeAB(t, sess, f)
	f.seedAt(sess, "MAIN.c", "DINT", 4) // read, not subscribed

	sess.cache.lock.Lock()
	retired := retireHandles(sess.cache.symbols)
	sess.cache.lock.Unlock()
	sess.releaseRetiredHandles(sess.client.Load(), retired)

	waitReleased(t, f.plc, 1)
	time.Sleep(50 * time.Millisecond) // a second, wrong release would land by now
	released := f.plc.releasedHandles()
	if len(released) != 1 || released[0] != f.plc.handleFor("MAIN.c") {
		t.Errorf("released %x, want only c's 0x%X", released, f.plc.handleFor("MAIN.c"))
	}
}

// RefreshSymbols after a version change must not end the subscriptions by
// releasing their handles.
func TestRefreshSymbols_KeepsSubscribedHandles(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	subscribeAB(t, sess, f)
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	sess.cache.lock.Lock()
	sess.cache.symbolVersion = 8
	sess.cache.lock.Unlock()

	_ = sess.RefreshSymbols(context.Background()) // the fake has no table to load
	time.Sleep(100 * time.Millisecond)
	if r := f.plc.releasedHandles(); len(r) != 0 {
		t.Errorf("released %x, want none: both are subscribed", r)
	}
}

// Each full reload reports itself; a failed one carries the error.
func TestEvent_SymbolsReloaded(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a")
	got := &eventLog{}
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithOnEvent(got.add))
	subscribeOnCounter(t, sess, f, "MAIN.a")

	if err := sess.reloadSymbolsAndResubscribe(context.Background()); err != nil {
		t.Fatalf("reload: %v", err)
	}
	sess.cache.lock.Lock()
	sess.cache.symbolsFullyLoaded = true // a full upload, which the fake does not serve
	sess.cache.lock.Unlock()
	if err := sess.reloadSymbolsAndResubscribe(context.Background()); err == nil {
		t.Fatal("a full reload the fake cannot serve succeeded")
	}
	waitUntil(t, 2*time.Second, "two reload events", func() bool { return countEvents(got, EventSymbolsReloaded) == 2 })
	if ev := firstEvent(got, EventSymbolsReloaded); ev.Err != nil {
		t.Errorf("successful reload reported %v", ev.Err)
	}
	if ev := lastEvent(got, EventSymbolsReloaded); ev.Err == nil {
		t.Error("failed reload reported no error")
	}
}

// A reload that arrives while a pass is adding runs once after it, so no
// subscription is added twice (R-CACHE-024).
func TestAutoReload_DuringPassRunsOnceAfter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b", "MAIN.c")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	ch := subscribeOnCounter(t, sess, f, "MAIN.a", "MAIN.b")
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 200*time.Millisecond)

	added := make(chan error, 1)
	go func() {
		_, err := sess.AddSymbolNotification(context.Background(), "MAIN.c", 0, 10*time.Millisecond, TransModeServerCycle, ch)
		added <- err
	}()
	time.Sleep(50 * time.Millisecond) // c's add is on the wire
	if err := sess.reloadSymbolsAndResubscribe(context.Background()); err != nil {
		t.Fatalf("reload: %v", err)
	}
	if err := <-added; err != nil {
		t.Errorf("add of c during the reload: %v", err)
	}
	time.Sleep(300 * time.Millisecond)

	// c was added with a symbol from before the reload, so it may be added again.
	for _, n := range []string{"MAIN.a", "MAIN.b"} {
		if got := f.addsAt(f.plc.handleFor(n)); got != 1 {
			t.Errorf("%s added %d times, want once", n, got)
		}
	}
	sess.notifications.lock.Lock()
	live := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if live != 3 || sess.subsRequested.Load() != 3 {
		t.Errorf("live %d, requested %d after the reload, want 3 each", live, sess.subsRequested.Load())
	}
}

// A symbol handle replaced by a cache swap is not released while a pass in
// flight may still subscribe with it: releasing it would end that subscription.
func TestRetiredHandles_WaitForAPassInFlight(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.a", "DINT", 4)
	sess.cache.lock.Lock()
	old := sess.cache.symbols[symbolKey("MAIN.a")]
	sess.cache.lock.Unlock()
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 300*time.Millisecond)

	added := make(chan struct{})
	go func() {
		defer close(added)
		_, _ = sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, 10*time.Millisecond, TransModeServerCycle, make(chan *Update, 8))
	}()
	time.Sleep(50 * time.Millisecond)
	sess.releaseRetiredHandles(sess.client.Load(), []retiredHandle{{handle: old.Handle, sym: old}})
	<-added
	time.Sleep(100 * time.Millisecond)

	if slices.Contains(f.plc.releasedHandles(), old.Handle) {
		t.Errorf("handle %d of a symbol being subscribed was released", old.Handle)
	}
}

// An auto-reload that starts while a batch subscribe waits on the PLC must not
// lose that subscribe or leave a second registration behind.
func TestReload_WhileSubscribeInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := append(append([]string(nil), contractNames...), "MAIN.late")
		srv := startPipeServer(t)
		plc := startLivePLC(t, srv, all...)
		logs := &testLogHandler{}
		sess := pipeSession(t, srv, WithLogger(slog.New(logs)))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		counts := &sampleCount{n: map[string]int{}, done: make(chan struct{})}
		ch := make(chan *Update, 4096)
		go counts.drain(ch)
		defer close(counts.done)
		cfg := func(n string) NotificationConfig {
			return NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: sampleEvery, MaxDelay: sampleEvery}
		}
		first := make([]NotificationConfig, 0, len(contractNames))
		for _, n := range contractNames {
			first = append(first, cfg(n))
		}
		if _, err := sess.AddSymbolNotifications(context.Background(), first, ch); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		time.Sleep(time.Second)
		synctest.Wait()

		gate := make(chan struct{})
		plc.hold.Store(&gate)
		added := make(chan error, 1)
		go func() {
			_, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg("MAIN.late")}, ch)
			added <- err
		}()
		time.Sleep(100 * time.Millisecond)
		sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
		time.Sleep(100 * time.Millisecond)
		plc.hold.Store(nil)
		close(gate)
		if err := <-added; err != nil {
			t.Fatalf("subscribe in flight across the reload: %v", err)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(all) {
			t.Errorf("%d of %d symbols delivering after the reload", got, len(all))
		}
		if logs.findByAttr("code", string(CodeSymbolReloadDone)) == nil {
			t.Fatal("no reload ran; the test proves nothing")
		}
		if got := plc.liveUser(); got != len(all) {
			t.Errorf("%d user registrations on the PLC, want %d (one per symbol)", got, len(all))
		}
		sess.Close()
	})
}

// A lookup the PLC does not answer is no proof a symbol is gone: reloadOnDemand
// stops there and leaves the rest for on-demand resolution, without a timeout
// per remaining symbol. A PLC answer of "not found" still counts as gone.
func TestReloadOnDemand_TimeoutIsNotAGoneSymbol(t *testing.T) {
	names := []string{"MAIN.a", "MAIN.b", "MAIN.c", "MAIN.d"}
	for _, tc := range []struct {
		name     string
		silent   bool
		busy     bool
		wantGone int
	}{
		{name: "PLC does not answer", silent: true, wantGone: 0},
		{name: "PLC answers not found", silent: false, wantGone: len(names)},
		{name: "PLC answers busy", silent: false, busy: true, wantGone: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			if tc.silent {
				srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), time.Hour)
			} else {
				rc := ReturnCodeDeviceSymbolNoFound
				if tc.busy {
					rc = ReturnCodeDeviceBusy
				}
				srv.onWriteReadCode(GroupSymbolInfoByNameEx, func([]byte) (ReturnCode, []byte) {
					return rc, nil
				})
			}
			logs := &testLogHandler{}
			sess, _ := newWiredTestSession(t, srv, WithLogger(slog.New(logs)), WithRequestTimeout(100*time.Millisecond))
			sess.batchHandlesDisabled = true
			for _, n := range names {
				sess.cache.onDemandSymbols[symbolKey(n)] = true
			}
			start := time.Now()
			if err := sess.reloadOnDemand(context.Background()); err != nil {
				t.Fatalf("reloadOnDemand: %v", err)
			}
			if got := logs.countByAttr("code", string(CodeSymbolGoneAfterReconnect)); got != tc.wantGone {
				t.Errorf("%d symbols reported gone, want %d", got, tc.wantGone)
			}
			// One unanswered lookup is enough to know; not one timeout per symbol.
			if took := time.Since(start); took > 250*time.Millisecond {
				t.Errorf("reload took %v, want one 100ms timeout, not one per symbol", took)
			}
			if len(sess.cache.onDemandSymbols) != len(names) {
				t.Errorf("on-demand names = %d, want all %d kept for a later pass", len(sess.cache.onDemandSymbols), len(names))
			}
		})
	}
}

// WithStrictReconnect fails each reconnect on a missing symbol; N only labels the
// error, so retrying is left to the reconnect backoff and its attempt limit.
func TestReloadOnDemand_StrictFailsEveryAttemptWithoutClosing(t *testing.T) {
	for _, n := range []int{0, 2} {
		t.Run(fmt.Sprintf("maxAttempts=%d", n), func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			srv.onWriteReadCode(GroupSymbolInfoByNameEx, func([]byte) (ReturnCode, []byte) {
				return ReturnCodeDeviceSymbolNoFound, nil
			})
			sess, _ := newWiredTestSession(t, srv, WithStrictReconnect(n), WithRequestTimeout(100*time.Millisecond))
			sess.batchHandlesDisabled = true
			for attempt := 1; attempt <= n+2; attempt++ {
				sess.cache.onDemandSymbols[symbolKey("MAIN.gone")] = true
				err := sess.reloadOnDemand(context.Background())
				if !errors.Is(err, CodeSymbolGoneAfterReconnect) {
					t.Fatalf("attempt %d: err = %v, want CodeSymbolGoneAfterReconnect", attempt, err)
				}
			}
			if sess.IsClosed() {
				t.Error("session closed; strict mode only fails the attempt")
			}
		})
	}
}
