package ads

import (
	"context"
	"encoding/binary"
	"testing"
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

	sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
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

	if err := sess.reloadSymbolsAndResubscribe(); err != nil {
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
	var l []uint32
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

	sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
	waitReloadDone(t, sess)
	if l := readdedLengths(f); len(l) != 0 {
		t.Fatalf("re-added %v outside RUN, want nothing yet", l)
	}

	sess.recordRuntimeState(ADSStateRun)
	time.Sleep(50 * time.Millisecond)
	waitReloadDone(t, sess)
	if l := readdedLengths(f); len(l) != 1 || l[0] != 4 {
		t.Errorf("re-added lengths %v after RUN, want a once with 4 bytes", l)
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
	sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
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

	released := waitReleased(t, f.plc, 1)
	time.Sleep(50 * time.Millisecond)
	released = f.plc.releasedHandles()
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
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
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
