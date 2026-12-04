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
	"time"
)

const counterNotif = 0x5001

// fakeCounterPLC serves the online-change counter next to fakeHandlePLC's
// symbols, and records single notification adds and deletes.
type fakeCounterPLC struct {
	srv         *scriptableServer
	plc         *fakeHandlePLC
	count       atomic.Uint32
	mu          sync.Mutex
	adds        []addNotifRequest // user subscriptions only
	dels        []uint32
	nextID      uint32
	counterAdds atomic.Int32
	// initialValues is how many more user adds get an initial value, as a real
	// PLC sends right after each add; 0 (the default) sends none.
	initialValues atomic.Int64
	// delCode is what every delete answers; 0 (the default) is success.
	delCode atomic.Uint32
}

func newFakeCounterPLC(t *testing.T, srv *scriptableServer, names ...string) *fakeCounterPLC {
	t.Helper()
	f := &fakeCounterPLC{srv: srv, plc: newFakeHandlePLC(t, srv, append(names, onlineChangeCounters[0])...), nextID: 0x6000}
	counter := f.plc.handleFor(onlineChangeCounters[0])
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, offset uint32, _ uint32) (ReturnCode, []byte) {
		if offset != counter {
			return ReturnCodeDeviceSymbolNoFound, nil
		}
		return ReturnCodeNoErrors, binary.LittleEndian.AppendUint32(nil, f.count.Load())
	})
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if req.Offset == counter {
			f.counterAdds.Add(1)
			return addNotifResponse{Handle: counterNotif, Error: ReturnCodeNoErrors}
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		f.adds = append(f.adds, req)
		f.nextID++
		heartbeat := Group(req.Group) == GroupSymbolVersion // not counted against initialValues
		if !heartbeat && f.initialValues.Add(-1) >= 0 {
			// After the add's response, as on a real PLC.
			h := f.nextID
			go func() {
				time.Sleep(5 * time.Millisecond)
				f.srv.pushNotification(buildNotificationPacket(h, 133_000_000_000_000_000, make([]byte, 4)))
			}()
		} else if !heartbeat {
			f.initialValues.Store(0)
		}
		return addNotifResponse{Handle: f.nextID, Error: ReturnCodeNoErrors}
	})
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		f.mu.Lock()
		f.dels = append(f.dels, h)
		f.mu.Unlock()
		return ReturnCode(f.delCode.Load())
	})
	// Single adds, so each subscription is one recorded request.
	srv.onWriteReadCode(GroupSumupAddDeviceNotification, func([]byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceServiceNotSupported, nil
	})
	return f
}

// change moves the counter and pushes it, as the PLC does after an online change.
func (f *fakeCounterPLC) change() {
	v := f.count.Add(1)
	f.srv.pushNotification(buildNotificationPacket(counterNotif, 133_000_000_000_000_000, binary.LittleEndian.AppendUint32(nil, v)))
}

// seedAt caches name with the address the fake reports, so only the type differs.
func (f *fakeCounterPLC) seedAt(sess *Session, name string, dataType string, length uint32) {
	h := f.plc.handleFor(name)
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(name)] = &symbol{
		FullName: name, Name: name, DataType: dataType, Length: length,
		Group: 0x4040, Offset: h * 4, Handle: h,
	}
	sess.cache.lock.Unlock()
}

// newCounterSession is a wired session whose client dispatches notifications.
func newCounterSession(t *testing.T, srv *scriptableServer, opts ...SessionOption) *Session {
	t.Helper()
	sess, c := newWiredTestSession(t, srv, opts...)
	c.SetNotificationHandler(sess.handleNotification)
	t.Cleanup(func() { sess.markClosed(); sess.wg.Wait() }) // the shell lives until closed
	readyConnTable(sess)
	return sess
}

// readyConnTable puts a hand-wired session's conn table where Connect leaves
// it, so online-change checks run.
func readyConnTable(sess *Session) {
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{do: func(sh *shell) { sh.conn.ctl.State, sh.conn.everReady = connReady, true }})
	}
}

func waitCheckDone(t *testing.T, sess *Session) {
	t.Helper()
	for deadline := time.Now().Add(5 * time.Second); sess.onlineChangeChecking(); {
		if time.Now().After(deadline) {
			t.Fatal("the check after the online change did not finish")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A moved counter is one online change: one event with the PLC time and both
// counts. The same count again is no change.
func TestOnlineChange_CounterMoveRaisesOneEvent(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv)
	f.count.Store(6)
	events := make(chan Reason, 4)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(),
		WithOnSymbolVersionChanged(func(r Reason) { events <- r }))
	sess.watchOnlineChanges(context.Background())
	if sess.onlineChange.notif.Load() != counterNotif {
		t.Fatalf("not watching the counter: notif=0x%X", sess.onlineChange.notif.Load())
	}

	srv.pushNotification(buildNotificationPacket(counterNotif, 1, binary.LittleEndian.AppendUint32(nil, 6)))
	f.change()
	select {
	case r := <-events:
		ev, _ := sess.lastOnlineChange()
		if r != ReasonOnlineChange {
			t.Errorf("reason %s", r)
		}
		if ev.Previous != 6 || ev.Current != 7 || ev.At.Year() < 2000 {
			t.Errorf("event %+v, want 6 -> 7 with the PLC time", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event for the moved counter")
	}
	waitCheckDone(t, sess)
	select {
	case r := <-events:
		t.Errorf("second callback (%s) for one change", r)
	case <-time.After(100 * time.Millisecond):
	}
	if last, ok := sess.lastOnlineChange(); !ok || last.Current != 7 {
		t.Errorf("LastOnlineChange = %+v, %v", last, ok)
	}
}

// A count read when the watch starts that differs from the last one seen means
// a change happened while nobody watched, for example during a reconnect.
func TestOnlineChange_ChangeWhileNotWatchingIsReported(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv)
	f.count.Store(3)
	events := make(chan Reason, 2)
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(),
		WithOnSymbolVersionChanged(func(r Reason) { events <- r }))
	sess.watchOnlineChanges(context.Background())

	sess.forgetOnlineChangeWatch()
	f.count.Store(4)
	sess.watchOnlineChanges(context.Background())
	select {
	case r := <-events:
		ev, _ := sess.lastOnlineChange()
		if r != ReasonOnlineChange {
			t.Errorf("reason %s", r)
		}
		if ev.Previous != 3 || ev.Current != 4 {
			t.Errorf("event %+v, want 3 -> 4", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a change during the gap went unreported")
	}
	waitCheckDone(t, sess)
}

// noCounters makes every single symbol-entry lookup answer 0x710, as a PLC
// without either counter does, and counts the lookups.
func noCounters(srv *scriptableServer) *atomic.Int32 {
	var lookups atomic.Int32
	srv.onWriteReadCode(GroupSymbolInfoByNameEx, func([]byte) (ReturnCode, []byte) {
		lookups.Add(1)
		return ReturnCodeDeviceSymbolNoFound, nil
	})
	return &lookups
}

// A PLC with neither counter is asked once per name per connection, and the
// session says loudly, once, what that means.
func TestOnlineChange_PLCWithoutCounterWarnsOnce(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	lookups := noCounters(srv)
	logs := &testLogHandler{}
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), WithLogger(slog.New(logs)))

	sess.watchOnlineChanges(context.Background())
	sess.watchOnlineChanges(context.Background())
	sess.forgetOnlineChangeWatch() // a reconnect asks again, but does not warn again
	sess.watchOnlineChanges(context.Background())
	if n := lookups.Load(); n != int32(2*len(onlineChangeCounters)) {
		t.Errorf("%d lookups, want %d (each name once per connection)", n, 2*len(onlineChangeCounters))
	}
	warns := 0
	for _, r := range logs.root().records {
		if strings.Contains(r.Message, "no online-change counter") && r.Level >= slog.LevelWarn {
			warns++
		}
	}
	if warns != 1 {
		t.Errorf("%d warnings about the missing counter, want 1", warns)
	}
}

// Each name looked up that the PLC does not have is an error in its event log,
// so a TwinCAT 2 runtime is asked for its own counter first.
func TestOnlineChangeCounterOrder(t *testing.T) {
	tc3, tc2 := onlineChangeCounters[0], onlineChangeCounters[1]
	for _, tc := range []struct {
		port uint16
		want []string
	}{
		{851, []string{tc3, tc2}},
		{852, []string{tc3, tc2}},
		{801, []string{tc2, tc3}},
		{811, []string{tc2, tc3}},
	} {
		if got := onlineChangeCounterOrder(tc.port); !slices.Equal(got, tc.want) {
			t.Errorf("port %d: order %v, want %v", tc.port, got, tc.want)
		}
	}
}

// TwinCAT 2 with TcSystem.lib has SYSTEMINFO.ONLINECHANGECOUNT, a 2-byte UINT:
// used when the TwinCAT 3 counter is missing.
func TestOnlineChange_UsesTheTwinCAT2Counter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	tc2 := onlineChangeCounters[1]
	srv.onWriteReadCode(GroupSymbolInfoByNameEx, func(req []byte) (ReturnCode, []byte) {
		if cString(req) != tc2 {
			return ReturnCodeDeviceSymbolNoFound, nil
		}
		return ReturnCodeNoErrors, buildSymbolInfoPayload(tc2, "UINT", "", 0x4040, 0x100, 2, ADSTUint16, 0)
	})
	srv.onWriteReadCode(GroupSymbolHandleByName, func([]byte) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, binary.LittleEndian.AppendUint32(nil, 0x77)
	})
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, _ uint32, length uint32) (ReturnCode, []byte) {
		if length != 2 {
			t.Errorf("counter read as %d bytes, want 2", length)
		}
		return ReturnCodeNoErrors, []byte{10, 0}
	})
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if req.Length != 2 {
			t.Errorf("counter subscribed as %d bytes, want 2", req.Length)
		}
		return addNotifResponse{Handle: counterNotif, Error: ReturnCodeNoErrors}
	})
	events := make(chan Reason, 2)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(),
		WithOnSymbolVersionChanged(func(r Reason) { events <- r }))
	sess.watchOnlineChanges(context.Background())

	srv.pushNotification(buildNotificationPacket(counterNotif, 1, []byte{11, 0}))
	select {
	case r := <-events:
		ev, _ := sess.lastOnlineChange()
		if r != ReasonOnlineChange {
			t.Errorf("reason %s", r)
		}
		if ev.Previous != 10 || ev.Current != 11 {
			t.Errorf("event %+v, want 10 -> 11", ev)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no event from the TwinCAT 2 counter")
	}
	waitCheckDone(t, sess)
}

// Without a counter the symbols in use are checked periodically; a changed
// one is re-subscribed and the session warns that values before may be wrong.
func TestOnlineChange_NoCounterRechecksPeriodically(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a")
	noCounters(srv)
	logs := &testLogHandler{}
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithLogger(slog.New(logs)))
	sess.onlineChangeRecheck = 50 * time.Millisecond
	f.seedAt(sess, "MAIN.a", "INT", 2) // the fake reports DINT
	ch := make(chan *Update, 8)
	ha, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sess.watchOnlineChanges(context.Background())

	for deadline := time.Now().Add(3 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		f.mu.Lock()
		done := len(f.dels) == 1 && f.dels[0] == ha && len(f.adds) == 2 && f.adds[1].Length == 4
		f.mu.Unlock()
		if done {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the periodic check did not re-subscribe the changed symbol")
		}
	}
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		if r := logs.findByAttr("code", string(CodeSymbolChangedUnsignalled)); r != nil && r.Level == slog.LevelWarn {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("no warning that values before the check may have been wrong")
		}
	}
	sess.markClosed()
}

// Until the check ends, samples carry ReasonOnlineChange and reads wait; after
// it, samples are clean again.
func TestOnlineChange_FlagsSamplesAndHoldsReadsDuringCheck(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	ch := make(chan *Update, 8)
	h, err := sess.AddSymbolNotification(context.Background(), "MAIN.b", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sess.watchOnlineChanges(context.Background())
	// Hold the check's re-read of the symbol entries (the only 0xF082 here).
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSumupReadWrite), 800*time.Millisecond)

	f.change()
	for deadline := time.Now().Add(2 * time.Second); !sess.onlineChangeChecking(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the check did not start")
		}
	}
	srv.pushNotification(buildNotificationPacket(h, 1, []byte{1, 0, 0, 0}))
	if u := <-ch; u.Stale == nil || u.Stale.Reason != ReasonOnlineChange {
		t.Errorf("sample during the check: Stale=%+v, want %s", u.Stale, ReasonOnlineChange)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, err = sess.ReadMultipleSymbols(ctx, []string{"MAIN.b"})
	cancel()
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeRequestCancelled || e.Op != "awaitOnlineChangeCheck" {
		t.Errorf("read during the check returned %v, want it held until the deadline", err)
	}

	waitCheckDone(t, sess)
	srv.pushNotification(buildNotificationPacket(h, 2, []byte{2, 0, 0, 0}))
	if u := <-ch; u.Stale != nil {
		t.Errorf("sample after the check still flagged: %+v", u.Stale)
	}
}

// Only the symbol whose type changed is re-subscribed; the unchanged one keeps
// its subscription.
func TestOnlineChange_ResubscribesOnlyChangedSymbols(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.a", "INT", 2) // the fake now reports DINT: changed
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	ch := make(chan *Update, 8)
	ha, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe a: %v", err)
	}
	hb, err := sess.AddSymbolNotification(context.Background(), "MAIN.b", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe b: %v", err)
	}
	sess.watchOnlineChanges(context.Background())
	f.mu.Lock()
	f.adds = nil
	f.mu.Unlock()

	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)

	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.dels) != 1 || f.dels[0] != ha {
		t.Errorf("deleted %v, want only a's 0x%X (b is 0x%X)", f.dels, ha, hb)
	}
	if len(f.adds) != 1 || f.adds[0].Offset != f.plc.handleFor("MAIN.a") || f.adds[0].Length != 4 {
		t.Errorf("re-added %+v, want a once with the new 4-byte length", f.adds)
	}
	sess.cache.lock.Lock()
	dt := sess.cache.symbols[symbolKey("MAIN.a")].DataType
	sess.cache.lock.Unlock()
	if dt != "DINT" {
		t.Errorf("cached type of a is %s, want DINT", dt)
	}
}

// While the check runs, a sample still sized for the old type is expected: it
// is dropped quietly, not logged as an error.
func TestOnlineChange_OldSizedSampleDuringCheckIsNotAnError(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	logs := &testLogHandler{}
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithLogger(slog.New(logs)))
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	ch := make(chan *Update, 8)
	h, err := sess.AddSymbolNotification(context.Background(), "MAIN.b", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sess.watchOnlineChanges(context.Background())
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSumupReadWrite), 500*time.Millisecond)
	f.change()
	for deadline := time.Now().Add(2 * time.Second); !sess.onlineChangeChecking(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the check did not start")
		}
	}

	srv.pushNotification(buildNotificationPacket(h, 1, []byte{1, 0})) // 2 bytes for a DINT
	time.Sleep(100 * time.Millisecond)
	waitCheckDone(t, sess)
	for _, r := range logs.root().records {
		if r.Level >= slog.LevelError {
			t.Errorf("logged %v %q during the check", r.Level, r.Message)
		}
	}
}

// TwinCAT 2 moves the counter before it rewrites the symbol table, so the
// first look can still show the old type: a second check a moment later
// catches it, and samples stay flagged until then.
func TestOnlineChange_SecondCheckCatchesALateTable(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a")
	srv.mu.Lock()
	inner := srv.sumReadWriteFn
	srv.mu.Unlock()
	var infoBatches atomic.Int32
	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		if binary.LittleEndian.Uint32(req) == uint32(GroupSymbolInfoByNameEx) && infoBatches.Add(1) == 1 {
			// First look: the table still describes MAIN.a as the INT it was.
			h := f.plc.handleFor("MAIN.a")
			info := buildSymbolInfoPayload("MAIN.a", "INT", "", 0x4040, h*4, 2, ADSTInt16, 0)
			return ReturnCodeNoErrors, buildSumRWResponse([]ReturnCode{ReturnCodeNoErrors}, [][]byte{info})
		}
		return inner(count, req)
	})
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.a", "INT", 2) // the fake's current answer is DINT
	ch := make(chan *Update, 8)
	ha, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, 10*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sess.watchOnlineChanges(context.Background())

	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.dels) != 1 || f.dels[0] != ha {
		t.Errorf("deleted %v, want a's 0x%X once the table caught up", f.dels, ha)
	}
	if n := infoBatches.Load(); n < 2 {
		t.Errorf("symbol entries read %d times, want a second look", n)
	}
}

// A poll carries the counter as one extra item. When it shows a change the
// watch has not reported yet, the poll starts the check, waits for it and
// reads again, so it never returns a value read before the check.
func TestOnlineChange_PollSeesTheCounterMove(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	counter := f.plc.handleFor(onlineChangeCounters[0])
	var reads, withCounter atomic.Int32
	srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
		reads.Add(1)
		n := len(req) / 12
		codes := make([]ReturnCode, n)
		data := make([][]byte, n)
		for i := range n {
			if binary.LittleEndian.Uint32(req[i*12+4:]) == counter {
				withCounter.Add(1)
				data[i] = binary.LittleEndian.AppendUint32(nil, f.count.Load())
				continue
			}
			data[i] = []byte{7, 0, 0, 0}
		}
		return buildSumRWResponse(codes, data)
	})
	events := make(chan Reason, 2)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(),
		WithOnSymbolVersionChanged(func(r Reason) { events <- r }))
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	sess.watchOnlineChanges(context.Background())

	f.count.Add(1) // the PLC changed; its notification has not arrived yet
	vals, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.b"})
	if err != nil || vals["MAIN.b"] != "7" {
		t.Fatalf("read = %v, %v", vals, err)
	}
	select {
	case r := <-events:
		ev, _ := sess.lastOnlineChange()
		if r != ReasonOnlineChange {
			t.Errorf("reason %s", r)
		}
		if ev.Current != ev.Previous+1 {
			t.Errorf("event %+v", ev)
		}
	default:
		t.Error("the poll saw the counter move but raised no event")
	}
	if n := reads.Load(); n != 2 {
		t.Errorf("%d reads, want the first and one after the check", n)
	}
	if n := withCounter.Load(); n != 2 {
		t.Errorf("counter carried in %d reads, want every read", n)
	}
}

// Close releases the counter's notification like every other one, so the PLC
// does not have to clean it up after the socket goes.
func TestOnlineChange_CloseReleasesTheCounter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	sess.watchOnlineChanges(context.Background())

	sess.releasePLCResources(false)
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.dels) != 1 || f.dels[0] != counterNotif {
		t.Errorf("deleted %v, want the counter's 0x%X", f.dels, counterNotif)
	}
	if sess.onlineChange.notif.Load() != 0 {
		t.Error("the watch still holds the released notification")
	}
}

// When the PLC drops this session's registrations without a disconnect, the
// heartbeat recovery re-subscribes; it registers the counter again too, or the
// watch would sit on a dead registration for the rest of the session.
func TestOnlineChange_HeartbeatRecoveryRegistersTheCounterAgain(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	ch := make(chan *Update, 8)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.b", 0, 10*time.Millisecond, TransModeServerCycle, ch); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	sess.watchOnlineChanges(context.Background())

	// A silence took every registration with it: the table forgets the dead
	// beat, and once a pass restored the subscriptions the counter comes back.
	const beat = 0xBEA7
	sess.notifications.heartbeatHandle.Store(beat)
	sess.startShell().postWait(shellMsg{do: func(sh *shell) {
		sh.runSubs(actForgetBeat{Handle: beat})
		sh.emitted(Event{Kind: EventSubscriptionsRestored})
	}})
	for deadline := time.Now().Add(2 * time.Second); f.counterAdds.Load() < 2 && time.Now().Before(deadline); {
		time.Sleep(10 * time.Millisecond)
	}
	if n := f.counterAdds.Load(); n != 2 {
		t.Errorf("counter registered %d times, want again after the recovery", n)
	}
}

// Every batched read also carries the symbol version, so a session that only
// polls notices a full download or a restart (TwinCAT 3 hands out the same
// handle numbers again) without a heartbeat. The strategy fires once.
func TestPoll_SymbolVersionMoveRunsTheStrategy(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var version atomic.Uint32
	version.Store(5)
	var withVersion atomic.Int32
	srv.onWriteRead(GroupSumupRead, func(req []byte) []byte {
		n := len(req) / 12
		var data []byte
		for i := range n {
			if binary.LittleEndian.Uint32(req[i*12:]) == uint32(GroupSymbolVersion) {
				withVersion.Add(1)
				data = append(data, byte(version.Load()))
				continue
			}
			data = append(data, make([]byte, binary.LittleEndian.Uint32(req[i*12+8:]))...)
		}
		return slices.Concat(make([]byte, n*4), data) // n return codes, then the data
	})
	reasons := make(chan Reason, 4)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionIgnore),
		WithOnSymbolVersionChanged(func(r Reason) { reasons <- r }))
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey("MAIN.b")] = &symbol{FullName: "MAIN.b", Name: "MAIN.b", DataType: "DINT", Length: 4, Handle: 0x42}
	sess.cache.symbolVersion = 5
	sess.cache.lock.Unlock()

	read := func() {
		t.Helper()
		if _, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.b"}); err != nil {
			t.Fatalf("read: %v", err)
		}
	}
	read()
	version.Store(6)
	read()
	read()
	select {
	case r := <-reasons:
		if r != ReasonSymbolVersionInvalid {
			t.Errorf("reason %s", r)
		}
	case <-time.After(time.Second):
		t.Fatal("the moved symbol version set nothing off")
	}
	select {
	case r := <-reasons:
		t.Errorf("second detection %s for one move", r)
	case <-time.After(100 * time.Millisecond):
	}
	if n := withVersion.Load(); n != 3 {
		t.Errorf("symbol version carried in %d reads, want 3", n)
	}
}

// A counter that moves on every read (a stale handle that now reads another,
// changing variable) must not make a batched read retry for ever.
func TestReadMultiple_OnlineChangeRetryIsBounded(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	counter := f.plc.handleFor(onlineChangeCounters[0])
	b := f.plc.handleFor("MAIN.b")
	srv.onRead(GroupSymbolValueByHandle, func(_ uint32, offset uint32, _ uint32) (ReturnCode, []byte) {
		switch offset {
		case counter:
			return ReturnCodeNoErrors, binary.LittleEndian.AppendUint32(nil, f.count.Add(1))
		case b:
			return ReturnCodeNoErrors, make([]byte, 4)
		default:
			return ReturnCodeDeviceSymbolNoFound, nil
		}
	})
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, []byte{1} })
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	sess.watchOnlineChanges(context.Background())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := sess.ReadMultipleSymbols(ctx, []string{"MAIN.b"})
	if ctx.Err() != nil {
		t.Fatal("ReadMultipleSymbols was still retrying after 5 s: the retry is not bounded")
	}
	if err == nil {
		t.Error("no error although every read saw the counter move; the values may predate the change")
	}
}

// removeName makes the fake answer 0x710 for name until restoreName.
func (f *fakeCounterPLC) removeName(name string) uint32 {
	f.plc.mu.Lock()
	defer f.plc.mu.Unlock()
	h := f.plc.handles[strings.ToLower(name)]
	delete(f.plc.handles, strings.ToLower(name))
	return h
}

func (f *fakeCounterPLC) restoreName(name string, h uint32) {
	f.plc.mu.Lock()
	f.plc.handles[strings.ToLower(name)] = h
	f.plc.mu.Unlock()
}

// subscribeOnCounter subscribes names on a counter session and forgets the adds.
func subscribeOnCounter(t *testing.T, sess *Session, f *fakeCounterPLC, names ...string) chan *Update {
	t.Helper()
	ch := make(chan *Update, 8)
	for _, n := range names {
		if _, err := sess.AddSymbolNotification(context.Background(), n, 0, 10*time.Millisecond, TransModeServerCycle, ch); err != nil {
			t.Fatalf("subscribe %s: %v", n, err)
		}
	}
	f.mu.Lock()
	f.adds = nil
	f.mu.Unlock()
	return ch
}

func (f *fakeCounterPLC) addsAt(offset uint32) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, a := range f.adds {
		if a.Offset == offset {
			n++
		}
	}
	return n
}

// A finished check reports what it found: changed and removed symbols in use.
func TestEvent_OnlineChangeApplied(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b", "MAIN.c")
	got := &eventLog{}
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat(), WithOnEvent(got.add))
	f.seedAt(sess, "MAIN.a", "INT", 2) // changed: the fake reports DINT
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	f.seedAt(sess, "MAIN.c", "DINT", 4)
	subscribeOnCounter(t, sess, f, "MAIN.a", "MAIN.b", "MAIN.c")
	sess.watchOnlineChanges(context.Background())
	f.removeName("MAIN.c")

	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)

	waitUntil(t, 2*time.Second, "the online-change event", func() bool {
		return firstEvent(got, EventOnlineChangeApplied) != nil
	})
	ev := firstEvent(got, EventOnlineChangeApplied)
	if ev.Changed != 1 || ev.Removed != 1 {
		t.Errorf("event Changed=%d Removed=%d, want 1 and 1", ev.Changed, ev.Removed)
	}
}

// A subscribed symbol an online change removed stays requested and is added
// again by the check after the change that brings it back.
func TestOnlineChange_RemovedSymbolReturnsWhenRestored(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.a", "MAIN.b")
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.a", "DINT", 4)
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	subscribeOnCounter(t, sess, f, "MAIN.a", "MAIN.b")
	sess.watchOnlineChanges(context.Background())

	hb := f.removeName("MAIN.b")
	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)
	if !slices.ContainsFunc(sess.requestedNames(), func(n string) bool { return strings.EqualFold(n, "MAIN.b") }) {
		t.Fatalf("removed b is no longer requested: %v", sess.requestedNames())
	}

	f.restoreName("MAIN.b", hb)
	f.change()
	time.Sleep(50 * time.Millisecond)
	waitCheckDone(t, sess)
	waitUntil(t, 3*time.Second, "b added again after it returned", func() bool { return f.addsAt(hb) > 0 })
}

// Every trigger of the counter registration goes through the shell, which runs
// one at a time: concurrent triggers make one registration, not a race.
func TestCounter_OneRegistrationUnderConcurrentTriggers(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 50*time.Millisecond)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	sess.startShell().postWait(shellMsg{do: func(sh *shell) {
		for range 5 {
			sh.watchCounter()
		}
	}})
	waitUntil(t, 2*time.Second, "the counter registered", func() bool { return sess.onlineChange.notif.Load() != 0 })
	time.Sleep(200 * time.Millisecond)
	if n := f.counterAdds.Load(); n != 1 {
		t.Errorf("counter registered %d times for five triggers, want 1", n)
	}
}

// A rewatch that arrives while a registration runs is not lost: the dead
// registration is replaced once the running one ends.
func TestCounter_RewatchDuringARegistrationRunsAgain(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	f := newFakeCounterPLC(t, srv, "MAIN.b")
	srv.delayBefore(CommandIDAddDeviceNotification, 0, 50*time.Millisecond)
	sess := newCounterSession(t, srv, WithoutNotificationHeartbeat())
	f.seedAt(sess, "MAIN.b", "DINT", 4)
	sess.startShell().postWait(shellMsg{do: func(sh *shell) {
		sh.watchCounter()
		sh.rewatchCounter()
	}})
	waitUntil(t, 2*time.Second, "a second registration", func() bool { return f.counterAdds.Load() >= 2 })
	time.Sleep(200 * time.Millisecond)
	if n := f.counterAdds.Load(); n != 2 {
		t.Errorf("counter registered %d times, want 2", n)
	}
}

// A drop during the check after an online change leaves the reload to the
// reconnect: no reload on the dead link, and no report of one.
func TestOnlineChange_DropDuringCheckLeavesTheReloadToTheReconnect(t *testing.T) {
	srv := startPipeServer(t)
	f := newFakeCounterPLC(t, srv, "MAIN.x")
	events := make(chan Event, 64)
	sess := pipeSession(t, srv, WithAutoReconnect(true), WithoutNotificationHeartbeat(),
		WithOnEvent(func(e Event) { events <- e }))
	t.Cleanup(func() { _ = sess.Close() })
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	cfg := NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange, MaxDelay: 10 * time.Millisecond}
	if _, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, make(chan *Update, 8)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for deadline := time.Now().Add(5 * time.Second); f.counterAdds.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the counter was never registered")
		}
	}
	srv.dropConnAfter(CommandIDReadWrite, 1) // the check's first request
	f.change()

	var before []EventKind
	for deadline := time.After(10 * time.Second); ; {
		select {
		case e := <-events:
			if e.Kind == EventReconnected {
				for _, k := range before {
					if k == EventSymbolsReloaded || k == EventOnlineChangeApplied {
						t.Errorf("events before the reconnect finished: %v; want no reload or applied change on the dead link", before)
						break
					}
				}
				if sess.onlineChangeChecking() {
					t.Error("reads still wait for a check the reconnect replaced")
				}
				return
			}
			before = append(before, e.Kind)
		case <-deadline:
			t.Fatalf("no reconnect; events so far: %v", before)
		}
	}
}

// A drop during an auto-reload leaves the reload to the reconnect: one
// onReconnect, and reads stop waiting for the reload the drop ended.
func TestAutoReload_DropDuringReloadLeavesItToTheReconnect(t *testing.T) {
	srv := startPipeServer(t)
	newFakeCounterPLC(t, srv, "MAIN.x")
	var ups atomic.Int32
	sess := pipeSession(t, srv, WithAutoReconnect(true), WithoutNotificationHeartbeat(),
		WithSymbolVersionStrategy(SymbolVersionAutoReload), WithOnReconnect(func() { ups.Add(1) }))
	t.Cleanup(func() { _ = sess.Close() })
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	cfg := NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerOnChange, MaxDelay: 10 * time.Millisecond}
	if _, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, make(chan *Update, 8)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	srv.dropConnAfter(CommandIDReadWrite, 1) // the reload's first request
	sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)

	for deadline := time.Now().Add(5 * time.Second); ups.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("no reconnect after the drop")
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := sess.awaitReload(ctx); err != nil {
		t.Errorf("reads still wait for the reload after the reconnect: %v", err)
	}
	time.Sleep(8 * time.Second) // past the old retries (1, 2 and 4 s)
	if n := ups.Load(); n != 1 {
		t.Errorf("onReconnect fired %d times, want 1: the reload ran again beside the reconnect", n)
	}
}
