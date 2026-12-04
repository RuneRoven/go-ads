package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// fakeRouter answers the router status read (AMS port 1, IG 1) with maxMem
// and the free memory the test sets; ok false makes the read fail.
type fakeRouter struct {
	maxMem, avail atomic.Uint32
	ok            atomic.Bool
	reads         atomic.Int32
}

func newFakeRouter(srv *scriptableServer, maxMem uint32, avail uint32) *fakeRouter {
	r := &fakeRouter{}
	r.maxMem.Store(maxMem)
	r.avail.Store(avail)
	r.ok.Store(true)
	srv.onRead(Group(1), func(_ uint32, offset uint32, _ uint32) (ReturnCode, []byte) {
		r.reads.Add(1)
		if !r.ok.Load() || offset != 1 {
			return ReturnCodeDeviceServiceNotSupported, nil
		}
		b := binary.LittleEndian.AppendUint32(nil, r.maxMem.Load())
		return ReturnCodeNoErrors, append(binary.LittleEndian.AppendUint32(b, r.avail.Load()), make([]byte, 24)...)
	})
	return r
}

// guardSession is a counter session with five cached DINTs, MAIN.v1..v5.
func guardSession(t *testing.T, srv *scriptableServer, opts ...SessionOption) (*Session, *fakeCounterPLC, []NotificationConfig) {
	t.Helper()
	names := testNames("MAIN.v", 5)
	f := newFakeCounterPLC(t, srv, names...)
	sess := newCounterSession(t, srv, append([]SessionOption{WithoutNotificationHeartbeat()}, opts...)...)
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		f.seedAt(sess, n, "DINT", 4)
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: 100 * time.Millisecond}
	}
	return sess, f, cfgs
}

// With room to spare every subscription goes out, after one look at the router.
func TestRouterGuard_PlentyOfMemorySubscribesAll(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 1_900_000)
	sess, f, cfgs := guardSession(t, srv)

	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for i, x := range res {
		if x.Skipped != nil {
			t.Errorf("item %d skipped: %v", i, x.Skipped)
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.adds) != 5 || r.reads.Load() == 0 {
		t.Errorf("%d subscriptions sent after %d router reads, want 5 after at least 1", len(f.adds), r.reads.Load())
	}
}

// Only what leaves the reserve free is sent; the rest is skipped per item with
// CodeRouterMemoryLow and logged at Error.
func TestRouterGuard_StopsBeforeTheReserve(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	const maxMem = 2_000_000
	reserve := uint32(maxMem / 10)
	per := uint32(routerCostCyclic + 2*4)
	newFakeRouter(srv, maxMem, reserve+3*per+per/2) // room for three
	logs := &testLogHandler{}
	sess, f, cfgs := guardSession(t, srv, WithLogger(slog.New(logs)))

	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for i, x := range res {
		refused := errors.Is(x.Skipped, CodeRouterMemoryLow)
		if refused != (i >= 3) {
			t.Errorf("item %d: skipped=%v, want refused=%v", i, x.Skipped, i >= 3)
		}
	}
	f.mu.Lock()
	sent := len(f.adds)
	f.mu.Unlock()
	if sent != 3 {
		t.Errorf("%d subscriptions sent, want 3", sent)
	}
	if rec := logs.findByMessage("router"); rec == nil || rec.Level != slog.LevelError {
		t.Errorf("refusal logged as %+v, want an Error", rec)
	}
}

// A single subscribe is refused the same way.
func TestRouterGuard_RefusesASingleSubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	newFakeRouter(srv, 2_000_000, 200_000) // exactly the reserve
	sess, f, cfgs := guardSession(t, srv)

	_, err := sess.AddSymbolNotification(context.Background(), cfgs[0].SymbolName, 0, 100*time.Millisecond, TransModeServerCycle, make(chan *Update, 1))
	if !errors.Is(err, CodeRouterMemoryLow) {
		t.Fatalf("err = %v, want CodeRouterMemoryLow", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.adds) != 0 {
		t.Errorf("%d subscriptions sent, want none", len(f.adds))
	}
}

// A router that cannot be read does not block subscribing.
func TestRouterGuard_UnreadableRouterDoesNotBlock(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 0)
	r.ok.Store(false)
	sess, f, cfgs := guardSession(t, srv)

	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.adds) != 5 {
		t.Errorf("%d subscriptions sent, want 5", len(f.adds))
	}
}

// A subscribe that leaves less than a quarter of the router free warns, and

// A router that does not answer two reads in a row, each given the session's
// request timeout, is an overloaded PLC: nothing more is subscribed, and each
// subscription says why. One that answers with an error (no router status)
// does not block.
func TestRouterGuard_UnansweredRouterStopsTheSubscribe(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(Group(1), func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		time.Sleep(400 * time.Millisecond) // past the session's 150 ms request timeout
		return ReturnCodeNoErrors, make([]byte, 32)
	})
	sess, f, cfgs := guardSession(t, srv, WithRequestTimeout(150*time.Millisecond))

	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for i, r := range res {
		if !errors.Is(r.Skipped, ErrRouterUnresponsive) {
			t.Errorf("result %d: Skipped=%v, want ErrRouterUnresponsive", i, r.Skipped)
		}
	}
	if n := userAdds(f); n != 0 {
		t.Errorf("%d subscriptions sent to a PLC that does not answer, want none", n)
	}
}

// One router read lost on a bad network is retried, not taken for an
// overloaded PLC.
func TestRouterGuard_OneLostRouterReadIsRetried(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var reads atomic.Int32
	srv.onRead(Group(1), func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		if reads.Add(1) == 1 {
			// The first answer comes too late; this fake serves one request at a
			// time, so it must not hold the retry up past its own timeout.
			time.Sleep(220 * time.Millisecond)
		}
		b := binary.LittleEndian.AppendUint32(nil, 2_000_000)
		return ReturnCodeNoErrors, append(binary.LittleEndian.AppendUint32(b, 1_900_000), make([]byte, 24)...)
	})
	sess, f, cfgs := guardSession(t, srv, WithRequestTimeout(150*time.Millisecond))

	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	for i, r := range res {
		if r.Skipped != nil {
			t.Errorf("result %d: Skipped=%v, want subscribed", i, r.Skipped)
		}
	}
	if n := userAdds(f); n != 5 {
		t.Errorf("%d subscriptions sent, want 5", n)
	}
}

// still goes out.
func TestRouterGuard_WarnsBelowAQuarter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	newFakeRouter(srv, 2_000_000, 450_000) // 22.5 % free
	logs := &testLogHandler{}
	sess, f, cfgs := guardSession(t, srv, WithLogger(slog.New(logs)))

	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 8)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	f.mu.Lock()
	sent := len(f.adds)
	f.mu.Unlock()
	if sent != 5 {
		t.Errorf("%d subscriptions sent, want 5", sent)
	}
	if rec := logs.findByMessage("router"); rec == nil || rec.Level != slog.LevelWarn {
		t.Errorf("low router memory logged as %+v, want a Warn", rec)
	}
}

// The estimate covers what the lab PLCs measured: about twice the data for
// large symbols, and on TwinCAT 3 the samples MaxDelay buffers.
func TestRouterCost(t *testing.T) {
	const tc2, tc3 = 801, 851
	cases := []struct {
		name     string
		port     uint16
		mode     TransMode
		size     uint32
		cycle    time.Duration
		maxDelay time.Duration
		want     int64
	}{
		{name: "TwinCAT 2 cyclic DINT", port: tc2, mode: TransModeServerCycle, size: 4, want: routerCostCyclicTC2 + 8},
		{name: "TwinCAT 2 on-change large array", port: tc2, mode: TransModeServerOnChange, size: 18150, want: routerCostOnChangeTC2 + 36300},
		{name: "TwinCAT 2 buffers nothing extra", port: tc2, mode: TransModeServerCycle, size: 4, cycle: 10 * time.Millisecond, maxDelay: time.Second, want: routerCostCyclicTC2 + 8},
		{name: "TwinCAT 3 on-change DINT", port: tc3, mode: TransModeServerOnChange, size: 4, want: routerCostOnChange + 8},
		{name: "TwinCAT 3 maxDelay equal to the cycle", port: tc3, mode: TransModeServerCycle, size: 4, cycle: time.Second, maxDelay: time.Second, want: routerCostCyclic + 8},
		{name: "TwinCAT 3 100 buffered DINT samples", port: tc3, mode: TransModeServerCycle, size: 4, cycle: 10 * time.Millisecond, maxDelay: time.Second, want: routerCostCyclic + 8 + 2*100*12},
		{name: "TwinCAT 3 buffered samples capped", port: tc3, mode: TransModeServerCycle, size: 40, cycle: 10 * time.Millisecond, maxDelay: time.Second, want: routerCostCyclic + 80 + 8192},
		{name: "TwinCAT 3 large array buffer capped at 3x", port: tc3, mode: TransModeServerOnChange, size: 8000, cycle: 10 * time.Millisecond, maxDelay: time.Second, want: routerCostOnChange + 16000 + 24000},
		{name: "TwinCAT 3 in-context carries no cycle", port: tc3, mode: TransModeServerCycle2, size: 4, cycle: 3, maxDelay: time.Second, want: routerCostCyclic + 8},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess := &Session{lifecycle: newTestLifecycle(), target: AMSAddress{Port: tc.port}}
			got := sess.routerCost(SumNotificationRequest{Length: tc.size, TransmissionMode: tc.mode, CycleTime: tc.cycle, MaxDelay: tc.maxDelay})
			if got != tc.want {
				t.Errorf("routerCost(size %d, %s, cycle %s, maxDelay %s) = %d, want %d", tc.size, tc.mode, tc.cycle, tc.maxDelay, got, tc.want)
			}
		})
	}
}

// While subscriptions run, a router falling below its reserve is an Error, below
// a quarter a Warn, and a fast fall a Warn, each once per connection.
func TestRouterWatch(t *testing.T) {
	const maxMem = 2_000_000
	cases := []struct {
		name  string
		avail []uint32 // one reading per check
		want  Code     // code of the record expected, "" = none
		level slog.Level
	}{
		{name: "plenty free", avail: []uint32{1_900_000, 1_890_000, 1_895_000}},
		{name: "below the reserve", avail: []uint32{1_900_000, 150_000}, want: CodeRouterMemoryNearlyFull, level: slog.LevelError},
		{name: "below a quarter", avail: []uint32{1_900_000, 450_000}, want: CodeRouterMemoryQuarter, level: slog.LevelWarn},
		{name: "falling fast", avail: []uint32{1_900_000, 1_700_000, 1_300_000}, want: CodeRouterMemoryFalling, level: slog.LevelWarn},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			r := newFakeRouter(srv, maxMem, tc.avail[0])
			logs := &testLogHandler{}
			sess, _, _ := guardSession(t, srv, WithLogger(slog.New(logs)))
			var w routerWatch
			for _, a := range tc.avail {
				r.avail.Store(a)
				sess.watchRouter(context.Background(), &w)
			}
			rec := logs.findByMessage("router")
			if tc.want == "" {
				if rec != nil {
					t.Errorf("logged %q at %s, want nothing", rec.Message, rec.Level)
				}
				return
			}
			rec = logs.findByAttr("code", string(tc.want))
			if rec == nil || rec.Level != tc.level {
				t.Errorf("record for %q = %+v, want level %s", tc.want, rec, tc.level)
			}
		})
	}
}

// userAdds counts the fake's adds that are not the heartbeat.
func userAdds(f *fakeCounterPLC) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, a := range f.adds {
		if Group(a.Group) != GroupSymbolVersion {
			n++
		}
	}
	return n
}

// RouterStatus reads the PLC router's size and free memory on demand.
func TestRouterStatus_ReadsTheRouter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 450_000)
	sess, _, _ := guardSession(t, srv)
	st, err := sess.RouterStatus(context.Background())
	if err != nil {
		t.Fatalf("RouterStatus: %v", err)
	}
	if st.Size != 2_000_000 || st.Free != 450_000 {
		t.Errorf("RouterStatus = %+v, want size 2000000 free 450000", st)
	}
	r.ok.Store(false)
	if _, err := sess.RouterStatus(context.Background()); !errors.Is(err, CodeRouterMemoryUnreadable) {
		t.Errorf("unreadable router: err = %v, want %s", err, CodeRouterMemoryUnreadable)
	}
}

// Health's router check reports the last reading; it never reads the PLC itself.
func TestHealth_RouterFromTheLastReading(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 1_900_000)
	sess, _, _ := guardSession(t, srv)
	sess.startShell()
	router := func() string {
		for _, c := range sess.Health() {
			if c.Name == HealthRouter {
				return c.Value
			}
		}
		return "missing"
	}
	if got := router(); got != "Unknown" {
		t.Fatalf("before any reading: %q, want Unknown", got)
	}
	for _, tc := range []struct {
		avail uint32
		want  string
	}{{1_900_000, "Ok"}, {450_000, "Low"}, {150_000, "Critical"}} {
		r.avail.Store(tc.avail)
		var w routerWatch
		sess.watchRouter(context.Background(), &w)
		if got := router(); got != tc.want {
			t.Errorf("free %d: %q, want %q", tc.avail, got, tc.want)
		}
	}
}

// The state poll reads the first task's cycle counter in RUN; one that went
// back means a restart the poll did not see, and handles are resolved again.
func TestRuntimePoll_CounterBackwardsReportsRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &testLogHandler{}
		r := contractSession(t, contractNames, WithLogger(slog.New(logs)))
		var counter atomic.Uint32
		counter.Store(100_000)
		r.srv.onRead(Group(taskCountersGroup), func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
			return ReturnCodeNoErrors, binary.LittleEndian.AppendUint32(make([]byte, 0, 16), counter.Add(10))
		})
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if logs.findByAttr("code", string(CodeRuntimeRestartUnseen)) != nil {
			t.Fatal("restart reported while the counter only grew")
		}
		counter.Store(5)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if logs.findByAttr("code", string(CodeRuntimeRestartUnseen)) == nil {
			t.Error("counter went back, no restart reported")
		}
		r.sess.Close()
	})
}

// The levels change exactly at the reserve and at a quarter free: a reading on the
// line is the better level.
func TestRouterStatus_LevelBoundaries(t *testing.T) {
	const size = 2_000_000
	reserve := uint32(routerReserve(size))
	quarter := uint32(size / routerLowDiv)
	for _, tc := range []struct {
		name string
		free uint32
		want string
	}{
		{name: "one below the reserve", free: reserve - 1, want: "Critical"},
		{name: "at the reserve", free: reserve, want: "Low"},
		{name: "one below a quarter", free: quarter - 1, want: "Low"},
		{name: "at a quarter", free: quarter, want: "Ok"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := (RouterStatus{Size: size, Free: tc.free}).level(); got != tc.want {
				t.Errorf("free %d of %d: %q, want %q", tc.free, size, got, tc.want)
			}
		})
	}
}
