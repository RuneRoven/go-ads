package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

// fakeRouter answers the router status read (AMS port 1, IG 1) with maxMem
// and the free memory the test sets; ok false makes the read fail.
type fakeRouter struct {
	maxMem, avail atomic.Uint32
	ok            atomic.Bool
	reads         atomic.Int32
}

func newFakeRouter(srv *scriptableServer, maxMem, avail uint32) *fakeRouter {
	r := &fakeRouter{}
	r.maxMem.Store(maxMem)
	r.avail.Store(avail)
	r.ok.Store(true)
	srv.onRead(Group(1), func(_, offset, _ uint32) (ReturnCode, []byte) {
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
// ErrRouterMemoryLow and logged at Error.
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
		refused := errors.Is(x.Skipped, ErrRouterMemoryLow)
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
	if !errors.Is(err, ErrRouterMemoryLow) {
		t.Fatalf("err = %v, want ErrRouterMemoryLow", err)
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
			sess := &Session{target: AMSAddress{Port: tc.port}}
			got := sess.routerCost(SumNotificationRequest{Length: tc.size, TransmissionMode: tc.mode, CycleTime: tc.cycle, MaxDelay: tc.maxDelay})
			if got != tc.want {
				t.Errorf("routerCost(size %d, %s, cycle %s, maxDelay %s) = %d, want %d", tc.size, tc.mode, tc.cycle, tc.maxDelay, got, tc.want)
			}
		})
	}
}
