package ads

import (
	"context"
	"encoding/binary"
	"log/slog"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A recovery ramps until the subscriptions have held for a stable stretch since
// the last (re)subscribe; after that a loss is treated as one-off and everything
// is re-added at once.
func TestRecoveryStreak_SlowStartUntilStable(t *testing.T) {
	r := recoveryStreak{stableTicks: 3}
	if !r.needsSlowStart() {
		t.Error("before any stable stretch: want a slow start")
	}
	for range 3 {
		r.healthyTick()
	}
	if r.needsSlowStart() {
		t.Error("after a stable stretch: want a full recovery")
	}
	r.attempt()
	if !r.needsSlowStart() {
		t.Error("right after a recovery: want a slow start until it holds")
	}
	r.healthyTick()
	r.unhealthyTick()
	if !r.needsSlowStart() {
		t.Error("a recovery that did not hold: want a slow start")
	}
}

// slowStartSession is a session with nTags on-change subscriptions on the fake
// and a short ramp settle. The test's beat goroutine stands in for the PLC: it
// beats while no more than carries subscriptions are live.
func slowStartSession(t *testing.T, nTags int) (*Session, *fakeCounterPLC, *atomic.Int64, []string) {
	t.Helper()
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	return slowStartSessionOn(t, srv, nTags)
}

// slowStartSessionOn is slowStartSession on a server the test scripts further.
func slowStartSessionOn(t *testing.T, srv *scriptableServer, nTags int) (*Session, *fakeCounterPLC, *atomic.Int64, []string) {
	t.Helper()
	names := testNames("MAIN.v", nTags)
	f := newFakeCounterPLC(t, srv, names...)
	f.initialValues.Store(1 << 40) // every add gets its initial value, as on a real PLC
	// Heartbeat on, as recovery only runs with it, but slow enough that the
	// watcher never acts during the test; the test drives the beat count.
	sess := newCounterSession(t, srv)
	sess.heartbeatInterval = 30 * time.Second
	sess.slowStartSettle = 100 * time.Millisecond
	cfgs := make([]NotificationConfig, nTags)
	for i, n := range names {
		f.seedAt(sess, n, "DINT", 4)
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange}
	}
	if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 64)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	carries := &atomic.Int64{}
	carries.Store(1 << 30)
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(10 * time.Millisecond):
			}
			if int64(sess.liveCount()) <= carries.Load() {
				sess.notifications.heartbeatBeats.Add(1)
			}
		}
	}()
	f.mu.Lock()
	f.adds, f.dels = nil, nil
	f.mu.Unlock()
	return sess, f, carries, names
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

func liveAndWanted(sess *Session) (live, wanted int) {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	return len(sess.notifications.activeNotifications), len(sess.notifications.pending)
}

// A ramp stops when even its smallest step past what the PLC carries fails,
// keeps what it carried, takes the failed steps back, and keeps every
// subscription wanted.
func TestSlowStart_StopsWhereThePLCStopsDelivering(t *testing.T) {
	sess, f, carries, _ := slowStartSession(t, 250)
	carries.Store(200)
	sess.recoverDeadSubscriptions(recoverRampAll)

	live, wanted := liveAndWanted(sess)
	if live != 200 || wanted != 250 {
		t.Errorf("live=%d wanted=%d after the ramp stopped, want 200 live and all 250 wanted", live, wanted)
	}
	// Every step past 200 is taken back, on top of the old 250 and the beat
	// released at the start.
	f.mu.Lock()
	dels := 0
	for _, h := range f.dels {
		if h != counterNotif {
			dels++
		}
	}
	f.mu.Unlock()
	if adds := userAdds(f); adds <= 250 || dels-251 != adds-200 {
		t.Errorf("%d adds and %d deletes, want every step past 200 taken back (deletes-251 == adds-200)", adds, dels)
	}
}

// Two router reads in a row without an answer fail the step: an overloaded
// CX7000 stopped answering requests shortly before it dropped every subscription.
func TestSlowStart_UnansweredRouterReadFailsTheStep(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	sess, _, _, _ := slowStartSessionOn(t, srv, 250)
	sess.client.Load().requestTimeout = 150 * time.Millisecond
	var live atomic.Int64
	srv.onRead(Group(1), func(_, _, _ uint32) (ReturnCode, []byte) {
		if live.Load() > 30 {
			time.Sleep(400 * time.Millisecond) // past the session's request timeout
		}
		b := binary.LittleEndian.AppendUint32(nil, 9_000_000)
		return ReturnCodeNoErrors, append(binary.LittleEndian.AppendUint32(b, 9_000_000), make([]byte, 24)...)
	})
	stop := make(chan struct{})
	t.Cleanup(func() { close(stop) })
	go func() {
		for {
			select {
			case <-stop:
				return
			case <-time.After(5 * time.Millisecond):
				live.Store(int64(sess.liveCount()))
			}
		}
	}()
	sess.recoverDeadSubscriptions(recoverRampAll)

	if live, wanted := liveAndWanted(sess); live != 30 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want the ramp to stop at the 30 the PLC still answered with, all 250 wanted", live, wanted)
	}
}

// On-change values that never change send one first value each and nothing
// more. Counting those first values into the step's rate made every later step
// look slower than the first, and the ramp stopped on a healthy PLC.
func TestSlowStart_StaticOnChangeValuesDoNotStopTheRamp(t *testing.T) {
	sess, _, _, _ := slowStartSession(t, 400)
	sess.recoverDeadSubscriptions(recoverRampAll)

	if live, wanted := liveAndWanted(sess); live != 400 || wanted != 400 {
		t.Errorf("live=%d wanted=%d, want all 400 live", live, wanted)
	}
}

// A later ramp adds only what is missing and leaves the live subscriptions alone.
func TestSlowStart_RetryAddsOnlyTheMissing(t *testing.T) {
	sess, f, carries, _ := slowStartSession(t, 250)
	carries.Store(200)
	sess.recoverDeadSubscriptions(recoverRampAll)
	carries.Store(1 << 30)
	f.mu.Lock()
	f.adds, f.dels = nil, nil
	f.mu.Unlock()

	sess.recoverDeadSubscriptions(recoverRampMissing)

	live, wanted := liveAndWanted(sess)
	if live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d after the retry, want all 250", live, wanted)
	}
	f.mu.Lock()
	var dels []uint32 // the online-change counter is re-registered by design
	for _, h := range f.dels {
		if h != counterNotif {
			dels = append(dels, h)
		}
	}
	f.mu.Unlock()
	if adds := userAdds(f); adds != 50 || len(dels) != 0 {
		t.Errorf("retry made %d adds and deleted %v, want 50 adds and no deletes", adds, dels)
	}
}

// A healthy session's recovery re-adds everything at once, as before.
func TestRecovery_FullWhenStable(t *testing.T) {
	sess, f, _, _ := slowStartSession(t, 250)
	sess.recoverDeadSubscriptions(recoverAll)
	live, wanted := liveAndWanted(sess)
	if live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want all 250", live, wanted)
	}
	if adds := userAdds(f); adds != 250 {
		t.Errorf("%d adds, want 250", adds)
	}
}

func TestRecoveryModeFor(t *testing.T) {
	stable := recoveryStreak{stableTicks: 1}
	stable.healthyTick()
	fresh := recoveryStreak{stableTicks: 1}
	cases := []struct {
		name      string
		streak    recoveryStreak
		someLive  bool
		restarted bool
		want      recoveryMode
	}{
		{name: "stable, all dead", streak: stable, want: recoverAll},
		{name: "stable, some live", streak: stable, someLive: true, want: recoverAll},
		{name: "not yet stable, all dead", streak: fresh, want: recoverRampAll},
		{name: "not yet stable, some live", streak: fresh, someLive: true, want: recoverRampMissing},
		// A runtime that left RUN explains the loss: never an overload.
		{name: "not yet stable, runtime restarted", streak: fresh, restarted: true, want: recoverAll},
		{name: "not yet stable, some live, runtime restarted", streak: fresh, someLive: true, restarted: true, want: recoverAll},
	}
	for _, tc := range cases {
		if got := recoveryModeFor(&tc.streak, tc.someLive, tc.restarted); got != tc.want {
			t.Errorf("%s: mode %d, want %d", tc.name, got, tc.want)
		}
	}
}

// A runtime that leaves RUN marks the next loss as explained, and a recovery at
// once forgets what earlier ramps learned about collapses.
func TestRuntimeRestartExplainsTheLoss(t *testing.T) {
	sess, _, _, _ := slowStartSession(t, 50)
	sess.lastRampLive, sess.rampCollapseAt = 40, 40
	sess.recordRuntimeState(ADSStateRun)
	sess.recordRuntimeState(ADSStateConfig)
	sess.recordRuntimeState(ADSStateRun)
	if !sess.runtimeLeftRun.Load() {
		t.Fatal("leaving RUN was not recorded")
	}
	if got := sess.recoverDeadSubscriptions(recoverAll); got != recoveryDone {
		t.Fatalf("recovery outcome %d, want done", got)
	}
	if sess.runtimeLeftRun.Load() || sess.lastRampLive != 0 || sess.rampCollapseAt != 0 {
		t.Errorf("after a full recovery: leftRun=%v lastRampLive=%d collapseAt=%d, want all cleared",
			sess.runtimeLeftRun.Load(), sess.lastRampLive, sess.rampCollapseAt)
	}
	if live, wanted := liveAndWanted(sess); live != 50 || wanted != 50 {
		t.Errorf("live=%d wanted=%d, want all 50", live, wanted)
	}
}

// A step the PLC does not carry is retried at half the size, down to
// slowStartMinChunk, so the ramp settles near what the PLC carries instead of
// stopping at the first oversized step.
func TestSlowStart_HalvesTheStepToFindWhatThePLCCarries(t *testing.T) {
	sess, _, carries, _ := slowStartSession(t, 250)
	carries.Store(130)
	sess.recoverDeadSubscriptions(recoverRampAll)
	live, wanted := liveAndWanted(sess)
	if live < 120 || live > 130 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want 120..130 live (within one minimum step) and all 250 wanted", live, wanted)
	}
}

// A ramp that binds nothing is an overload, and the watcher backs off from it.
func TestSlowStart_NothingCarriedIsOverloaded(t *testing.T) {
	sess, _, carries, _ := slowStartSession(t, 50)
	carries.Store(0)
	if got := sess.recoverDeadSubscriptions(recoverRampAll); got != recoveryOverloaded {
		t.Errorf("outcome %d, want recoveryOverloaded", got)
	}
	if live, wanted := liveAndWanted(sess); live != 0 || wanted != 50 {
		t.Errorf("live=%d wanted=%d, want none live and all 50 wanted", live, wanted)
	}
}

// A ramp starts small and doubles: a PLC that carries less than the full step is
// never handed more than twice what it carried at the last check.
func TestSlowStart_StartsSmallAndDoubles(t *testing.T) {
	sess, _, _, _ := slowStartSession(t, 250)
	var steps []int
	sess.rampObserver = func(step int) { steps = append(steps, step) }
	sess.recoverDeadSubscriptions(recoverRampAll)
	want := []int{10, 20, 40, 80, 100}
	for i, w := range want {
		if i >= len(steps) || steps[i] != w {
			t.Fatalf("steps %v, want them to start %v", steps, want)
		}
	}
}

// After everything died again, the next full ramp stops at half of what the
// last ramp kept; the rest stays wanted.
func TestSlowStart_HalvesAfterACollapse(t *testing.T) {
	sess, _, _, _ := slowStartSession(t, 250)
	sess.lastRampLive = 120
	sess.recoverDeadSubscriptions(recoverRampAll)
	if live, wanted := liveAndWanted(sess); live != 60 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want 60 live (half of 120) and all 250 wanted", live, wanted)
	}
}

// A collapse is reported in plain numbers: how many the PLC dropped, how many
// come back, and the cap later retries keep to.
func TestSlowStart_ACollapseIsReportedWithItsNumbers(t *testing.T) {
	sess, _, _, _ := slowStartSession(t, 250)
	logs := &testLogHandler{}
	sess.logger = slog.New(logs)
	sess.lastRampLive = 120
	sess.recoverDeadSubscriptions(recoverRampAll)

	for _, r := range logs.root().records {
		if strings.Contains(r.Message, "dropped every subscription") {
			if r.Level != slog.LevelError || r.Attrs["dropped"] != "120" || r.Attrs["restoring"] != "60" ||
				r.Attrs["retryCap"] != "96" || r.Attrs["wanted"] != "250" {
				t.Errorf("report %+v, want Error dropped=120 restoring=60 retryCap=96 wanted=250", r)
			}
			return
		}
	}
	t.Error("no report of the collapse")
}

// A retry for the missing subscriptions stops below the lowest level at which
// everything collapsed before, so a slow overload does not repeat on every retry.
func TestSlowStart_RetryStaysBelowACollapse(t *testing.T) {
	sess, _, carries, _ := slowStartSession(t, 250)
	carries.Store(100)
	sess.recoverDeadSubscriptions(recoverRampAll) // keeps 100
	carries.Store(1 << 30)
	sess.rampCollapseAt = 150
	sess.recoverDeadSubscriptions(recoverRampMissing)
	if live, wanted := liveAndWanted(sess); live != 120 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want 120 live (80 %% of the collapse at 150) and all 250 wanted", live, wanted)
	}
}

// Retries never climb past the cap a collapse set: climbing back raised the load
// until the PLC dropped everything again, a swing that cost a full outage every
// few minutes (CX7000: 440 held, the raise to 484 collapsed). Only a recovery at
// once, after a stable stretch or a runtime restart, starts afresh.
func TestSlowStart_CapStaysWhenARetryHolds(t *testing.T) {
	sess, _, carries, _ := slowStartSession(t, 250)
	carries.Store(100)
	sess.recoverDeadSubscriptions(recoverRampAll)
	carries.Store(1 << 30)
	sess.rampCollapseAt = 150
	for range 5 {
		sess.recoverDeadSubscriptions(recoverRampMissing)
	}
	if sess.rampCollapseAt != 150 {
		t.Errorf("cap moved to %d after retries that held, want it to stay at 150", sess.rampCollapseAt)
	}
	if live, wanted := liveAndWanted(sess); live != 120 || wanted != 250 {
		t.Errorf("live=%d wanted=%d after retries, want 120 (80 %% of 150) live and all 250 wanted", live, wanted)
	}
}

// A step is judged by what the PLC delivered per subscription at the first step,
// not by a theoretical rate: a CX7000 at CycleTime 0 delivers ~116/s each,
// against the 1000/s a 1 ms task suggests. On-change values that do not change
// deliver nothing, which is not a collapse.
func TestRampRateHolds(t *testing.T) {
	cases := []struct {
		name               string
		baseline, perSub   float64
		cyclic             bool
		ok                 bool
		wantBaselineBecome float64
	}{
		{name: "first step sets the baseline", perSub: 116, cyclic: true, ok: true, wantBaselineBecome: 116},
		{name: "cyclic first step delivering nothing", perSub: 0, cyclic: true, ok: false},
		{name: "on-change values that do not change", perSub: 0, ok: true},
		{name: "steady", baseline: 116, perSub: 110, cyclic: true, ok: true, wantBaselineBecome: 116},
		{name: "fell below half", baseline: 116, perSub: 50, cyclic: true, ok: false, wantBaselineBecome: 116},
		{name: "on-change fell below half", baseline: 40, perSub: 10, ok: false, wantBaselineBecome: 40},
	}
	for _, tc := range cases {
		b := tc.baseline
		if got := rampRateHolds(&b, tc.perSub, tc.cyclic); got != tc.ok || (tc.ok && b != tc.wantBaselineBecome) {
			t.Errorf("%s: ok=%v baseline=%v, want ok=%v baseline=%v", tc.name, got, b, tc.ok, tc.wantBaselineBecome)
		}
	}
}

// Unsubscribing one of the live subscriptions while others are still waiting to
// be brought back lowers the wanted count by one, not to what is live: the
// waiting ones stay due for the next retry.
func TestDelete_KeepsTheWaitingSubscriptionsWanted(t *testing.T) {
	sess, _, carries, _ := slowStartSession(t, 50)
	carries.Store(30)
	sess.recoverDeadSubscriptions(recoverRampAll)
	live, wanted := liveAndWanted(sess)
	if live >= wanted {
		t.Fatalf("live=%d wanted=%d, want a partial set to start from", live, wanted)
	}
	sess.notifications.lock.Lock()
	var h uint32
	for k := range sess.notifications.activeNotifications {
		h = k
		break
	}
	sess.notifications.lock.Unlock()
	if err := sess.DeleteDeviceNotification(context.Background(), h); err != nil {
		t.Fatalf("delete: %v", err)
	}
	if want, have := sess.notifications.subscriptionGap(); want != wanted-1 || have != live-1 {
		t.Errorf("want=%d have=%d after deleting one, want %d and %d", want, have, wanted-1, live-1)
	}
}
