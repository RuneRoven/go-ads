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

// The streak counts as stable only after a stretch of healthy ticks, and a
// recovery starts the stretch again.
func TestRecoveryStreak_StableAfterAStretch(t *testing.T) {
	r := recoveryStreak{stableTicks: 3}
	if r.stable {
		t.Error("before any healthy tick: want not stable")
	}
	for range 3 {
		r.healthyTick()
	}
	if !r.stable {
		t.Error("after a stable stretch: want stable")
	}
	r.attempt()
	if r.stable {
		t.Error("right after a recovery: want not stable until it holds again")
	}
}

// recoverySession subscribes nTags on the fake; its beat goroutine plays the PLC,
// beating while no more than carries subscriptions are live.
func recoverySession(t *testing.T, nTags int, opts ...SessionOption) (*Session, *fakeCounterPLC, *atomic.Int64, []string) {
	t.Helper()
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	return recoverySessionOn(t, srv, nTags, opts...)
}

// recoverySessionOn is recoverySession on a server the test scripts further.
func recoverySessionOn(t *testing.T, srv *scriptableServer, nTags int, opts ...SessionOption) (*Session, *fakeCounterPLC, *atomic.Int64, []string) {
	t.Helper()
	names := testNames("MAIN.v", nTags)
	f := newFakeCounterPLC(t, srv, names...)
	f.initialValues.Store(1 << 40) // every add gets its initial value, as on a real PLC
	// Heartbeat on, as recovery only runs with it, but slow enough that the
	// watcher never acts during the test; the test drives the beat count.
	sess := newCounterSession(t, srv, opts...)
	sess.heartbeatInterval = 30 * time.Second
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

// userDels lists the fake's deletes that are not the online-change counter,
// which is re-registered by design.
func userDels(f *fakeCounterPLC) []uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []uint32
	for _, h := range f.dels {
		if h != counterNotif {
			out = append(out, h)
		}
	}
	return out
}

func (sess *Session) liveCount() int {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	return len(sess.notifications.activeNotifications)
}

func liveAndWanted(sess *Session) (live, wanted int) {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	return len(sess.notifications.activeNotifications), len(sess.notifications.pending)
}

// dropLive forgets n live subscriptions locally, as if the PLC had stopped
// delivering them while the rest go on; they stay wanted.
func dropLive(sess *Session, n int) {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	for h := range sess.notifications.activeNotifications {
		if n == 0 {
			return
		}
		delete(sess.notifications.activeNotifications, h)
		n--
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
		{name: "not yet stable, all dead", streak: fresh, want: recoverAll},
		{name: "not yet stable, some live", streak: fresh, someLive: true, want: recoverMissing},
		{name: "not yet stable, runtime restarted", streak: fresh, restarted: true, want: recoverAll},
		{name: "not yet stable, some live, runtime restarted", streak: fresh, someLive: true, restarted: true, want: recoverAll},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := recoveryModeFor(&tc.streak, tc.someLive, tc.restarted); got != tc.want {
				t.Errorf("mode %d, want %d", got, tc.want)
			}
		})
	}
}

// Recovery restores the full set even when the PLC will not carry it; dropping
// it again is the heartbeat's to report.
func TestRecovery_RestoresTheFullSetWhenThePLCCarriesFewer(t *testing.T) {
	sess, f, carries, _ := recoverySession(t, 250)
	carries.Store(50)

	if got := sess.recoverDeadSubscriptions(recoverAll); got != recoveryDone {
		t.Fatalf("recovery outcome %d, want done", got)
	}
	if live, wanted := liveAndWanted(sess); live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want all 250 restored", live, wanted)
	}
	if adds := userAdds(f); adds != 250 {
		t.Errorf("%d adds, want 250", adds)
	}
}

// With part of the set still delivering, recovery re-adds every missing one
// and leaves the live ones alone.
func TestRecovery_MissingReAddsEveryMissingOne(t *testing.T) {
	sess, f, _, _ := recoverySession(t, 250)
	dropLive(sess, 100)

	if got := sess.recoverDeadSubscriptions(recoverMissing); got != recoveryDone {
		t.Fatalf("recovery outcome %d, want done", got)
	}
	if live, wanted := liveAndWanted(sess); live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want all 250", live, wanted)
	}
	if adds, dels := userAdds(f), userDels(f); adds != 100 || len(dels) != 0 {
		t.Errorf("%d adds and deletes %v, want 100 adds and no deletes", adds, dels)
	}
}

// A runtime that leaves RUN marks the next loss as explained, and the recovery
// that follows clears the mark.
func TestRuntimeRestartExplainsTheLoss(t *testing.T) {
	sess, _, _, _ := recoverySession(t, 50)
	sess.recordRuntimeState(ADSStateRun)
	sess.recordRuntimeState(ADSStateConfig)
	sess.recordRuntimeState(ADSStateRun)
	if !sess.runtimeLeftRun.Load() {
		t.Fatal("leaving RUN was not recorded")
	}
	if got := sess.recoverDeadSubscriptions(recoverAll); got != recoveryDone {
		t.Fatalf("recovery outcome %d, want done", got)
	}
	if sess.runtimeLeftRun.Load() {
		t.Error("after a recovery: runtimeLeftRun still set")
	}
	if live, wanted := liveAndWanted(sess); live != 50 || wanted != 50 {
		t.Errorf("live=%d wanted=%d, want all 50", live, wanted)
	}
}

// A re-subscribe refused by a runtime on its way to CONFIG is deferred, not
// failed: counted, it pushed .70 into backoff and RUN took minutes to recover.
func TestRecovery_RuntimeLeavingRunMidwayIsDeferred(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	sess, _, _, _ := recoverySessionOn(t, srv, 50)
	srv.setADSState(ADSStateConfig)
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		return addNotifResponse{Error: ReturnCodeGlobalTargetPortNotFound}
	})

	if got := sess.recoverDeadSubscriptions(recoverAll); got != recoveryDeferred {
		t.Errorf("recovery outcome %d with the runtime in CONFIG, want deferred (%d)", got, recoveryDeferred)
	}
	if _, wanted := liveAndWanted(sess); wanted != 50 {
		t.Errorf("wanted=%d after a deferred recovery, want all 50 kept", wanted)
	}
}

// 0x715 (client dropped, TwinCAT CE 2.10 after a link stall) is reported and the
// full set restored.
func TestRecovery_ClientUnknownIsReportedAndRestored(t *testing.T) {
	h := &testLogHandler{}
	sess, f, _, _ := recoverySession(t, 250, WithLogger(slog.New(h)))
	f.delCode.Store(uint32(ReturnCodeDeviceClientUnknown))

	if got := sess.recoverDeadSubscriptions(recoverAll); got != recoveryDone {
		t.Fatalf("recovery outcome %d, want done", got)
	}
	if live, wanted := liveAndWanted(sess); live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want all 250", live, wanted)
	}
	if !logged(h, "no longer knows this client") {
		t.Error("no log line naming the dropped client (0x715)")
	}
}

// 0x714 says only that the handles are gone while the client is still known;
// recovery restores the full set and does not claim the client was dropped.
func TestRecovery_HandleInvalidRestoresTheFullSet(t *testing.T) {
	h := &testLogHandler{}
	sess, f, carries, _ := recoverySession(t, 250, WithLogger(slog.New(h)))
	carries.Store(50)
	f.delCode.Store(uint32(ReturnCodeDeviceNotifyHandleInvalid))

	sess.recoverDeadSubscriptions(recoverAll)
	if live, wanted := liveAndWanted(sess); live != 250 || wanted != 250 {
		t.Errorf("live=%d wanted=%d, want all 250", live, wanted)
	}
	if logged(h, "no longer knows this client") {
		t.Error("0x714 was reported as a dropped client")
	}
}

func logged(h *testLogHandler, part string) bool {
	for _, r := range h.all() {
		if strings.Contains(r.Message, part) {
			return true
		}
	}
	return false
}

// Deleting a live subscription while others are missing lowers wanted by one, not
// to what is live: the missing ones stay due.
func TestDelete_KeepsTheWaitingSubscriptionsWanted(t *testing.T) {
	sess, _, _, _ := recoverySession(t, 50)
	dropLive(sess, 20)
	live, wanted := liveAndWanted(sess)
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

// Each delete answer lands in its own count; anything else is not gone.
func TestDeleteTally(t *testing.T) {
	tests := []struct {
		name  string
		codes []ReturnCode
		want  deleteTally
	}{
		{name: "deleted", codes: []ReturnCode{ReturnCodeNoErrors}, want: deleteTally{deleted: 1}},
		{name: "handle invalid", codes: []ReturnCode{ReturnCodeDeviceNotifyHandleInvalid}, want: deleteTally{handleGone: 1}},
		{name: "client unknown", codes: []ReturnCode{ReturnCodeDeviceClientUnknown}, want: deleteTally{clientGone: 1}},
		{name: "other refusal", codes: []ReturnCode{ReturnCodeDeviceServiceNotSupported}, want: deleteTally{}},
		{name: "mixed", codes: []ReturnCode{ReturnCodeNoErrors, ReturnCodeDeviceClientUnknown, ReturnCodeDeviceClientUnknown}, want: deleteTally{deleted: 1, clientGone: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got deleteTally
			for _, c := range tt.codes {
				got.add(c)
			}
			if got != tt.want {
				t.Errorf("tally of %v = %+v, want %+v", tt.codes, got, tt.want)
			}
		})
	}
}

// A recovery that ends below the full set, because the PLC refused some adds,
// says so at Error and keeps every subscription wanted.
func TestRecovery_PartialRestoreIsReportedAtError(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	h := &testLogHandler{}
	sess, _, _, _ := recoverySessionOn(t, srv, 250, WithLogger(slog.New(h)))
	var adds atomic.Int32
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		if n := adds.Add(1); n <= 200 {
			return addNotifResponse{Handle: 0x9000 + uint32(n)}
		}
		return addNotifResponse{Error: ReturnCodeDeviceNoMoreHandles}
	})

	sess.recoverDeadSubscriptions(recoverAll)
	live, wanted := liveAndWanted(sess)
	if live >= 250 || wanted != 250 {
		t.Fatalf("live=%d wanted=%d, want fewer than 250 live and all 250 wanted", live, wanted)
	}
	found := false
	for _, r := range h.recordsByLevel(slog.LevelError) {
		found = found || strings.Contains(r.Message, "restored only part")
	}
	if !found {
		t.Error("a recovery that restored only part of the set logged no Error saying so")
	}
}

// The runtime leaving RUN explains a failed re-subscribe; a transport fault or
// an ordinary refusal on a running PLC does not.
func TestRuntimeStoppedServing(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	wired, _ := newWiredTestSession(t, srv)
	var noClient Session // state read fails: no client
	tests := []struct {
		name  string
		sess  *Session
		state ADSState
		err   error
		want  bool
	}{
		{name: "gate refused", sess: &noClient, err: ErrRuntimeNotRunning, want: true},
		{name: "port gone, state unreadable", sess: &noClient, err: ReturnCodeGlobalTargetPortNotFound, want: true},
		{name: "other error, state unreadable", sess: &noClient, err: ErrTransportClosed, want: false},
		{name: "refusal while in RUN", sess: wired, state: ADSStateRun, err: ReturnCodeDeviceNoMoreHandles, want: false},
		{name: "refusal while in CONFIG", sess: wired, state: ADSStateConfig, err: ReturnCodeDeviceNoMoreHandles, want: true},
		{name: "nothing bound while in CONFIG", sess: wired, state: ADSStateConfig, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.state != 0 {
				srv.setADSState(tt.state)
			}
			if got := tt.sess.runtimeStoppedServing(context.Background(), tt.err); got != tt.want {
				t.Errorf("runtimeStoppedServing(%v) = %v, want %v", tt.err, got, tt.want)
			}
		})
	}
}

// A sum delete (0xF086) answered with 0x715 per item is counted as a dropped
// client, as the one-by-one fallback is.
func TestRelease_SumDeleteCountsClientUnknown(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		n := len(req) / 4
		out := make([]byte, 0, 4*n)
		for range n {
			out = binary.LittleEndian.AppendUint32(out, uint32(ReturnCodeDeviceClientUnknown))
		}
		return out
	})
	sess, _ := newWiredTestSession(t, srv)

	tally := sess.releaseNotificationHandles(context.Background(), []uint32{0x11, 0x12, 0x13}, "test")
	if tally != (deleteTally{clientGone: 3}) {
		t.Errorf("tally %+v, want 3 client unknown", tally)
	}
}
