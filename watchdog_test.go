package ads

import (
	"encoding/binary"
	"sync"
	"testing"
	"time"
)

// Only a cyclic subscription silent for longer than both ten of its cycles and
// the floor counts as stalled; on-change subscriptions are never judged.
func TestStalledSubscriptions(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	m := sess.notifications
	add := func(h uint32, name string, expect, silentFor time.Duration) *symbolRate {
		r := m.rateFor(name, expect, 0)
		r.lastArrival.Store(int64(monoNow() - silentFor))
		m.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: name}, rate: r}
		return r
	}
	dead := add(1, "MAIN.dead", 10*time.Millisecond, 20*time.Second)
	add(2, "MAIN.alive", 10*time.Millisecond, 50*time.Millisecond)
	add(3, "MAIN.slowCycleShortSilence", time.Second, 5*time.Second) // under 10 cycles
	add(4, "MAIN.onChange", 0, time.Hour)

	stalled, example := sess.stalledSubscriptions(10 * time.Second)
	if len(stalled) != 1 || !stalled[dead] || example != "MAIN.dead" {
		t.Errorf("stalled=%d example=%q, want only MAIN.dead", len(stalled), example)
	}
}

// With a MaxDelay the PLC collects samples and sends them in bursts up to
// MaxDelay apart; a gap that long is not a stall.
func TestStalledSubscriptions_AllowsMaxDelay(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	m := sess.notifications
	add := func(h uint32, name string, maxDelay, silentFor time.Duration) *symbolRate {
		r := m.rateFor(name, 10*time.Millisecond, maxDelay)
		r.lastArrival.Store(int64(monoNow() - silentFor))
		m.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: name}, rate: r}
		return r
	}
	add(1, "MAIN.batched", 5*time.Second, 4*time.Second)
	dead := add(2, "MAIN.batchedDead", 5*time.Second, 20*time.Second)

	stalled, _ := sess.stalledSubscriptions(time.Second)
	if len(stalled) != 1 || !stalled[dead] {
		t.Errorf("stalled=%d, want only MAIN.batchedDead", len(stalled))
	}
}

// A stalled subscription is re-subscribed on its own: its handle released and
// its config added again, while healthy ones keep their handles.
func TestRecoverStalledSubscriptions_OnlyTheStalledOnes(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var mu sync.Mutex
	var deleted []uint32
	added := 0
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		mu.Lock()
		defer mu.Unlock()
		codes := make([]ReturnCode, len(req)/4)
		for i := range codes {
			deleted = append(deleted, binary.LittleEndian.Uint32(req[i*4:]))
		}
		return buildSumDeleteNotifPayload(codes)
	})
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		mu.Lock()
		defer mu.Unlock()
		items := make([]sumNotifResponse, len(req)/40)
		for i := range items {
			added++
			items[i] = sumNotifResponse{Handle: uint32(0x3000 + added), Error: ReturnCodeNoErrors}
		}
		return buildSumAddNotifPayload(items)
	})
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	ch := make(chan *Update, 8)
	cfgs := make([]NotificationConfig, 0, 2)
	for _, n := range []string{"MAIN.dead", "MAIN.alive"} {
		seedContextSymbol(sess, n, 0)
		cfgs = append(cfgs, NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: 10 * time.Millisecond})
	}
	if _, err := sess.AddSymbolNotifications(t.Context(), cfgs, ch); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	m := sess.notifications
	m.lock.Lock()
	handleOf := map[string]uint32{}
	for h, e := range m.activeNotifications {
		handleOf[e.Sym.FullName] = h
	}
	deadRate := m.rates[symbolKey("MAIN.dead")]
	m.lock.Unlock()

	if got := sess.recoverStalledSubscriptions(map[*symbolRate]bool{deadRate: true}); got != recoveryDone {
		t.Fatalf("outcome %v, want recoveryDone", got)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(deleted) != 1 || deleted[0] != handleOf["MAIN.dead"] {
		t.Errorf("deleted %x, want only MAIN.dead's handle 0x%X", deleted, handleOf["MAIN.dead"])
	}
	if added != 3 {
		t.Errorf("%d adds in total, want 3 (2 subscribe + 1 recovery)", added)
	}
	m.lock.Lock()
	defer m.lock.Unlock()
	now := map[string]uint32{}
	for h, e := range m.activeNotifications {
		now[e.Sym.FullName] = h
	}
	if now["MAIN.alive"] != handleOf["MAIN.alive"] || now["MAIN.dead"] == handleOf["MAIN.dead"] || now["MAIN.dead"] == 0 {
		t.Errorf("handles before %x after %x: want alive unchanged, dead replaced", handleOf, now)
	}
	if m.rates[symbolKey("MAIN.dead")] != deadRate {
		t.Error("the re-subscribed symbol lost its rate counter")
	}
}
