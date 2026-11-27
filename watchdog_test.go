package ads

import (
	"slices"
	"testing"
	"time"
)

// Only a cyclic subscription silent for longer than both ten of its cycles and
// the floor counts as stalled; on-change subscriptions are never judged.
func TestStalledHandles(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	m := sess.notifications
	add := func(h uint32, name string, expect time.Duration, silentFor time.Duration) {
		r := m.rateFor(name, expect, 0)
		r.lastArrival.Store(int64(monoNow() - silentFor))
		m.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: name}, rate: r}
	}
	add(1, "MAIN.dead", 10*time.Millisecond, 20*time.Second)
	add(2, "MAIN.alive", 10*time.Millisecond, 50*time.Millisecond)
	add(3, "MAIN.slowCycleShortSilence", time.Second, 5*time.Second) // under 10 cycles
	add(4, "MAIN.onChange", 0, time.Hour)

	if got := sess.stalledHandles(10 * time.Second); !slices.Equal(got, []uint32{1}) {
		t.Errorf("stalled handles %v, want only MAIN.dead's [1]", got)
	}
}

// With a MaxDelay the PLC collects samples and sends them in bursts up to
// MaxDelay apart; a gap that long is not a stall.
func TestStalledHandles_AllowsMaxDelay(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	m := sess.notifications
	add := func(h uint32, name string, maxDelay time.Duration, silentFor time.Duration) {
		r := m.rateFor(name, 10*time.Millisecond, maxDelay)
		r.lastArrival.Store(int64(monoNow() - silentFor))
		m.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: name}, rate: r}
	}
	add(1, "MAIN.batched", 5*time.Second, 4*time.Second)
	add(2, "MAIN.batchedDead", 5*time.Second, 20*time.Second)

	if got := sess.stalledHandles(time.Second); !slices.Equal(got, []uint32{2}) {
		t.Errorf("stalled handles %v, want only MAIN.batchedDead's [2]", got)
	}
}
