package ads

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func healthOf(t *testing.T, s *Session) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, c := range s.Health() {
		out[c.Name] = c.Value
	}
	return out
}

// Health names what each check sees: a working session is Up, in RUN, with
// its notifications delivering; dead subscriptions turn notifications Stale.
func TestHealth_ReportsEachCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		settle(30 * time.Second)
		h := healthOf(t, r.sess)
		want := map[string]string{HealthLink: "Up", HealthRuntime: "Run", HealthNotifications: "Ok"}
		for k, v := range want {
			if h[k] != v {
				t.Errorf("healthy: %s = %q, want %q (all %v)", k, h[k], v, h)
			}
		}
		r.plc.deaf.Store(true) // re-adds do not deliver either
		r.plc.deafen(true)     // the beat flows, the subscriptions do not
		settle(time.Minute)
		if got := healthOf(t, r.sess)[HealthNotifications]; got != "Stale" {
			t.Errorf("subscriptions silent, beat alive: notifications = %q, want Stale", got)
		}
		r.sess.Close()
		if got := healthOf(t, r.sess)[HealthLink]; got != "Down" {
			t.Errorf("closed: link = %q, want Down", got)
		}
	})
}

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

	watched, stalled := sess.cyclicHandles(10 * time.Second)
	if !slices.Equal(stalled, []uint32{1}) {
		t.Errorf("stalled handles %v, want only MAIN.dead's [1]", stalled)
	}
	if !slices.Equal(watched, []uint32{1, 2, 3}) {
		t.Errorf("watched handles %v, want the cyclic [1 2 3], not MAIN.onChange", watched)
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

	if _, got := sess.cyclicHandles(time.Second); !slices.Equal(got, []uint32{2}) {
		t.Errorf("stalled handles %v, want only MAIN.batchedDead's [2]", got)
	}
}

// Durations come from the monotonic clock: wall-clock nanoseconds jump when the
// host sleeps or the clock is set, and windows measured with them misfire.
func TestNoWallClockArithmetic(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			if strings.Contains(line, "time.Now().UnixNano()") {
				t.Errorf("%s:%d measures time with wall-clock nanoseconds: %s", f, i+1, strings.TrimSpace(line))
			}
		}
	}
}
