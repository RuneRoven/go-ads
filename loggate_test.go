package ads

import (
	"log/slog"
	"testing"
	"time"
)

func TestLogGate_OnceThenDebug(t *testing.T) {
	var g logGate
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("first once = %v, want Warn", got)
	}
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelDebug {
		t.Errorf("second once = %v, want Debug", got)
	}
	if got := g.once(0, "other", slog.LevelError); got != slog.LevelError {
		t.Errorf("another key = %v, want Error", got)
	}
}

func TestLogGate_OncePerConnection(t *testing.T) {
	var g logGate
	g.once(1, "k", slog.LevelWarn)
	if got := g.once(1, "k", slog.LevelWarn); got != slog.LevelDebug {
		t.Errorf("same connection = %v, want Debug", got)
	}
	if got := g.once(2, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("new connection = %v, want Warn", got)
	}
}

func TestLogGate_ForgetStartsAgain(t *testing.T) {
	var g logGate
	g.once(0, "k", slog.LevelWarn)
	g.forget(0, "k")
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("after forget = %v, want Warn", got)
	}
}

func TestLogGate_EveryCountsWhatItHeld(t *testing.T) {
	var g logGate
	t0 := time.Now()
	if ok, held := g.every("k", time.Minute, t0); !ok || held != 0 {
		t.Fatalf("first every = %v, %d; want true, 0", ok, held)
	}
	for i := range 3 {
		if ok, _ := g.every("k", time.Minute, t0.Add(time.Duration(i+1)*time.Second)); ok {
			t.Fatalf("every inside the interval reported")
		}
	}
	ok, held := g.every("k", time.Minute, t0.Add(time.Minute))
	if !ok || held != 3 {
		t.Errorf("every after the interval = %v, %d; want true, 3", ok, held)
	}
}

func TestLogGate_ZeroValueAndNilAreUsable(t *testing.T) {
	var g *logGate
	if got := g.once(0, "k", slog.LevelWarn); got != slog.LevelWarn {
		t.Errorf("nil gate once = %v, want Warn", got)
	}
	if ok, _ := g.every("k", time.Second, time.Now()); !ok {
		t.Error("nil gate every held a line")
	}
}

// monoAt is a monoNanos reading offset by d, for seeding windows in tests.
func monoAt(d time.Duration) int64 { return monoNanos() + int64(d) }
