package ads

import (
	"log/slog"
	"testing"
)

// Each key warns once; a nil repeatLog, as on a raw Client, always warns.
func TestRepeatLog_WarnsOncePerKey(t *testing.T) {
	var r repeatLog
	got := []slog.Level{r.level("a"), r.level("a"), r.level("b")}
	want := []slog.Level{slog.LevelWarn, slog.LevelDebug, slog.LevelWarn}
	for i := range want {
		if got[i] != want[i] {
			t.Errorf("call %d level %v, want %v", i, got[i], want[i])
		}
	}
	var none *repeatLog
	if l := none.level("a"); l != slog.LevelWarn {
		t.Errorf("nil repeatLog level %v, want Warn", l)
	}
}
