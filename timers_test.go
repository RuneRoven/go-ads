package ads

import (
	"testing"
	"time"
)

// A fire counts only for an armed timer of that kind, at or after its time.
func TestTimers_FireOnlyWhenDue(t *testing.T) {
	now := time.Unix(1000, 0)
	tests := []struct {
		name string
		kind timerKind
		at   time.Duration
		want bool
	}{
		{name: "other kind", kind: 2, at: 2 * time.Second, want: false},
		{name: "early", kind: 1, at: 500 * time.Millisecond, want: false},
		{name: "due", kind: 1, at: time.Second, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tm := fsmTimers{}
			tm.arm(1, now.Add(time.Second))
			if got := tm.fire(tt.kind, now.Add(tt.at)); got != tt.want {
				t.Errorf("fire = %v, want %v", got, tt.want)
			}
		})
	}
}

// A fire queued before a stop is stale.
func TestTimers_FireAfterStopIsStale(t *testing.T) {
	now := time.Unix(1000, 0)
	tm := fsmTimers{}
	tm.arm(1, now.Add(time.Second))
	tm.stop(1)
	if tm.fire(1, now.Add(time.Hour)) {
		t.Error("a fire after the stop counted")
	}
}
