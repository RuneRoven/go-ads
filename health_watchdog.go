package ads

import (
	"time"
)

// stalledCycles is how many expected intervals a cyclic subscription may stay
// silent before it counts as stalled.
const stalledCycles = 10

var monoBase = time.Now()

// monoNow is a monotonic clock reading, immune to wall-clock steps.
func monoNow() time.Duration { return time.Since(monoBase) }

// stalledHandles returns the live cyclic subscriptions silent beyond
// stalledCycles of their interval and floor, plus their MaxDelay.
func (sess *Session) stalledHandles(floor time.Duration) []uint32 {
	now := monoNow()
	var stalled []uint32
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	for h, e := range sess.notifications.activeNotifications {
		if e.rate == nil {
			continue
		}
		expect := time.Duration(e.rate.expect.Load())
		if expect <= 0 {
			continue
		}
		limit := max(stalledCycles*expect, floor) + time.Duration(e.rate.maxDelay.Load())
		if now-time.Duration(e.rate.lastArrival.Load()) > limit {
			stalled = append(stalled, h)
		}
	}
	return stalled
}
