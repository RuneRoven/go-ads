package ads

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
)

const (
	// deliveryCheckWindow is how much delivery each rate check looks back on.
	deliveryCheckWindow = 30 * time.Second
	// deliverySlowFactor is how much slower than expected counts as not keeping up.
	deliverySlowFactor = 3
)

// symbolRate counts a subscription's samples across re-subscribes, so a PLC
// that keeps losing and regaining it is still judged over whole windows.
type symbolRate struct {
	samples     atomic.Uint64
	expect      atomic.Int64 // time.Duration; 0 = no expectation
	maxDelay    atomic.Int64 // time.Duration the PLC may hold samples back
	lastArrival atomic.Int64 // monoNow() of the last sample or (re)subscribe
}

// rateFor returns the symbol's rate, creating it on first subscribe, and sets
// its expectation. Caller holds notifications.lock.
func (m *notificationManager) rateFor(name string, expect time.Duration, maxDelay time.Duration) *symbolRate {
	if m.rates == nil {
		m.rates = make(map[string]*symbolRate)
	}
	key := symbolKey(name)
	r := m.rates[key]
	if r == nil {
		r = &symbolRate{}
		m.rates[key] = r
	}
	r.expect.Store(int64(expect))
	r.maxDelay.Store(int64(maxDelay))
	r.lastArrival.Store(int64(monoNow())) // a fresh subscription is not stalled yet
	return r
}

// expectedInterval is how often a subscription should deliver, from cached task
// cycles only; 0 when nothing can be expected, as for ServerOnChange.
func (sess *Session) expectedInterval(r notifRequest) time.Duration {
	sess.plcTasksMu.Lock()
	defer sess.plcTasksMu.Unlock()
	cached := func(i int) time.Duration {
		if sess.plcTasks.client != sess.client.Load() {
			return 0
		}
		return sess.plcTasks.tasks[i].cycle
	}
	switch {
	case r.mode == TransModeServerCycle:
		return max(r.cycle, cached(1))
	case r.mode == TransModeServerCycle2 && r.ctxMask != 0:
		return cached(int(r.ctxMask) + 1)
	default:
		return 0
	}
}

// checkDeliveryRates warns once per connection about cyclic subscriptions that
// delivered far fewer samples than expected since prev; returns the next snapshot.
func (sess *Session) checkDeliveryRates(prev map[*symbolRate]uint64, window time.Duration) map[*symbolRate]uint64 { //nolint:unparam // the window is named where it is chosen
	type slowSub struct {
		name           string
		expect, actual time.Duration
	}
	next := make(map[*symbolRate]uint64)
	var slow []slowSub
	sess.notifications.lock.Lock()
	for _, e := range sess.notifications.activeNotifications {
		if e.rate == nil {
			continue
		}
		if _, done := next[e.rate]; done {
			continue // old and new handle of one re-subscribe share the rate
		}
		expect := time.Duration(e.rate.expect.Load())
		if expect <= 0 {
			continue
		}
		n := e.rate.samples.Load()
		next[e.rate] = n
		before, seen := prev[e.rate]
		if !seen {
			continue // first subscribed during this window: nothing to judge yet
		}
		delta := uint64(0)
		if n > before {
			delta = n - before
		}
		if delta*uint64(deliverySlowFactor)*uint64(expect) >= uint64(window) {
			continue
		}
		actual := window
		if delta > 0 {
			actual = window / time.Duration(delta)
		}
		slow = append(slow, slowSub{name: e.Sym.FullName, expect: expect, actual: actual})
	}
	sess.notifications.lock.Unlock()
	if len(slow) == 0 || !sess.warnOncePerConnection("slowDelivery") {
		return next
	}
	worst := slow[0]
	for _, s := range slow[1:] {
		if s.actual*worst.expect > worst.actual*s.expect {
			worst = s
		}
	}
	logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifDeliverySlow, nil, "notifications arrive far slower than their cycle; the PLC is not keeping up", "affectedSubscriptions", len(slow), "symbol", worst.name, "expectedEvery", worst.expect, "arrivedEvery", worst.actual.Round(time.Millisecond), "window", window, "detail", "too many notifications or too short cycle times for this PLC; raise the cycle times, subscribe to structs or arrays instead of single members, or use fewer subscriptions")
	return next
}
