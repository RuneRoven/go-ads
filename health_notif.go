package ads

import (
	"context"
	"log/slog"
	"slices"
	"sync/atomic"
	"time"
)

// notifCheck watches the heartbeat and the cyclic subscriptions on each tick
// and names what it sees; the subs table decides what to do about a loss.
type notifCheck struct {
	lastBeats uint64
	quiet     int  // ticks without a beat
	silent    int  // silent windows in a row (Confirm)
	reported  bool // this loss episode was reported (Observe)

	state      string // Ok, Stale, OldDropped; "" until judged
	healthy    int    // healthy ticks in a row
	lastFirst  uint64 // the first beat's count at the last tick
	firstQuiet int    // ticks the first beat stayed quiet while the last flowed
}

// notifLook is what one tick needs from the subs machine.
type notifLook struct {
	beating bool              // a heartbeat is registered
	canary  bool              // the first beat, older than the subscriptions, is registered
	live    map[uint32]subKey // the bound subscriptions
	since   int               // ticks since the last recovery pass
	wait    int               // ticks a stall waits after a recovery
	allowed int               // quiet ticks that make a silent window
	confirm bool              // silence needs two windows in a row
}

// notifHealth says how the tick went for the recovery streak.
type notifHealth int

const (
	notifNoVerdict notifHealth = iota // no beat to judge by
	notifHealthy
	notifUnhealthy
)

// notifVerdict is one tick's finding.
type notifVerdict struct {
	lost    []subKey
	silence bool // the heartbeat went silent: every live subscription is lost
	// oldDropped: the first beat stopped while the last flows; the PLC dropped
	// its older registrations, the subscriptions with them.
	oldDropped bool
	health     notifHealth
}

// look judges one tick. A quiet beat means the client is gone, not the data:
// silence handles that, so a stall counts only while the beat moves.
func (c *notifCheck) look(snap beatSnapshot, in notifLook) notifVerdict {
	var v notifVerdict
	beatQuiet := in.beating && snap.Beats == c.lastBeats
	stalled := false
	for _, h := range snap.Stalled {
		if k, ok := in.live[h]; ok && !beatQuiet {
			stalled = true
			if in.since >= in.wait {
				v.lost = append(v.lost, k)
			}
		}
	}
	if !in.beating || len(in.live) == 0 {
		c.lastBeats, c.quiet = snap.Beats, 0
		return v
	}
	if snap.Beats != c.lastBeats {
		c.lastBeats, c.quiet, c.silent = snap.Beats, 0, 0
		v.health = notifHealthy
		if stalled {
			v.health = notifUnhealthy // the beat flows, the data does not
		}
		c.watchFirst(snap, in, &v)
		if len(v.lost) == 0 {
			c.reported = false
		}
		return v
	}
	v.health = notifUnhealthy
	c.quiet++
	if c.quiet < in.allowed {
		return v
	}
	c.quiet = 0
	c.silent++
	if in.confirm && c.silent < 2 {
		return v
	}
	c.silent = 0
	for _, k := range in.live {
		v.lost = append(v.lost, k)
	}
	slices.Sort(v.lost)
	v.lost, v.silence = slices.Compact(v.lost), true
	return v
}

// watchFirst: a first beat quiet while the last flows means the PLC dropped its oldest
// registrations; those the stall check watches are judged by their own samples.
func (c *notifCheck) watchFirst(snap beatSnapshot, in notifLook, v *notifVerdict) {
	if !in.canary || snap.FirstBeats != c.lastFirst {
		c.lastFirst, c.firstQuiet = snap.FirstBeats, 0
		return
	}
	c.firstQuiet++
	if c.firstQuiet < in.allowed || len(v.lost) > 0 {
		return
	}
	c.firstQuiet = 0
	v.lost = v.lost[:0]
	for h, k := range in.live {
		if !slices.Contains(snap.Watched, h) {
			v.lost = append(v.lost, k)
		}
	}
	slices.Sort(v.lost)
	v.lost, v.oldDropped = slices.Compact(v.lost), true
	if len(v.lost) > 0 {
		v.health = notifUnhealthy
	}
}

// value is what the check sees now. A loss holds until the beat flows with
// nothing lost, or a new connection starts over.
func (c *notifCheck) value() string {
	if c.state == "" {
		return "Unknown"
	}
	return c.state
}

// judge records what a tick found. Ok needs two windows of healthy ticks: a
// handle added again can only be judged stalled after a window.
func (c *notifCheck) judge(v notifVerdict, allowed int) {
	switch {
	case v.oldDropped && len(v.lost) > 0:
		c.state, c.healthy = "OldDropped", 0
	case len(v.lost) > 0:
		c.state, c.healthy = "Stale", 0
	case v.health == notifHealthy:
		c.healthy++
		if c.healthy >= 2*allowed {
			c.state = "Ok"
		}
	default:
		c.healthy = 0
	}
}

// reset forgets the beat counts: a new connection or registration starts over.
func (c *notifCheck) reset() {
	c.lastBeats, c.quiet, c.silent = 0, 0, 0
	c.lastFirst, c.firstQuiet, c.state, c.healthy = 0, 0, "", 0
}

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
	logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifDeliverySlow, nil, "affectedSubscriptions", len(slow), "symbol", worst.name, "expectedEvery", worst.expect, "arrivedEvery", worst.actual.Round(time.Millisecond), "window", window)
	return next
}
