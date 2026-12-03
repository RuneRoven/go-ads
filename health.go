package ads

import (
	"slices"
	"strings"
	"time"
)

// Names of the checks Health reports.
const (
	HealthLink          = "link"          // Up, Down
	HealthRuntime       = "runtime"       // Run, NotServing, Other, Unknown, Off
	HealthNotifications = "notifications" // Ok, Stale, OldDropped, Unknown
	HealthRouter        = "router"        // Ok, Low, Critical, Unknown (last reading)
)

// HealthCheck is what one check sees now.
type HealthCheck struct {
	Name  string
	Value string
}

// Health reports what the session's checks see: whether the link is up, the
// PLC runtime's state, whether the subscriptions deliver, and the router's last
// reading. It never blocks on the PLC; a closed session reports Down and Unknown.
func (sess *Session) Health() []HealthCheck {
	out := []HealthCheck{
		{Name: HealthLink, Value: "Down"},
		{Name: HealthRuntime, Value: "Unknown"},
		{Name: HealthNotifications, Value: "Unknown"},
		{Name: HealthRouter, Value: "Unknown"},
	}
	if sess.lifecycle.state.load() == SessionStateConnected {
		out[0].Value = "Up"
	}
	sh := sess.sh.Load()
	if sh == nil {
		return out
	}
	sh.postWait(shellMsg{do: func(sh *shell) {
		out[1].Value = strings.TrimPrefix(string(sh.rt.value()), "Rt_")
		if sh.subs != nil {
			out[2].Value = sh.subs.notif.value()
		}
		out[3].Value = sh.router.level()
	}})
	return out
}

// stalledCycles is how many expected intervals a cyclic subscription may stay
// silent before it counts as stalled.
const stalledCycles = 10

var monoBase = time.Now()

// monoNow is a monotonic clock reading, immune to wall-clock steps.
func monoNow() time.Duration { return time.Since(monoBase) }

// cyclicHandles returns the live cyclic subscriptions the stall check watches,
// and those silent beyond stalledCycles of their interval and floor, plus MaxDelay.
func (sess *Session) cyclicHandles(floor time.Duration) ([]uint32, []uint32) {
	now := monoNow()
	var watched, stalled []uint32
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
		watched = append(watched, h)
		limit := max(stalledCycles*expect, floor) + time.Duration(e.rate.maxDelay.Load())
		if now-time.Duration(e.rate.lastArrival.Load()) > limit {
			stalled = append(stalled, h)
		}
	}
	slices.Sort(watched)
	slices.Sort(stalled)
	return watched, stalled
}

// diagnostics runs the checks that only log: delivery rate, router memory and
// the opt-in task monitor. It never recovers anything, so it needs no heartbeat.
type diagnostics struct {
	gen    uint64
	rates  map[*symbolRate]uint64
	router routerWatch
	tasks  map[int]taskStat
}

// startDiagnostics starts the diagnostics goroutine once per session.
func (sh *shell) startDiagnostics() {
	sh.sess.diagOnce.Do(func() { sh.spawn(sh.sess.runDiagnostics) })
}

func (sess *Session) runDiagnostics() {
	rate := time.NewTicker(deliveryCheckWindow)
	defer rate.Stop()
	router := time.NewTicker(routerWatchEvery)
	defer router.Stop()
	var taskC <-chan time.Time
	if sess.taskMonitorInterval > 0 {
		t := time.NewTicker(sess.taskMonitorInterval)
		defer t.Stop()
		taskC = t.C
	}
	var d diagnostics
	for {
		select {
		case <-sess.lifecycle.closedCh:
			return
		case <-rate.C:
			if d.ready(sess) && sess.subscribed() && !sess.subscribeInProgress() {
				d.rates = sess.checkDeliveryRates(d.rates, deliveryCheckWindow)
			}
		case <-router.C:
			if d.ready(sess) && sess.subscribed() {
				sess.watchRouter(sess.currentLifecycleCtx(), &d.router)
			}
		case <-taskC:
			if d.ready(sess) {
				d.tasks = sess.checkTasks(d.tasks)
			}
		}
	}
}

// ready reports whether a check can reach the PLC now. A new connection resets
// the rate and task counts, which are per handle and per runtime.
func (d *diagnostics) ready(sess *Session) bool {
	if sess.lifecycle.state.load() != SessionStateConnected {
		return false
	}
	if c := sess.client.Load(); c == nil || (c.ctx != nil && c.ctx.Err() != nil) {
		return false
	}
	if gen := sess.connectedGen(); gen != d.gen {
		d.gen, d.rates, d.tasks = gen, nil, nil
	}
	return true
}

// subscribed reports whether any notification is live.
func (sess *Session) subscribed() bool {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	return len(sess.notifications.activeNotifications) > 0
}
