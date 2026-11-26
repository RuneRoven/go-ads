package ads

import "time"

// diagnostics runs the checks that only log: delivery rate, router memory and
// the opt-in task monitor. It never recovers anything, so it needs no heartbeat.
type diagnostics struct {
	gen    uint64
	rates  map[*symbolRate]uint64
	router routerWatch
	tasks  map[int]taskStat
}

// startDiagnostics starts the diagnostics goroutine once per session.
func (sess *Session) startDiagnostics() {
	sess.diagOnce.Do(func() {
		if !sess.trackGoroutineOn(&sess.diagWG, sess.runDiagnostics) {
			sess.logger.Debug("not starting diagnostics: the session is closed")
		}
	})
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
