package ads

import (
	"context"
	"time"
)

// slowStartChunk is how many subscriptions a ramp adds before it checks that the
// PLC still delivers; a step the PLC does not carry is retried at half the size
// down to slowStartMinChunk.
const (
	slowStartChunk    = 100
	slowStartMinChunk = 10
)

// rampSubscriptionsLocked re-adds the wanted subscriptions that are not live, a
// chunk at a time, and checks after each that the PLC still delivers. A chunk
// after which it does not is taken back and the ramp stops; every subscription
// stays wanted, so a later recovery tries the rest again. Returns the live and
// wanted counts and whether the ramp stopped early. Caller holds resubscribeMu.
//
// Without a ramp a recovery re-added a load the PLC had just dropped, and on a
// CX7000 that filled the router (4 of 4 runs); a client that never re-adds
// (Beckhoff AdsLib) kept ~30 of 200 and left the router alone.
func (sess *Session) rampSubscriptionsLocked(ctx context.Context) (live, wanted int, stopped bool) {
	sess.notifications.lock.Lock()
	all := make([]pendingNotification, len(sess.notifications.pending))
	copy(all, sess.notifications.pending)
	ch := sess.notifications.notificationChannel
	liveNames := sess.notifications.liveNotificationNames()
	sess.notifications.lock.Unlock()
	wanted = len(all)
	if ch == nil {
		return len(liveNames), wanted, false
	}
	var todo []pendingNotification
	for _, p := range all {
		if _, ok := liveNames[symbolKey(p.Config.SymbolName)]; !ok {
			todo = append(todo, p)
		}
	}
	todo = sess.filterValidPending(todo)
	// The beat is what tells a chunk the PLC still delivers.
	_ = sess.establishHeartbeat(ctx)

	// After a collapse of what the last ramp kept, aim at half of it and remember
	// the level; a retry for the missing ones stops at 80 % of the lowest such
	// level, since the PLC fell over there only after the ramp's check. The cap
	// only goes down: climbing back after a retry held swung the PLC into the
	// next collapse. A recovery at once clears it.
	if len(liveNames) == 0 && sess.lastRampLive > 0 {
		if sess.rampCollapseAt == 0 || sess.lastRampLive < sess.rampCollapseAt {
			sess.rampCollapseAt = sess.lastRampLive
		}
		restoring := min(len(todo), max(sess.lastRampLive/2, slowStartMinChunk))
		sess.logger.Error("the PLC dropped every subscription the last recovery kept; restoring fewer, and later retries stay below the level that collapsed",
			"dropped", sess.lastRampLive, "restoring", restoring, "retryCap", sess.rampCollapseAt*4/5, "wanted", wanted,
			"detail", "the PLC carried this load for a while and then stopped delivering all of it at once. Subscribe fewer symbols, structs instead of members, in-context modes on a slower task, a longer CycleTime, or poll")
		todo = todo[:restoring]
	} else if sess.rampCollapseAt > 0 {
		room := max(sess.rampCollapseAt*4/5-len(liveNames), 0)
		todo = todo[:min(room, len(todo))]
	}
	size := slowStartMinChunk
	var baseline float64 // samples per subscription per second at the first step
	for start := 0; start < len(todo); {
		chunk := todo[start:min(start+size, len(todo))]
		cfgs := make([]NotificationConfig, len(chunk))
		for i, p := range chunk {
			cfgs[i] = p.Config
		}
		if sess.rampObserver != nil {
			sess.rampObserver(len(chunk))
		}
		// One chunk, without the timeout retry of AddSymbolNotifications: a step
		// that times out is an overload, and re-sending it piled more onto a
		// CX7000 that then filled its router.
		// The rate is judged on the subscriptions live before the step: the new
		// ones' first values would make every later step look slower.
		samples, cyclic := sess.liveSamples()
		res, err := sess.addSymbolNotificationChunk(ctx, cfgs, ch)
		// Counted from here: only beats with the chunk in place prove delivery.
		beats := sess.notifications.heartbeatBeats.Load()
		var handles []uint32
		refused := err != nil
		for _, r := range res {
			if r.Skipped == nil && r.Error == ReturnCodeNoErrors {
				handles = append(handles, r.Handle)
			} else {
				refused = true
			}
		}
		select {
		case <-ctx.Done():
			return sess.rampEnded(wanted, true)
		case <-sess.lifecycle.closedCh:
			return sess.rampEnded(wanted, true)
		case <-time.After(sess.slowStartSettleTime()):
		}
		if refused || !sess.chunkDelivers(ctx, beats, len(handles), samples, cyclic, &baseline) {
			sess.retractNotifications(ctx, handles)
			if size/2 < slowStartMinChunk {
				return sess.rampEnded(wanted, true)
			}
			size /= 2
			continue
		}
		start += len(chunk)
		size = min(2*size, slowStartChunk)
	}
	return sess.rampEnded(wanted, len(todo) < wanted-len(liveNames))
}

// rampEnded records what the ramp kept for the next one and returns its result.
func (sess *Session) rampEnded(wanted int, stopped bool) (live, w int, s bool) {
	live = sess.liveCount()
	sess.lastRampLive = live
	return live, wanted, stopped
}

// slowStartSettleTime is how long a ramp waits after a step: the heartbeat's
// silence window, so a PLC that drops the load within it is caught at that step.
func (sess *Session) slowStartSettleTime() time.Duration {
	if sess.slowStartSettle > 0 {
		return sess.slowStartSettle
	}
	return time.Duration(sess.heartbeatAllowedMisses())*sess.heartbeatCycle() + 500*time.Millisecond
}

func (sess *Session) liveCount() int {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	return len(sess.notifications.activeNotifications)
}

// liveSamples snapshots the sample counts of every live subscription and
// reports whether any of them is cyclic.
func (sess *Session) liveSamples() (map[*symbolRate]uint64, bool) {
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	out := make(map[*symbolRate]uint64, len(sess.notifications.activeNotifications))
	cyclic := false
	for _, e := range sess.notifications.activeNotifications {
		if e.rate != nil {
			out[e.rate] = e.rate.samples.Load()
			cyclic = cyclic || e.rate.expect.Load() > 0
		}
	}
	return out, cyclic
}

// rampRateHolds judges a step by the samples per subscription per second against
// the first step's, not a theoretical rate: a CX7000 at CycleTime 0 delivered
// ~116/s each where a 1 ms task suggests 1000. Below half of it is a collapse.
// Cyclic subscriptions must deliver; on-change ones may not, if nothing changes.
func rampRateHolds(baseline *float64, perSub float64, cyclic bool) bool {
	if *baseline == 0 {
		*baseline = perSub
		return perSub > 0 || !cyclic
	}
	return perSub >= *baseline/2
}

// chunkDelivers reports whether the PLC still delivers after a step: the beat or
// the data advanced (an overloaded CX7000 kept delivering data with a dead beat),
// the PLC answered the router read and is above its reserve, and the live subscriptions still get at least
// half the per-subscription rate of the first step.
func (sess *Session) chunkDelivers(ctx context.Context, beats uint64, step int, before map[*symbolRate]uint64, cyclic bool, baseline *float64) bool {
	routerOK, avail := true, uint32(0)
	if c := sess.client.Load(); c != nil {
		maxMem, free, err, unanswered := c.routerMemoryAnswered(ctx)
		avail = free
		switch {
		case unanswered:
			// Two reads without an answer: overloaded. A PLC without router
			// status answers with an error.
			routerOK = false
		case err != nil:
			routerOK = true
		default:
			routerOK = maxMem == 0 || int64(free) >= max(int64(maxMem)/10, routerReserveMin)
		}
	}
	var got uint64
	for r, n := range before {
		got += r.samples.Load() - n
	}
	perSub := 0.0
	if len(before) > 0 {
		perSub = float64(got) / float64(len(before)) / sess.slowStartSettleTime().Seconds()
	}
	rateOK := len(before) == 0 || rampRateHolds(baseline, perSub, cyclic)
	aliveOK := sess.notifications.heartbeatHandle.Load() == 0 || sess.notifications.heartbeatBeats.Load() != beats || got > 0
	sess.logger.Debug("ramp step checked", "step", step, "aliveOK", aliveOK, "routerOK", routerOK,
		"routerFree", avail, "perSubscription", int64(perSub), "baseline", int64(*baseline))
	return aliveOK && routerOK && rateOK
}

// retractNotifications ends the given subscriptions on the PLC but keeps their
// configs on file, so they stay wanted.
func (sess *Session) retractNotifications(ctx context.Context, handles []uint32) {
	if len(handles) == 0 {
		return
	}
	sess.notifications.lock.Lock()
	for _, h := range handles {
		delete(sess.notifications.activeNotifications, h)
	}
	sess.notifications.lock.Unlock()
	sess.releaseNotificationHandles(ctx, handles, "the PLC did not carry this step of the ramp")
}
