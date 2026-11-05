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

// stalledSubscriptions returns the cyclic subscriptions silent beyond stalledCycles
// of their interval and floor, plus their MaxDelay, and one of their names.
func (sess *Session) stalledSubscriptions(floor time.Duration) (map[*symbolRate]bool, string) {
	now := monoNow()
	stalled := map[*symbolRate]bool{}
	example := ""
	sess.notifications.lock.Lock()
	defer sess.notifications.lock.Unlock()
	for _, e := range sess.notifications.activeNotifications {
		if e.rate == nil {
			continue
		}
		expect := time.Duration(e.rate.expect.Load())
		if expect <= 0 {
			continue
		}
		limit := max(stalledCycles*expect, floor) + time.Duration(e.rate.maxDelay.Load())
		if now-time.Duration(e.rate.lastArrival.Load()) <= limit {
			continue
		}
		if !stalled[e.rate] && example == "" {
			example = e.Sym.FullName
		}
		stalled[e.rate] = true
	}
	return stalled, example
}

// recoverStalledSubscriptions re-subscribes only the stalled subscriptions:
// their handles are released and their stored configs added again. A config
// that fails to bind stays on file, and the gap check takes it from there.
func (sess *Session) recoverStalledSubscriptions(stalled map[*symbolRate]bool) recoveryOutcome {
	if !sess.admitBackgroundWork() {
		return recoveryFailed
	}
	if state, known := sess.knownRuntimeState(); known && runtimeDefinitelyNotServing(state) {
		return recoveryDeferred
	}
	ctx := sess.currentLifecycleCtx()
	sess.notifications.resubscribeMu.Lock()
	defer sess.notifications.resubscribeMu.Unlock()

	m := sess.notifications
	m.lock.Lock()
	var handles []uint32
	for h, e := range m.activeNotifications {
		if stalled[e.rate] {
			handles = append(handles, h)
			delete(m.activeNotifications, h)
		}
	}
	var cfgs []NotificationConfig
	for _, p := range m.pending {
		if stalled[m.rates[symbolKey(p.Config.SymbolName)]] {
			cfgs = append(cfgs, p.Config)
		}
	}
	channel := m.notificationChannel
	m.lastSubscribeNs.Store(time.Now().UnixNano()) // late samples of the old handles are not orphans
	m.lock.Unlock()

	sess.releaseNotificationHandles(ctx, handles, "stalled cyclic subscriptions before re-subscribing")
	if len(cfgs) == 0 || channel == nil {
		return recoveryFailed
	}
	results, err := sess.AddSymbolNotifications(ctx, cfgs, channel)
	bound := 0
	for _, r := range results {
		if r.Skipped == nil && r.Error == ReturnCodeNoErrors {
			bound++
		}
	}
	if err != nil || bound == 0 {
		sess.logger.Error("re-subscribing stalled cyclic subscriptions failed; keeping them on file",
			"error", err, "configs", len(cfgs))
		return recoveryFailed
	}
	sess.logger.Info("stalled cyclic subscriptions re-subscribed", "requested", len(cfgs), "bound", bound)
	return recoveryDone
}

// handleStalled reports stalled cyclic subscriptions and, unless the caller chose
// Observe, re-subscribes them; every attempt feeds the shared backoff.
func (sess *Session) handleStalled(stalled map[*symbolRate]bool, example string, streak *recoveryStreak) {
	msg := "cyclic subscriptions stopped delivering while the heartbeat continues"
	args := []any{
		"stalled", len(stalled), "symbol", example,
		"detail", "a cyclic subscription must deliver every cycle; the PLC dropped these, usually under more notification load than it can carry",
	}
	if streak.failures == 0 {
		sess.logger.Error(msg, args...)
	} else {
		sess.logger.Debug(msg, append(args, "retry", streak.failures)...)
	}
	if sess.heartbeatRecoveryMode() == HeartbeatRecoveryObserve {
		streak.attempt()
		return
	}
	if sess.recoverStalledSubscriptions(stalled) != recoveryDeferred {
		streak.attempt()
		sess.warnIfFlapping(streak.failures)
	}
}
