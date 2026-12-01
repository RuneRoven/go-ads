package ads

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// EventKind names a change in a session's state that a caller may act on.
// The values are stable; new kinds may be added, so a switch needs a default.
type EventKind int

const (
	// EventReconnecting: the connection was lost; Err holds the cause.
	EventReconnecting EventKind = iota + 1
	// EventReconnected: the connection is ready again.
	EventReconnected
	// EventReconnectGaveUp: the reconnect attempts are used up; the session is closed.
	EventReconnectGaveUp
	// EventSubscriptionsLost: subscriptions stopped delivering (Lost, Live, Requested).
	EventSubscriptionsLost
	// EventSubscriptionsRestored: a restore pass ended (Restored, Live, Requested, Pending, Failed).
	EventSubscriptionsRestored
	// EventClientDropped: the PLC dropped this client and every registration of it (Count).
	EventClientDropped
	// EventCollapse: the restored subscriptions were lost again soon after a restore.
	EventCollapse
	// EventRepeatCollapse: three collapses without a stable stretch.
	EventRepeatCollapse
	// EventRuntimeLeftRun: the PLC runtime left RUN (State).
	EventRuntimeLeftRun
	// EventRuntimeReturnedToRun: the PLC runtime is in RUN again (State).
	EventRuntimeReturnedToRun
	// EventOnlineChangeApplied: an online change was checked (Changed, Removed).
	EventOnlineChangeApplied
	// EventSymbolsReloaded: the symbols were reloaded; Err is set when it failed.
	EventSymbolsReloaded
	// EventSubscriptionsDormant: subscriptions stopped being retried (Count).
	EventSubscriptionsDormant
)

var eventKindNames = map[EventKind]string{
	EventReconnecting:          "reconnecting",
	EventReconnected:           "reconnected",
	EventReconnectGaveUp:       "reconnect_gave_up",
	EventSubscriptionsLost:     "subscriptions_lost",
	EventSubscriptionsRestored: "subscriptions_restored",
	EventClientDropped:         "client_dropped",
	EventCollapse:              "collapse",
	EventRepeatCollapse:        "repeat_collapse",
	EventRuntimeLeftRun:        "runtime_left_run",
	EventRuntimeReturnedToRun:  "runtime_returned_to_run",
	EventOnlineChangeApplied:   "online_change_applied",
	EventSymbolsReloaded:       "symbols_reloaded",
	EventSubscriptionsDormant:  "subscriptions_dormant",
}

func (k EventKind) String() string {
	if name, ok := eventKindNames[k]; ok {
		return name
	}
	return "unknown"
}

// eventCodes is the code a failure event carries when no more specific one
// applies; a kind not listed is not a failure.
var eventCodes = map[EventKind]Code{
	EventReconnecting:         CodeSessionDisconnected,
	EventReconnectGaveUp:      CodeSessionReconnectExhausted,
	EventSubscriptionsLost:    CodeNotifSubscriptionsMissing,
	EventClientDropped:        CodeNotifClientUnknown,
	EventCollapse:             CodeNotifSubscriptionsMissing,
	EventRepeatCollapse:       CodeNotifRecoveryFlapping,
	EventRuntimeLeftRun:       CodeRuntimeNotRunning,
	EventSymbolsReloaded:      CodeSymbolReloadFailed,
	EventSubscriptionsDormant: CodeNotifSubscriptionDormant,
}

// Event reports a change in a session's state; see WithOnEvent. Only the
// counts that belong to Kind are set.
type Event struct {
	Kind EventKind
	// At is the wall time of the event, for display only.
	At time.Time

	Requested, Live, Pending, Failed        int
	Lost, Restored, Changed, Removed, Count int

	// State is the runtime state, for the runtime events.
	State ADSState
	// Err is set when the event is a failure; it carries Code and Category.
	Err *Error
}

// reasonCodes gives each stale-sample Reason its code.
var reasonCodes = map[Reason]Code{
	ReasonSymbolVersionInvalid: CodeSymbolStaleDetected,
	ReasonSymbolNotFound:       CodeSymbolNotFound,
	ReasonInvalidOffset:        CodeSymbolStaleDetected,
	ReasonSymbolNotActive:      CodeSymbolStaleDetected,
	ReasonNotifyHandleInvalid:  CodeNotifSubscriptionsMissing,
	ReasonInvalidSize:          CodeSymbolStaleDetected,
	ReasonReloadCapExhausted:   CodeSymbolReloadCapExhausted,
	ReasonReloadInProgress:     CodeSymbolStaleDetected,
	ReasonHeartbeatSilent:      CodeNotifHeartbeatObserveOnly,
	ReasonOnlineChange:         CodeSymbolStaleDetected,
}

// staleInfo is the StaleInfo for reason, with its code.
func staleInfo(reason Reason) *StaleInfo {
	return &StaleInfo{Reason: reason, Code: reasonCodes[reason]}
}

// callbacks runs the caller's callbacks on one goroutine, in the order things
// happened. The shell never waits for it: a full queue coalesces instead.
type callbacks struct {
	fn     func(Event) // WithOnEvent; nil when only legacy callbacks are set
	logger *slog.Logger
	slow   time.Duration // a call running longer logs one Warn

	mu      sync.Mutex
	queue   []cbItem
	stopped bool
	wake    chan struct{} // capacity 1: one pending wake-up is enough
	done    chan struct{}
}

// cbItem is one queued call: an event, or a legacy callback whose key names
// what it collapses with when the queue is full.
type cbItem struct {
	ev   Event
	call func()
	key  string
}

// callbackQueue is how many events wait before they coalesce by kind.
const callbackQueue = 16

// callbackSlow is how long a callback may run before it is reported.
const callbackSlow = 5 * time.Second

func newCallbacks(fn func(Event), logger *slog.Logger) *callbacks {
	return &callbacks{fn: fn, logger: logger, slow: callbackSlow, wake: make(chan struct{}, 1), done: make(chan struct{})}
}

// enqueue adds ev without blocking. Over callbackQueue it merges into the
// queued event of its kind; a give-up is never merged away.
func (c *callbacks) enqueue(ev Event) { c.add(cbItem{ev: ev}) }

// enqueueCall queues a legacy callback; over callbackQueue it replaces the
// queued one with the same key, so the latest state wins.
func (c *callbacks) enqueueCall(key string, fn func()) { c.add(cbItem{call: fn, key: key}) }

func (c *callbacks) add(it cbItem) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	if len(c.queue) < callbackQueue || !c.merge(it) {
		c.queue = append(c.queue, it)
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// merge folds ev into the last queued event of its kind: counts add up, state
// and totals are the latest. It reports whether there was one.
func (c *callbacks) merge(it cbItem) bool {
	if it.call != nil {
		for i := len(c.queue) - 1; i >= 0; i-- {
			if c.queue[i].call != nil && c.queue[i].key == it.key {
				c.queue[i].call = it.call
				return true
			}
		}
		return false
	}
	ev := it.ev
	if ev.Kind == EventReconnectGaveUp {
		return false
	}
	for i := len(c.queue) - 1; i >= 0; i-- {
		if c.queue[i].call != nil || c.queue[i].ev.Kind != ev.Kind {
			continue
		}
		q := &c.queue[i].ev
		lost, restored, changed, removed, count := q.Lost, q.Restored, q.Changed, q.Removed, q.Count
		*q = ev
		q.Lost, q.Restored, q.Changed, q.Removed, q.Count = lost+ev.Lost, restored+ev.Restored,
			changed+ev.Changed, removed+ev.Removed, count+ev.Count
		return true
	}
	return false
}

// run delivers queued items, logging under the session's ctx; after stop it delivers what was queued, then ends.
func (c *callbacks) run(ctx context.Context) {
	defer close(c.done)
	for range c.wake {
		for {
			c.mu.Lock()
			if len(c.queue) == 0 {
				stopped := c.stopped
				c.mu.Unlock()
				if stopped {
					return
				}
				break
			}
			it := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			c.call(ctx, it)
		}
	}
}

func (c *callbacks) call(ctx context.Context, it cbItem) {
	what := it.key
	if it.call == nil {
		what = it.ev.Kind.String()
	}
	warn := time.AfterFunc(c.slow, func() {
		logCode(ctx, c.logger, slog.LevelWarn, CodeCallbackSlow, nil, "kind", what, "after", c.slow)
	})
	defer warn.Stop()
	switch {
	case it.call != nil:
		it.call()
	case c.fn != nil:
		c.fn(it.ev)
	default:
	}
}

// stop takes no new items; what is queued is still delivered. Close does not
// wait for it, so a callback may itself call Close.
func (c *callbacks) stop() {
	c.mu.Lock()
	c.stopped = true
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// emit hands ev to the caller's event callback, if one is set.
func (sess *Session) emit(ev Event) {
	if sess.onEvent == nil {
		return
	}
	cb := sess.startCallbacks()
	if cb == nil {
		return
	}
	if ev.At.IsZero() {
		ev.At = time.Now()
	}
	cb.enqueue(ev)
}

// startCallbacks starts the callbacks goroutine once, when a callback is set.
func (sess *Session) startCallbacks() *callbacks {
	if sess.onEvent == nil && sess.onDisconnect == nil && sess.onReconnect == nil && sess.versionCallback == nil {
		return nil
	}
	sess.callbacksOnce.Do(func() {
		cb := newCallbacks(sess.onEvent, sess.logger)
		sess.cbs.Store(cb)
		go cb.run(sess.lifecycle.ctx)
	})
	return sess.cbs.Load()
}

// tellDisconnect queues onDisconnect, if set; a full queue keeps only the
// latest connection state.
func (sess *Session) tellDisconnect() {
	if f := sess.onDisconnect; f != nil {
		sess.startCallbacks().enqueueCall("connection", f)
	}
}

// tellReconnect queues onReconnect, if set.
func (sess *Session) tellReconnect() {
	if f := sess.onReconnect; f != nil {
		sess.startCallbacks().enqueueCall("connection", f)
	}
}

// tellVersion queues the version callback with r, if set; a full queue keeps
// one per reason.
func (sess *Session) tellVersion(r Reason) {
	if f := sess.versionCallback; f != nil {
		sess.startCallbacks().enqueueCall("version "+string(r), func() { f(r) })
	}
}
