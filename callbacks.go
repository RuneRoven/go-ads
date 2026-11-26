package ads

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// callbacks runs the caller's event callback on one goroutine, in event order.
// The shell never waits for it: a full queue coalesces by kind instead.
type callbacks struct {
	fn     func(Event)
	logger *slog.Logger
	slow   time.Duration // a call running longer logs one Warn

	mu      sync.Mutex
	queue   []Event
	stopped bool
	wake    chan struct{} // capacity 1: one pending wake-up is enough
	done    chan struct{}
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
func (c *callbacks) enqueue(ev Event) {
	c.mu.Lock()
	if c.stopped {
		c.mu.Unlock()
		return
	}
	if len(c.queue) < callbackQueue || !c.merge(ev) {
		c.queue = append(c.queue, ev)
	}
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// merge folds ev into the last queued event of its kind: counts add up, state
// and totals are the latest. It reports whether there was one.
func (c *callbacks) merge(ev Event) bool {
	if ev.Kind == EventReconnectGaveUp {
		return false
	}
	for i := len(c.queue) - 1; i >= 0; i-- {
		q := &c.queue[i]
		if q.Kind != ev.Kind {
			continue
		}
		lost, restored, changed, removed, count := q.Lost, q.Restored, q.Changed, q.Removed, q.Count
		*q = ev
		q.Lost, q.Restored, q.Changed, q.Removed, q.Count = lost+ev.Lost, restored+ev.Restored,
			changed+ev.Changed, removed+ev.Removed, count+ev.Count
		return true
	}
	return false
}

// run delivers queued events until stop.
func (c *callbacks) run() {
	defer close(c.done)
	for range c.wake {
		for {
			c.mu.Lock()
			if c.stopped || len(c.queue) == 0 {
				stopped := c.stopped
				c.mu.Unlock()
				if stopped {
					return
				}
				break
			}
			ev := c.queue[0]
			c.queue = c.queue[1:]
			c.mu.Unlock()
			c.call(ev)
		}
	}
}

func (c *callbacks) call(ev Event) {
	warn := time.AfterFunc(c.slow, func() {
		logCode(context.Background(), c.logger, slog.LevelWarn, CodeCallbackSlow, nil,
			"an event callback has been running for a while; later events wait for it", "kind", ev.Kind.String(), "after", c.slow)
	})
	defer warn.Stop()
	c.fn(ev)
}

// stop takes no new events; a callback running now still finishes. Close does
// not wait for it, so a callback may itself call Close.
func (c *callbacks) stop() {
	c.mu.Lock()
	c.stopped = true
	c.queue = nil
	c.mu.Unlock()
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

// emit hands ev to the caller's event callback, if one is set.
func (sess *Session) emit(ev Event) {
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
	if sess.onEvent == nil {
		return nil
	}
	sess.callbacksOnce.Do(func() {
		cb := newCallbacks(sess.onEvent, sess.logger)
		sess.cbs.Store(cb)
		go cb.run()
	})
	return sess.cbs.Load()
}
