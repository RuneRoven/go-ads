package ads

import (
	"log/slog"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// eventLog collects the events a callback receives.
type eventLog struct {
	mu     sync.Mutex
	events []Event
}

func (l *eventLog) add(ev Event) {
	l.mu.Lock()
	l.events = append(l.events, ev)
	l.mu.Unlock()
}

func (l *eventLog) kinds() []EventKind {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make([]EventKind, len(l.events))
	for i, ev := range l.events {
		out[i] = ev.Kind
	}
	return out
}

// Validates: R-SES-028. Leaving and returning to RUN reach WithOnEvent, in order,
// with the state the runtime moved to.
func TestEvent_RuntimeLeftAndReturned(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		sess := newTestConnection()
		defer sess.lifecycle.shutdown()
		WithOnEvent(got.add)(sess)

		for _, st := range []ADSState{ADSStateRun, ADSStateConfig, ADSStateRun} {
			sess.recordRuntimeState(st)
		}
		synctest.Wait()
		want := []EventKind{EventRuntimeLeftRun, EventRuntimeReturnedToRun}
		if k := got.kinds(); !slices.Equal(k, want) {
			t.Fatalf("events = %v, want %v", k, want)
		}
		left := got.events[0]
		if left.State != ADSStateConfig || left.Err == nil || left.Err.Code != CodeRuntimeNotRunning {
			t.Errorf("left-run event = %+v, want state CONFIG and %s", left, CodeRuntimeNotRunning)
		}
		if sess.cbs.Load() != nil {
			sess.cbs.Load().stop()
		}
	})
}

func TestCallbacks_EventsInOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		cb := newCallbacks(got.add, slog.New(slog.DiscardHandler))
		go cb.run()
		want := make([]EventKind, 0, 10)
		for i := range 10 {
			k := EventKind(1 + i%int(EventSubscriptionsDormant))
			want = append(want, k)
			cb.enqueue(Event{Kind: k})
		}
		synctest.Wait()
		if k := got.kinds(); !slices.Equal(k, want) {
			t.Errorf("delivered %v, want %v", k, want)
		}
		cb.stop()
	})
}

// While a callback is slow the queue coalesces by kind: counts add up, and a
// give-up is never folded away.
func TestCallbacks_CoalesceWhenFull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		release := make(chan struct{})
		cb := newCallbacks(func(ev Event) {
			if ev.Kind == EventReconnecting {
				<-release
			}
			got.add(ev)
		}, slog.New(slog.DiscardHandler))
		go cb.run()
		cb.enqueue(Event{Kind: EventReconnecting})
		synctest.Wait() // the callback now blocks
		for range callbackQueue {
			cb.enqueue(Event{Kind: EventSubscriptionsLost, Lost: 1})
		}
		cb.enqueue(Event{Kind: EventSubscriptionsLost, Lost: 1})
		cb.enqueue(Event{Kind: EventReconnectGaveUp})
		cb.enqueue(Event{Kind: EventReconnectGaveUp})
		close(release)
		synctest.Wait()

		lost, gaveUp := 0, 0
		for _, ev := range got.events {
			switch ev.Kind {
			case EventSubscriptionsLost:
				lost += ev.Lost
			case EventReconnectGaveUp:
				gaveUp++
			default:
			}
		}
		if lost != callbackQueue+1 || gaveUp != 2 {
			t.Errorf("lost total %d, gave-up events %d; want %d and 2", lost, gaveUp, callbackQueue+1)
		}
		cb.stop()
	})
}

func TestCallbacks_SlowCallbackWarns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &testLogHandler{}
		cb := newCallbacks(func(Event) { time.Sleep(callbackSlow + time.Second) }, slog.New(logs))
		go cb.run()
		cb.enqueue(Event{Kind: EventReconnected})
		time.Sleep(callbackSlow + 2*time.Second)
		synctest.Wait()
		r := logs.findByMessage("event callback has been running")
		if r == nil || r.Attrs["code"] != string(CodeCallbackSlow) {
			t.Errorf("slow callback record = %+v, want a Warn with %s", r, CodeCallbackSlow)
		}
		cb.stop()
	})
}

// The shell never waits for a callback: a blocked one does not hold up the
// runtime table.
func TestCallbacks_BlockingCallbackDoesNotStallTheShell(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		sess := newTestConnection()
		defer sess.lifecycle.shutdown()
		WithOnEvent(func(Event) { <-block })(sess)
		for range 5 {
			sess.recordRuntimeState(ADSStateRun)
			sess.recordRuntimeState(ADSStateConfig)
		}
		if st, _ := sess.knownRuntimeState(); st != ADSStateConfig {
			t.Errorf("state = %v, want CONFIG: the shell stalled behind the callback", st)
		}
		close(block)
		sess.cbs.Load().stop()
		synctest.Wait()
	})
}
