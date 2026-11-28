package ads

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

// Session-level tests of the subscriptions table wired into the session: what
// the caller sees through the public API while the table owns the subscriptions.

// setName adds name to the fake PLC's symbol table, or removes it.
func (f *fakeHandlePLC) setName(name string, present bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := strings.ToLower(name)
	if !present {
		delete(f.handles, key)
		return
	}
	if _, ok := f.handles[key]; !ok {
		f.handles[key] = 0x1800 + uint32(len(f.handles))
	}
}

func cyclicConfigs(names ...string) []NotificationConfig {
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: sampleEvery, MaxDelay: sampleEvery}
	}
	return cfgs
}

// reconnectAndSettle drops the connection and gives the session fake time to
// come back and restore.
func (r contractRig) reconnectAndSettle() {
	r.srv.closeClientConns()
	time.Sleep(30 * time.Second)
	synctest.Wait()
}

// deliveringName reports whether name got a sample during the next window.
func (c *sampleCount) deliveringName(name string, window time.Duration) bool {
	key := symbolKey(name)
	c.mu.Lock()
	before := c.n[key]
	c.mu.Unlock()
	time.Sleep(window)
	synctest.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n[key] > before
}

// B5: a first add the PLC refuses stays requested, and comes back once the
// symbol exists.
func TestSubs_Session_FirstAddFailureStaysRequested(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, []string{"MAIN.a"}, WithAutoReconnect(true))
		r.plc.sym.setName("MAIN.late", false)
		res, _ := r.sess.AddSymbolNotifications(context.Background(), cyclicConfigs("MAIN.late"), r.ch)
		if len(res) != 1 || (res[0].Skipped == nil && res[0].Error == ReturnCodeNoErrors) {
			t.Fatalf("add of an unknown symbol: results %+v, want a refusal", res)
		}
		r.plc.sym.setName("MAIN.late", true)
		r.reconnectAndSettle()
		if !r.counts.deliveringName("MAIN.late", time.Second) {
			t.Error("a refused first add was not retried once the symbol existed")
		}
		r.sess.Close()
	})
}

// B6: the channel is bound once anything is requested, not only after a success.
func TestSubs_Session_ChannelBoundByFailedAdd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		startLivePLC(t, srv, "MAIN.a")
		sess := pipeSession(t, srv)
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		defer sess.Close()
		ch1, ch2 := make(chan *Update, 16), make(chan *Update, 16)
		_, _ = sess.AddSymbolNotifications(context.Background(), cyclicConfigs("MAIN.missing"), ch1)
		_, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", sampleEvery, sampleEvery, TransModeServerCycle, ch2)
		if !errors.Is(err, ErrNotificationChannelMismatch) {
			t.Errorf("add on a second channel after a failed add: err %v, want ErrNotificationChannelMismatch", err)
		}
	})
}

// B3 (H3): a requested symbol missing from the cache after a reconnect stays
// requested and returns when the symbol does.
func TestSubs_Session_MissingFromCacheStaysRequested(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, []string{"MAIN.a", "MAIN.b"}, WithAutoReconnect(true))
		r.plc.sym.setName("MAIN.b", false)
		r.reconnectAndSettle()
		r.plc.sym.setName("MAIN.b", true)
		r.reconnectAndSettle()
		if !r.counts.deliveringName("MAIN.b", time.Second) {
			t.Error("a symbol missing for one reconnect was dropped for good")
		}
		r.sess.Close()
	})
}

// B7: the first handle the caller got deletes the subscription after a
// recovery gave it a new number.
func TestSubs_Session_DeleteByFirstHandleAfterRecovery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, []string{"MAIN.a", "MAIN.b"}, WithAutoReconnect(true))
		r.plc.dropHandles()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := r.plc.liveUser(); got != 2 {
			t.Fatalf("%d user registrations after the recovery, want 2", got)
		}
		if err := r.sess.DeleteDeviceNotification(context.Background(), r.handles[0]); err != nil {
			t.Errorf("delete by the first handle: %v", err)
		}
		if got := r.plc.liveUser(); got != 1 {
			t.Errorf("%d user registrations after the delete, want 1", got)
		}
		r.reconnectAndSettle()
		if got := r.plc.liveUser(); got != 1 {
			t.Errorf("%d user registrations after a reconnect, want 1: the deleted one came back", got)
		}
		r.sess.Close()
	})
}

// B12: two adds of one symbol at once register it once. The second is a
// duplicate, or, when the first is not live yet, gets the same handle (§3.3).
func TestShell_ConcurrentAddsSerialise(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, []string{"MAIN.a", "MAIN.b"})
		r.plc.sym.setName("MAIN.c", true)
		var wg sync.WaitGroup
		errs := make([]error, 2)
		for i := range errs {
			wg.Go(func() {
				_, errs[i] = r.sess.AddSymbolNotification(context.Background(), "MAIN.c", sampleEvery, sampleEvery, TransModeServerCycle, r.ch)
			})
		}
		wg.Wait()
		ok := slices.IndexFunc(errs, func(e error) bool { return e == nil })
		bad := slices.IndexFunc(errs, func(e error) bool { return e != nil && !errors.Is(e, ErrNotificationDuplicate) })
		if ok < 0 || bad >= 0 {
			t.Errorf("concurrent adds of one symbol: errors %v, want a success and a success or duplicate", errs)
		}
		if got := r.plc.liveUser(); got != 3 {
			t.Errorf("%d user registrations, want 3", got)
		}
		r.sess.Close()
	})
}

// A caller that stops waiting loses its answer, not its subscription.
func TestShell_EvCancelDropsWaiterKeepsRequested(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, []string{"MAIN.a"})
		r.plc.sym.setName("MAIN.b", true)
		hold := make(chan struct{})
		r.plc.hold.Store(&hold)
		release := sync.OnceFunc(func() {
			r.plc.hold.Store(nil)
			close(hold)
		})
		defer release()
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() {
			_, err := r.sess.AddSymbolNotification(ctx, "MAIN.b", sampleEvery, sampleEvery, TransModeServerCycle, r.ch)
			done <- err
		}()
		time.Sleep(time.Second)
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("cancelled add returned %v, want context.Canceled", err)
			}
		default:
			t.Error("a cancelled add did not return while the PLC held it")
		}
		release()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if !r.counts.deliveringName("MAIN.b", time.Second) {
			t.Error("the subscription of a cancelled add was not kept")
		}
		r.sess.Close()
	})
}

// B9 (H5): a recovery never leaves the heartbeat alone on the PLC to probe.
func TestRecovery_NoLiveHandleReleasedToProbe(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.plc.dropHandles()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		r.plc.dropHandles()
		var alone, longest time.Duration
		for range 600 {
			time.Sleep(100 * time.Millisecond)
			synctest.Wait()
			if r.plc.liveAll() > 0 && r.plc.liveUser() == 0 {
				alone += 100 * time.Millisecond
				longest = max(longest, alone)
				continue
			}
			alone = 0
		}
		if longest > time.Second {
			t.Errorf("only the heartbeat was registered for %v: recovery probed instead of re-adding", longest)
		}
		if got := r.plc.liveUser(); got != len(contractNames) {
			t.Errorf("%d user registrations at the end, want %d", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// Events: a collapse reports how many were lost, and the pass how many came back.
func TestEvent_SubscriptionsLostAndRestoredCounts(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		r := contractSession(t, contractNames, WithOnEvent(got.add))
		r.plc.dropHandles()
		time.Sleep(time.Minute)
		synctest.Wait()
		lost := firstEvent(&got, EventSubscriptionsLost)
		restored := lastEvent(&got, EventSubscriptionsRestored)
		if lost == nil || lost.Lost != len(contractNames) {
			t.Errorf("lost event %+v, want Lost=%d", lost, len(contractNames))
		}
		if restored == nil || restored.Live != len(contractNames) {
			t.Errorf("restored event %+v, want Live=%d", restored, len(contractNames))
		}
		r.sess.Close()
	})
}

// Events: deleting what the PLC forgot with 0x715 reports a dropped client.
func TestEvent_ClientDropped0x715(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		r := contractSession(t, contractNames, WithOnEvent(got.add))
		r.plc.dropClient()
		time.Sleep(time.Minute)
		synctest.Wait()
		// Every registration: the caller's and both heartbeats, released together.
		ev := firstEvent(&got, EventClientDropped)
		if ev == nil || ev.Count != len(contractNames)+2 {
			t.Errorf("client-dropped event %+v, want Count=%d", ev, len(contractNames)+2)
		}
		if n := countEvents(&got, EventClientDropped); n != 1 {
			t.Errorf("%d client-dropped events for one drop, want 1", n)
		}
		r.sess.Close()
	})
}

// Events: each collapse is its own lost event.
func TestEvent_CollapseAndRepeatCollapse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		r := contractSession(t, contractNames, WithOnEvent(got.add))
		r.plc.dropHandles()
		time.Sleep(time.Minute)
		synctest.Wait()
		r.plc.dropHandles()
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		if n := countEvents(&got, EventSubscriptionsLost); n != 2 {
			t.Errorf("%d lost events for two collapses, want 2 (events %v)", n, got.kinds())
		}
		if got := r.plc.liveUser(); got != len(contractNames) {
			t.Errorf("%d user registrations after the second collapse, want %d", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// Events (B4): a symbol refused on every attempt goes dormant, is reported once,
// and stays requested.
func TestEvent_SubscriptionsDormant(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var got eventLog
		r := contractSession(t, []string{"MAIN.a"}, WithOnEvent(got.add), WithAutoReconnect(true))
		_, _ = r.sess.AddSymbolNotifications(context.Background(), cyclicConfigs("MAIN.never"), r.ch)
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if n := countEvents(&got, EventSubscriptionsDormant); n != 1 {
			t.Errorf("%d dormant events, want 1 (events %v)", n, got.kinds())
		}
		r.plc.sym.setName("MAIN.never", true)
		r.reconnectAndSettle()
		if !r.counts.deliveringName("MAIN.never", time.Second) {
			t.Error("a dormant subscription was not retried after a reconnect")
		}
		r.sess.Close()
	})
}

func firstEvent(l *eventLog, k EventKind) *Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := range l.events {
		if l.events[i].Kind == k {
			ev := l.events[i]
			return &ev
		}
	}
	return nil
}

func lastEvent(l *eventLog, k EventKind) *Event {
	l.mu.Lock()
	defer l.mu.Unlock()
	for i := len(l.events) - 1; i >= 0; i-- {
		if l.events[i].Kind == k {
			ev := l.events[i]
			return &ev
		}
	}
	return nil
}

func countEvents(l *eventLog, k EventKind) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := 0
	for _, ev := range l.events {
		if ev.Kind == k {
			n++
		}
	}
	return n
}
