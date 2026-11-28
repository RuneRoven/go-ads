package ads

import (
	"errors"
	"fmt"
	"maps"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// Bugs first seen on real PLCs, guarded through the public API so the tests
// outlive any rewrite of the tables behind it.

func (p *livePLC) beatHandle() uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	for h, r := range p.live {
		if Group(r.Group) == GroupSymbolVersion {
			return h
		}
	}
	return 0
}

// deafen makes every live registration stop delivering without a word; with
// users only, the heartbeat keeps going.
func (p *livePLC) deafen(usersOnly bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for h, r := range p.live {
		if !usersOnly || Group(r.Group) != GroupSymbolVersion {
			p.quiet[h] = true
		}
	}
}

func (c *sampleCount) snapshot() map[string]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return maps.Clone(c.n)
}

// slowAdds makes every add answer after d, outside the server's lock so fake
// time keeps running; 0 makes them prompt again.
func (r contractRig) slowAdds(d time.Duration) {
	r.srv.delayBefore(CommandIDAddDeviceNotification, 0, d)
}

func settle(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

func (r contractRig) wantAllDelivering(t *testing.T, when string) {
	t.Helper()
	if got := r.counts.delivering(time.Second); got != len(contractNames) {
		t.Errorf("%s: %d of %d symbols delivering", when, got, len(contractNames))
	}
	if got := r.plc.liveUser(); got != len(contractNames) {
		t.Errorf("%s: %d user registrations on the PLC, want %d", when, got, len(contractNames))
	}
}

// Adds the PLC does not answer for minutes after a reconnect are retried for
// as long as it takes; none is given up on.
func TestContract_UnansweredAddsNeverDropASubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		r.slowAdds(time.Minute) // far past the request timeout: unanswered
		r.srv.closeClientConns()
		settle(3 * time.Minute)
		r.slowAdds(0)
		settle(3 * time.Minute)
		r.wantAllDelivering(t, "2 min after the PLC answered again")
		r.sess.Close()
	})
}

// A link that drops again and again during the restore loses no subscription.
func TestContract_FlappingLinkNeverDropsASubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		for range 8 {
			r.srv.closeClientConns()
			settle(7 * time.Second)
		}
		settle(time.Minute)
		r.wantAllDelivering(t, "1 min after the flapping stopped")
		r.sess.Close()
	})
}

// A PLC unreachable for minutes gets every subscription back.
func TestContract_OutageNeverDropsASubscription(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		var down atomic.Bool
		r.sess.dial = func() (net.Conn, error) {
			if down.Load() {
				return nil, errors.New("connection refused")
			}
			return r.srv.pipe()
		}
		down.Store(true)
		r.srv.closeClientConns()
		settle(5 * time.Minute)
		down.Store(false)
		settle(2 * time.Minute)
		r.wantAllDelivering(t, "2 min after the PLC came back")
		r.sess.Close()
	})
}

// The heartbeat registers after the user subscriptions, on Connect and on each
// restore: registered first at RUN, a PLC dropped every registration before it.
func TestContract_BeatRegistersAfterTheSubscriptions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		checkPass := func(from int, when string) {
			t.Helper()
			r.plc.mu.Lock()
			pass := r.plc.adds[from:]
			r.plc.mu.Unlock()
			beat, lastUser := -1, -1
			for i, a := range pass {
				if Group(a.Group) == GroupSymbolVersion {
					beat = i
				} else {
					lastUser = i
				}
			}
			if beat < 0 || beat < lastUser {
				t.Errorf("%s: heartbeat added at %d, last user add at %d; want the beat last", when, beat, lastUser)
			}
		}
		checkPass(0, "Connect")
		mark := r.plc.addCount()
		r.srv.closeClientConns()
		settle(30 * time.Second)
		checkPass(mark, "restore")
		r.sess.Close()
	})
}

// A PLC that will not register the heartbeat gets no silence verdict for it:
// the subscriptions that deliver are left alone.
func TestContract_NoTeardownWhileTheBeatCannotRegister(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.plc.refuseBeat.Store(true)
		r.plc.mute(r.plc.beatHandle())
		settle(2 * time.Minute)
		mark := r.plc.addCount()
		settle(5 * time.Minute)
		if n := r.plc.userAddsSince(mark); n > 0 {
			t.Errorf("%d user subscriptions added again while every one delivered", n)
		}
		r.wantAllDelivering(t, "with no heartbeat")
		r.sess.Close()
	})
}

// Everything goes silent, heartbeat included, and the PLC accepts new
// registrations: the session notices and gets every subscription back.
func TestContract_SilentPLCIsRecovered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		mark := r.plc.addCount()
		r.plc.deafen(false)
		settle(3 * time.Minute)
		r.wantAllDelivering(t, "3 min after everything went silent")
		if n := r.plc.addCount() - mark - r.plc.userAddsSince(mark); n == 0 {
			t.Error("the silent heartbeat was never registered again")
		}
		r.sess.Close()
	})
}

// Subscriptions that stay dead after every re-add are re-added less and less
// often, not at once each time.
func TestContract_DeadSubscriptionsAreReAddedWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.plc.deaf.Store(true)
		r.plc.deafen(true)
		mark := r.plc.addCount()
		settle(5 * time.Minute)
		early := r.plc.userAddsSince(mark)
		settle(20 * time.Minute)
		lateMark := r.plc.addCount()
		settle(5 * time.Minute)
		late := r.plc.userAddsSince(lateMark)
		t.Logf("user re-adds: %d in the first 5 min, %d in minutes 25-30; gaps %v", early, late, r.plc.passGaps(mark))
		if early == 0 {
			t.Fatal("dead subscriptions were never re-added")
		}
		if late >= early {
			t.Errorf("re-adds did not slow down: %d early, %d late", early, late)
		}
		r.sess.Close()
	})
}

// A PLC that keeps dropping the client after each restore is restored less and
// less often.
func TestContract_DroppingPLCIsRestoredWithBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		stop := make(chan struct{})
		go func() {
			for {
				select {
				case <-stop:
					return
				case <-time.After(time.Second):
				}
				if r.plc.liveUser() == len(contractNames) {
					r.plc.dropClient()
				}
			}
		}()
		mark := r.plc.addCount()
		settle(5 * time.Minute)
		early := r.plc.userAddsSince(mark)
		settle(20 * time.Minute)
		lateMark := r.plc.addCount()
		settle(5 * time.Minute)
		late := r.plc.userAddsSince(lateMark)
		close(stop)
		t.Logf("user re-adds: %d in the first 5 min, %d in minutes 25-30; gaps %v", early, late, r.plc.passGaps(mark))
		if early == 0 {
			t.Fatal("never restored")
		}
		if late >= early {
			t.Errorf("restores did not slow down: %d early, %d late", early, late)
		}
		r.sess.Close()
	})
}

// In CONFIG the heartbeat is not registered again until RUN returns.
func TestContract_NoHeartbeatUntilRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.srv.setADSState(ADSStateConfig)
		r.plc.dropHandles()
		settle(time.Minute)
		mark := r.plc.addCount()
		settle(2 * time.Minute)
		if n := r.plc.addCount() - mark; n > 0 {
			t.Errorf("%d registrations added while the runtime was in CONFIG", n)
		}
		r.srv.setADSState(ADSStateRun)
		settle(30 * time.Second)
		if r.plc.beatHandle() == 0 {
			t.Error("no heartbeat 30 s after RUN returned")
		}
		r.wantAllDelivering(t, "30 s after RUN")
		r.sess.Close()
	})
}

// An on-change symbol that never changes sends one sample, at registration.
// After a reconnect that sample must reach the caller, or it stays silent.
func TestContract_FirstSampleAfterReconnectIsDelivered(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		r.plc.firstOnly.Store(true)
		r.slowAdds(300 * time.Millisecond)
		settle(time.Second)
		before := r.counts.snapshot()
		r.srv.closeClientConns()
		settle(time.Minute)
		after := r.counts.snapshot()
		for _, n := range contractNames {
			if after[symbolKey(n)] <= before[symbolKey(n)] {
				t.Errorf("%s: no sample after the reconnect", n)
			}
		}
		r.sess.Close()
	})
}

// A restore slower than the subscribe window, each add answered in time, loses
// no handle as an orphan. The sample-before-answer race is tested on dispatch.
func TestContract_SlowRestoreKeepsItsOwnSamples(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		names := make([]string, 120)
		for i := range names {
			names[i] = fmt.Sprintf("MAIN.slow%02d", i)
		}
		// A long request timeout: every add is answered in time, the pass is slow.
		r := contractSession(t, names, WithAutoReconnect(true), WithRequestTimeout(10*time.Second))
		r.slowAdds(300 * time.Millisecond) // 120 adds: a 36 s pass
		mark := r.plc.addCount()
		r.plc.mu.Lock()
		dels := len(r.plc.dels)
		r.plc.mu.Unlock()
		r.srv.closeClientConns()
		settle(3 * time.Minute)
		r.plc.mu.Lock()
		added := map[uint32]bool{}
		for i := range r.plc.adds[mark:] {
			added[uint32(0x9000+mark+i+1)] = true
		}
		var reaped []uint32
		for _, h := range r.plc.dels[dels:] {
			if added[h] {
				reaped = append(reaped, h)
			}
		}
		r.plc.mu.Unlock()
		if len(reaped) > 0 {
			t.Errorf("the restore's own handles were deleted as orphans: %x", reaped)
		}
		if got := r.counts.delivering(time.Second); got != len(names) {
			t.Errorf("%d of %d symbols delivering after a slow restore", got, len(names))
		}
		r.sess.Close()
	})
}

// An overloaded PLC drops its older registrations and keeps the last beat;
// the first beat, older than the subscriptions, goes with them and says so.
func TestContract_UserRegistrationsDroppedBeatAlive(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSessionMode(t, contractNames, TransModeServerOnChange)
		r.plc.dropAllButNewest()
		settle(3 * time.Minute)
		r.wantAllDelivering(t, "3 min after the PLC dropped the user registrations")
		r.sess.Close()
	})
}
