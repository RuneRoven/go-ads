package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"maps"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// livePLC is a fake PLC that keeps delivering: every live handle, the heartbeat's included, gets
// a sample every sampleEvery until deleted or dropped. Run in a synctest bubble.
type livePLC struct {
	srv  *scriptableServer
	sym  *fakeHandlePLC
	mu   sync.Mutex
	live map[uint32]addNotifRequest
	adds []addNotifRequest // every successful add, heartbeat included
	at   []time.Time       // when each add in adds was answered
	dels []uint32
	next uint32
	// delCode answers deletes of handles the PLC no longer holds.
	delCode atomic.Uint32
	// hold, when set, makes every add wait until it is closed.
	hold atomic.Pointer[chan struct{}]
	// capacity, when above 0, is how many user registrations the PLC carries;
	// adds past it are refused with 0x716 (no more handles).
	capacity atomic.Int32
	// deaf makes new user registrations succeed but never deliver.
	deaf atomic.Bool
	// refuseBeat refuses heartbeat registrations.
	refuseBeat atomic.Bool
	// firstOnly delivers one sample per registration, as an unchanging
	// on-change symbol does.
	firstOnly atomic.Bool
	quiet     map[uint32]bool // registered, never delivering
	pushed    map[uint32]bool
	quit      chan struct{}
	done      chan struct{}
}

const sampleEvery = 100 * time.Millisecond

func startLivePLC(t *testing.T, srv *scriptableServer, names ...string) *livePLC {
	t.Helper()
	p := &livePLC{
		srv: srv, sym: newFakeHandlePLC(t, srv, names...), live: map[uint32]addNotifRequest{},
		next: 0x9000, quit: make(chan struct{}), done: make(chan struct{}),
		quiet: map[uint32]bool{}, pushed: map[uint32]bool{},
	}
	p.delCode.Store(uint32(ReturnCodeDeviceNotifyHandleInvalid))
	srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
		if h := p.hold.Load(); h != nil {
			<-*h
		}
		p.mu.Lock()
		defer p.mu.Unlock()
		beat := Group(req.Group) == GroupSymbolVersion
		if beat && p.refuseBeat.Load() {
			return addNotifResponse{Error: ReturnCodeDeviceError}
		}
		if c := int(p.capacity.Load()); c > 0 && !beat && p.liveUserLocked() >= c {
			return addNotifResponse{Error: ReturnCodeDeviceNoMoreHandles}
		}
		p.next++
		p.live[p.next] = req
		p.adds = append(p.adds, req)
		p.at = append(p.at, time.Now())
		if !beat && p.deaf.Load() {
			p.quiet[p.next] = true
		}
		return addNotifResponse{Handle: p.next}
	})
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		p.mu.Lock()
		defer p.mu.Unlock()
		p.dels = append(p.dels, h)
		if _, ok := p.live[h]; !ok {
			return ReturnCode(p.delCode.Load())
		}
		delete(p.live, h)
		return ReturnCodeNoErrors
	})
	// Single adds and deletes, so each subscription is one recorded request.
	for _, g := range []Group{GroupSumupAddDeviceNotification, GroupSumupDeleteDeviceNotification} {
		srv.onWriteReadCode(g, func([]byte) (ReturnCode, []byte) { return ReturnCodeDeviceServiceNotSupported, nil })
	}
	go p.run()
	t.Cleanup(p.stop)
	return p
}

func (p *livePLC) run() {
	defer close(p.done)
	tick := time.NewTicker(sampleEvery)
	defer tick.Stop()
	var n uint32
	for {
		select {
		case <-p.quit:
			return
		case <-tick.C:
		}
		n++
		if p.hold.Load() != nil {
			continue // a held add holds the server's lock; pushing would wait on it
		}
		p.mu.Lock()
		handles := make([]uint32, 0, len(p.live))
		for h := range p.live {
			if p.quiet[h] || (p.firstOnly.Load() && p.pushed[h]) {
				continue
			}
			p.pushed[h] = true
			handles = append(handles, h)
		}
		p.mu.Unlock()
		for _, h := range handles {
			p.srv.pushNotification(buildNotificationPacket(h, uint64(time.Now().UnixNano()/100)+116444736000000000,
				binary.LittleEndian.AppendUint32(nil, n)))
		}
	}
}

func (p *livePLC) stop() {
	select {
	case <-p.quit:
	default:
		close(p.quit)
	}
	<-p.done
}

// dropClient forgets every registration, as TwinCAT CE 2.10 does after a send
// stall: deletes then answer 0x715. dropHandles answers 0x714 instead.
func (p *livePLC) dropClient()  { p.forget(ReturnCodeDeviceClientUnknown) }
func (p *livePLC) dropHandles() { p.forget(ReturnCodeDeviceNotifyHandleInvalid) }

// dropAllButNewest forgets every registration but the latest, as an overloaded
// CX8190 drops its oldest: the heartbeat registered last outlived the rest.
func (p *livePLC) dropAllButNewest() {
	p.mu.Lock()
	defer p.mu.Unlock()
	newest := uint32(0)
	for h := range p.live {
		newest = max(newest, h)
	}
	for h := range p.live {
		if h != newest {
			delete(p.live, h)
		}
	}
}

// userAddsSince counts successful user adds after the first n adds.
func (p *livePLC) userAddsSince(n int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	c := 0
	for _, r := range p.adds[min(n, len(p.adds)):] {
		if Group(r.Group) != GroupSymbolVersion {
			c++
		}
	}
	return c
}

// passGaps lists the time between the starts of user-add passes after add n;
// adds less than a second apart belong to one pass.
func (p *livePLC) passGaps(n int) []time.Duration {
	p.mu.Lock()
	defer p.mu.Unlock()
	var starts []time.Time
	var last time.Time
	for i := n; i < len(p.adds); i++ {
		if Group(p.adds[i].Group) == GroupSymbolVersion {
			continue
		}
		if last.IsZero() || p.at[i].Sub(last) > time.Second {
			starts = append(starts, p.at[i])
		}
		last = p.at[i]
	}
	var gaps []time.Duration
	for i := 1; i < len(starts); i++ {
		gaps = append(gaps, starts[i].Sub(starts[i-1]))
	}
	return gaps
}

func (p *livePLC) addCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.adds)
}

func (p *livePLC) forget(code ReturnCode) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.delCode.Store(uint32(code))
	clear(p.live)
}

// liveUser counts live registrations other than the heartbeat.
func (p *livePLC) liveUser() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.liveUserLocked()
}

// mute stops one registration delivering without telling the client, as a
// subscription that dies on its own does.
func (p *livePLC) mute(h uint32) {
	p.mu.Lock()
	defer p.mu.Unlock()
	delete(p.live, h)
}

// userAddCount counts successful adds other than the heartbeat.
func (p *livePLC) userAddCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := 0
	for _, r := range p.adds {
		if Group(r.Group) != GroupSymbolVersion {
			n++
		}
	}
	return n
}

func (p *livePLC) liveUserLocked() int {
	n := 0
	for _, r := range p.live {
		if Group(r.Group) != GroupSymbolVersion {
			n++
		}
	}
	return n
}

func (p *livePLC) liveAll() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.live)
}

// contractSession connects a public-API session to a live fake PLC and
// subscribes names cyclically; it returns the samples received per symbol.
type contractRig struct {
	sess    *Session
	plc     *livePLC
	srv     *scriptableServer
	counts  *sampleCount
	ch      chan *Update
	handles []uint32 // as AddSymbolNotifications returned them, in name order
}

func contractSession(t *testing.T, names []string, opts ...SessionOption) contractRig {
	t.Helper()
	return contractSessionMode(t, names, TransModeServerCycle, opts...)
}

// contractSessionMode subscribes names in mode; on change has no stall check,
// so only the heartbeats can see such subscriptions die.
func contractSessionMode(t *testing.T, names []string, mode TransMode, opts ...SessionOption) contractRig {
	t.Helper()
	srv := startPipeServer(t)
	plc := startLivePLC(t, srv, names...)
	sess := pipeSession(t, srv, opts...)
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}
	counts := &sampleCount{n: map[string]int{}, done: make(chan struct{})}
	ch := make(chan *Update, 4096)
	go counts.drain(ch)
	t.Cleanup(func() { close(counts.done) })
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: mode, CycleTime: sampleEvery, MaxDelay: sampleEvery}
	}
	res, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	handles := make([]uint32, len(res))
	for i, r := range res {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Fatalf("subscribe %s: skipped=%v code=%v", cfgs[i].SymbolName, r.Skipped, r.Error)
		}
		handles[i] = r.Handle
	}
	return contractRig{sess: sess, plc: plc, srv: srv, counts: counts, ch: ch, handles: handles}
}

type sampleCount struct {
	mu   sync.Mutex
	n    map[string]int
	done chan struct{}
}

func (c *sampleCount) drain(ch chan *Update) {
	for {
		select {
		case <-c.done:
			return
		case u := <-ch:
			c.mu.Lock()
			c.n[symbolKey(u.Variable)]++
			c.mu.Unlock()
		}
	}
}

// delivering reports how many symbols got a sample during the next window.
func (c *sampleCount) delivering(window time.Duration) int {
	c.mu.Lock()
	before := make(map[string]int, len(c.n))
	for k, v := range c.n {
		before[k] = v
	}
	c.mu.Unlock()
	time.Sleep(window)
	synctest.Wait()
	c.mu.Lock()
	defer c.mu.Unlock()
	moving := 0
	for k, v := range c.n {
		if v > before[k] {
			moving++
		}
	}
	return moving
}

var contractNames = []string{"MAIN.a", "MAIN.b", "MAIN.c", "MAIN.d", "MAIN.e"}

// After the connection drops, every subscription the caller holds comes back.
func TestContract_ReconnectRestoresEveryRequested(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		sess, plc, counts := r.sess, r.plc, r.counts
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Fatalf("%d of %d symbols delivering before the drop", got, len(contractNames))
		}
		r.srv.closeClientConns()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d symbols delivering after the reconnect", got, len(contractNames))
		}
		if got := plc.liveUser(); got != len(contractNames) {
			t.Errorf("%d user registrations on the PLC after the reconnect, want %d", got, len(contractNames))
		}
		sess.Close()
	})
}

// OnReconnect fires once the subscriptions are back, not before.
func TestContract_OnReconnectAfterRestore(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var liveAtCallback atomic.Int64
		var plcRef atomic.Pointer[livePLC]
		fired := make(chan struct{}, 4)
		r := contractSession(t, contractNames, WithAutoReconnect(true),
			WithOnReconnect(func() {
				if p := plcRef.Load(); p != nil {
					liveAtCallback.Store(int64(p.liveUser()))
				}
				fired <- struct{}{}
			}))
		sess := r.sess
		plcRef.Store(r.plc)
		r.srv.closeClientConns()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		select {
		case <-fired:
		default:
			t.Fatal("OnReconnect never fired")
		}
		if got := liveAtCallback.Load(); got != int64(len(contractNames)) {
			t.Errorf("%d user registrations when OnReconnect fired, want all %d restored first", got, len(contractNames))
		}
		sess.Close()
	})
}

// A subscription the caller deleted is not brought back by a reconnect.
// A registration the session does not own (an earlier process on the same
// NetID and port) streams until the subs table deletes it; ours keep flowing.
func TestContract_ForeignRegistrationIsDeleted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		sess, plc, counts := r.sess, r.plc, r.counts
		const foreign = 0x1234
		plc.mu.Lock()
		plc.live[foreign] = addNotifRequest{Group: uint32(GroupSymbolValueByHandle)}
		plc.mu.Unlock()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		plc.mu.Lock()
		_, still := plc.live[foreign]
		deletes := 0
		for _, h := range plc.dels {
			if h == foreign {
				deletes++
			}
		}
		plc.mu.Unlock()
		if still || deletes != 1 {
			t.Errorf("foreign registration live=%v, deleted %d times; want gone after one delete", still, deletes)
		}
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d own symbols delivering", got, len(contractNames))
		}
		sess.Close()
	})
}

// After a reconnect the dispatch map holds this connection's handles only:
// the suspend unbound the lost connection's, nothing else has to.
func TestContract_ReconnectLeavesNoStaleBindings(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames, WithAutoReconnect(true))
		sess, plc := r.sess, r.plc
		r.srv.closeClientConns()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		plc.mu.Lock()
		live := maps.Clone(plc.live)
		plc.mu.Unlock()
		sess.notifications.lock.Lock()
		bound := slices.Collect(maps.Keys(sess.notifications.activeNotifications))
		sess.notifications.lock.Unlock()
		if len(bound) != len(contractNames) {
			t.Errorf("%d handles bound after the reconnect, want %d", len(bound), len(contractNames))
		}
		for _, h := range bound {
			if _, ok := live[h]; !ok {
				t.Errorf("handle %d is bound but not registered on the PLC", h)
			}
		}
		sess.Close()
	})
}

// Close deletes every registration once: subs Closing releases what it holds,
// and nothing deletes the same handles again afterwards.
func TestContract_CloseDeletesEachRegistrationOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		plc := r.plc
		plc.mu.Lock()
		held := slices.Collect(maps.Keys(plc.live))
		plc.mu.Unlock()
		r.sess.Close()
		synctest.Wait()
		plc.mu.Lock()
		defer plc.mu.Unlock()
		for _, h := range held {
			if n := countOf(plc.dels, h); n != 1 {
				t.Errorf("handle %d deleted %d times on Close, want 1", h, n)
			}
		}
		if len(plc.live) != 0 {
			t.Errorf("%d registrations left on the PLC after Close", len(plc.live))
		}
	})
}

func countOf(hs []uint32, h uint32) int {
	n := 0
	for _, x := range hs {
		if x == h {
			n++
		}
	}
	return n
}

func TestContract_UserDeleteIsNotRestored(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames[:2], WithAutoReconnect(true))
		sess, plc := r.sess, r.plc
		if err := sess.DeleteDeviceNotification(context.Background(), r.handles[0]); err != nil {
			t.Fatalf("delete: %v", err)
		}
		r.srv.closeClientConns()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := plc.liveUser(); got != 1 {
			t.Errorf("%d user registrations after the reconnect, want 1 (the deleted one stays gone)", got)
		}
		sess.Close()
	})
}

// While the runtime is in CONFIG the subscriptions wait; back in RUN they all
// return, and the wait did not push the next attempt out.
func TestContract_ConfigDefersWithoutCounting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		sess, plc, srv, counts := r.sess, r.plc, r.srv, r.counts
		srv.setADSState(ADSStateConfig)
		plc.dropHandles() // CONFIG ends every registration
		time.Sleep(2 * time.Minute)
		synctest.Wait()
		srv.setADSState(ADSStateRun)
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d symbols delivering 30 s after RUN returned", got, len(contractNames))
		}
		sess.Close()
	})
}

// Close releases every registration it made, the heartbeat's included.
func TestContract_CloseLeavesNoRegistration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		sess, plc := r.sess, r.plc
		time.Sleep(time.Second)
		synctest.Wait()
		if plc.liveAll() <= len(contractNames) {
			t.Fatalf("%d registrations before Close; want the subscriptions plus the heartbeat", plc.liveAll())
		}
		sess.Close()
		if got := plc.liveAll(); got != 0 {
			t.Errorf("%d registrations left on the PLC after Close, want 0", got)
		}
	})
}

// The PLC dropping the whole client (0x715) on a live connection: everything is
// re-added on that connection, without a reconnect.
func TestContract_ClientUnknownRestoresOnSameConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		sess, plc, srv, counts := r.sess, r.plc, r.srv, r.counts
		accepts := srv.acceptCount.Load()
		plc.dropClient()
		if got := counts.delivering(time.Second); got != 0 {
			t.Fatalf("%d symbols still delivering right after the drop; the fake did not drop them", got)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d symbols delivering after the PLC dropped the client", got, len(contractNames))
		}
		if got := srv.acceptCount.Load(); got != accepts {
			t.Errorf("%d new connections, want the restore on the same connection", got-accepts)
		}
		sess.Close()
	})
}

// The PLC deleting every handle (0x714) on a live connection: the full set returns.
func TestContract_HandleInvalidRestoresFullSet(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		sess, plc, counts := r.sess, r.plc, r.counts
		plc.dropHandles()
		if got := counts.delivering(time.Second); got != 0 {
			t.Fatalf("%d symbols still delivering right after the drop; the fake did not drop them", got)
		}
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d symbols delivering after the PLC deleted the handles", got, len(contractNames))
		}
		sess.Close()
	})
}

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
