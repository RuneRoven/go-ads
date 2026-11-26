package ads

import (
	"context"
	"testing"
	"testing/synctest"
	"time"
)

// A subscribe still waiting for the PLC's answer when Close runs is bound and
// released, not left registered on the PLC for the next session to find.
func TestClose_SubscribeInFlightIsReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		plc := startLivePLC(t, srv, "MAIN.a", "MAIN.slow")
		sess := pipeSession(t, srv)
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		ch := make(chan *Update, 64)
		if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.a", 0, sampleEvery, TransModeServerCycle, ch); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		hold := make(chan struct{})
		plc.hold.Store(&hold)
		go func() {
			_, _ = sess.AddSymbolNotification(context.Background(), "MAIN.slow", 0, sampleEvery, TransModeServerCycle, ch)
		}()
		synctest.Wait()
		closed := make(chan struct{})
		go func() { _ = sess.Close(); close(closed) }()
		time.Sleep(200 * time.Millisecond)
		plc.hold.Store(nil)
		close(hold)
		<-closed
		if n := plc.liveAll(); n != 0 {
			t.Errorf("%d registrations left on the PLC after Close, want 0: live %v dels %v adds %d", n, plc.live, plc.dels, len(plc.adds))
		}
	})
}

// Close releases each registration once: the caller's and the heartbeat.
func TestClose_ReleasesOwedAndSystemHandles(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		if err := r.sess.Close(); err != nil {
			t.Fatalf("Close: %v", err)
		}
		r.plc.mu.Lock()
		defer r.plc.mu.Unlock()
		if n := len(r.plc.live); n != 0 {
			t.Errorf("%d registrations left after Close, want 0", n)
		}
		seen := map[uint32]int{}
		for _, h := range r.plc.dels {
			seen[h]++
		}
		for h, n := range seen {
			if n != 1 {
				t.Errorf("handle 0x%X deleted %d times, want once (deletes %v)", h, n, r.plc.dels)
			}
		}
	})
}
