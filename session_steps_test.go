package ads

import (
	"sync"
	"testing"
)

// Closed is terminal: nothing moves the state out of it, however many set it
// at once.
func TestState_ClosedIsTerminal(t *testing.T) {
	var s sessionFSM
	var wg sync.WaitGroup
	for i := range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if i%2 == 0 {
				s.set(SessionStateClosed)
			} else {
				s.set(SessionStateConnected)
			}
		}()
	}
	wg.Wait()
	s.set(SessionStateClosed)
	s.set(SessionStateConnecting)
	if got := s.load(); got != SessionStateClosed {
		t.Errorf("state = %v, want Closed", got)
	}
}

func TestState_EpochBumpsOnlyOnConnected(t *testing.T) {
	var s sessionFSM
	s.set(SessionStateConnecting)
	if e := s.epoch.Load(); e != 0 {
		t.Fatalf("epoch after Connecting = %d, want 0", e)
	}
	s.set(SessionStateConnected)
	s.set(SessionStateConnected)
	if e := s.epoch.Load(); e != 1 {
		t.Errorf("epoch after entering Connected once = %d, want 1", e)
	}
	s.set(SessionStateDisconnected)
	if e := s.epoch.Load(); e != 1 {
		t.Errorf("epoch after Disconnected = %d, want 1", e)
	}
}
