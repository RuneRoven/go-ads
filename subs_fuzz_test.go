package ads

import (
	"testing"
	"time"
)

// subsFuzzNames is the symbol set the fuzzer subscribes from.
var subsFuzzNames = []string{"MAIN.a", "MAIN.b", "MAIN.c", "MAIN.d", "MAIN.e"}

// subsFuzzEnv is what the connection side may legally send: a restore only after a
// suspend, pause and resume only while connected, one close.
type subsFuzzEnv struct {
	r       *subsRig
	up      bool
	paused  bool
	gen     uint64
	closeID uint64
	asked   map[uint64]bool // add and delete requests sent
	cancel  map[uint64]bool // requests cancelled by their caller
	beats   uint64
}

// FuzzSubsMachine drives the subs table with random legal event sequences and a fake
// PLC that refuses, stalls and drops at random, then lets everything settle: the
// table must never report an unexpected event, keep its handle books consistent, answer
// every caller and end Converged, or Closed when closed.
func FuzzSubsMachine(f *testing.F) {
	f.Add([]byte{0, 2, 4, 4, 1, 0, 4, 9, 2})
	f.Add([]byte{0, 2, 2, 11, 4, 4, 4, 5, 3, 13})
	f.Add([]byte{0, 2, 7, 4, 8, 4, 1, 0, 12, 4, 4, 4, 4, 5, 4})
	f.Add([]byte{0, 2, 14, 4, 1, 15, 0, 16, 4, 4, 6, 10})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 400 {
			return
		}
		mode := HeartbeatRecoveryImmediate
		if len(data) > 0 && data[0]%3 == 1 {
			mode = HeartbeatRecoveryConfirm
		}
		e := &subsFuzzEnv{r: newSubsRig(t, mode), asked: map[uint64]bool{}, cancel: map[uint64]bool{}}
		for i := 0; i+1 < len(data); i += 2 {
			e.op(data[i], data[i+1])
			e.checkBooks(t)
		}
		e.settle(t)
	})
}

func (e *subsFuzzEnv) op(op byte, arg byte) {
	r := e.r
	name := subsFuzzNames[int(arg)%len(subsFuzzNames)]
	switch op % 18 {
	case 0: // the connection comes up
		if !e.up && e.closeID == 0 {
			e.gen++
			e.up, e.paused = true, false
			r.restore(e.gen)
		}
	case 1: // the connection drops
		if e.up {
			e.up = false
			r.step(subsEvent{Kind: subsKindSuspend})
		}
	case 2:
		start := int(arg) % len(subsFuzzNames)
		end := min(start+1+int(arg/8)%3, len(subsFuzzNames))
		r.add(subsFuzzNames[start:end]...)
		e.asked[r.req] = true
	case 3:
		h := uint32(arg) % 8
		for k := range r.m.live {
			if uint8(k)%8 == arg%8 {
				h = k
				break
			}
		}
		r.del(h)
		e.asked[r.req] = true
	case 4, 5: // a detector tick: beats arrive, or not
		if !e.due(subsTimerBeat) {
			return
		}
		if op%18 == 4 || arg%2 == 0 {
			e.beats++
		}
		snap := beatSnapshot{Beats: e.beats, FirstBeats: e.beats, Blind: !e.up}
		if arg%5 == 0 {
			for h := range r.m.live {
				snap.Stalled = append(snap.Stalled, h)
				break
			}
		}
		r.tick(snap)
	case 6:
		if e.due(subsTimerBackoff) {
			r.backoff()
		}
	case 7: // an online change
		if e.up {
			if arg%2 == 0 {
				r.step(subsEvent{Kind: subsKindChanged, All: true})
			} else {
				r.step(subsEvent{Kind: subsKindChanged, Keys: []subKey{subKey(symbolKey(name))}})
			}
		}
	case 8:
		if e.up && !e.paused {
			e.paused = true
			r.step(subsEvent{Kind: subsKindPause, State: ADSStateConfig})
		}
	case 9:
		if e.up && e.paused {
			e.paused = false
			r.step(subsEvent{Kind: subsKindResume})
		}
	case 10:
		if e.up {
			r.step(subsEvent{Kind: subsKindOrphan, Handles: []uint32{500 + uint32(arg)%4}})
		}
	case 11: // a caller gives up on its request
		for id := range e.asked {
			if _, done := r.replies[id]; !done && uint8(id)%3 == arg%3 {
				e.cancel[id] = true
				r.step(subsEvent{Kind: subsKindCancel, ReqID: id})
				break
			}
		}
	case 12:
		r.plc.hold = arg%2 == 0
		if !r.plc.hold {
			r.release()
		}
	case 13:
		switch arg % 3 {
		case 0:
			delete(r.plc.refuse, name)
		case 1:
			r.plc.refuse[name] = errNotFound
		default:
			r.plc.refuse[name] = errPoolFull
		}
	case 14:
		if arg%2 == 0 {
			r.plc.beatErr = nil
		} else {
			r.plc.beatErr = errLinkGone
		}
	case 15:
		r.plc.deleteC = []ReturnCode{0, ReturnCodeDeviceNotifyHandleInvalid, ReturnCodeDeviceClientUnknown}[arg%3]
	case 16:
		r.plc.slowAbove = int(arg % 3)
	case 17:
		if e.closeID == 0 && arg%4 == 0 {
			r.req++
			e.closeID = r.req
			r.step(subsEvent{Kind: subsKindClose, ReqID: e.closeID})
		}
	}
}

// due reports whether timer k is armed and fires first, so the clock never runs back.
func (e *subsFuzzEnv) due(k timerKind) bool {
	at, ok := e.r.m.timers[k]
	if !ok {
		return false
	}
	for _, o := range e.r.m.timers {
		if o.Before(at) {
			return false
		}
	}
	return true
}

// checkBooks: every live handle names a requested subscription whose handle it is,
// and no handle is both live and owed.
func (e *subsFuzzEnv) checkBooks(t *testing.T) {
	t.Helper()
	m := e.r.m
	for h, k := range m.live {
		req := m.requested[k]
		if req == nil {
			t.Fatalf("in %v live handle %d names %q, which is not requested", e.r.s, h, k)
		}
		if req.handle != h {
			t.Fatalf("in %v live handle %d for %q, but its subscription holds %d", e.r.s, h, k, req.handle)
		}
	}
	for _, o := range m.owed {
		if _, ok := m.live[o.handle]; ok {
			t.Fatalf("in %v handle %d is both live and owed", e.r.s, o.handle)
		}
	}
	if e.r.s < subsSuspended || e.r.s > subsClosed {
		t.Fatalf("invalid state %d", e.r.s)
	}
}

// settle calms the PLC, brings the link up and lets timers run with live beats.
func (e *subsFuzzEnv) settle(t *testing.T) {
	t.Helper()
	r := e.r
	r.plc.refuse, r.plc.beatErr, r.plc.slowAbove, r.plc.deleteC = map[string]error{}, nil, 0, 0
	r.plc.hold = false
	r.release()
	if e.closeID == 0 {
		if e.up && e.paused {
			e.paused = false
			r.step(subsEvent{Kind: subsKindResume})
		}
		if !e.up {
			e.gen++
			e.up = true
			r.restore(e.gen)
		}
	}
	for i := 0; i < 2000; i++ {
		beatAt, beat := r.m.timers[subsTimerBeat]
		backAt, back := r.m.timers[subsTimerBackoff]
		switch {
		case back && (!beat || backAt.Before(beatAt)):
			r.backoff()
		case beat:
			e.beats++
			r.tick(beatSnapshot{Beats: e.beats, FirstBeats: e.beats})
		default:
			i = 2000
		}
		e.checkBooks(t)
	}
	r.now = r.now.Add(time.Hour)
	for id := range e.asked {
		if _, done := r.replies[id]; !done && !e.cancel[id] {
			t.Errorf("request %d never answered (state %v)", id, r.s)
		}
	}
	if e.closeID != 0 {
		if r.s != subsClosed {
			t.Errorf("closed, but the table ends in %v", r.s)
		}
		if _, done := r.replies[e.closeID]; !done {
			t.Error("Close never answered")
		}
		return
	}
	if r.s != subsConverged {
		t.Errorf("link up, PLC healthy, timers run: table ends in %v, want Converged", r.s)
	}
	for k, req := range r.m.requested {
		if req.status == subPending {
			t.Errorf("%q still pending after the PLC healed", k)
		}
	}
}
