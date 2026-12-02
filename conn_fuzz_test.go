package ads

import (
	"errors"
	"testing"
	"time"
)

// connFuzzEnv plays the workers, the runtime and the subs table for the conn table.
type connFuzzEnv struct {
	r       *connRig
	steps   []uint64 // generations of the step workers started, oldest first
	asked   map[uint64]bool
	cancel  map[uint64]bool
	answers map[uint64]bool
	req     uint64
	closeID uint64
	ready   bool // the table reached Ready at least once
}

// FuzzConnMachine drives the conn table with random worker outcomes, late results,
// drops, runtime and subs states, caller calls and timers, then lets a healthy PLC
// answer: the table must never report an unexpected event, answer every Connect,
// Reconnect and Close, and end Ready, or Closed when closed.
func FuzzConnMachine(f *testing.F) {
	f.Add([]byte{0, 1, 1, 1, 7, 2})
	f.Add([]byte{0, 1, 2, 3, 6, 1, 1, 1, 7, 4, 5})
	f.Add([]byte{0, 1, 1, 1, 7, 3, 8, 9, 10, 11, 1})
	f.Add([]byte{0, 2, 2, 2, 6, 6, 6, 12, 13})
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 400 {
			return
		}
		opts := testConnOpts()
		opts.maxAttempts = 0 // unbounded: a healed PLC must be reached in the end
		e := &connFuzzEnv{r: newConnRig(t, opts), asked: map[uint64]bool{}, cancel: map[uint64]bool{}, answers: map[uint64]bool{}}
		e.call(connKindConnect)
		for _, b := range data {
			e.op(b)
			if e.r.s < connDisconnected || e.r.s > connConnecting {
				t.Fatalf("invalid state %d", e.r.s)
			}
		}
		e.settle(t)
	})
}

// apply steps ev and follows what the table asks for.
func (e *connFuzzEnv) apply(ev connEvent) {
	queue := []connEvent{ev}
	for len(queue) > 0 {
		next := queue[0]
		queue = queue[1:]
		acts := e.r.step(next)
		if e.r.s == connReady {
			e.ready = true
		}
		for _, a := range acts {
			switch a := a.(type) {
			case actDial:
				e.steps = append(e.steps, a.Gen)
			case actRoute:
				e.steps = append(e.steps, a.Gen)
			case actReload:
				e.steps = append(e.steps, a.Gen)
			case actCheck:
				e.steps = append(e.steps, a.Gen)
			case actConnReply:
				e.answers[a.ReqID] = true
			case actPost:
				queue = append(queue, a.Ev)
			default:
			}
		}
	}
}

func (e *connFuzzEnv) call(kind int) {
	e.req++
	e.asked[e.req] = true
	if kind == connKindClose {
		e.closeID = e.req
	}
	e.apply(connEvent{Kind: kind, ReqID: e.req})
}

// takeStep returns a started step's generation: the newest, or an older one (late).
func (e *connFuzzEnv) takeStep(late bool) (uint64, bool) {
	if len(e.steps) == 0 {
		return 0, false
	}
	i := len(e.steps) - 1
	if late {
		i = 0
	}
	g := e.steps[i]
	e.steps = append(e.steps[:i], e.steps[i+1:]...)
	return g, true
}

// fire fires timer kind only when it is armed and due first, so the clock never runs back.
func (e *connFuzzEnv) fire(kind timerKind, ev int) {
	at, ok := e.r.m.timers[kind]
	if !ok {
		return
	}
	for _, o := range e.r.m.timers {
		if o.Before(at) {
			return
		}
	}
	if at.After(e.r.now) { // op 13 may have moved the clock past it: it fires late
		e.r.now = at
	}
	e.apply(connEvent{Kind: ev})
}

func (e *connFuzzEnv) op(b byte) {
	arg := b >> 4
	switch b % 14 {
	case 0, 1: // a worker answers
		if g, ok := e.takeStep(arg%4 == 0); ok {
			if b%14 == 0 || arg%3 == 0 {
				e.apply(connEvent{
					Kind: connKindStepFail, Gen: g, Err: errors.New("x"),
					Unserved: arg%2 == 0, NotRunning: arg%5 == 1,
				})
			} else {
				e.apply(connEvent{Kind: connKindStepOK, Gen: g})
			}
		}
	case 2: // the connection drops, maybe an old one
		g := e.r.m.gen
		if arg%3 == 0 && g > 0 {
			g--
		}
		e.apply(connEvent{Kind: connKindTransportError, Gen: g, Err: errors.New("drop"), Unserved: arg%2 == 0})
	case 3:
		e.fire(connTimerStep, connKindStep)
	case 4:
		e.fire(connTimerBackoff, connKindBackoff)
	case 5:
		e.fire(connTimerCooldown, connKindCooldown)
	case 6:
		e.apply(connEvent{Kind: connKindRuntime, Runtime: []rtState{rtRun, rtNotServing, rtOther, rtUnknown}[arg%4]})
	case 7:
		e.apply(connEvent{Kind: connKindSubs, Subs: []subsState{subsConverged, subsBackingOff, subsPaused, subsReconciling}[arg%4]})
	case 8:
		e.call(connKindReconnect)
	case 9: // a caller gives up
		for id := range e.asked {
			if !e.answers[id] && id != e.closeID && uint8(id)%3 == arg%3 {
				e.cancel[id] = true
				e.apply(connEvent{Kind: connKindCancel, ReqID: id})
				break
			}
		}
	case 10:
		e.apply(connEvent{Kind: connKindCounter, Gen: e.r.m.gen, Periodic: arg%2 == 0})
	case 11:
		e.apply(connEvent{Kind: connKindStale, Gen: e.r.m.gen})
	case 12:
		if e.closeID == 0 && arg%4 == 0 {
			e.call(connKindClose)
		}
	case 13:
		e.r.now = e.r.now.Add(time.Duration(arg) * time.Second)
	}
}

// settle lets a healthy PLC answer every step, in RUN, with subscriptions converged.
func (e *connFuzzEnv) settle(t *testing.T) {
	t.Helper()
	retried := false
	for i := 0; i < 500; i++ {
		// A failed Connect, or a reconnect its caller cancelled, waits for the caller.
		if e.r.s == connDisconnected && e.closeID == 0 && !retried && (!e.ready || len(e.cancel) > 0) {
			retried = true
			kind := connKindReconnect
			if !e.ready {
				kind = connKindConnect
			}
			e.call(kind)
			continue
		}
		if g, ok := e.takeStep(false); ok {
			e.apply(connEvent{Kind: connKindStepOK, Gen: g})
			continue
		}
		if e.r.s == connRestoring || e.r.s == connConnecting {
			e.apply(connEvent{Kind: connKindRuntime, Runtime: rtRun})
			e.apply(connEvent{Kind: connKindSubs, Subs: subsConverged})
			continue
		}
		var next timerKind
		var at time.Time
		for k, a := range e.r.m.timers {
			if next == 0 || a.Before(at) {
				next, at = k, a
			}
		}
		if next == 0 {
			break
		}
		e.fire(next, map[timerKind]int{connTimerStep: connKindStep, connTimerBackoff: connKindBackoff, connTimerCooldown: connKindCooldown}[next])
	}
	for id := range e.asked {
		if !e.answers[id] && !e.cancel[id] {
			t.Errorf("call %d never answered (state %v)", id, e.r.s)
		}
	}
	want := connReady
	if e.closeID != 0 {
		want = connClosed
	}
	if e.r.s != want {
		t.Errorf("healthy PLC, every step answered: table ends in %v, want %v", e.r.s, want)
	}
}
