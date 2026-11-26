package ads

import (
	"slices"
	"testing"
	"time"
)

// rtRig drives the runtime table with a hand-held clock.
type rtRig struct {
	t   *testing.T
	d   *fsmDef[runtimeMachine, rtState, rtEvent]
	m   *runtimeMachine
	s   rtState
	now time.Time
}

func newRtRig(t *testing.T) *rtRig {
	return &rtRig{t: t, d: runtimeDef(), m: newRuntimeMachine(5 * time.Second), s: rtUnknown, now: time.Unix(1000, 0)}
}

func (r *rtRig) step(ev rtEvent) []action { return fsmStep(r.d, r.m, &r.s, r.now, ev) }

// poll lets the poll timer fire and returns the read it starts.
func (r *rtRig) poll() []action {
	r.t.Helper()
	at, ok := r.m.timers[rtTimerPoll]
	if !ok {
		r.t.Fatalf("in %v no poll is armed", r.s)
	}
	r.now = at
	return r.step(rtEvent{Kind: rtKindPoll})
}

func (r *rtRig) answer(s ADSState) []action {
	return r.step(rtEvent{Kind: rtKindAnswered, Gen: r.m.gen, State: s})
}

func (r *rtRig) refuse() []action { return r.step(rtEvent{Kind: rtKindRefused, Gen: r.m.gen}) }

func hasAction[A action](acts []action) bool {
	return slices.ContainsFunc(acts, func(a action) bool { _, ok := a.(A); return ok })
}

func TestRuntimeTableComplete(t *testing.T) {
	if p := fsmProblems(runtimeDef()); len(p) != 0 {
		t.Errorf("runtime table problems: %v", p)
	}
}

func TestRuntimeTimerArmedAndStoppedTogether(t *testing.T) {
	checkTimersPaired(t, runtimeDef(), func() *runtimeMachine { return newRuntimeMachine(time.Second) })
}

func TestRuntimeGridMatchesTable(t *testing.T) {
	checkGrid(t, "runtime_fsm.go", runtimeDef())
}

// Five refused reads in a row mean the device has no system service: polling
// stops for good. A timeout counts for nothing and an answer starts over.
func TestRuntime_FiveRefusalsGoOff(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	r.refuse()
	for range 3 {
		r.poll()
		r.refuse()
	}
	r.poll()
	r.step(rtEvent{Kind: rtKindNoAnswer, Gen: 1})
	if r.s != rtUnknown || r.m.refusals != 4 {
		t.Fatalf("after 4 refusals and a timeout: state %v, refusals %d; want Unknown, 4", r.s, r.m.refusals)
	}
	r.poll()
	if acts := r.refuse(); r.s != rtOff || !hasAction[actRuntimeOff](acts) {
		t.Fatalf("fifth refusal: state %v, actions %#v; want Off with actRuntimeOff", r.s, acts)
	}
	if len(r.m.timers) != 0 {
		t.Errorf("timers still armed in Off: %v", r.m.timers)
	}
	for _, kind := range []int{rtKindStart, rtKindPollNow} {
		if acts := r.step(rtEvent{Kind: kind, Gen: 2}); hasAction[actReadState](acts) || r.s != rtOff {
			t.Errorf("event %d in Off read again or left Off: %#v, %v", kind, acts, r.s)
		}
	}
}

func TestRuntime_AnswerResetsRefusals(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	r.refuse()
	for range 3 {
		r.poll()
		r.refuse()
	}
	r.poll()
	r.answer(ADSStateRun)
	for range 4 {
		r.poll()
		r.refuse()
	}
	if r.s == rtOff {
		t.Error("refusals before an answer counted towards Off")
	}
}

// The TTL runs on the timer the table armed, not on a clock comparison: a fire
// earlier than due is stale, and an answer for the same state pushes it out.
func TestRuntime_TTLExpiresMonotonic(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	r.answer(ADSStateRun)
	if r.s != rtRun {
		t.Fatalf("state after a RUN answer = %v, want Run", r.s)
	}
	start := r.now

	r.now = start.Add(20 * time.Second)
	r.step(rtEvent{Kind: rtKindPoll})
	r.answer(ADSStateRun) // re-arms the TTL to +50s

	r.now = start.Add(rtStateTTL)
	r.step(rtEvent{Kind: rtKindTTL})
	if r.s != rtRun {
		t.Fatalf("TTL fired at +30s although a fresh answer came at +20s: state %v", r.s)
	}
	r.now = start.Add(20*time.Second + rtStateTTL)
	r.step(rtEvent{Kind: rtKindTTL})
	if r.s != rtUnknown {
		t.Errorf("state after the TTL = %v, want Unknown", r.s)
	}
}

// Leaving or entering RUN invalidates the symbol handles; a change between two
// other states does not, and the first answer is no change.
func TestRuntime_CrossingRunZeroesHandles(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	steps := []struct {
		state       ADSState
		want        rtState
		changed     bool
		zeroHandles bool
	}{
		{state: ADSStateRun, want: rtRun},
		{state: ADSStateConfig, want: rtNotServing, changed: true, zeroHandles: true},
		{state: ADSStateStop, want: rtOther, changed: true},
		{state: ADSStateRun, want: rtRun, changed: true, zeroHandles: true},
		{state: ADSStateRun, want: rtRun},
	}
	for i, st := range steps {
		if i > 0 {
			r.poll()
		}
		acts := r.answer(st.state)
		if r.s != st.want || hasAction[actRuntimeChanged](acts) != st.changed || hasAction[actZeroSymbolHandles](acts) != st.zeroHandles {
			t.Errorf("step %d (%v): state %v, actions %#v; want %v changed=%v zero=%v",
				i, st.state, r.s, acts, st.want, st.changed, st.zeroHandles)
		}
	}
}

// A result from an earlier connection, or one taken after Stop, says nothing
// about the runtime now.
func TestRuntime_LateResultIgnored(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	r.step(rtEvent{Kind: rtKindStop})
	r.step(rtEvent{Kind: rtKindStart, Gen: 2})
	r.step(rtEvent{Kind: rtKindAnswered, Gen: 1, State: ADSStateConfig})
	if r.s != rtUnknown {
		t.Errorf("an answer from connection 1 moved the machine on connection 2 to %v", r.s)
	}
	r.step(rtEvent{Kind: rtKindStop})
	r.step(rtEvent{Kind: rtKindAnswered, Gen: 2, State: ADSStateConfig})
	if r.s != rtUnknown {
		t.Errorf("an answer taken after Stop moved the machine to %v", r.s)
	}
}

func TestRuntime_OnlyNotServingRefusesCalls(t *testing.T) {
	for _, s := range []rtState{rtUnknown, rtRun, rtNotServing, rtOther, rtOff} {
		if got, want := rtPermits(s), s != rtNotServing; got != want {
			t.Errorf("rtPermits(%v) = %v, want %v", s, got, want)
		}
	}
}

// A state read outside the poll, as Connect and Reconnect do, moves the machine
// and invalidates handles on a RUN crossing, but neither reads nor counts.
func TestRuntime_ObservedStateCountsLikeAnAnswer(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindObserved, State: ADSStateRun})
	if r.s != rtRun {
		t.Fatalf("state after an observed RUN = %v, want Run", r.s)
	}
	acts := r.step(rtEvent{Kind: rtKindObserved, State: ADSStateConfig})
	if r.s != rtNotServing || !hasAction[actZeroSymbolHandles](acts) || hasAction[actReadState](acts) {
		t.Errorf("observed CONFIG: state %v, actions %#v; want NotServing, handles zeroed, no read", r.s, acts)
	}
	if _, armed := r.m.timers[rtTimerPoll]; armed {
		t.Error("an observed state armed the poll")
	}
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	if !r.m.inFlight {
		t.Error("Start in a known state did not read")
	}
}
