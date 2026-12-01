package ads

import (
	"slices"
	"testing"
	"time"
)

// rtRig drives the runtime check with a hand-held clock.
type rtRig struct {
	t   *testing.T
	c   *runtimeCheck
	now time.Time
}

func newRtRig(t *testing.T) *rtRig {
	return &rtRig{t: t, c: newRuntimeCheck(5 * time.Second), now: time.Unix(1000, 0)}
}

func (r *rtRig) step(ev rtEvent) []action { return r.c.handle(r.now, ev) }

// poll lets the poll timer fire and returns the read it starts.
func (r *rtRig) poll() []action {
	r.t.Helper()
	at, ok := r.c.timers[rtTimerPoll]
	if !ok {
		r.t.Fatalf("in %v no poll is armed", r.c.state)
	}
	r.now = at
	return r.step(rtEvent{Kind: rtKindPoll})
}

func (r *rtRig) answer(s ADSState) []action {
	return r.step(rtEvent{Kind: rtKindAnswered, Gen: r.c.gen, State: s})
}

func (r *rtRig) refuse() []action { return r.step(rtEvent{Kind: rtKindRefused, Gen: r.c.gen}) }

func hasAction[A action](acts []action) bool {
	return slices.ContainsFunc(acts, func(a action) bool { _, ok := a.(A); return ok })
}

// The check reports its reading as a control value the machines can test.
func TestRuntime_ReadingIsAControlValue(t *testing.T) {
	r := newRtRig(t)
	if got := r.c.value(); got != rtValUnknown {
		t.Errorf("before any read: %v, want %v", got, rtValUnknown)
	}
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	for _, st := range []struct {
		state ADSState
		want  ctlValue
	}{
		{ADSStateRun, rtValRun},
		{ADSStateConfig, rtValNotServing},
		{ADSStateStop, rtValOther},
	} {
		r.answer(st.state)
		if got := r.c.value(); got != st.want {
			t.Errorf("after %v: %v, want %v", st.state, got, st.want)
		}
		r.poll()
	}
	for range rtRefusalsToOff {
		r.refuse()
		if r.c.state != rtOff {
			r.poll()
		}
	}
	if got := r.c.value(); got != rtValOff {
		t.Errorf("after %d refusals: %v, want %v", rtRefusalsToOff, got, rtValOff)
	}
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
	if r.c.state != rtUnknown || r.c.refusals != 4 {
		t.Fatalf("after 4 refusals and a timeout: state %v, refusals %d; want Unknown, 4", r.c.state, r.c.refusals)
	}
	r.poll()
	if acts := r.refuse(); r.c.state != rtOff || !hasAction[actRuntimeOff](acts) {
		t.Fatalf("fifth refusal: state %v, actions %#v; want Off with actRuntimeOff", r.c.state, acts)
	}
	if len(r.c.timers) != 0 {
		t.Errorf("timers still armed in Off: %v", r.c.timers)
	}
	for _, kind := range []int{rtKindStart, rtKindPollNow} {
		if acts := r.step(rtEvent{Kind: kind, Gen: 2}); hasAction[actReadState](acts) || r.c.state != rtOff {
			t.Errorf("event %d in Off read again or left Off: %#v, %v", kind, acts, r.c.state)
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
	if r.c.state == rtOff {
		t.Error("refusals before an answer counted towards Off")
	}
}

// The TTL runs on the timer the table armed, not on a clock comparison: a fire
// earlier than due is stale, and an answer for the same state pushes it out.
func TestRuntime_TTLExpiresMonotonic(t *testing.T) {
	r := newRtRig(t)
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	r.answer(ADSStateRun)
	if r.c.state != rtRun {
		t.Fatalf("state after a RUN answer = %v, want Run", r.c.state)
	}
	start := r.now

	r.now = start.Add(20 * time.Second)
	r.step(rtEvent{Kind: rtKindPoll})
	r.answer(ADSStateRun) // re-arms the TTL to +50s

	r.now = start.Add(rtStateTTL)
	r.step(rtEvent{Kind: rtKindTTL})
	if r.c.state != rtRun {
		t.Fatalf("TTL fired at +30s although a fresh answer came at +20s: state %v", r.c.state)
	}
	r.now = start.Add(20*time.Second + rtStateTTL)
	r.step(rtEvent{Kind: rtKindTTL})
	if r.c.state != rtUnknown {
		t.Errorf("state after the TTL = %v, want Unknown", r.c.state)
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
		if r.c.state != st.want || hasAction[actRuntimeChanged](acts) != st.changed || hasAction[actZeroSymbolHandles](acts) != st.zeroHandles {
			t.Errorf("step %d (%v): state %v, actions %#v; want %v changed=%v zero=%v",
				i, st.state, r.c.state, acts, st.want, st.changed, st.zeroHandles)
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
	if r.c.state != rtUnknown {
		t.Errorf("an answer from connection 1 moved the machine on connection 2 to %v", r.c.state)
	}
	r.step(rtEvent{Kind: rtKindStop})
	r.step(rtEvent{Kind: rtKindAnswered, Gen: 2, State: ADSStateConfig})
	if r.c.state != rtUnknown {
		t.Errorf("an answer taken after Stop moved the machine to %v", r.c.state)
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
	if r.c.state != rtRun {
		t.Fatalf("state after an observed RUN = %v, want Run", r.c.state)
	}
	acts := r.step(rtEvent{Kind: rtKindObserved, State: ADSStateConfig})
	if r.c.state != rtNotServing || !hasAction[actZeroSymbolHandles](acts) || hasAction[actReadState](acts) {
		t.Errorf("observed CONFIG: state %v, actions %#v; want NotServing, handles zeroed, no read", r.c.state, acts)
	}
	if _, armed := r.c.timers[rtTimerPoll]; armed {
		t.Error("an observed state armed the poll")
	}
	r.step(rtEvent{Kind: rtKindStart, Gen: 1})
	if !r.c.inFlight {
		t.Error("Start in a known state did not read")
	}
}

// A task cycle counter that runs backwards between two RUN answers means the
// runtime restarted between the polls; a 32-bit wrap and a new connection do not.
func TestRuntime_CycleCounterBackwardsIsARestart(t *testing.T) {
	cases := []struct {
		name     string
		gens     []uint64
		counters []uint32
		want     bool
	}{
		{name: "counter runs on", gens: []uint64{1, 1}, counters: []uint32{1000, 2000}},
		{name: "counter went back", gens: []uint64{1, 1}, counters: []uint32{100_000, 50}, want: true},
		{name: "counter wrapped", gens: []uint64{1, 1}, counters: []uint32{0xFFFF_FFF0, 10}},
		{name: "new connection", gens: []uint64{1, 2}, counters: []uint32{100_000, 50}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newRtRig(t)
			var got bool
			for i, g := range tc.gens {
				if g != r.c.gen {
					r.step(rtEvent{Kind: rtKindStart, Gen: g})
				}
				if i > 0 {
					r.poll()
				}
				acts := r.step(rtEvent{Kind: rtKindAnswered, Gen: g, State: ADSStateRun, Cycles: tc.counters[i], HaveCycles: true})
				got = got || hasAction[actRuntimeRestarted](acts)
			}
			if got != tc.want {
				t.Errorf("restart reported = %v, want %v", got, tc.want)
			}
		})
	}
}
