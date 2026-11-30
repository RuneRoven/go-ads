package ads

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// A small table to test the engine: the security lamp of Wagner et al.,
// with a command, a result and a timer added.
type lampState string

const (
	lampOff  lampState = "Off"
	lampOn   lampState = "On"
	lampHold lampState = "Hold"
	lampDead lampState = "Dead"
)

var (
	lampCmdTest   = once("Cmd_Test")
	lampCmdKill   = once("Cmd_Kill")
	lampMotion    = once("Motion")
	lampTimerOver = once("Ti_Lamp_Over")
	lampAck       = once("Ack")
	lampStray     = once("Stray") // no state expects it
)

const (
	lampDark     ctlValue = "Dark"
	lampDaylight ctlValue = "Daylight"
)

type lampAct struct{ name string }

func (lampAct) isAction()        {}
func (a lampAct) String() string { return a.name }

var (
	lampSwitchOn  = lampAct{"switch on"}
	lampSwitchOff = lampAct{"switch off"}
	lampStart     = lampAct{"start timer"}
	lampBlink     = lampAct{"blink"}
	lampAsk       = lampAct{"ask"}
)

var lampReceives = []ctlValue{lampCmdTest, lampCmdKill, lampMotion, lampTimerOver, lampAck}

var lampTable = ctlTable[lampState]{
	lampOff: {
		Entry: do(lampSwitchOff),
		Input: []inputAction{{when(lampCmdTest), do(lampBlink)}},
		Next: []transition[lampState]{
			{when(lampCmdKill), lampDead},
			{when(lampMotion, lampDark), lampOn},
		},
		Ignore: []ctlValue{lampMotion, lampTimerOver, lampAck},
	},
	lampOn: {
		Entry: do(lampSwitchOn, lampStart),
		Input: []inputAction{{when(lampMotion), do(lampStart)}},
		Next: []transition[lampState]{
			{when(lampCmdKill), lampDead},
			{either(when(lampTimerOver), when(lampDaylight)), lampOff},
		},
		Ignore: []ctlValue{lampCmdTest, lampAck},
	},
	lampHold: {
		Entry:  do(lampAsk),
		Next:   []transition[lampState]{{when(lampAck), lampOff}},
		Defer:  []ctlValue{lampCmdTest},
		Ignore: []ctlValue{lampCmdKill, lampMotion, lampTimerOver},
	},
	lampDead: {Ignore: lampReceives},
}

// lampRun records the actions and answers lampAsk with an Ack, as a worker would.
type lampRun struct {
	in   ctlInputs
	acts []string
}

func (r *lampRun) run(acts []action) {
	for _, a := range acts {
		r.acts = append(r.acts, fmt.Sprint(a))
		if a == lampAsk {
			r.in[lampAck] = true
		}
	}
}

func newLamp(st lampState) (*ctlMachine[lampState], *lampRun, *[]string) {
	var trace []string
	m := &ctlMachine[lampState]{
		Name: "lamp", State: st, Table: lampTable.engine(),
		Trace: func(l string) { trace = append(trace, l) },
	}
	return m, &lampRun{in: ctlInputs{}}, &trace
}

func (r *lampRun) settle(t *testing.T, m *ctlMachine[lampState], vs ...ctlValue) {
	t.Helper()
	for _, v := range vs {
		r.in[v] = true
	}
	if err := m.Settle(r.in, r.run); err != nil {
		t.Fatal(err)
	}
}

func TestCtl_TransitionNeedsEveryValueOfATerm(t *testing.T) {
	m, r, _ := newLamp(lampOff)
	r.settle(t, m, lampMotion)
	if m.State != lampOff {
		t.Fatalf("Motion in daylight-unknown moved the lamp to %v; Dark is needed too", m.State)
	}
	r.settle(t, m, lampMotion, lampDark)
	if m.State != lampOn {
		t.Errorf("Motion & Dark left the lamp in %v, want On", m.State)
	}
}

func TestCtl_FirstDueTransitionWins(t *testing.T) {
	m, r, _ := newLamp(lampOff)
	r.settle(t, m, lampCmdKill, lampMotion, lampDark)
	if m.State != lampDead {
		t.Errorf("state %v, want Dead: the first row wins", m.State)
	}
}

func TestCtl_EntryAndExitRunOnTransition(t *testing.T) {
	m, r, _ := newLamp(lampOff)
	r.settle(t, m, lampMotion, lampDark)
	if want := []string{"switch on", "start timer"}; !slices.Equal(r.acts, want) {
		t.Errorf("actions %v, want %v", r.acts, want)
	}
}

func TestCtl_InputActionStaysInState(t *testing.T) {
	m, r, _ := newLamp(lampOn)
	r.settle(t, m, lampMotion)
	if m.State != lampOn || !slices.Equal(r.acts, []string{"start timer"}) {
		t.Errorf("state %v actions %v, want On [start timer]", m.State, r.acts)
	}
}

func TestCtl_OneShotIsUsedUpFactsStay(t *testing.T) {
	m, r, _ := newLamp(lampOff)
	r.settle(t, m, lampMotion, lampDark)
	if r.in[lampMotion] {
		t.Error("Motion still set after it fired a transition")
	}
	if !r.in[lampDark] {
		t.Error("Dark was cleared; a fact holds until it stops being true")
	}
}

func TestCtl_FactFiresAgainOnEveryLook(t *testing.T) {
	m, r, _ := newLamp(lampOn)
	r.settle(t, m, lampDaylight)
	if m.State != lampOff {
		t.Fatalf("state %v, want Off", m.State)
	}
}

// An answer that arrives while input actions run is a new change: an input
// action takes it in another round, instead of it being swept as unexpected.
func TestCtl_ArrivalDuringActionsStartsARound(t *testing.T) {
	m, r, _ := newLamp(lampOn)
	m.Table = ctlTable[lampState]{lampOn: {Input: []inputAction{
		{when(lampCmdTest), do(lampAsk)},
		{when(lampAck), do(lampBlink)},
	}}}.engine()
	var unexpected []ctlValue
	m.Unexpected = func(_ lampState, v ctlValue) { unexpected = append(unexpected, v) }
	r.settle(t, m, lampCmdTest)
	if !slices.Equal(r.acts, []string{"ask", "blink"}) || len(unexpected) > 0 {
		t.Errorf("actions %v unexpected %v, want [ask blink] and none", r.acts, unexpected)
	}
}

func TestCtl_LeftoversIgnoredDeferredOrReported(t *testing.T) {
	m, r, _ := newLamp(lampHold)
	var unexpected []ctlValue
	m.Unexpected = func(_ lampState, v ctlValue) { unexpected = append(unexpected, v) }
	r.in[lampAck] = false // Hold waits; its entry did not run here
	r.settle(t, m, lampCmdTest, lampStray)
	if !r.in[lampCmdTest] {
		t.Error("deferred Cmd_Test was dropped")
	}
	if r.in[lampStray] || !slices.Equal(unexpected, []ctlValue{lampStray}) {
		t.Errorf("Stray left=%v reported=%v, want dropped and reported", r.in[lampStray], unexpected)
	}
	unexpected = nil
	m.State = lampOff
	r.settle(t, m, lampTimerOver)
	if r.in[lampTimerOver] || len(unexpected) > 0 {
		t.Errorf("ignored value left=%v reported=%v, want dropped silently", r.in[lampTimerOver], unexpected)
	}
}

func TestCtl_LoopIsAnError(t *testing.T) {
	loop := ctlTable[lampState]{
		lampOff: {Next: []transition[lampState]{{when(lampDark), lampOn}}},
		lampOn:  {Next: []transition[lampState]{{when(lampDark), lampOff}}},
	}
	m := &ctlMachine[lampState]{Name: "lamp", State: lampOff, Table: loop.engine()}
	err := m.Settle(ctlInputs{lampDark: true}, func([]action) {})
	if err == nil || !strings.Contains(err.Error(), "loop") {
		t.Errorf("err = %v, want a loop error", err)
	}
}

func TestCtl_TraceNamesTheCondition(t *testing.T) {
	m, r, trace := newLamp(lampOff)
	r.settle(t, m, lampCmdTest)
	r.settle(t, m, lampMotion, lampDark)
	want := []string{
		"lamp: Off does [blink] because Cmd_Test",
		"lamp: Off -> On because Motion & Dark",
	}
	if !slices.Equal(*trace, want) {
		t.Errorf("trace %q, want %q", *trace, want)
	}
}

func TestCtl_CheckFindsHoles(t *testing.T) {
	if holes := lampTable.Check(lampReceives); len(holes) > 0 {
		t.Fatalf("lamp table has holes: %v", holes)
	}
	broken := ctlTable[lampState]{lampOff: {Ignore: []ctlValue{lampMotion}}}
	holes := broken.Check([]ctlValue{lampMotion, lampAck})
	if want := []string{"Off: Ack is not handled, ignored or deferred"}; !slices.Equal(holes, want) {
		t.Errorf("holes %v, want %v", holes, want)
	}
}

func TestCtl_EitherJoinsTerms(t *testing.T) {
	c := either(when(lampMotion, lampDark), when(lampDaylight))
	if got := c.String(); got != "Motion & Dark | Daylight" {
		t.Errorf("String() = %q", got)
	}
}

func TestCtl_LampHasNoLoops(t *testing.T) {
	n := ctlNoLoops(t, "lamp", lampTable, [][]ctlValue{
		{"", lampCmdTest},
		{"", lampCmdKill},
		{"", lampMotion},
		{"", lampTimerOver},
		{"", lampAck},
		{"", lampDark, lampDaylight},
	})
	if n == 0 {
		t.Fatal("explored nothing")
	}
}
