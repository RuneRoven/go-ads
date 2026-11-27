package ads

import (
	"flag"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

// A toy machine for the engine tests: Idle -start-> Busy (guard timer armed on
// Entry, stopped on Exit) -finish or timeout-> Done.
type toyState int

const (
	toyIdle toyState = iota + 1
	toyBusy
	toyDone
)

func (s toyState) String() string {
	switch s {
	case toyIdle:
		return "Idle"
	case toyBusy:
		return "Busy"
	case toyDone:
		return "Done"
	default:
		return "?"
	}
}

const (
	toyKindStart = iota
	toyKindFinish
	toyKindTimer
)

const (
	toyTimerGuard timerKind = iota + 1
	toyTimerOther
)

type toyEvent struct {
	kind  int
	timer timerKind
}

type toyMachine struct{ timers fsmTimers }

type toyMark struct{ What string } // an Input action, so order can be checked

func (toyMark) isAction() {}

func toyDef() *fsmDef[toyMachine, toyState, toyEvent] {
	drop := []fsmCell[toyMachine, toyState, toyEvent]{{Label: "drop"}}
	return &fsmDef[toyMachine, toyState, toyEvent]{
		Name:      "toy",
		Kinds:     []string{"start", "finish", "timer"},
		StateName: toyState.String,
		KindOf:    func(e toyEvent) int { return e.kind },
		TimerOf: func(e toyEvent) (timerKind, bool) {
			return e.timer, e.kind == toyKindTimer
		},
		Timers: func(m *toyMachine) fsmTimers { return m.timers },
		States: []fsmState[toyMachine, toyState, toyEvent]{
			{},
			toyIdle: {Rows: [][]fsmCell[toyMachine, toyState, toyEvent]{
				toyKindStart:  {{Label: "->Busy", Next: toyBusy}},
				toyKindFinish: drop,
				toyKindTimer:  drop,
			}},
			toyBusy: {
				Enter: func(m *toyMachine, now time.Time) []action {
					return []action{m.timers.arm(toyTimerGuard, now.Add(time.Second))}
				},
				Exit: func(m *toyMachine, _ time.Time) []action { return m.timers.stop(toyTimerGuard) },
				Rows: [][]fsmCell[toyMachine, toyState, toyEvent]{
					toyKindStart: drop,
					toyKindFinish: {{Label: "->Done", Next: toyDone, Do: func(*toyMachine, time.Time, toyEvent) []action {
						return []action{toyMark{"finish input"}}
					}}},
					toyKindTimer: {{Label: "timeout ->Done", Next: toyDone}},
				},
			},
			toyDone: {
				Enter: func(*toyMachine, time.Time) []action { return []action{toyMark{"done entry"}} },
				Rows: [][]fsmCell[toyMachine, toyState, toyEvent]{
					toyKindStart: drop, toyKindFinish: drop, toyKindTimer: drop,
				},
			},
		},
	}
}

func TestEngine_InputExitEntryOrder(t *testing.T) {
	d, m, s := toyDef(), &toyMachine{timers: fsmTimers{}}, toyIdle
	now := time.Unix(1000, 0)
	fsmStep(d, m, &s, now, toyEvent{kind: toyKindStart})
	got := fsmStep(d, m, &s, now, toyEvent{kind: toyKindFinish})
	want := []action{toyMark{"finish input"}, actStopTimer{Kind: toyTimerGuard}, toyMark{"done entry"}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("actions = %#v, want Input, Exit, Entry: %#v", got, want)
	}
	if s != toyDone {
		t.Errorf("state = %v, want Done", s)
	}
}

// A fire of a kind that is not armed, or one before its time, is stale: it
// raced a re-arm or a stop and must not be read as the armed timer's fire.
func TestEngine_StaleTimerDropped(t *testing.T) {
	tests := []struct {
		name  string
		fire  toyEvent
		after time.Duration
		want  toyState
	}{
		{name: "other kind", fire: toyEvent{kind: toyKindTimer, timer: toyTimerOther}, after: 2 * time.Second, want: toyBusy},
		{name: "early", fire: toyEvent{kind: toyKindTimer, timer: toyTimerGuard}, after: 500 * time.Millisecond, want: toyBusy},
		{name: "due", fire: toyEvent{kind: toyKindTimer, timer: toyTimerGuard}, after: time.Second, want: toyDone},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d, m, s := toyDef(), &toyMachine{timers: fsmTimers{}}, toyIdle
			now := time.Unix(1000, 0)
			fsmStep(d, m, &s, now, toyEvent{kind: toyKindStart})
			fsmStep(d, m, &s, now.Add(tt.after), tt.fire)
			if s != tt.want {
				t.Errorf("state after %s fire = %v, want %v", tt.name, s, tt.want)
			}
		})
	}
}

// Leaving a state stops its timer, so a fire queued before the stop is stale.
func TestEngine_FireAfterStopIsStale(t *testing.T) {
	d, m, s := toyDef(), &toyMachine{timers: fsmTimers{}}, toyIdle
	now := time.Unix(1000, 0)
	fsmStep(d, m, &s, now, toyEvent{kind: toyKindStart})
	fsmStep(d, m, &s, now, toyEvent{kind: toyKindFinish})
	if got := fsmStep(d, m, &s, now.Add(time.Hour), toyEvent{kind: toyKindTimer, timer: toyTimerGuard}); got != nil {
		t.Errorf("a fire after the timer was stopped produced %#v, want nothing", got)
	}
}

func TestEngine_CompleteTableHasNoProblems(t *testing.T) {
	if p := fsmProblems(toyDef()); len(p) != 0 {
		t.Errorf("toy table problems: %v", p)
	}
}

func TestEngine_ProblemsFindHoles(t *testing.T) {
	d := toyDef()
	d.States[toyIdle].Rows[toyKindFinish] = nil
	d.States[toyBusy].Rows[toyKindStart] = []fsmCell[toyMachine, toyState, toyEvent]{
		{Label: "guarded", Guard: func(*toyMachine, time.Time, toyEvent) bool { return false }},
	}
	d.States[toyDone].Rows[toyKindTimer] = []fsmCell[toyMachine, toyState, toyEvent]{{}}
	got := strings.Join(fsmProblems(d), "\n")
	for _, want := range []string{"Idle/finish: empty row", "Busy/start: last cell is guarded", "Done/timer: cell 0 has no label"} {
		if !strings.Contains(got, want) {
			t.Errorf("problems %q do not report %q", got, want)
		}
	}
}

// A row whose every cell is guarded out has no answer: reported, not panicked.
func TestEngine_NoMatchingCellIsReported(t *testing.T) {
	d, m, s := toyDef(), &toyMachine{timers: fsmTimers{}}, toyIdle
	d.States[toyIdle].Rows[toyKindStart] = []fsmCell[toyMachine, toyState, toyEvent]{
		{Label: "never", Guard: func(*toyMachine, time.Time, toyEvent) bool { return false }},
	}
	got := fsmStep(d, m, &s, time.Unix(1000, 0), toyEvent{kind: toyKindStart})
	if len(got) != 1 {
		t.Fatalf("actions = %#v, want one unexpected report", got)
	}
	if u, ok := got[0].(actLogUnexpected); !ok || !strings.Contains(u.Reason, "Idle/start") {
		t.Errorf("action = %#v, want an unexpected report naming Idle/start", got[0])
	}
}

func TestEngine_GridShowsEveryCell(t *testing.T) {
	g := fsmGrid(toyDef())
	for _, want := range []string{"toy: state | start | finish | timer", "Busy | drop | ->Done | timeout ->Done"} {
		if !strings.Contains(g, want) {
			t.Errorf("grid\n%s\nlacks %q", g, want)
		}
	}
}

var updateGrids = flag.Bool("update-grids", false, "rewrite the grids in the table files' doc comments")

// checkTimersPaired: an Enter that arms a timer kind has an Exit that stops it,
// so no state's timer outlives the state.
func checkTimersPaired[M any, S ~int, E any](t *testing.T, d *fsmDef[M, S, E], fresh func() *M, crossState ...timerKind) {
	t.Helper()
	now := time.Unix(1000, 0)
	for i := 1; i < len(d.States); i++ {
		st := d.States[i]
		if st.Enter == nil {
			continue
		}
		m := fresh()
		var exit []action
		enter := st.Enter(m, now)
		if st.Exit != nil {
			exit = st.Exit(m, now)
		}
		for _, a := range enter {
			set, ok := a.(actSetTimer)
			if ok && !slices.Contains(crossState, set.Kind) && !slices.Contains(exit, action(actStopTimer{Kind: set.Kind})) {
				t.Errorf("%s: Enter arms timer %d but Exit does not stop it", d.StateName(S(i)), set.Kind)
			}
		}
	}
}

// checkGrid compares the grid between "grid:begin" and "grid:end" in file's doc
// comment with the table; -update-grids rewrites it.
func checkGrid[M any, S ~int, E any](t *testing.T, file string, d *fsmDef[M, S, E]) {
	t.Helper()
	src, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	const begin, end = "// grid:begin\n", "// grid:end\n"
	i, j := strings.Index(string(src), begin), strings.Index(string(src), end)
	if i < 0 || j < i {
		t.Fatalf("%s has no grid:begin/grid:end block", file)
	}
	var want strings.Builder
	for _, line := range strings.Split(strings.TrimSuffix(fsmGrid(d), "\n"), "\n") {
		want.WriteString("// " + line + "\n")
	}
	got := string(src[i+len(begin) : j])
	if got == want.String() {
		return
	}
	if !*updateGrids {
		t.Errorf("%s: the grid differs from the table; run go test -run Grid -update-grids\nwant:\n%s", file, want.String())
		return
	}
	out := string(src[:i+len(begin)]) + want.String() + string(src[j:])
	if err := os.WriteFile(file, []byte(out), 0o600); err != nil { //nolint:gosec // file is one of our own sources, from a fixed list
		t.Fatal(err)
	}
}
