package ads

import (
	"fmt"
	"slices"
)

// The link makes one connection usable: socket, route, symbols. The session
// starts and stops it and retries; both tables share connMachine's state.

type lnState int

const (
	lnIdle lnState = iota + 1
	lnDialing
	lnRouting
	lnRedialing
	lnLoading
	lnWaitingRun
	lnUp
	lnFailed
)

func (s lnState) String() string {
	switch s {
	case lnIdle:
		return "Idle"
	case lnDialing:
		return "Dialing"
	case lnRouting:
		return "Routing"
	case lnRedialing:
		return "Redialing"
	case lnLoading:
		return "Loading"
	case lnWaitingRun:
		return "WaitingRun"
	case lnUp:
		return "Up"
	case lnFailed:
		return "Failed"
	default:
		return "?"
	}
}

// busy reports whether a link step runs; its results and timers go to the link.
func (s lnState) busy() bool {
	return s == lnDialing || s == lnRouting || s == lnRedialing || s == lnLoading || s == lnWaitingRun
}

// Commands from the session, the link's own results, and its outcomes.
var (
	lvStart    = once("Cmd_Start")
	lvStop     = once("Cmd_Stop")
	lvWaitRun  = once("Cmd_WaitRun")
	lvStepOk   = once("Step_Ok")
	lvStepFail = once("Step_Fail")
	lvDrop     = once("Drop")
	lvTiStep   = once("Ti_Step")
	lvTiRedial = once("Ti_Redial")
	lvRuntime  = once("Runtime")
	lvFailed   = once("Failed")       // a step failed; the session was told where it leads
	lvRedial   = once("Redial_Taken") // the route asked for a fresh socket
)

var (
	linkEventValues   = []ctlValue{lvStart, lvStop, lvWaitRun, lvStepOk, lvStepFail, lvDrop, lvTiStep, lvTiRedial, lvRuntime}
	linkOutcomeValues = []ctlValue{lvFailed, lvRedial}
	linkReceives      = slices.Concat(linkEventValues, linkOutcomeValues)
)

// Link_Up is what the session hears when the symbols are loaded.
var cvLinkUp = once("Link_Up")

// lfail records a failed step for the session and moves the link to Failed.
func lfail(counted bool) func(m *connMachine) []action {
	return func(m *connMachine) []action {
		m.lin[lvFailed] = true
		return m.fail(counted)
	}
}

var (
	loFail        = connDo("record failure", lfail(true))
	loFailNoCount = connDo("record failure, not an attempt", lfail(false))
	loTakeRedial  = connDo("take a redial", func(m *connMachine) []action {
		m.takeRedial(m.ev.Redial)
		m.lin[lvRedial] = true
		return nil
	})
	loUp = connDo("tell the session: up", func(m *connMachine) []action {
		m.emit(cvLinkUp)
		return nil
	})
)

var (
	linkSteps   = []ctlValue{lvStepOk, lvStepFail, lvDrop, lvTiStep, lvTiRedial, lvRuntime}
	linkStopRow = transition[lnState]{When: when(lvStop), To: lnIdle}
	linkFailRow = transition[lnState]{When: when(lvFailed), To: lnFailed}
	// linkStepFails: the step budget runs out, or the transport drops. The first
	// connect's step meets the dead transport itself and names the cause.
	linkStepFails = []inputAction{
		{when(lvTiStep), do(loFail)},
		{when(lvDrop, cvNotFirst), do(loFail)},
	}
	linkResting = []ctlValue{lvStop, lvWaitRun, lvStepOk, lvStepFail, lvDrop, lvTiStep, lvTiRedial, lvRuntime}
)

// linkTable is the link machine. Transitions are in priority order.
var linkTable = ctlTable[lnState]{
	lnIdle: {
		Next:   []transition[lnState]{{when(lvStart), lnDialing}},
		Ignore: slices.Concat(linkResting, linkOutcomeValues),
	},
	lnDialing: {
		Entry:  do(coEnterDialing),
		Exit:   do(coExitStep),
		Input:  slices.Concat([]inputAction{{when(lvStepFail), do(loFail)}}, linkStepFails),
		Next:   []transition[lnState]{linkStopRow, linkFailRow, {when(lvStepOk), lnRouting}},
		Ignore: []ctlValue{lvStart, lvWaitRun, lvDrop, lvTiRedial, lvRuntime, lvRedial},
	},
	lnRouting: {
		Entry: do(coEnterRouting),
		Exit:  do(coExitStep),
		Input: slices.Concat([]inputAction{
			{when(lvStepFail, cvEvRedialOk), do(loTakeRedial)},
			{when(lvStepFail, cvEvNoRedial), do(loFail)},
		}, linkStepFails),
		Next: []transition[lnState]{
			linkStopRow, linkFailRow,
			{when(lvRedial), lnRedialing},
			{when(lvStepOk), lnLoading},
		},
		Ignore: []ctlValue{lvStart, lvWaitRun, lvDrop, lvTiRedial, lvRuntime},
	},
	lnRedialing: {
		Entry:  do(coEnterRedial),
		Exit:   do(coStopBackoff),
		Next:   []transition[lnState]{linkStopRow, {when(lvTiRedial), lnDialing}},
		Ignore: slices.Concat([]ctlValue{lvStart, lvWaitRun}, linkSteps, linkOutcomeValues), // closing it already
	},
	lnLoading: {
		Entry: do(coEnterReloading),
		Exit:  do(coExitStep),
		Input: slices.Concat([]inputAction{{when(lvStepFail, cvEvRunning), do(loFail)}}, linkStepFails),
		Next: []transition[lnState]{
			linkStopRow, linkFailRow,
			{when(lvStepOk, cvRtNotServing, cvNotFirst), lnWaitingRun},
			{when(lvStepOk), lnUp},
			{when(lvStepFail, cvEvNotRunning), lnWaitingRun},
		},
		Ignore: []ctlValue{lvStart, lvWaitRun, lvDrop, lvTiRedial, lvRuntime, lvRedial},
	},
	// WaitingRun waits for the runtime poll to see RUN; its timer polls again.
	lnWaitingRun: {
		Entry: do(coEnterWaitRun),
		Exit:  do(coStopStep),
		Input: []inputAction{
			{when(lvDrop), do(loFailNoCount)},
			{when(lvTiStep), do(coRePoll)},
		},
		Next: []transition[lnState]{
			linkStopRow, linkFailRow,
			{when(lvRuntime, cvRtRun), lnLoading},
		},
		Ignore: []ctlValue{lvStart, lvWaitRun, lvStepOk, lvStepFail, lvTiRedial, lvRuntime, lvRedial},
	},
	lnUp: {
		Entry: do(loUp),
		Next: []transition[lnState]{
			{when(lvStart), lnDialing},
			{when(lvWaitRun), lnWaitingRun},
		},
		Ignore: slices.Concat([]ctlValue{lvStop}, linkSteps, linkOutcomeValues),
	},
	lnFailed: {
		Next:   []transition[lnState]{{when(lvStart), lnDialing}},
		Ignore: slices.Concat(linkResting, linkOutcomeValues),
	},
}

// linkValue is the link's value of an event the session routes to it.
func (m *connMachine) linkValue(ev connEvent) ctlValue {
	switch ev.Kind {
	case connKindStepOK:
		return lvStepOk
	case connKindStepFail:
		return lvStepFail
	case connKindTransportError:
		return lvDrop
	case connKindStep:
		return lvTiStep
	case connKindBackoff:
		return lvTiRedial
	case connKindRuntime:
		return lvRuntime
	default:
		return cvUnknown
	}
}

// linkCmd hands the link a command or an event and settles it; its actions
// join the step's, and what it tells the session lands in the session's inputs.
func (m *connMachine) linkCmd(v ctlValue) {
	m.lin[v] = true
	m.refresh()
	if err := m.link.settle(m.lin, m.run); err != nil {
		m.out = append(m.out, actLogUnexpected{Reason: err.Error()})
	}
}

func (m *connMachine) linkUnexpected(st lnState, v ctlValue) {
	m.out = append(m.out, actLogUnexpected{Reason: fmt.Sprintf("link: %v got %v", st, v)})
}

// Session ops that command the link.
var (
	coLinkGo = connDo("start the link", func(m *connMachine) []action {
		switch {
		case m.waitRun:
			m.waitRun = false
			m.linkCmd(lvWaitRun)
		case !m.link.State.busy():
			m.linkCmd(lvStart)
		default:
		}
		return nil
	})
	coLinkStop = connDo("stop the link", func(m *connMachine) []action {
		m.linkCmd(lvStop)
		return nil
	})
	coWaitRun = connDo("back to the link: wait for RUN", func(m *connMachine) []action {
		m.waitRun = true
		m.emit(cvBackToLink)
		return nil
	})
)
