package ads

import (
	"slices"
	"testing"
)

// Exploration over the real tables, one one-shot value at a time: every
// transition can fire, and no state depends on the order of its input actions.

func subsGroups() [][]ctlValue {
	facts := []ctlValue{svWorkWanted, svPassIdle, svRetryNone, svHoldsNone}
	groups := make([][]ctlValue, 0, 2+len(facts))
	groups = append(groups, slices.Concat([]ctlValue{""}, subsReceives), []ctlValue{svModeObserve, svBeatRecover})
	for _, f := range facts {
		groups = append(groups, []ctlValue{"", f})
	}
	return groups
}

func connGroups() [][]ctlValue {
	pairs := [][2]ctlValue{
		{cvFirst, cvNotFirst},
		{cvAuto, cvManual},
		{cvExhausted, cvAttemptsLeft},
		{cvAgain, cvNotAgain},
		{cvTriesLeft, cvTriesSpent},
		{cvEvNotRunning, cvEvRunning},
		{cvEvRedialOk, cvEvNoRedial},
		{cvEvPeriodic, cvEvSignaled},
		{cvEvLastWaiter, cvEvNotLast},
	}
	facts := []ctlValue{cvRtNotServing, cvRtRun, cvEvSettled, cvEvPaused, cvEvClosed}
	groups := make([][]ctlValue, 0, 1+len(pairs)+len(facts))
	groups = append(groups, slices.Concat([]ctlValue{""}, connReceives))
	for _, p := range pairs {
		groups = append(groups, []ctlValue{p[0], p[1]})
	}
	for _, f := range facts {
		groups = append(groups, []ctlValue{"", f})
	}
	return groups
}

func TestExplore_EveryTransitionCanFire(t *testing.T) {
	if s := ctlStarved(subsTable, subsGroups()); len(s) > 0 {
		t.Errorf("subs transitions that never fire:\n%v", s)
	}
	if s := ctlStarved(connTable, connGroups()); len(s) > 0 {
		t.Errorf("conn transitions that never fire:\n%v", s)
	}
	if s := ctlStarved(linkTable, linkGroups()); len(s) > 0 {
		t.Errorf("link transitions that never fire:\n%v", s)
	}
}

func TestExplore_InputOrderDoesNotMatter(t *testing.T) {
	ctlOrderFree(t, subsTable, subsGroups())
	ctlOrderFree(t, connTable, connGroups())
	ctlOrderFree(t, linkTable, linkGroups())
}

func linkGroups() [][]ctlValue {
	return [][]ctlValue{
		slices.Concat([]ctlValue{""}, linkReceives),
		{cvFirst, cvNotFirst},
		{cvEvNotRunning, cvEvRunning},
		{cvEvRedialOk, cvEvNoRedial},
		{"", cvRtNotServing},
		{"", cvRtRun},
	}
}

func TestLinkTableHasNoLoops(t *testing.T) {
	if n := ctlNoLoops(t, "link", linkTable, linkGroups()); n == 0 {
		t.Fatal("explored nothing")
	}
}
