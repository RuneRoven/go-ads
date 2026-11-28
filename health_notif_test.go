package ads

import (
	"slices"
	"testing"
)

func notifLive() notifLook {
	return notifLook{beating: true, live: map[uint32]subKey{1: "main.a", 2: "main.b"}, allowed: 3}
}

// A stall counts only while the beat moves: with the beat quiet the client is
// gone, and silence is the verdict that covers it.
func TestNotif_StallNeedsAMovingBeat(t *testing.T) {
	var c notifCheck
	in := notifLive()
	if v := c.look(beatSnapshot{Stalled: []uint32{1}}, in); len(v.lost) != 0 {
		t.Errorf("stall with a quiet beat: lost %v, want none", v.lost)
	}
	v := c.look(beatSnapshot{Beats: 1, Stalled: []uint32{1}}, in)
	if !slices.Equal(v.lost, []subKey{"main.a"}) || v.silence || v.health != notifUnhealthy {
		t.Errorf("stall with a moving beat: %+v; want main.a lost, no silence, unhealthy", v)
	}
}

// A stall soon after a recovery waits as long as silence would.
func TestNotif_StallWaitsAfterARecovery(t *testing.T) {
	var c notifCheck
	in := notifLive()
	in.since, in.wait = 1, 3
	if v := c.look(beatSnapshot{Beats: 1, Stalled: []uint32{1}}, in); len(v.lost) != 0 {
		t.Errorf("stall 1 tick after a recovery with wait 3: lost %v", v.lost)
	}
}

// allowed quiet ticks make a silent window, which loses every live key.
func TestNotif_SilenceLosesEverything(t *testing.T) {
	var c notifCheck
	in := notifLive()
	for i := range in.allowed - 1 {
		if v := c.look(beatSnapshot{}, in); len(v.lost) != 0 {
			t.Fatalf("quiet tick %d already lost %v", i+1, v.lost)
		}
	}
	v := c.look(beatSnapshot{}, in)
	if !v.silence || !slices.Equal(v.lost, []subKey{"main.a", "main.b"}) {
		t.Errorf("after %d quiet ticks: %+v; want silence, both lost", in.allowed, v)
	}
}

func TestNotif_ConfirmNeedsTwoWindows(t *testing.T) {
	var c notifCheck
	in := notifLive()
	in.confirm = true
	silences := 0
	for range 2 * in.allowed {
		if c.look(beatSnapshot{}, in).silence {
			silences++
		}
	}
	if silences != 1 {
		t.Errorf("Confirm over two windows: %d silences, want 1 (at the second)", silences)
	}
}

// Without a registered beat nothing is judged: no silence, no streak tick.
func TestNotif_NoBeatNoVerdict(t *testing.T) {
	var c notifCheck
	in := notifLive()
	in.beating = false
	for range 10 {
		if v := c.look(beatSnapshot{}, in); v.silence || v.health != notifNoVerdict {
			t.Fatalf("no beat: %+v, want no silence and no verdict", v)
		}
	}
}

// A report ends when the beat flows again with nothing lost, not before.
func TestNotif_ReportEndsWhenTheBeatFlows(t *testing.T) {
	c := notifCheck{reported: true}
	in := notifLive()
	c.look(beatSnapshot{Beats: 1, Stalled: []uint32{1}}, in)
	if !c.reported {
		t.Fatal("a tick that still loses ended the report")
	}
	c.look(beatSnapshot{Beats: 2}, in)
	if c.reported {
		t.Error("the beat flowed with nothing lost and the report stayed")
	}
}

// The first beat, registered before the subscriptions, goes quiet while the
// last beat flows: the PLC dropped its oldest registrations, users included.
func TestNotif_OldDroppedWhenOnlyTheFirstBeatStops(t *testing.T) {
	var c notifCheck
	in := notifLive()
	in.canary = true
	c.look(beatSnapshot{Beats: 1, FirstBeats: 1}, in)
	var v notifVerdict
	for i := range in.allowed {
		v = c.look(beatSnapshot{Beats: uint64(i + 2), FirstBeats: 1}, in)
	}
	if !v.oldDropped || v.silence || !slices.Equal(v.lost, []subKey{"main.a", "main.b"}) {
		t.Errorf("first beat quiet %d ticks, last flowing: %+v; want old dropped, both lost", in.allowed, v)
	}
}

// Without a first beat registered, its counter says nothing.
func TestNotif_NoFirstBeatNoOldDropped(t *testing.T) {
	var c notifCheck
	in := notifLive()
	for i := range 10 {
		if v := c.look(beatSnapshot{Beats: uint64(i + 1)}, in); v.oldDropped || len(v.lost) > 0 {
			t.Fatalf("tick %d: %+v, want nothing lost", i, v)
		}
	}
}

// A loss holds Stale until two windows of healthy ticks have passed.
func TestNotif_StaleHoldsForTwoWindows(t *testing.T) {
	var c notifCheck
	c.judge(notifVerdict{lost: []subKey{"main.a"}}, 3)
	for i := range 5 {
		c.judge(notifVerdict{health: notifHealthy}, 3)
		if c.value() != "Stale" {
			t.Fatalf("healthy tick %d after a loss: %s, want Stale", i+1, c.value())
		}
	}
	c.judge(notifVerdict{health: notifHealthy}, 3)
	if c.value() != "Ok" {
		t.Errorf("after two windows: %s, want Ok", c.value())
	}
}
