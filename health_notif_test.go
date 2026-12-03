package ads

import (
	"bytes"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"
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

func TestExpectedInterval(t *testing.T) {
	tasks := map[int]plcTask{1: {name: "RouterTask", cycle: 10 * time.Millisecond}, 2: {name: "SoakTask", cycle: time.Millisecond}}
	cases := []struct {
		name  string
		tasks map[int]plcTask
		req   notifRequest
		want  time.Duration
	}{
		{name: "cycle below the first task gets the first task", tasks: tasks, req: notifRequest{mode: TransModeServerCycle, cycle: time.Millisecond}, want: 10 * time.Millisecond},
		{name: "cycle above the first task keeps its cycle", tasks: tasks, req: notifRequest{mode: TransModeServerCycle, cycle: 100 * time.Millisecond}, want: 100 * time.Millisecond},
		{name: "cycle zero is every first-task cycle", tasks: tasks, req: notifRequest{mode: TransModeServerCycle}, want: 10 * time.Millisecond},
		{name: "onchange has no expectation", tasks: tasks, req: notifRequest{mode: TransModeServerOnChange, cycle: time.Millisecond}},
		{name: "cycle2 follows the owning task", tasks: tasks, req: notifRequest{mode: TransModeServerCycle2, ctxMask: 1, cycle: 100 * time.Millisecond}, want: time.Millisecond},
		{name: "onchange2 has no expectation", tasks: tasks, req: notifRequest{mode: TransModeServerOnChange2, ctxMask: 1}},
		{name: "no task table keeps the requested cycle", tasks: map[int]plcTask{}, req: notifRequest{mode: TransModeServerCycle, cycle: time.Millisecond}, want: time.Millisecond},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			seedTasks(sess, c, tc.tasks)
			if got := sess.expectedInterval(tc.req); got != tc.want {
				t.Errorf("expectedInterval = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestCheckDeliveryRates_WarnsOnceAboutSlowSubscriptions(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	var buf bytes.Buffer
	sess.logger = slog.New(slog.NewTextHandler(&buf, nil))
	seedTasks(sess, c, map[int]plcTask{})

	m := sess.notifications
	add := func(h uint32, name string, expect time.Duration) *symbolRate {
		r := m.rateFor(name, expect, 0)
		m.activeNotifications[h] = activeNotification{Sym: &symbol{FullName: name}, rate: r}
		return r
	}
	window := 30 * time.Second
	onTime := add(1, "MAIN.onTime", 10*time.Millisecond)
	slow := add(2, "MAIN.slow", time.Millisecond)
	add(3, "MAIN.onChange", 0)
	snap := sess.checkDeliveryRates(nil, window)

	onTime.samples.Store(3000) // every 10 ms
	slow.samples.Store(2000)   // every 15 ms against 1 ms
	// A re-subscribe replaces the handle; the count carries on under the new one.
	delete(m.activeNotifications, 2)
	add(20, "MAIN.slow", time.Millisecond)
	add(4, "MAIN.newcomer", time.Millisecond) // first seen mid-window
	snap = sess.checkDeliveryRates(snap, window)
	slow.samples.Store(2010)
	sess.checkDeliveryRates(snap, window)

	log := buf.String()
	if strings.Count(log, "arrive far slower than their cycle") != 1 {
		t.Fatalf("want exactly one warning; log: %s", log)
	}
	for _, want := range []string{"affectedSubscriptions=1", "symbol=MAIN.slow", "expectedEvery=1ms", "arrivedEvery=15ms"} {
		if !strings.Contains(log, want) {
			t.Errorf("warning lacks %q; log: %s", want, log)
		}
	}
}

// Every delivered sample is counted on the subscription's rate.
func TestDispatch_CountsSamplesPerSubscription(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sym := preSeedTypedSymbol(sess, "MAIN.n", 0xC0DE)
	ch := make(chan *Update, 8)
	rate := sess.notifications.rateFor("MAIN.n", time.Millisecond, 0)
	sess.notifications.activeNotifications[0x42] = activeNotification{Sym: sym, Ch: ch, rate: rate}
	for i := range 5 {
		sess.dispatchSample(t.Context(), 0x42, uint64(1000+i), intSample(uint16(i)), true)
	}
	if got := rate.samples.Load(); got != 5 {
		t.Errorf("counted %d samples, want 5", got)
	}
}

// The PLC drops only its oldest registrations: a cyclic subscription the stall
// check watches and finds delivering is not lost with the first beat.
func TestNotif_OldDroppedSparesWatchedSubscriptions(t *testing.T) {
	var c notifCheck
	in := notifLive()
	in.canary = true
	c.look(beatSnapshot{Beats: 1, FirstBeats: 1, Watched: []uint32{1}}, in)
	var v notifVerdict
	for i := range in.allowed {
		v = c.look(beatSnapshot{Beats: uint64(i + 2), FirstBeats: 1, Watched: []uint32{1}}, in)
	}
	if !v.oldDropped || !slices.Equal(v.lost, []subKey{"main.b"}) {
		t.Errorf("first beat quiet, main.a watched and delivering: %+v; want old dropped, only main.b lost", v)
	}
}
