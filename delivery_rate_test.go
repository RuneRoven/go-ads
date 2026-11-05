package ads

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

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
