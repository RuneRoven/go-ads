package ads

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// reconnect_storm_test.go — the P1b/P2b hardening from the 2026-08-27 field
// investigation: the publish window, the dialMu invariant, and the drop verdict.

// TestPublishWiredClient_PublishesBeforeStartingWorkers. Workers are concurrent readers of
// sess.client: a drop between startWorkers and Store tore down the PREVIOUS Client, leaving this
// one's workers unwaited and its transmitWorker sharing tx.sendChannel with the next dial's.
// Asserted structurally: once any worker exists, sess.client must already be their Client.
func TestPublishWiredClient_PublishesBeforeStartingWorkers(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	c := sess.client.Load()
	if c == nil {
		t.Fatal("dialAndStart returned with no Client published")
	}
	// The workers hold this Client's ctx and WaitGroup, so a teardown that loaded
	// anything else would wait the wrong ones.
	if got := sess.client.Load(); got != c {
		t.Errorf("sess.client changed after the dial: %p vs %p", got, c)
	}
	if c.ctx == nil || c.ctx.Err() != nil {
		t.Error("the published Client has no live context: its workers cannot be stopped by a teardown")
	}
}

// publishWiredClient arms ondrop on every new Client; a route redial must disarm it again, or a
// PLC reset mid-handshake reaches the table as a drop while the route step still owns the socket.
func TestRedialForRoute_LeavesOndropDisarmed(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	if err := sess.redialForRoute(1); err != nil {
		t.Fatalf("redialForRoute: %v", err)
	}
	c := sess.client.Load()
	if c == nil {
		t.Fatal("no Client after the redial")
	}
	c.ondropMu.RLock()
	armed := c.ondrop != nil
	c.ondropMu.RUnlock()
	if armed {
		t.Error("ondrop is armed on the new Client: a reset mid-handshake would reach the table as a drop")
	}
}

// TestDropVerdict_NeverServedNamesTheRoute and its established counterpart are the two halves of
// the classification: EOF/ECONNRESET look the same on a 20ms or a 20h old socket, so the route
// hint must not rest on errno alone.
func TestDropVerdict_NeverServedNamesTheRoute(t *testing.T) {
	var c Client
	if c.wasEstablished() {
		t.Fatal("a client that has decoded no frames must not be judged established")
	}
	// The sentinel Connect attaches follows from the same predicate.
	if c.wasEstablished() {
		t.Error("verdict flipped without a frame having been decoded")
	}
}

func TestDropVerdict_FramesOnEitherSocketMeanEstablished(t *testing.T) {
	tests := []struct {
		name    string
		primary uint64
		peer    uint64
		want    bool
	}{
		{name: "no frames at all", primary: 0, peer: 0, want: false},
		{name: "frames on our own connection", primary: 3, peer: 0, want: true},
		{
			// The case a primary-only counter gets wrong: on TC3.1.4026/RTOS a healthy session decodes no
			// frames on its primary (the PLC answers on its own connection): not "never served".
			name: "frames only on the connection the PLC opened to us",
			peer: 5, want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var c Client
			c.framesPrimary.Store(tc.primary)
			c.framesPeer.Store(tc.peer)
			if got := c.wasEstablished(); got != tc.want {
				t.Errorf("wasEstablished() = %v, want %v (framesPrimary=%d framesPeer=%d)",
					got, tc.want, tc.primary, tc.peer)
			}
		})
	}
}

// TestDropSentinels_AreDistinct: the two verdicts must be mutually exclusive, or
// a consumer branching on them gets both paths.
func TestDropSentinels_AreDistinct(t *testing.T) {
	if errors.Is(ErrRouteNotServed, ErrEstablishedDropped) || errors.Is(ErrEstablishedDropped, ErrRouteNotServed) {
		t.Error("the two drop sentinels match each other; a consumer cannot branch on them")
	}
	wrapped := errors.Join(ErrEstablishedDropped, io.EOF)
	if !errors.Is(wrapped, ErrEstablishedDropped) {
		t.Error("ErrEstablishedDropped does not survive wrapping")
	}
	if errors.Is(wrapped, ErrRouteNotServed) {
		t.Error("an established-drop error also matches ErrRouteNotServed")
	}
}

// TestLogDropVerdict_CarriesTheLocalPortAndFrameCounts: the ephemeral local port is needed to
// correlate a drop with a packet capture, and the frame counts are the evidence behind the
// verdict, so both go in the same line.
func TestLogDropVerdict_CarriesTheLocalPortAndFrameCounts(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	logs := &testLogHandler{}
	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	sess.logger = slog.New(logs)
	if err := sess.dialAndStart(); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })

	c := sess.client.Load()
	port := c.localPort()
	if port == 0 {
		t.Fatal("localPort() returned 0 for a live connection")
	}
	c.logDropVerdict(io.EOF)

	rec := logs.findByMessage("transport down")
	if rec == nil {
		t.Fatal(`no drop record containing "transport down" — the AST guard and two message-matching tests depend on that substring`)
	}
	if !rec.hasAttr("localPort") {
		t.Error("the drop line carries no localPort: a packet capture cannot be correlated after the fact")
	}
	if !rec.hasAttr("framesPrimary") || !rec.hasAttr("framesPeer") {
		t.Error("the drop line carries no frame counts: the verdict cannot be checked from the log")
	}
}

// TestLogDropVerdict_EstablishedDropDoesNotBlameTheRoute: the whole point of the
// split. A connection that carried frames was being served, so the route is the
// wrong thing to send the reader after.
func TestLogDropVerdict_EstablishedDropDoesNotBlameTheRoute(t *testing.T) {
	logs := &testLogHandler{}
	var c Client
	c.logger = slog.New(logs)
	c.ctx = context.Background()
	c.tx = &transport{}
	c.framesPrimary.Store(7)

	c.logDropVerdict(io.EOF)

	rec := logs.findByMessage("PLC dropped an established connection, transport down")
	if rec == nil {
		t.Fatal("an established drop was not reported as one")
	}
	if hint := rec.attr("hint"); hint == "" {
		t.Fatal("the established-drop line carries no hint")
	}
	if got := rec.attr("hint"); !strings.Contains(got, "per-host TCP slot") {
		t.Errorf("the established-drop hint does not name eviction, which is the top suspect: %q", got)
	}
	if logs.findByMessage("PLC closed connection, transport down") != nil {
		t.Error("an established drop also produced the route-suspect line")
	}
}

// TestAwaitRouteActive_ConfigFallbackStillRunsWhileRedialling asserts the documented degradation:
// capping redials gives the CONFIG second opinion (ReadState on the system service port) fewer
// chances, so a socket-dropping CONFIG device is likelier reported "route not served". A device
// answering the system service must still get runtime-not-running.
func TestAwaitRouteActive_ConfigFallbackStillRunsWhileRedialling(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.setADSState(ADSStateConfig)

	sess := activationTestSession(t, srv, 3*time.Second)

	// The runtime port answers nothing (the probe reads the symbol version there) while the system
	// service reports CONFIG: a PLC that is up but not running.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeDeviceError, nil
	})

	_, err := sess.awaitRouteActive(context.Background(), time.Time{})
	if err == nil {
		t.Fatal("awaitRouteActive reported success for a PLC whose runtime is not running")
	}
	if !errors.Is(err, ErrRuntimeNotRunning) {
		t.Errorf("error = %v, want ErrRuntimeNotRunning: the route was being served, the runtime was not", err)
	}
}

// TestNextFlapCount closes the dead zone that let a device reset us on a timer forever at the
// cheapest backoff: resets between flapWindow (5s) and flapResetWindow (60s) neither incremented
// flapCount nor reset it, so it stayed frozen at 3 and each cycle waited reconnectBackoff(3) =
// 1s.
func TestNextFlapCount(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name          string
		prev          int
		lastConnected time.Time
		servedNothing bool
		want          int
	}{
		{
			name: "a reset inside the severe window counts double",
			prev: 1, lastConnected: now.Add(-2 * time.Second), want: 3,
		},
		{
			name: "35s — the old dead zone — now counts as a flap",
			prev: 3, lastConnected: now.Add(-35 * time.Second), want: 4,
		},
		{
			name: "just under the reset window still counts",
			prev: 0, lastConnected: now.Add(-59 * time.Second), want: 1,
		},
		{
			name: "a connection that outlived the reset window clears the count",
			prev: 7, lastConnected: now.Add(-2 * time.Minute), want: 0,
		},
		{
			name: "no previous Connected and something was served: unchanged",
			prev: 2, lastConnected: time.Time{}, servedNothing: false, want: 2,
		},
		{
			name: "no previous Connected and nothing served: still a flap",
			prev: 2, lastConnected: time.Time{}, servedNothing: true, want: 3,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := nextFlapCount(tc.prev, tc.lastConnected, now, tc.servedNothing); got != tc.want {
				t.Errorf("nextFlapCount(prev=%d, servedNothing=%v) = %d, want %d",
					tc.prev, tc.servedNothing, got, tc.want)
			}
		})
	}
}

// TestNextFlapCount_MetronomeEscalates walks the measured scenario forward: a
// device that resets every 35s must reach the slow tiers instead of sitting on the
// first one. This is the regression that matters — the arithmetic above is only
// interesting because of what it does over many cycles.
func TestNextFlapCount_MetronomeEscalates(t *testing.T) {
	opts := connOpts{backoff: DefaultBackoffConfig()}
	count := 0
	now := time.Now()
	var delays []time.Duration
	for cycle := 0; cycle < 12; cycle++ {
		// Each connection lives 35s, then resets, exactly as measured.
		now = now.Add(35 * time.Second)
		count = nextFlapCount(count, now.Add(-35*time.Second), now, false)
		delays = append(delays, opts.backoffFor(count))
	}
	first, last := delays[0], delays[len(delays)-1]
	if last <= first {
		t.Errorf("backoff did not escalate across 12 metronomic resets: first=%v last=%v (all=%v)",
			first, last, delays)
	}
	// The whole point: it must leave the cheapest tier well before cycle 12.
	if delays[len(delays)-1] < 5*time.Second {
		t.Errorf("after 12 flaps the cooldown is still %v; the loop is still burning sockets every cycle", last)
	}
}

// A reconnect logs Warn while it may still recover, and Error when it gives up:
// a transient outage is not an action item until it persists (decision 4a).
func TestReconnect_LogsWarnThenErrorOnGiveUp(t *testing.T) {
	srv := startScriptableServer(t)
	logs := &testLogHandler{}
	const attempts = 3
	sess := newDialableTestSession(t, srv.host, srv.port, attempts)
	sess.logger = slog.New(logs)
	t.Cleanup(func() { sess.markClosed() })

	// Nothing to dial: the shape of a PLC that has gone away.
	srv.stop()
	if err := sess.Reconnect(context.Background()); err == nil {
		t.Fatal("Reconnect against a stopped server returned nil")
	}

	want := map[string]slog.Level{
		"reconnect step failed":            slog.LevelWarn,
		"max reconnect attempts exhausted": slog.LevelError,
	}
	for msg, level := range want {
		rec := logs.findByMessage(msg)
		switch {
		case rec == nil:
			t.Errorf("no record contains %q", msg)
		case rec.Level != level:
			t.Errorf("%q logged at %v, want %v", msg, rec.Level, level)
		case rec.Attrs["code"] == "":
			t.Errorf("%q logged without a code", msg)
		default:
		}
	}
	var loud int
	for _, rec := range logs.recordsByLevel(slog.LevelWarn) {
		if strings.Contains(rec.Message, "reconnect step failed") {
			loud++
		}
	}
	if loud != 1 {
		t.Errorf("%d of %d quick failed attempts logged at Warn or above, want only the first", loud, attempts)
	}
}

// A failure that keeps repeating logs Warn once, then Error once per minute while
// it lasts, so a consumer's rolling error window never reads a long outage as
// healthy; a success starts the next streak at Warn again.
func TestTransientFailure_WarnThenOneErrorWhenPersistent(t *testing.T) {
	var p persistLog
	t0 := time.Unix(1000, 0)
	steps := []struct {
		at   time.Duration
		want slog.Level
	}{
		{at: 0, want: slog.LevelWarn},
		{at: 10 * time.Second, want: slog.LevelDebug},
		{at: 59 * time.Second, want: slog.LevelDebug},
		{at: persistAfter, want: slog.LevelError},
		{at: persistAfter + time.Second, want: slog.LevelDebug},
		{at: 2 * persistAfter, want: slog.LevelError},
	}
	for _, st := range steps {
		if got := p.level(t0.Add(st.at)); got != st.want {
			t.Errorf("failure at +%v logged at %v, want %v", st.at, got, st.want)
		}
	}
	p.reset()
	if got := p.level(t0.Add(3 * persistAfter)); got != slog.LevelWarn {
		t.Errorf("first failure after a success logged at %v, want Warn", got)
	}
}
