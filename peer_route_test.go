package ads

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// A peer-route device (TC3.1.4026 RTOS) answers over its own connection to us on 48898, so a
// client-only library times out; TC2 2.10 and TC3.1.4024/CE answer inline.

// Registration cannot request otherwise: AddRemoteRoute sends the same five tags we do, and the
// Linux AdsLib never listens. Accepting inbound is a capability, not a workaround.

// TestPeerRoute_ResponsesOnInboundConnection: with the peer listener enabled, a
// device that answers only on its own connection must work normally.
func TestPeerRoute_ResponsesOnInboundConnection(t *testing.T) {
	isolatePeerRouteCache(t)
	srv := startScriptableServer(t)
	defer srv.stop()

	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{42}
	})

	// Pick the port the "PLC" will dial back on, and point the stub at it.
	port := freeLocalPort(t)
	srv.answerViaPeerConnection(localAddr(port))

	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(2*time.Second),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithAmsPeerListen(port),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect against a device that answers on its own connection: %v", err)
	}

	// And a plain request must work, not just the connect-time probe.
	v, err := sess.client.Load().GetSymbolVersion(context.Background())
	if err != nil {
		t.Fatalf("GetSymbolVersion over the peer connection: %v", err)
	}
	if v != 42 {
		t.Errorf("symbol version = %d, want 42", v)
	}
}

// TestPeerRoute_DisabledStillFailsClearly: when the fallback cannot rescue the
// session — here because the device answers on a port that is not the one the
// fallback binds — Connect must fail with a diagnosis rather than a bare timeout,
// and must not leave a session reporting healthy.
func TestPeerRoute_DisabledStillFailsClearly(t *testing.T) {
	isolatePeerRouteCache(t)
	srv := startScriptableServer(t)
	defer srv.stop()

	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{7}
	})
	port := freeLocalPort(t)
	srv.answerViaPeerConnection(localAddr(port)) // nothing listens there

	// Its own port, not the protocol default: this test used to bind
	// 0.0.0.0:48898 — the host's real AMS port — as a side effect.
	fallbackPort := freeLocalPort(t)
	logs := &testLogHandler{}
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(300*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithLogger(slog.New(logs)),
		WithAmsPeerListen(fallbackPort),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	err = sess.Connect(context.Background())
	if err == nil {
		t.Fatal("Connect reported success although no response can reach us")
	}
	if sess.lifecycle.state.load() == SessionStateConnected {
		t.Error("session left in Connected after a failed connect")
	}
	// The fallback must have RUN and failed, not been skipped: "Connect failed" alone passes with
	// tryPeerFallback gutted. Evidence is the bind log line, since a failed Connect releases peerLn.
	if rec := logs.findByMessage("listening for inbound PLC connections"); rec == nil {
		t.Error("no listener was ever bound: the fallback did not run, so this test would pass with it deleted")
	}
	if !strings.Contains(err.Error(), "answered neither GetSymbolVersion nor ReadState") {
		t.Errorf("error %q does not report what was tried", err)
	}
}

// TestPeerRoute_CloseDoesNotHangWithAdoptedConnection: an adopted inbound connection's reader
// blocks in Read on a socket nothing else touches; teardown waits on the Client's waitGroup, so
// those sockets must be closed first or the wait never returns.
func TestPeerRoute_CloseDoesNotHangWithAdoptedConnection(t *testing.T) {
	isolatePeerRouteCache(t)
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{5}
	})

	port := freeLocalPort(t)
	srv.answerViaPeerConnection(localAddr(port))

	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(2*time.Second),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithAmsPeerListen(port),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	if err := sess.Connect(context.Background()); err != nil {
		t.Fatalf("Connect: %v", err)
	}

	done := make(chan struct{})
	go func() { _ = sess.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("Close hung with an adopted inbound connection open")
	}
}

// isolatePeerRouteCache clears the process-wide peerRouteHosts and restores it later: a stale
// entry on a recycled loopback port makes Connect pre-bind :48898 and starve tests.
func isolatePeerRouteCache(t *testing.T) {
	t.Helper()
	inherited := map[string]struct{}{}
	peerRouteHosts.Range(func(k any, _ any) bool {
		if key, ok := k.(string); ok {
			inherited[key] = struct{}{}
			peerRouteHosts.Delete(key)
		}
		return true
	})
	t.Cleanup(func() {
		peerRouteHosts.Range(func(k any, _ any) bool {
			if key, ok := k.(string); ok {
				peerRouteHosts.Delete(key)
			}
			return true
		})
		for key := range inherited {
			rememberPeerRouteHost(key)
		}
	})
}

// TestPeerRoute_HealthyDeviceDropsTheRememberedHost: a session answered on its OWN connection
// must drop the remembered peer-route fact even without WithRoute (forgetPeerRouteHost was only
// reachable from route registration), else later sessions pre-bind wildcard :48898. Asserts the
// entry and the port the NEXT session seizes, since the port is the harm.
func TestPeerRoute_HealthyDeviceDropsTheRememberedHost(t *testing.T) {
	isolatePeerRouteCache(t)
	srv := startScriptableServer(t)
	defer srv.stop()

	// A healthy device: it answers on the connection we opened, and never dials us.
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{5}
	})

	// Seed the fact as a genuine peer-route device would; deliberately no WithRoute, the path that
	// had no invalidation.
	key := net.JoinHostPort(srv.host, strconv.Itoa(srv.port))
	rememberPeerRouteHost(key)

	// No WithAmsPeerListen: it binds unconditionally and would hide the implicit wildcard pre-bind
	// under test.
	if perr := protocolPortIsBindable(t); perr != nil {
		t.Skipf("port %d unavailable on this host (%v); the pre-bind cannot be observed", amsPeerListenPort, perr)
	}
	connect := func(t *testing.T) (*Session, *testLogHandler) {
		t.Helper()
		logs := &testLogHandler{}
		sess, err := NewSession(context.Background(),
			AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
			WithRequestTimeout(500*time.Millisecond),
			WithTargetCheck(TargetCheckOff),
			WithAutoReconnect(false),
			WithLogger(slog.New(logs)),
		)
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		t.Cleanup(func() { sess.Close() })
		if err := sess.Connect(context.Background()); err != nil {
			skipIfPortTaken(t, err)
			t.Fatalf("Connect against a healthy device: %v", err)
		}
		return sess, logs
	}

	first, firstLogs := connect(t)
	// The seeded entry must actually have cost this session a bound port, or the
	// assertion below would hold with the whole mechanism deleted.
	if firstLogs.findByMessage("device is known to answer on its own connection") == nil {
		t.Fatal("the seeded entry was never acted on, so this test proves nothing about invalidating it")
	}
	if isKnownPeerRouteHost(key) {
		t.Error("the device answered on our own connection, yet it is still remembered as needing an inbound listener: every later session in this process now pre-binds the AMS port for nothing")
	}
	// Hand the port back before the second session, so a pre-bind there is visible
	// as a bind rather than as a collision with this one.
	_ = first.Close()

	second, _ := connect(t)
	second.peerMu.Lock()
	ln := second.peerLn
	second.peerMu.Unlock()
	if ln != nil {
		t.Errorf("the next session still bound the inbound AMS port (%v) against a healthy device", ln.Addr())
	}
}

// protocolPortIsBindable reports whether the fallback could bind the AMS port; wildcard like
// startPeerListener, since on macOS a 127.0.0.1 bind succeeds even while :48898 wildcard is held.
func protocolPortIsBindable(t *testing.T) error {
	t.Helper()
	probe, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp4", net.JoinHostPort("", strconv.Itoa(amsPeerListenPort)))
	if err != nil {
		return err
	}
	return probe.Close()
}

// skipIfPortTaken skips on a lost race for :48898 (machine-wide; can be taken after the probe).
// The tests that bind it for real (AutomaticFallback, FallbackCanBeDisabled) must stay serial.
func skipIfPortTaken(t *testing.T, err error) {
	t.Helper()
	if err != nil && strings.Contains(err.Error(), "address already in use") {
		t.Skipf("port %d is held by something else (likely a concurrent integration run against a peer-route device): %v",
			amsPeerListenPort, err)
	}
}

// TestPeerRoute_AutomaticFallback: with no option set, a Connect that proves total silence must
// bind the AMS port, find the device answering there, and carry on, announcing it. This is the
// production path: the benthos plugin only calls Connect.
func TestPeerRoute_AutomaticFallback(t *testing.T) {
	isolatePeerRouteCache(t)
	// The fallback binds the protocol port, so the stub has to answer there.
	if err := protocolPortIsBindable(t); err != nil {
		t.Skipf("port %d unavailable on this host (%v); the fallback cannot be exercised", amsPeerListenPort, err)
	}

	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	srv.answerViaPeerConnection(localAddr(amsPeerListenPort))

	logs := &testLogHandler{}
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
		WithRequestTimeout(500*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithLogger(slog.New(logs)),
		// deliberately no WithAmsPeerListen
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err != nil {
		skipIfPortTaken(t, err)
		t.Fatalf("Connect did not fall back to listening: %v", err)
	}
	if rec := logs.findByMessage("answers on a connection it opens to us"); rec == nil {
		if logs.findByMessage("address already in use") != nil {
			t.Skip("the protocol port was taken mid-test by something else in this binary")
		}
		t.Error("no log line telling the operator the fallback was used")
	} else if rec.Level < slog.LevelWarn {
		t.Errorf("fallback logged at %v; it should be at least Warn so it is not missed", rec.Level)
	}
	// Learning this costs a probe timeout plus route-activation budget, so a device answering on its
	// own connection must stay remembered; invalidating on every Connect re-learns per session.
	if !isKnownPeerRouteHost(net.JoinHostPort(srv.host, strconv.Itoa(srv.port))) {
		t.Error("the rescued device was not remembered, so every later session in this process pays the discovery cost again")
	}
}

// TestPeerRoute_FallbackCanBeDisabled: hosts with a TwinCAT router own the AMS port, so binding
// must be refusable, and refusing must be the ONLY difference. Two arms: a gutted tryPeerFallback
// also passes "Connect failed" or "nothing bound", so require rescue without the option and
// refusal with it.
func TestPeerRoute_FallbackCanBeDisabled(t *testing.T) {
	isolatePeerRouteCache(t)
	// The default arm binds the protocol port, so skip if this host cannot.
	if perr := protocolPortIsBindable(t); perr != nil {
		t.Skipf("port %d unavailable on this host (%v); the contrast cannot be exercised", amsPeerListenPort, perr)
	}

	newSilentDevice := func(t *testing.T) *scriptableServer {
		t.Helper()
		srv := startScriptableServer(t)
		t.Cleanup(srv.stop)
		srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
			return ReturnCodeNoErrors, []byte{9}
		})
		// Answers only on a connection it opens to us, on the protocol port.
		srv.answerViaPeerConnection(localAddr(amsPeerListenPort))
		return srv
	}
	connect := func(t *testing.T, srv *scriptableServer, extra ...SessionOption) (*Session, error) {
		t.Helper()
		opts := append([]SessionOption{
			WithRequestTimeout(500 * time.Millisecond),
			WithTargetCheck(TargetCheckOff),
			WithAutoReconnect(false),
		}, extra...)
		sess, err := NewSession(context.Background(),
			AMSEndpoint{IP: srv.host, Port: srv.port, AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851}},
			opts...)
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		t.Cleanup(func() { sess.Close() })
		return sess, sess.Connect(context.Background())
	}

	// Arm A — default: the fallback rescues this device.
	rescued, err := connect(t, newSilentDevice(t))
	if err != nil {
		skipIfPortTaken(t, err)
		t.Fatalf("default Connect did not rescue a peer-route device: %v", err)
	}
	rescued.peerMu.Lock()
	rescuedLn := rescued.peerLn
	rescued.peerMu.Unlock()
	if rescuedLn == nil {
		t.Error("rescued without binding a listener — then the rescue came from somewhere else and this test proves nothing")
	}

	// Release :48898 before arm B, else arm A's accept loop swallows B's dial-back and B sees
	// silence whatever the option does. Close is idempotent, so t.Cleanup still fires.
	_ = rescued.Close()

	// Arm B — opted out: the same device must be refused, and nothing bound.
	refused, err := connect(t, newSilentDevice(t), WithoutAmsPeerFallback())
	if err == nil {
		t.Fatal("Connect succeeded with the fallback disabled")
	}
	if !strings.Contains(err.Error(), "WithoutAmsPeerFallback") {
		t.Errorf("error does not say the fallback was disabled: %v", err)
	}
	refused.peerMu.Lock()
	refusedLn := refused.peerLn
	refused.peerMu.Unlock()
	if refusedLn != nil {
		t.Error("a listener was bound although the fallback is disabled")
	}
}

// TestPeerRoute_AdoptionAfterTeardownIsRefused: after teardown dropped the adopted connections
// the Client must refuse further ones; the device re-dials after every drop. An adoption between
// closePeerConns() and the WaitGroup wait leaks the conn and its fd, blocks that wait in
// io.ReadFull, and races WaitGroup.Add against Wait (panic).
func TestPeerRoute_AdoptionAfterTeardownIsRefused(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	// Teardown has begun: the adopted connections were dropped and the caller is
	// about to wait for the readers.
	c.closePeerConns()

	inbound, err := (&net.Dialer{}).DialContext(context.Background(), "tcp", localAddr(srv.port))
	if err != nil {
		t.Fatalf("dial inbound: %v", err)
	}
	defer func() { _ = inbound.Close() }()

	c.AcceptPeerConn(inbound)

	c.peerMu.Lock()
	adopted := len(c.peerConns)
	c.peerMu.Unlock()
	if adopted != 0 {
		t.Errorf("peerConns holds %d connection(s) after closePeerConns: appended to a slice nobody will close again", adopted)
	}

	// The refusal has to close the socket, or it leaks: our end stays readable
	// forever instead of seeing the peer hang up.
	_ = inbound.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 1)
	_, rerr := inbound.Read(buf)
	if rerr == nil {
		t.Fatal("read succeeded on a connection that should have been refused and closed")
	}
	var ne net.Error
	if errors.As(rerr, &ne) && ne.Timeout() {
		t.Error("the refused connection was left open (read timed out instead of seeing EOF): " +
			"its reader is still blocked in io.ReadFull, which is what hangs tearDownAndReset's wait")
	}
}

// TestPeerRoute_AdoptedConnectionIsClosedWhenItsReaderExits: the reader owns the socket it was
// handed. readFrames returns without touching conn and peerConns was never pruned, so every
// dial-back leaked an fd and a slice entry for the Client's life.
func TestPeerRoute_AdoptedConnectionIsClosedWhenItsReaderExits(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })

	ours, theirs := net.Pipe()
	c.AcceptPeerConn(theirs)
	c.peerMu.Lock()
	adopted := len(c.peerConns)
	c.peerMu.Unlock()
	if adopted != 1 {
		t.Fatalf("peerConns = %d after a live adoption, want 1", adopted)
	}

	// End the reader the way a PLC hanging up does.
	_ = ours.Close()

	deadline := time.Now().Add(3 * time.Second)
	for {
		c.peerMu.Lock()
		n := len(c.peerConns)
		c.peerMu.Unlock()
		if n == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("peerConns still holds %d entry after its reader exited: entries are never pruned, so they accumulate for the life of the Client", n)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestPeerListener_RetryAfterAFailedBind: a bind failure must not be latched. A sync.Once with
// the error in a closure local made later calls return nil with nothing listening, so a Connect
// retry announced a listener it never bound and probed that port, hiding the real cause.
func TestPeerListener_RetryAfterAFailedBind(t *testing.T) {
	port := freeLocalPort(t)
	// Bind the same address the listener will: on macOS occupying 127.0.0.1:port
	// does not conflict with a wildcard bind, so the block has to be wildcard too.
	blocker, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp4", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		t.Fatalf("occupy the port: %v", err)
	}

	sess := &Session{
		logger:    getDefaultLogger(),
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
	}
	sess.peerListenPort = port
	t.Cleanup(func() { sess.stopPeerListener() })

	if err := sess.startPeerListener(); err == nil {
		t.Fatal("bind succeeded although the port was occupied")
	}

	// The port frees up — as it does when the local TwinCAT router is stopped, or
	// simply between two Connect attempts.
	_ = blocker.Close()

	if err := sess.startPeerListener(); err != nil {
		t.Fatalf("second attempt refused after the port was freed: %v", err)
	}
	sess.peerMu.Lock()
	ln := sess.peerLn
	sess.peerMu.Unlock()
	if ln == nil {
		t.Error("startPeerListener reported success with no listener: the failed bind was latched, so every later caller " +
			"is told it is listening when nothing is")
	}
}

// TestConnect_ReleasesPeerListenerOnFailure: a failed Connect must not leave the inbound AMS
// listener bound (callers discard the session instead of Close, so each retry leaked the port and
// accept loop). The release must be non-latching so the retry (FSM rolls back to Disconnected)
// can bind again; hence the second arm.
func TestConnect_ReleasesPeerListenerOnFailure(t *testing.T) {
	isolatePeerRouteCache(t)
	port := freeLocalPort(t)
	ep := testEndpoint()
	// Nothing serves TCP port 1 on loopback, so the dial fails immediately: this
	// test must never depend on a timeout.
	ep.Port = 1

	sess, err := NewSession(context.Background(), ep,
		WithRequestTimeout(500*time.Millisecond),
		WithTargetCheck(TargetCheckOff),
		WithAutoReconnect(false),
		WithAmsPeerListen(port),
	)
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if err := sess.Connect(context.Background()); err == nil {
		t.Fatal("Connect succeeded against a closed port")
	}

	sess.peerMu.Lock()
	ln, stopped := sess.peerLn, sess.peerStopped
	sess.peerMu.Unlock()
	if ln != nil {
		t.Error("the inbound listener is still bound after a failed Connect: the port and its accept loop leak per attempt")
	}
	// The port must be free and the accept loop gone, independent of the field; bind wildcard as
	// startPeerListener does, since on macOS a 127.0.0.1 bind does not conflict with a wildcard one.
	rebind, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp4", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		t.Fatalf("port %d is still bound after a failed Connect: %v", port, err)
	}
	_ = rebind.Close()

	// Second arm: released, not latched. A retry has to be able to bind.
	if stopped {
		t.Fatal("peerStopped was latched by a failed Connect: every retry will be refused with " +
			"\"session is shutting down\" instead of binding")
	}
	if err := sess.startPeerListener(); err != nil {
		t.Fatalf("a retry cannot bind the inbound port after a failed Connect: %v", err)
	}
}

// TestPeerListener_StopDoesNotHangWhenRacingStart: Close must not deadlock against a Connect
// bringing the listener up. peerLn is written in the Once and read by Close with no
// happens-before; reading nil skipped the close and blocked in peerWG.Wait(), as Accept only
// exits on a connection. -race pins it.
func TestPeerListener_StopDoesNotHangWhenRacingStart(t *testing.T) {
	for i := 0; i < 20; i++ {
		sess := &Session{
			logger:    getDefaultLogger(),
			lifecycle: &sessionLifecycle{closedCh: make(chan struct{})},
		}
		sess.peerListenPort = freeLocalPort(t)

		var wg sync.WaitGroup
		wg.Add(2)
		go func() { defer wg.Done(); _ = sess.startPeerListener() }()
		go func() { defer wg.Done(); sess.stopPeerListener() }()

		done := make(chan struct{})
		go func() { wg.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatalf("iteration %d: stopPeerListener hung — it read peerLn as nil, skipped the close, and waited on an accept loop nothing will wake", i)
		}
		sess.stopPeerListener() // idempotent, and cleans up if start won the race
	}
}
