package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

// F-24: parseRouteResponse must reject a response whose invokeID does not
// match the expected value. This is the spoof defense.
//
// Validates: R-CMD-008.
func TestParseRouteResponse_RejectsInvokeIdMismatch(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	resp := make([]byte, 24)
	binary.LittleEndian.PutUint32(resp[0:], routeCookie)
	binary.LittleEndian.PutUint32(resp[4:], 0xCAFEBABE)                 // response invokeID
	binary.LittleEndian.PutUint32(resp[8:], 0x80000000|routeServiceAdd) // valid serviceId

	err := parseRouteResponse(context.Background(), logger, resp, 0xDEADBEEF) // expecting different invokeID
	if err == nil {
		t.Fatalf("expected invokeID mismatch error, got nil")
	}
	if !strings.Contains(err.Error(), "invokeID") {
		t.Errorf("expected error to mention invokeID, got: %v", err)
	}
}

// parseRouteResponse with a matching invokeID but NO error tag must return an error: treating the
// missing tagResponseError as success masked truncated PLC responses (Connect succeeds, every
// later ADS command fails with TargetNotFound).
// Validates: R-CMD-008.
func TestParseRouteResponse_NoErrorTagRejected(t *testing.T) {
	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	resp := make([]byte, 24)
	binary.LittleEndian.PutUint32(resp[0:], routeCookie)
	binary.LittleEndian.PutUint32(resp[4:], 0x12345678)
	binary.LittleEndian.PutUint32(resp[8:], 0x80000000|routeServiceAdd)
	// tagCount=0; no error tag → must surface as error now.

	err := parseRouteResponse(context.Background(), logger, resp, 0x12345678)
	if err == nil {
		t.Errorf("expected error for missing error tag, got nil")
	}
}

// F-24: buildRoutePacket must encode the provided invokeID at offset 4.
//
// Validates: R-CMD-008.
func TestBuildRoutePacket_EncodesInvokeId(t *testing.T) {
	netId := [6]byte{1, 2, 3, 4, 5, 6}
	pkt := buildRoutePacket(netId, "route", "host", "admin", "pwd", 0xABCDEF12)
	if len(pkt) < 24 {
		t.Fatalf("packet too short: %d", len(pkt))
	}
	got := binary.LittleEndian.Uint32(pkt[4:])
	if got != 0xABCDEF12 {
		t.Errorf("invokeID in packet = 0x%08X, want 0xABCDEF12", got)
	}
}

// --- buildRoutePacket ---

// Validates: R-ROUTE-001.
func TestBuildRoutePacket(t *testing.T) {
	netID := [6]byte{192, 168, 1, 100, 1, 1}
	packet := buildRoutePacket(netID, "TestRoute", "192.168.1.100", "Admin", "secret", 0)

	// Verify header
	if len(packet) < 24 {
		t.Fatalf("packet too short: %d bytes", len(packet))
	}

	// Cookie
	cookie := binary.LittleEndian.Uint32(packet[0:])
	if cookie != routeCookie {
		t.Errorf("cookie = 0x%08X, want 0x%08X", cookie, routeCookie)
	}

	// InvokeID
	invokeID := binary.LittleEndian.Uint32(packet[4:])
	if invokeID != 0 {
		t.Errorf("invokeID = %d, want 0", invokeID)
	}

	// ServiceID
	serviceID := binary.LittleEndian.Uint32(packet[8:])
	if serviceID != routeServiceAdd {
		t.Errorf("serviceID = %d, want %d", serviceID, routeServiceAdd)
	}

	// AmsAddr: NetID at offset 12, Port at offset 18
	var parsedNetID [6]byte
	copy(parsedNetID[:], packet[12:18])
	if parsedNetID != netID {
		t.Errorf("NetID = %v, want %v", parsedNetID, netID)
	}

	port := binary.LittleEndian.Uint16(packet[18:])
	if port != 0 {
		t.Errorf("port = %d, want 0", port)
	}

	// Tag count
	tagCount := binary.LittleEndian.Uint32(packet[20:])
	if tagCount != 5 {
		t.Errorf("tagCount = %d, want 5", tagCount)
	}

	// Verify tags are present by scanning for tag IDs
	tagIDs := make(map[uint16]bool)
	offset := 24
	for offset+4 <= len(packet) {
		tid := binary.LittleEndian.Uint16(packet[offset:])
		tlen := binary.LittleEndian.Uint16(packet[offset+2:])
		tagIDs[tid] = true
		offset += 4 + int(tlen)
	}
	expectedTags := []uint16{tagNetID, tagPassword, tagComputerName, tagRouteName, tagUsername}
	for _, expected := range expectedTags {
		if !tagIDs[expected] {
			t.Errorf("missing tag ID %d in packet", expected)
		}
	}
}

// --- parseRouteResponse ---

// Validates: R-ROUTE-001.
func TestParseRouteResponse_Success(t *testing.T) {
	// Build a successful route response:
	// cookie(4) + invokeID(4) + serviceId(4) + AmsAddr(8) + tagCount(4) + error tag
	resp := make([]byte, 24+8) // header + one tag with 4-byte data
	binary.LittleEndian.PutUint32(resp[0:], routeCookie)
	binary.LittleEndian.PutUint32(resp[4:], 0) // invokeID
	binary.LittleEndian.PutUint32(resp[8:], 0x80000000|routeServiceAdd)
	// AmsAddr (8 bytes) at offset 12 - zero is fine
	binary.LittleEndian.PutUint32(resp[20:], 1) // tagCount = 1
	// Error tag: id=1, len=4, data=0 (success)
	binary.LittleEndian.PutUint16(resp[24:], tagResponseError)
	binary.LittleEndian.PutUint16(resp[26:], 4)
	binary.LittleEndian.PutUint32(resp[28:], 0) // success

	err := parseRouteResponse(context.Background(), getDefaultLogger(), resp, 0)
	if err != nil {
		t.Errorf("expected success, got error: %v", err)
	}
}

// Validates: R-ROUTE-001.
func TestParseRouteResponse_ErrorCode(t *testing.T) {
	resp := make([]byte, 32)
	binary.LittleEndian.PutUint32(resp[0:], routeCookie)
	binary.LittleEndian.PutUint32(resp[8:], 0x80000000|routeServiceAdd)
	binary.LittleEndian.PutUint32(resp[20:], 1)
	binary.LittleEndian.PutUint16(resp[24:], tagResponseError)
	binary.LittleEndian.PutUint16(resp[26:], 4)
	binary.LittleEndian.PutUint32(resp[28:], 7) // error code 7

	err := parseRouteResponse(context.Background(), getDefaultLogger(), resp, 0)
	if err == nil {
		t.Error("expected error for non-zero error code")
	}
}

// Validates: R-ROUTE-001.
func TestParseRouteResponse_TooShort(t *testing.T) {
	err := parseRouteResponse(context.Background(), getDefaultLogger(), []byte{1, 2, 3}, 0)
	if err == nil {
		t.Error("expected error for short response")
	}
}

// Validates: R-ROUTE-001.
func TestParseRouteResponse_WrongCookie(t *testing.T) {
	resp := make([]byte, 24)
	binary.LittleEndian.PutUint32(resp[0:], 0xDEADBEEF) // wrong cookie
	binary.LittleEndian.PutUint32(resp[8:], 0x80000000|routeServiceAdd)

	err := parseRouteResponse(context.Background(), getDefaultLogger(), resp, 0)
	if err == nil {
		t.Error("expected error for wrong cookie")
	}
}

// Validates: R-ROUTE-001.
func TestParseRouteResponse_WrongServiceID(t *testing.T) {
	resp := make([]byte, 24)
	binary.LittleEndian.PutUint32(resp[0:], routeCookie)
	binary.LittleEndian.PutUint32(resp[8:], 0x12345678) // wrong serviceId

	err := parseRouteResponse(context.Background(), getDefaultLogger(), resp, 0)
	if err == nil {
		t.Error("expected error for wrong serviceId")
	}
}

// AddRemoteRouteWithLogger must not panic when logger is nil; getDefaultLogger() replaces it.
// Aimed at a local responder on an ephemeral port, never 48899: a bare 127.0.0.1 would send a real
// routeServiceAdd (NetID 0.0.0.0.0.0, cleartext credentials) to the host's own router and burn the
// 6s retransmit budget. Asserting err and count also covers splitHostRouterPort's host:port.
func TestAddRemoteRouteWithLoggerNilLogger(t *testing.T) {
	defer func() {
		if r := recover(); r != nil {
			t.Fatalf("panicked with nil logger: %v", r)
		}
	}()
	router := startRouteResponder(t) // 127.0.0.1, ephemeral UDP port
	err := AddRemoteRouteWithLogger(nil,
		net.JoinHostPort("127.0.0.1", strconv.Itoa(router.port)),
		[6]byte{192, 168, 3, 52, 1, 1}, "go-ads-nil-logger", "127.0.0.1", "Administrator", "1")
	if err != nil {
		t.Fatalf("registration against the local responder failed: %v", err)
	}
	if got := router.registrations(); got != 1 {
		t.Errorf("registration datagrams = %d, want 1", got)
	}
}

// TestAddRoute_RetransmitsOnALostDatagram: one dropped UDP datagram must not fail a registration.
// identify already retransmits three times for that reason; registration shares the plant networks
// and port 48899 with a single Write and Read, and its failure is costlier: Connect aborts.
func TestAddRoute_RetransmitsOnALostDatagram(t *testing.T) {
	router := startRouteResponder(t)
	router.dropFirst.Store(1) // the first attempt is lost

	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	netID := [6]byte{192, 168, 3, 52, 1, 1}
	err := addRemoteRouteFrom(context.Background(), logger, nil, "127.0.0.1", router.port, netID, "go-ads-retransmit",
		"127.0.0.1", "Administrator", "1")
	if err != nil {
		t.Fatalf("AddRoute gave up after one lost datagram: %v", err)
	}
	if got := router.adds.Load(); got < 2 {
		t.Errorf("registration datagrams sent = %d, want at least 2: the first was dropped, so a single-shot send "+
			"cannot have succeeded", got)
	}
}

// TestAddRoute_ReadsTheSourceNetIDUnderItsLock: AddRoute is exported and read sess.source
// unlocked while localHandshake writes it under tx.connMu. The read that matters is in the
// spawned goroutine, which outlives AddRoute on caller cancel; a torn NetID registers a junk
// route. -race is the oracle; the value check stands in.
func TestAddRoute_ReadsTheSourceNetIDUnderItsLock(t *testing.T) {
	router := startRouteResponder(t)

	sess := newDialableTestSession(t, "127.0.0.1", 1, 1)
	sess.routerPort = router.port
	sess.route = &routeManager{name: "go-ads-test", username: "Administrator", password: secret("1")}
	// No callbackIP: that is what makes AddRoute derive the host IP from the NetID,
	// which is the second bare read.
	sess.callbackIP = ""

	first := [6]byte{10, 0, 0, 1, 1, 1}
	second := [6]byte{192, 168, 3, 52, 1, 1}
	sess.setSourceAddr(AMSAddress{NetID: first, Port: 10500})

	// The writer does what localHandshake does: replace the whole address whole. Every byte
	// differs between the two NetIDs, so a torn read shows in the value, not only to the detector.
	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		for i := 0; i < 500; i++ {
			next := first
			if i%2 == 0 {
				next = second
			}
			sess.setSourceAddr(AMSAddress{NetID: next, Port: 10500})
		}
	}()

	for i := 0; i < 40; i++ {
		if err := sess.AddRoute(context.Background(), sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
			t.Fatalf("AddRoute against the stub router: %v", err)
		}
	}
	<-writerDone

	if got := router.adds.Load(); got < 40 {
		t.Errorf("registrations = %d, want at least 40: the test did not exercise the read it is about", got)
	}
	for _, netID := range router.registeredNetIDs() {
		if netID != first && netID != second {
			t.Errorf("a registration carried NetID %v, which is neither of the two written: the read was torn", netID)
		}
	}
}

// TestAddRoute_IgnoresAnUnrelatedDatagram: a datagram that is not our answer must be skipped.
// Noise must come from the responder's own address: the client dials a CONNECTED socket
// (net.DialUDP) and only receives from it, so a second socket's junk never reaches the code.
// Mutation-verified: making the skip branch fail immediately turns it red.
func TestAddRoute_IgnoresAnUnrelatedDatagram(t *testing.T) {
	router := startRouteResponder(t)
	router.noiseFirst.Store(1)

	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	netID := [6]byte{192, 168, 3, 52, 1, 1}
	if err := addRemoteRouteFrom(context.Background(), logger, nil, "127.0.0.1", router.port, netID, "go-ads-noise",
		"127.0.0.1", "Administrator", "1"); err != nil {
		t.Errorf("registration failed because of a datagram that was not its answer: %v", err)
	}
	// One send: the junk must be skipped within the same window, not answered by a
	// retransmit.
	if got := router.adds.Load(); got != 1 {
		t.Errorf("registration datagrams sent = %d, want 1: the junk should be skipped inside the read window, "+
			"not waited out until a retransmit", got)
	}
}

// TestAddRoute_RefusalIsNotRetransmitted: an answer that says no must be reported at once.
// "Not ours" and "ours, refused" must not share the skip-and-keep-reading branch, or a wrong
// password is waited out for the 6s budget and sent three times.
func TestAddRoute_RefusalIsNotRetransmitted(t *testing.T) {
	router := startRouteResponder(t)
	router.reply.Store(int64(0x706)) // whatever the router says no with

	logger := slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil))
	netID := [6]byte{192, 168, 3, 52, 1, 1}
	start := time.Now()
	err := addRemoteRouteFrom(context.Background(), logger, nil, "127.0.0.1", router.port, netID, "go-ads-refused",
		"127.0.0.1", "Administrator", "wrong")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("registration reported success although the router refused it")
	}
	if got := router.adds.Load(); got != 1 {
		t.Errorf("the refusal was retransmitted %d times; the answer was already in hand, and each retransmission puts the "+
			"route password on the wire again", got)
	}
	if elapsed > 2*time.Second {
		t.Errorf("took %v to report a refusal answered immediately; the caller waited out the retransmit budget", elapsed)
	}
}

// A router that answers nothing must be reported as retryable, not read as a
// missing route. Measured at ~8s of silence on a TC3 4024 after the client
// restarted; the old code spent that window registering a route that existed.
func TestAwaitRouterAwake_DeafRouterIsRetryable(t *testing.T) {
	host, port, stop := startFlakyIdentifyResponder(t, 1<<30, false) // never answers
	defer stop()
	defer func(d time.Duration) { routerDeafGrace = d }(routerDeafGrace)
	routerDeafGrace = 2 * time.Second

	sess := &Session{
		lifecycle:  newTestLifecycle(),
		ip:         host,
		routerPort: port,
		logger:     slog.New(slog.DiscardHandler),
	}
	start := time.Now()
	err := sess.awaitRouterAwake(context.Background())
	if !errors.Is(err, ErrRouterUnresponsive) {
		t.Fatalf("got %v, want ErrRouterUnresponsive — a deaf router reads as a missing route again", err)
	}
	if waited := time.Since(start); waited < routerDeafGrace {
		t.Errorf("gave up after %v, before the %v grace", waited, routerDeafGrace)
	}
}

// A session's router port comes from AMSEndpoint.RouterPort, not from the host
// string: the wake-up probe must use it, as discovery and verification do.
func TestAwaitRouterAwake_UsesTheSessionsRouterPortAndBind(t *testing.T) {
	host, port, stop := startFlakyIdentifyResponder(t, 0, false)
	defer stop()
	defer func(d time.Duration) { routerDeafGrace = d }(routerDeafGrace)
	routerDeafGrace = 2 * time.Second

	sess := &Session{
		lifecycle:   newTestLifecycle(),
		ip:          host,
		routerPort:  port,
		localBindIP: net.ParseIP(host),
		logger:      slog.New(slog.DiscardHandler),
	}
	if err := sess.awaitRouterAwake(context.Background()); err != nil {
		t.Fatalf("the router answers on port %d but the probe got %v", port, err)
	}
}

// And it must not wait when the router is answering, which is every other call.
func TestAwaitRouterAwake_ReturnsWhileTheRouterAnswers(t *testing.T) {
	host, port, stop := startFlakyIdentifyResponder(t, 0, false)
	defer stop()
	defer func(d time.Duration) { routerDeafGrace = d }(routerDeafGrace)
	routerDeafGrace = 5 * time.Second

	sess := &Session{
		lifecycle:  newTestLifecycle(),
		ip:         host,
		routerPort: port,
		logger:     slog.New(slog.DiscardHandler),
	}
	start := time.Now()
	if err := sess.awaitRouterAwake(context.Background()); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if waited := time.Since(start); waited > routerAwakePoll {
		t.Errorf("waited %v on a router that was answering", waited)
	}
}

// route_activation_test.go — the route step's activation wait and its redials, which only the
// conn table makes (plan step 2.3).

// TestCurrentLifecycleCtx_FollowsTheConnection: the helper returns the live
// connection's context, and the session's between connections.
func TestCurrentLifecycleCtx_FollowsTheConnection(t *testing.T) {
	sessCtx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sess := &Session{
		lifecycle: &sessionLifecycle{closedCh: make(chan struct{}), parentCtx: context.Background(), ctx: sessCtx, shutdown: cancel},
		logger:    getDefaultLogger(),
	}
	first := newClient(nil, clientConfig{logger: sess.logger, parent: sessCtx})
	sess.client.Store(first)
	if got := sess.currentLifecycleCtx(); got != first.ctx {
		t.Fatal("with a live connection the helper must return its context")
	}
	first.cancel() // the connection is torn down
	if got := sess.currentLifecycleCtx(); got != sessCtx {
		t.Error("between connections the helper must return the session's context, not the dead one")
	}
	second := newClient(nil, clientConfig{logger: sess.logger, parent: sessCtx})
	defer second.cancel()
	sess.client.Store(second)
	if got := sess.currentLifecycleCtx(); got != second.ctx {
		t.Error("after a redial the helper must return the new connection's context")
	}
}

// TestAwaitRouteActive_RestoresClientState: the ondrop handler and the
// handshaking flag must both be put back however the call ends, or a later
// transport fault is either ignored or logged at the wrong level for the rest
// of the session.
func TestAwaitRouteActive_RestoresClientState(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()

	sess, c := newWiredTestSession(t, srv)
	sess.route = &routeManager{name: "go-ads-test", activationTimeout: time.Second}
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{3}
	})

	if _, err := sess.awaitRouteActive(context.Background(), time.Time{}); err != nil {
		t.Fatalf("awaitRouteActive: %v", err)
	}
	if c.handshaking.Load() != 0 {
		t.Error("handshaking count non-zero after return — later real faults would log at Debug")
	}
	restored := c.ondrop.Load() != nil
	if !restored {
		t.Error("ondrop not restored after return — a later drop would not trigger reconnect")
	}
}

// TestRouteActivationBudget covers the derived per-probe timeout, including the
// clamps that keep a shortened total coherent.
func TestRouteActivationBudget(t *testing.T) {
	tests := []struct {
		name       string
		configured time.Duration
		wantTotal  time.Duration
		wantProbe  time.Duration
	}{
		{name: "default", configured: 0, wantTotal: defaultRouteActivationTimeout, wantProbe: 2 * time.Second},
		{name: "short total clamps probe to floor", configured: time.Second, wantTotal: time.Second, wantProbe: minRouteActivationProbe},
		{name: "long total clamps probe to ceiling", configured: time.Minute, wantTotal: time.Minute, wantProbe: maxRouteActivationProbe},
		{name: "mid total divides by four", configured: 4 * time.Second, wantTotal: 4 * time.Second, wantProbe: time.Second},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := &Session{lifecycle: newTestLifecycle(), route: &routeManager{activationTimeout: tt.configured}}
			total, probe := sess.routeActivationBudget()
			if total != tt.wantTotal {
				t.Errorf("total = %v, want %v", total, tt.wantTotal)
			}
			if probe != tt.wantProbe {
				t.Errorf("probe = %v, want %v", probe, tt.wantProbe)
			}
			if probe > total {
				t.Errorf("probe %v exceeds total %v — one attempt would overrun the budget", probe, total)
			}
		})
	}
}

// --- redial storm bound (P1a) ---

// TestRedialBackoff pins the arithmetic. A loop that waits the wrong amount is
// invisible from outside — it just retries at the wrong rate — which is why this
// is a pure function with its own test rather than arithmetic inline in the loop.
func TestRedialBackoff(t *testing.T) {
	tests := []struct {
		name string
		n    int
		want time.Duration
	}{
		{name: "first redial waits the base", n: 0, want: 250 * time.Millisecond},
		{name: "second doubles", n: 1, want: 500 * time.Millisecond},
		{name: "third doubles again", n: 2, want: time.Second},
		{name: "fourth would be 2s, which is also the cap", n: 3, want: 2 * time.Second},
		{name: "beyond the cap stays at the cap", n: 9, want: 2 * time.Second},
		{name: "negative is treated as the first redial", n: -1, want: 250 * time.Millisecond},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := redialBackoff(tc.n); got != tc.want {
				t.Errorf("redialBackoff(%d) = %v, want %v", tc.n, got, tc.want)
			}
		})
	}
}

// activationTestSession builds a session really dialed via dialAndStart, so its Client comes from
// publishWiredClient. newWiredTestSession cannot redial: closeClient waits on its workers.
func activationTestSession(t *testing.T, srv *scriptableServer, budget time.Duration) *Session {
	t.Helper()
	sess := newDialableTestSession(t, srv.host, srv.port, 0)
	sess.route = &routeManager{name: "go-ads-test", activationTimeout: budget}
	if err := sess.dialAndStart(context.Background()); err != nil {
		t.Fatalf("dialAndStart: %v", err)
	}
	t.Cleanup(func() { sess.markClosed() })
	return sess
}

// The conn table gives up on a route step by canceling its ctx and moving on to its own dial.
// A route worker that keeps redialing past that publishes Clients nobody closes.
func TestRouteStep_StopsRedialingWhenCancelled(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 5*time.Second)
	sess.route.markRegistered() // straight to waiting for activation
	srv.dropConnAlways(CommandIDRead)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- (&sessSteps{sess: sess}).route(ctx, false, false, routeResume{}) }()
	time.Sleep(150 * time.Millisecond)
	cancel()
	afterCancel := srv.accepts()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("the route step kept running after its ctx was cancelled")
	}
	if extra := srv.accepts() - afterCancel; extra > 0 {
		t.Errorf("%d TCP connection(s) opened after the route step was cancelled", extra)
	}
}

// One live Client per session: publishing a new one closes the one it replaces, so a stale
// publisher cannot leave a Client and its workers running unreferenced.
func TestPublishWiredClient_ClosesTheClientItReplaces(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, time.Second)
	old := sess.client.Load()

	conn, err := sess.dialTCP()
	if err != nil {
		t.Fatalf("dialTCP: %v", err)
	}
	c := sess.publishWiredClient(conn)
	defer func() { _ = c.Close() }()

	if old.ctx.Err() == nil {
		t.Error("the replaced Client is still running")
	}
}

// The conn table owns every dial (plan step 2.3): a route step whose transport dies asks the
// table for a fresh connection instead of dialing one itself.
func TestRouteStep_NeverDials(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	sess.route.markRegistered() // straight to waiting for activation
	srv.dropConnAlways(CommandIDRead)
	// The dial returns at the handshake; the server may count that accept a moment later.
	waitUntil(t, time.Second, "the setup accept", func() bool { return srv.accepts() >= 1 })
	before := srv.accepts()

	err := (&sessSteps{sess: sess}).route(context.Background(), false, false, routeResume{})
	r, ok := asRouteRedial(err)
	if !ok {
		t.Fatalf("route step returned %v, want a request for a fresh connection", err)
	}
	if r.Phase != routePhaseActivate {
		t.Errorf("phase = %d, want activation", r.Phase)
	}
	if extra := srv.accepts() - before; extra > 0 {
		t.Errorf("the route step opened %d TCP connection(s) itself", extra)
	}
}

// After the table's redial the step resumes its activation window on the new connection and
// returns the winning probe's version, so Connect need not read it again.
func TestRouteStep_ResumesActivationOnTheNewConnection(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	sess.route.markRegistered()
	srv.onRead(GroupSymbolVersion, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	if err := sess.redialForRoute(context.Background(), 2); err != nil {
		t.Fatalf("redialForRoute: %v", err)
	}
	resume := routeResume{Phase: routePhaseActivate, Deadline: time.Now().Add(3 * time.Second)}
	if err := (&sessSteps{sess: sess}).route(context.Background(), false, false, resume); err != nil {
		t.Fatalf("resumed route step: %v", err)
	}
}

// A window whose deadline has passed reports the failure instead of asking for another redial.
func TestAwaitRouteActive_PastTheDeadlineAsksForNoRedial(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess := activationTestSession(t, srv, 3*time.Second)
	srv.dropConnAlways(CommandIDRead)

	_, err := sess.awaitRouteActive(context.Background(), time.Now().Add(-time.Second))
	if err == nil {
		t.Fatal("awaitRouteActive succeeded on a transport that drops every probe")
	}
	if _, redial := asRouteRedial(err); redial {
		t.Errorf("asked for a redial after its window closed: %v", err)
	}
}

// router_port_test.go — AMSEndpoint.RouterPort: behind NAT the forwarded UDP port is independent
// of the TCP one, so UDP calls (route registration, identify) must use it, not the constant.

// TestNewSession_RouterPortDefaultsToProtocolPort: leaving it unset keeps the
// TwinCAT default, so nothing changes for a directly-reachable PLC.
func TestNewSession_RouterPortDefaultsToProtocolPort(t *testing.T) {
	sess, err := NewSession(context.Background(), AMSEndpoint{
		IP:  "127.0.0.1",
		AMS: AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851},
	}, WithTargetCheck(TargetCheckOff))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })
	if got := sess.effectiveRouterPort(); got != routePort {
		t.Errorf("router port = %d, want the protocol default %d", got, routePort)
	}
	if sess.port != 48898 {
		t.Errorf("TCP port = %d, want the protocol default 48898", sess.port)
	}
}

// TestNewSession_RouterPortIndependentOfTCPPort is the NAT shape: two unrelated
// forwarded numbers, neither derived from the other.
func TestNewSession_RouterPortIndependentOfTCPPort(t *testing.T) {
	sess, err := NewSession(context.Background(), AMSEndpoint{
		IP:         "127.0.0.1",
		Port:       5534, // external TCP -> 48898 on the PLC
		RouterPort: 6499, // external UDP -> 48899 on the PLC
		AMS:        AMSAddress{NetID: [6]byte{5, 1, 2, 3, 1, 1}, Port: 851},
	}, WithTargetCheck(TargetCheckOff))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	t.Cleanup(func() { sess.Close() })
	if sess.port != 5534 {
		t.Errorf("TCP port = %d, want 5534", sess.port)
	}
	if got := sess.effectiveRouterPort(); got != 6499 {
		t.Errorf("router port = %d, want 6499", got)
	}
}

// TestSplitHostRouterPort: the standalone IdentifyRemote / AddRemoteRoute helpers take no port
// argument, so a NAT-forwarded router is reachable only via the host string. An unusable port
// must be an error: folded into the hostname it surfaced as "no such host", and a mistyped port
// fell back to 48899, which may answer for another device.
func TestSplitHostRouterPort(t *testing.T) {
	tests := []struct {
		name     string
		in       string
		wantHost string
		wantPort int
		wantErr  bool
	}{
		{name: "bare ip", in: "192.168.3.70", wantHost: "192.168.3.70", wantPort: routePort},
		{name: "bare hostname", in: "plc.local", wantHost: "plc.local", wantPort: routePort},
		{name: "ip with port", in: "192.168.3.70:6499", wantHost: "192.168.3.70", wantPort: 6499},
		{name: "hostname with port", in: "plc.local:6499", wantHost: "plc.local", wantPort: 6499},
		// Parsed, not supported: both callers dial udp4 and reject a non-IPv4
		// address later with a message that says so. This pins the parse only.
		{name: "bracketed ipv6 with port parses", in: "[fd00::1]:6499", wantHost: "fd00::1", wantPort: 6499},
		{name: "bare ipv6 is not a host:port", in: "fd00::1", wantHost: "fd00::1", wantPort: routePort},
		{name: "port zero", in: "192.168.3.70:0", wantErr: true},
		{name: "port out of range", in: "192.168.3.70:99999", wantErr: true},
		{name: "port not a number", in: "192.168.3.70:notaport", wantErr: true},
		{name: "empty port", in: "192.168.3.70:", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			host, port, err := splitHostRouterPort(tt.in)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("splitHostRouterPort(%q) = (%q, %d, nil), want an error naming the bad port",
						tt.in, host, port)
				}
				if !strings.Contains(err.Error(), tt.in) {
					t.Errorf("error %q does not name the input %q", err, tt.in)
				}
				return
			}
			if err != nil {
				t.Fatalf("splitHostRouterPort(%q): %v", tt.in, err)
			}
			if host != tt.wantHost || port != tt.wantPort {
				t.Errorf("splitHostRouterPort(%q) = (%q, %d), want (%q, %d)",
					tt.in, host, port, tt.wantHost, tt.wantPort)
			}
		})
	}
}

// TestSessionUsesRouterPortForIdentify proves the plumbing end to end for the
// UDP half: a responder on an arbitrary port is found only if the session
// actually probes RouterPort rather than the constant.
func TestSessionUsesRouterPortForIdentify(t *testing.T) {
	// Re-bind until the stub owns a non-default port: on the default the test passes even if
	// RouterPort is ignored; skipping would silently turn this end-to-end proof into a no-op.
	var pc *net.UDPConn
	var addr *net.UDPAddr
	for attempt := 0; ; attempt++ {
		if attempt == 10 {
			t.Fatal("could not bind a UDP port other than the protocol default after 10 tries")
		}
		conn, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		if err != nil {
			t.Fatalf("listen udp: %v", err)
		}
		local, ok := conn.LocalAddr().(*net.UDPAddr)
		if !ok {
			_ = conn.Close()
			t.Fatalf("unexpected addr type: %T", conn.LocalAddr())
		}
		if local.Port != routePort {
			pc, addr = conn, local
			break
		}
		_ = conn.Close()
	}

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		buf := make([]byte, 2048)
		for {
			select {
			case <-done:
				return
			default:
			}
			_ = pc.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
			_, from, err := pc.ReadFromUDP(buf)
			if err != nil {
				continue
			}
			invokeID := binary.LittleEndian.Uint32(buf[4:8])
			resp := buildIdentifyResponse(invokeID, [6]byte{5, 9, 8, 7, 1, 1}, 10000, [][2]any{
				{int(tagComputerName), append([]byte("NAT-PLC"), 0)},
				{int(tagSystemVersion), []byte{3, 1, 0xB8, 0x0F}},
			})
			_, _ = pc.WriteToUDP(resp, from)
		}
	}()
	defer func() { close(done); _ = pc.Close(); wg.Wait() }()

	// No target AMS at all, so NewSession must discover it — over RouterPort.
	sess, err := NewSession(context.Background(), AMSEndpoint{
		IP:         addr.IP.String(),
		Port:       5534, // nothing listens here; discovery is UDP-only
		RouterPort: addr.Port,
	})
	if err != nil {
		t.Fatalf("NewSession with discovery over a forwarded router port: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	if got := sess.target.NetIDString(); got != "5.9.8.7.1.1" {
		t.Errorf("discovered NetID = %s, want 5.9.8.7.1.1", got)
	}
	if sess.target.Port != 851 {
		t.Errorf("discovered runtime port = %d, want 851 for the reported TwinCAT 3", sess.target.Port)
	}
}

// newTargetCheckSession builds the minimum Session applyTargetCheck touches,
// with a capturing logger.
func newTargetCheckSession(t *testing.T, netID string, check TargetCheck) (*Session, *testLogHandler) {
	t.Helper()
	target, err := NewAMSAddress(netID, 851)
	if err != nil {
		t.Fatalf("target %q: %v", netID, err)
	}
	logs := &testLogHandler{}
	return &Session{
		lifecycle:   newTestLifecycle(),
		ip:          "192.168.3.118",
		target:      target,
		targetCheck: check,
		logger:      slog.New(logs),
	}, logs
}

func identityOf(t *testing.T, netID string) RemoteIdentity {
	t.Helper()
	ams, err := NewAMSAddress(netID, 10000)
	if err != nil {
		t.Fatalf("identity %q: %v", netID, err)
	}
	return RemoteIdentity{AMS: ams, HostName: "CX-4285CB", Major: 3, Minor: 1, Build: 4024}
}

// TestApplyTargetCheck_Match: the device agrees, so nothing is reported to the
// operator beyond Debug.
func TestApplyTargetCheck_Match(t *testing.T) {
	sess, logs := newTargetCheckSession(t, "5.66.133.203.1.1", TargetCheckWarn)
	if err := sess.applyTargetCheck(context.Background(), identityOf(t, "5.66.133.203.1.1")); err != nil {
		t.Fatalf("applyTargetCheck on a matching NetID: %v", err)
	}
	if rec := logs.findByMessage("differs from"); rec != nil {
		t.Errorf("unexpected mismatch log on a match: %q", rec.Message)
	}
	if rec := logs.findByMessage("confirmed by device"); rec == nil {
		t.Error("no confirmation logged")
	} else if rec.Level != slog.LevelDebug {
		t.Errorf("confirmation logged at %v, want Debug (a match is not news)", rec.Level)
	}
}

// TestApplyTargetCheck_MismatchWarns: the default must not refuse, because the
// same signature is produced by a legitimate routed setup.
func TestApplyTargetCheck_MismatchWarns(t *testing.T) {
	sess, logs := newTargetCheckSession(t, "5.1.2.3.1.1", TargetCheckWarn)
	if err := sess.applyTargetCheck(context.Background(), identityOf(t, "5.66.133.203.1.1")); err != nil {
		t.Fatalf("TargetCheckWarn returned an error: %v", err)
	}
	rec := logs.findByMessage("differs from")
	if rec == nil {
		t.Fatal("mismatch not logged")
	}
	if rec.Level != slog.LevelWarn {
		t.Errorf("mismatch logged at %v, want Warn", rec.Level)
	}
	// Downstream log-based health checks fail on WARN lines containing these
	// substrings, and a warning that trips them would be worse than useless.
	for _, banned := range []string{"failed to", "unable to", "connection lost"} {
		if strings.Contains(rec.Message, banned) {
			t.Errorf("warn message contains %q, which trips downstream log checks: %q", banned, rec.Message)
		}
	}
}

// TestApplyTargetCheck_MismatchErrors: strict mode refuses, and the error has to
// carry both NetIDs and the responder's identity — the whole point is that the
// reader can tell which end is wrong without further digging.
func TestApplyTargetCheck_MismatchErrors(t *testing.T) {
	sess, _ := newTargetCheckSession(t, "5.1.2.3.1.1", TargetCheckError)
	err := sess.applyTargetCheck(context.Background(), identityOf(t, "5.66.133.203.1.1"))
	if err == nil {
		t.Fatal("TargetCheckError accepted a mismatch")
	}
	for _, want := range []string{"5.1.2.3.1.1", "5.66.133.203.1.1", "192.168.3.118", "CX-4285CB", "3.1.4024"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error missing %q: %v", want, err)
		}
	}
}

// TestApplyTargetCheck_ErrorModeAcceptsMatch guards against strict mode being
// so strict it rejects a correct address.
func TestApplyTargetCheck_ErrorModeAcceptsMatch(t *testing.T) {
	sess, _ := newTargetCheckSession(t, "5.66.133.203.1.1", TargetCheckError)
	if err := sess.applyTargetCheck(context.Background(), identityOf(t, "5.66.133.203.1.1")); err != nil {
		t.Errorf("TargetCheckError rejected a matching NetID: %v", err)
	}
}

// TestWithTargetCheck: the option overrides the default, and the zero value is
// ignored so it cannot silently disable the check.
func TestWithTargetCheck(t *testing.T) {
	tests := []struct {
		name string
		set  TargetCheck
		want TargetCheck
	}{
		{name: "error mode", set: TargetCheckError, want: TargetCheckError},
		{name: "off", set: TargetCheckOff, want: TargetCheckOff},
		{name: "zero value keeps the default", set: 0, want: TargetCheckWarn},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			sess := &Session{lifecycle: newTestLifecycle(), targetCheck: TargetCheckWarn}
			WithTargetCheck(tt.set)(sess)
			if sess.targetCheck != tt.want {
				t.Errorf("targetCheck = %d, want %d", sess.targetCheck, tt.want)
			}
		})
	}
}

// TestNewSession_LocalModeSkipsDiscovery: local mode targets the in-process runtime and Connect
// overwrites NetID and IP with loopback, so probing the caller-supplied address at construction
// is pointless and its failure must not sink the session. The address is unroutable, so a probe
// would time out.
func TestNewSession_LocalModeSkipsDiscovery(t *testing.T) {
	start := time.Now()
	sess, err := NewSession(context.Background(),
		AMSEndpoint{IP: "192.0.2.1"}, // RFC 5737 TEST-NET-1: guaranteed unroutable
		WithLocalMode())
	if err != nil {
		t.Fatalf("NewSession in local mode with no target AMS: %v", err)
	}
	t.Cleanup(func() { sess.Close() })

	// identifyTimeout is 3s; anything near it means a probe was attempted.
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("NewSession took %v — local mode probed the network", elapsed)
	}
	if sess.target.NetID != [6]byte{} {
		t.Errorf("target NetID = %s, want zero (Connect assigns the loopback NetID)", sess.target.NetIDString())
	}
}

// F-25: secret type must redact via fmt.Sprintf "%v", "%+v", "%s" — all paths
// that call String().
//
// Validates: R-LOCK-004.
func TestSecret_StringRedacted(t *testing.T) {
	s := secret("supersecret123")

	if got := s.String(); got != "[REDACTED]" {
		t.Errorf("s.String() = %q, want \"[REDACTED]\"", got)
	}
	if got := fmt.Sprintf("%v", s); got != "[REDACTED]" {
		t.Errorf("fmt.Sprintf(%%v) = %q, want \"[REDACTED]\"", got)
	}
	// %s on a Stringer routes through String(), which %v above already exercises; no separate %s
	// assertion (avoids staticcheck S1025 noise).

	// Cast to string still gives raw value (intentional — for use at boundary).
	if got := string(s); got != "supersecret123" {
		t.Errorf("string(s) = %q, want raw value", got)
	}
}

// F-25: slog.LogValue must return [REDACTED], not the raw value.
//
// Validates: R-LOCK-004.
func TestSecret_LogValueRedacted(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))

	s := secret("supersecret123")
	logger.Info("test", "password", s)

	out := buf.String()
	if strings.Contains(out, "supersecret123") {
		t.Errorf("log output leaked raw secret: %s", out)
	}
	if !strings.Contains(out, "[REDACTED]") {
		t.Errorf("log output missing [REDACTED]: %s", out)
	}
}
