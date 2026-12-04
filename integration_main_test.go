//go:build integration

package ads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestMain refuses to touch a PLC when this host sends from another address than
// the one its routes are for: a test would otherwise register a route for it.
func TestMain(m *testing.M) {
	if err := checkOutboundIP(); err != nil {
		fmt.Fprintln(os.Stderr, "integration tests not run:", err)
		os.Exit(2)
	}
	os.Exit(runWithLogCheck(m))
}

// checkOutboundIP compares the source address the OS picks for ADS_PLC_IP with
// ADS_HOST_IP and ADS_LOCAL_AMS. Not every test binds, so the OS choice counts.
func checkOutboundIP() error {
	plc, host := os.Getenv("ADS_PLC_IP"), os.Getenv("ADS_HOST_IP")
	if plc == "" || host == "" {
		return nil
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "udp", net.JoinHostPort(plc, "48899")) // sends nothing
	if err != nil {
		return fmt.Errorf("finding the outbound address to %s: %w", plc, err)
	}
	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	_ = conn.Close()
	if !ok {
		return fmt.Errorf("finding the outbound address to %s: local address %v", plc, conn.LocalAddr())
	}
	got := addr.IP.String()
	if got != host {
		return fmt.Errorf("this host reaches %s from %s, but ADS_HOST_IP is %s; set ADS_HOST_IP and ADS_LOCAL_AMS to %s, or route the subnet through %s",
			plc, got, host, got, host)
	}
	if ams := os.Getenv("ADS_LOCAL_AMS"); ams != "" && !strings.HasPrefix(ams, got+".") {
		return fmt.Errorf("ADS_LOCAL_AMS %s does not match the outbound address %s", ams, got)
	}
	if bind := os.Getenv("ADS_LOCAL_BIND_IP"); bind != "" && bind != got {
		return fmt.Errorf("ADS_LOCAL_BIND_IP %s differs from the outbound address %s; tests that do not bind would send from %s",
			bind, got, got)
	}
	return nil
}

// connDefaults holds default values for integration test connections.
type connDefaults struct {
	ip        string // default PLC IP
	targetAMS string // default AMS NetID
	routeName string // route name registered on PLC
}

// setupConnectionWithDefaults connects to a PLC from env vars with fallbacks; extra
// SessionOptions go last, so a test can override env-derived settings.
func setupConnectionWithDefaults(t *testing.T, d connDefaults, extra ...SessionOption) *Session {
	t.Helper()

	ip := getEnvOrDefault("ADS_PLC_IP", d.ip)
	targetAMS := getEnvOrDefault("ADS_TARGET_AMS", d.targetAMS)
	targetPortStr := getEnvOrDefault("ADS_TARGET_PORT", "851")
	targetPort, err := strconv.Atoi(targetPortStr)
	if err != nil {
		t.Fatalf("invalid ADS_TARGET_PORT %q: %v", targetPortStr, err)
	}
	localAMS := getEnvOrDefault("ADS_LOCAL_AMS", "auto")

	var opts []SessionOption
	hostIP := os.Getenv("ADS_HOST_IP")
	if hostIP != "" {
		opts = append(opts, WithHostIP(hostIP))
	}
	// ADS_LOCAL_BIND_IP forces the outbound source IP, needed on a multi-homed host where the OS
	// picks a NIC by route metric. Unset keeps OS-default routing.
	if bindIP := os.Getenv("ADS_LOCAL_BIND_IP"); bindIP != "" {
		opts = append(opts, WithLocalBindIP(bindIP))
	}
	// ADS_TEST_DEBUG=1 turns on Debug logging for the session; the reconnect path logs its decisions
	// at Debug, so without it a stall inside a step is invisible.
	if os.Getenv("ADS_TEST_DEBUG") != "" {
		opts = append(opts, WithLogger(slog.New(slog.NewTextHandler(os.Stderr,
			&slog.HandlerOptions{Level: slog.LevelDebug}))))
	}
	routeUser := os.Getenv("ADS_ROUTE_USER")
	routePass := os.Getenv("ADS_ROUTE_PASS")
	// ADS_SKIP_ROUTE_REGISTER=true → no WithRoute (ensureRoute no-op); the route must be
	// pre-registered. For multi-session tests where AddRoute UDP would drop sibling TCP connections.
	skipRouteReg := strings.EqualFold(os.Getenv("ADS_SKIP_ROUTE_REGISTER"), "true")
	// Route name: ADS_ROUTE_NAME wins; else ADS_HOST_IP gives "go-ads-<ip>" (a distinct entry per
	// source IP, so a stale one cannot block registration); else connDefaults.routeName.
	routeName := d.routeName
	if envName := os.Getenv("ADS_ROUTE_NAME"); envName != "" {
		routeName = envName
	} else if hostIP != "" {
		routeName = "go-ads-" + strings.ReplaceAll(hostIP, ".", "-")
	}
	if !skipRouteReg && routeUser != "" && routePass != "" {
		opts = append(opts, WithRoute(routeName, routeUser, routePass))
	}

	target, err := NewAMSAddress(targetAMS, uint16(targetPort))
	if err != nil {
		t.Fatalf("invalid target AMS: %v", err)
	}
	opts = append(opts, WithRequestTimeout(5*time.Second), WithLocalAMS(AMSAddress{Port: 10500}))
	if localAMS != "auto" && localAMS != "" {
		local, err := NewAMSAddress(localAMS, 10500)
		if err != nil {
			t.Fatalf("invalid local AMS: %v", err)
		}
		opts = append(opts, WithLocalAMS(local))
	}
	opts = append(opts, extra...)
	conn, err := NewSession(context.Background(), AMSEndpoint{IP: ip, Port: 48898, AMS: target}, opts...)
	if err != nil {
		t.Fatalf("NewConnection failed: %v", err)
	}

	err = conn.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	t.Cleanup(func() {
		conn.Close()
	})

	return conn
}

// testproxy_integration_test.go — a loopback TCP proxy in front of a real PLC, so link faults
// become method calls.

// Unlike a stub, the PLC keeps its notification table, route entry and symbol version across the
// outage; only the wire dies, which a power cycle cannot produce.

// TCP only: no WithRoute (route registration is UDP to sess.ip, the proxy) and TargetCheckOff
// (identify likewise); safe as the host's route already exists.

type linkState int32

const (
	// linkUp forwards normally.
	linkUp linkState = iota
	// linkBlackhole holds sockets open, moves no bytes and accepts new connections without dialing
	// the PLC: an unplugged cable, so requests time out and a redial hangs.
	linkBlackhole
	// linkCut closes live connections and any new one at once: the client sees EOF now, like a
	// switch dropping the port or the PLC stack resetting.
	linkCut
	// linkStall stops reading live sockets, so the PLC's send window closes and its data backs up
	// as on a pulled cable; linkBlackhole reads and discards, so the PLC sends freely.
	linkStall
)

type tcpProxy struct {
	t        *testing.T
	ln       net.Listener
	target   string
	state    atomic.Int32
	wg       sync.WaitGroup
	closed   chan struct{}
	connMu   sync.Mutex
	conns    map[net.Conn]struct{}
	accepted atomic.Int64
	toPLC    atomic.Int64
	toClient atomic.Int64
	active   atomic.Int32 // connections being served
}

// startTCPProxy listens on loopback and forwards to target ("host:port").
func startTCPProxy(t *testing.T, target string) *tcpProxy {
	t.Helper()
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("proxy listen: %v", err)
	}
	p := &tcpProxy{
		t:      t,
		ln:     ln,
		target: target,
		closed: make(chan struct{}),
		conns:  map[net.Conn]struct{}{},
	}
	p.wg.Add(1)
	go p.acceptLoop()
	t.Cleanup(p.close)
	return p
}

func (p *tcpProxy) host() string { return "127.0.0.1" }

func (p *tcpProxy) port() int {
	addr, ok := p.ln.Addr().(*net.TCPAddr)
	if !ok {
		p.t.Fatalf("unexpected proxy addr type %T", p.ln.Addr())
	}
	return addr.Port
}

// blackhole simulates a pulled cable: bytes stop moving, sockets stay open.
func (p *tcpProxy) blackhole() {
	p.state.Store(int32(linkBlackhole))
	p.t.Logf("[proxy] link blackholed (bytes stop, sockets held)")
}

// stall stops reading live sockets; new connections are held as in a blackhole.
func (p *tcpProxy) stall() { //nolint:unused // called by the stall probes under .lab
	p.state.Store(int32(linkStall))
	p.t.Logf("[proxy] link stalled (sockets held, nothing read)")
}

// cut simulates a port going down: live connections die now.
func (p *tcpProxy) cut() {
	p.state.Store(int32(linkCut))
	p.connMu.Lock()
	n := len(p.conns)
	for c := range p.conns {
		_ = c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
	p.connMu.Unlock()
	p.t.Logf("[proxy] link cut (%d connection(s) closed)", n)
}

// restore puts the link back. Existing connections stay dead, as with a real cable, so the
// library has to redial.
func (p *tcpProxy) restore() {
	p.state.Store(int32(linkUp))
	p.connMu.Lock()
	for c := range p.conns {
		_ = c.Close() // anything accepted while down is unusable
	}
	p.conns = map[net.Conn]struct{}{}
	p.connMu.Unlock()
	p.t.Logf("[proxy] link restored")
}

func (p *tcpProxy) stats() (int64, int64, int64) {
	return p.accepted.Load(), p.toPLC.Load(), p.toClient.Load()
}

func (p *tcpProxy) close() {
	select {
	case <-p.closed:
		return
	default:
	}
	close(p.closed)
	_ = p.ln.Close()
	p.connMu.Lock()
	for c := range p.conns {
		_ = c.Close()
	}
	p.conns = map[net.Conn]struct{}{}
	p.connMu.Unlock()
	p.wg.Wait()
}

func (p *tcpProxy) acceptLoop() {
	defer p.wg.Done()
	for {
		client, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.accepted.Add(1)
		p.wg.Add(1)
		go p.serve(client)
	}
}

func (p *tcpProxy) serve(client net.Conn) {
	defer p.wg.Done()
	p.active.Add(1)
	defer p.active.Add(-1)
	defer func() { _ = client.Close() }()

	switch linkState(p.state.Load()) {
	case linkCut:
		// Refuse instantly: EOF on the client's first read.
		return
	case linkBlackhole, linkStall:
		// Accept and hold. No upstream connection at all, so the client's
		// request simply never gets an answer — a redial into a dead link.
		p.track(client)
		defer p.untrack(client)
		p.holdUntilUp(client)
		return
	default:
	}

	dialer := net.Dialer{Timeout: 5 * time.Second}
	upstream, err := dialer.DialContext(context.Background(), "tcp4", p.target)
	if err != nil {
		p.t.Logf("[proxy] upstream dial %s failed: %v", p.target, err)
		return
	}
	defer func() { _ = upstream.Close() }()
	p.track(client)
	p.track(upstream)
	defer p.untrack(client)
	defer p.untrack(upstream)

	var wg sync.WaitGroup
	wg.Add(2)
	// One direction ending ends the other: its read fails on the closed socket.
	both := func(src net.Conn, dst net.Conn, counter *atomic.Int64) {
		defer wg.Done()
		p.pump(src, dst, counter)
		_ = client.Close()
		_ = upstream.Close()
	}
	go both(client, upstream, &p.toPLC)
	go both(upstream, client, &p.toClient)
	wg.Wait()
}

// pump copies src -> dst while the link is up. Blackholed, it keeps reading and discards, so the
// sender sees a healthy TCP window and no answer, unlike a closed port.
func (p *tcpProxy) pump(src net.Conn, dst net.Conn, counter *atomic.Int64) {
	buf := make([]byte, 32*1024)
	for {
		select {
		case <-p.closed:
			return
		default:
		}
		if linkState(p.state.Load()) == linkStall {
			time.Sleep(50 * time.Millisecond) // leave the bytes in the sender's TCP window
			continue
		}
		_ = src.SetReadDeadline(time.Now().Add(200 * time.Millisecond))
		n, err := src.Read(buf)
		if n > 0 {
			if linkState(p.state.Load()) == linkUp {
				if _, werr := dst.Write(buf[:n]); werr != nil {
					return
				}
				counter.Add(int64(n))
			}
			// else: swallowed on purpose
		}
		if err != nil {
			var ne net.Error
			if errors.As(err, &ne) && ne.Timeout() {
				continue // the read deadline that lets the loop see closed
			}
			return
		}
	}
}

// holdUntilUp keeps a connection accepted-but-unserved until the link returns or
// the proxy shuts down.
func (p *tcpProxy) holdUntilUp(c net.Conn) {
	for {
		select {
		case <-p.closed:
			return
		case <-time.After(200 * time.Millisecond):
		}
		if linkState(p.state.Load()) == linkUp {
			// Force the client to redial into a serving path.
			_ = c.Close()
			return
		}
		// Drain and discard so the client's writes do not block forever.
		_ = c.SetReadDeadline(time.Now().Add(100 * time.Millisecond))
		var scratch [4096]byte
		_, _ = c.Read(scratch[:])
	}
}

func (p *tcpProxy) track(c net.Conn) {
	p.connMu.Lock()
	p.conns[c] = struct{}{}
	p.connMu.Unlock()
}

func (p *tcpProxy) untrack(c net.Conn) {
	p.connMu.Lock()
	delete(p.conns, c)
	p.connMu.Unlock()
}

func (p *tcpProxy) String() string {
	return fmt.Sprintf("proxy %s:%d -> %s", p.host(), p.port(), p.target)
}

// A closed connection ends its pumps at once; only a read timeout is retried.
func TestTCPProxy_ClosedConnectionEndsItsPumps(t *testing.T) {
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()
	go func() {
		for {
			c, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			go func() { _, _ = io.Copy(io.Discard, c); _ = c.Close() }()
		}
	}()
	p := startTCPProxy(t, ln.Addr().String())
	var d net.Dialer
	c, err := d.DialContext(context.Background(), "tcp4", net.JoinHostPort(p.host(), strconv.Itoa(p.port())))
	if err != nil {
		t.Fatalf("dial proxy: %v", err)
	}
	for deadline := time.Now().Add(2 * time.Second); p.active.Load() == 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the proxy never served the connection")
		}
	}
	_ = c.Close()
	for deadline := time.Now().Add(2 * time.Second); p.active.Load() != 0; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the proxy still serves a closed connection: its pumps spin on the read error")
		}
	}
}
