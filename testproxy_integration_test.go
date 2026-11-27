//go:build integration

package ads

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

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

func (p *tcpProxy) stats() (accepted int64, toPLC int64, toClient int64) {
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
	case linkBlackhole:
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
