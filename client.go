// Package ads is a pure-Go client for the Beckhoff TwinCAT ADS protocol.
//
// Two layers, chosen at construction. Client (this file) is a thin RPC layer: one
// TCP connection, raw AMS framing, no cache or reconnect -- once it drops, build a
// new one. Session (session.go) wraps it with the symbol cache, persistent
// notifications, auto-reconnect and an FSM.
//
// Session does NOT embed *Client: raw methods live on *Client, cache-aware ones on
// *Session. See docs/archive/specs/09-fsm-design.md.
package ads

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// droppedResponseGrace is how long a request already waiting keeps waiting after
// the transport is seen dead. The drop closes its channel immediately while a
// reply parsed a moment earlier is still in flight to a recvWorker, and without
// the grace the drop wins that race -- measured at 40/40 replies discarded against
// a stub that answers then closes. Only a request with a reply in flight pays it.
const droppedResponseGrace = 100 * time.Millisecond

// ErrTransportClosed is returned by every Client method after the underlying
// TCP transport has been closed (Close called, drop detected, dial failed).
// Callers reconstruct a new *Client to re-establish.
var ErrTransportClosed = errors.New("ads: client transport closed")

// resetAfterConnectHint explains a reset landing right after a successful connect.
// Shared by the log line and the returned error so they cannot drift, and because
// a consumer that surfaces only the error would otherwise see "client transport
// closed" and nothing else.
//
// All five causes stay, in the order worth checking: naming only the route one has
// sent people after a mistyped NetID, and eviction by another client on this IP
// (Beckhoff #49) looks identical on the wire to a missing route.
func resetAfterConnectHint(source, target AMSAddress) string {
	return fmt.Sprintf("a reset right after TCP connect means one of: "+
		"no route is registered on the PLC for our NetID (%s), "+
		"the target NetID (%s) does not exist on this PLC, "+
		"the route credentials were rejected, "+
		"AMS port %d addresses no running runtime (expect 851 on TwinCAT 3, 801 on TwinCAT 2), "+
		"or another client on this host IP took the router's single per-host TCP slot and evicted us",
		source.NetIDString(), target.NetIDString(), target.Port)
}

// ErrRouteNotServed reports a connection that was dropped without ever carrying
// an AMS frame: the addressing or the route is the thing to look at. Distinct
// from ErrEstablishedDropped so a consumer can branch without matching strings.
var ErrRouteNotServed = errors.New("connection dropped before the PLC served any frame")

// ErrRouterUnresponsive reports a PLC whose AMS router answered nothing, on TCP
// or UDP 48899, for long enough that the route could not be checked. Nothing to
// fix: retry. Measured at ~8s after a client restart on a TC3 4024.
var ErrRouterUnresponsive = errors.New("the PLC's AMS router answered nothing; it is briefly unreachable, not misconfigured")

// ErrEstablishedDropped reports a connection that had been carrying AMS frames
// and was then dropped by the PLC or something on the path. The route
// demonstrably existed, so route tables are the wrong place to look; eviction by
// another client on this host IP, a runtime restart, or the network path are the
// candidates.
var ErrEstablishedDropped = errors.New("established connection dropped by the PLC or the network")

// framesSeen reports how many AMS frames this client has decoded across both
// socket directions.
func (c *Client) framesSeen() uint64 {
	return c.framesPrimary.Load() + c.framesPeer.Load()
}

// wasEstablished reports whether this client ever carried an AMS frame, which is
// what separates a drop worth diagnosing as a route problem from one worth
// diagnosing as a lost connection.
//
// Note what it does NOT mean: a frame carrying an AMS ErrorCode (a router
// rejection, a port with no runtime behind it) counts. "The router talked to us"
// is the claim, not "the route worked".
func (c *Client) wasEstablished() bool { return c.framesSeen() > 0 }

// uptimeAttr renders how long this client's connection had been up, for a drop
// log line. Returns a nil-valued attr for a zero dialedAt so the paths that never
// set it (raw Dial before its DialTimeout, test-built literals) print nothing
// instead of a duration measured from the zero time.
func (c *Client) uptimeAttr() slog.Attr {
	if c.dialedAt.IsZero() {
		return slog.Attr{}
	}
	return slog.Duration("uptime", time.Since(c.dialedAt))
}

// localPort reports the local TCP port of the primary connection, or 0 when
// there is none.
//
// Read it BEFORE the socket is closed: LocalAddr on a closed connection is not
// reliable, and the port is the field every drop investigation needed to
// correlate the event against a packet capture.
func (c *Client) localPort() int {
	c.tx.connMu.Lock()
	conn := c.tx.connection
	c.tx.connMu.Unlock()
	if conn == nil {
		return 0
	}
	addr, ok := conn.LocalAddr().(*net.TCPAddr)
	if !ok {
		return 0
	}
	return addr.Port
}

// logDropVerdict reports a primary-transport drop, split by whether the connection
// ever carried a frame: EOF/ECONNRESET look identical whether the socket is 20ms
// or 20h old, and one shared route hint cost a field investigation hours. Both
// branches keep "transport down" and go through transportFaultLevel, so an
// expected RST during a cold-start probe is not an ERROR; tests pin both.
func (c *Client) logDropVerdict(err error) {
	attrs := []any{
		"localPort", c.localPort(),
		"framesPrimary", c.framesPrimary.Load(),
		"framesPeer", c.framesPeer.Load(),
	}
	if up := c.uptimeAttr(); up.Key != "" {
		attrs = append(attrs, up)
	}
	if c.wasEstablished() {
		logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPDroppedEstablished, err,
			"PLC dropped an established connection, transport down",
			append(attrs,
				"hint", establishedDropHint(),
				"sourceNetID", c.sourceAddr().NetIDString(),
				"targetNetID", c.target.NetIDString(),
				"targetPort", c.target.Port)...)
		return
	}
	if isLikelyMissingRoute(err) {
		logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeRouteNotServed, err, "PLC closed connection, transport down",
			append(attrs,
				"hint", resetAfterConnectHint(c.sourceAddr(), c.target),
				"sourceNetID", c.sourceAddr().NetIDString(),
				"targetNetID", c.target.NetIDString(),
				"targetPort", c.target.Port)...)
		return
	}
	logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPReadFailed, err, "listen read error, transport down", attrs...)
}

// establishedDropHint explains a reset that arrives on a connection which had
// been working. The route is demonstrably not the problem — it was being served
// one frame ago — so the causes worth naming are the ones that end a healthy
// connection.
func establishedDropHint() string {
	return "this connection had been carrying AMS frames, so the route was being served: " +
		"look at another client on this host IP taking the router's single per-host TCP slot, " +
		"a PLC runtime restart or CONFIG toggle, or the network path (a VPN or subnet router in between)"
}

// isLikelyMissingRoute returns true if err indicates a likely missing-AMS-route
// condition (PLC closed the TCP connection because no route exists for our
// NetID). Detects wrapped io.EOF and ECONNRESET via the standard
// errors.Is/As mechanism. Used by listen to add a hint to the
// "transport down" log line.
func isLikelyMissingRoute(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, io.EOF) {
		return true
	}
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		if errors.Is(netErr.Err, syscall.ECONNRESET) {
			return true
		}
	}
	return errors.Is(err, syscall.ECONNRESET)
}

// NotificationHandler is the callback the recvWorker invokes when it decodes
// a DeviceNotification packet. Session installs its handleNotification here;
// raw Client consumers (web ADS browser, CLI tools, AMS routers) install
// their own. ctx is the Client's internal worker context — observe Done()
// to abort long-running handler work on Close. handle, timestamp, content
// are the parsed notification fields (handle = PLC-assigned ID, timestamp =
// Windows FILETIME, content = raw payload bytes).
type NotificationHandler func(ctx context.Context, handle uint32, timestamp uint64, content []byte)

// Client is the Beckhoff-equivalent thin RPC layer. One TCP connection, raw
// AMS framing, request multiplexing via InvokeID, listen + transmit + recv
// worker goroutines. No cache, no FSM, no reconnect, no callbacks.
//
// Lifetime states are exactly two: alive (Dial succeeded, Close not yet
// called, transport not yet observed as dropped) and closed. Once closed,
// every public method returns ErrTransportClosed.
type Client struct {
	ip   string
	port int

	target AMSAddress
	source AMSAddress

	requestTimeout time.Duration
	logger         *slog.Logger

	tx *transport

	capabilities capabilities
	// sumReleaseRefused is set when this PLC's SumWrite refuses handle releases
	// inside it (0x701/0x702 per item, a TwinCAT 2 seen): release one by one.
	sumReleaseRefused atomic.Bool

	// notify is invoked from recvWorker when a DeviceNotification packet
	// arrives. nil means raw Client (no dispatch). Session installs a
	// closure pointing at its handleNotification method.
	notifyMu sync.RWMutex
	notify   NotificationHandler

	// ondrop is invoked once on listen / transmitWorker error. nil means
	// raw Client (no auto-recovery — caller observes via ErrTransportClosed
	// from subsequent RPCs). Session installs s.triggerReconnect.
	ondropMu    sync.RWMutex
	ondrop      func()
	ondropFired atomic.Bool // listen and transmitWorker can both report the same drop

	// handshaking counts route probe / registration regions in flight; see
	// beginHandshake for why transport faults are demoted to Debug then. A
	// counter rather than a flag so overlapping regions cannot have the inner
	// one re-enable ERROR logging while the outer is still running.
	handshaking atomic.Int64

	// AMS frames decoded, split by which socket they arrived on. Together they
	// answer what decides how a drop is reported: did this connection ever work?
	// Two counters because either alone is wrong -- a peer-answering device decodes
	// zero frames on its primary for its whole healthy life, while one shared
	// counter lets a peer frame vote the primary "established". The verdict is any
	// frame on any socket; both counts are logged so the silent one is visible.
	framesPrimary atomic.Uint64
	framesPeer    atomic.Uint64

	// gate spaces the mailbox-full and queue-overflow warnings: an overloaded PLC
	// logs once per interval.
	gate logGate

	// When this connection was established, for the uptime on a drop. Set in the
	// literal before publishing and never written again -- readFrames reads it from
	// the listen goroutine. Zero is legitimate, so every log site goes through
	// uptimeAttr, which prints nothing rather than a ~2000-year duration.
	dialedAt time.Time

	// dropped closes when THIS client's connection is gone: disconnected stops new
	// requests, this releases the ones already blocked on a reply that will never
	// come. Per-Client, not per-transport -- a Session reuses one transport across
	// reconnects, and on the transport a stale client's listen goroutine signalled
	// it after the replacement had re-armed it, killing every new request.
	dropped  chan struct{}
	dropOnce sync.Once

	// Internal cancellation for the worker goroutines. Independent of any
	// caller context — Close cancels this to stop workers.
	ctx       context.Context
	cancel    context.CancelFunc
	waitGroup sync.WaitGroup

	closeOnce sync.Once

	// peerConns are inbound connections the PLC opened to us; see AcceptPeerConn.
	// peerClosed latches once closePeerConns has run: the accept loop outlives a
	// teardown by design, so it can still offer connections to a Client that is
	// going away, and adopting one then breaks the wait for this Client's workers.
	peerMu     sync.Mutex
	peerConns  []net.Conn
	peerClosed bool
}

// setSource replaces the source AMS address stamped on every request. Local mode
// learns its real address from the router only after the Client is published,
// since the handshake needs a live Client -- without this every later request
// carried the auto-derived placeholder. It is also what makes encode's connMu
// snapshot of c.source mean anything.
func (c *Client) setSource(addr AMSAddress) {
	c.tx.connMu.Lock()
	c.source = addr
	c.tx.connMu.Unlock()
}

// sourceAddr returns the source AMS address under the mutex that guards it.
// readFrames logs it from the listen goroutine while a local-mode handshake may
// be writing it via setSource — both callers of setSource publish the Client,
// and so start the workers, before the handshake that assigns the address.
// encodeTo (ams.go) already takes connMu for the same reason.
func (c *Client) sourceAddr() AMSAddress {
	c.tx.connMu.Lock()
	defer c.tx.connMu.Unlock()
	return c.source
}

// markDropped releases every request waiting on this client's connection.
// Idempotent: a drop can be observed by listen and the transmit worker both.
func (c *Client) markDropped() {
	c.dropOnce.Do(func() {
		if c.dropped != nil {
			close(c.dropped)
		}
	})
}

// Dial opens one TCP connection to ip:port, configures TCP keepalive, and
// spawns the listen / transmit / recvWorker goroutines. Returns a usable
// Client. See docs/archive/specs/09-fsm-design.md "Layer 2: Client (raw RPC)".
func Dial(
	ip string,
	port int,
	target, source AMSAddress,
	requestTimeout time.Duration,
	opts ...ClientOption,
) (*Client, error) {
	if requestTimeout <= 0 {
		requestTimeout = 5 * time.Second
	}
	c := &Client{
		ip:             ip,
		port:           port,
		target:         target,
		source:         source,
		requestTimeout: requestTimeout,
		logger:         getDefaultLogger(),
		dropped:        make(chan struct{}),
		tx: &transport{
			sendChannel:    make(chan []byte),
			systemResponse: make(chan []byte, 1),
			recvQueue:      make(chan []byte, recvQueueSize),
			notifQueue:     make(chan []byte, notifQueueSize),
			activeRequests: map[uint32]chan amsReply{},
		},
	}
	for _, opt := range opts {
		opt(c)
	}
	c.ctx, c.cancel = context.WithCancel(context.Background()) //nolint:gosec // cancel stored on c.cancel and called from Close.

	tcpConn, err := net.DialTimeout(
		"tcp",
		net.JoinHostPort(ip, strconv.Itoa(port)),
		requestTimeout,
	)
	if err != nil {
		c.cancel()
		return nil, newError(CodeTCPDialFailed, "Dial", fmt.Errorf("%s:%d: %w", ip, port, err))
	}
	c.tx.connection = tcpConn
	configureKeepAlive(tcpConn)
	// Before startWorkers, so nothing can be reading it concurrently. The literal
	// above is built before the dial, so this is the first point at which there is
	// a connection time to record.
	c.dialedAt = time.Now()
	c.startWorkers()
	return c, nil
}

// Close cancels worker goroutines, closes the TCP connection, and waits for
// workers to exit. Idempotent: subsequent calls are no-ops returning nil.
// Sets tx.disconnected so any subsequent RPC method returns
// ErrTransportClosed immediately.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.tx.disconnected.Store(true)
		c.closePeerConns()
		c.markDropped()
		c.cancel()
		c.tx.connMu.Lock()
		if c.tx.connection != nil {
			_ = c.tx.connection.Close()
		}
		c.tx.connMu.Unlock()
		c.waitGroup.Wait()
	})
	return nil
}

// ClientOption configures optional construction parameters for Dial.
type ClientOption func(*Client)

// WithClientLogger sets the slog.Logger for a Client. Nil is ignored.
func WithClientLogger(logger *slog.Logger) ClientOption {
	return func(c *Client) {
		if logger != nil {
			c.logger = logger
		}
	}
}

// WithClientRequestTimeout overrides the per-request and dial timeout.
// Values <= 0 are ignored (the default of 5s applies).
func WithClientRequestTimeout(d time.Duration) ClientOption {
	return func(c *Client) {
		if d > 0 {
			c.requestTimeout = d
		}
	}
}

// WithNotificationHandler installs a callback for inbound DeviceNotification
// packets. Session installs its own handler internally; raw Client consumers
// (CLI, web ADS browser) install their own to receive notifications, or
// leave nil to drop them silently.
func WithNotificationHandler(fn NotificationHandler) ClientOption {
	return func(c *Client) {
		c.notify = fn
	}
}

// SetNotificationHandler installs (or replaces) the callback for inbound
// DeviceNotification packets. nil disables dispatch (packets dropped after
// a Debug log entry). Concurrent-safe; the recvWorker reads under RLock.
func (c *Client) SetNotificationHandler(fn NotificationHandler) {
	c.notifyMu.Lock()
	c.notify = fn
	c.notifyMu.Unlock()
}

// WithOnDrop registers a callback fired on unexpected transport drop.
// See SetOnDrop for the runtime equivalent.
func WithOnDrop(fn func()) ClientOption {
	return func(c *Client) {
		c.SetOnDrop(fn)
	}
}

// SetOnDrop registers a callback fired on unexpected transport drop.
// Prefer WithOnDrop at construction time.
func (c *Client) SetOnDrop(fn func()) {
	c.ondropMu.Lock()
	c.ondrop = fn
	c.ondropMu.Unlock()
}

// beginHandshake marks a route probe or registration as in flight, during which a
// dropped connection and an unanswered request are expected: the cold start is
// probe -> rejected -> register -> redial -> probe. Logging those at ERROR
// misreports a connect that is progressing, and holds downstream log-based health
// checks in a starting state. Errors still reach the caller unchanged.
func (c *Client) beginHandshake() {
	c.handshaking.Add(1)
}

// endHandshake closes a region opened by beginHandshake. Pairs must match; a
// count that never returns to zero would silence real faults for the life of
// the client, so callers defer this immediately.
func (c *Client) endHandshake() {
	if c.handshaking.Add(-1) >= 0 {
		return
	}
	// Unbalanced release: a negative count reads as "not handshaking" only by
	// accident, and would then need two begins to demote again. Clamp with a CAS
	// rather than a Store so a region opened AFTER this decision is not erased —
	// note the narrower claim: a begin that raced the decrement itself is already
	// folded into it by the Add, and this cannot recover that. The branch is only
	// reachable via a begin/end imbalance, which is a programming error, so say so
	// once instead of silently repairing it forever.
	logCode(c.ctx, c.logger, slog.LevelWarn, CodeSessionHandshakeUnbalanced, nil,
		"endHandshake without a matching beginHandshake; clamping", "count", c.handshaking.Load())
	for {
		n := c.handshaking.Load()
		if n >= 0 {
			return
		}
		if c.handshaking.CompareAndSwap(n, 0) {
			return
		}
	}
}

// transportFaultLevel returns the level for a transport fault: Debug during a
// handshake, Warn otherwise (a reconnect handles it). Use it for every TRANSPORT fault, all of which are
// expected states of the probe -> register -> redial cold start. Do NOT use it for
// protocol or programming faults -- a handshake never produces those, and demoting
// them would hide corruption.
func (c *Client) transportFaultLevel() slog.Level {
	if c.handshaking.Load() > 0 {
		return slog.LevelDebug
	}
	return slog.LevelWarn
}

func (c *Client) callOnDrop() {
	// Release every request on THIS client so they fail fast instead of waiting out
	// a timeout on a dead socket: a 40-symbol batch that lost the link at symbol 3
	// took 3m10s to return, holding the subscribe window open throughout.
	//
	// Deliberately does NOT touch tx.disconnected, which lives on the transport a
	// Session reuses and which Session owns. Setting it here let a stale client's
	// listen goroutine flip it back after the replacement had cleared it.
	c.markDropped()
	if !c.ondropFired.CompareAndSwap(false, true) {
		return
	}
	c.ondropMu.RLock()
	fn := c.ondrop
	c.ondropMu.RUnlock()
	if fn != nil {
		fn()
	}
}

// startWorkers spawns the listen, transmit, and recvWorker goroutines.
// Called by Dial after the TCP socket is established, and by Session at
// every successful dial / redial. Each goroutine ends on c.ctx.Done() or
// transport-level error.
func (c *Client) startWorkers() {
	c.waitGroup.Add(3 + recvWorkerCount)
	go c.listen()
	go c.transmitWorker()
	go c.notifWorker()
	for i := 0; i < recvWorkerCount; i++ {
		go c.recvWorker()
	}
}

func (c *Client) listen() {
	defer c.waitGroup.Done()
	// Snapshot under the mutex that guards it. A reconnect writes tx.connection
	// while dialing, and reading it bare here raced that write — reported by -race
	// against the reconnect loop, which dials a fresh connection per attempt.
	c.tx.connMu.Lock()
	conn := c.tx.connection
	c.tx.connMu.Unlock()
	if conn == nil {
		c.logger.Debug("listen: no connection to read from")
		return
	}
	c.readFrames(conn, true)
}

// AcceptPeerConn adopts a connection the PLC opened TO US, reading its frames into
// the same response mux. Some devices treat a registered route as a peer router:
// they process our requests on our connection but answer over one they open back
// to us. Frames carry their own invokeID, so responses match regardless of which
// socket they arrive on.
func (c *Client) AcceptPeerConn(conn net.Conn) {
	// Refuse once the adopted connections were dropped for a teardown: the PLC
	// re-dials after every drop, which is exactly when teardown runs, so adopting
	// here leaks an fd, blocks tearDownAndReset's wait in io.ReadFull for ever, and
	// Adds to a WaitGroup whose Wait may already be running at zero. The Add stays
	// in the same critical section as the flag check.
	c.peerMu.Lock()
	if c.peerClosed || (c.ctx != nil && c.ctx.Err() != nil) {
		c.peerMu.Unlock()
		c.logger.Debug("refusing an inbound PLC connection: this client is being torn down (the PLC will dial again)",
			"remote", conn.RemoteAddr().String())
		_ = conn.Close()
		return
	}
	c.peerConns = append(c.peerConns, conn)
	c.waitGroup.Add(1)
	c.peerMu.Unlock()

	c.logger.Info("adopted an inbound connection from the PLC (peer-route behaviour)",
		"remote", conn.RemoteAddr().String())
	go func() {
		defer c.waitGroup.Done()
		// This reader owns the socket. readFrames returns on ctx.Done() and on any
		// read error without touching conn, so without this every connection the
		// PLC ever opened would cost an fd for the life of the Client.
		defer func() {
			_ = conn.Close()
			c.forgetPeerConn(conn)
		}()
		c.readFrames(conn, false)
	}()
}

// forgetPeerConn drops one adopted connection from the list. Without it the slice
// only ever grows: a device that re-dials on each of its own drops would
// accumulate an entry per connection for the life of the Client.
func (c *Client) forgetPeerConn(conn net.Conn) {
	c.peerMu.Lock()
	defer c.peerMu.Unlock()
	for i, existing := range c.peerConns {
		if existing == conn {
			c.peerConns = append(c.peerConns[:i], c.peerConns[i+1:]...)
			return
		}
	}
}

// closePeerConns drops every adopted inbound connection and refuses further ones.
// Called from Close and from tearDownAndReset so a reader blocked on one cannot
// hold up the wait for this Client's workers.
func (c *Client) closePeerConns() {
	c.peerMu.Lock()
	conns := c.peerConns
	c.peerConns = nil
	c.peerClosed = true
	c.peerMu.Unlock()
	for _, conn := range conns {
		_ = conn.Close()
	}
}

// readFrames pumps AMS frames from conn into the transport's queues.
//
// primary distinguishes our own connection from an adopted inbound one. Losing
// the primary connection means the transport is down and reconnect must fire;
// losing an inbound one does not — the PLC can simply dial again, and treating it
// as a drop would tear down a working session.
func (c *Client) readFrames(conn net.Conn, primary bool) {
	reader := bufio.NewReader(conn)
	const maxAMSPacket = 4 * 1024 * 1024
	var hdrBytes [6]byte
	for {
		select {
		case <-c.ctx.Done():
			c.logger.Info("exit listen")
			return
		default:
		}
		if _, err := io.ReadFull(reader, hdrBytes[:]); err != nil {
			select {
			case <-c.ctx.Done():
				return
			default:
			}
			if !primary {
				c.logger.Debug("inbound PLC connection closed", "error", err)
				return
			}
			c.logDropVerdict(err)
			c.callOnDrop()
			return
		}
		var tcpHeader amsTCPHeader
		if err := binary.Read(bytes.NewReader(hdrBytes[:]), binary.LittleEndian, &tcpHeader); err != nil {
			logCode(c.ctx, c.logger, slog.LevelError, CodeFrameMalformed, err, "listen header decode error, transport down", "primary", primary)
			if primary {
				c.callOnDrop()
			}
			return
		}
		if tcpHeader.Length > maxAMSPacket {
			logCode(c.ctx, c.logger, slog.LevelError, CodeFrameMalformed, nil, "AMS packet length exceeds sanity limit, transport down",
				"length", tcpHeader.Length, "primary", primary)
			if primary {
				c.callOnDrop()
			}
			return
		}
		data := make([]byte, tcpHeader.Length)
		select {
		case <-c.ctx.Done():
			return
		default:
		}
		if _, err := io.ReadFull(reader, data); err != nil {
			select {
			case <-c.ctx.Done():
				return
			default:
			}
			if !primary {
				c.logger.Debug("inbound PLC connection failed mid-frame", "error", err)
				return
			}
			logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPReadFailed, err, "listen body read error, transport down")
			c.callOnDrop()
			return
		}
		// A full frame arrived. Counted here rather than in listen because this is
		// the only decode loop and it serves both socket directions; see
		// framesPrimary for why the split matters.
		if primary {
			c.framesPrimary.Add(1)
		} else {
			c.framesPeer.Add(1)
		}
		switch {
		case tcpHeader.System > 0:
			select {
			case c.tx.systemResponse <- data:
			case <-c.ctx.Done():
				return
			}
		case c.tx.notifQueue != nil && isNotificationFrame(data):
			select {
			case c.tx.notifQueue <- data:
			case <-c.ctx.Done():
				return
			default:
				c.queueOverflow(CodeQueueNotifOverflow, "notification queue full, dropping inbound notification frames (PLC overrun or slow handler)",
					"queue_size", notifQueueSize)
			}
		default:
			select {
			case c.tx.recvQueue <- data:
			case <-c.ctx.Done():
				return
			default:
				c.queueOverflow(CodeQueueRecvOverflow, "recvQueue full, dropping inbound packets (PLC overrun or slow handler)",
					"queue_size", recvQueueSize, "workers", recvWorkerCount)
			}
		}
	}
}

// isNotificationFrame reports whether an AMS frame carries a DeviceNotification.
func isNotificationFrame(data []byte) bool {
	return len(data) >= 32 && CommandID(binary.LittleEndian.Uint16(data[16:18])) == CommandIDDeviceNotification
}

// notifSample is one decoded notification sample on its way to a shard.
type notifSample struct {
	handle    uint32
	timestamp uint64
	content   []byte
}

// notifWorker decodes notification frames in arrival order and hands each
// sample to the shard of its handle, so one handle's samples are never
// reordered while different handles are handled in parallel.
func (c *Client) notifWorker() {
	defer c.waitGroup.Done()
	shards := make([]chan notifSample, notifShardCount)
	var wg sync.WaitGroup
	for i := range shards {
		shards[i] = make(chan notifSample, notifShardQueue)
		wg.Add(1)
		go func(in chan notifSample) {
			defer wg.Done()
			for smp := range in {
				c.dispatchNotification(c.ctx, smp.handle, smp.timestamp, smp.content)
			}
		}(shards[i])
	}
	defer func() {
		for _, sh := range shards {
			close(sh)
		}
		wg.Wait()
	}()
	route := func(handle uint32, timestamp uint64, content []byte) {
		select {
		case shards[handle%notifShardCount] <- notifSample{handle, timestamp, content}:
		case <-c.ctx.Done():
		}
	}
	for {
		select {
		case <-c.ctx.Done():
			return
		case data := <-c.tx.notifQueue:
			if len(data) < 32 || int(binary.LittleEndian.Uint32(data[20:24])) != len(data)-32 {
				logCode(c.ctx, c.logger, slog.LevelError, CodeFrameMalformed, nil, "malformed notification frame", "bytes", len(data))
				continue
			}
			if err := decodeNotification(data[32:], route); err != nil {
				logCode(c.ctx, c.logger, slog.LevelError, CodeNotifDecodeFailed, err, "device notification decode failed")
			}
		}
	}
}

func (c *Client) recvWorker() {
	defer c.waitGroup.Done()
	for {
		select {
		case <-c.ctx.Done():
			return
		case data, ok := <-c.tx.recvQueue:
			if !ok {
				return
			}
			c.handleReceive(c.ctx, data)
		}
	}
}

func (c *Client) handleReceive(ctx context.Context, data []byte) {
	c.logger.Log(context.Background(), LevelTrace, "in read")
	if len(data) < 32 {
		logCode(ctx, c.logger, slog.LevelError, CodeFrameMalformed, nil, "header too short", "bytes", len(data))
		return
	}
	buff := bytes.NewBuffer(data)
	header := AMSHeader{}
	if err := binary.Read(buff, binary.LittleEndian, &header); err != nil {
		logCode(ctx, c.logger, slog.LevelError, CodeFrameMalformed, err, "Error parsing header")
		return
	}
	c.logger.Log(context.Background(), LevelTrace, "header info", "header", header)
	adsData := data[32:]
	if len(adsData) != int(header.Length) {
		logCode(ctx, c.logger, slog.LevelError, CodeFrameMalformed, nil, "Error parsing body",
			"declared", header.Length, "bytes", len(adsData))
		return
	}
	switch header.Command {
	case CommandIDDeviceNotification:
		if err := c.deviceNotification(ctx, adsData); err != nil {
			logCode(ctx, c.logger, slog.LevelError, CodeNotifDecodeFailed, err, "device notification decode failed")
		}
	default:
		c.logger.Log(context.Background(), LevelTrace, "default receive")
		c.tx.activeRequestLock.Lock()
		response, ok := c.tx.activeRequests[header.InvokeID]
		c.tx.activeRequestLock.Unlock()
		if ok {
			select {
			case <-ctx.Done():
				c.logger.Info("receive channel timed out",
					"id", header.InvokeID, "command", header.Command)
				return
			case response <- amsReply{data: adsData, amsErr: ReturnCode(header.ErrorCode)}:
				c.logger.Log(context.Background(), LevelTrace, "Successfully delivered answer",
					"id", header.InvokeID, "command", header.Command)
			}
		} else {
			// Stale invokeID. Expected during reconnect cleanup or shutdown:
			// activeRequests was cleared, late PLC responses arrive after.
			// Always Debug — Client has no FSM context to distinguish more
			// precisely; production debugging uses the InvokeID + command
			// pair to spot true protocol bugs.
			c.logger.Debug("received packet with unknown invokeID",
				"invokeID", header.InvokeID,
				"command", header.Command)
		}
	}
}

func (c *Client) transmitWorker() {
	defer c.waitGroup.Done()
	c.tx.connMu.Lock()
	conn := c.tx.connection
	c.tx.connMu.Unlock()
	if conn == nil {
		c.logger.Debug("transmitWorker: no connection to write to")
		return
	}
	writer := bufio.NewWriter(conn)
	for {
		select {
		case <-c.ctx.Done():
			c.logger.Debug("Exit transmitWorker")
			return
		case data := <-c.tx.sendChannel:
			c.logger.Log(context.Background(), LevelTrace, fmt.Sprintf("Sending %d bytes", len(data)))
			// Bound the write. Without a deadline a send into a backed-up buffer
			// blocks here for as long as the kernel retries (tcp_retries2, ~15
			// minutes), and callOnDrop below is only reached on an error, so a
			// wedged link never reports itself. The deadline turns that into the
			// error case this loop already handles. Same budget as a request: a
			// write that cannot drain in the time a caller waits for its reply is
			// not going to.
			if err := conn.SetWriteDeadline(time.Now().Add(c.requestTimeout)); err != nil {
				logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPWriteFailed, err, "error setting the write deadline, transport down")
				c.callOnDrop()
				return
			}
			if _, err := writer.Write(data); err != nil {
				logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPWriteFailed, err, "error sending data on conn, transport down")
				c.callOnDrop()
				return
			}
			if err := writer.Flush(); err != nil {
				logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPWriteFailed, err, "error flushing data on conn, transport down")
				c.callOnDrop()
				return
			}
			// Cleared so an idle socket is never judged by a stale deadline: the
			// next write sets its own.
			if err := conn.SetWriteDeadline(time.Time{}); err != nil {
				logCode(c.ctx, c.logger, c.transportFaultLevel(), CodeTCPWriteFailed, err, "error clearing the write deadline, transport down")
				c.callOnDrop()
				return
			}
		}
	}
}

func (c *Client) deviceNotification(ctx context.Context, in []byte) error {
	return decodeNotification(in, func(handle uint32, timestamp uint64, content []byte) {
		c.dispatchNotification(ctx, handle, timestamp, content)
	})
}

// decodeNotification walks a DeviceNotification payload and passes each sample
// to emit in wire order.
func decodeNotification(in []byte, emit func(handle uint32, timestamp uint64, content []byte)) error {
	var stream NotificationStream
	var header StampHeader
	var sample NotificationSample
	var content []byte
	data := bytes.NewBuffer(in)
	if err := binary.Read(data, binary.LittleEndian, &stream); err != nil {
		return fmt.Errorf("unable to read notification: %w", err)
	}
	for i := uint32(0); i < stream.Stamps; i++ {
		if err := binary.Read(data, binary.LittleEndian, &header); err != nil {
			return fmt.Errorf("error reading stamp header: %w", err)
		}
		for j := uint32(0); j < header.Samples; j++ {
			if err := binary.Read(data, binary.LittleEndian, &sample); err != nil {
				return fmt.Errorf("error reading notification sample: %w", err)
			}
			if sample.Size > uint32(data.Len()) {
				return fmt.Errorf("notification sample size %d exceeds remaining data %d",
					sample.Size, data.Len())
			}
			content = make([]byte, sample.Size)
			n, err := data.Read(content)
			if err != nil {
				return fmt.Errorf("error reading notification content: %w", err)
			}
			if n != int(sample.Size) {
				return fmt.Errorf("short read on notification content: got %d of %d bytes",
					n, sample.Size)
			}
			emit(sample.Handle, header.Timestamp, content)
		}
	}
	return nil
}

// ReleaseHandle releases a symbol handle previously acquired via
// GetHandleByName. Wraps Write to GroupSymbolReleaseHandle so the
// Beckhoff-equivalent surface includes a symmetric release primitive.
func (c *Client) ReleaseHandle(ctx context.Context, handle uint32) error {
	handleBytes := make([]byte, 4)
	binary.LittleEndian.PutUint32(handleBytes, handle)
	return c.Write(ctx, uint32(GroupSymbolReleaseHandle), 0, handleBytes)
}

// send is the local-mode handshake primitive. NOT safe for concurrent use —
// it consumes from the shared systemResponse channel. Used by Session for
// the local AMS handshake during Connect/Reconnect.
func (c *Client) send(data []byte) ([]byte, error) {
	c.tx.currentRequest.Add(1)
	c.tx.chanMu.RLock()
	sendCh := c.tx.sendChannel
	sysCh := c.tx.systemResponse
	c.tx.chanMu.RUnlock()
	dropped := c.dropped
	ctx, cancel := context.WithTimeout(c.ctx, c.requestTimeout)
	defer cancel()
	select {
	case <-ctx.Done():
		return nil, requestAborted(ctx.Err())
	case <-dropped:
		return nil, transportClosed()
	case sendCh <- data:
	}
	select {
	case <-ctx.Done():
		err := requestAborted(ctx.Err())
		if errors.Is(err, CodeRequestTimeout) {
			logCode(ctx, c.logger, c.transportFaultLevel(), CodeRequestTimeout, ctx.Err(), "send aborted due to timeout")
			return nil, err
		}
		c.logger.Debug("send aborted due to shutdown", "error", err)
		return nil, err
	case <-dropped:
		grace := time.NewTimer(droppedResponseGrace)
		defer grace.Stop()
		select {
		case response := <-sysCh:
			return response, nil
		case <-grace.C:
			return nil, transportClosed()
		case <-ctx.Done():
			return nil, transportClosed()
		}
	case response := <-sysCh:
		return response, nil
	}
}

// sendRequest is the single-shot RPC primitive behind every Client method: encode
// the frame, register a response channel, hand it to the transmit worker, wait.
// The caller's ctx is merged with requestTimeout, whichever fires first. Returns
// ErrTransportClosed at once on a known-dead transport; otherwise no retry, and
// mid-flight drops surface as ctx errors for Session to handle.
func (c *Client) sendRequest(ctx context.Context, command CommandID, data []byte) ([]byte, error) {
	return c.sendRequestTo(ctx, c.target, command, data)
}

// sendRequestTo is sendRequest addressed to an explicit AMS target — used to reach
// another port on the same device (the system service) over this one connection.
func (c *Client) sendRequestTo(ctx context.Context, target AMSAddress, command CommandID, data []byte) ([]byte, error) {
	if c.tx.disconnected.Load() {
		return nil, transportClosed()
	}
	c.tx.activeRequestLock.Lock()
	id := c.tx.currentRequest.Add(1)
	responseCh := make(chan amsReply, 1)
	c.tx.activeRequests[id] = responseCh
	c.tx.activeRequestLock.Unlock()
	defer func() {
		c.tx.activeRequestLock.Lock()
		delete(c.tx.activeRequests, id)
		c.tx.activeRequestLock.Unlock()
	}()
	c.logger.Log(context.Background(), LevelTrace, "encoding packet",
		"command", command, "data", data, "id", id)

	pack, err := c.encodeTo(target, command, data, id)
	if err != nil {
		err = newError(CodeFrameEncodeFailed, "", err)
		logCode(ctx, c.logger, slog.LevelError, CodeFrameEncodeFailed, err, "Error during sendRequest encode")
		return nil, err
	}
	c.tx.chanMu.RLock()
	sendCh := c.tx.sendChannel
	c.tx.chanMu.RUnlock()
	dropped := c.dropped
	// Merge caller ctx with c.requestTimeout. ctx==nil falls back to the
	// Client's own ctx so callers passing context.Background() still get
	// the configured request timeout AND respect Close-driven cancel.
	if ctx == nil {
		ctx = c.ctx
	}
	ctx, cancel := context.WithTimeout(ctx, c.requestTimeout)
	defer cancel()
	select {
	case <-ctx.Done():
		return nil, c.requestAbortedLog(ctx)
	case <-dropped:
		return nil, transportClosed()
	case sendCh <- pack:
	}
	select {
	case <-ctx.Done():
		return nil, c.requestAbortedLog(ctx)
	case <-dropped:
		// The transport died while this request was in flight. Give a reply that
		// is already in the receive pipeline a bounded moment to land before
		// giving up — see droppedResponseGrace.
		grace := time.NewTimer(droppedResponseGrace)
		defer grace.Stop()
		select {
		case reply := <-responseCh:
			return reply.payload()
		case <-grace.C:
			return nil, transportClosed()
		case <-ctx.Done():
			return nil, transportClosed()
		}
	case reply := <-responseCh:
		c.noteRouterReply(reply.amsErr)
		return reply.payload()
	}
}

// mailboxWarnInterval spaces the warnings while a PLC stays overloaded.
const mailboxWarnInterval = time.Minute

// noteRouterReply warns when the PLC's AMS router refuses a request because its
// mailbox is full: the PLC cannot keep up, usually with the notification load.
func (c *Client) noteRouterReply(code ReturnCode) {
	if code != ReturnCodeGlobalInsertMailboxError && code != ReturnCodeRouterMailboxFull {
		return
	}
	if ok, _ := c.gate.every("mailbox", mailboxWarnInterval, time.Now()); !ok {
		return
	}
	logCode(c.ctx, c.logger, slog.LevelWarn, CodeRouterMailboxFull, code,
		"the PLC's AMS router mailbox is full and refused a request; the PLC is not keeping up",
		"detail", "usually too many notifications or too short cycle times for this CPU; "+
			"on small PLCs the router may stay full until the runtime restarts")
}

// requestAbortedLog is requestAborted for a request in flight: a timeout is a
// transport fault, a cancel is the caller's or Close's and logs at Info.
func (c *Client) requestAbortedLog(ctx context.Context) error {
	err := requestAborted(ctx.Err())
	if errors.Is(err, CodeRequestTimeout) {
		logCode(ctx, c.logger, c.transportFaultLevel(), CodeRequestTimeout, ctx.Err(), "sendRequest aborted due to timeout")
		return err
	}
	c.logger.Info("sendRequest aborted due to shutdown")
	return err
}

// queueOverflow warns about a full inbound queue at most once per interval:
// the frames it reports can arrive thousands a second.
func (c *Client) queueOverflow(code Code, msg string, args ...any) {
	ok, held := c.gate.every(string(code), mailboxWarnInterval, time.Now())
	if !ok {
		return
	}
	logCode(c.ctx, c.logger, slog.LevelWarn, code, nil, msg, append(args, "heldBack", held)...)
}

func (c *Client) dispatchNotification(ctx context.Context, handle uint32, ts uint64, content []byte) {
	c.notifyMu.RLock()
	fn := c.notify
	c.notifyMu.RUnlock()
	if fn == nil {
		c.logger.Debug("DeviceNotification dropped (no handler installed)", "handle", handle)
		return
	}
	fn(ctx, handle, ts, content)
}
