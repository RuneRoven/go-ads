package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// randomAMSPort returns a random dynamic-range AMS source port: the PLC keys its
// notification table by {NetID, port, handle}, so a fresh port avoids stale entries.
func randomAMSPort() uint16 {
	const minPort, span = 32768, 49151 - 32768 + 1
	return uint16(minPort + rand.IntN(span)) //nolint:gosec // non-cryptographic port selection
}

// dialTCP honors localBindIP, which pins each Session to its own local IP so the PLC
// sees separate hosts, one TCP slot each (Beckhoff #49/#72). Empty lets the OS pick.
func (sess *Session) dialTCP() (net.Conn, error) {
	if sess.dial != nil {
		return sess.dial()
	}
	dialer := net.Dialer{Timeout: sess.requestTimeout}
	if sess.localBindIP != nil {
		dialer.LocalAddr = &net.TCPAddr{IP: sess.localBindIP}
	}
	conn, err := dialer.Dial("tcp", net.JoinHostPort(sess.ip, strconv.Itoa(sess.port)))
	return conn, coded(CodeTCPDialFailed, "", err)
}

// sessionLifecycle holds context, waitgroup, single-flight reconnect signaling, the FSM
// state with its epoch counter and the retry policy; only Session methods touch it.
type sessionLifecycle struct {
	// parentCtx is NewSession's ctx; ctx, its child, lives until Close and is the
	// parent of every connection's context. All three are set once.
	parentCtx context.Context //nolint:containedctx // NewSession's; set once
	ctx       context.Context //nolint:containedctx // the session's lifetime; set once
	shutdown  context.CancelFunc

	// unservedCooldown pauses reconnects after N dials that connected but got no reply: the router
	// keeps one TCP per host (Beckhoff #85), so redialing sustains the unserved state. Zero = default.
	unservedCooldown time.Duration

	// reconnectAttempts counts dials made by the current reconnect loop. Exposed
	// for tests only.
	reconnectAttempts atomic.Int64

	// toldDrop: a drop during Connect already fired onDisconnect, so the table's
	// report of the same drop does not fire it again.
	toldDrop atomic.Bool

	closedCh   chan struct{}
	closedOnce sync.Once
	// shutdownOnce guards terminal teardown, which has two entry points; gating on winning
	// the FSM transition let the loser skip it, leaving socket, listener and workers up.
	shutdownOnce sync.Once

	// The FSM state plus the epoch counter, the source of truth for closed and reconnecting.
	// epoch bumps on every Connected entry and on cache swaps outside Reloading.
	state sessionFSM

	// Genuine (re)entries into Connected, so the heartbeat watcher drops a silence count for
	// rebuilt subscriptions. Not epoch: it also fires on symbol swaps and would mask a stall.
	connectedGen atomic.Uint64

	autoReconnect              bool
	maxReconnectAttempts       int
	backoffConfig              BackoffConfig
	strictReconnect            bool
	strictReconnectMaxAttempts int
	strictReconnectFailures    int
}

const (
	// flapWindow marks a SEVERE flap: a connection shorter than this counts double, since
	// a PLC resetting us within five seconds will not be helped by retrying soon.
	flapWindow = 5 * time.Second
	// Survival time that counts as stabilized. Must leave no gap with the flap threshold,
	// or a device resetting on a timer stays at the first-tier cooldown forever.
	flapResetWindow = 60 * time.Second
)

// nextFlapCount is pure so its silent failure modes are testable. Under flapWindow counts
// double, under flapResetWindow one, longer resets; no prior Connected flaps only if unserved.
func nextFlapCount(prev int, lastConnected time.Time, now time.Time, servedNothing bool) int {
	if lastConnected.IsZero() {
		if servedNothing {
			return prev + 1
		}
		return prev
	}
	switch elapsed := now.Sub(lastConnected); {
	case elapsed < flapWindow:
		return prev + 2
	case elapsed < flapResetWindow:
		return prev + 1
	default:
		return 0
	}
}

// connectedGen reads the connected-generation counter lock-free; a stale read costs
// one extra heartbeat tick, never a skipped recovery.
func (sess *Session) connectedGen() uint64 {
	return sess.lifecycle.connectedGen.Load()
}

// secret wraps credential strings so String() and slog.LogValuer return "[REDACTED]",
// guarding against Sprintf("%+v", sess) and slog.Any. The public API converts at the boundary.
type secret string

func (s secret) String() string {
	return "[REDACTED]"
}

func (s secret) LogValue() slog.Value {
	return slog.StringValue("[REDACTED]")
}

// Session is the managed wrapper around one ADS *Client: symbol cache, persistent
// notifications, lifecycle FSM, auto-reconnect and route state. It does NOT embed
// *Client -- raw RPCs live on a *Client from Dial.
type Session struct {
	ip   string
	port int

	// optionNotes holds rejected options until NewSession logs them.
	optionNotes []optionNote
	// gate keeps recurring warnings to one per scope or interval; the rest go to Debug.
	gate logGate

	// The PLC's task table, read lazily per connection for the notification
	// cycle warnings; see checkNotificationCycles.
	plcTasksMu sync.Mutex
	plcTasks   plcTasks

	// Underlying RPC client; nil until Connect succeeds. atomic.Pointer so user RPC
	// paths cannot race the publish in Connect / dialAndStart.
	client atomic.Pointer[Client]

	// invokeIDs numbers every request of every connection this session makes.
	invokeIDs atomic.Uint32

	target AMSAddress
	// source is the AMS address stamped on requests; replaced whole, read from any goroutine.
	source      atomic.Pointer[AMSAddress]
	callbackIP  string // IP PLC uses to reach us (for Docker/VPN; set via WithHostIP)
	localBindIP net.IP // Force outbound TCP source IP (multi-session per host; set via WithLocalBindIP). nil = OS default routing.
	// dial replaces the TCP dial when set: tests serve the fake PLC over net.Pipe.
	dial func() (net.Conn, error)

	// symbol cache + data-type table + discovery-mode flags.
	cache *symbolCache

	// Notification state (activeNotifications, notificationConfigs,
	// notificationChannel, lastSubscribeNs).
	notifications *notificationManager

	// Lifecycle: ctx, shutdown, closed signal, published state and epoch.
	lifecycle *sessionLifecycle

	requestTimeout time.Duration
	isLocal        bool

	// peerListenPort, when non-zero, is the TCP port accepting a connection the PLC
	// opens back to us, for devices that answer there. See WithAmsPeerListen.
	peerListenPort int
	peerLn         net.Listener
	// peerWG tracks the accept loop. Not the client's group: closeClient waits that on
	// every reconnect, but this listener lives until Close, so sharing deadlocks the first teardown.
	peerWG sync.WaitGroup
	// peerMu guards peerLn: sync.Once orders only Do callers and Close never calls it;
	// unguarded, Close can read nil, skip the listener and block in peerWG.Wait.
	peerMu      sync.Mutex
	peerStopped bool
	// peerFallbackDisabled turns off the automatic attempt described in
	// tryPeerFallback. See WithoutAmsPeerFallback.
	peerFallbackDisabled bool
	// Inbound connections handed to a Client; non-zero means the device answers on one it
	// opens to us (see forgetPeerRouteHostIfUnused). Atomic: accept loop writes, Connect reads.
	peerConnsAdopted atomic.Int64

	// batchHandlesDisabled turns off SumReadWrite handle batching; see
	// withoutBatchHandleAcquisition.
	batchHandlesDisabled bool

	// Heartbeat: an internal cyclic notification whose silence proves the caller's
	// subscriptions have died. See notificationManager.heartbeatHandle.
	heartbeatInterval time.Duration
	// taskMonitorInterval enables the task statistics check; 0 = off.
	taskMonitorInterval time.Duration
	heartbeatMissed     int
	heartbeatDisabled   bool
	diagOnce            sync.Once
	// WithNotificationSilenceTimeout's value, converted to heartbeatMissed once after the option
	// loop (normalizeHeartbeatOptions); lazy conversion would race the watcher's per-tick read.
	heartbeatSilence time.Duration
	// heartbeatRecovery selects what happens when the heartbeat goes silent. Plain
	// field, written during option application, read by the watcher.
	heartbeatRecovery HeartbeatRecovery

	// stateWatchInterval is how often the runtime-state poller asks the system service;
	// stateWatchDisabled turns it off. Independent of heartbeatCycle().
	stateWatchInterval time.Duration
	stateWatchDisabled bool

	// wg holds the shell and every goroutine it spawns; Close waits for it.
	// Per-connection workers are on the Client's own group.
	wg sync.WaitGroup
	// The shell runs the state tables; it starts on first use and ends at Close.
	shellOnce sync.Once
	sh        atomic.Pointer[shell]
	dialGen   atomic.Uint64 // the conn table's gen of the connection being dialed
	// runtimeView is the runtime table's state and the last ADS state it heard,
	// published by the shell for the gates.
	runtimeView atomic.Uint64
	rtGen       atomic.Uint64 // connections the runtime watch was started on
	// Published by the shell for the subs table's callers.
	subsRequested atomic.Int64  // entries requested and not deleted
	subsGen       atomic.Uint64 // connections a restore was started for
	nextReq       atomic.Uint64 // ids of subs requests
	// The caller's event callback runs on its own goroutine, started on first use.
	callbacksOnce sync.Once
	cbs           atomic.Pointer[callbacks]

	// Online changes, seen through the PLC's counter (TwinCAT 3).
	onlineChange        onlineChangeWatch
	onlineChangeRecheck time.Duration

	// Event callbacks (run in goroutine, must not block)
	onDisconnect func()
	onReconnect  func()
	onEvent      func(Event)

	// Online-change handling (R-SES-011, R-CACHE-013).
	versionStrategy   SymbolVersionStrategy
	versionCallback   func(reason Reason)
	maxReloadAttempts int
	reloadWindow      time.Duration
	reloadInProgress  atomic.Bool
	// reloadOnRun holds a reload that found the PLC outside RUN; the next RUN
	// starts it.
	reloadOnRun atomic.Bool

	// Route registration config (populated by WithRoute / WithForceRouteRegistration).
	route *routeManager

	// targetCheck is the policy for a caller-supplied target NetID that the
	// device disagrees with. Write-once at construction via WithTargetCheck.
	targetCheck TargetCheck

	// routerPort is the UDP port for route registration and identify. Set from
	// AMSEndpoint.RouterPort; 0 means the protocol default.
	routerPort int

	logger *slog.Logger
}

// AMSEndpoint identifies a remote ADS endpoint at the TCP and AMS layers.
// IP+Port locate the TwinCAT runtime over TCP (port 48898 by default);
// AMS is the target AMSAddress carried in every ADS request header.
type AMSEndpoint struct {
	// IP is the host or address of the PLC (or of the NAT that forwards to it).
	IP string
	// Port is the TCP port carrying AMS. Defaults to 48898, TwinCAT's own.
	Port int
	// AMS is the target AMS address. A zero NetID and/or Port is resolved from
	// the device — see NewSession.
	AMS AMSAddress
	// RouterPort is the AMS router's UDP port (default 48899) for route registration
	// and identify. Set it behind NAT, where it cannot be derived from Port.
	RouterPort int
}

// NewSession creates a session targeting remote. No I/O until Connect, except to
// resolve an incomplete remote.AMS over UDP -- the port then follows the TC major
// version, so several runtimes means setting it explicitly. Local NetID and AMS
// port default so sessions cannot collide on the PLC's handle table.
func NewSession(ctx context.Context, remote AMSEndpoint, opts ...SessionOption) (*Session, error) { //nolint:contextcheck // a nil ctx from the caller
	var sess *Session
	if remote.IP == "" {
		return nil, newError(CodeConfigInvalidArgument, "NewSession", fmt.Errorf("remote.IP %q", remote.IP))
	}
	if remote.Port <= 0 {
		remote.Port = 48898 // TwinCAT TCP default
	}
	if remote.RouterPort <= 0 {
		remote.RouterPort = routePort // TwinCAT UDP default
	}
	if ctx == nil {
		ctx = context.Background()
	}
	sessCtx, cancel := context.WithCancel(ctx)
	sess = &Session{
		ip:                  remote.IP,
		port:                remote.Port,
		routerPort:          remote.RouterPort,
		target:              remote.AMS,
		requestTimeout:      5 * time.Second,
		onlineChangeRecheck: defaultOnlineChangeRecheck,
		route:               &routeManager{},
		notifications: &notificationManager{
			activeNotifications: make(map[uint32]activeNotification),
			orphanSeen:          make(map[uint32]time.Time),
		},
		cache: &symbolCache{
			symbols:         map[string]*symbol{},
			onDemandSymbols: map[string]bool{},
		},
		lifecycle: &sessionLifecycle{
			autoReconnect:        true,
			maxReconnectAttempts: 0, // 0 = infinite retries
			backoffConfig:        DefaultBackoffConfig(),
			closedCh:             make(chan struct{}),
			parentCtx:            ctx,
			ctx:                  sessCtx,
			shutdown:             cancel,
		},
		logger: getDefaultLogger(),
	}
	// idempotent: zero state is Constructed already
	sess.lifecycle.state.set(SessionStateConstructed)
	// Online-change defaults (R-SES-011, R-CACHE-013). Applied before opts so
	// callers can override.
	sess.maxReloadAttempts = 3
	sess.reloadWindow = 60 * time.Second
	// Verify a caller-supplied target NetID against the device by default, but
	// only warn on a mismatch — see TargetCheck for why it cannot be an error.
	sess.targetCheck = TargetCheckWarn
	// Default local AMS port: random, so each session presents a distinct AMS source identity
	// (see randomAMSPort). WithLocalAMS overrides it for firewalled or allow-listed deployments.
	sess.setSourceAddr(AMSAddress{Port: randomAMSPort()})
	for _, opt := range opts {
		opt(sess)
	}
	for _, n := range sess.optionNotes {
		logCode(ctx, sess.logger, slog.LevelWarn, n.code, n.err, n.attrs...)
	}
	sess.optionNotes = nil
	sess.normalizeHeartbeatOptions()
	// Look up an omitted target via the router, read from sess.target AFTER the options ran.
	// Never in local mode, where Connect overwrites NetID and IP anyway.
	needsDiscovery := !sess.isLocal &&
		(sess.target.NetID == [6]byte{} || sess.target.Port == 0)
	if needsDiscovery {
		if err := sess.discoverTarget(ctx); err != nil {
			cancel()
			return nil, err
		}
	}
	return sess, nil
}

// discoverTarget fills a missing target NetID or port from the identify response. A wrong
// NetID is the hardest ADS misconfiguration to see: the socket is accepted, every request dropped.
func (sess *Session) discoverTarget(ctx context.Context) error {
	id, err := sess.identify(ctx)
	if err != nil {
		return newError(CodeTargetDiscoveryFailed, "NewSession", fmt.Errorf(
			"set remote.AMS if the device does not answer the identify service: %w", err))
	}
	return sess.applyDiscoveredIdentity(ctx, id)
}

// applyDiscoveredIdentity fills the missing target halves from a probe result; split
// from the round-trip so it is testable without a device.
func (sess *Session) applyDiscoveredIdentity(ctx context.Context, id RemoteIdentity) error {
	if sess.target.NetID == [6]byte{} {
		sess.target.NetID = id.AMS.NetID
	}
	if sess.target.Port == 0 {
		// The port follows the major version; with none reported, a TC3 default would
		// silently address a runtime that may not exist. Refuse and say what to do.
		if id.Major == 0 {
			return newError(CodeTargetDiscoveryFailed, "NewSession", fmt.Errorf(
				"%s (%s) reports no TwinCAT version; set remote.AMS.Port (801 TC2, 851 TC3)",
				sess.ip, id.HostName))
		}
		// Logged because a multi-runtime project needs 811/852/... and must
		// override it.
		sess.target.Port = id.RuntimePort()
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeTargetDiscovered, nil, "host", sess.ip,
		"netID", sess.target.NetIDString(),
		"port", sess.target.Port,
		"hostName", id.HostName,
		"twinCAT", id.Version())
	return nil
}

// targetVerifyTimeout bounds verification, shorter than identifyTimeout because it is optional:
// a silent device must cost a caller who knows the address almost nothing.
const targetVerifyTimeout = time.Second

// verifyTarget compares the device's NetID with the caller's, naming ADS's worst failure
// (socket accepted, requests dropped). Only a mismatch is reported, never an unanswered probe.
func (sess *Session) verifyTarget(ctx context.Context) error {
	verifyCtx, cancel := context.WithTimeout(ctx, targetVerifyTimeout)
	defer cancel()
	id, err := sess.identify(verifyCtx)
	if err != nil {
		// Info, not Debug: the operator needs to know the guard did not run.
		// Silence here would read as "verified" at default log level.
		logCode(ctx, sess.logger, slog.LevelInfo, CodeTargetUnverified, err, "host", sess.ip, "router_port", sess.effectiveRouterPort(),
			"target", sess.target.NetIDString())
		return nil
	}
	return sess.applyTargetCheck(ctx, id)
}

// applyTargetCheck decides what a verification result means. Split from the
// round-trip so the policy is testable without a device.
func (sess *Session) applyTargetCheck(ctx context.Context, id RemoteIdentity) error {
	if id.AMS.NetID == sess.target.NetID {
		sess.logger.Debug("target NetID confirmed by device",
			"host", sess.ip, "netID", sess.target.NetIDString(),
			"hostName", id.HostName, "twinCAT", id.Version())
		return nil
	}
	// A mismatch is usually a stale NetID but also what a routed setup looks like (behind a gateway
	// the wanted NetID is not the responder's); nothing separates them, so the default warns.
	if sess.targetCheck == TargetCheckError {
		return newError(CodeTargetNetIDMismatch, "NewSession", fmt.Errorf("configured %s, %s (%s, TwinCAT %s) reports %s",
			sess.target.NetIDString(), sess.ip, id.HostName, id.Version(), id.AMS.NetIDString()))
	}
	logCode(ctx, sess.logger, slog.LevelWarn, CodeTargetNetIDMismatch, nil, "host", sess.ip, "configured", sess.target.NetIDString(), "reported", id.AMS.NetIDString(), "hostName", id.HostName, "twinCAT", id.Version())
	return nil
}

// Connect returns once the session is Connected; on failure or a done ctx it is
// left Disconnected and may be retried. It may listen on the AMS port: see WithAmsPeerListen.
func (sess *Session) Connect(ctx context.Context) error {
	if sess.isClosed() {
		return errSessionClosed
	}
	return sess.connCall(ctx, connKindConnect)
}

// connectDial is Connect's dial: the inbound listener when asked for, the
// target check, the socket, the source address and the workers.
func (sess *Session) connectDial(ctx context.Context, gen uint64) error {
	local := sess.isLocal
	// Before dialing: some devices answer only on a connection they open to us, so the
	// listener must be up before the first request. See WithAmsPeerListen.
	if sess.peerListenPort != 0 {
		if lerr := sess.startPeerListener(); lerr != nil { //nolint:contextcheck // the peer listener outlives this call; it ends with the session
			return lerr
		}
	}
	if local {
		// Keep a caller-supplied NetID: a usermode runtime on this host has its own
		// NetID behind the local router, distinct from the system's 127.0.0.1.1.1.
		if sess.target.NetID == [6]byte{} {
			sess.target.NetID = [6]byte{127, 0, 0, 1, 1, 1}
		}
		sess.ip = "127.0.0.1"
	}
	// Check the target NetID before spending a dial. Skipped in local mode, where the
	// target was just overwritten with the loopback NetID.
	if !local && sess.targetCheck != TargetCheckOff {
		if verr := sess.verifyTarget(ctx); verr != nil {
			return verr
		}
	}
	sess.dialGen.Store(gen)
	tcpConn, err := sess.dialTCP()
	if err != nil {
		// Warn: the error is also returned and the session stays retryable (the deferred
		// rollback restores Disconnected), so this is transient, not human-only.
		logCode(ctx, sess.logger, slog.LevelWarn, CodeTCPDialFailed, err, "ip", sess.ip, "port", sess.port)
		return err
	}
	// Aggressive keepalive (Idle 3s, Interval 2s, Count 5) declares a dead connection after ~13s,
	// so cable unplugs trigger reconnect; TCP-level, so slow notification data is unaffected.
	configureKeepAlive(tcpConn)
	logCode(ctx, sess.logger, slog.LevelInfo, CodeTCPConnected, nil, "local", tcpConn.LocalAddr().String(),
		"remote", tcpConn.RemoteAddr().String())
	if err := sess.deriveSource(ctx, tcpConn); err != nil {
		_ = tcpConn.Close() // nothing else holds it yet
		return err
	}
	sess.logAddressing(ctx)
	sess.publishWiredClient(tcpConn)
	sess.bindKnownPeer(ctx)
	if local {
		return sess.localHandshake(ctx)
	}
	return nil
}

// deriveSource sets an all-zero source NetID from the local IP (or WithHostIP's)
// and warns when TCP and UDP leave from different IPs (NAT, Docker, VPN).
func (sess *Session) deriveSource(ctx context.Context, tcpConn net.Conn) error {
	src := sess.sourceAddr()
	if src.NetID != [6]byte{} {
		return nil
	}
	localAddr, ok := tcpConn.LocalAddr().(*net.TCPAddr)
	if !ok {
		return newError(CodeInternalInvariant, "", fmt.Errorf("local address type %T", tcpConn.LocalAddr()))
	}
	ip := localAddr.IP.To4()
	if ip == nil {
		return nil
	}
	// With callbackIP (WithHostIP) set, derive the source NetID from it so AMS headers match
	// the PLC's registered route; on multi-homed hosts the TCP source IP can differ.
	if cbIP := net.ParseIP(sess.callbackIP).To4(); cbIP != nil {
		ip = cbIP
	}
	src.NetID = [6]byte{ip[0], ip[1], ip[2], ip[3], 1, 1}
	sess.setSourceAddr(src)
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSourceNetIDDerived, nil, "netid", src.NetIDString())
	if sess.callbackIP == "" {
		sess.checkSourceIPs(ctx, ip)
	}
	return nil
}

// checkSourceIPs warns when the UDP route answers would leave from another IP
// than the TCP connection, which the PLC's route then does not match.
func (sess *Session) checkSourceIPs(ctx context.Context, tcpIP net.IP) {
	dialer := net.Dialer{Timeout: 2 * time.Second}
	udpConn, err := dialer.DialContext(ctx, "udp4", net.JoinHostPort(sess.ip, strconv.Itoa(sess.effectiveRouterPort())))
	if err != nil {
		return
	}
	udpAddr, ok := udpConn.LocalAddr().(*net.UDPAddr)
	_ = udpConn.Close() // only its local address was wanted
	if !ok {
		return
	}
	if udpIP := udpAddr.IP.To4(); udpIP != nil && !tcpIP.Equal(udpIP) {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeRouteSourceIPMismatch, nil, "tcpIP", tcpIP.String(), "udpIP", udpIP.String())
	}
}

// logAddressing logs the AMS addresses the session uses, which may differ from
// the TCP ones. In a container the PLC routes to the post-NAT UDP source IP.
func (sess *Session) logAddressing(ctx context.Context) {
	sourceAddr := sess.sourceAddr() // under its lock: a rival localHandshake may write it
	sourceIP := sourceAddr.NetID
	if sess.callbackIP == "" && isRunningInContainer() {
		logCode(ctx, sess.logger, slog.LevelInfo, CodeSourceContainerNetID, nil, "netidIP", fmt.Sprintf("%d.%d.%d.%d", sourceIP[0], sourceIP[1], sourceIP[2], sourceIP[3]))
	}
	routeHostIP := sess.callbackIP
	if routeHostIP == "" {
		routeHostIP = fmt.Sprintf("%d.%d.%d.%d (from NetID, PLC will use UDP source IP)", sourceIP[0], sourceIP[1], sourceIP[2], sourceIP[3])
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSessionAddressing, nil, "sourceNetID", sourceAddr.NetIDString(),
		"routeHostIP", routeHostIP,
		"target", sess.target.String())
}

// bindKnownPeer listens before probing a device known to answer on its own
// connection; otherwise each session pays ~18 s of probe and activation.
func (sess *Session) bindKnownPeer(ctx context.Context) {
	if sess.peerFallbackDisabled || !isKnownPeerRouteHost(sess.peerRouteCacheKey()) {
		return
	}
	if err := sess.startPeerListener(); err != nil { //nolint:contextcheck // the peer listener outlives this call; it ends with the session
		// Warn: a port conflict an operator must resolve (usually a local TwinCAT router
		// owning 48898); it must not be swallowed.
		logCode(ctx, sess.logger, slog.LevelWarn, CodeRoutePeerListenFailed, err, "host", sess.ip)
		return
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeRoutePeerListenFirst, nil, "host", sess.ip)
}

// connectRoute probes the route, registers it if missing and reads the symbol
// version, falling back to the peer route (see WithAmsPeerListen).
func (sess *Session) connectRoute(ctx context.Context, resume routeResume) error {
	// A successful route-activation probe already carries the symbol version, so
	// track whether we have one and skip the duplicate read further down.
	var symbolVersion uint8
	haveVersion := false
	if !sess.route.shouldSkip() {
		var err error
		symbolVersion, haveVersion, err = sess.routeOnConnect(ctx, resume)
		if err != nil {
			return err
		}
	}
	if !haveVersion {
		var err error
		symbolVersion, haveVersion, err = sess.versionOnConnect(ctx)
		if err != nil {
			return err
		}
	}
	if haveVersion {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = symbolVersion
		sess.cache.lock.Unlock()
	}
	// From here the runtime state is polled. Connect still succeeds against a
	// runtime in CONFIG; the poll lets the symbol calls say so.
	sess.startRuntimeStateWatch() //nolint:contextcheck // the shell goroutine outlives this call; it ends with the session
	return nil
}

// routeOnConnect probes first and registers only a missing route; after that
// the PLC may drop the connection, so a fresh one waits for the route.
func (sess *Session) routeOnConnect(ctx context.Context, resume routeResume) (uint8, bool, error) {
	if resume.Phase != routePhaseActivate {
		registered, err := sess.ensureRouteOnConnect(ctx, resume)
		if _, redial := asRouteRedial(err); redial {
			return 0, false, err // the conn table dials; the step resumes on the new connection
		}
		if err != nil {
			// WithRoute is explicit: swallowing this leaves later commands failing with TargetNotFound
			// on a "successful" connection. The table closes the published Client.
			return 0, false, coded(CodeRouteRegisterFailed, "Connect", err)
		}
		if !registered {
			return 0, false, nil
		}
		sess.lifecycle.reconnectAttempts.Add(1)
		sess.logger.Debug("route registered; reconnecting before waiting for it to be served")
		return 0, false, &routeRedial{Phase: routePhaseActivate, Since: time.Now(), Free: true, Err: errRouteRegistered}
	}
	// Do not report success until the PLC serves the new route, or Connect works but the
	// session times out.
	version, err := sess.awaitRouteActive(ctx, resume.Deadline)
	if _, redial := asRouteRedial(err); redial {
		return 0, false, err
	}
	if err == nil {
		// The ordinary probe worked: no inbound listener needed (forgetPeerRouteHostIfUnused).
		return version, true, nil
	}
	if errors.Is(err, CodeRuntimeNotRunning) {
		// The route works; the runtime does not. The state poll and the symbol-call gates carry on.
		return 0, false, nil
	}
	// A device answering on a connection IT opens cannot pass this probe however healthy
	// the route is (replies go to the other socket); try the fallback before condemning it.
	rescued, ferr := sess.tryPeerFallback(ctx)
	if rescued {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeRoutePeerRoute, nil, "host", sess.ip)
		return 0, false, nil
	}
	if ferr != nil {
		err = errors.Join(err, ferr)
	}
	return 0, false, coded(CodeRouteRegisterFailed, "Connect", err)
}

// versionOnConnect reads the symbol version for change detection. A refusal is
// tolerated (TC2 can refuse it while alive); total silence is not.
func (sess *Session) versionOnConnect(ctx context.Context) (uint8, bool, error) {
	version, err := sess.client.Load().GetSymbolVersion(ctx)
	switch {
	case err == nil:
		return version, true, nil
	case isTransportClosed(err):
		// Link died mid-connect: reporting success hands back a dead session. The code of the
		// RETURNED error carries the addressing hint, chosen by whether any frame ever arrived.
		verdict := CodeRouteNotServed
		if c := sess.client.Load(); c != nil && c.wasEstablished() {
			verdict = CodeTCPDroppedEstablished
		}
		return 0, false, newError(verdict, "Connect", err)
	case isUnservedError(err):
		// Second opinion before condemning the link: ReadState is universally supported, so
		// silence on it too means the device is not talking to us.
		if _, serr := sess.client.Load().ReadState(ctx); isUnservedError(serr) {
			// Total silence; the device may answer on a connection it opens to us.
			if rescued, ferr := sess.tryPeerFallback(ctx); !rescued {
				return 0, false, errors.Join(newError(CodeRouteSilent, "Connect", err), ferr)
			}
			return 0, false, nil
		}
		sess.logger.Debug("could not read symbol version during connect, but the PLC is answering", "error", err)
	default:
		sess.logger.Debug("could not read symbol version during connect", "error", err)
	}
	return 0, false, nil
}

// connectSettle reads the runtime state once before Connect returns, so the
// first symbol call already has evidence.
func (sess *Session) connectSettle(ctx context.Context) {
	if state, serr := sess.readRuntimeState(ctx, true); serr != nil {
		sess.logger.Debug("could not read the runtime state from the system service at connect", "error", serr)
	} else if state != ADSStateRun {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeRuntimeNotRunning, nil, "state", uint16(state))
	}
}

// routeProbeRetryDelay separates the first probe and the redial-retry, giving the PLC time to
// release the TCP slot of a just-closed connection from this IP (~500ms suffices on TC3 4024).
const routeProbeRetryDelay = 500 * time.Millisecond

const (
	// How long a probe failure counts as a briefly deaf router, not a missing route, and the
	// identify retry interval within it. ~8s of silence seen after a restart; 20s leaves margin.
	routerAwakePoll = 1 * time.Second
	// How long to re-probe a live router before concluding the route is missing: one probe
	// failed at 1.6s and succeeded 36s later with nothing registered.
	routeProbeGrace = 30 * time.Second
)

// var, not const: tests shorten it rather than waiting out the real grace.
var routerDeafGrace = 20 * time.Second

// awaitRouterAwake waits until the router answers identify, else CodeRouterUnresponsive after
// routerDeafGrace. Identify needs no route or slot; silence means the router serves nobody.
func (sess *Session) awaitRouterAwake(ctx context.Context) error {
	deadline := time.Now().Add(routerDeafGrace)
	for attempt := 1; ; attempt++ {
		probeCtx, cancel := context.WithTimeout(ctx, routerAwakePoll)
		_, err := sess.identify(probeCtx)
		cancel()
		if err == nil {
			if attempt > 1 {
				logCode(ctx, sess.logger, slog.LevelInfo, CodeRouterAnsweringAgain, nil, "waited", time.Since(deadline.Add(-routerDeafGrace)).Round(time.Second))
			}
			return nil
		}
		if ctx.Err() != nil {
			return newError(CodeRequestCancelled, "awaitRouterAwake", ctx.Err())
		}
		if time.Now().After(deadline) {
			return newError(CodeRouterUnresponsive, "", fmt.Errorf("no identify answer in %v", routerDeafGrace))
		}
		if attempt == 1 {
			logCode(ctx, sess.logger, slog.LevelInfo, CodeRouterWaiting, err, "grace", routerDeafGrace)
		}
		select {
		case <-time.After(routerAwakePoll):
		case <-ctx.Done():
			return newError(CodeRequestCancelled, "awaitRouterAwake", ctx.Err())
		}
	}
}

// ensureRouteOnConnect probes and registers a missing route; true means the caller reconnects.
// A transport probe failure redials instead of registering: a slot conflict looks like no route.
func (sess *Session) ensureRouteOnConnect(ctx context.Context, resume routeResume) (bool, error) {
	if sess.isClosed() {
		return false, errSessionClosed
	}

	// Disarm ondrop for the whole call: an RST during the probe is normal for a missing route and
	// would spawn a Reconnect racing AddRoute/redial. defer re-arms; beginHandshake quiets faults.
	if oldClient := sess.client.Load(); oldClient != nil {
		oldClient.SetOnDrop(nil)
		oldClient.beginHandshake()
	}
	defer func() {
		if c := sess.client.Load(); c != nil {
			c.endHandshake()
			sess.armDrop(c)
		}
	}()

	var probeErr error
	if resume.Phase == routePhaseProbe {
		// The table redialed for us: probe again while the grace lasts.
		_, probeErr = sess.probeRouteVersion(ctx)
		if probeErr == nil {
			logCode(ctx, sess.logger, slog.LevelInfo, CodeRouteExists, nil)
			sess.route.routeProbeFailures.Store(0)
			return false, nil
		}
		if isTransportDead(probeErr) && time.Now().Before(resume.Deadline) {
			return false, &routeRedial{Phase: routePhaseProbe, Since: time.Now(), Err: probeErr}
		}
	} else {
		first, err := sess.firstRouteProbe(ctx)
		if first.decided || err != nil {
			return first.registered, err
		}
		probeErr = first.probeErr
	}

	// Definite probe failure → register, unless this session did so recently.
	sess.route.routeProbeFailures.Add(1)
	if !sess.route.mayRegister() {
		sess.logger.Debug("route probe failed but this session already registered the route; not registering again",
			"error", probeErr)
		return false, nil
	}
	sess.logger.Debug("route probe failed, registering route", "error", probeErr)
	if err := sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
		return false, err
	}
	sess.route.markRegistered()
	return true, nil
}

// firstProbe is firstRouteProbe's verdict: decided (forced registration, route
// present, deaf router, redial), or not with the probe's failure.
type firstProbe struct {
	decided, registered bool
	probeErr            error
}

// firstRouteProbe is the first probe on a connection.
func (sess *Session) firstRouteProbe(ctx context.Context) (firstProbe, error) {
	if sess.route.forceRouteRegistration {
		sess.logger.Debug("registering route (force mode)")
		err := sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password))
		if err == nil {
			sess.route.markRegistered()
		}
		return firstProbe{decided: true, registered: err == nil}, err
	}
	_, probeErr := sess.probeRouteVersion(ctx)
	if probeErr == nil {
		logCode(ctx, sess.logger, slog.LevelInfo, CodeRouteExists, nil)
		sess.route.routeProbeFailures.Store(0)
		return firstProbe{decided: true}, nil
	}
	if sess.isClosed() {
		return firstProbe{decided: true}, newError(CodeSessionClosed, "ensureRouteOnConnect", nil)
	}
	if !isTransportDead(probeErr) {
		return firstProbe{probeErr: probeErr}, nil
	}
	// A dead transport looks exactly like a missing route, and registering on it evicts sibling
	// TCPs (Beckhoff #49). A deaf router answers neither, so wait for it first.
	if awakeErr := sess.awaitRouterAwake(ctx); awakeErr != nil {
		return firstProbe{decided: true}, awakeErr
	}
	// The router is alive, so the route is intact and only the TCP path fails: re-probe
	// for the grace on fresh connections instead of re-registering.
	sess.logger.Debug("route probe failed at transport layer; retrying rather than registering a route the PLC may already hold",
		"error", probeErr, "delay", routeProbeRetryDelay, "grace", routeProbeGrace)
	return firstProbe{decided: true}, &routeRedial{Phase: routePhaseProbe, Since: time.Now(), Err: probeErr}
}

// Route activation: the router acks AddRoute before it serves it, dropping requests silently
// until then. Re-probe until it answers; the ceiling is generous as only a dead route pays it.
const (
	defaultRouteActivationTimeout = 10 * time.Second
	routeActivationPollDelay      = 250 * time.Millisecond
	minRouteActivationProbe       = 500 * time.Millisecond
	maxRouteActivationProbe       = 2 * time.Second

	// Caps TCP connections per activation window: uncapped, ~40 sockets in 11s each evicted its
	// predecessor, as the router keeps one TCP per host (Beckhoff #49).
	maxRouteActivationRedials = 3
	// redialBackoffBase/Max bound the wait between redials. The wait precedes the redial so the
	// PLC can release the previous connection's slot (see awaitRouteActive).
	redialBackoffBase = 250 * time.Millisecond
	redialBackoffMax  = 2 * time.Second
)

// redialBackoff returns the wait before the nth redial (n=0 first): 250ms, 500ms, 1s, then flat.
// Pure so the rate is testable.
func redialBackoff(n int) time.Duration {
	if n < 0 {
		n = 0
	}
	if n > maxFailureBackoffShift {
		n = maxFailureBackoffShift
	}
	d := redialBackoffBase << n
	if d > redialBackoffMax || d <= 0 {
		return redialBackoffMax
	}
	return d
}

// isTransportDead reports whether the connection is gone, as opposed to a request
// that failed on one that still works (a timeout): only a redial helps then.
func isTransportDead(err error) bool {
	if err == nil {
		return false
	}
	return isTransportClosed(err) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNRESET)
}

// routeActivationTotal is the activation window the conn table caps redials by.
func (sess *Session) routeActivationTotal() time.Duration {
	if sess.route == nil {
		return defaultRouteActivationTimeout
	}
	total, _ := sess.routeActivationBudget()
	return total
}

// routeActivationBudget returns the total wait and the per-probe timeout derived from it, so a
// shortened total stays coherent: a larger fixed probe timeout would let one attempt overrun.
func (sess *Session) routeActivationBudget() (time.Duration, time.Duration) {
	var total time.Duration
	var probe time.Duration
	total = sess.route.activationTimeout
	if total <= 0 {
		total = defaultRouteActivationTimeout
	}
	probe = total / 4
	if probe < minRouteActivationProbe {
		probe = minRouteActivationProbe
	}
	if probe > maxRouteActivationProbe {
		probe = maxRouteActivationProbe
	}
	return total, probe
}

// defaultStateWatchInterval is how often the runtime-state poller runs. Fixed, not derived
// from the heartbeat cycle, or a slow heartbeat would stale the CONFIG gate.
const defaultStateWatchInterval = 5 * time.Second

// stateWatchCycle is the runtime-state poll interval: the configured one, or
// defaultStateWatchInterval.
func (sess *Session) stateWatchCycle() time.Duration {
	if sess.stateWatchInterval > 0 {
		return sess.stateWatchInterval
	}
	return defaultStateWatchInterval
}

// identify asks the PLC's AMS router who it is over the session's own path: its
// bound source address and the router port it was given.
func (sess *Session) identify(ctx context.Context) (RemoteIdentity, error) {
	return identifyRemoteFrom(ctx, sess.logger, sess.localBindIP, sess.ip, sess.effectiveRouterPort())
}

// effectiveRouterPort is the UDP router port, defaulting for a Session built without
// NewSession (test helpers).
func (sess *Session) effectiveRouterPort() int {
	if sess.routerPort > 0 {
		return sess.routerPort
	}
	return routePort
}

// currentLifecycleCtx returns the live connection's context, or the session's
// between connections; work for one connection ends with it.
func (sess *Session) currentLifecycleCtx() context.Context {
	if c := sess.client.Load(); c != nil && c.ctx.Err() == nil {
		return c.ctx
	}
	return sess.lifecycle.ctx
}

// waitDuringActivation sleeps honoring three stop signals. The third matters: Connect's ctx
// is the caller's and Close does not cancel it.
func (sess *Session) waitDuringActivation(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-sess.lifecycle.closedCh:
		return newError(CodeSessionClosed, "waitDuringActivation", nil)
	case <-ctx.Done():
		return newError(CodeRequestCancelled, "waitDuringActivation", ctx.Err())
	}
}

// redialForRoute replaces the socket for a route step that asked for one (only the conn
// table dials). ondrop stays off: the route step re-arms it when it ends.
func (sess *Session) redialForRoute(ctx context.Context, gen uint64) error {
	sess.dialGen.Store(gen)
	if err := sess.dialAndStart(ctx); err != nil {
		return err
	}
	if c := sess.client.Load(); c != nil {
		c.SetOnDrop(nil)
	}
	return nil
}

// awaitRouteActive re-probes after registering until one round-trips, until deadline (zero: a
// fresh window). A dead transport asks the conn table for a fresh connection.
func (sess *Session) awaitRouteActive(ctx context.Context, deadline time.Time) (uint8, error) {
	if c := sess.client.Load(); c != nil {
		c.SetOnDrop(nil)
		c.beginHandshake()
	}
	defer func() {
		if c := sess.client.Load(); c != nil {
			c.endHandshake()
			sess.armDrop(c)
		}
	}()

	total, probeTimeout := sess.routeActivationBudget()
	if deadline.IsZero() {
		deadline = time.Now().Add(total)
	}
	var lastErr error
	for attempt := 1; ; attempt++ {
		if sess.isClosed() {
			return 0, newError(CodeSessionClosed, "awaitRouteActive", nil)
		}
		if err := ctx.Err(); err != nil {
			return 0, coded(CodeRouteActivationFailed, "awaitRouteActive", err)
		}
		probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
		version, err := sess.probeRouteVersion(probeCtx)
		cancel()
		lastErr = err
		if lastErr == nil {
			sess.route.routeProbeFailures.Store(0)
			if attempt > 1 {
				logCode(ctx, sess.logger, slog.LevelInfo, CodeRouteActive, nil, "probeAttempts", attempt)
			}
			return version, nil
		}
		// The probe reads the symbol version off the RUNTIME port, absent in CONFIG. Ask the system
		// service: if it answers, the route is served and only the runtime is missing, so wait.
		stateCtx, stateCancel := context.WithTimeout(ctx, probeTimeout)
		state, serr := sess.readRuntimeState(stateCtx, false)
		stateCancel()
		if serr == nil && state != ADSStateRun {
			sess.route.routeProbeFailures.Store(0)
			logCode(ctx, sess.logger, slog.LevelWarn, CodeRuntimeNotRunning, nil, "state", uint16(state), "probeAttempts", attempt)
			// CodeRuntimeNotRunning, not (0, nil): the route is proven but no version was read, and a
			// fake 0 disables online-change detection and skips the liveness block.
			return 0, newError(CodeRuntimeNotRunning, "", fmt.Errorf("route is served; ADS state %d", uint16(state)))
		}
		if !time.Now().Before(deadline) {
			break
		}
		if isTransportDead(lastErr) {
			// Polling a dead socket spins; the table decides whether the window has a redial left.
			sess.logger.Debug("route not served by PLC yet and the transport is gone; asking for a redial",
				"attempt", attempt, "error", lastErr)
			return 0, &routeRedial{Phase: routePhaseActivate, Since: deadline.Add(-total), Err: lastErr}
		}
		sess.logger.Debug("route not served by PLC yet, re-probing",
			"attempt", attempt, "error", lastErr, "delay", routeActivationPollDelay)
		if err := sess.waitDuringActivation(ctx, routeActivationPollDelay); err != nil {
			return 0, err
		}
	}
	return 0, newError(CodeRouteActivationFailed, "", fmt.Errorf("route %q, %v: %w", sess.route.name, total, lastErr))
}

// probeRouteVersion sends GetSymbolVersion to verify the PLC accepts our source NetID. The
// round-trip proves the route; the version is a free by-product.
func (sess *Session) probeRouteVersion(ctx context.Context) (uint8, error) {
	return sess.client.Load().GetSymbolVersion(ctx)
}

// handleStaleDetection runs the online-change strategy for an R-CACHE-009 code; true if handled.
// Callback is async (R-SES-007). Ignore keeps the error, Close ends it, AutoReload reloads.
func (sess *Session) handleStaleDetection(ctx context.Context, rc ReturnCode) (bool, Reason) {
	var stale bool
	var reason Reason
	stale, reason = detectStaleCache(rc)
	if !stale {
		return false, ""
	}
	// One online change fails every request in flight with the same code.
	level := slog.LevelDebug
	if ok, _ := sess.gate.every("staleCache", orphanReportInterval, time.Now()); ok {
		level = slog.LevelWarn
	}
	logCode(ctx, sess.logger, level, CodeSymbolStaleDetected, rc, "reason", reason, "strategy", sess.versionStrategy)
	switch sess.versionStrategy {
	case SymbolVersionIgnore:
		// Mark all active handles stale: each next sample carries Update.Stale=true with this
		// reason. The original error still surfaces to the calling op via errors.As.
		sess.markAllHandlesStale(reason)
		sess.tellVersion(reason)
	case SymbolVersionClose:
		sess.tellVersion(reason)
		go sess.closeOnStaleDetection(ctx, reason)
	case SymbolVersionAutoReload:
		// CAS gates both the reload goroutine AND the callback so N concurrent triggers fire
		// one callback total (R-SES-011 "once per detection").
		if sess.reloadInProgress.CompareAndSwap(false, true) {
			sess.tellVersion(reason)
			sess.startAutoReload(reason) //nolint:contextcheck // the reload outlives the call that detected the change
		}
	default:
	}
	return true, reason
}

// markSymbolStale flags handle h's next sample as Update.Stale=true with Update.Reason=reason.
// One-shot: consumed on first delivery via consumeStaleFlag (R-NOT-017).
func (sess *Session) markSymbolStale(handle uint32, reason Reason) {
	m := sess.notifications
	m.lock.Lock()
	defer m.lock.Unlock()
	if e, ok := m.activeNotifications[handle]; ok {
		e.stale = reason
		m.activeNotifications[handle] = e
	}
}

// consumeStaleFlag returns the pending stale reason for handle h and
// clears the entry. Returns ("", false) if no pending flag (R-NOT-017).
func (sess *Session) consumeStaleFlag(handle uint32) (Reason, bool) {
	m := sess.notifications
	m.lock.Lock()
	defer m.lock.Unlock()
	e, ok := m.activeNotifications[handle]
	if !ok || e.stale == "" {
		return "", false
	}
	r := e.stale
	e.stale = ""
	m.activeNotifications[handle] = e
	return r, true
}

// markAllHandlesStale flags every active handle's next sample. Nil-guarded for
// bare Session{} literals in tests.
func (sess *Session) markAllHandlesStale(reason Reason) {
	if sess.notifications == nil {
		return
	}
	m := sess.notifications
	m.lock.Lock()
	defer m.lock.Unlock()
	for h, e := range m.activeNotifications {
		e.stale = reason
		m.activeNotifications[h] = e
	}
}

// closeOnStaleDetection ends the session under SymbolVersionClose in its own goroutine so the
// calling Read/Write does not block. Fires onDisconnect before Close so observers see it.
func (sess *Session) closeOnStaleDetection(ctx context.Context, reason Reason) {
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolStaleClose, nil, "reason", reason)
	if !sess.isClosed() {
		sess.tellDisconnect()
	}
	if err := sess.closeWith(context.WithoutCancel(ctx)); err != nil {
		logCode(ctx, sess.logger, slog.LevelError, CodeSessionCloseFailed, err)
	}
}

// reloadCap is the sliding-window cap on auto-reloads (R-CACHE-013).
type reloadCap struct{ attempts []time.Time }

// try prunes attempts outside window, records one at now and returns true;
// false when max are in the window: the caller degrades to Ignore.
func (r *reloadCap) try(now time.Time, maxAttempts int, window time.Duration) bool {
	cutoff := now.Add(-window)
	pruned := r.attempts[:0]
	for _, t := range r.attempts {
		if t.After(cutoff) {
			pruned = append(pruned, t)
		}
	}
	r.attempts = pruned
	if len(r.attempts) >= maxAttempts {
		return false
	}
	r.attempts = append(r.attempts, now)
	return true
}

// startAutoReload hands a stale detection to the shell without waiting: the
// caller may be the reader or the shell itself.
func (sess *Session) startAutoReload(reason Reason) {
	sh := sess.sh.Load()
	if sh == nil || !sh.trySend(shellMsg{do: func(sh *shell) { sh.autoReload(reason) }}) {
		sess.reloadInProgress.Store(false) // a later detection asks again
	}
}

// autoReload asks the conn table for a reload as a check. Capped (R-CACHE-013):
// past the cap it degrades to Ignore.
func (sh *shell) autoReload(reason Reason) {
	sess := sh.sess
	if sess.parkReloadOutsideRun(context.Background()) {
		sess.reloadInProgress.Store(false)
		return
	}
	if !sh.reloads.try(time.Now(), sess.maxReloadAttempts, sess.reloadWindow) {
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSymbolReloadCapExhausted, nil, "reason", reason, "max", sess.maxReloadAttempts, "window", sess.reloadWindow)
		sess.markAllHandlesStale(reason) // what Ignore does: the next samples carry the flag
		sess.tellVersion(ReasonReloadCapExhausted)
		sess.reloadInProgress.Store(false)
		return
	}
	kick(sh.staleKick)
}

// staleSnapshot is what an auto-reload found in use before it dropped every
// handle; its retries compare the same list.
type staleSnapshot struct {
	inUse     []symbolInUse
	types     map[string]SymbolUploadDataType
	fullTable bool
}

// autoReloadPass is one pass of an auto-reload run by the conn table, on the
// snapshot the shell took when the reload began.
func (sess *Session) autoReloadPass(ctx context.Context, snap *staleSnapshot) error {
	if snap == nil {
		return nil
	}
	if _, err := sess.checkSymbolsInUse(ctx, snap.inUse, snap.types, snap.fullTable); err != nil {
		if sess.parkReloadOutsideRun(ctx) {
			return errReloadParked
		}
		return err
	}
	return nil
}

// newStaleSnapshot flags samples, moves the epoch and drops every handle at once, as a
// dead number can return for another variable (R-CACHE-004). Runs on the shell.
func (sess *Session) newStaleSnapshot(requested []string) *staleSnapshot {
	sess.markAllHandlesStale(ReasonReloadInProgress)
	logCode(context.Background(), sess.logger, slog.LevelInfo, CodeSymbolReloadStarted, nil)
	sess.bumpEpoch()
	inUse, types, fullTable := sess.symbolsInUse(requested)
	sess.cache.lock.Lock()
	zeroOldSymbolHandles(sess.cache.symbols)
	sess.cache.lock.Unlock()
	return &staleSnapshot{inUse: inUse, types: types, fullTable: fullTable}
}

// parkReloadOutsideRun defers the reload to the next RUN when the PLC is known
// to be elsewhere: outside RUN the runtime port is gone and every lookup fails.
func (sess *Session) parkReloadOutsideRun(ctx context.Context) bool {
	if st, known := sess.knownRuntimeState(); !known || st == ADSStateRun {
		return false
	}
	sess.reloadOnRun.Store(true)
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolReloadWaitingRun, nil)
	return true
}

// reloadSymbolsAndResubscribe re-runs discovery after an online change, then
// has every subscription released and added again.
func (sess *Session) reloadSymbolsAndResubscribe(ctx context.Context) error {
	// In the session's own discovery mode: a full upload for a session that
	// loaded the table, the names in use for one that resolves on demand.
	if err := sess.reloadSymbols(ctx); err != nil {
		sess.emit(Event{Kind: EventSymbolsReloaded, Err: newError(CodeSymbolReloadFailed, "reloading symbols", err)})
		return coded(CodeSymbolReloadFailed, "reload", err)
	}
	sess.subscriptionsChanged(ctx, nil, true)
	sess.emit(Event{Kind: EventSymbolsReloaded})
	return nil
}

// markClosed closes the closedCh signal channel exactly once. Safe for
// concurrent invocation from Close() and from Reconnect-exhaustion path.
func (sess *Session) markClosed() {
	sess.lifecycle.closedOnce.Do(func() {
		close(sess.lifecycle.closedCh)
	})
}

// releasePLCResources frees notifications, and symbol handles on a live transport (stranded
// ones are harmless). Notifications are freed even disconnected: the PLC keys them by NetID.
func (sess *Session) releasePLCResources(wasDisconnected bool) {
	// Terminal, so no need to quiesce dispatch. Takes the heartbeat with it, which
	// is why Close no longer releases that separately.
	handles := sess.takeNotificationHandles()
	// The online-change counter's registration goes too, or the PLC is left to
	// clean it up after the socket closes.
	if h := sess.onlineChange.notif.Swap(0); h != 0 {
		handles = append(handles, h)
	}
	if len(handles) > 0 {
		deleted := sess.bestEffortDeleteNotifications(sess.currentLifecycleCtx(), handles)
		sess.logger.Debug("releasePLCResources: best-effort notification cleanup",
			"requested", len(handles), "deleted", deleted,
			"wasDisconnected", wasDisconnected)
	}

	if wasDisconnected {
		sess.logger.Debug("already disconnected, skipping handle cleanup")
		return
	}
	// Collect symbol handles under lock, then release without holding the lock.
	sess.cache.lock.Lock()
	symHandles := make([]uint32, 0, len(sess.cache.symbols)+1)
	if h := sess.onlineChange.symHandle.Swap(0); h != 0 {
		symHandles = append(symHandles, h)
	}
	for _, symbol := range sess.cache.symbols {
		if symbol.Handle != 0 {
			symHandles = append(symHandles, symbol.Handle)
		}
	}
	sess.cache.lock.Unlock()

	if len(symHandles) == 0 || sess.isDisconnected() {
		return
	}
	// In sum writes; a PLC that stops answering costs Close one timeout.
	released, err := sess.client.Load().releaseHandles(sess.currentLifecycleCtx(), symHandles)
	switch {
	case err != nil:
		logCode(sess.lifecycle.ctx, sess.logger, slog.LevelWarn, CodeSessionCloseReleaseCut, err, "released", released, "remaining", len(symHandles)-released)
	case released < len(symHandles):
		logCode(sess.lifecycle.ctx, sess.logger, slog.LevelWarn, CodeNotifReleasePartial, nil, "released", released, "refused", len(symHandles)-released)
	default:
		sess.logger.Debug("releasePLCResources: symbol handles released", "released", released)
	}
}

// shutdownTransport is the non-blocking half of teardown: release PLC resources, stop the
// listener, cancel, close sockets, so workers return on their own. Runs once per session.
func (sess *Session) shutdownTransport(wasDisconnected bool) {
	sess.lifecycle.shutdownOnce.Do(func() {
		// Stop accepting inbound PLC connections before tearing the transport down,
		// so the accept loop cannot hand one to a Client that is going away.
		sess.stopPeerListener()
		// releasePLCResources collects the heartbeat along with the caller's handles
		// (see takeNotificationHandles), so it does not need releasing separately.
		sess.releasePLCResources(wasDisconnected)
		if cancel := sess.lifecycle.shutdown; cancel != nil {
			cancel() // the session's context, and with it the connection's
		}
		if c := sess.client.Load(); c != nil {
			// Close the socket to unblock listen(), which may be stuck in ReadFull.
			c.closeConn()
			c.markDropped() // same reason as in closeClient
			// Adopted inbound connections have their own readers; closing the sockets
			// is what lets those readers return.
			c.closePeerConns()
		}
	})
}

// Close releases PLC-side notifications and symbol handles, cancels the session
// context, closes the socket and waits for the workers. Idempotent: the teardown
// runs once and a repeat call only re-waits finished workers. Implements
// io.Closer.
func (sess *Session) Close() error {
	return sess.closeWith(context.Background())
}

// closeWith is Close under ctx; a caller that holds one passes it without its cancel.
func (sess *Session) closeWith(ctx context.Context) error {
	// Capture transport-disconnected state BEFORE the FSM moves to Closed, after which
	// isDisconnected() is false even if the transport was already gone.
	wasDisconnected := sess.isDisconnected()
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSessionCloseStarted, nil)
	// While the session still runs workers and requests: the conn table closes,
	// and subs binds a subscribe in flight, then releases all it holds.
	sess.closeConnTable(ctx)
	// The conn table or a give-up may have set Closed already; only Close waits
	// for the workers.
	sess.lifecycle.state.set(SessionStateClosed)
	sess.markClosed()
	sess.shutdownTransport(wasDisconnected) //nolint:contextcheck // Close's cleanup must not take a caller's cancel
	// After the socket close, so work in flight aborts. shellOnce puts a starting
	// shell's Add before this Wait; only the shell adds after that.
	sess.shellOnce.Do(func() {})
	sess.wg.Wait()
	if cb := sess.cbs.Load(); cb != nil {
		cb.stop()
	}
	if c := sess.client.Load(); c != nil {
		// Repeated from shutdownTransport on purpose: a reconnect in flight may have swapped in a
		// different *Client, and waiting on one with open sockets never returns.
		c.markDropped()
		c.closePeerConns()
		c.waitGroup.Wait()
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSessionCloseDone, nil)
	return nil
}

// errSessionClosed is returned by every call after Close, or after reconnecting
// gave up. Old callers still match it with ErrDisconnected and ErrTransportClosed.
var errSessionClosed error = newError(CodeSessionClosed, "", nil)

// requireClient refuses a call on a closed session, or one made before Connect
// has succeeded: there is no client to send it on.
func (sess *Session) requireClient() error {
	if sess.isClosed() {
		return errSessionClosed
	}
	if sess.client.Load() == nil {
		return newError(CodeSessionNotConnected, "", nil)
	}
	return nil
}

// unservedCooldownDuration is the configured quiet period, or the default.
func (sess *Session) unservedCooldownDuration() time.Duration {
	if d := sess.lifecycle.unservedCooldown; d > 0 {
		return d
	}
	return defaultUnservedCooldown
}

// isDeviceAnswer reports whether err is an answer (ADS return code or router rejection, e.g.
// AMS ErrorCode 0x06 for an absent port), not silence. AMSError does not unwrap to ReturnCode.
func isDeviceAnswer(err error) bool {
	var rc ReturnCode
	var amsErr AMSError
	return errors.As(err, &rc) || errors.As(err, &amsErr)
}

// isUnservedError reports whether the PLC accepted our connection then said nothing, not a
// refused dial or a PLC verdict. A timeout with no ADS return code is the signature.
func isUnservedError(err error) bool {
	if err == nil {
		return false
	}
	var rc ReturnCode
	if errors.As(err, &rc) {
		return false // the PLC answered, even if the answer was an error
	}
	// A closed transport means the link died under us, which is a drop rather
	// than a refusal to serve — only a plain deadline counts here.
	return errors.Is(err, context.DeadlineExceeded) && !isTransportClosed(err)
}

// giveUpReconnecting ends a reconnect for good: FSM to Closed, resources released, closedCh
// closed. Not parked in Reconnecting: a consumer's only liveness signal is IsClosed().
func (sess *Session) giveUpReconnecting(cause error) error {
	sess.lifecycle.state.set(SessionStateClosed)
	// Idempotent via closedOnce, whichever of Close() and this ran first.
	sess.markClosed()
	// Full teardown: reachable without Close, so socket and listener would leak. The blocking
	// half stays in Close: this runs in the Reconnect goroutine, so waiting on reconnectDone hangs.
	sess.shutdownTransport(true)
	return cause
}

// unservedAttemptsBeforeCooldown is how many dial-succeeds-then-silence attempts are tolerated.
// Small: such a PLC will not change its mind soon and each extra dial worsens a router livelock.
const unservedAttemptsBeforeCooldown = 3

// defaultUnservedCooldown is long enough for the router to finish with our IP, short enough
// for self-recovery: such a PLC works again after a pause in trying.
const defaultUnservedCooldown = 30 * time.Second

// Reconnect connects again, reloads symbols and restores subscriptions. ctx
// bounds this call only; Close or used-up attempts end the session.
func (sess *Session) Reconnect(ctx context.Context) error {
	if sess.isClosed() {
		return errSessionClosed
	}
	if err := sess.connCall(ctx, connKindReconnect); err != nil {
		return coded(CodeSessionReconnectFailed, "Reconnect", err)
	}
	return nil
}

// ensureRoute probes for the route and registers if needed, skipping the probe on force mode or
// repeated failures. Errors only if registration was attempted and failed critically.
func (sess *Session) ensureRoute(ctx context.Context, resume routeResume) error {
	if sess.route.shouldSkip() {
		return nil
	}
	if resume.Phase == routePhaseActivate {
		_, err := sess.awaitRouteActive(ctx, resume.Deadline)
		return err
	}
	if sess.isClosed() {
		return errSessionClosed
	}

	// Register on force or repeated probe failures, unless done recently: re-registering fixes
	// nothing and on some firmware leaves a duplicate. Force bypasses the latch (the reboot case).
	probeFailures := sess.route.routeProbeFailures.Load()
	if sess.route.forceRouteRegistration || probeFailures >= 3 {
		if !sess.route.forceRouteRegistration && !sess.route.mayRegister() {
			sess.logger.Debug("route already registered by this session; not registering again",
				"probeFailures", probeFailures)
			_, err := sess.awaitRouteActive(ctx, time.Time{})
			return err
		}
		sess.logger.Debug("registering route (forced/fallback)", "probeFailures", probeFailures)
		if err := sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
			return coded(CodeRouteRegisterFailed, "ensureRoute", err)
		}
		sess.route.markRegistered()
		// Same activation lag as on connect; failing here feeds the reconnect loop's retry.
		if _, err := sess.awaitRouteActive(ctx, time.Time{}); err != nil {
			return err
		}
		sess.route.routeProbeFailures.Store(0)
		return nil
	}

	// Probe: try a lightweight ADS command to see if route already exists
	_, probeErr := sess.probeRouteVersion(ctx)
	if probeErr == nil {
		sess.logger.Debug("route still valid, skipping re-registration")
		sess.route.routeProbeFailures.Store(0)
		return nil
	}

	if sess.isClosed() {
		return newError(CodeSessionClosed, "ensureRoute", nil)
	}

	// Probe failed → register with credentials, unless we already did recently.
	failuresAfter := sess.route.routeProbeFailures.Add(1)
	if !sess.route.mayRegister() {
		sess.logger.Debug("route probe failed but this session already registered the route; waiting for it to be served instead of registering again",
			"error", probeErr, "probeFailures", failuresAfter)
		_, err := sess.awaitRouteActive(ctx, time.Time{})
		return err
	}
	sess.logger.Debug("route probe failed, registering route", "error", probeErr, "probeFailures", failuresAfter)
	if err := sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
		return coded(CodeRouteRegisterFailed, "ensureRoute", err)
	}
	sess.route.markRegistered()
	_, err := sess.awaitRouteActive(ctx, time.Time{})
	return err
}

// reloadSymbols re-establishes the symbol table after a reconnect, matching
// the discovery mode that was used before the connection dropped.
func (sess *Session) reloadSymbols(ctx context.Context) error {
	sess.cache.lock.Lock()
	fullyLoaded := sess.cache.symbolsFullyLoaded
	listLoaded := sess.cache.symbolListLoaded
	dtLoaded := sess.cache.datatypesLoaded
	hasOnDemand := len(sess.cache.onDemandSymbols) > 0
	if !fullyLoaded && !dtLoaded {
		// Types fetched on demand may have changed with the program, and no table
		// download below would replace them.
		sess.cache.datatypes = nil
		sess.cache.missingTypes = nil
	}
	sess.cache.lock.Unlock()

	switch {
	case fullyLoaded:
		// Full discovery was done — redo it
		return sess.loadSymbols(ctx)

	case listLoaded || dtLoaded:
		// Partial discovery — re-download what was loaded
		if listLoaded {
			if err := sess.LoadSymbolList(ctx, SlowDiscoveryConfig{}); err != nil {
				return coded(CodeSymbolLoadFailed, "reloadSymbols", err)
			}
		}
		if dtLoaded {
			if err := sess.LoadDataTypes(ctx, SlowDiscoveryConfig{}); err != nil {
				return coded(CodeSymbolLoadFailed, "reloadSymbols", err)
			}
		}

	case hasOnDemand:
		return sess.reloadOnDemand(ctx)

	default:
		// No symbols were loaded — read symbol version for future use
		version, err := sess.client.Load().GetSymbolVersion(ctx)
		if err != nil {
			sess.logger.Debug("could not read symbol version during reconnect", "error", err)
		} else {
			sess.cache.lock.Lock()
			sess.cache.symbolVersion = version
			sess.cache.lock.Unlock()
		}
	}

	return nil
}

// reloadOnDemand re-resolves the symbols resolved on demand before; a missing
// one is skipped unless WithStrictReconnect. The name set survives a retry.
func (sess *Session) reloadOnDemand(ctx context.Context) error {
	sess.cache.lock.Lock()
	names := make([]string, 0, len(sess.cache.onDemandSymbols))
	for name := range sess.cache.onDemandSymbols {
		names = append(names, name)
	}
	zeroOldSymbolHandles(sess.cache.symbols)
	sess.cache.symbols = make(map[string]*symbol)
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	sess.prefetchHandles(ctx, names)
	for _, name := range names {
		_, err := sess.getSymbol(ctx, name)
		if err == nil {
			continue
		}
		var rc ReturnCode
		if !errors.As(err, &rc) {
			// No PLC answer proves nothing is gone, and each further lookup would wait out
			// its own timeout; the rest resolve on demand.
			sess.logger.Debug("symbol lookup after reconnect unanswered; rest left to on-demand", "symbol", name, "error", err)
			return nil
		}
		if !sess.lifecycle.strictReconnect {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolGoneAfterReconnect, err, "symbol", name)
			continue
		}
		lc := sess.lifecycle
		lc.strictReconnectFailures++
		if lc.strictReconnectMaxAttempts == 0 || lc.strictReconnectFailures > lc.strictReconnectMaxAttempts {
			return newError(CodeSymbolGoneAfterReconnect, "WithStrictReconnect", fmt.Errorf("symbol %q, %d failures: %w", name, lc.strictReconnectFailures, err))
		}
		return newError(CodeSymbolGoneAfterReconnect, "WithStrictReconnect", fmt.Errorf("symbol %q, attempt %d/%d: %w", name, lc.strictReconnectFailures, lc.strictReconnectMaxAttempts, err))
	}
	return nil
}

// dialAndStart dials and starts a Client for the new connection, for Connect's
// post-route redial and the conn table's dial step.
func (sess *Session) dialAndStart(ctx context.Context) error {
	newConn, err := sess.dialTCP()
	if err != nil {
		return err
	}
	configureKeepAlive(newConn)
	if sess.isClosed() {
		_ = newConn.Close() // closed mid-dial; nothing to report
		return newError(CodeSessionClosed, "dialAndStart", nil)
	}
	c := sess.publishWiredClient(newConn)
	// The local port at INFO, on every dial this path makes: correlating a drop
	// against a packet capture needs the port of the connection that died.
	if port := c.localPort(); port != 0 {
		logCode(ctx, sess.logger, slog.LevelInfo, CodeTCPConnected, nil, "localPort", port, "ip", sess.ip, "port", sess.port)
	}
	return nil
}

// sourceAddr returns the source AMS address; AddRoute is callable from any goroutine.
func (sess *Session) sourceAddr() AMSAddress {
	if p := sess.source.Load(); p != nil {
		return *p
	}
	return AMSAddress{}
}

// setSourceAddr replaces the source AMS address whole, so no reader sees it torn.
func (sess *Session) setSourceAddr(a AMSAddress) { sess.source.Store(&a) }

// publishWiredClient makes the Client for conn, wires it to the session and
// starts it. Published before its workers start: a drop in between must find it.
func (sess *Session) publishWiredClient(conn net.Conn) *Client {
	c := newClient(conn, clientConfig{
		ip:             sess.ip,
		port:           sess.port,
		target:         sess.target,
		source:         sess.sourceAddr(),
		requestTimeout: sess.requestTimeout,
		logger:         sess.logger,
		parent:         sess.lifecycle.ctx,
		invokeIDs:      &sess.invokeIDs,
	})
	c.SetNotificationHandler(sess.handleNotification)
	sess.armDrop(c)
	prev := sess.client.Swap(c)
	c.startWorkers()
	if prev != nil {
		_ = prev.Close() // no-op after a teardown; otherwise its workers would run unreferenced
	}
	return c
}

// peerFallbackProbes is how many requests the fallback sends after starting the listener; each
// carries the request timeout and the device must dial in and answer one.
const peerFallbackProbes = 3

// peerRouteHosts remembers devices answering only on a connection they open (~15s to learn).
// Keyed by host AND port so test stubs on 127.0.0.1 share no verdict; a stale entry only pre-binds.
var peerRouteHosts sync.Map // "host:port" -> struct{}

func (sess *Session) peerRouteCacheKey() string {
	return net.JoinHostPort(sess.ip, strconv.Itoa(sess.port))
}

func rememberPeerRouteHost(key string) { peerRouteHosts.Store(key, struct{}{}) }

// forgetPeerRouteHost drops a remembered device. Call it via forgetPeerRouteHostIfUnused, so the
// entry drops only when the session proved the device does not need it.
func forgetPeerRouteHost(key string) { peerRouteHosts.Delete(key) }

// forgetPeerRouteHostIfUnused drops the remembered fact when a session reached Connected with
// no inbound connection. Safe: a device that dialed us has peerConnsAdopted > 0 and keeps it.
func (sess *Session) forgetPeerRouteHostIfUnused() {
	if sess.peerConnsAdopted.Load() != 0 {
		return
	}
	forgetPeerRouteHost(sess.peerRouteCacheKey())
}

func isKnownPeerRouteHost(key string) bool {
	_, ok := peerRouteHosts.Load(key)
	return ok
}

// Returns rescued=true when a request succeeded after the listener came up, and
// then remembers the host so the next connect listens before probing.
func (sess *Session) tryPeerFallback(ctx context.Context) (bool, error) {
	if sess.peerFallbackDisabled {
		return false, newError(CodeRoutePeerRoute, "WithoutAmsPeerFallback", nil)
	}
	sess.peerMu.Lock()
	listening := sess.peerLn != nil
	sess.peerMu.Unlock()
	if !listening {
		if err := sess.startPeerListener(); err != nil { //nolint:contextcheck // the peer listener outlives this call; it ends with the session
			return false, err
		}
		logCode(ctx, sess.logger, slog.LevelInfo, CodeRoutePeerWait, nil, "port", sess.peerListenPortOrDefault())
	}
	// Probe either way: returning early when a listener existed denied probes to WithAmsPeerListen
	// callers and broke the fast path for pre-bound known devices.

	for attempt := 1; attempt <= peerFallbackProbes; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, newError(CodeRequestCancelled, "tryPeerFallback", err)
		}
		if _, err := sess.client.Load().GetSymbolVersion(ctx); err == nil {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeRoutePeerRoute, nil, "attempts", attempt, "listenPort", sess.peerListenPortOrDefault())
			rememberPeerRouteHost(sess.peerRouteCacheKey())
			return true, nil
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return false, newError(CodeRequestCancelled, "tryPeerFallback", ctx.Err())
		}
	}
	return false, nil
}

// peerListenPortOrDefault is the port the peer listener uses.
func (sess *Session) peerListenPortOrDefault() int {
	if sess.peerListenPort != 0 {
		return sess.peerListenPort
	}
	return amsPeerListenPort
}

// amsPeerListenPort is where a TwinCAT peer router expects to reach us: the same
// port a PLC serves ADS on. Only relevant with WithAmsPeerListen.
const amsPeerListenPort = 48898

// startPeerListener accepts connections the PLC opens to us, handing each to the current Client
// so it survives reconnects. A mutex, not sync.Once: Once would not retry after a failed bind.
func (sess *Session) startPeerListener() error {
	sess.peerMu.Lock()
	defer sess.peerMu.Unlock()
	if sess.peerLn != nil {
		return nil // already listening
	}
	if sess.peerStopped {
		return newError(CodeSessionClosed, "startPeerListener", nil)
	}
	select {
	case <-sess.lifecycle.closedCh:
		return newError(CodeSessionClosed, "startPeerListener", nil)
	default:
	}
	port := sess.peerListenPort
	if port == 0 {
		port = amsPeerListenPort
	}
	var lc net.ListenConfig
	ln, err := lc.Listen(context.Background(), "tcp4", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		// Deliberately retryable: the port may be free by the next attempt, and a
		// caller who retries Connect is entitled to a real answer either way.
		return newError(CodeRoutePeerListenFailed, "", fmt.Errorf(
			"port %d (a local TwinCAT router or another ADS client may own it): %w", port, err))
	}
	sess.peerLn = ln
	logCode(context.Background(), sess.logger, slog.LevelInfo, CodeRoutePeerListening, nil, "port", port)
	sess.peerWG.Add(1)
	go sess.peerAcceptLoop(ln)
	return nil
}

// peerAcceptLoop attaches every inbound connection to the current Client.
func (sess *Session) peerAcceptLoop(ln net.Listener) {
	defer sess.peerWG.Done()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return // listener closed by Close
		}
		if sess.isClosed() {
			_ = conn.Close()
			return
		}
		c := sess.client.Load()
		if c == nil {
			// No Client yet (or between teardown and redial): the PLC will dial
			// again once we have one, so dropping this is safe.
			sess.logger.Debug("inbound PLC connection arrived with no active client; closing",
				"remote", conn.RemoteAddr().String())
			_ = conn.Close()
			continue
		}
		// Counted before the hand-off, never decremented: it answers "did this device ever dial us",
		// which a Client refusing the connection during teardown does not change.
		sess.peerConnsAdopted.Add(1)
		c.AcceptPeerConn(conn)
	}
}

// stopPeerListener closes the listener, latches the session against ever binding
// again, and waits for the accept loop to exit. For terminal teardown only.
func (sess *Session) stopPeerListener() {
	sess.peerMu.Lock()
	// Latch so a Connect descheduled before its bind cannot bind after Close returns. Set BEFORE
	// releasePeerListener takes the lock: startPeerListener holds peerMu across net.Listen.
	sess.peerStopped = true
	sess.peerMu.Unlock()
	sess.releasePeerListener()
}

// releasePeerListener closes the listener and waits for the accept loop, without latching
// peerStopped (a failed Connect must retry its bind) and without leaking port 48898 per attempt.
func (sess *Session) releasePeerListener() {
	sess.peerMu.Lock()
	ln := sess.peerLn
	sess.peerLn = nil
	sess.peerMu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	sess.peerWG.Wait()
}

// localHandshake performs the local-mode AMSAddress probe used after dial when
// isLocal is true. Updates sess.source on success.
func (sess *Session) localHandshake(ctx context.Context) error {
	resp, err := sess.client.Load().send(ctx, []byte{0, 16, 2, 0, 0, 0, 0, 0})
	if err != nil {
		return coded(CodeSessionLocalHandshakeFailed, "localHandshake", err)
	}
	buf := bytes.NewBuffer(resp)
	result := AMSAddress{}
	if err := binary.Read(buf, binary.LittleEndian, &result); err != nil {
		return coded(CodeSessionLocalHandshakeFailed, "localHandshake", err)
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSessionLocalHandshake, nil, "result", result)
	sess.setSourceAddr(result)
	// The Client was published before the handshake could run, holding the
	// placeholder address; later requests must carry the one the router gave.
	if c := sess.client.Load(); c != nil {
		c.setSource(result)
	}
	return nil
}

// configureKeepAlive enables aggressive TCP keepalive on a connection.
// With Idle=3s, Interval=2s, Count=5: connection declared dead after ~13s of no response.
func configureKeepAlive(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetKeepAliveConfig(net.KeepAliveConfig{ // best effort; the liveness check covers a refusal
			Enable:   true,
			Idle:     3 * time.Second,
			Interval: 2 * time.Second,
			Count:    5,
		})
	}
}

// zeroOldSymbolHandles sets Handle=0 on each symbol to force re-resolution (the PLC may reuse a
// handle for another symbol) and clears cached values. Nil-safe.
func zeroOldSymbolHandles(m map[string]*symbol) {
	for _, s := range m {
		if s != nil {
			s.Handle = 0
			s.Value = ""
			s.Valid = false
			s.ValueParsed = false
			s.LastUpdateTime = time.Time{}
		}
	}
}

// retiredHandle is a handle taken off a symbol the cache replaced.
type retiredHandle struct {
	handle uint32
	sym    *symbol
}

// retireHandles is zeroOldSymbolHandles for a live-connection cache swap, returning handles for
// releaseRetiredHandles (all current-connection; reconnect zeroes others). Caller holds cache.lock.
func retireHandles(m map[string]*symbol) []retiredHandle {
	var retired []retiredHandle
	for _, s := range m {
		if s != nil && s.Handle != 0 {
			retired = append(retired, retiredHandle{handle: s.Handle, sym: s})
		}
	}
	zeroOldSymbolHandles(m)
	return retired
}

// releaseRetiredHandles releases in the background, on c only (a reconnect may reassign numbers).
// Subscription handles stay (last release ends it). Stops at first silence; leftovers keep a ref.
func (sess *Session) releaseRetiredHandles(c *Client, retired []retiredHandle) {
	if c == nil || len(retired) == 0 {
		return
	}
	// A pass in flight may subscribe with an old record: wait for it to settle.
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{do: func(sh *shell) { sh.retire(c, retired) }})
		return
	}
	sess.releaseRetiredNow(c, retired)
}

// releaseRetiredNow releases the handles no subscription was added with.
func (sess *Session) releaseRetiredNow(c *Client, retired []retiredHandle) {
	subscribed := map[*symbol]bool{}
	sess.notifications.lock.Lock()
	for _, e := range sess.notifications.activeNotifications {
		subscribed[e.Sym] = true
	}
	sess.notifications.lock.Unlock()
	kept := 0
	handles := make([]uint32, 0, len(retired))
	for _, r := range retired {
		if subscribed[r.sym] {
			kept++
			continue
		}
		handles = append(handles, r.handle)
	}
	if len(handles) == 0 || sess.client.Load() != c || sess.isDisconnected() {
		return
	}
	released, err := c.releaseHandles(sess.currentLifecycleCtx(), handles)
	sess.logger.Debug("released replaced symbol handles",
		"released", released, "keptForSubscriptions", kept, "of", len(retired), "error", err)
}

// loadSymbols loads symbol table and datatypes from the PLC, and saves the symbol version.
func (sess *Session) loadSymbols(ctx context.Context) error {
	c := sess.client.Load()
	// Read and store symbol version
	version, err := c.GetSymbolVersion(ctx)
	if err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err)
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	res, err := c.GetSymbolUploadInfo(ctx)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "loadSymbols", err)
	}
	datatypesResponse, err := c.DownloadDataTypes(ctx, res.DataTypeLength)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "loadSymbols", err)
	}
	datatypes, err := parseUploadSymbolInfoDataTypes(ctx, datatypesResponse, sess.logger)
	if err != nil {
		return coded(CodeSymbolDatatypeDecodeFailed, "loadSymbols", err)
	}
	symbolsResponse, err := c.DownloadSymbolList(ctx, res.SymbolLength)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "loadSymbols", err)
	}
	symbols, err := parseUploadSymbolInfoSymbols(ctx, symbolsResponse, datatypes, sess.logger)
	if err != nil {
		return coded(CodeSymbolDatatypeDecodeFailed, "loadSymbols", err)
	}
	sess.cache.lock.Lock()
	// Invalidate Handle on every old symbol before the swap, so a holder of an old pointer fails
	// fast and re-resolves instead of using a handle the PLC may have reassigned.
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(c, retired) //nolint:contextcheck // retired handles are released after this call returns
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	// Stamp the session logger onto every symbol as the cache takes ownership, so later parse or
	// serialize records reach the caller's handler. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	sess.cache.symbols = symbols
	sess.bumpEpoch()
	sess.cache.lock.Unlock()
	return nil
}

// AddRoute registers a route on the remote PLC using this connection's settings.
// It uses callbackIP (from WithHostIP) if set, otherwise derives the callback
// address from the source AMS NetID (first 4 bytes = IP).
func (sess *Session) AddRoute(ctx context.Context, routeName string, username string, password string) error {
	// Snapshot sess.source here for host IP and registration: localHandshake may write it
	// concurrently and the goroutine below outlives this call; a torn NetID is a phantom route.
	netID := sess.sourceAddr().NetID
	hostIP := sess.callbackIP
	if hostIP == "" {
		hostIP = fmt.Sprintf("%d.%d.%d.%d", netID[0], netID[1], netID[2], netID[3])
	}
	// AddRemoteRouteWithLogger has a fixed 5s UDP read deadline and no ctx; wrap in goroutine+select
	// so cancellation unblocks AddRoute while the socket drains in the background.
	done := make(chan error, 1)
	go func() {
		done <- addRemoteRouteFrom(ctx, sess.logger, sess.localBindIP, sess.ip, sess.effectiveRouterPort(), netID, routeName, hostIP, username, password)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return newError(CodeRequestCancelled, "AddRoute", ctx.Err())
	}
}

// IsDisconnected returns whether the connection is currently in a disconnected state.
func (sess *Session) IsDisconnected() bool {
	return sess.isDisconnected()
}

// IsClosed reports whether the session has reached the terminal Closed
// state. A closed session cannot be reused; construct a new one via
// NewSession. Distinct from IsDisconnected (transient transport loss).
func (sess *Session) IsClosed() bool {
	return sess.isClosed()
}

// isRunningInContainer reports whether the process runs in a Docker, Podman or Kubernetes
// container, via filesystem markers, not IP heuristics (10.x is common in industrial OT networks).
func isRunningInContainer() bool {
	// Docker/Podman marker file
	if _, err := os.Stat("/.dockerenv"); err == nil {
		return true
	}
	// Check cgroup for container runtime (Linux only)
	data, err := os.ReadFile("/proc/1/cgroup")
	if err != nil {
		return false
	}
	s := string(data)
	return strings.Contains(s, "docker") || strings.Contains(s, "containerd") ||
		strings.Contains(s, "kubepods") || strings.Contains(s, "lxc")
}

// RuntimeState reads the device's ADS state from the system service port. This is
// the SYSTEM's state, not the runtime port's: ADSStateConfig means no runtime port
// is serving. Answers while the runtime is unavailable, which is the point.
func (sess *Session) RuntimeState(ctx context.Context) (ADSState, error) {
	if err := sess.requireClient(); err != nil {
		return 0, err
	}
	return sess.readRuntimeState(ctx, false)
}

// readRuntimeState reads and records the runtime state from the system service.
// quiet keeps transport faults off the Error log, for probes that expect them.
func (sess *Session) readRuntimeState(ctx context.Context, quiet bool) (ADSState, error) {
	c := sess.client.Load()
	if c == nil {
		return ADSStateInvalid, transportClosed()
	}
	if quiet {
		c.beginHandshake()
		defer c.endHandshake()
	}
	state, err := c.ReadStateOnPort(ctx, PortSystemService)
	if err != nil {
		return ADSStateInvalid, err
	}
	sess.recordRuntimeState(state.ADSState) //nolint:contextcheck // the shell goroutine outlives this call; it ends with the session
	return state.ADSState, nil
}

// recordRuntimeState hands a state read outside the poll to the runtime table.
func (sess *Session) recordRuntimeState(state ADSState) {
	sess.post(rtEvent{Kind: rtKindObserved, State: state})
}

// knownRuntimeState returns the last state the PLC answered while the runtime
// table trusts it; a reading expires after rtStateTTL, so the gates fail open.
func (sess *Session) knownRuntimeState() (ADSState, bool) {
	v := sess.runtimeView.Load()
	switch rtState(v >> 32) {
	case rtRun, rtNotServing, rtOther:
		return ADSState(uint16(v)), true
	default:
		return ADSStateInvalid, false
	}
}

// runtimeDefinitelyNotServing whitelists provably-not-serving states, not "anything but RUN":
// refusing unfamiliar states would break a working device with no PLC error to explain it.
func runtimeDefinitelyNotServing(state ADSState) bool {
	switch state {
	case ADSStateConfig, ADSStateReconfig:
		// The measured cases. TC3.1.4024 in CONFIG reports 15 and answers every
		// request to a runtime port with AMS ErrorCode 6 (target port not found).
		return true
	default:
		// Everything else is permitted, including STOP and SHUTDOWN: STOP was only seen as a ~4s
		// way-point in CONFIG -> RUN, and refusing on inference is worse than letting the PLC answer.
		return false
	}
}

func (sess *Session) requireRunningRuntime(what string) error {
	if state, known := sess.knownRuntimeState(); known && runtimeDefinitelyNotServing(state) {
		return newError(CodeRuntimeNotRunning, what, fmt.Errorf("ADS state %d", uint16(state)))
	}
	return nil
}

// startRuntimeStateWatch polls the runtime state on this connection. A poll is the
// only way: in CONFIG the runtime port that would carry a notification is gone.
func (sess *Session) startRuntimeStateWatch() {
	if sess.stateWatchDisabled {
		sess.logger.Debug("runtime state watch disabled by option")
		return
	}
	sess.post(rtEvent{Kind: rtKindStart, Gen: sess.rtGen.Add(1)})
}

// stopRuntimeStateWatch stops the poll while the connection is down; a read in
// flight is dropped when it answers.
func (sess *Session) stopRuntimeStateWatch() {
	if sh := sess.sh.Load(); sh != nil {
		sh.postAsync(shellMsg{rt: &rtEvent{Kind: rtKindStop}})
	}
}
