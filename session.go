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

// randomAMSPort returns a random AMS source port in the dynamic range. The PLC
// keys its notification table by {source NetID, port, handle}, so a fresh port per
// session means a prior process's subscriptions age out instead of competing with
// the new connection. WithLocalAMS overrides it where a stable port is needed.
func randomAMSPort() uint16 {
	const minPort, span = 32768, 49151 - 32768 + 1
	return uint16(minPort + rand.IntN(span)) //nolint:gosec // non-cryptographic port selection
}

// dialTCP opens the outbound connection, honouring localBindIP. Shared by Connect
// and Reconnect so both bind the same way. Empty lets the OS pick; setting it pins
// each Session to a distinct local IP so the PLC sees separate hosts, one TCP slot
// each (Beckhoff #49/#72).
func (sess *Session) dialTCP() (net.Conn, error) {
	if sess.dial != nil {
		return sess.dial()
	}
	dialer := net.Dialer{Timeout: sess.requestTimeout}
	if sess.localBindIP != nil {
		dialer.LocalAddr = &net.TCPAddr{IP: sess.localBindIP}
	}
	return dialer.Dial("tcp", net.JoinHostPort(sess.ip, strconv.Itoa(sess.port)))
}

// sessionLifecycle owns Session's lifecycle plumbing: context, waitgroup,
// single-flight reconnect signalling, the FSM state with its epoch counter, and
// the retry policy. In session.go because only Session methods touch it.
type sessionLifecycle struct {
	ctxMu sync.RWMutex // protects ctx and shutdown against concurrent access during reconnect
	// The original ctx passed to NewSession. The active lifecycle ctx is re-derived
	// from it after every tearDownAndReset, so cancelling the original still shuts
	// the session down across any number of reconnects. Set once, never replaced.
	parentCtx context.Context
	ctx       context.Context
	shutdown  context.CancelFunc
	waitGroup sync.WaitGroup

	reconnectMu   sync.Mutex // protects reconnectDone
	reconnectDone chan struct{}

	// Makes one teardown+dial pair atomic against another, so two TCPs cannot
	// coexist and get us evicted (Beckhoff #49). Handshake redials only; the
	// reconnect loop would self-deadlock. INVARIANT: nothing on lifecycle.waitGroup
	// and no Client worker may take it -- tearDownAndReset waits both while it is held.
	dialMu sync.Mutex

	// unservedCooldown silences the reconnect loop entirely after N attempts where
	// the dial succeeded but the PLC answered nothing. That is a router holding our
	// IP in a state it will not serve, and since it keeps one TCP per host
	// (Beckhoff #85) redialing sustains it. Zero means the default.
	unservedCooldown time.Duration

	// reconnectAttempts counts dials made by the current reconnect loop. Exposed
	// for tests only.
	reconnectAttempts atomic.Int64

	// reconnectOwner is the single-flight gate: whoever flips it false -> true owns
	// the reconnect. Explicit ownership, not the FSM state -- an abandoned
	// Reconnecting state made every later Reconnect return "already in progress",
	// leaving the session there for ever with IsClosed() false.
	reconnectOwner atomic.Bool

	// connecting suppresses the automatic Reconnect a drop would spawn during
	// Connect: a rival tearing down under it leaked the socket, workers and
	// reconnect loop. A flag, not tighter ondrop bookkeeping -- five sites arm it,
	// two from a defer mid-Connect, and one gate is immune to all of them.
	connecting atomic.Bool

	closedCh   chan struct{}
	closedOnce sync.Once
	// shutdownOnce guards the terminal teardown, which has two entry points. Gating
	// it on winning the FSM transition instead meant whichever lost did nothing: a
	// give-up left the socket, listener and workers up, and the later Close returned
	// nil without touching them.
	shutdownOnce sync.Once
	// spawnMu makes "is the session closed" and "register a goroutine" one decision.
	// A bare isClosed() before waitGroup.Add is a TOCTOU that panics the process with
	// "Add called concurrently with Wait". Reachable from user goroutines too, via
	// AddSymbolNotification -> ... -> tryOrphanDelete.
	spawnMu sync.Mutex // guards close(closedCh) so Close() and Reconnect-exhaustion can both fire safely

	// The FSM state plus the unified epoch counter, which is the source of truth for
	// closed and reconnecting. epoch bumps on every Connected entry and on cache
	// swaps that do not transition through Reloading.
	state sessionFSM

	// Genuine (re)entries into Connected, so the heartbeat watcher drops a silence
	// count describing subscriptions a reconnect has rebuilt. Not epoch, which also
	// fires on symbol swaps and would mask a real stall.
	connectedGen atomic.Uint64

	autoReconnect              bool
	maxReconnectAttempts       int
	backoffConfig              BackoffConfig
	strictReconnect            bool
	strictReconnectMaxAttempts int
	strictReconnectFailures    int

	// Flap detection: a connection that drops again inside flapWindow counts as a
	// flap, and flapCount feeds reconnectBackoff so the tiers govern cross-cycle
	// behaviour too. Without it a PLC that RSTs everything reports "attempts=1"
	// every few ms, since each Reconnect starts from zero.
	flapMu          sync.Mutex
	lastConnectedAt time.Time
	flapCount       int
}

const (
	// flapWindow marks a SEVERE flap: a connection that did not even last this
	// long counts double, because a PLC resetting us within five seconds is not
	// going to be helped by trying again soon.
	flapWindow = 5 * time.Second
	// How long a connection must survive to count as stabilised. Must meet the flap
	// threshold with no gap: a dead zone left a device resetting on a timer at a
	// constant first-tier cooldown for ever, ~500 sockets an hour.
	flapResetWindow = 60 * time.Second
)

// nextFlapCount decides how a drop moves the flap counter; pure and separate
// because both ways it goes wrong are invisible. Shorter than flapWindow counts
// double, shorter than flapResetWindow is a flap, longer resets, and no previous
// Connected is a flap only if this attempt served nothing.
func nextFlapCount(prev int, lastConnected, now time.Time, servedNothing bool) int {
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

// enterConnected announces Connected and advances connectedGen only when the
// session really came from a connect or reconnect, i.e. its subscriptions were
// just rebuilt. Every production transition goes through here.
func (sess *Session) enterConnected() {
	from, ok := sess.lifecycle.state.transitionTo(SessionStateConnected)
	if !ok {
		sess.logger.Warn("FSM invalid transition (ignoring)",
			"from", from, "to", SessionStateConnected)
		return
	}
	sess.logger.Log(context.Background(), LevelTrace, "FSM transition",
		"from", from, "to", SessionStateConnected)
	if from == SessionStateConnecting || from == SessionStateReconnecting {
		sess.lifecycle.connectedGen.Add(1)
	}
}

// connectedGen returns the connected-generation counter. Read lock-free, one Load
// per heartbeat tick; a stale read costs one extra tick of delay and never a
// skipped recovery.
func (sess *Session) connectedGen() uint64 {
	return sess.lifecycle.connectedGen.Load()
}

// secret wraps credential strings so String() and slog.LogValuer return
// "[REDACTED]", defending against fmt.Sprintf("%+v", sess) and slog.Any. Kept
// unexported; the public API takes plain strings and converts at the boundary.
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

	// repeats keeps per-symbol and per-connection warnings to one Warn per
	// session; the rest go to Debug.
	repeats repeatLog

	// The PLC's task table, read lazily per connection for the notification
	// cycle warnings; see checkNotificationCycles.
	plcTasksMu sync.Mutex
	plcTasks   plcTasks

	// Underlying RPC client. nil until Connect succeeds; replaced on
	// Reconnect; shut down by Close. atomic.Pointer so concurrent reads on
	// user RPC paths cannot race the publish in Connect / dialAndStart.
	client atomic.Pointer[Client]

	// TCP socket + request multiplexing + listen/transmit channels.
	tx *transport

	target      AMSAddress
	source      AMSAddress
	callbackIP  string // IP PLC uses to reach us (for Docker/VPN; set via WithHostIP)
	localBindIP net.IP // Force outbound TCP source IP (multi-session per host; set via WithLocalBindIP). nil = OS default routing.
	// dial replaces the TCP dial when set: tests serve the fake PLC over net.Pipe.
	dial func() (net.Conn, error)

	// symbol cache + data-type table + discovery-mode flags.
	cache *symbolCache

	// Notification state (activeNotifications, notificationConfigs,
	// notificationChannel, lastSubscribeNs).
	notifications *notificationManager

	// Lifecycle FSM (ctx, shutdown, waitGroup, reconnect/closed flags + channels,
	// generation counter, retry policy).
	lifecycle *sessionLifecycle

	requestTimeout time.Duration
	isLocal        bool

	// peerListenPort, when non-zero, is the TCP port on which the session accepts
	// a connection the PLC opens back to us, for devices that answer there rather
	// than on the connection we opened. See WithAmsPeerListen.
	peerListenPort int
	peerLn         net.Listener
	// peerWG tracks the accept loop. Deliberately NOT lifecycle.waitGroup: that
	// one is waited on by tearDownAndReset, which runs on every reconnect, while
	// this listener lives for the whole session and only closes in Close — so
	// sharing the group deadlocks the first teardown.
	peerWG sync.WaitGroup
	// peerMu guards peerLn: sync.Once orders only the goroutines calling Do, and
	// Close never does. Unsynchronised, Close reads nil, skips the listener and
	// blocks for ever in peerWG.Wait on an accept loop nothing wakes.
	peerMu      sync.Mutex
	peerStopped bool
	// peerFallbackDisabled turns off the automatic attempt described in
	// tryPeerFallback. See WithoutAmsPeerFallback.
	peerFallbackDisabled bool
	// Inbound connections handed to a Client. Non-zero means the device really does
	// answer on one it opens to us, which is what forgetPeerRouteHostIfUnused needs.
	// Atomic: the accept loop writes it while Connect reads it.
	peerConnsAdopted atomic.Int64

	// batchHandlesDisabled turns off SumReadWrite handle batching; see
	// withoutBatchHandleAcquisition.
	batchHandlesDisabled bool

	// Heartbeat: an internal cyclic notification whose silence proves the caller's
	// subscriptions have died. See notificationManager.heartbeatHandle.
	heartbeatInterval time.Duration
	// runtimeLeftRun is set when the runtime leaves or enters RUN and cleared by
	// the next recovery at once: a loss across a restart is not an overload.
	runtimeLeftRun atomic.Bool
	// taskMonitorInterval enables the task statistics check; 0 = off.
	taskMonitorInterval time.Duration
	heartbeatMissed     int
	heartbeatDisabled   bool
	heartbeatOnce       sync.Once
	heartbeatWG         sync.WaitGroup
	// What WithNotificationSilenceTimeout asked for, converted to heartbeatMissed
	// once after the option loop (normalizeHeartbeatOptions). Not lazily at first
	// use: the watcher reads it every tick, so writing there would be a data race.
	heartbeatSilence time.Duration
	// heartbeatRecovery selects what happens when the heartbeat goes silent. Plain
	// field, written during option application, read by the watcher.
	heartbeatRecovery HeartbeatRecovery

	// stateWatchInterval is how often the runtime-state poller asks the system
	// service, and stateWatchDisabled turns it off. Independent of the heartbeat
	// since 2026-08: the poll used to run at heartbeatCycle(), so
	// WithNotificationHeartbeat(30s, ...) silently made the state poll 30s too.
	stateWatchInterval time.Duration
	stateWatchDisabled bool

	// Last ADS state read from the system service port, and when. Zero means "not
	// known yet": the gates refuse only on a positive non-RUN reading, never on the
	// absence of one. Without asking port 10000 a session cannot tell "the runtime
	// is in CONFIG" from "this device is broken", and retries blindly either way.
	runtimeState   atomic.Uint32
	runtimeStateNs atomic.Int64
	// stateWG, not lifecycle.waitGroup: the watch lives for the whole session, and
	// tearDownAndReset waits lifecycle.waitGroup on every reconnect — putting it
	// there deadlocked the first reconnect, exactly as it once did for the peer
	// accept loop.
	stateWG   sync.WaitGroup
	stateOnce sync.Once

	// Online changes, seen through the PLC's counter (TwinCAT 3).
	onlineChange        onlineChangeWatch
	onlineChangeWG      sync.WaitGroup
	onlineChangeRecheck time.Duration

	// Event callbacks (run in goroutine, must not block)
	onDisconnect func()
	onReconnect  func()

	// Online-change handling (R-SES-011, R-CACHE-013).
	versionStrategy   SymbolVersionStrategy
	versionCallback   func(reason Reason)
	maxReloadAttempts int
	reloadWindow      time.Duration
	reloadAttempts    []time.Time
	reloadMu          sync.Mutex
	reloadInProgress  atomic.Bool
	// reloadOnRun holds a reload that found the PLC outside RUN; the next RUN
	// starts it.
	reloadOnRun    atomic.Bool
	staleHandles   map[uint32]Reason
	staleHandlesMu sync.Mutex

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
	// RouterPort is the AMS router's UDP port (default 48899), used to register a
	// route and identify the device. Set it behind NAT, where the forwarded UDP
	// port differs from the TCP one and cannot be derived from Port. Only the two
	// UDP calls use it; notifications arrive on the TCP connection we opened.
	RouterPort int
}

// NewSession creates a session targeting remote. No I/O until Connect, except to
// resolve an incomplete remote.AMS over UDP -- the port then follows the TC major
// version, so several runtimes means setting it explicitly. Local NetID and AMS
// port default so sessions cannot collide on the PLC's handle table.
func NewSession(ctx context.Context, remote AMSEndpoint, opts ...SessionOption) (sess *Session, err error) {
	if remote.IP == "" {
		return nil, fmt.Errorf("ads: NewSession: remote.IP must be set")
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
	sessCtx, cancel := context.WithCancel(ctx) //nolint:gosec // cancel stored in lifecycle.shutdown, called from Close + tearDownAndReset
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
			configsByKey:        make(map[string]struct{}),
			orphanSeen:          make(map[uint32]time.Time),
			orphanSem:           make(chan struct{}, orphanDeleteMaxConcurrency),
		},
		cache: &symbolCache{
			symbols:         map[string]*symbol{},
			onDemandSymbols: map[string]bool{},
		},
		tx: &transport{
			sendChannel:    make(chan []byte),
			systemResponse: make(chan []byte, 1),
			recvQueue:      make(chan []byte, recvQueueSize),
			notifQueue:     make(chan []byte, notifQueueSize),
			activeRequests: map[uint32]chan amsReply{},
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
		logger: slog.Default(),
	}
	// idempotent: zero state is Constructed already
	sess.lifecycle.state.transitionTo(SessionStateConstructed)
	// Online-change defaults (R-SES-011, R-CACHE-013). Applied before opts so
	// callers can override.
	sess.maxReloadAttempts = 3
	sess.reloadWindow = 60 * time.Second
	// Verify a caller-supplied target NetID against the device by default, but
	// only warn on a mismatch — see TargetCheck for why it cannot be an error.
	sess.targetCheck = TargetCheckWarn
	// Default local AMS port: random in IANA dynamic range so each process /
	// each session presents a distinct AMS source identity to the PLC. See
	// randomAMSPort doc for the rationale. WithLocalAMS overrides for stable-
	// port deployments (firewalled environments, container port allow-lists).
	sess.source.Port = randomAMSPort()
	for _, opt := range opts {
		opt(sess)
	}
	sess.normalizeHeartbeatOptions()
	// Fill in what the caller omitted by asking the router for its identity, read
	// from sess.target AFTER the options ran. Only when something is missing --
	// omitting the address is itself the request to look it up. Never in local
	// mode, where Connect overwrites NetID and IP anyway.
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

// discoverTarget fills a missing target NetID or port from the identify response.
// A wrong NetID is the most common ADS misconfiguration and the hardest to see --
// the router accepts the socket then drops every request.
func (sess *Session) discoverTarget(ctx context.Context) error {
	id, err := sess.identify(ctx)
	if err != nil {
		return fmt.Errorf("ads: NewSession: target AMS address incomplete and discovery failed "+
			"(set remote.AMS explicitly if the device does not answer the identify service): %w", err)
	}
	return sess.applyDiscoveredIdentity(id)
}

// applyDiscoveredIdentity fills the missing halves of the target address from a
// probe result. Split from the round-trip so the decisions are testable without
// a device.
func (sess *Session) applyDiscoveredIdentity(id RemoteIdentity) error {
	if sess.target.NetID == [6]byte{} {
		sess.target.NetID = id.AMS.NetID
	}
	if sess.target.Port == 0 {
		// The port is a per-major-version convention, so with no version reported it
		// is not a convention at all: planting the TC3 default would silently
		// address a runtime that may not exist. Refuse and say what to do.
		if id.Major == 0 {
			return fmt.Errorf("ads: NewSession: %s (%s) reported no TwinCAT version, so the runtime "+
				"AMS port cannot be inferred; set remote.AMS.Port explicitly (801 on TwinCAT 2, 851 on TwinCAT 3)",
				sess.ip, id.HostName)
		}
		// Logged because a multi-runtime project needs 811/852/... and must
		// override it.
		sess.target.Port = id.RuntimePort()
	}
	sess.logger.Info("discovered target AMS address",
		"host", sess.ip,
		"netID", sess.target.NetIDString(),
		"port", sess.target.Port,
		"hostName", id.HostName,
		"twinCAT", id.Version())
	return nil
}

// targetVerifyTimeout bounds the verification round-trip. Shorter than
// identifyTimeout because verification is optional: a device that does not
// answer must cost a caller who already knows the address almost nothing.
const targetVerifyTimeout = time.Second

// verifyTarget compares the device's own NetID with the caller's, turning ADS's
// worst failure -- socket accepted, every request silently dropped -- into a named
// answer. An unanswered probe is never a failure in any mode: a device can serve
// TCP 48898 with UDP 48899 firewalled off. Only a definite mismatch is reported.
func (sess *Session) verifyTarget(ctx context.Context) error {
	verifyCtx, cancel := context.WithTimeout(ctx, targetVerifyTimeout)
	defer cancel()
	id, err := sess.identify(verifyCtx)
	if err != nil {
		// Info, not Debug: the operator needs to know the guard did not run.
		// Silence here would read as "verified" at default log level.
		sess.logger.Info("target NetID not verified — device did not answer the identify service (UDP firewalled?); continuing",
			"host", sess.ip, "router_port", sess.effectiveRouterPort(),
			"target", sess.target.NetIDString(), "error", err)
		return nil
	}
	return sess.applyTargetCheck(id)
}

// applyTargetCheck decides what a verification result means. Split from the
// round-trip so the policy is testable without a device.
func (sess *Session) applyTargetCheck(id RemoteIdentity) error {
	if id.AMS.NetID == sess.target.NetID {
		sess.logger.Debug("target NetID confirmed by device",
			"host", sess.ip, "netID", sess.target.NetIDString(),
			"hostName", id.HostName, "twinCAT", id.Version())
		return nil
	}
	// A mismatch is usually a stale NetID, but it is also what a legitimate routed
	// setup looks like: behind a gateway the NetID you want is not the responder's.
	// Nothing separates the two, so the default warns rather than refuses.
	const hint = "usually a wrong or stale target NetID; legitimate when this host is a router and the target sits behind it"
	if sess.targetCheck == TargetCheckError {
		return fmt.Errorf("ads: target NetID %s does not match the NetID %s reported by %s (%s, TwinCAT %s): %s",
			sess.target.NetIDString(), id.AMS.NetIDString(), sess.ip, id.HostName, id.Version(), hint)
	}
	sess.logger.Warn("target NetID differs from the NetID this device reports for itself",
		"host", sess.ip,
		"configured", sess.target.NetIDString(),
		"reported", id.AMS.NetIDString(),
		"hostName", id.HostName,
		"twinCAT", id.Version(),
		"hint", hint)
	return nil
}

// Connect dials the PLC and transitions to Connected. May bind a listening socket
// on the AMS port unasked, since some devices answer only on a connection they open
// to us. A failed Connect rolls back and stays usable for a retry. Not safe for
// concurrent use on one Session.
func (sess *Session) Connect(ctx context.Context) (retErr error) {
	local := sess.isLocal
	// transitionToOnce returns ok=false if another goroutine already won
	// the Constructed→Connecting transition; reject concurrent calls rather
	// than letting both race on socket + client publish.
	if _, ok := sess.lifecycle.state.transitionToOnce(SessionStateConnecting); !ok {
		if sess.isClosed() {
			return errSessionClosed
		}
		return fmt.Errorf("ads: Connect already in progress or session past Constructed state")
	}
	// Suppress the auto-reconnect spawn for the whole of Connect: see
	// lifecycle.connecting. Registered BEFORE the rollback and listener defers so
	// it runs AFTER them (LIFO) — the flag has to still be set while Connect does
	// its own teardown, or the rival is merely delayed into the same window.
	sess.lifecycle.connecting.Store(true)
	defer func() {
		sess.lifecycle.connecting.Store(false)
		// A drop suppressed by the gate that Connect never noticed is Connect's to
		// adopt, or the suppression trades a rival Reconnect for a lost drop. Success
		// path only: after an error the caller discards the session and adopting
		// would race their retry.
		if retErr == nil && !sess.isClosed() && sess.tx.disconnected.Load() {
			sess.triggerReconnect()
		}
	}()
	// Roll back Connecting→Disconnected on any error return so the caller
	// can retry Connect via the Disconnected→Connecting edge. Without this,
	// the FSM is stranded in Connecting and Reconnect (auto-path only) is
	// the sole recovery, forcing callers to construct a new Session.
	defer func() {
		if retErr != nil && sess.lifecycle.state.load() == SessionStateConnecting {
			sess.lifecycle.state.transitionTo(SessionStateDisconnected)
		}
	}()
	// Release the inbound listener on every error return, and only those: Connect
	// binds it in three places and callers throw a failed session away without
	// calling Close, so the leak was unbounded. releasePeerListener, not
	// stopPeerListener -- the latter latches and would refuse a legal retry's bind.
	defer func() {
		if retErr != nil {
			sess.releasePeerListener()
		}
	}()
	// Before dialing: some devices answer only on a connection they open to us,
	// so the listener has to be up before the first request goes out or its
	// response has nowhere to land. See WithAmsPeerListen.
	if sess.peerListenPort != 0 {
		if lerr := sess.startPeerListener(); lerr != nil {
			return lerr
		}
	}

	var err error
	sess.logger.Debug("dialing", "ip", sess.ip, "port", sess.port)
	if local {
		// Keep a caller-supplied NetID: a usermode runtime on this host has its own
		// NetID behind the local router, distinct from the system's 127.0.0.1.1.1.
		if sess.target.NetID == [6]byte{} {
			sess.target.NetID = [6]byte{127, 0, 0, 1, 1, 1}
		}
		sess.ip = "127.0.0.1"
	}
	// Check the target NetID against the device before spending a dial on it.
	// Skipped in local mode, where the target was just overwritten with the
	// loopback NetID and there is nothing to compare against.
	if !local && sess.targetCheck != TargetCheckOff {
		if err := sess.verifyTarget(ctx); err != nil {
			return err
		}
	}
	tcpConn, err := sess.dialTCP()
	if err != nil {
		// Warn, not Error: the error is also returned, the session stays retryable
		// (the deferred rollback restores Disconnected), and a reconnecting caller
		// dials again — so this is a transient condition being retried, not
		// something only a human can clear.
		sess.logger.Warn("could not dial the PLC", "ip", sess.ip, "port", sess.port, "error", err)
		return err
	}
	sess.tx.connMu.Lock()
	sess.tx.connection = tcpConn
	sess.tx.connMu.Unlock()
	// Enable aggressive TCP keepalive to detect dead connections quickly.
	// With Idle=3s, Interval=2s, Count=5: connection declared dead after ~13s of no response.
	// This ensures cable unplugs (>13s) are detected and trigger reconnect,
	// while not affecting slow-changing notification data (keepalive is TCP-level, not app-level).
	configureKeepAlive(tcpConn)
	// Log TCP socket (transport-level only — ADS route validation happens on first ADS command)
	sess.logger.Info("TCP socket established (ADS route not yet verified)",
		"local", sess.tx.connection.LocalAddr().String(),
		"remote", sess.tx.connection.RemoteAddr().String())

	// Auto-derive source AMS NetID from local IP if source NetID is all zeros.
	// Take connMu around the read+write of sess.source so encode() at ams.go
	// (which reads sess.source under connMu) cannot interleave even in the
	// theoretical case of a goroutine surviving across reconnect cycles.
	sess.tx.connMu.Lock()
	if sess.source.NetID == [6]byte{} {
		localAddr, ok := sess.tx.connection.LocalAddr().(*net.TCPAddr)
		if !ok {
			sess.tx.connMu.Unlock()
			return fmt.Errorf("unexpected local address type: %T", sess.tx.connection.LocalAddr())
		}
		ip := localAddr.IP.To4()
		if ip != nil {
			// If callbackIP is set (WithHostIP), use it for source NetID so that AMS
			// packet headers match the route the PLC registered. On multi-homed machines
			// the TCP source IP can differ from the IP used for route registration.
			if sess.callbackIP != "" {
				if cbIP := net.ParseIP(sess.callbackIP).To4(); cbIP != nil {
					ip = cbIP
				}
			}
			sess.source.NetID = [6]byte{ip[0], ip[1], ip[2], ip[3], 1, 1}
			sess.logger.Info("auto-derived source AMS NetID from local IP",
				"netid", sess.source.NetIDString())
		}

		// NAT/Docker detection: compare TCP and UDP source IPs
		if sess.callbackIP == "" && ip != nil {
			udpConn, udpErr := net.DialTimeout("udp4", net.JoinHostPort(sess.ip, strconv.Itoa(sess.effectiveRouterPort())), 2*time.Second)
			if udpErr == nil {
				udpAddr, ok := udpConn.LocalAddr().(*net.UDPAddr)
				udpConn.Close()
				if ok {
					udpIP := udpAddr.IP.To4()
					if udpIP != nil && !ip.Equal(udpIP) {
						sess.logger.Warn("TCP and UDP source IPs differ — possible NAT/Docker/VPN",
							"tcpIP", ip.String(), "udpIP", udpIP.String(),
							"hint", "set WithHostIP() to the IP the PLC can reach")
					}
				}
			}
		}
	}
	sess.tx.connMu.Unlock()

	// One snapshot for the three log lines below, taken under the lock that guards
	// the field (see sourceAddr): a rival Reconnect's localHandshake can be writing
	// it, and these lines are exactly the diagnostics an operator uses to decide
	// whether their NetID configuration is wrong.
	sourceAddr := sess.sourceAddr()
	sourceIP := sourceAddr.NetID
	// Log container detection — auto-derived NetID works in containers because
	// the PLC stores the UDP source IP (post-NAT) for routes, not the computerName tag.
	if sess.callbackIP == "" && isRunningInContainer() {
		sess.logger.Info("container detected — auto-derived NetID will be used for route registration",
			"netidIP", fmt.Sprintf("%d.%d.%d.%d", sourceIP[0], sourceIP[1], sourceIP[2], sourceIP[3]))
	}

	// Log ADS-level addressing (what matters for AMS routing, may differ from TCP)
	routeHostIP := sess.callbackIP
	if routeHostIP == "" {
		routeHostIP = fmt.Sprintf("%d.%d.%d.%d (from NetID, PLC will use UDP source IP)", sourceIP[0], sourceIP[1], sourceIP[2], sourceIP[3])
	}
	sess.logger.Info("ADS addressing",
		"sourceNetID", sourceAddr.NetIDString(),
		"routeHostIP", routeHostIP,
		"target", sess.target.String())

	sess.logger.Log(context.Background(), LevelTrace, "connected")
	// Session and Client share the *transport pointer (no re-dial); the Client
	// owns the listen / transmit / recvWorker goroutines.
	sess.publishWiredClient()
	// Clear AFTER the workers are up, so disconnected=false implies transmitWorker
	// is running. Connect never cleared it and got away with it only because a rival
	// Reconnect did; with that spawn suppressed the stale true survived into the
	// retry and failed every request on a perfectly good socket.
	sess.tx.disconnected.Store(false)
	// If this device is already known to answer on a connection it opens to us, bind
	// before probing: otherwise every session pays the probe timeout plus the
	// activation budget to rediscover it and registers a route it did not need --
	// ~18s per Connect, against ~18ms once the answer can be heard.
	if !sess.peerFallbackDisabled && isKnownPeerRouteHost(sess.peerRouteCacheKey()) {
		if err := sess.startPeerListener(); err != nil {
			// Warn, not Debug: this names a port conflict an operator has to resolve
			// (usually a local TwinCAT router owning 48898), and swallowing it is
			// what made the same failure invisible before.
			sess.logger.Warn("could not bind the inbound AMS port for a device known to need it; requests may all time out",
				"host", sess.ip, "error", err,
				"hint", "pass WithAmsPeerListen(port) to use a different port, or WithoutAmsPeerFallback() to opt out")
		} else {
			sess.logger.Info("device is known to answer on its own connection; listening before probing", "host", sess.ip)
		}
	}
	if local {
		if err := sess.localHandshake(); err != nil {
			sess.tearDownAndReset()
			return err
		}
	}

	// A successful route-activation probe already carries the symbol version, so
	// track whether we have one and skip the duplicate read further down.
	var (
		symbolVersion uint8
		haveVersion   bool
	)
	// Probe first, register only if the route is missing. Registration is UDP but
	// the probe is an ADS command, so the workers must be running; after a
	// registration the TCP connection is rebuilt, since the PLC may close one from a
	// previously unknown NetID.
	if !sess.route.shouldSkip() {
		registered, err := sess.ensureRouteOnConnect(ctx)
		if err != nil {
			// WithRoute is explicit: swallowing this leaves every later command failing
			// with TargetNotFound on a connection that "succeeded". Tear down first --
			// a Client is already published on an open socket.
			sess.tearDownAndReset()
			return fmt.Errorf("route registration failed during connect: %w", err)
		}
		if registered {
			// TCP reconnect — PLC may reset connections from previously-unknown NetIDs.
			// Shut down goroutines, close TCP, redial, restart.
			sess.tearDownAndReset()
			sess.lifecycle.reconnectAttempts.Add(1)
			if err := sess.dialAndStart(); err != nil {
				return fmt.Errorf("TCP reconnect after route registration failed: %w", err)
			}
			sess.logger.Info("TCP reconnected after route registration")
			// Do not report success until the PLC actually serves the new route, or
			// the caller gets a Connect that worked and a session that times out.
			// Connect's own ctx is safe to pass per attempt: no teardown replaces it.
			probedVersion, err := sess.awaitRouteActive(func() context.Context { return ctx })
			if err != nil {
				// A device answering on a connection IT opens cannot pass this probe
				// however healthy the route is -- our socket stays silent because the
				// reply goes to the other one. Try the fallback before condemning the
				// route; the route branch used to return before it could run.
				if errors.Is(err, ErrRuntimeNotRunning) {
					// The route works; the runtime does not. Come up and wait — the
					// state poll and the gates on the symbol calls carry it from here.
					haveVersion = false
				} else if rescued, ferr := sess.tryPeerFallback(ctx); rescued {
					sess.logger.Warn("route probe was silent, but the PLC answers on a connection it opens to us; continuing",
						"host", sess.ip)
					haveVersion = false
				} else {
					if ferr != nil {
						err = fmt.Errorf("%w (the peer-route fallback could not run: %w)", err, ferr)
					}
					// The redial published a Client, so this path owns tearing it down.
					sess.tearDownAndReset()
					return fmt.Errorf("route registration during connect: %w", err)
				}
			} else {
				// The ordinary probe worked, so this device no longer needs the inbound
				// listener; forgetPeerRouteHostIfUnused drops the fact for every path.
				// The winning probe was a GetSymbolVersion, so seed the cache from it
				// rather than repeating the request.
				haveVersion, symbolVersion = true, probedVersion
			}
		}

	}

	// Read the symbol version for change detection. Failing is not fatal -- TC2 can
	// refuse this one service while alive -- but total SILENCE is. Lives here, not in
	// the route branch, so callers with a pre-registered route are checked too.
	if !haveVersion {
		symbolVersion, err = sess.client.Load().GetSymbolVersion(ctx)
		haveVersion = err == nil
		switch {
		case err == nil:
		case errors.Is(err, ErrTransportClosed):
			// The link died mid-connect; reporting success hands back a dead session.
			// The addressing hint goes in the RETURNED error, not just the log, and
			// which hint depends on whether the connection ever carried a frame. A
			// sentinel carries it so callers need not match strings.
			hint := resetAfterConnectHint(sess.sourceAddr(), sess.target)
			verdict := ErrRouteNotServed
			if c := sess.client.Load(); c != nil && c.wasEstablished() {
				hint = establishedDropHint()
				verdict = ErrEstablishedDropped
			}
			sess.tearDownAndReset()
			sess.transitionState(SessionStateDisconnected)
			return fmt.Errorf("transport dropped during connect to %s: %w: %w (%s)",
				sess.ip, verdict, err, hint)
		case isUnservedError(err):
			// Second opinion before condemning the link: ReadState is the most
			// universally supported service there is, so if THAT is also met with
			// silence the device is not talking to us at all.
			if _, serr := sess.client.Load().ReadState(ctx); isUnservedError(serr) {
				// Total silence. Before giving up: the device may be answering on a
				// connection it opens to us rather than on ours.
				rescued, ferr := sess.tryPeerFallback(ctx)
				if rescued {
					haveVersion = false // the probe above never got a value
					break
				}
				sess.tearDownAndReset()
				sess.transitionState(SessionStateDisconnected)
				hint := "a stale or duplicate route entry for source NetID " + sess.sourceAddr().NetIDString() +
					", or another client using this IP, can hold a TwinCAT router in this state"
				if ferr != nil {
					hint += "; the peer-route fallback could not run: " + ferr.Error()
				}
				return fmt.Errorf("PLC at %s accepted the connection but answered neither GetSymbolVersion nor ReadState: %w (%s)",
					sess.ip, err, hint)
			}
			sess.logger.Debug("could not read symbol version during connect, but the PLC is answering", "error", err)
		default:
			sess.logger.Debug("could not read symbol version during connect", "error", err)
		}
	}
	if haveVersion {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = symbolVersion
		sess.cache.lock.Unlock()
	}
	// Poll the system service for the runtime state from here on. Connect itself
	// deliberately still succeeds against a runtime in CONFIG — the session is
	// usable, it just has no runtime to talk to yet — and the poll is what lets the
	// symbol and subscription calls say so instead of failing obscurely.
	sess.startRuntimeStateWatch()
	// One synchronous read before returning, so the very first LoadSymbols or
	// subscribe already has evidence. Waiting for the poller's first tick would
	// leave that call to fail the old obscure way — measured on a PLC in CONFIG:
	// "ADS error in Read: 0xF008", which is an index group, not a return code.
	if state, serr := sess.readRuntimeState(ctx, true); serr != nil {
		sess.logger.Debug("could not read the runtime state from the system service at connect", "error", serr)
	} else if state != ADSStateRun {
		sess.logger.Warn("connected, but the PLC runtime is not in RUN: symbol and subscription calls will refuse until it returns",
			"state", uint16(state), "detail", "in CONFIG the runtime port does not exist, so those calls cannot succeed")
	}
	// This Connect worked, and if it never heard from the device on a connection the
	// device opened, the listener is not needed whatever an earlier session decided.
	// Here rather than in the branches: only a Connect about to report success has
	// earned the right to overwrite what a previous one learned.
	sess.forgetPeerRouteHostIfUnused()
	sess.forgetOnlineChangeWatch()
	sess.enterConnected()
	sess.lifecycle.flapMu.Lock()
	sess.lifecycle.lastConnectedAt = time.Now()
	sess.lifecycle.flapMu.Unlock()
	sess.watchOnlineChanges(ctx)
	return nil
}

// routeProbeRetryDelay is how long we wait between the first probe attempt
// and the redial-retry. Picked to give a TwinCAT PLC time to release a TCP
// slot held by a recently-closed connection from the same source IP
// (~500ms is empirically enough on TC3 4024.x; tunable if needed).
const routeProbeRetryDelay = 500 * time.Millisecond

const (
	// How long a probe failure is treated as a briefly deaf router rather than a
	// missing route, and how often identify is retried inside it. Measured ~8s
	// of silence after a client restart on a TC3 4024; 20s leaves margin.
	routerAwakePoll = 1 * time.Second
	// How long to keep re-probing a live router before concluding the route is
	// genuinely missing. Measured: a probe that failed at 1.6s succeeded 36s later
	// with nothing registered in between.
	routeProbeGrace = 30 * time.Second
)

// var, not const: tests shorten it rather than waiting out the real grace.
var routerDeafGrace = 20 * time.Second

// awaitRouterAwake waits until the PLC's AMS router answers identify, or reports
// ErrRouterUnresponsive after routerDeafGrace. Identify needs no route and no TCP
// slot, so silence there means the router is serving nobody -- the one case where
// a failed route probe says nothing about whether the route exists.
func (sess *Session) awaitRouterAwake(ctx context.Context) error {
	deadline := time.Now().Add(routerDeafGrace)
	for attempt := 1; ; attempt++ {
		probeCtx, cancel := context.WithTimeout(ctx, routerAwakePoll)
		_, err := sess.identify(probeCtx)
		cancel()
		if err == nil {
			if attempt > 1 {
				sess.logger.Info("the PLC's AMS router is answering again",
					"waited", time.Since(deadline.Add(-routerDeafGrace)).Round(time.Second))
			}
			return nil
		}
		if ctx.Err() != nil {
			return fmt.Errorf("waiting for the PLC's AMS router: %w", ctx.Err())
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("%w: no identify answer in %v", ErrRouterUnresponsive, routerDeafGrace)
		}
		if attempt == 1 {
			sess.logger.Info("the PLC's AMS router is not answering; waiting for it rather than assuming the route is missing",
				"grace", routerDeafGrace, "error", err)
		}
		select {
		case <-time.After(routerAwakePoll):
		case <-ctx.Done():
			return fmt.Errorf("waiting for the PLC's AMS router: %w", ctx.Err())
		}
	}
}

// ensureRouteOnConnect probes the PLC and registers a route if needed. Reports
// whether one was added, in which case the caller should reconnect. On a
// transport-level probe failure it redials and retries rather than registering,
// since a transient slot conflict looks identical to a missing route.
func (sess *Session) ensureRouteOnConnect(ctx context.Context) (registered bool, err error) {
	if sess.isClosed() {
		return false, errSessionClosed
	}

	// Disarm ondrop for the whole call: an RST during the probe is normal when the
	// route is missing, and would otherwise spawn a Reconnect racing our own
	// AddRoute/redial. Re-armed by defer. beginHandshake rides along so the
	// expected probe faults do not surface as ERROR.
	if oldClient := sess.client.Load(); oldClient != nil {
		oldClient.SetOnDrop(nil)
		oldClient.beginHandshake()
	}
	defer func() {
		if c := sess.client.Load(); c != nil {
			c.endHandshake()
			c.SetOnDrop(sess.triggerReconnect)
		}
	}()

	// Force mode → always register
	if sess.route.forceRouteRegistration {
		sess.logger.Info("registering route (force mode)")
		err = sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password))
		if err == nil {
			sess.route.markRegistered()
		}
		return err == nil, err
	}

	// First probe attempt
	_, probeErr := sess.probeRouteVersion(ctx)
	if probeErr == nil {
		sess.logger.Info("route already exists on PLC, skipping registration")
		sess.route.routeProbeFailures.Store(0)
		return false, nil
	}

	if sess.isClosed() {
		return false, fmt.Errorf("%w during route probe", errSessionClosed)
	}

	// A dead transport looks exactly like a missing route, and registering on it
	// evicts sibling TCPs (Beckhoff #49): redial and probe again first.
	if isTransportDead(probeErr) {
		// A deaf router cannot answer a probe OR a registration, so registering is
		// pointless; report it as retryable instead. Measured at ~8s on a TC3 4024.
		if err := sess.awaitRouterAwake(ctx); err != nil {
			return false, err
		}
		// The router is alive, so the route it holds is intact and only the TCP
		// path is failing. Keep re-probing for the grace rather than registering a
		// route that already exists: measured on a TC3 4024, one retry at 1.6s was
		// short and the same probe succeeded 36s later, having registered nothing.
		deadline := time.Now().Add(routeProbeGrace)
		for attempt := 1; ; attempt++ {
			sess.logger.Info("route probe failed at transport layer; retrying rather than registering a route the PLC may already hold",
				"error", probeErr, "delay", routeProbeRetryDelay, "attempt", attempt)
			// ctx-aware sleep: honor caller cancellation. Plain time.Sleep
			// would block the full delay even if the caller has given up.
			select {
			case <-time.After(routeProbeRetryDelay):
			case <-ctx.Done():
				return false, fmt.Errorf("route probe retry aborted: %w", ctx.Err())
			}
			if dialErr := sess.redialDuringHandshake(); dialErr != nil {
				return false, fmt.Errorf("redial during route probe retry: %w", dialErr)
			}
			// redialDuringHandshake leaves ondrop disarmed and the new Client in a
			// handshake region, which is what the rest of ensureRouteOnConnect needs;
			// the deferred re-arm at function exit restores the production handler.
			if sess.isClosed() {
				return false, fmt.Errorf("%w during route probe retry", errSessionClosed)
			}
			_, retryErr := sess.probeRouteVersion(ctx)
			if retryErr == nil {
				sess.logger.Info("route already exists on PLC (confirmed after retry)", "attempts", attempt)
				sess.route.routeProbeFailures.Store(0)
				return false, nil
			}
			probeErr = fmt.Errorf("probe failed after %d retries: %w", attempt, retryErr)
			// Anything but a transport flap is a real answer: stop and let the
			// registration below deal with it.
			if !isTransportDead(retryErr) || time.Now().After(deadline) {
				break
			}
		}
	}

	// Definite probe failure → register, unless this session did so recently.
	sess.route.routeProbeFailures.Add(1)
	if !sess.route.mayRegister() {
		sess.logger.Info("route probe failed but this session already registered the route; not registering again",
			"error", probeErr)
		return false, nil
	}
	sess.logger.Info("route probe failed, registering route", "error", probeErr)
	err = sess.AddRoute(ctx, sess.route.name, sess.route.username, string(sess.route.password))
	if err == nil {
		sess.route.markRegistered()
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// Route activation: the router acks an AddRoute before it necessarily serves it,
// and until then requests are dropped in silence. Re-probe until it answers, so
// Connect either works or fails honestly. The ceiling is generous because only a
// route that never comes live pays it.
const (
	defaultRouteActivationTimeout = 10 * time.Second
	routeActivationPollDelay      = 250 * time.Millisecond
	minRouteActivationProbe       = 500 * time.Millisecond
	maxRouteActivationProbe       = 2 * time.Second

	// Caps the TCP connections one activation window may burn -- uncapped it
	// redialled on every poll, ~40 sockets in 11s, each evicting its own predecessor
	// since the router keeps one TCP per host (Beckhoff #49).
	maxRouteActivationRedials = 3
	// redialBackoffBase/redialBackoffMax bound the wait between redials. The wait
	// happens BEFORE the redial, which is what gives the PLC time to release the
	// slot the previous connection held -- see awaitRouteActive.
	redialBackoffBase = 250 * time.Millisecond
	redialBackoffMax  = 2 * time.Second
)

// redialBackoff returns the wait before the nth redial of an activation window
// (n=0 is the first). Shift-with-cap: 250ms, 500ms, 1s, then flat. Pure and
// separate because a loop that waits wrong is invisible -- it just retries at the
// wrong rate.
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
	return errors.Is(err, ErrTransportClosed) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, syscall.ECONNRESET)
}

// routeActivationBudget returns the total wait and the per-probe timeout
// derived from it. Deriving the probe timeout keeps a shortened total
// coherent — a fixed probe timeout larger than the total would allow exactly
// one attempt, and that attempt would overrun the budget.
func (sess *Session) routeActivationBudget() (total, probe time.Duration) {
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

// defaultStateWatchInterval is how often the runtime-state poller runs. Fixed, not
// derived from the heartbeat cycle: that coupling let WithNotificationHeartbeat
// silently stale the CONFIG gate by half a minute.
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

// effectiveRouterPort is the UDP router port for this session, falling back to
// the protocol default for a Session built without going through NewSession
// (test helpers do this).
func (sess *Session) effectiveRouterPort() int {
	if sess.routerPort > 0 {
		return sess.routerPort
	}
	return routePort
}

// currentLifecycleCtx returns the live lifecycle context. tearDownAndReset cancels
// the old one and installs a fresh one under ctxMu, so anything spanning a
// teardown must re-read rather than capture it, and a bare read races the swap.
func (sess *Session) currentLifecycleCtx() context.Context {
	sess.lifecycle.ctxMu.RLock()
	defer sess.lifecycle.ctxMu.RUnlock()
	return sess.lifecycle.ctx
}

// waitDuringActivation sleeps during an activation window, honouring three stop
// signals. The third is why it exists: the attempt ctx is the caller's own, which
// Close does not cancel, so a two-arm select would wake after Close returned and
// dial a fresh socket.
func (sess *Session) waitDuringActivation(ctxFor func() context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-sess.lifecycle.closedCh:
		return fmt.Errorf("%w while waiting for route activation", errSessionClosed)
	case <-ctxFor().Done():
		return fmt.Errorf("route activation wait aborted: %w", ctxFor().Err())
	}
}

// redialDuringHandshake replaces the transport mid-handshake, setting
// tx.disconnected across the gap and re-disarming ondrop, which publishWiredClient
// arms on every new Client -- without that an RST spawns the rival Reconnect the
// disarm prevents. Holds dialMu for the pair.
func (sess *Session) redialDuringHandshake() error {
	sess.lifecycle.dialMu.Lock()
	defer sess.lifecycle.dialMu.Unlock()
	sess.tx.disconnected.Store(true)
	sess.tearDownAndReset()
	if err := sess.dialAndStart(); err != nil {
		return err
	}
	if c := sess.client.Load(); c != nil {
		c.SetOnDrop(nil)
		c.beginHandshake()
	}
	return nil
}

// awaitRouteActive re-probes after a registration until one round-trips, redialing
// when the PLC drops mid-probe. ctxFor is a function because the redial replaces
// lifecycle.ctx, and passing it by value would cancel the loop's own context.
// ondrop stays disarmed so an RST cannot spawn a rival Reconnect.
func (sess *Session) awaitRouteActive(ctxFor func() context.Context) (uint8, error) {
	if c := sess.client.Load(); c != nil {
		c.SetOnDrop(nil)
		c.beginHandshake()
	}
	defer func() {
		if c := sess.client.Load(); c != nil {
			c.endHandshake()
			c.SetOnDrop(sess.triggerReconnect)
		}
	}()

	total, probeTimeout := sess.routeActivationBudget()
	deadline := time.Now().Add(total)
	var lastErr error
	// redials counts sockets this window has burned, capped by
	// maxRouteActivationRedials. Goroutine-local: one activation window has one
	// owner, either Connect or the reconnect goroutine.
	redials := 0
	for attempt := 1; ; attempt++ {
		if sess.isClosed() {
			return 0, fmt.Errorf("%w while waiting for route activation", errSessionClosed)
		}
		ctx := ctxFor()
		probeCtx, cancel := context.WithTimeout(ctx, probeTimeout)
		version, err := sess.probeRouteVersion(probeCtx)
		cancel()
		lastErr = err
		if lastErr == nil {
			sess.route.routeProbeFailures.Store(0)
			if attempt > 1 {
				sess.logger.Info("route active after registration", "probeAttempts", attempt)
			}
			return version, nil
		}
		// The probe reads the symbol version off the RUNTIME port, which does not
		// exist in CONFIG. Ask the system service instead: if it answers, the route
		// is being served and only the runtime is missing -- otherwise a session
		// starting while the PLC is in CONFIG dies here instead of waiting.
		stateCtx, stateCancel := context.WithTimeout(ctxFor(), probeTimeout)
		state, serr := sess.readRuntimeState(stateCtx, false)
		stateCancel()
		if serr == nil && state != ADSStateRun {
			sess.route.routeProbeFailures.Store(0)
			sess.logger.Warn("route is active but the PLC runtime is not in RUN; connecting anyway and waiting for it",
				"state", uint16(state), "probeAttempts", attempt)
			// ErrRuntimeNotRunning, not (0, nil): the route is proven but no version
			// was read, and reporting 0 as the real version disables
			// online-change detection and skips the liveness block.
			return 0, fmt.Errorf("route is served but %w (ADS state %d)", ErrRuntimeNotRunning, uint16(state))
		}
		if !time.Now().Before(deadline) {
			break
		}
		if isTransportDead(lastErr) {
			// Budget spent and no socket left: every further probe fails instantly, so
			// polling on is a tight spin that cannot discover anything. Without this,
			// capping the redials makes the loop worse rather than better.
			if redials >= maxRouteActivationRedials {
				sess.logger.Error("route activation gave up: redial budget spent and the transport is gone",
					"attempt", attempt, "redials", redials, "error", lastErr)
				break
			}
			wait := redialBackoff(redials)
			sess.logger.Debug("route not served by PLC yet, waiting then redialing",
				"attempt", attempt, "error", lastErr, "delay", wait, "redials", redials)
			// The wait comes BEFORE the redial: dialing straight after our own close is
			// the worst moment, since the PLC still holds the slot the closed
			// connection occupied and the new one gets refused. Costs nothing -- the
			// budget is spent waiting either way.
			if err := sess.waitDuringActivation(ctxFor, wait); err != nil {
				return 0, err
			}
			if sess.isClosed() {
				return 0, fmt.Errorf("%w while waiting for route activation", errSessionClosed)
			}
			if err := sess.redialDuringHandshake(); err != nil {
				return 0, fmt.Errorf("redial while waiting for route activation: %w", err)
			}
			redials++
			continue
		}
		sess.logger.Debug("route not served by PLC yet, re-probing",
			"attempt", attempt, "error", lastErr, "delay", routeActivationPollDelay)
		if err := sess.waitDuringActivation(ctxFor, routeActivationPollDelay); err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("route %q was registered but the PLC did not serve it within %v (%d redials): %w",
		sess.route.name, total, redials, lastErr)
}

// probeRouteVersion sends a GetSymbolVersion to verify the PLC accepts our source
// NetID. The route is proven by the round-trip succeeding at all; the version is a
// free by-product, saving a caller an identical second trip.
func (sess *Session) probeRouteVersion(ctx context.Context) (uint8, error) {
	return sess.client.Load().GetSymbolVersion(ctx)
}

// handleStaleDetection runs the configured online-change strategy for a PLC code
// in the R-CACHE-009 set, reporting whether it handled the code. The user callback
// fires in its own goroutine (R-SES-007). Ignore surfaces the error unchanged,
// Close terminates asynchronously, AutoReload reloads and resubscribes.
func (sess *Session) handleStaleDetection(rc ReturnCode) (stale bool, reason Reason) {
	stale, reason = detectStaleCache(rc)
	if !stale {
		return false, ""
	}
	sess.logger.Warn("stale-cache detection",
		"code", rc, "reason", reason, "strategy", sess.versionStrategy)
	switch sess.versionStrategy {
	case SymbolVersionIgnore:
		// Mark all active notification handles stale — next sample for each
		// handle will carry Update.Stale=true with this reason. The original
		// error surfaces to the calling op via the existing errors.As
		// intercept.
		sess.markAllHandlesStale(reason)
		if sess.versionCallback != nil {
			go sess.versionCallback(reason)
		}
	case SymbolVersionClose:
		if sess.versionCallback != nil {
			go sess.versionCallback(reason)
		}
		go sess.closeOnStaleDetection(reason)
	case SymbolVersionAutoReload:
		// CAS gates both the reload goroutine AND the callback so N
		// concurrent triggers fire one callback total (R-SES-011
		// "once per detection"). Without this, the callback was launched
		// unconditionally above and N triggers fired N callbacks.
		if sess.reloadInProgress.CompareAndSwap(false, true) {
			if sess.versionCallback != nil {
				go sess.versionCallback(reason)
			}
			go sess.autoReloadOnStaleDetection(reason)
		}
	default:
	}
	return true, reason
}

// markSymbolStale flags the next notification sample for handle h to be
// delivered with Update.Stale=true and Update.Reason=reason. One-shot —
// consumed on first delivery via consumeStaleFlag (R-NOT-017).
func (sess *Session) markSymbolStale(handle uint32, reason Reason) {
	sess.staleHandlesMu.Lock()
	defer sess.staleHandlesMu.Unlock()
	if sess.staleHandles == nil {
		sess.staleHandles = map[uint32]Reason{}
	}
	sess.staleHandles[handle] = reason
}

// consumeStaleFlag returns the pending stale reason for handle h and
// clears the entry. Returns ("", false) if no pending flag (R-NOT-017).
func (sess *Session) consumeStaleFlag(handle uint32) (Reason, bool) {
	sess.staleHandlesMu.Lock()
	defer sess.staleHandlesMu.Unlock()
	r, ok := sess.staleHandles[handle]
	if ok {
		delete(sess.staleHandles, handle)
	}
	return r, ok
}

// markAllHandlesStale flags every active handle's next sample with reason. Lock
// order: notifications.lock then staleHandlesMu, never cache.lock. Nil-guarded for
// bare Session{} literals in tests.
func (sess *Session) markAllHandlesStale(reason Reason) {
	if sess.notifications == nil {
		return
	}
	sess.notifications.lock.Lock()
	handles := make([]uint32, 0, len(sess.notifications.activeNotifications))
	for h := range sess.notifications.activeNotifications {
		handles = append(handles, h)
	}
	sess.notifications.lock.Unlock()
	for _, h := range handles {
		sess.markSymbolStale(h, reason)
	}
}

// closeOnStaleDetection terminates the session under SymbolVersionClose, in its
// own goroutine so the calling Read/Write does not block. Fires onDisconnect
// before Close so observers see the event even though we initiated it.
func (sess *Session) closeOnStaleDetection(reason Reason) {
	sess.logger.Info("Close strategy fired on stale-cache detection", "reason", reason)
	if sess.onDisconnect != nil && !sess.isClosed() {
		go sess.onDisconnect()
	}
	if err := sess.Close(); err != nil {
		sess.logger.Warn("Close error during stale-detection shutdown", "err", err)
	}
}

// tryRecordReloadAttempt prunes attempts outside the sliding window then
// records a new attempt and returns true. Returns false when the cap is
// exhausted within the window — caller MUST then degrade to Ignore
// (R-CACHE-013).
func (sess *Session) tryRecordReloadAttempt() bool {
	sess.reloadMu.Lock()
	defer sess.reloadMu.Unlock()
	now := time.Now()
	cutoff := now.Add(-sess.reloadWindow)
	pruned := sess.reloadAttempts[:0]
	for _, t := range sess.reloadAttempts {
		if t.After(cutoff) {
			pruned = append(pruned, t)
		}
	}
	sess.reloadAttempts = pruned
	if len(sess.reloadAttempts) >= sess.maxReloadAttempts {
		return false
	}
	sess.reloadAttempts = append(sess.reloadAttempts, now)
	return true
}

// autoReloadOnStaleDetection re-discovers and resubscribes under
// SymbolVersionAutoReload. Capped (R-CACHE-013): on exhaustion it warns, fires
// ReasonReloadCapExhausted and degrades to Ignore until the window slides out.
func (sess *Session) autoReloadOnStaleDetection(reason Reason) {
	defer sess.reloadInProgress.Store(false)
	if sess.parkReloadOutsideRun() {
		return
	}
	if !sess.tryRecordReloadAttempt() {
		sess.logger.Warn("reload cap exhausted - degrading to Ignore",
			"reason", reason, "max", sess.maxReloadAttempts, "window", sess.reloadWindow)
		sess.markAllHandlesStale(reason) // what Ignore does: the next samples carry the flag
		if sess.versionCallback != nil {
			go sess.versionCallback(ReasonReloadCapExhausted)
		}
		return
	}

	if sess.isClosed() {
		sess.logger.Debug("auto-reload skipped - session closed", "reason", reason)
		return
	}

	// Mark surviving handles Stale during reload window — any sample that
	// sneaks through the old handle pre-resubscribe carries
	// Reason=ReasonReloadInProgress so consumers can distinguish in-flight
	// from post-reload data.
	sess.markAllHandlesStale(ReasonReloadInProgress)

	sess.logger.Info("auto-reload starting", "reason", reason)
	// Bump epoch first so any in-flight retry helpers observing epoch
	// will see the change immediately (R-CACHE-003).
	sess.bumpEpoch()
	// What is in use is noted first, then every handle dropped at once: a dead
	// handle number can come back for another variable (R-CACHE-004).
	inUse, types, fullTable := sess.symbolsInUse()
	sess.cache.lock.Lock()
	zeroOldSymbolHandles(sess.cache.symbols)
	sess.cache.lock.Unlock()

	if err := sess.reloadChangedSymbols(inUse, types, fullTable); err != nil {
		if sess.parkReloadOutsideRun() {
			return
		}
		sess.logger.Error("auto-reload failed", "err", err)
		return
	}
	sess.logger.Info("auto-reload complete")
	if sess.onReconnect != nil {
		go sess.onReconnect()
	}
}

// parkReloadOutsideRun defers the reload to the next RUN when the PLC is known
// to be elsewhere: outside RUN the runtime port is gone and every lookup fails.
func (sess *Session) parkReloadOutsideRun() bool {
	if st, known := sess.knownRuntimeState(); !known || st == ADSStateRun {
		return false
	}
	sess.reloadOnRun.Store(true)
	sess.logger.Info("auto-reload waits for the PLC to return to RUN")
	return true
}

// reloadRetryDelays are the pauses between checks the PLC did not answer.
var reloadRetryDelays = []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}

// reloadChangedSymbols compares the symbols in use with the PLC and
// re-subscribes only those that changed; the rest keep their subscriptions and
// get new handles on next use (R-CACHE-004). A check that keeps failing in RUN
// falls back to reloading everything in the session's discovery mode.
func (sess *Session) reloadChangedSymbols(inUse []symbolInUse, types map[string]SymbolUploadDataType, fullTable bool) error {
	start := time.Now()
	var err error
	for attempt := 0; ; attempt++ {
		var changed []string
		changed, err = sess.checkSymbolsInUse(sess.currentLifecycleCtx(), inUse, types, fullTable)
		if err == nil {
			sess.logger.Info("symbols checked after the symbol version changed",
				"changed", changed, "took", time.Since(start).Round(time.Millisecond))
			return nil
		}
		if attempt == len(reloadRetryDelays) {
			break
		}
		if st, known := sess.knownRuntimeState(); known && st != ADSStateRun {
			return err
		}
		sess.logger.Debug("checking the symbols after a symbol version change failed; trying again",
			"error", err, "in", reloadRetryDelays[attempt])
		select {
		case <-sess.lifecycle.closedCh:
			return err
		case <-time.After(reloadRetryDelays[attempt]):
		}
	}
	sess.logger.Warn("checking the symbols after a symbol version change failed; reloading all symbols and re-subscribing",
		"error", err)
	return sess.reloadSymbolsAndResubscribe()
}

// reloadSymbolsAndResubscribe re-runs discovery and resubscribes after an online
// change, deleting the old handles first: left behind they hold table slots for
// ~10 min and repeated changes flood the router (Beckhoff #268).
func (sess *Session) reloadSymbolsAndResubscribe() error {
	// One sequence under resubscribeMu: a heartbeat recovery adding chunks meanwhile
	// re-added the configs this reload re-adds, and both lost some to "duplicate".
	sess.notifications.resubscribeMu.Lock()
	defer sess.notifications.resubscribeMu.Unlock()
	// Transport is alive here, so quiesce dispatch: samples still arriving for the
	// handles being deleted are race-window noise, not orphans.
	oldHandles := sess.takeNotificationHandles(true)
	sess.releaseNotificationHandles(sess.currentLifecycleCtx(), oldHandles, "auto-reload before resubscribe")

	// In the session's own discovery mode: a full upload for a session that
	// loaded the table, the names in use for one that resolves on demand.
	if err := sess.reloadSymbols(); err != nil {
		return fmt.Errorf("reloading symbols: %w", err)
	}
	return sess.resubscribeNotificationsLocked()
}

// trackGoroutine registers a background goroutine with the session's WaitGroup and
// starts it, refusing once closed. Callers holding resources for it (a semaphore
// slot, a throttle entry) must release them when this returns false.
func (sess *Session) trackGoroutine(fn func()) bool {
	return sess.trackGoroutineOn(&sess.lifecycle.waitGroup, fn)
}

// trackGoroutineOn is trackGoroutine against a specific WaitGroup. Choose by
// lifetime or reconnect deadlocks: tearDownAndReset waits lifecycle.waitGroup on
// every reconnect, so only self-finishing goroutines belong there. Session-lived
// ones (peer accept, heartbeat, state watch) need their own group, waited by Close.
func (sess *Session) trackGoroutineOn(wg *sync.WaitGroup, fn func()) bool {
	sess.lifecycle.spawnMu.Lock()
	defer sess.lifecycle.spawnMu.Unlock()
	// closedCh, not isClosed(): isClosed() reads the FSM, and closedCh is closed
	// first (and by paths like giveUpReconnecting that signal shutdown before the
	// state settles). The earliest signal is the one that has to gate the Add.
	select {
	case <-sess.lifecycle.closedCh:
		return false
	default:
	}
	if sess.isClosed() {
		return false
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		fn()
	}()
	return true
}

// admitBackgroundWork reports whether work touching PLC state may still start.
// Shares spawnMu with markClosed so "not closed" and "we have begun" are one
// decision: a bare isClosed() leaves a window where Close finishes its release and
// the work re-registers handles nobody will delete.
func (sess *Session) admitBackgroundWork() bool {
	sess.lifecycle.spawnMu.Lock()
	defer sess.lifecycle.spawnMu.Unlock()
	select {
	case <-sess.lifecycle.closedCh:
		return false
	default:
	}
	return !sess.isClosed()
}

// markClosed closes the closedCh signal channel exactly once. Safe for
// concurrent invocation from Close() and from Reconnect-exhaustion path.
func (sess *Session) markClosed() {
	// Under spawnMu so it pairs with trackGoroutine: once this returns, every
	// subsequent registration attempt sees the session closed and declines, so the
	// Wait that follows cannot race an Add.
	sess.lifecycle.spawnMu.Lock()
	defer sess.lifecycle.spawnMu.Unlock()
	sess.lifecycle.closedOnce.Do(func() {
		close(sess.lifecycle.closedCh)
	})
}

// releasePLCResources frees notifications and, while the transport is alive,
// symbol handles. Notification cleanup runs even disconnected: the PLC keys
// subscriptions by source NetID and would deliver them to the next session using
// it. Stranded symbol handles are harmless and get reaped on route timeout.
func (sess *Session) releasePLCResources(wasDisconnected bool) {
	// Terminal, so no need to quiesce dispatch. Takes the heartbeat with it, which
	// is why Close no longer releases that separately.
	handles := sess.takeNotificationHandles(false)
	// The online-change counter's registration goes too, or the PLC is left to
	// clean it up after the socket closes.
	if h := sess.onlineChange.notif.Swap(0); h != 0 {
		handles = append(handles, h)
	}
	if len(handles) > 0 {
		deleted := sess.bestEffortDeleteNotifications(sess.currentLifecycleCtx(), handles)
		sess.logger.Info("releasePLCResources: best-effort notification cleanup",
			"requested", len(handles), "deleted", deleted,
			"wasDisconnected", wasDisconnected)
	}

	if wasDisconnected {
		sess.logger.Info("already disconnected, skipping handle cleanup")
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
		sess.logger.Warn("releasePLCResources: handle cleanup stopped",
			"error", err, "released", released, "remaining", len(symHandles)-released)
	case released < len(symHandles):
		sess.logger.Warn("releasePLCResources: the PLC refused some handle releases",
			"released", released, "refused", len(symHandles)-released)
	default:
		sess.logger.Debug("releasePLCResources: symbol handles released", "released", released)
	}
}

// shutdownTransport is the non-blocking half of teardown: release PLC resources,
// stop the listener, cancel, close the sockets. This is what makes the workers
// return on their own, so a caller that cannot wait for them leaves nothing
// behind. Runs once per session, whichever path arrives first.
func (sess *Session) shutdownTransport(wasDisconnected bool) {
	sess.lifecycle.shutdownOnce.Do(func() {
		// Stop accepting inbound PLC connections before tearing the transport down,
		// so the accept loop cannot hand one to a Client that is going away.
		sess.stopPeerListener()
		// releasePLCResources collects the heartbeat along with the caller's handles
		// (see takeNotificationHandles), so it does not need releasing separately.
		sess.releasePLCResources(wasDisconnected)
		// Capture cancel under RLock then release before invoking — see
		// tearDownAndReset for the symmetric pattern. Holding RLock across the
		// cancel() blocks tearDownAndReset's ctxMu.Lock replacement.
		sess.lifecycle.ctxMu.RLock()
		cancel := sess.lifecycle.shutdown
		sess.lifecycle.ctxMu.RUnlock()
		if cancel != nil {
			cancel()
		}
		// Close the TCP connection to unblock listen(), which may be stuck in ReadFull.
		sess.tx.connMu.Lock()
		if sess.tx.connection != nil {
			_ = sess.tx.connection.Close()
		}
		sess.tx.connMu.Unlock()
		if c := sess.client.Load(); c != nil {
			c.markDropped() // same reason as in tearDownAndReset
			// Adopted inbound connections have their own readers; closing the sockets
			// is what lets those readers return.
			c.closePeerConns()
		}
	})
}

// closeReconnectGrace bounds how long Close waits for an in-flight reconnect
// attempt to notice it should stop. Generous relative to a dial: the point is a
// ceiling, not a deadline.
const closeReconnectGrace = 10 * time.Second

// Close releases PLC-side notifications and symbol handles, cancels the session
// context, closes the socket and waits for the workers. Idempotent: the teardown
// runs once and a repeat call only re-waits finished workers. Implements
// io.Closer.
func (sess *Session) Close() error {
	// Capture transport-disconnected state BEFORE the FSM transitions into
	// Closed. The cleanup branch below uses this to decide whether to attempt
	// network ops; once state is Closed, isDisconnected() returns false even
	// if the transport was already gone.
	wasDisconnected := sess.isDisconnected()
	// NOT gated on winning this transition: giveUpReconnecting may already have
	// moved the FSM to Closed, and returning early there left the socket, listener
	// and workers up. Only Close can wait for those workers, since
	// giveUpReconnecting runs inside the goroutine it waits for.
	sess.lifecycle.state.transitionToOnce(SessionStateClosed)
	sess.markClosed()
	sess.logger.Info("Close called, shutting down")
	sess.shutdownTransport(wasDisconnected)
	// Wait out any in-progress reconnect BEFORE the goroutine waitGroup: its retry
	// loop may Add after Close, and Wait first races that into "WaitGroup misuse".
	// closedCh tells it to stop, reconnectDone closes when it returns.
	sess.lifecycle.reconnectMu.Lock()
	ch := sess.lifecycle.reconnectDone
	sess.lifecycle.reconnectMu.Unlock()
	if ch != nil {
		// Bounded: a bare receive made Close's latency the reconnect loop's worst
		// case. Proceeding on the timeout is safe -- the waits below are what
		// actually establish that no goroutine of ours is running.
		select {
		case <-ch:
		case <-time.After(closeReconnectGrace):
			sess.logger.Warn("Close proceeded without waiting out the in-flight reconnect",
				"grace", closeReconnectGrace,
				"detail", "an attempt was mid-dial when Close ran; its own context is cancelled and it will exit")
		}
	}
	// The heartbeat watcher's exit was the one Close never observed, so it could
	// return mid-recovery. Waited after the cancel and socket close above, so
	// anything in flight aborts rather than holding this up.
	sess.heartbeatWG.Wait()
	sess.stateWG.Wait()
	sess.onlineChangeWG.Wait()
	sess.logger.Info("Waiting for workers to close")
	if c := sess.client.Load(); c != nil {
		// Repeated from shutdownTransport on purpose: a reconnect in flight when the
		// teardown ran may have swapped in a different *Client, and waiting on one
		// whose sockets are still open never returns.
		c.markDropped()
		c.closePeerConns()
		c.waitGroup.Wait()
	}
	sess.lifecycle.waitGroup.Wait()
	sess.logger.Info("Close DONE")
	return nil
}

// ErrDisconnected indicates the underlying TCP connection is not available —
// either Close() has been called or a reconnect has failed. Callers should use
// errors.Is(err, ErrDisconnected) to detect this case. After Close, or once
// reconnecting gave up, the error also matches ErrTransportClosed.
var ErrDisconnected = errors.New("connection is disconnected")

// errSessionClosed is returned by every call after Close, or after reconnecting
// gave up. It matches both ErrDisconnected and ErrTransportClosed.
var errSessionClosed error = sessionClosedError{}

type sessionClosedError struct{}

func (sessionClosedError) Error() string { return "ads: the session is closed" }

func (sessionClosedError) Is(target error) bool {
	return target == ErrDisconnected || target == ErrTransportClosed
}

// requireClient refuses a call on a closed session, or one made before Connect
// has succeeded: there is no client to send it on.
func (sess *Session) requireClient() error {
	if sess.isClosed() {
		return errSessionClosed
	}
	if sess.client.Load() == nil {
		return fmt.Errorf("%w: the session has not connected yet; call Connect first", ErrDisconnected)
	}
	return nil
}

// reconnectBackoff returns the delay for the given reconnect attempt number (1-indexed)
// based on the configured BackoffConfig tiers.
func (sess *Session) reconnectBackoff(attempt int) time.Duration {
	cfg := sess.lifecycle.backoffConfig
	switch {
	case attempt <= cfg.InitialAttempts:
		return cfg.InitialInterval
	case attempt <= cfg.InitialAttempts+cfg.MidAttempts:
		return cfg.MidInterval
	case attempt <= cfg.InitialAttempts+cfg.MidAttempts+cfg.SlowAttempts:
		return cfg.SlowInterval
	default:
		return cfg.MaxInterval
	}
}

// logAttempt reports a failed reconnect attempt at Error, every time. Reporting
// only the first left a long outage looking healthy once a consumer's rolling
// error window passed it, with nothing but "reconnect backoff" at Info still
// printing -- which never says what failed.
func (sess *Session) logAttempt(msg string, args ...any) {
	sess.logger.Error(msg, args...)
}

// reconnectSleep sleeps for the appropriate backoff duration based on the attempt
// number. Returns early if Close() is called.
func (sess *Session) reconnectSleep(ctx context.Context, attempt int) error {
	delay := sess.reconnectBackoff(attempt)
	sess.logger.Info("reconnect backoff", "attempt", attempt, "delay", delay)
	return sess.reconnectWait(ctx, delay, "backoff")
}

// reconnectWait waits d inside a reconnect. The caller giving up ends the
// session (see Reconnect's doc); Close ends only the wait.
func (sess *Session) reconnectWait(ctx context.Context, d time.Duration, during string) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return sess.giveUpReconnecting(fmt.Errorf("reconnect aborted during %s: %w", during, ctx.Err()))
	case <-sess.lifecycle.closedCh:
		return fmt.Errorf("%w during %s", errSessionClosed, during)
	}
}

// unservedCooldownDuration is the configured quiet period, or the default.
func (sess *Session) unservedCooldownDuration() time.Duration {
	if d := sess.lifecycle.unservedCooldown; d > 0 {
		return d
	}
	return defaultUnservedCooldown
}

// reconnectAttemptsForTest exposes the dial counter to tests in this package.
func (l *sessionLifecycle) reconnectAttemptsForTest() int64 {
	return l.reconnectAttempts.Load()
}

// isDeviceAnswer reports whether err carries an answer from the far side -- an ADS
// return code or a router rejection -- as opposed to silence, which says nothing.
// A rejection is the most direct evidence for an absent port (AMS ErrorCode 0x06).
// AMSError does not unwrap to ReturnCode, so both must be asked about separately.
func isDeviceAnswer(err error) bool {
	var rc ReturnCode
	var amsErr AMSError
	return errors.As(err, &rc) || errors.As(err, &amsErr)
}

// isUnservedError reports whether err means "the PLC accepted our connection and
// then said nothing", as opposed to a refused dial or a PLC-side verdict. A
// timeout with no ADS return code is the signature: the request went out and
// nothing came back.
func isUnservedError(err error) bool {
	if err == nil {
		return false
	}
	var rc ReturnCode
	if errors.As(err, &rc) {
		return false // the PLC answered, even if the answer was an error
	}
	// ErrTransportClosed means the link died under us, which is a drop rather
	// than a refusal to serve — only a plain deadline counts here.
	return errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, ErrTransportClosed)
}

// coolDownAfterUnserved holds the loop off with nothing open, so the router can
// settle. Returns an error only if the session is closed or the caller gave up
// while waiting.
func (sess *Session) coolDownAfterUnserved(ctx context.Context, attempts int, cause error) error {
	d := sess.unservedCooldownDuration()
	sess.logger.Error("PLC accepted the connection but answered nothing; backing off completely before trying again",
		"unservedAttempts", attempts, "cooldown", d, "error", cause,
		"hint", "a stale or duplicate route entry for this source NetID, or another client on this IP, can hold a TwinCAT router in this state")
	// Nothing open while we wait: the point is to stop competing for the
	// router's one-connection-per-IP slot.
	sess.tearDownAndReset()

	// Permit one route registration on the next attempt. Re-registering the
	// correct route is the measured recovery for a router that has stopped
	// answering — two TC3 devices mute, both restored by exactly this — so a
	// session that has concluded the PLC is silent should be allowed to try it.
	if !sess.route.shouldSkip() {
		sess.route.allowHealingRegistration()
	}

	return sess.reconnectWait(ctx, d, "unserved cooldown")
}

// giveUpReconnecting ends a reconnect for good: FSM to Closed, resources released,
// closedCh closed. Shared by attempt exhaustion and cancellation. Closing rather
// than parking in Reconnecting is the point -- a consumer's only liveness signal is
// IsClosed(), so "gave up but still alive" is unobservable.
func (sess *Session) giveUpReconnecting(cause error) error {
	sess.lifecycle.state.transitionToOnce(SessionStateClosed)
	// Idempotent via closedOnce, whichever of Close() and this ran first.
	sess.markClosed()
	// Full teardown: this path is reachable without the user ever calling Close, and
	// the socket and listener would leak for the life of the process. The blocking
	// half stays in Close -- this runs inside the Reconnect goroutine, so waiting on
	// reconnectDone here would deadlock.
	sess.shutdownTransport(true)
	return cause
}

// triggerReconnect prepares the connection state and launches the Reconnect
// goroutine. disconnected and reconnectDone are set BEFORE the launch, closing the
// window where a caller could see a "healthy" connection between the two.
func (sess *Session) triggerReconnect() {
	if sess.isClosed() {
		return
	}
	// CAS ensures only the first goroutine to detect disconnect fires the callback
	// and sets up reconnection. Subsequent callers (e.g. both listen() and transmitWorker()
	// detecting the same TCP failure) skip the callback to avoid double-firing.
	firstDetector := sess.tx.disconnected.CompareAndSwap(false, true)
	if firstDetector {
		if from, ok := sess.lifecycle.state.markDropped(); !ok {
			sess.logger.Warn("FSM invalid transition (ignoring)",
				"from", from, "to", SessionStateDisconnected)
		}
	}
	// Fire disconnect callback in goroutine (must not block).
	// Callback must not call Session methods — connection may be closing.
	if firstDetector && sess.onDisconnect != nil && !sess.isClosed() {
		go sess.onDisconnect()
	}

	// Connect owns the transport end to end and schedules its own redial from
	// tx.disconnected. Placement is load-bearing: above the CAS the drop is lost,
	// above the callback WithOnDisconnect never fires, and creating reconnectDone
	// here would hang Close's wait on it.
	if sess.lifecycle.connecting.Load() {
		return
	}

	sess.lifecycle.reconnectMu.Lock()
	if sess.lifecycle.reconnectDone == nil {
		sess.lifecycle.reconnectDone = make(chan struct{})
	}
	sess.lifecycle.reconnectMu.Unlock()

	if sess.lifecycle.autoReconnect {
		// Background, not the lifecycle context: the auto path must not treat a
		// session-context replacement as "the caller gave up", which now closes
		// the session. Cancellation of an auto-reconnect is Close's job.
		go func() { _ = sess.Reconnect(context.Background()) }()
	} else {
		// No auto-reconnect: close reconnectDone immediately so sendRequest
		// waiters unblock with ErrDisconnected instead of hanging forever.
		sess.lifecycle.reconnectMu.Lock()
		if sess.lifecycle.reconnectDone != nil {
			close(sess.lifecycle.reconnectDone)
			sess.lifecycle.reconnectDone = nil
		}
		sess.lifecycle.reconnectMu.Unlock()
	}
}

// unservedAttemptsBeforeCooldown is how many consecutive dial-succeeds-then-
// silence attempts are tolerated before the loop goes quiet. Small on purpose: a
// PLC that accepts and does not answer will not change its mind within a few
// hundred milliseconds, and every extra dial makes a router livelock worse.
const unservedAttemptsBeforeCooldown = 3

// defaultUnservedCooldown is long enough for the router to finish whatever it is
// doing with our IP, and short enough that a session recovers on its own. The
// field evidence is "it works again after you stop trying for a bit"; this is that
// pause, made deliberate.
const defaultUnservedCooldown = 30 * time.Second

// preReconnectReleaseAttempts caps how many attempts re-try the delete of handles
// held before the drop. Retrying matters, since the link is usually still down on
// the first, but attempts are unbounded by default and an unreleasable handle must
// not cost a round trip for ever. The orphan reaper is the backstop.
const preReconnectReleaseAttempts = 3

// Reconnect re-establishes the transport, reloads symbols and re-subscribes.
// Cancelling ctx CLOSES the session, as exhausting the attempt limit does -- not a
// pause: Reconnecting has no exit to Disconnected, so a session left there would
// never retry and IsClosed() could not see it.
func (sess *Session) Reconnect(ctx context.Context) error {
	// closeReconnectDone closes the reconnectDone channel if still open and
	// nils it. Mutex + nil-check is safe against concurrent callers — only
	// the first observer of a non-nil channel closes it.
	closeReconnectDone := func() {
		sess.lifecycle.reconnectMu.Lock()
		if sess.lifecycle.reconnectDone != nil {
			close(sess.lifecycle.reconnectDone)
			sess.lifecycle.reconnectDone = nil
		}
		sess.lifecycle.reconnectMu.Unlock()
	}

	if sess.isClosed() {
		// triggerReconnect may have created reconnectDone before Close ran.
		// Close it so Session.Close()'s reconnectDone wait unblocks instead
		// of hanging forever.
		closeReconnectDone()
		return errSessionClosed
	}
	// Single-flight on explicit ownership, not on the FSM state: see
	// sessionLifecycle.reconnectOwner for why the state cannot serve as the gate.
	if !sess.lifecycle.reconnectOwner.CompareAndSwap(false, true) {
		sess.logger.Info("reconnect already in progress, skipping")
		return nil
	}
	// One defer, in this order on purpose. A drop landing between "transport live"
	// and this release spawns a Reconnect that loses the CAS above, so the FSM
	// acknowledges it and nothing retries -- the session then sits Disconnected with
	// IsClosed() false for ever. Whoever releases ownership must adopt it, and
	// reconnectDone closes first or Close's wait hangs on an orphan trigger.
	defer func() {
		closeReconnectDone()
		sess.lifecycle.reconnectOwner.Store(false)
		if sess.lifecycle.autoReconnect && !sess.isClosed() && sess.tx.disconnected.Load() {
			sess.logger.Info("adopting a drop that arrived while the previous reconnect was finishing")
			go func() { _ = sess.Reconnect(context.Background()) }()
		}
	}()

	// transitionToOnce reports ok=false both for an illegal transition and for
	// "already in that state". Only the first is a refusal: we hold the ownership
	// flag, so an existing Reconnecting state has no live owner and is ours to
	// take over.
	if from, ok := sess.lifecycle.state.transitionToOnce(SessionStateReconnecting); !ok && from != SessionStateReconnecting {
		sess.logger.Info("reconnect not permitted from the current state, skipping", "state", from)
		// The deferred hand-off closes reconnectDone on this path too. Close()
		// waits on that channel with no timeout and no closedCh alternative, so
		// leaving an orphan open here is a hang whether or not we are closed.
		return nil
	} else if !ok {
		sess.logger.Warn("taking over a reconnect state left behind by an earlier attempt")
	}

	// Create a channel that waiters (sendRequest) can block on.
	// triggerReconnect() may have already created it — only create if nil.
	sess.lifecycle.reconnectMu.Lock()
	if sess.lifecycle.reconnectDone == nil {
		sess.lifecycle.reconnectDone = make(chan struct{})
	}
	sess.lifecycle.reconnectMu.Unlock()

	// A Connected -> drop inside flapWindow means the last cycle never stabilised,
	// so back off before dialing and throttle cross-cycle storms too. A drop on a
	// connection that never carried a frame is always a flap, however long it lasted.
	neverServed := false
	if c := sess.client.Load(); c != nil {
		neverServed = !c.wasEstablished()
	}

	sess.lifecycle.flapMu.Lock()
	lastConn := sess.lifecycle.lastConnectedAt
	sess.lifecycle.flapCount = nextFlapCount(sess.lifecycle.flapCount, lastConn, time.Now(), neverServed)
	flapCount := sess.lifecycle.flapCount
	sess.lifecycle.flapMu.Unlock()

	if flapCount > 0 {
		delay := sess.reconnectBackoff(flapCount)
		sess.logger.Error("connection flapping, applying cross-cycle cooldown before reconnect",
			"flapCount", flapCount, "delay", delay,
			"lastConnectedAgo", time.Since(lastConn),
			"lastDropServedNothing", neverServed,
			"detail", "each reconnect costs the PLC an accepted socket; backing off protects its socket table as much as ours")
		if err := sess.reconnectWait(ctx, delay, "flap cooldown"); err != nil {
			return err
		}
	}

	// Error, not Info: from here until "reconnect successful" nothing is read and
	// every notification sample in the gap is lost.
	sess.logger.Error("session disconnected, reconnecting; no data is read until it succeeds",
		"flapCount", flapCount)
	sess.tx.disconnected.Store(true)
	// State is already Reconnecting (transitionToOnce above).

	// Snapshot the handles before clearing: the PLC may still hold them. Load
	// bearing on a silent loss where it never saw a FIN -- those handles stream
	// alongside the new ones and uncleaned fill the router's table (Beckhoff #268).
	// The heartbeat rides along, which lets establishHeartbeat register a fresh one.
	savedHandles := sess.takeNotificationHandles(false)

	sess.tearDownAndReset()

	var lastErr error
	attempts := 0
	releaseTries := 0
	unserved := 0

	// retryAfter handles every post-dial failure the same way: record, tear down,
	// then back off -- or go quiet when the PLC has accepted and said nothing
	// repeatedly. One helper, because four copies is how the unserved case ended up
	// handled in one and missed in the rest.
	retryAfter := func(err error, stage string) error {
		lastErr = err
		// Capture the verdict before the teardown: whether the socket this attempt
		// used ever carried a frame is what separates "the PLC is refusing to serve
		// us" from "the link died mid-work", and only the first should go quiet.
		servedNothing := false
		if c := sess.client.Load(); c != nil {
			servedNothing = !c.wasEstablished()
		}
		sess.logAttempt("reconnect step failed, retrying",
			"stage", stage, "error", err, "attempt", attempts,
			"servedNothing", servedNothing)
		sess.resetForRetry()
		// isUnservedError alone misses the field shape: the PLC accepts the TCP and
		// RSTs it within ~40ms having served nothing -- the same "said nothing", with
		// a reset instead of silence. It stays narrow (excluding ErrTransportClosed,
		// so a mid-stream drop is not misread), so the verdict is added here.
		if isUnservedError(err) || servedNothing {
			unserved++
			if unserved >= unservedAttemptsBeforeCooldown {
				unserved = 0
				return sess.coolDownAfterUnserved(ctx, unservedAttemptsBeforeCooldown, err)
			}
		} else {
			unserved = 0
		}
		return sess.reconnectSleep(ctx, attempts)
	}

	for {
		if sess.isClosed() {
			return fmt.Errorf("%w during reconnect", errSessionClosed)
		}
		attempts++
		if err := ctx.Err(); err != nil {
			sess.logger.Info("reconnect abandoned: caller context done", "error", err, "attempts", attempts-1)
			return sess.giveUpReconnecting(fmt.Errorf("reconnect aborted: %w", err))
		}

		if sess.lifecycle.maxReconnectAttempts > 0 && attempts > sess.lifecycle.maxReconnectAttempts {
			sess.logger.Error("max reconnect attempts exhausted, closing session",
				"maxAttempts", sess.lifecycle.maxReconnectAttempts, "error", lastErr)
			// lastErr can be nil: a path that retries without recording an error
			// (waiting for a runtime that is not running) leaves it unset, and
			// wrapping nil with %w prints "%!w(<nil>)" — which is what this said
			// before.
			giveUp := fmt.Errorf("reconnect failed after %d attempts", sess.lifecycle.maxReconnectAttempts)
			if lastErr != nil {
				giveUp = fmt.Errorf("reconnect failed after %d attempts: %w", sess.lifecycle.maxReconnectAttempts, lastErr)
			}
			return sess.giveUpReconnecting(giveUp)
		}

		// Dial TCP, configure keepalive, clear disconnected flag, start goroutines.
		// dialAndStart re-checks closed.Load() before waitGroup.Add(2).
		sess.lifecycle.reconnectAttempts.Add(1)
		if err := sess.dialAndStart(); err != nil {
			lastErr = err
			sess.logAttempt("reconnect dial/start failed, retrying",
				"error", err, "ip", sess.ip, "port", sess.port, "attempt", attempts)
			if err := sess.reconnectSleep(ctx, attempts); err != nil {
				return err
			}
			continue
		}

		// Re-perform local-mode handshake if needed
		if sess.isLocal {
			if err := sess.localHandshake(); err != nil {
				if rerr := retryAfter(err, "local handshake"); rerr != nil {
					return rerr
				}
				continue
			}
		}

		// Smart route registration: probe first, register only if needed.
		if err := sess.ensureRoute(); err != nil {
			if rerr := retryAfter(err, "route"); rerr != nil {
				return rerr
			}
			continue
		}

		// Release here, not after the reload: first point where the transport is up
		// AND routed, which is all a Delete needs. Forget the snapshot only once
		// every handle is accounted for, or a release that did not land loses the
		// record of what the PLC still holds.
		if len(savedHandles) > 0 {
			releaseTries++
			deleted := sess.bestEffortDeleteNotifications(sess.currentLifecycleCtx(), savedHandles)
			sess.logger.Info("reconnect: cleaned up pre-reconnect notification handles",
				"requested", len(savedHandles), "deleted", deleted)
			switch {
			case deleted >= len(savedHandles):
				savedHandles = nil
			case releaseTries >= preReconnectReleaseAttempts:
				// Bounded on purpose: reconnect attempts are unbounded by default,
				// and a PLC that keeps refusing leaves the orphan reaper as the
				// backstop — it deletes these if they ever stream again.
				sess.logger.Warn("reconnect: giving up on releasing pre-reconnect notification handles",
					"unreleased", len(savedHandles)-deleted, "attempts", releaseTries)
				savedHandles = nil
			default:
				sess.logger.Warn("reconnect: keeping unreleased notification handles for the next attempt",
					"unreleased", len(savedHandles)-deleted, "attempt", releaseTries)
			}
		}

		// Handles from the old connection are never released, so none may reach
		// retireHandles: zero them before anything replaces the cache.
		sess.cache.lock.Lock()
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.lock.Unlock()
		// Re-load symbols based on discovery mode
		if err := sess.reloadSymbols(); err != nil {
			if rerr := retryAfter(err, "symbol reload"); rerr != nil {
				return rerr
			}
			continue
		}

		// Re-subscribe notifications using stored configs.
		if err := sess.resubscribeNotifications(); err != nil {
			if errors.Is(err, ErrRuntimeNotRunning) {
				// Transport fine, route served, runtime not running. Counting this as an
				// attempt spends the budget with no network involved and eventually
				// closes a session whose only problem is a PLC in CONFIG. Report,
				// sleep, retry without consuming an attempt.
				sess.logger.Info("reconnect: transport restored but the PLC runtime is not running; waiting for it",
					"error", err)
				// resetForRetry, exactly as retryAfter does: the loop dials a fresh
				// connection every iteration and only a teardown stops the previous
				// Client's workers. Skipping it redialed on top of a live Client —
				// caught by -race as a write/read conflict on tx.connection.
				sess.resetForRetry()
				if serr := sess.reconnectSleep(ctx, attempts); serr != nil {
					return serr
				}
				// Give the attempt back. `continue` alone returns to the attempts++ at
				// the loop head, so the budget burned anyway — which is the whole
				// defect: a PLC in CONFIG walked the session through every attempt and
				// closed it, just more slowly.
				attempts--
				continue
			}
			if rerr := retryAfter(err, "notification resubscribe"); rerr != nil {
				return rerr
			}
			continue
		}

		// No disconnected.Store(false) here: dialAndStart already cleared it, so this
		// only ever erased a drop landing in the tail. tx.disconnected is the sole
		// record of one -- the FSM has no Reconnecting->Disconnected edge -- and
		// erasing it left the session Connected on a dead socket.
		sess.lifecycle.strictReconnectFailures = 0 // reset on success
		// The counter's registration lived on the old connection.
		sess.forgetOnlineChangeWatch()
		// epoch bumps inside the transition helper when target == Connected;
		// enterConnected additionally advances the connected generation, which is
		// what tells the heartbeat watcher to drop the pre-drop silence count.
		sess.enterConnected()
		sess.lifecycle.flapMu.Lock()
		sess.lifecycle.lastConnectedAt = time.Now()
		sess.lifecycle.flapMu.Unlock()
		sess.logger.Info("reconnect successful", "attempts", attempts, "flapCount", flapCount)
		wctx, wcancel := context.WithTimeout(sess.currentLifecycleCtx(), sess.requestTimeout)
		sess.watchOnlineChanges(wctx)
		wcancel()

		// Fire reconnect callback in goroutine (must not block).
		// Callback must not call Session methods — connection may be closing.
		if sess.onReconnect != nil && !sess.isClosed() {
			go sess.onReconnect()
		}
		return nil
	}
}

// ensureRoute checks if the route exists (via probe) and registers if needed.
// On force mode or after repeated probe failures, skips the probe.
// Returns a non-nil error only if registration was attempted and failed critically
// (requiring a TCP reset / retry).
func (sess *Session) ensureRoute() error {
	if sess.route.shouldSkip() {
		return nil
	}
	if sess.isClosed() {
		return errSessionClosed
	}

	// Register on force or repeated probe failures, unless this session registered
	// recently -- re-registering fixes nothing and on some firmware leaves a
	// duplicate entry. Force bypasses the latch, or the option would mean "register
	// once, then stop" and fail the reboot case it exists for.
	probeFailures := sess.route.routeProbeFailures.Load()
	if sess.route.forceRouteRegistration || probeFailures >= 3 {
		if !sess.route.forceRouteRegistration && !sess.route.mayRegister() {
			sess.logger.Debug("route already registered by this session; not registering again",
				"probeFailures", probeFailures)
			_, err := sess.awaitRouteActive(sess.currentLifecycleCtx)
			return err
		}
		sess.logger.Info("registering route (forced/fallback)", "probeFailures", probeFailures)
		if err := sess.AddRoute(sess.currentLifecycleCtx(), sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
			return fmt.Errorf("route registration failed: %w", err)
		}
		sess.route.markRegistered()
		// Same activation lag as on connect. Failing here feeds the reconnect
		// loop's own retry rather than letting reloadSymbols be the first thing
		// to discover the route isn't live yet. currentLifecycleCtx, not a
		// captured ctx: awaitRouteActive's redial replaces lifecycle.ctx.
		if _, err := sess.awaitRouteActive(sess.currentLifecycleCtx); err != nil {
			return err
		}
		sess.route.routeProbeFailures.Store(0)
		return nil
	}

	// Probe: try a lightweight ADS command to see if route already exists
	_, probeErr := sess.probeRouteVersion(sess.currentLifecycleCtx())
	if probeErr == nil {
		sess.logger.Debug("route still valid, skipping re-registration")
		sess.route.routeProbeFailures.Store(0)
		return nil
	}

	if sess.isClosed() {
		return fmt.Errorf("%w during route probe", errSessionClosed)
	}

	// Probe failed → register with credentials, unless we already did recently.
	failuresAfter := sess.route.routeProbeFailures.Add(1)
	if !sess.route.mayRegister() {
		sess.logger.Debug("route probe failed but this session already registered the route; waiting for it to be served instead of registering again",
			"error", probeErr, "probeFailures", failuresAfter)
		_, err := sess.awaitRouteActive(sess.currentLifecycleCtx)
		return err
	}
	sess.logger.Info("route probe failed, registering route", "error", probeErr, "probeFailures", failuresAfter)
	if err := sess.AddRoute(sess.currentLifecycleCtx(), sess.route.name, sess.route.username, string(sess.route.password)); err != nil {
		return fmt.Errorf("route registration failed after probe: %w", err)
	}
	sess.route.markRegistered()
	_, err := sess.awaitRouteActive(sess.currentLifecycleCtx)
	return err
}

// filterValidPending returns only pending entries whose symbols still exist
// in the current symbol table. Logs a warning for dropped subscriptions.
func (sess *Session) filterValidPending(entries []pendingNotification) []pendingNotification {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()

	valid := make([]pendingNotification, 0, len(entries))
	for _, entry := range entries {
		name := entry.Config.SymbolName
		if _, exists := sess.cache.symbols[symbolKey(name)]; exists {
			valid = append(valid, entry)
		} else if _, onDemand := sess.cache.onDemandSymbols[symbolKey(name)]; onDemand {
			valid = append(valid, entry)
		} else {
			sess.logger.Warn("notification symbol gone after reconnect, dropping subscription",
				"symbol", name)
		}
	}
	return valid
}

// reloadSymbols re-establishes the symbol table after a reconnect, matching
// the discovery mode that was used before the connection dropped.
func (sess *Session) reloadSymbols() error {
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
		return sess.loadSymbols(sess.currentLifecycleCtx())

	case listLoaded || dtLoaded:
		// Partial discovery — re-download what was loaded
		if listLoaded {
			if err := sess.LoadSymbolList(sess.currentLifecycleCtx(), SlowDiscoveryConfig{}); err != nil {
				return fmt.Errorf("reload symbol list: %w", err)
			}
		}
		if dtLoaded {
			if err := sess.LoadDataTypes(sess.currentLifecycleCtx(), SlowDiscoveryConfig{}); err != nil {
				return fmt.Errorf("reload datatypes: %w", err)
			}
		}

	case hasOnDemand:
		// Re-resolve only previously loaded symbols; missing ones are skipped unless
		// WithStrictReconnect. Snapshot the requested set before wiping
		// cache.symbols and leave onDemandSymbols alone, or a partial success on one
		// retry drops the failed names from the next one's set.
		sess.cache.lock.Lock()
		oldSymbols := make(map[string]bool, len(sess.cache.onDemandSymbols))
		for k, v := range sess.cache.onDemandSymbols {
			oldSymbols[k] = v
		}
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.symbols = make(map[string]*symbol)
		sess.bumpEpoch()
		sess.cache.lock.Unlock()

		names := make([]string, 0, len(oldSymbols))
		for name := range oldSymbols {
			names = append(names, name)
		}
		sess.prefetchHandles(sess.currentLifecycleCtx(), names)
		for name := range oldSymbols {
			if _, err := sess.getSymbol(sess.currentLifecycleCtx(), name); err != nil {
				if sess.lifecycle.strictReconnect {
					sess.lifecycle.strictReconnectFailures++
					if sess.lifecycle.strictReconnectMaxAttempts == 0 || sess.lifecycle.strictReconnectFailures > sess.lifecycle.strictReconnectMaxAttempts {
						return fmt.Errorf("re-resolve symbol %q (strict mode, %d failures): %w", name, sess.lifecycle.strictReconnectFailures, err)
					}
					return fmt.Errorf("re-resolve symbol %q (strict mode, attempt %d/%d): %w", name, sess.lifecycle.strictReconnectFailures, sess.lifecycle.strictReconnectMaxAttempts, err)
				}
				sess.logger.Warn("on-demand symbol unavailable after reconnect, skipping",
					"symbol", name, "error", err)
			}
		}

	default:
		// No symbols were loaded — read symbol version for future use
		version, err := sess.client.Load().GetSymbolVersion(sess.currentLifecycleCtx())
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

// tearDownAndReset cancels the goroutines, closes the connection and resets
// ctx/channels/activeRequests so it can be re-dialed. Used by Connect's
// post-route teardown, Reconnect's pre-retry reset, and resetForRetry.
func (sess *Session) tearDownAndReset() {
	// Capture cancel under RLock then release before invoking. Calling the
	// cancel under RLock would deadlock against the subsequent ctxMu.Lock
	// at the ctx replacement below if shutdown ever became a function that
	// took the same lock.
	sess.lifecycle.ctxMu.RLock()
	cancel := sess.lifecycle.shutdown
	sess.lifecycle.ctxMu.RUnlock()
	cancel()
	sess.tx.connMu.Lock()
	// Read the local port before the Close, not after: LocalAddr on a closed
	// connection is not reliable, and this port is what every drop investigation
	// needed to line the event up against a packet capture.
	localPort := 0
	if sess.tx.connection != nil {
		if addr, ok := sess.tx.connection.LocalAddr().(*net.TCPAddr); ok {
			localPort = addr.Port
		}
		sess.tx.connection.Close()
	}
	sess.tx.connMu.Unlock()
	if localPort != 0 {
		// INFO, not Debug. With debug_level on, the consumer's log rotated every
		// ~9s in the field and destroyed the evidence window repeatedly; one line
		// per teardown at INFO survives that.
		sess.logger.Info("closed the TCP connection for a session reset", "localPort", localPort)
	}
	// Wait out the previous Client's workers; the cancel above plus the closed
	// socket make them exit. Adopted inbound connections close first: their readers
	// block on a socket nothing else touches, and leaving them open deadlocks this
	// wait.
	if c := sess.client.Load(); c != nil {
		// Release anything waiting on this transport with the reason, rather than
		// letting it sit out its full request timeout: readFrames returns on
		// ctx.Done() without calling callOnDrop, so nothing else closes `dropped`
		// on a session-initiated teardown.
		c.markDropped()
		c.closePeerConns()
		c.waitGroup.Wait()
	}
	// spawnMu across the Wait: trackGoroutineOn takes it to Add, so holding it here
	// makes "no new goroutines while we wait for the current ones" true. Without it
	// an orphan delete registering during a Connect-phase teardown can Add while
	// this Wait is in progress, which is documented WaitGroup misuse and panics.
	sess.lifecycle.spawnMu.Lock()
	sess.lifecycle.waitGroup.Wait()
	sess.lifecycle.spawnMu.Unlock()
	sess.lifecycle.ctxMu.Lock()
	// Re-derive lifecycle.ctx from the original NewSession parent so caller
	// cancellation continues to shut the session down after Reconnect. Prior
	// behaviour used context.Background() here, which detached the session
	// from its constructor parent after the first tearDownAndReset.
	parent := sess.lifecycle.parentCtx
	if parent == nil {
		// Defensive: test fixtures that build a Session literal directly
		// without going through NewSession may leave parentCtx nil. Fall
		// back to Background so tearDownAndReset stays panic-free; the
		// production constructor always sets parentCtx.
		parent = context.Background()
	}
	sess.lifecycle.ctx, sess.lifecycle.shutdown = context.WithCancel(parent) //nolint:gosec // cancel stored in lifecycle.shutdown, called from Close
	sess.lifecycle.ctxMu.Unlock()
	sess.tx.chanMu.Lock()
	sess.tx.sendChannel = make(chan []byte)
	sess.tx.systemResponse = make(chan []byte, 1)
	sess.tx.recvQueue = make(chan []byte, recvQueueSize)
	sess.tx.notifQueue = make(chan []byte, notifQueueSize)
	sess.tx.chanMu.Unlock()
	sess.tx.activeRequestLock.Lock()
	sess.tx.activeRequests = map[uint32]chan amsReply{}
	sess.tx.activeRequestLock.Unlock()
	// Capabilities live on the Client, and each reconnect allocates a fresh one,
	// so they are re-detected without resetting anything here.
}

// dialAndStart dials, configures keepalive, clears the disconnected flag and
// starts the workers, for both Connect's post-route redial and Reconnect's retry
// loop. Re-checks closed before waitGroup.Add to avoid the misuse race.
func (sess *Session) dialAndStart() error {
	newConn, err := sess.dialTCP()
	if err != nil {
		return err
	}
	sess.tx.connMu.Lock()
	sess.tx.connection = newConn
	sess.tx.connMu.Unlock()
	configureKeepAlive(newConn)
	if sess.isClosed() {
		// Session was Closed mid-dial. Don't Add to waitGroup.
		sess.tx.connMu.Lock()
		newConn.Close()
		sess.tx.connection = nil
		sess.tx.connMu.Unlock()
		return fmt.Errorf("%w during dial", errSessionClosed)
	}
	c := sess.publishWiredClient()
	// The local port at INFO, on every dial this path makes — the reconnect and
	// route-activation dials, which Connect's own "TCP socket established" line
	// does not cover. Correlating a drop against a packet capture needs the
	// ephemeral port of the connection that died, and by then it is gone.
	if port := c.localPort(); port != 0 {
		sess.logger.Info("dialed the PLC", "localPort", port, "ip", sess.ip, "port", sess.port)
	}
	// Clear disconnected AFTER the workers are up, so a user RPC that observes
	// disconnected=false is guaranteed to find transmitWorker actually running.
	sess.tx.disconnected.Store(false)
	return nil
}

// sourceAddr returns the source AMS address under tx.connMu, the field's lock.
// Every reader outside Connect's own critical sections must come through here;
// AddRoute is callable from any goroutine. Returns the whole address, not just the
// NetID, so one accessor covers the field.
func (sess *Session) sourceAddr() AMSAddress {
	sess.tx.connMu.Lock()
	defer sess.tx.connMu.Unlock()
	return sess.source
}

// publishWiredClient wires and starts the Client for the connection on sess.tx.
// ctx and cancel come from one RLock, or the Client gets a context from one
// generation and the cancel of the next. Publish before startWorkers: the workers
// read sess.client, and a drop in that window tears down the previous Client.
func (sess *Session) publishWiredClient() *Client {
	sess.lifecycle.ctxMu.RLock()
	clientCtx := sess.lifecycle.ctx
	clientCancel := sess.lifecycle.shutdown
	sess.lifecycle.ctxMu.RUnlock()

	c := &Client{
		ip:             sess.ip,
		port:           sess.port,
		target:         sess.target,
		source:         sess.sourceAddr(),
		requestTimeout: sess.requestTimeout,
		logger:         sess.logger,
		repeats:        &sess.repeats,
		tx:             sess.tx,
		dropped:        make(chan struct{}),
		ctx:            clientCtx,
		cancel:         clientCancel,
		// dialedAt in the literal, never as a later assignment: readFrames reads it
		// from the listen goroutine for the uptime on a drop.
		dialedAt: time.Now(),
	}
	// handleNotification gives the Client cache-aware dispatch for inbound
	// DeviceNotification packets; triggerReconnect routes transport-down into the
	// Session's reconnect FSM.
	c.SetNotificationHandler(sess.handleNotification)
	c.SetOnDrop(sess.triggerReconnect)
	// Publish before the workers exist, so a drop cannot reach a teardown that
	// would load a stale sess.client. See the ordering note above.
	sess.client.Store(c)
	c.startWorkers()
	return c
}

// peerFallbackProbes is how many requests the automatic fallback sends after
// starting the listener. Each carries the session's own request timeout, and the
// device has to dial in and answer one of them.
const peerFallbackProbes = 3

// peerRouteHosts remembers which devices answer only on a connection they open to
// us: learning it costs ~15s and is a property of the device, not the session.
// Keyed by host AND port, or test stubs sharing 127.0.0.1 inherit one verdict. A
// stale entry only pre-binds the listener; the normal probe still wins.
var peerRouteHosts sync.Map // "host:port" -> struct{}

func (sess *Session) peerRouteCacheKey() string {
	return net.JoinHostPort(sess.ip, strconv.Itoa(sess.port))
}

func rememberPeerRouteHost(key string) { peerRouteHosts.Store(key, struct{}{}) }

// forgetPeerRouteHost drops a remembered device. Call it through
// Session.forgetPeerRouteHostIfUnused rather than directly, so the entry is only
// dropped when the session proved the device does not need it.
func forgetPeerRouteHost(key string) { peerRouteHosts.Delete(key) }

// forgetPeerRouteHostIfUnused drops the remembered fact when a session reached
// Connected with no inbound connection. Safe unconditionally: a device that dialled
// us has peerConnsAdopted > 0 and keeps its entry. The first Connect that does not
// need it drops it, which beats any expiry.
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
func (sess *Session) tryPeerFallback(ctx context.Context) (rescued bool, why error) {
	if sess.peerFallbackDisabled {
		return false, fmt.Errorf("peer-route fallback disabled by WithoutAmsPeerFallback")
	}
	sess.peerMu.Lock()
	listening := sess.peerLn != nil
	sess.peerMu.Unlock()
	if !listening {
		if err := sess.startPeerListener(); err != nil {
			return false, err
		}
		sess.logger.Info("PLC answered nothing on our connection; listening for one it may open to us",
			"port", sess.peerListenPortOrDefault())
	}
	// Probe either way. Returning early when a listener existed was wrong twice: a
	// caller setting WithAmsPeerListen never got the probes, and pre-binding for a
	// device known to answer on its own connection made the fast path fail outright.

	for attempt := 1; attempt <= peerFallbackProbes; attempt++ {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if _, err := sess.client.Load().GetSymbolVersion(ctx); err == nil {
			sess.logger.Warn("PLC answers on a connection it opens to us, not on ours; using that connection",
				"attempts", attempt, "listenPort", sess.peerListenPortOrDefault(),
				"detail", "the device treats its route to this host as a peer route. "+
					"Its route table most likely holds more than one entry for this source NetID; "+
					"a client that cannot accept the inbound connection sees every request time out")
			rememberPeerRouteHost(sess.peerRouteCacheKey())
			return true, nil
		}
		select {
		case <-time.After(200 * time.Millisecond):
		case <-ctx.Done():
			return false, ctx.Err()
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

// startPeerListener accepts connections the PLC opens to us, handing each to the
// current Client so it survives reconnects. A mutex, not sync.Once: Once runs its
// body once whether it succeeded or not, so after a failed bind every later call
// returned nil with nothing listening.
func (sess *Session) startPeerListener() error {
	sess.peerMu.Lock()
	defer sess.peerMu.Unlock()
	if sess.peerLn != nil {
		return nil // already listening
	}
	if sess.peerStopped {
		return fmt.Errorf("session is shutting down; not binding the inbound AMS port")
	}
	select {
	case <-sess.lifecycle.closedCh:
		return fmt.Errorf("session is closed; not binding the inbound AMS port")
	default:
	}
	port := sess.peerListenPort
	if port == 0 {
		port = amsPeerListenPort
	}
	ln, err := net.Listen("tcp4", net.JoinHostPort("", strconv.Itoa(port)))
	if err != nil {
		// Deliberately retryable: the port may be free by the next attempt, and a
		// caller who retries Connect is entitled to a real answer either way.
		return fmt.Errorf("listening for the PLC's own connection on port %d: %w "+
			"(a local TwinCAT router or another ADS client may already own it)", port, err)
	}
	sess.peerLn = ln
	sess.logger.Info("listening for inbound PLC connections (peer-route support)", "port", port)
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
		// Counted before the hand-off, and never decremented: the question this
		// answers is "did this device ever dial us", and a Client that refuses the
		// connection because it is being torn down does not make the answer no.
		sess.peerConnsAdopted.Add(1)
		c.AcceptPeerConn(conn)
	}
}

// stopPeerListener closes the listener, latches the session against ever binding
// again, and waits for the accept loop to exit. For terminal teardown only.
func (sess *Session) stopPeerListener() {
	sess.peerMu.Lock()
	// Latch so a Connect descheduled just before its bind cannot bind after Close
	// returns. Set BEFORE releasePeerListener takes the lock: startPeerListener
	// holds peerMu across net.Listen, so a visible latch means the bind either
	// landed or is refused.
	sess.peerStopped = true
	sess.peerMu.Unlock()
	sess.releasePeerListener()
}

// releasePeerListener closes the listener and waits for the accept loop, WITHOUT
// latching peerStopped. That is what a failed Connect needs: latching would refuse
// every retry's bind, while not releasing leaked port 48898 and its accept loop per
// failed attempt.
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
func (sess *Session) localHandshake() error {
	resp, err := sess.client.Load().send([]byte{0, 16, 2, 0, 0, 0, 0, 0})
	if err != nil {
		return fmt.Errorf("local handshake send: %w", err)
	}
	buf := bytes.NewBuffer(resp)
	result := AMSAddress{}
	if err := binary.Read(buf, binary.LittleEndian, &result); err != nil {
		return fmt.Errorf("local handshake parse: %w", err)
	}
	sess.logger.Info("local mode handshake result", "result", result)
	sess.tx.connMu.Lock()
	sess.source = result
	sess.tx.connMu.Unlock()
	// The Client was published before the handshake could run, holding the
	// placeholder address; later requests must carry the one the router gave.
	if c := sess.client.Load(); c != nil {
		c.setSource(result)
	}
	return nil
}

// resubscribeNotifications restores the stored subscriptions after a reconnect,
// filtering out symbols that no longer exist. On error it rolls back partial
// PLC-side successes and restores the configs for the next attempt.
func (sess *Session) resubscribeNotifications() error {
	// One re-subscribe at a time, whichever path asked for it. See
	// notificationManager.resubscribeMu: the snapshot-then-clear at the top of this
	// function is what makes an overlap destructive.
	sess.notifications.resubscribeMu.Lock()
	defer sess.notifications.resubscribeMu.Unlock()
	return sess.resubscribeNotificationsLocked()
}

// skippedForThePLC reports a subscribe skip caused by the PLC or the link as a
// whole (router unanswered or full, transport failed), not by the symbol.
func skippedForThePLC(err error) bool {
	for _, cause := range []error{
		ErrRouterUnresponsive, ErrRouterMemoryLow, ErrNotificationTransportFailure,
		ErrTransportClosed, ErrDisconnected, ErrEstablishedDropped, ErrRouteNotServed,
	} {
		if errors.Is(err, cause) {
			return true
		}
	}
	return false
}

// resubscribeNotificationsLocked is resubscribeNotifications with resubscribeMu
// already held. Callers whose whole sequence must be atomic — snapshot the intent,
// try, restore on failure — hold the mutex across all of it and call this, rather
// than letting another path slip in between their snapshot and their restore.
func (sess *Session) resubscribeNotificationsLocked() error {
	sess.notifications.lock.Lock()
	savedPending := sess.notifications.pending
	savedChannel := sess.notifications.notificationChannel
	// Nothing to resubscribe, so nothing may be destroyed on the way out. Clearing
	// before this guard meant a no-op reporting success wiped the caller's declared
	// intent -- every symbol they never cancelled dropped from the set, with
	// "reconnect successful" logged over the top.
	if len(savedPending) == 0 || savedChannel == nil {
		sess.notifications.lock.Unlock()
		if len(savedPending) > 0 {
			// Not silent, and not a Warn: the caller cannot act on this, and the
			// intent is being KEPT. It matters only when reading back why a
			// resubscribe registered nothing.
			sess.logger.Debug("re-subscribe skipped: no channel is bound; keeping the declared subscriptions on file",
				"configs", len(savedPending))
		}
		return nil
	}
	// Clear via resetConfigs so the key-index mirror is wiped in lockstep — the
	// resubscribe below re-files every entry it commits, and a stale mirror would
	// leave the intent describing symbols this attempt has already replaced.
	sess.notifications.resetConfigs(nil)
	sess.notifications.lock.Unlock()
	validPending := sess.filterValidPending(savedPending)
	validConfigs := make([]NotificationConfig, len(validPending))
	for i, p := range validPending {
		validConfigs[i] = p.Config
	}
	if len(validConfigs) == 0 {
		// All symbols gone (e.g., PLC online change removed all subscribed vars).
		// Clear channel reference so a future AddSymbolNotification can use a new channel.
		sess.notifications.lock.Lock()
		sess.notifications.notificationChannel = nil
		// A healthy session now holds nothing, so the baseline has to say so.
		// Left where it was, the gap check would re-subscribe for ever against
		// symbols the PLC has told us it no longer has.
		sess.notifications.lowerRegisteredTo(0)
		sess.notifications.lock.Unlock()
		return nil
	}
	// What filterValidPending dropped is gone from the PLC, not missing because a
	// re-subscribe failed, so it comes off the baseline. Everything still on file --
	// including what this attempt re-queues -- stays counted, leaving a shortfall
	// visible as want > have.
	if dropped := len(savedPending) - len(validPending); dropped > 0 {
		sess.notifications.lock.Lock()
		sess.notifications.lowerRegisteredTo(len(validPending))
		sess.notifications.lock.Unlock()
		sess.logger.Info("re-subscribe: symbols are no longer on the PLC, lowering what a healthy session holds",
			"dropped", dropped, "remaining", len(validPending))
	}
	// Snapshot the handles first: on a partial success that then errors, the diff is
	// what rolls back the registrations this attempt created. Without it, repeated
	// retries accumulate orphaned notifications until the next disconnect.
	sess.notifications.lock.Lock()
	preHandles := make(map[uint32]struct{}, len(sess.notifications.activeNotifications))
	for h := range sess.notifications.activeNotifications {
		preHandles[h] = struct{}{}
	}
	sess.notifications.lock.Unlock()

	subResults, err := sess.AddSymbolNotifications(sess.currentLifecycleCtx(), validConfigs, savedChannel)

	// Skipped+Handle entries: the PLC accepted but we refused to commit, so the
	// handle is not in activeNotifications and leaks unless released here. Re-queue
	// the config for the next reconnect, dropping it after resubscribeMaxAttempts so
	// a persistently flapping symbol cannot churn for ever.
	var orphanHandles []uint32
	var retryEntries []pendingNotification
	var droppedConfigs []string
	for i, r := range subResults {
		if r.Skipped != nil && r.Handle != 0 {
			orphanHandles = append(orphanHandles, r.Handle)
		}
		// A PLC refusal is re-queued too: dropped, it stayed in "want" and no attempt
		// ever retried it. The attempt cap still ends a permanent refusal.
		if (r.Skipped != nil || r.Error != ReturnCodeNoErrors) && i < len(validPending) {
			entry := validPending[i]
			// A skip about the PLC or the link as a whole says nothing about this
			// symbol: it is retried without using up an attempt, or one outage
			// drops every subscription for good.
			if !skippedForThePLC(r.Skipped) {
				entry.resubscribeAttempts++
			}
			if entry.resubscribeAttempts >= resubscribeMaxAttempts {
				droppedConfigs = append(droppedConfigs, entry.Config.SymbolName)
				continue
			}
			retryEntries = append(retryEntries, entry)
		}
	}
	if len(orphanHandles) > 0 {
		deleted := sess.bestEffortDeleteNotifications(sess.currentLifecycleCtx(), orphanHandles)
		sess.logger.Warn("resubscribe: released PLC handles for Skipped+Handle entries",
			"orphan_handles", len(orphanHandles),
			"deleted", deleted)
	}
	if len(retryEntries) > 0 {
		sess.notifications.lock.Lock()
		for _, p := range retryEntries {
			sess.notifications.addPending(p)
		}
		sess.notifications.lock.Unlock()
		sess.logger.Info("resubscribe: queued Skipped configs for next reconnect retry",
			"retry_count", len(retryEntries))
	}
	if len(droppedConfigs) > 0 {
		// Abandoned for good, so they stop counting toward healthy -- otherwise
		// the gap they leave is permanent and recovery retries them for the life
		// of the session, which is the churn resubscribeMaxAttempts exists to stop.
		sess.notifications.lock.Lock()
		sess.notifications.lowerRegisteredTo(len(validPending) - len(droppedConfigs))
		sess.notifications.lock.Unlock()
		sess.logger.Error("resubscribe: dropping configs after max retries",
			"dropped", droppedConfigs,
			"max_attempts", resubscribeMaxAttempts)
	}

	if err != nil {
		// Identify handles created during THIS attempt and best-effort delete.
		sess.notifications.lock.Lock()
		var newHandles []uint32
		for h := range sess.notifications.activeNotifications {
			if _, existed := preHandles[h]; !existed {
				newHandles = append(newHandles, h)
				// Drop client-side bookkeeping for the rollback handles.
				delete(sess.notifications.activeNotifications, h)
			}
		}
		// Restore configs so they can be retried by the next reconnect attempt.
		// resetConfigs rebuilds the key-index mirror to match savedPending.
		sess.notifications.resetConfigs(savedPending)
		sess.notifications.notificationChannel = savedChannel
		sess.notifications.lock.Unlock()
		if len(newHandles) > 0 {
			deleted := sess.bestEffortDeleteNotifications(sess.currentLifecycleCtx(), newHandles)
			sess.logger.Warn("resubscribe rollback: deleted partial-success handles",
				"new_handles", len(newHandles),
				"deleted", deleted)
		}
		return err
	}

	// Report what came back: "reconnect successful" says the socket is up, not that
	// data is flowing, and a session that returned short otherwise reads as healthy
	// everywhere. This is the only place the shortfall is visible.
	sess.notifications.lock.Lock()
	restored := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	// Same message text the initial subscribe logs, with the counts as fields
	// rather than formatted into it: a bridge that dropped and came back reports
	// the event the same way whether it was a first connect or a recovery, and
	// the counts stay filterable instead of being baked into the string.
	if restored < len(validConfigs) {
		sess.logger.Error(fmt.Sprintf(
			"Registering notifications restored only %d/%d symbols; the missing ones deliver nothing until a later attempt restores them",
			restored, len(validConfigs)))
	} else {
		sess.logger.Info(fmt.Sprintf("Registering notifications succeeded for %d/%d symbols",
			restored, len(validConfigs)))
	}
	return nil
}

// resetForRetry tears down goroutines, closes the TCP connection, and resets
// channels/state so the next retry iteration starts clean.
func (sess *Session) resetForRetry() {
	sess.tx.disconnected.Store(true)
	sess.tearDownAndReset()
}

// configureKeepAlive enables aggressive TCP keepalive on a connection.
// With Idle=3s, Interval=2s, Count=5: connection declared dead after ~13s of no response.
func configureKeepAlive(c net.Conn) {
	if tc, ok := c.(*net.TCPConn); ok {
		tc.SetKeepAliveConfig(net.KeepAliveConfig{
			Enable:   true,
			Idle:     3 * time.Second,
			Interval: 2 * time.Second,
			Count:    5,
		})
	}
}

// zeroOldSymbolHandles invalidates each symbol in the map: Handle=0 forces
// re-resolution, defending against the PLC reusing a handle for a different
// symbol, and clearing the cached value drops pre-disconnect data. Nil-safe.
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

// retireHandles is zeroOldSymbolHandles for a cache replaced on a live
// connection: it returns the handles the symbols held, for
// releaseRetiredHandles. Every non-zero handle in the cache was taken on the
// current connection, since a reconnect and a runtime restart zero them all.
// Caller holds cache.lock.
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

// releaseRetiredHandles gives handles back to the PLC in the background, on c
// only: after a reconnect a number may belong to another variable or client.
// A handle a subscription was added with stays: releasing its last reference
// ends the subscription on every lab PLC. It stops at the first unanswered
// request; a handle left behind only holds a reference count on the PLC.
func (sess *Session) releaseRetiredHandles(c *Client, retired []retiredHandle) {
	if c == nil || len(retired) == 0 {
		return
	}
	sess.trackGoroutine(func() {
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
	})
}

// loadSymbols loads symbol table and datatypes from the PLC, and saves the symbol version.
func (sess *Session) loadSymbols(ctx context.Context) error {
	c := sess.client.Load()
	// Read and store symbol version
	version, err := c.GetSymbolVersion(ctx)
	if err != nil {
		sess.logger.Warn("failed to read symbol version, continuing with symbol load", "error", err)
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	res, err := c.GetSymbolUploadInfo(ctx)
	if err != nil {
		return fmt.Errorf("failed to get symbol upload info: %w", err)
	}
	datatypesResponse, err := c.DownloadDataTypes(ctx, res.DataTypeLength)
	if err != nil {
		return fmt.Errorf("failed to upload datatypes: %w", err)
	}
	datatypes, err := parseUploadSymbolInfoDataTypes(datatypesResponse, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse datatypes: %w", err)
	}
	symbolsResponse, err := c.DownloadSymbolList(ctx, res.SymbolLength)
	if err != nil {
		return fmt.Errorf("failed to upload symbols: %w", err)
	}
	symbols, err := parseUploadSymbolInfoSymbols(symbolsResponse, datatypes, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse symbols: %w", err)
	}
	sess.cache.lock.Lock()
	// Invalidate Handle on every old symbol before the swap, so a caller holding an
	// old pointer fails fast and re-resolves instead of using a handle the PLC may
	// have reassigned to a different symbol.
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(c, retired)
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	// Stamp the session's logger onto every symbol as the cache takes ownership,
	// so records produced later while parsing or serialising them reach the
	// caller's handler instead of stderr. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	sess.cache.symbols = symbols
	sess.bumpEpoch()
	sess.cache.lock.Unlock()
	return nil
}

// AddRoute registers a route on the remote PLC using this connection's settings.
// It uses callbackIP (from WithHostIP) if set, otherwise derives the callback
// address from the source AMS NetID (first 4 bytes = IP).
func (sess *Session) AddRoute(ctx context.Context, routeName, username, password string) error {
	// One snapshot on the caller's goroutine, for both the derived host IP and the
	// registration. AddRoute is callable from any goroutine while localHandshake
	// writes sess.source, and the goroutine below outlives this call -- a torn NetID
	// registers a route for an identity that exists nowhere.
	netID := sess.sourceAddr().NetID
	hostIP := sess.callbackIP
	if hostIP == "" {
		hostIP = fmt.Sprintf("%d.%d.%d.%d", netID[0], netID[1], netID[2], netID[3])
	}
	// AddRemoteRouteWithLogger uses a fixed 5s UDP read deadline internally
	// and has no context parameter. Wrap in goroutine + select so caller
	// cancellation unblocks AddRoute promptly even though the underlying
	// UDP socket keeps draining toward its own deadline in the background.
	done := make(chan error, 1)
	go func() {
		done <- addRemoteRouteFrom(sess.logger, sess.localBindIP, sess.ip, sess.effectiveRouterPort(), netID, routeName, hostIP, username, password)
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		return fmt.Errorf("AddRoute aborted: %w", ctx.Err())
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

// isRunningInContainer returns true if the process is running inside a
// Docker, Podman, or Kubernetes container. Uses filesystem markers rather
// than IP range heuristics (10.x is common in industrial OT networks).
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

// ErrRuntimeNotRunning is returned by symbol and subscription calls when the
// system service reports the runtime is not in RUN. A refusal, not a retry: in
// CONFIG the runtime port does not exist, so the call cannot succeed and attempting
// it only yields a misleading AMS "port not found". The session keeps polling.
var ErrRuntimeNotRunning = errors.New("ads: PLC runtime is not in RUN")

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
		return ADSStateInvalid, ErrTransportClosed
	}
	if quiet {
		c.beginHandshake()
		defer c.endHandshake()
	}
	state, err := c.ReadStateOnPort(ctx, PortSystemService)
	if err != nil {
		return ADSStateInvalid, err
	}
	sess.recordRuntimeState(state.ADSState)
	return state.ADSState, nil
}

func (sess *Session) recordRuntimeState(state ADSState) {
	previous := ADSState(sess.runtimeState.Swap(uint32(state)))
	sess.runtimeStateNs.Store(time.Now().UnixNano())
	if previous == state || previous == ADSStateInvalid {
		return
	}
	sess.logger.Info("PLC runtime state changed", "from", previous, "to", state)
	if previous == ADSStateRun || state == ADSStateRun {
		// A loss across this is explained, so the next recovery is never a ramp.
		sess.runtimeLeftRun.Store(true)
		// A system restart invalidates every handle and TC3 hands the numbers out
		// again, so an old one can read another variable; re-resolve by name.
		sess.cache.lock.Lock()
		zeroOldSymbolHandles(sess.cache.symbols)
		sess.cache.lock.Unlock()
		// The counter's registration went with the runtime; the next poll in RUN
		// subscribes again and compares the count.
		sess.forgetOnlineChangeWatch()
	}
	if state == ADSStateRun && sess.reloadOnRun.CompareAndSwap(true, false) &&
		sess.reloadInProgress.CompareAndSwap(false, true) {
		go sess.autoReloadOnStaleDetection(ReasonSymbolVersionInvalid)
	}
	// No nudge into the heartbeat watcher. One was written and removed: with
	// deferrals no longer counted as failures the interval never inflates while the
	// runtime is away, so no test could tell the nudge from its absence.
}

// runtimeStateTTL is how long a reading is trusted; beyond it the gates permit
// again. Without it a session that saw CONFIG and lost the system service refused
// everything for life. Failing open costs one attempt the PLC answers, failing
// closed costs the session.
const runtimeStateTTL = 30 * time.Second

// knownRuntimeState returns the last observed state and whether one was observed
// recently enough to act on.
func (sess *Session) knownRuntimeState() (ADSState, bool) {
	state := ADSState(sess.runtimeState.Load())
	if state == ADSStateInvalid {
		return state, false
	}
	// Wall clock, deliberately: a clock step here can only make a fresh reading look
	// stale, which permits — the safe direction. (Contrast the heartbeat detector,
	// where a step in either direction was harmful, so that one counts ticks.)
	if at := sess.runtimeStateNs.Load(); at != 0 && time.Since(time.Unix(0, at)) > runtimeStateTTL {
		return ADSStateInvalid, false
	}
	return state, true
}

// requireRunningRuntime refuses an operation that cannot work outside RUN. With
// no reading at all it permits rather than inventing a reason to fail. A
// whitelist of provably-not-serving states, not "anything but RUN": refusing on
// unfamiliar states would break a working device with no PLC error to explain it.
func runtimeDefinitelyNotServing(state ADSState) bool {
	switch state {
	case ADSStateConfig, ADSStateReconfig:
		// The measured cases. TC3.1.4024 in CONFIG reports 15 and answers every
		// request to a runtime port with AMS ErrorCode 6 (target port not found).
		return true
	default:
		// Everything else is permitted, including STOP and SHUTDOWN. STOP was only
		// ever observed as a ~4s way-point during CONFIG -> RUN; whether a device can
		// idle there while serving is unknown, and refusing on inference is a worse
		// failure than letting the PLC answer.
		return false
	}
}

func (sess *Session) requireRunningRuntime(what string) error {
	if state, known := sess.knownRuntimeState(); known && runtimeDefinitelyNotServing(state) {
		return fmt.Errorf("%s: %w (ADS state %d); the runtime port is not serving, so this cannot succeed until it returns to RUN",
			what, ErrRuntimeNotRunning, uint16(state))
	}
	return nil
}

// startRuntimeStateWatch polls the system service for the runtime state every
// stateWatchCycle. Polling is the only option: in CONFIG the runtime port that
// would carry a notification does not exist. Gives up after a run of failures, so
// a device without a system service port costs nothing and the gates permit.
func (sess *Session) startRuntimeStateWatch() {
	// Checked OUTSIDE stateOnce.Do: consuming the Once here would leave a session
	// that had the watch disabled unable to ever start one. With it off, Close's
	// wait is a no-op and the gates fall back to permitting.
	if sess.stateWatchDisabled {
		sess.logger.Debug("runtime state watch disabled by option")
		return
	}
	sess.stateOnce.Do(func() {
		started := sess.trackGoroutineOn(&sess.stateWG, func() {
			interval := sess.stateWatchCycle()
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			failures := 0
			const giveUpAfter = 5
			for {
				select {
				case <-sess.lifecycle.closedCh:
					return
				case <-ticker.C:
				}
				// Connected, not merely "not disconnected": dialAndStart clears the flag
				// before the route, reload and resubscribe steps run. Polling through
				// that fires requests at a router not yet serving us, and counts each
				// timeout as evidence the device has no system service.
				if sess.lifecycle.state.load() != SessionStateConnected {
					continue
				}
				c := sess.client.Load()
				if c == nil || (c.ctx != nil && c.ctx.Err() != nil) {
					continue
				}
				// requestTimeout, not the tick period: a device answering slower than
				// one interval would otherwise be declared unable to answer at all.
				pollTimeout := sess.requestTimeout
				if pollTimeout < interval {
					pollTimeout = interval
				}
				ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), pollTimeout)
				// Quietly: on a device with no system service every poll fails, and
				// readStateOn logs a transport fault at Error in steady state, which
				// is exactly the log-based health signal transportFaultLevel exists
				// to protect.
				_, err := sess.readRuntimeState(ctx, true)
				cancel()
				if err != nil {
					// Only an answer is evidence. A timeout is what a busy device or a
					// router mid-activation produces, so counting those towards "no
					// system service" retired the feature on healthy hardware.
					if !isDeviceAnswer(err) {
						sess.logger.Debug("runtime-state poll did not get an answer; not counting it against the device",
							"error", err)
						continue
					}
					failures++
					sess.logger.Debug("the system service refused the runtime-state read",
						"error", err, "attempt", failures)
					if failures >= giveUpAfter {
						// Clear the last reading on the way out, or it stands forever
						// with nothing left to refresh it and every gated call keeps
						// refusing. knownRuntimeState's TTL would eventually do this
						// too; doing it here makes the hand-off immediate.
						sess.runtimeState.Store(uint32(ADSStateInvalid))
						sess.logger.Info("this device does not answer on the system service port; runtime-state reporting is off for this session, and symbol calls will be attempted as before",
							"port", uint32(PortSystemService), "attempts", failures)
						return
					}
					continue
				}
				failures = 0
				if state, ok := sess.knownRuntimeState(); ok && state == ADSStateRun {
					wctx, wcancel := context.WithTimeout(sess.currentLifecycleCtx(), pollTimeout)
					sess.watchOnlineChanges(wctx)
					wcancel()
				}
			}
		})
		if !started {
			sess.logger.Debug("not starting the runtime-state watch: the session is closed")
		}
	})
}
