package ads

import (
	"context"
	"log/slog"
	"net"
	"time"
)

// SessionOption configures optional parameters for NewSession.
type SessionOption func(*Session)

// WithLogger sets the logger for the Session and the underlying Client.
// Without it the Session logs nothing (see SetDefaultLogger).
func WithLogger(logger *slog.Logger) SessionOption {
	return func(s *Session) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithHostIP sets the IP address the PLC should use to reach this client.
// Required in Docker/VPN/NAT scenarios where the local TCP socket address
// differs from the externally routable IP. When set, AddRoute uses this IP
// as the callback address instead of deriving it from the AMS NetID.
func WithHostIP(ip string) SessionOption {
	return func(s *Session) {
		s.callbackIP = ip
	}
}

// WithLocalBindIP forces the outbound TCP source IP; unset lets the OS pick. Use it on hosts with
// IP aliases so each Session gets its own TwinCAT TCP slot (one per source IP, regardless of
// NetID). The alias must exist before Connect. An invalid IP is rejected with a Warn, leaving
// OS-default routing.
func WithLocalBindIP(ip string) SessionOption {
	return func(s *Session) {
		if ip == "" {
			s.localBindIP = nil
			return
		}
		parsed := net.ParseIP(ip)
		if parsed == nil {
			if s.logger != nil {
				logCode(context.Background(), s.logger, slog.LevelWarn, CodeConfigOptionRejected, nil, "WithLocalBindIP: invalid IP, ignoring (using OS-default routing)", "ip", ip)
			}
			return
		}
		s.localBindIP = parsed
	}
}

// WithLocalAMS sets the source AMSAddress in ADS headers; NetID defaults to the TCP source IP, Port
// to a random dynamic-range value (a logical id). HAZARD: TC3 keys routes by ADDRESS: two entries
// for one address stop its router for every client until cleared by hand. Use a NetID matching the
// address or WithSkipRouteRegistration, and never two NetIDs from one host.
func WithLocalAMS(local AMSAddress) SessionOption {
	return func(s *Session) {
		if local.NetID != [6]byte{} {
			s.source.NetID = local.NetID
		}
		if local.Port != 0 {
			s.source.Port = local.Port
		}
	}
}

// WithLocalMode targets the in-process TwinCAT runtime at 127.0.0.1, used
// when the application runs on the same machine as the PLC runtime. Sets
// the local-mode flag that Connect uses to short-circuit the route probe
// and force the loopback target NetID 127.0.0.1.1.1.
func WithLocalMode() SessionOption {
	return func(s *Session) {
		s.isLocal = true
	}
}

// WithRoute registers an AMS route during Connect over UDP 48899, after the source NetID is derived
// and before any ADS command. Connect and Reconnect probe first and register only if that fails;
// see WithForceRouteRegistration. Security: credentials go in cleartext, with no encrypted
// alternative; trusted networks only.
func WithRoute(routeName string, username string, password string) SessionOption {
	return func(s *Session) {
		s.route.name = routeName
		s.route.username = username
		s.route.password = secret(password)
	}
}

// WithSkipRouteRegistration disables route registration, for routes managed
// externally -- pre-registered on the PLC, or owned by a local AmsRouterDaemon.
// Equivalent to omitting WithRoute but explicit, so a caller can keep WithRoute for
// documentation and override here. Bypasses probe and AddRoute, so no UDP at all.
func WithSkipRouteRegistration() SessionOption {
	return func(s *Session) {
		s.route.skipRegistration = true
	}
}

// BackoffConfig controls reconnect timing behavior.
// Reconnection uses stepped intervals: fast retries first (for network blips),
// then progressively slower intervals to avoid overwhelming the PLC.
// Backoff resets on each successful reconnect.
type BackoffConfig struct {
	InitialInterval time.Duration // delay for first N attempts (default: 1s)
	InitialAttempts int           // how many attempts at initial interval (default: 3)
	MidInterval     time.Duration // delay for mid-tier attempts (default: 5s)
	MidAttempts     int           // how many attempts at mid interval (default: 3)
	SlowInterval    time.Duration // delay for slow-tier attempts (default: 15s)
	SlowAttempts    int           // how many attempts at slow interval (default: 4)
	MaxInterval     time.Duration // cap after all tiers exhausted (default: 30s)
}

// DefaultBackoffConfig returns the default reconnect backoff configuration. MaxInterval also caps
// the cross-cycle flap cooldown (see flapResetWindow), which governs a device that resets the
// connection on a timer; the 30s default protects the PLC's socket table at the cost of stream
// continuity, so lower it if samples matter more.
func DefaultBackoffConfig() BackoffConfig {
	return BackoffConfig{
		InitialInterval: 1 * time.Second,
		InitialAttempts: 3,
		MidInterval:     5 * time.Second,
		MidAttempts:     3,
		SlowInterval:    15 * time.Second,
		SlowAttempts:    4,
		MaxInterval:     30 * time.Second,
	}
}

// Validate reports configuration that would produce pathological reconnect behavior: non-positive
// intervals (zero-delay retry storms exhaust ephemeral ports), negative attempt counts (silently
// skip a tier), or a tier interval below the previous one (MaxInterval below SlowInterval
// defeats the ramp).
func (c BackoffConfig) Validate() error {
	if c.InitialInterval <= 0 {
		return invalidArg("BackoffConfig.InitialInterval must be > 0 (got %v); zero-delay retries exhaust ephemeral ports", c.InitialInterval)
	}
	if c.MidInterval <= 0 {
		return invalidArg("BackoffConfig.MidInterval must be > 0 (got %v)", c.MidInterval)
	}
	if c.SlowInterval <= 0 {
		return invalidArg("BackoffConfig.SlowInterval must be > 0 (got %v)", c.SlowInterval)
	}
	if c.MaxInterval <= 0 {
		return invalidArg("BackoffConfig.MaxInterval must be > 0 (got %v)", c.MaxInterval)
	}
	if c.InitialAttempts < 0 {
		return invalidArg("BackoffConfig.InitialAttempts must be >= 0 (got %d); negative silently skips the tier", c.InitialAttempts)
	}
	if c.MidAttempts < 0 {
		return invalidArg("BackoffConfig.MidAttempts must be >= 0 (got %d)", c.MidAttempts)
	}
	if c.SlowAttempts < 0 {
		return invalidArg("BackoffConfig.SlowAttempts must be >= 0 (got %d)", c.SlowAttempts)
	}
	if c.MidInterval < c.InitialInterval {
		return invalidArg("BackoffConfig.MidInterval (%v) < InitialInterval (%v); tiers must be monotonically non-decreasing", c.MidInterval, c.InitialInterval)
	}
	if c.SlowInterval < c.MidInterval {
		return invalidArg("BackoffConfig.SlowInterval (%v) < MidInterval (%v); tiers must be monotonically non-decreasing", c.SlowInterval, c.MidInterval)
	}
	if c.MaxInterval < c.SlowInterval {
		return invalidArg("BackoffConfig.MaxInterval (%v) < SlowInterval (%v); cap below slow tier defeats the ramp", c.MaxInterval, c.SlowInterval)
	}
	return nil
}

// WithBackoff sets the reconnect backoff configuration. Invalid configs are
// rejected at option-application time: a Warn is logged and the default is
// kept. Callers wanting hard validation can call cfg.Validate() before
// passing.
func WithBackoff(cfg BackoffConfig) SessionOption {
	return func(s *Session) {
		if err := cfg.Validate(); err != nil {
			if s.logger != nil {
				logCode(context.Background(), s.logger, slog.LevelWarn, CodeConfigOptionRejected, err, "WithBackoff: invalid config, keeping current value")
			}
			return
		}
		s.lifecycle.backoffConfig = cfg
	}
}

// WithMaxReconnectAttempts limits total TCP reconnection attempts before giving up.
// Default is 0 (infinite retries). When the limit is reached, the reconnect
// goroutine returns an error and the connection stays in disconnected state.
func WithMaxReconnectAttempts(n int) SessionOption {
	return func(s *Session) {
		s.lifecycle.maxReconnectAttempts = n
	}
}

// WithRequestTimeout overrides the per-request timeout for ADS commands; it is also the TCP dial
// timeout for Connect and reconnect, so one value covers both. Default: the requestTimeout passed
// to NewSession (5s if zero). Raise it for slow PLCs or networks. Values <= 0 are ignored.
func WithRequestTimeout(d time.Duration) SessionOption {
	return func(s *Session) {
		if d > 0 {
			s.requestTimeout = d
		}
	}
}

// TargetCheck selects what NewSession does when the device at the target IP
// reports a different NetID than the caller supplied. Set with WithTargetCheck.
type TargetCheck int

const (
	// TargetCheckWarn logs a warning and continues. Default: a mismatch is not proof of a mistake,
	// since behind a router the wanted NetID legitimately belongs to another device.
	TargetCheckWarn TargetCheck = iota + 1
	// TargetCheckError refuses to construct the session; right when talking straight to PLCs, where a
	// mismatch is a misconfiguration and failing at startup beats a session that answers nothing.
	TargetCheckError
	// TargetCheckOff skips the check and its one UDP round-trip; also the way to stay silent on a
	// host deliberately addressed through a router.
	TargetCheckOff
)

// WithTargetCheck sets what happens when the target NetID disagrees with the device's. Default
// TargetCheckWarn. Costs one UDP round-trip in Connect, only for a caller-supplied target (an
// incomplete one is resolved from the device). A device that does not answer identify is never a
// mismatch in any mode.
func WithTargetCheck(c TargetCheck) SessionOption {
	return func(s *Session) {
		if c != 0 {
			s.targetCheck = c
		}
	}
}

// WithRouteActivationTimeout caps how long Connect waits for a freshly registered route to be
// served: the router acks registration before the entry is live, and requests are dropped until
// then. Default 10s. Values <= 0 are ignored; a deadline on Connect's context also bounds the
// wait, so this is only needed to wait longer.
func WithRouteActivationTimeout(d time.Duration) SessionOption {
	return func(s *Session) {
		if d > 0 {
			s.route.activationTimeout = d
		}
	}
}

// WithAmsPeerListen makes the session listen for a connection the PLC opens back to us and use it
// for responses. For devices that treat a registered route as a peer router: they process our
// requests but answer over their own connection, so without it everything times out. port is
// normally 48898; off by default, and binding failures surface from Connect.
func WithAmsPeerListen(port int) SessionOption {
	return func(s *Session) {
		s.peerListenPort = port
	}
}

// WithoutAmsPeerFallback disables the automatic peer-listener fallback, which binds the AMS port
// when a Connect proves the PLC answers nothing at all (see WithAmsPeerListen), i.e. only for an
// otherwise dead session. Use it where a TwinCAT router owns the port or a client may not listen.
func WithoutAmsPeerFallback() SessionOption {
	return func(s *Session) {
		s.peerFallbackDisabled = true
	}
}

// WithForceRouteRegistration skips probing and registers on every Connect and Reconnect, for
// environments where routes are not persistent. Costs one UDP registration per attempt on a
// flapping link, and duplicate entries can make a router go mute. Without it a session registers
// once, plus one healing registration per cooldown.
func WithForceRouteRegistration() SessionOption {
	return func(s *Session) {
		s.route.forceRouteRegistration = true
	}
}

// WithStrictReconnect makes reconnection fail if a previously resolved on-demand symbol is gone
// (e.g. after an online change); by default it is skipped. maxAttempts: 0 fails on the first
// missing symbol, N > 0 retries up to N times, then errors and the connection closes.
func WithStrictReconnect(maxAttempts int) SessionOption {
	return func(s *Session) {
		s.lifecycle.strictReconnect = true
		s.lifecycle.strictReconnectMaxAttempts = maxAttempts
	}
}

// WithAutoReconnect controls whether a dropped TCP connection is redialed. Default true. When
// disabled, a drop leaves the session Disconnected, pending and later RPCs return ErrDisconnected,
// and the caller must call Reconnect() to re-establish it.
func WithAutoReconnect(enabled bool) SessionOption {
	return func(s *Session) {
		s.lifecycle.autoReconnect = enabled
	}
}

// WithOnDisconnect registers a callback invoked when a disconnect is detected.
// The callback runs in a separate goroutine and must not block.
func WithOnDisconnect(fn func()) SessionOption {
	return func(s *Session) {
		s.onDisconnect = fn
	}
}

// WithOnReconnect registers a callback invoked after a successful reconnect and
// after an automatic symbol reload. It runs in its own goroutine.
func WithOnReconnect(fn func()) SessionOption {
	return func(s *Session) {
		s.onReconnect = fn
	}
}

// WithOnEvent registers fn for the session's events (see EventKind). Calls run
// in order on one goroutine; while fn is slow, later events of a kind coalesce.
func WithOnEvent(fn func(Event)) SessionOption {
	return func(s *Session) {
		s.onEvent = fn
	}
}

// WithSymbolVersionStrategy selects the online-change handling strategy. Default
// SymbolVersionAutoReload. Values outside AutoReload/Close/Ignore are rejected with a Warn and fall
// back to AutoReload. It governs handleStaleDetection on stale-cache codes (0x711, 0x705, 0x710,
// 0x704, 0x703, 0x702).
func WithSymbolVersionStrategy(s SymbolVersionStrategy) SessionOption {
	return func(sess *Session) {
		switch s {
		case SymbolVersionAutoReload, SymbolVersionClose, SymbolVersionIgnore:
			sess.versionStrategy = s
		default:
			if sess.logger != nil {
				logCode(context.Background(), sess.logger, slog.LevelWarn, CodeConfigOptionRejected, nil, "invalid SymbolVersionStrategy, using AutoReload", "got", uint8(s))
			}
			sess.versionStrategy = SymbolVersionAutoReload
		}
	}
}

// WithMaxSymbolVersionReloadAttempts caps reload attempts under SymbolVersionAutoReload within a
// sliding window. Default 3; n<1 is rejected (Warn, default kept). Unlike
// WithMaxReconnectAttempts there is no infinite setting: runaway reloads would hammer the PLC
// under recurring online changes.
func WithMaxSymbolVersionReloadAttempts(n int) SessionOption {
	return func(sess *Session) {
		if n < 1 {
			if sess.logger != nil {
				logCode(context.Background(), sess.logger, slog.LevelWarn, CodeConfigOptionRejected, nil, "WithMaxSymbolVersionReloadAttempts: n<1 rejected, keeping current value", "n", n)
			}
			return
		}
		sess.maxReloadAttempts = n
	}
}

// WithSymbolVersionReloadWindow sets the sliding window for reload-attempt
// counting. Default: 60s. d<=0 is rejected (logged Warn, default kept).
func WithSymbolVersionReloadWindow(d time.Duration) SessionOption {
	return func(sess *Session) {
		if d <= 0 {
			if sess.logger != nil {
				logCode(context.Background(), sess.logger, slog.LevelWarn, CodeConfigOptionRejected, nil, "WithSymbolVersionReloadWindow: d<=0 rejected, keeping current value", "d", d)
			}
			return
		}
		sess.reloadWindow = d
	}
}

// WithOnSymbolVersionChanged registers a callback fired once per stale-cache detection and once
// per online change (ReasonOnlineChange); reason is one of the Update.Reason values. It runs in its
// own goroutine -- do NOT block. Under SymbolVersionIgnore it is the only signal for a removed
// symbol: its channel goes silent with no terminal Update; siblings get a one-shot Stale=true.
func WithOnSymbolVersionChanged(fn func(reason Reason)) SessionOption {
	return func(sess *Session) {
		sess.versionCallback = fn
	}
}

// WithNotificationHeartbeat tunes the cyclic notification that detects silently dead subscriptions
// (an on-change one may be silent legitimately, so only a cyclic beat's absence is conclusive).
// interval is the cycle time, missed how many beats may be lost before re-subscribing; defaults 2s
// and 5, missed < 2 is raised to 2. See WithNotificationSilenceTimeout, WithHeartbeatRecovery.
func WithNotificationHeartbeat(interval time.Duration, missed int) SessionOption {
	return func(s *Session) {
		if interval > 0 {
			// ADS cycle times are 32-bit 100ns ticks (max ~429s); a larger value would be rejected, leaving
			// no heartbeat at all, so clamp rather than fail.
			if interval > maxADSCycleTime {
				if s.logger != nil {
					logCode(context.Background(), s.logger, slog.LevelWarn, CodeConfigOptionClamped, nil, "heartbeat interval exceeds what ADS can express; clamping", "requested", interval, "using", maxADSCycleTime)
				}
				interval = maxADSCycleTime
			}
			s.heartbeatInterval = interval
		}
		if missed < 2 {
			missed = 2
		}
		s.heartbeatMissed = missed
		// Clearing the duration form makes the two options last-wins:
		// normalizeHeartbeatOptions only converts a duration that is still set.
		s.heartbeatSilence = 0
		s.heartbeatDisabled = false
	}
}

// WithNotificationSilenceTimeout sets how long subscriptions may be silent before the session
// calls them dead, in wall-clock time: the same decision as WithNotificationHeartbeat's missed
// argument. missed is derived at construction (rounded up, floored at 2); the later of the two
// options wins.
func WithNotificationSilenceTimeout(d time.Duration) SessionOption {
	return func(s *Session) {
		if d <= 0 {
			return
		}
		s.heartbeatSilence = d
		s.heartbeatDisabled = false
	}
}

// WithHeartbeatRecovery selects what happens when the heartbeat goes silent. Immediate (default)
// re-subscribes at once, a delete plus an add per handle. Confirm waits for a second silent window:
// double the detection time, half the needless churn. Observe never re-subscribes, only reports.
// An unrecognized value keeps the default.
func WithHeartbeatRecovery(mode HeartbeatRecovery) SessionOption {
	return func(s *Session) {
		switch mode {
		case HeartbeatRecoveryImmediate, HeartbeatRecoveryConfirm, HeartbeatRecoveryObserve:
			s.heartbeatRecovery = mode
		default:
			if s.logger != nil {
				logCode(context.Background(), s.logger, slog.LevelWarn, CodeConfigOptionRejected, nil, "WithHeartbeatRecovery: unrecognized mode, keeping the default", "mode", int(mode), "using", HeartbeatRecoveryImmediate.String())
			}
		}
	}
}

// WithRuntimeStateWatch sets how often the session polls the system service for the runtime
// state, which lets symbol and subscription calls refuse with "the runtime is not running" and a
// session starting in CONFIG come up and wait. Default 5s, independent of the heartbeat interval.
func WithRuntimeStateWatch(d time.Duration) SessionOption {
	return func(s *Session) {
		if d <= 0 {
			return
		}
		s.stateWatchInterval = d
		s.stateWatchDisabled = false
	}
}

// WithoutRuntimeStateWatch turns the runtime-state poll off, saving one small request per
// interval. The gates then permit, so a PLC in CONFIG fails obscurely and a session starting in
// CONFIG will not notice the return to RUN. Connect still does one synchronous read.
func WithoutRuntimeStateWatch() SessionOption {
	return func(s *Session) {
		s.stateWatchDisabled = true
	}
}

// WithoutNotificationHeartbeat disables the heartbeat of WithNotificationHeartbeat, saving one PLC
// notification handle and one small cyclic sample per interval. The cost: a runtime restart or
// CONFIG toggle leaves this session's subscriptions dead permanently, with no error; the consumer
// must notice the missing data and rebuild the session.
func WithoutNotificationHeartbeat() SessionOption {
	return func(s *Session) {
		s.heartbeatDisabled = true
	}
}

// WithTaskMonitor reads the PLC's real-time CPU load and its tasks' cycle and exceed counters
// every interval while connected; Warns at 90% of the CPU limit, or when a task overran or used
// over 80% of its cycle since the last reading. Off by default (interval <= 0); a few small reads
// per interval, no heartbeat needed. Intervals under 10 s become 10 s.
func WithTaskMonitor(interval time.Duration) SessionOption {
	return func(s *Session) {
		if interval <= 0 {
			s.taskMonitorInterval = 0
			return
		}
		s.taskMonitorInterval = max(interval, 10*time.Second)
	}
}

// withoutBatchHandleAcquisition resolves symbols one round-trip each instead of in
// SumReadWrite (0xF082) batches, for a device that accepts batches but misbehaves.
func withoutBatchHandleAcquisition() SessionOption {
	return func(s *Session) {
		s.batchHandlesDisabled = true
	}
}
