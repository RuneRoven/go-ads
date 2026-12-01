package ads

import (
	"context"
	"fmt"
	"sync/atomic"
	"time"
)

// connStepBudget bounds one dial, route or reload; each request inside has its
// own timeout, so this only catches a step that hangs.
const connStepBudget = 10 * time.Minute

// connOpts reads the conn table's settings from the session options.
func (sess *Session) connOpts() connOpts {
	return connOpts{
		autoReconnect: sess.lifecycle.autoReconnect,
		maxAttempts:   sess.lifecycle.maxReconnectAttempts,
		backoff:       sess.lifecycle.backoffConfig,
		cooldown:      sess.unservedCooldownDuration(),
		step:          connStepBudget,
		restore:       restoreBudget,
		waitRun:       sess.stateWatchCycle(),
		closeBudget:   closeSubsGrace,
		activation:    sess.routeActivationTotal(),
	}
}

// sessSteps runs the conn table's steps on the session's transport.
type sessSteps struct {
	sess *Session
}

func (s *sessSteps) dial(ctx context.Context, gen uint64, first bool, redial bool) error {
	sess := s.sess
	if redial {
		return sess.redialForRoute(ctx, gen)
	}
	if first {
		return sess.connectDial(ctx, gen)
	}
	sess.lifecycle.reconnectAttempts.Add(1)
	sess.dialGen.Store(gen)
	if err := sess.dialAndStart(ctx); err != nil {
		return err
	}
	if sess.isLocal {
		if err := sess.localHandshake(ctx); err != nil {
			return err
		}
	}
	sess.startRuntimeStateWatch() //nolint:contextcheck // the shell goroutine outlives this call; it ends with the session
	return nil
}

func (s *sessSteps) route(ctx context.Context, heal bool, first bool, resume routeResume) error {
	sess := s.sess
	if first {
		return sess.connectRoute(ctx, resume)
	}
	if heal && !sess.route.shouldSkip() {
		sess.route.allowHealingRegistration()
	}
	return sess.ensureRoute(ctx, resume)
}

func (s *sessSteps) reload(ctx context.Context, first bool) error {
	sess := s.sess
	if first {
		sess.connectSettle(ctx) // Connect loads symbols on demand, not here
		return nil
	}
	// Handles from the old connection are never released, so none may reach
	// retireHandles: zero them before anything replaces the cache.
	sess.cache.lock.Lock()
	zeroOldSymbolHandles(sess.cache.symbols)
	sess.cache.lock.Unlock()
	return sess.reloadSymbols(ctx)
}

func (s *sessSteps) check(ctx context.Context, mode checkMode, snap *staleSnapshot) error {
	return s.sess.checkOnlineChange(ctx, mode, snap)
}

// closeClient tears the connection down and keeps what it held for release
// on the next one. After a failed Connect the inbound listener goes too.
func (s *sessSteps) closeClient(first bool) {
	sess := s.sess
	if first {
		// releasePeerListener, not stopPeerListener: that latches and would
		// refuse a retry's bind.
		defer sess.releasePeerListener()
	}
	if c := sess.client.Load(); c != nil {
		c.tx.disconnected.Store(true) // requests fail fast from here on
	}
	sess.stopRuntimeStateWatch()
	if c := sess.client.Load(); c != nil {
		// The local port before the Close: it lines a drop up with a capture.
		localPort := c.localPort()
		_ = c.Close() // releases blocked requests, adopted sockets and the workers
		if localPort != 0 {
			sess.logger.Debug("closed the TCP connection for a session reset", "localPort", localPort)
		}
	}
}

func (s *sessSteps) servedNone() bool {
	c := s.sess.client.Load()
	return c != nil && !c.wasEstablished()
}

// armDrop routes c's drop to the conn table, as connection dialGen.
func (sess *Session) armDrop(c *Client) {
	gen := sess.dialGen.Load()
	c.SetOnDrop(func() { sess.dropped(c, gen) })
}

// dropped hands a transport drop of connection gen to the conn table.
func (sess *Session) dropped(c *Client, gen uint64) {
	if sess.isClosed() {
		return
	}
	if c == sess.client.Load() && c.tx.disconnected.CompareAndSwap(false, true) {
		sess.stopRuntimeStateWatch()
		// During Connect the table ignores the drop; the caller still hears of it.
		if sess.lifecycle.state.load() == SessionStateConnecting && sess.onDisconnect != nil {
			sess.lifecycle.toldDrop.Store(true)
			sess.tellDisconnect()
		}
	}
	if sh := sess.sh.Load(); sh != nil {
		sh.postAsync(shellMsg{conn: &connEvent{Kind: connKindTransportError, Gen: gen, Err: transportClosed(), Unserved: !c.wasEstablished()}})
	}
}

// connCall posts a request to the conn table and waits for its answer. A done
// ctx stops the wait only; what the table does goes on.
func (sess *Session) connCall(ctx context.Context, kind int) error {
	sh := sess.startShell() //nolint:contextcheck // the shell goroutine outlives this call; it ends with the session
	if sh == nil {
		return errSessionClosed
	}
	id := sess.nextReq.Add(1)
	reply := make(chan error, 1)
	if !sh.send(shellMsg{conn: &connEvent{Kind: kind, ReqID: id}, connReply: reply}) {
		return errSessionClosed
	}
	select {
	case err := <-reply:
		return err
	case <-ctx.Done():
		// Waited, so the caller returns to the state the cancel left.
		sh.postWait(shellMsg{conn: &connEvent{Kind: connKindCancel, ReqID: id}})
		return newError(CodeRequestCancelled, "connCall", ctx.Err())
	case <-sh.done:
		// A reply waiting for a teardown may still come after the shell ended;
		// no new one starts once it has.
		sh.lateReplies.Wait()
		select {
		case err := <-reply:
			return err
		default:
			return errSessionClosed
		}
	}
}

// SessionState is the public state of a Session. SessionStateReloading is never
// reported; it stays for compatibility.
type SessionState uint32

const (
	SessionStateConstructed SessionState = iota
	SessionStateConnecting
	SessionStateConnected
	SessionStateReloading
	SessionStateDisconnected
	SessionStateReconnecting
	SessionStateClosed
)

func (s SessionState) String() string {
	switch s {
	case SessionStateConstructed:
		return "Constructed"
	case SessionStateConnecting:
		return "Connecting"
	case SessionStateConnected:
		return "Connected"
	case SessionStateReloading:
		return "Reloading"
	case SessionStateDisconnected:
		return "Disconnected"
	case SessionStateReconnecting:
		return "Reconnecting"
	case SessionStateClosed:
		return "Closed"
	default:
		return fmt.Sprintf("SessionState(%d)", uint32(s))
	}
}

// sessionFSM holds the public state, written by the conn table, and the epoch,
// bumped on each entry into Connected and each symbol-cache swap.
type sessionFSM struct {
	value atomic.Uint32
	epoch atomic.Uint64
}

func (s *sessionFSM) load() SessionState { return SessionState(s.value.Load()) }

// set moves the state to want. Closed is terminal, whoever set it.
func (s *sessionFSM) set(want SessionState) {
	for {
		from := s.load()
		if from == want || from == SessionStateClosed {
			return
		}
		if s.value.CompareAndSwap(uint32(from), uint32(want)) {
			if want == SessionStateConnected {
				s.epoch.Add(1)
			}
			return
		}
	}
}

// isClosed reports whether the session has reached the terminal Closed
// state.
func (sess *Session) isClosed() bool {
	return sess.lifecycle.state.load() == SessionStateClosed
}

// isDisconnected reports no live transport: a drop was detected (Disconnected) or a
// reconnect is in progress (Reconnecting).
func (sess *Session) isDisconnected() bool {
	s := sess.lifecycle.state.load()
	return s == SessionStateDisconnected || s == SessionStateReconnecting
}

// isReconnecting reports whether a reconnect attempt is in flight.
func (sess *Session) isReconnecting() bool {
	return sess.lifecycle.state.load() == SessionStateReconnecting
}

// epoch returns the session generation counter (bump rules: see sessionFSM); retry
// helpers and TOCTOU re-checks compare it to detect a change.
func (sess *Session) epoch() uint64 {
	return sess.lifecycle.state.epoch.Load()
}

// bumpEpoch advances the counter for cache.symbols swaps that skip a Connected re-entry
// (LoadSymbols, LoadSymbolList, RefreshSymbols, AutoReload).
func (sess *Session) bumpEpoch() {
	sess.lifecycle.state.epoch.Add(1)
}

// waitForReconnect blocks until an in-flight reconnect or close finishes. Retry helpers call
// it before the epoch check, or a fast transport-down error returns before epoch advances.
func (sess *Session) waitForReconnect() {
	sh := sess.sh.Load()
	if sess.isClosed() || sh == nil {
		return
	}
	var ch chan struct{}
	sh.postWait(shellMsg{do: func(sh *shell) { ch = sh.reconnectDone }})
	if ch == nil {
		return
	}
	select {
	case <-ch:
	case <-sess.lifecycle.closedCh:
	}
}
