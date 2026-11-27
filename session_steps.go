package ads

import (
	"context"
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
		return sess.redialForRoute(gen)
	}
	if first {
		return sess.connectDial(ctx, gen)
	}
	// The subs table owes the handles; this only empties the dispatch map.
	sess.takeNotificationHandles(false)
	sess.lifecycle.reconnectAttempts.Add(1)
	sess.dialGen.Store(gen)
	if err := sess.dialAndStart(); err != nil {
		return err
	}
	if sess.isLocal {
		if err := sess.localHandshake(); err != nil {
			return err
		}
	}
	sess.startRuntimeStateWatch()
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
	if err := sess.ensureRoute(ctx, resume); err != nil {
		return err
	}
	s.releaseOwed(ctx)
	return nil
}

// releaseOwed deletes what the subs table owes before the reload, so a reload
// that keeps failing leaks nothing; the table settles the answers.
func (s *sessSteps) releaseOwed(ctx context.Context) {
	sess := s.sess
	sh := sess.sh.Load()
	if sh == nil {
		return
	}
	var owed []uint32
	sh.postWait(shellMsg{do: func(sh *shell) { owed = sh.subs.owedHandles() }})
	if len(owed) == 0 {
		return
	}
	sess.logger.Info("reconnect: releasing the lost connection's notification handles", "handles", len(owed))
	ev := subsEvent{Kind: subsKindReleased}
	ev.Codes, ev.Unreached = sess.deleteOnPLC(ctx, owed)
	sh.postWait(shellMsg{subs: &ev})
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

func (s *sessSteps) check(ctx context.Context, mode checkMode) error {
	return s.sess.checkOnlineChange(ctx, mode)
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
	sess.takeNotificationHandles(false) // the subs table owes the handles
	sess.tearDownAndReset()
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
		sh.postAsync(shellMsg{conn: &connEvent{Kind: connKindTransportError, Gen: gen, Err: ErrTransportClosed, Unserved: !c.wasEstablished()}})
	}
}

// connCall posts a request to the conn table and waits for its answer. A done
// ctx stops the wait only; what the table does goes on.
func (sess *Session) connCall(ctx context.Context, kind int) error {
	sh := sess.startShell()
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
		return ctx.Err()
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
