package ads

import (
	"context"
	"errors"
	"log/slog"
	"time"
)

// connSteps are the slow steps the conn table asks for; each runs on a worker
// and must return once ctx is done.
type connSteps interface {
	dial(ctx context.Context, gen uint64, first bool, redial bool) error
	route(ctx context.Context, heal bool, first bool, resume routeResume) error
	reload(ctx context.Context, first bool) error
	check(ctx context.Context, mode checkMode) error
	closeClient(first bool)
	servedNone() bool // the current connection carried no frame
}

// initConn puts the session's connection on the conn table.
func (sh *shell) initConn(opts connOpts, steps connSteps) {
	sh.conn = newConnMachine(opts)
	sh.connState = connDisconnected
	sh.connDef = connDef()
	sh.connTimers = map[timerKind]*time.Timer{}
	sh.connReplies = map[uint64]chan error{}
	sh.steps = steps
}

func (sh *shell) handleConn(msg shellMsg) {
	ev := *msg.conn
	if sh.conn == nil {
		if msg.connReply != nil {
			msg.connReply <- newError(CodeSessionNotConnected, "", nil)
		}
		return
	}
	if msg.connReply != nil {
		sh.connReplies[ev.ReqID] = msg.connReply
	}
	sh.stepConn(ev)
}

func (sh *shell) stepConn(ev connEvent) {
	was := sh.connState
	for _, a := range fsmStep(sh.connDef, sh.conn, &sh.connState, time.Now(), ev) {
		sh.runConn(a)
	}
	// Reads wait for a check until it ends or the table drops it: a reconnect
	// reloads everything anyway.
	left := was == connChecking && sh.connState != connChecking
	if (left || ev.Kind == connKindCounter && sh.connState != connChecking) && !sh.conn.counterOwed {
		sh.sess.endOnlineChangeCheck()
	}
	if (left || ev.Kind == connKindStale && sh.connState != connChecking) && !sh.conn.staleOwed {
		sh.sess.forgetStaleSnapshot()
		sh.sess.reloadInProgress.Store(false)
	}
}

func (sh *shell) runConn(a action) {
	sess := sh.sess
	switch a := a.(type) {
	case actSetTimer:
		kind := a.Kind
		sh.arm(sh.connTimers, a, func() { sh.connTimerFired(kind) })
	case actStopTimer:
		disarm(sh.connTimers, a.Kind)
	case actCancelWorker:
		sh.stopConnWorker()
	case actDial:
		sh.connDialed, sh.connFirst = true, a.First
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			return sh.stepResult(sh.steps.dial(ctx, a.Gen, a.First, a.Redial), false)
		})
	case actRoute:
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			return sh.stepResult(sh.steps.route(ctx, a.Heal, a.First, a.Resume), true)
		})
	case actReload:
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			ev := sh.stepResult(sh.steps.reload(ctx, a.First), true)
			// Waiting for RUN needs the runtime poll; without it a retry finds out.
			ev.NotRunning = errors.Is(ev.Err, ErrRuntimeNotRunning) && !sess.stateWatchDisabled
			return ev
		})
	case actCheck:
		sh.connWork(a.Gen, func(ctx context.Context) connEvent {
			ev := sh.stepResult(sh.steps.check(ctx, a.Mode), true)
			ev.NotRunning = errors.Is(ev.Err, errReloadParked)
			return ev
		})
	case actCheckApplied:
		sess.onlineChangeApplied(a.Counted)
		if a.Stale {
			sess.logger.Info("auto-reload complete")
			sess.tellReconnect()
		}
	case actCloseClient:
		if a.First {
			sess.lifecycle.toldDrop.Store(false) // a failed Connect reports no drop again
		}
		sh.closeConn(a.First)
	case actRuntimeCmd:
		sh.rtLater = append(sh.rtLater, a.Ev)
	case actSubsCmd:
		ev := a.Ev
		if ev.Kind == subsKindRestore {
			ev.Gen = sess.subsGen.Add(1) // subs numbers its connections itself
		}
		sh.later = append(sh.later, ev)
	case actPost:
		sh.connLater = append(sh.connLater, a.Ev)
	case actConnReply:
		ch := sh.connReplies[a.ReqID]
		if ch == nil {
			return
		}
		delete(sh.connReplies, a.ReqID)
		// After a teardown, so a failed Connect leaves nothing bound behind it.
		if td := sh.teardown; td != nil {
			sh.lateReplies.Add(1)
			go func() { defer sh.lateReplies.Done(); <-td; ch <- a.Err }()
			return
		}
		ch <- a.Err
	case actPublish:
		sess.lifecycle.state.set(a.State)
		sh.connPublished(a.State)
	case actLog:
		level := a.Level
		if a.Code == CodeSessionReconnectFailed {
			level = sess.reconnectLog.level(time.Now()) // Warn, then Error while it lasts
		}
		logCode(context.Background(), sess.logger, level, a.Code, a.Err, a.Msg, a.Attrs...)
	case actEmit:
		sh.connEmitted(a.Event)
		sess.emit(a.Event)
	case actLogUnexpected:
		sess.logger.Debug("state table: unexpected event", "reason", a.Reason)
	default:
		sess.logger.Debug("state table: unknown action", "action", a)
	}
}

// connEmitted fires the legacy callbacks, which predate the events.
func (sh *shell) connEmitted(ev Event) {
	sess := sh.sess
	switch ev.Kind {
	case EventReconnecting:
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSessionDisconnected, ev.Err, "session disconnected; no data is read until it is connected again", "autoReconnect", sh.conn.opts.autoReconnect)
		if !sess.lifecycle.toldDrop.Swap(false) {
			sess.tellDisconnect()
		}
	case EventReconnected:
		sess.tellReconnect()
	default:
	}
}

// stepResult turns a step's error into its event; the gen is set by connWork.
// served: the step ran on an open connection, whose silence counts.
func (sh *shell) stepResult(err error, served bool) connEvent {
	if err == nil {
		return connEvent{Kind: connKindStepOK}
	}
	ev := connEvent{Kind: connKindStepFail, Err: err, Unserved: isUnservedError(err) || (served && sh.steps.servedNone())}
	if r, ok := asRouteRedial(err); ok {
		ev.Redial, ev.Unserved = r, false // a redial is the route step's own business
	}
	return ev
}

// closeConn tears the connection down off the shell: the teardown waits for
// workers that may post to it. The next step waits for the teardown.
func (sh *shell) closeConn(first bool) {
	sess := sh.sess
	if sh.connState == connClosed {
		if gaveUp := sh.conn.gaveUp; gaveUp != nil {
			_ = sess.giveUpReconnecting(gaveUp) // before the callers hear of it
		}
		return // Close shuts the transport down itself
	}
	prev, done := sh.teardown, make(chan struct{})
	sh.teardown = done
	go func() {
		defer close(done)
		if prev != nil {
			<-prev
		}
		sh.steps.closeClient(first)
	}()
}

// connPublished keeps reconnectDone open while the session reconnects, and
// finishes a connection the table dialed itself.
func (sh *shell) connPublished(state SessionState) {
	sess := sh.sess
	l := sess.lifecycle
	l.reconnectMu.Lock()
	switch {
	case state == SessionStateReconnecting && l.reconnectDone == nil:
		l.reconnectDone = make(chan struct{})
	case state != SessionStateReconnecting && l.reconnectDone != nil:
		close(l.reconnectDone)
		l.reconnectDone = nil
	default:
	}
	l.reconnectMu.Unlock()
	if state != SessionStateConnected || !sh.connDialed {
		return
	}
	sh.connDialed = false
	l.strictReconnectFailures = 0
	sess.forgetOnlineChangeWatch()
	l.connectedGen.Add(1)
	if sh.connFirst {
		// Only a Connect that worked may overwrite what an earlier one learned.
		sess.forgetPeerRouteHostIfUnused()
	} else {
		sess.reconnectLog.reset()
		sess.logger.Info("reconnect successful", "attempts", sh.conn.tookAttempts, "flapCount", sh.conn.flap)
	}
	sess.startDiagnostics()
	sh.watchCounter()
	// A drop during Connect was left to its steps; one they did not meet is
	// reported now.
	if c := sess.client.Load(); c != nil && c.tx.disconnected.Load() {
		sh.connLater = append(sh.connLater, connEvent{Kind: connKindTransportError, Gen: sh.conn.gen, Err: ErrTransportClosed, Unserved: !c.wasEstablished()})
	}
}

// connTimerFired posts the event of a conn timer.
func (sh *shell) connTimerFired(kind timerKind) {
	ev := connEvent{}
	switch kind {
	case connTimerStep:
		ev.Kind = connKindStep
	case connTimerBackoff:
		ev.Kind = connKindBackoff
	case connTimerCooldown:
		ev.Kind = connKindCooldown
	default:
		return
	}
	sh.postAsync(shellMsg{conn: &ev})
}

// connWork runs fn as the conn worker for connection gen; one at a time.
func (sh *shell) connWork(gen uint64, fn func(ctx context.Context) connEvent) {
	sh.stopConnWorker()
	ctx, cancel := context.WithCancel(context.Background())
	sh.connCancel = cancel
	teardown := sh.teardown
	started := sh.sess.trackGoroutineOn(&sh.sess.wg, func() {
		defer cancel()
		if teardown != nil {
			<-teardown
		}
		ev := fn(ctx)
		ev.Gen = gen
		sh.postAsync(shellMsg{conn: &ev})
	})
	if !started {
		cancel() // the session is closing; the step budget ends the step
	}
}

func (sh *shell) stopConnWorker() {
	if sh.connCancel != nil {
		sh.connCancel()
		sh.connCancel = nil
	}
}
