package ads

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"time"
)

// resolvedItem is what the add worker learned about a handle it bound: the
// symbol and the interval its samples are expected at.
type resolvedItem struct {
	sym      *symbol
	expected time.Duration
}

// subsOpts are the subs table's settings, read once from the session options.
func (sess *Session) subsOpts() subsOpts {
	return subsOpts{
		cycle:     sess.heartbeatCycle(),
		baseTicks: sess.heartbeatAllowedMisses(),
		mode:      sess.heartbeatRecoveryMode(),
		ceiling:   sumRecoveryBackoff,
		heartbeat: sess.heartbeatEnabled(),
	}
}

func (sh *shell) handleSubs(msg shellMsg) {
	ev := *msg.subs
	switch ev.Kind {
	case subsKindAdd:
		if !sh.bindChannel(msg.ch) {
			msg.reply <- actReply{ReqID: ev.ReqID, Err: newError(CodeNotifChannelMismatch, "", ErrNotificationChannelMismatch)}
			return
		}
	case subsKindItem:
		if ev.Item.Err == nil && msg.item.sym != nil {
			sh.resolved[ev.Item.Handle] = msg.item
		}
	case subsKindBeat:
		ev.Beat = sh.beatSnapshot()
		sh.keepBeat()
	case subsKindCancel:
		delete(sh.replies, ev.ReqID)
	default:
	}
	if msg.reply != nil {
		sh.replies[ev.ReqID] = msg.reply
	}
	if msg.settle != nil {
		sh.settled = append(sh.settled, msg.settle)
	}
	sh.stepSubs(ev)
	if ev.Kind == subsKindItem {
		delete(sh.resolved, ev.Item.Handle) // not bound: released or collided
	}
}

func (sh *shell) stepSubs(ev subsEvent) {
	if ev.Kind == subsKindRestore {
		sh.subs.opts = sh.sess.subsOpts() // re-read per connection
		sh.subs.streak.stableTicks = 2 * max(sh.subs.opts.baseTicks, 1)
	}
	// Per step: the ceiling grows with the failures, and is higher once this
	// connection learned it has no sum commands.
	sh.subs.opts.ceiling = sh.sess.recoveryBackoffCeiling(sh.subs.streak.failures)
	from := sh.subs.state()
	for _, a := range sh.subs.handle(time.Now(), ev) {
		sh.runSubs(a)
	}
	sh.afterSubs()
	if sh.conn != nil && from != sh.subs.state() {
		sh.connLater = append(sh.connLater, connEvent{Kind: connKindSubs, Subs: sh.subs.state()})
	}
}

// drainLater steps the events the tables raised for each other while their
// actions ran, runtime first, until none is left.
func (sh *shell) drainLater() {
	for {
		switch {
		case len(sh.rtLater) > 0:
			ev := sh.rtLater[0]
			sh.rtLater = sh.rtLater[1:]
			sh.stepRuntime(ev)
		case len(sh.later) > 0:
			ev := sh.later[0]
			sh.later = sh.later[1:]
			sh.stepSubs(ev)
		case len(sh.connLater) > 0:
			ev := sh.connLater[0]
			sh.connLater = sh.connLater[1:]
			sh.stepConn(ev)
		default:
			return
		}
	}
}

// afterSubs publishes what readers outside the shell need and wakes restores
// once subs has settled.
func (sh *shell) afterSubs() {
	sess := sh.sess
	sess.subsRequested.Store(int64(len(sh.subs.requested)))
	if len(sh.subs.requested) == 0 {
		sh.freeChannel()
	}
	if !sh.subsSettled() {
		return
	}
	for _, c := range sh.settled {
		close(c)
	}
	sh.settled = nil
	for _, r := range sh.retired {
		sess.releaseRetiredNow(r.c, r.handles)
	}
	sh.retired = nil
}

// subsSettled reports whether no subs pass is in flight.
func (sh *shell) subsSettled() bool {
	switch sh.subs.state() {
	case subsConverged, subsBackingOff, subsPaused, subsSuspended, subsClosed:
		return true
	default:
		return false
	}
}

// retire releases replaced symbol handles once no pass can still use them.
func (sh *shell) retire(c *Client, handles []retiredHandle) {
	sh.retired = append(sh.retired, retiredBatch{c: c, handles: handles})
	sh.afterSubs()
}

type retiredBatch struct {
	c       *Client
	handles []retiredHandle
}

// bindChannel binds ch as the caller's channel; false when another is bound.
func (sh *shell) bindChannel(ch chan *Update) bool {
	n := sh.sess.notifications
	n.lock.Lock()
	defer n.lock.Unlock()
	if n.notificationChannel != nil && n.notificationChannel != ch {
		return false
	}
	n.notificationChannel = ch
	return true
}

func (sh *shell) freeChannel() {
	n := sh.sess.notifications
	n.lock.Lock()
	n.notificationChannel = nil
	n.lock.Unlock()
}

func (sh *shell) runSubs(a action) {
	sess := sh.sess
	switch a := a.(type) {
	case actSetTimer:
		kind := subsKindBeat
		if a.Kind == subsTimerBackoff {
			kind = subsKindBackoff
		}
		sh.arm(sh.subsTimers, a, func() { sh.postAsync(shellMsg{subs: &subsEvent{Kind: kind}}) })
	case actStopTimer:
		disarm(sh.subsTimers, a.Kind)
	case actAddChunk:
		sh.startWorker(func(ctx context.Context) { sess.addChunk(ctx, sh, a) })
	case actAddBeat:
		sh.startWorker(func(ctx context.Context) { sess.addBeat(ctx, sh, a) })
	case actPollRuntime:
		sh.rtLater = append(sh.rtLater, rtEvent{Kind: rtKindPollNow})
	case actForgetBeat:
		// A beat that died took the online-change counter with it.
		if sess.notifications.heartbeatHandle.CompareAndSwap(a.Handle, 0) {
			sh.rewatch = true
		}
		sess.notifications.firstBeatHandle.CompareAndSwap(a.Handle, 0)
	case actDeleteHandles:
		sh.startWorker(func(ctx context.Context) { sess.deleteHandles(ctx, sh, a) })
	case actCancelWorker:
		sh.stopWorker()
	case actBind:
		sess.bindNotification(a, sh.resolved[a.Handle])
		delete(sh.resolved, a.Handle)
	case actUnbind:
		sess.notifications.lock.Lock()
		delete(sess.notifications.activeNotifications, a.Handle)
		sess.notifications.lock.Unlock()
	case actUnbindAll:
		sess.notifications.lock.Lock()
		clear(sess.notifications.activeNotifications)
		sess.notifications.lock.Unlock()
	case actReply:
		if c := sh.replies[a.ReqID]; c != nil {
			c <- a
			delete(sh.replies, a.ReqID)
		}
	case actLog:
		logCode(context.Background(), sess.logger, a.Level, a.Code, a.Err, a.Msg, a.Attrs...)
	case actEmit:
		sh.emitted(a.Event)
		sess.emit(a.Event)
	case actChannelFree:
		sh.freeChannel()
	case actVersionCallback:
		sess.tellVersion(a.Reason)
	case actLogUnexpected:
		sess.logger.Debug("state table: unexpected event", "reason", a.Reason)
	default:
		sess.logger.Debug("state table: unknown action", "action", a)
	}
}

// emitted re-registers a counter that died with the beat once a pass restored
// the subscriptions, and tells about a PLC that keeps losing them.
func (sh *shell) emitted(ev Event) {
	if ev.Kind == EventSubscriptionsRestored && sh.rewatch {
		sh.rewatch = false
		sh.rewatchCounter()
		return
	}
	if ev.Kind != EventSubscriptionsLost {
		return
	}
	sh.sess.warnIfFlapping(sh.subs.streak.failures)
}

// startWorker runs fn for the subs table; one at a time, cancelled on exit.
func (sh *shell) startWorker(fn func(ctx context.Context)) {
	parent := sh.sess.currentLifecycleCtx()
	if parent == nil {
		parent = context.Background() // a session that never had a connection
	}
	ctx, cancel := context.WithCancel(parent)
	sh.cancel = cancel
	if !sh.sess.trackGoroutineOn(&sh.sess.wg, func() { defer cancel(); fn(ctx) }) {
		cancel()
	}
}

func (sh *shell) stopWorker() {
	if sh.cancel != nil {
		sh.cancel()
		sh.cancel = nil
	}
}

// beatSnapshot is what one detector tick reads: the beats so far and the live
// cyclic handles that stopped delivering.
func (sh *shell) beatSnapshot() beatSnapshot {
	sess := sh.sess
	floor := time.Duration(sess.heartbeatAllowedMisses()) * sess.heartbeatCycle()
	if c := sess.client.Load(); c == nil || (c.ctx != nil && c.ctx.Err() != nil) {
		return beatSnapshot{Blind: true}
	}
	return beatSnapshot{
		Beats: sess.notifications.heartbeatBeats.Load(), FirstBeats: sess.notifications.firstBeatBeats.Load(),
		Stalled: sess.stalledHandles(floor),
	}
}

// beatKeeper notices a dead link from frames and beats; it needs the subs
// state to tell expected silence from a dead link.
type beatKeeper struct {
	frames    uint64
	beats     uint64
	frameless int // ticks that saw no frame
}

func (sh *shell) keepBeat() {
	sess, b := sh.sess, &sh.beat
	c := sess.client.Load()
	// Paused: silence is expected; its poll still notices a dead link. A pass
	// in flight: its request's own timeout does.
	if !sess.heartbeatEnabled() || len(sh.subs.requested) == 0 || c == nil || sh.subs.state() == subsPaused || sh.subs.pass.busy {
		b.frameless = 0
		return
	}
	// A silent beat may be the PLC, not the link: each silent window sends one
	// cheap read, whose answer is a frame. Windows with none mean a dead link.
	if b.frameSeen(c, sess.notifications.heartbeatBeats.Load()) {
		return
	}
	b.frameless++
	base, cycle := sess.heartbeatAllowedMisses(), sess.heartbeatCycle()
	switch {
	case b.frameless >= base*heartbeatFailuresBeforeReconnect:
		sh.linkDead()
	case b.frameless%base == 0:
		sess.trackGoroutineOn(&sess.wg, func() { probeLink(sess, c, cycle) })
	default:
	}
}

// frameSeen reports whether a frame or a beat arrived since the last call; a
// delivered beat proves the link as well as a frame does.
func (b *beatKeeper) frameSeen(c *Client, beats uint64) bool {
	frames := c.framesSeen()
	if frames == b.frames && beats == b.beats {
		return false
	}
	b.frames, b.beats, b.frameless = frames, beats, 0
	return true
}

// probeLink sends one read whose only purpose is an answer frame.
func probeLink(sess *Session, c *Client, timeout time.Duration) {
	ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), timeout)
	defer cancel()
	c.beginHandshake()
	_, _ = c.ReadState(ctx)
	c.endHandshake()
}

// linkDead hands a link with no frames to the reconnect path.
func (sh *shell) linkDead() {
	sh.beat.frameless = 0
	logCode(context.Background(), sh.sess.logger, slog.LevelError, CodeTCPLinkSilent, nil, "no frame has arrived on either socket; treating the transport as dead and reconnecting",
		"windows", heartbeatFailuresBeforeReconnect, "detail", "re-subscribing cannot fix a link that is gone, and retrying on it keeps TCP from noticing")
	sh.connLater = append(sh.connLater, connEvent{Kind: connKindTransportError, Gen: sh.conn.gen, Err: newError(CodeTCPLinkSilent, "", nil)})
}

// bindNotification makes a handle deliver to the caller's channel.
func (sess *Session) bindNotification(a actBind, item resolvedItem) {
	sess.cache.lock.Lock()
	sym := sess.cache.symbols[symbolKey(a.Cfg.SymbolName)]
	sess.cache.lock.Unlock()
	if sym == nil {
		sym = item.sym
	}
	if sym == nil {
		// Dispatch looks the name up again per sample, so a bare name suffices.
		sym = &symbol{FullName: a.Cfg.SymbolName}
	}
	n := sess.notifications
	n.lock.Lock()
	n.activeNotifications[a.Handle] = activeNotification{
		Sym:  sym,
		Ch:   n.notificationChannel,
		rate: n.rateFor(a.Cfg.SymbolName, item.expected, a.Cfg.MaxDelay),
	}
	n.lock.Unlock()
}

// addChunk is the worker of actAddChunk: it adds the chunk on the PLC and posts
// each item's outcome, then the chunk's end.
func (sess *Session) addChunk(ctx context.Context, sh *shell, a actAddChunk) {
	done := subsEvent{Kind: subsKindChunkDone, Gen: a.Gen, Chunk: a.Chunk}
	defer func() { sh.postWait(shellMsg{subs: &done}) }()
	post := func(key subKey, h uint32, err error, item resolvedItem) {
		ev := subsEvent{Kind: subsKindItem, Gen: a.Gen, Chunk: a.Chunk, Item: subsItem{Key: key, Handle: h, Err: err}}
		sh.postWait(shellMsg{subs: &ev, item: item})
	}
	done.Err = sess.addOnPLC(ctx, a.Configs, post)
}

// addBeat is the worker of actAddBeat: it registers the heartbeat and posts
// the handle, or why there is none.
func (sess *Session) addBeat(ctx context.Context, sh *shell, a actAddBeat) {
	// The PLC may push the beat before it answers: the window keeps that sample
	// from reading as an orphan, whose handle the reaper would delete.
	tok := sess.beginSubscribe()
	h, err := sess.registerBeat(ctx)
	switch {
	case h == 0:
	case a.First:
		sess.notifications.firstBeatHandle.Store(h)
	default:
		// Published before the result is posted: a beat sample must not read as
		// an unknown handle, which the orphan reaper deletes.
		sess.notifications.heartbeatHandle.Store(h)
	}
	sess.endSubscribe(ctx, tok, nil)
	sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindBeatDone, Gen: a.Gen, Handle: h, Err: err, First: a.First}})
}

// deleteHandles is the worker of actDeleteHandles: it reports the PLC's answer
// per handle and which handles no delete reached.
func (sess *Session) deleteHandles(ctx context.Context, sh *shell, a actDeleteHandles) {
	ev := subsEvent{Kind: subsKindDeleteDone, Gen: a.Gen}
	defer func() { sh.postWait(shellMsg{subs: &ev}) }()
	ev.Codes, ev.Unreached = sess.deleteOnPLC(ctx, a.Handles)
}

// deleteOnPLC deletes hs and returns the PLC's answer per handle, and the
// handles no delete reached.
func (sess *Session) deleteOnPLC(ctx context.Context, hs []uint32) (map[uint32]ReturnCode, []uint32) {
	answers := map[uint32]ReturnCode{}
	c := sess.client.Load()
	if c == nil {
		return answers, slices.Clone(hs)
	}
	codes, err := c.sumDeleteWithFallback(ctx, hs)
	for i, code := range codes {
		if i < len(hs) {
			answers[hs[i]] = code
		}
	}
	if err == nil || len(codes) >= len(hs) {
		return answers, nil
	}
	rest := hs[len(codes):]
	var rc ReturnCode
	if !errors.As(err, &rc) {
		return answers, slices.Clone(rest)
	}
	for _, h := range rest {
		answers[h] = rc
	}
	return answers, nil
}
