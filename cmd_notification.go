package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"log/slog"
	"math"
	"time"
)

// Single-symbol device-notification raw RPCs on *Client:
// AddDeviceNotification, DeleteDeviceNotification. Notification persistence
// and activeNotifications cleanup is the Session's wrapper concern (see
// Session.DeleteDeviceNotification below). The cache-aware
// handleNotification dispatcher also lives in this file because it shares
// Update / handle bookkeeping; it is wired into the Client via
// Client.SetNotificationHandler at Session.Connect and Session.dialAndStart
// (the two Client-allocation sites in session.go).

// durationToADSTicks converts a time.Duration to ADS 100ns tick units (uint32).
// Returns an error if d is negative or exceeds the ADS 32-bit limit (~429.5 s).
func durationToADSTicks(d time.Duration, name string) (uint32, error) {
	if d < 0 {
		return 0, invalidArg("%s must be non-negative, got %v", name, d)
	}
	ticks := d.Nanoseconds() / 100
	if ticks > math.MaxUint32 {
		return 0, invalidArg("%s exceeds ADS 32-bit 100ns limit (~429.5s), got %v", name, d)
	}
	return uint32(ticks), nil
}

// AddDeviceNotification registers a device notification with the PLC and
// returns the PLC-assigned handle. Raw RPC: no Session-side persistence.
// Callers wanting auto-resubscribe-on-reconnect use Session.AddSymbolNotification.
func (c *Client) AddDeviceNotification(
	ctx context.Context,
	group uint32,
	offset uint32,
	length uint32,
	transmissionMode TransMode,
	maxDelay time.Duration,
	cycleTime time.Duration,
) (handle uint32, err error) {
	request := new(bytes.Buffer)
	type addDeviceNotificationCommandPacket struct {
		Group            uint32
		Offset           uint32
		Length           uint32
		TransmissionMode uint32
		MaxDelay         uint32
		CycleTime        uint32
		Reserved         [16]byte
	}
	maxDelayTicks, err := durationToADSTicks(maxDelay, "maxDelay")
	if err != nil {
		return 0, err
	}
	cycleTimeTicks, err := durationToADSTicks(cycleTime, "cycleTime")
	if err != nil {
		return 0, err
	}
	content := addDeviceNotificationCommandPacket{
		group,
		offset,
		length,
		uint32(transmissionMode),
		maxDelayTicks,
		cycleTimeTicks,
		[16]byte{},
	}
	if err = binary.Write(request, binary.LittleEndian, content); err != nil {
		return 0, newError(CodeFrameEncodeFailed, "AddDeviceNotification", err)
	}
	type addDeviceNotificationResponse struct {
		Error  ReturnCode
		Handle uint32
	}
	resp, err := c.sendRequest(ctx, CommandIDAddDeviceNotification, request.Bytes())
	if err != nil {
		return
	}
	respBuffer := bytes.NewBuffer(resp)
	notificationResponse := addDeviceNotificationResponse{}
	if err = binary.Read(respBuffer, binary.LittleEndian, &notificationResponse); err != nil {
		// Error stays: a response that will not decode is broken framing, not a PLC
		// saying no. Retrying cannot fix it and someone has to look.
		logCode(ctx, c.logger, slog.LevelError, CodeNotifDecodeFailed, err, "failed to parse notification response")
		return 0, err
	}
	if notificationResponse.Error != 0 {
		// Warn, not Error: the PLC refusing an Add is the normal answer while the
		// runtime is in CONFIG, and the heartbeat watcher retries on a cadence — an
		// Error per attempt is what produced 28% of one integration log. The code is
		// returned to the caller either way, so nothing loses its signal.
		logCode(ctx, c.logger, slog.LevelWarn, CodeNotifAddRefused, notificationResponse.Error, "failed to add notification handler")
		return 0, newError(CodeNotifAddRefused, "AddDeviceNotification", notificationResponse.Error)
	}
	c.logger.Log(context.Background(), LevelTrace, "added notification handler", "handle", notificationResponse.Handle)
	return notificationResponse.Handle, nil
}

// DeleteDeviceNotification deletes a device notification by handle. Raw RPC:
// returns the wire-level success/error. Callers that maintain
// activeNotifications must clean up themselves (Session does this in its
// wrapper Session.DeleteDeviceNotification below).
func (c *Client) DeleteDeviceNotification(ctx context.Context, handle uint32) error {
	request := &bytes.Buffer{}
	type deleteNotificationCommandPacket struct {
		Handle uint32
	}
	content := deleteNotificationCommandPacket{handle}
	if err := binary.Write(request, binary.LittleEndian, content); err != nil {
		return newError(CodeFrameEncodeFailed, "DeleteDeviceNotification", err)
	}
	resp, err := c.sendRequest(ctx, CommandIDDeleteDeviceNotification, request.Bytes())
	if err != nil {
		logCode(ctx, c.logger, slog.LevelWarn, CodeNotifReleaseFailed, err, "error deleting handle", "handle", handle)
		return err
	}
	respBuffer := bytes.NewBuffer(resp)
	var adsError ReturnCode
	if err = binary.Read(respBuffer, binary.LittleEndian, &adsError); err != nil {
		return newError(CodeNotifDecodeFailed, "DeleteDeviceNotification", err)
	}
	if adsError > 0 {
		level := slog.LevelWarn
		if isBestEffortDeleteSuccess(adsError) {
			level = slog.LevelDebug // already gone PLC-side; the caller decides what it means
		}
		logCode(ctx, c.logger, level, CodeNotifReleaseFailed, adsError, "error deleting handle", "handle", handle)
		if adsError == ReturnCodeDeviceClientUnknown {
			return newError(CodeNotifClientUnknown, "DeleteDeviceNotification", adsError)
		}
		return newError(CodeNotifReleaseFailed, "DeleteDeviceNotification", adsError)
	}
	// Debug, not Info: at this layer there is no symbol name to report, and
	// teardown of an N-symbol subscription would print N unhelpful lines. The
	// Session wrappers log the named line and the summary.
	c.logger.Debug("deleted notification handle", "handle", handle)
	return nil
}

// sumDeleteDeviceNotification deletes handles the session no longer maps, for
// cleanup outside the subs table; it keeps no bookkeeping of its own.
func (sess *Session) sumDeleteDeviceNotification(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	c := sess.client.Load()
	if c == nil {
		return nil, newError(CodeSessionNotConnected, "", nil)
	}
	return c.SumDeleteDeviceNotification(ctx, handles)
}

const (
	windowsTick    int64 = 10000000
	secToUnixEpoch int64 = 11644473600
)

// NotificationStream is the outer header of an ADS DeviceNotification
// payload: Length is the total payload length in bytes, Stamps is the
// number of StampHeader records that follow.
type NotificationStream struct {
	Length uint32
	Stamps uint32
}

// StampHeader prefixes the samples that share a single PLC sample
// timestamp. Timestamp is in Windows FILETIME ticks (100 ns since 1601-01-01
// UTC). Samples is the count of NotificationSample records that follow.
type StampHeader struct {
	Timestamp uint64
	Samples   uint32
}

// NotificationSample is the per-handle prefix inside a stamp record:
// Handle identifies the subscription that produced the value; Size is the
// byte length of the value bytes that follow.
type NotificationSample struct {
	Handle uint32
	Size   uint32
}

// DeviceNotification (ADS cmd 8) packet decoder lives on *Client — see
// Client.deviceNotification. Session.handleNotification below is the
// cache-aware handler installed via Client.SetNotificationHandler from
// Session.Connect.

func (sess *Session) handleNotification(ctx context.Context, handle uint32, timestamp uint64, content []byte) {
	sess.dispatchSample(ctx, handle, timestamp, content, true)
}

// dispatchSample is the body of handleNotification. buffer controls whether an
// unknown handle may be parked in earlySamples: true on the live path, false
// when replayEarlySamples is re-dispatching a buffered sample, so a handle
// whose subscribe never committed cannot bounce between buffer and replay.
func (sess *Session) dispatchSample(ctx context.Context, handle uint32, timestamp uint64, content []byte, buffer bool) {
	// The heartbeat is ours, not the caller's: consume it before the
	// unknown-handle path can mistake it for a leaked subscription.
	if sess.consumeHeartbeat(handle, content) || sess.consumeOnlineChange(handle, timestamp, content) {
		return
	}
	// notifications.lock: handle lookup + symbol pointer/channel snapshot.
	sess.notifications.lock.Lock()
	entry, ok := sess.notifications.activeNotifications[handle]
	if !ok {
		sess.notifications.lock.Unlock()
		// Stale notifications are expected during:
		// - Close(): handles deleted from activeNotifications while listen() still drains
		// - Reconnect: Session.Reconnect clears activeNotifications before new subscriptions
		// - first-sample race — the PLC fires the first notification before our
		//   activeNotifications insert completes. The PLC-side handle exists the
		//   moment Add returns, so this window is unavoidable; it is wide enough
		//   to matter whenever a subscribe is still in flight.
		// The buffer case precedes reconnecting: the resubscribe after a reconnect
		// runs in that state, and its first samples race their handles' commit too.
		switch {
		case sess.isClosed():
			sess.logger.Debug("received notification for deleted handle (expected during close)", "handle", handle)
		case buffer && sess.subscribeRaceActive():
			// Our own subscribe is mid-flight, so this handle is almost
			// certainly one we are about to commit. Park the sample instead of
			// dropping it: a static symbol (constant string/bool) emits exactly
			// one sample, at subscribe time, and dropping it means the consumer
			// never sees that tag at all.
			sess.bufferEarlySample(ctx, handle, timestamp, content)
		case sess.isReconnecting():
			sess.logger.Debug("received notification for deleted handle (expected during reconnect)", "handle", handle)
		default:
			// Genuine orphan: registered on the PLC, not in our map -- usually a
			// prior process with the same source NetID+port. Delete it, or the
			// router accumulates entries until it crashes (Beckhoff #268). One Warn
			// per interval with a count, the rest Debug: the PLC pushes one per
			// cycle per handle, interleaved with healthy samples after a reconnect.
			if ok, held := sess.gate.every("orphanSample", orphanReportInterval, time.Now()); ok {
				logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifOrphanHandle, nil, "received notification for unknown handle", "handle", handle, "sinceLastReport", held+1, "detail", "a previous session's subscriptions are still registered on the PLC; deleting them")
			} else {
				sess.logger.Debug("received notification for unknown handle", "handle", handle)
			}
			sess.tryOrphanDelete(handle)
		}
		return
	}
	if entry.order == nil {
		entry.order = &handleOrder{}
		sess.notifications.activeNotifications[handle] = entry
	}
	order := entry.order
	rate := entry.rate
	notification := entry.Ch
	fullName := entry.Sym.FullName
	sess.notifications.lock.Unlock()

	// Replays run on the subscribing goroutine, live samples on the handle's
	// shard: check, parse and send under one lock or the two sends can swap.
	order.mu.Lock()
	defer order.mu.Unlock()
	// Live samples arrive in order per handle; only a replayed early sample can be
	// older than one already delivered, and then the consumer has the newer one.
	if !buffer && timestamp < order.lastStamp {
		sess.logger.Debug("dropped a replayed sample older than one already delivered", "handle", handle)
		return
	}
	if buffer || timestamp > order.lastStamp {
		order.lastStamp = timestamp // live samples follow the PLC clock, even back
	}
	if rate != nil {
		rate.samples.Add(1)
		rate.lastArrival.Store(int64(monoNow()))
	}

	var notificationTime time.Time
	if timestamp == 0 {
		notificationTime = time.Now()
	} else {
		timeStamp := int64(timestamp)/windowsTick - secToUnixEpoch
		notificationTime = time.Unix(timeStamp, int64(timestamp)%windowsTick*100)
	}
	// cache.lock for parse() — symbol fields live in cache.symbols and parse
	// mutates Value/Valid. Lock ordering: cache after notifications release
	// (never both held).
	// Re-resolve via cache.symbols[FullName]: the symbol fetched from
	// activeNotifications may be stranded post-reload (loadSymbols swapped
	// the cache between subscribe and now), in which case parse with the
	// FRESH cache.datatypes against the OLD symbol's DataType key may
	// mismatch. If the symbol is gone from the live cache, log + skip.
	sess.cache.lock.Lock()
	live := sess.cache.symbols[symbolKey(fullName)]
	if live == nil {
		sess.cache.lock.Unlock()
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolCacheStranded, nil, "notification target symbol no longer in cache; skipping parse", "handle", handle, "symbol", fullName)
		return
	}
	// R-CACHE-009 supplementary detection: 0-byte terminal sample =
	// symbol gone post-online-change. TwinCAT drops the old handle
	// silently after the symbol is deleted and emits one final 0-byte
	// sample on the now-dead handle. Intercept BEFORE the parse path so
	// the configured strategy fires (Ignore: log + callback; Close:
	// terminate; AutoReload: re-discover) and no spurious Update is
	// delivered for the dead handle.
	if len(content) == 0 && live.Length > 0 {
		dataType := live.DataType
		length := live.Length
		sess.cache.lock.Unlock()
		sess.logger.Debug("notification terminal 0-byte sample (symbol removed post-online-change)",
			"handle", handle, "symbol", fullName, "dataType", dataType, "expectedLength", length)
		sess.handleStaleDetection(ReturnCodeDeviceSymbolNoFound)
		return
	}
	value, err := live.parse(content, 0, sess.cache.datatypes)
	if err != nil {
		sess.cache.lock.Unlock()
		// During an online-change check a sample can still be sized for the type the
		// change replaced; its subscription is about to be renewed.
		level := slog.LevelError
		if sess.onlineChangeChecking() {
			level = slog.LevelDebug
		}
		logCode(ctx, sess.logger, level, CodeValueUnparsable, err, "error during parse of notification", "handle", handle, "symbol", fullName, "dataType", live.DataType)
		return
	}
	sess.cache.lock.Unlock()

	sess.logger.Log(context.Background(), LevelTrace, "update received", "update", value)
	updateStruct := &Update{
		Variable:  fullName,
		Value:     value,
		TimeStamp: notificationTime,
	}
	// One-shot Stale flag (R-NOT-017): consume on first delivered sample.
	if reason, ok := sess.consumeStaleFlag(handle); ok {
		updateStruct.Stale = staleInfo(reason)
	} else if sess.onlineChangeChecking() {
		updateStruct.Stale = staleInfo(ReasonOnlineChange)
	}
	sess.deliverNotification(ctx, notification, updateStruct, handle, fullName)
}

// deliverNotification performs a non-blocking send on the caller-owned channel.
// Guards against the caller closing the channel: a select with default does NOT
// prevent panics on send-to-closed-channel — Go runtime always panics in that case.
// Recovers and logs an Error instead of crashing the listen goroutine.
//
// Caller must NOT close the update channel while subscriptions exist on this
// connection; see AddSymbolNotification(s) godoc for the ownership rule.
func (sess *Session) deliverNotification(ctx context.Context, ch chan<- *Update, update *Update, handle uint32, fullName string) {
	defer func() {
		if r := recover(); r != nil {
			logCode(ctx, sess.logger, slog.LevelError, CodeNotifChannelClosed, nil, "notification send panicked — caller closed the update channel?", "handle", handle, "symbol", fullName, "panic", r)
		}
	}()
	// Non-blocking send: deliver notification instantly or drop if channel full.
	// Caller controls backpressure by sizing the channel buffer appropriately
	// (e.g. make(chan *Update, 1024) for burst absorption).
	// This prevents goroutine accumulation and never blocks the receive pipeline.
	select {
	case <-ctx.Done():
	case ch <- update:
		sess.logger.Debug("Successfully delivered notification", "handle", handle)
	default:
		if ok, held := sess.gate.every("consumerDrop", orphanReportInterval, time.Now()); ok {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifConsumerSlow, nil, "notifications dropped (channel full, receiver too slow)",
				"handle", handle, "symbol", fullName, "sinceLastReport", held+1)
		}
	}
}

// Subscribe race window: the PLC-side notification handle exists from the
// moment AddDeviceNotification returns, but our activeNotifications insert
// happens afterwards — and on TC2, which answers 0x0701 to the sum command,
// AddSymbolNotifications degrades to one Add per symbol, so the last symbol
// of a 40-entry batch commits hundreds of milliseconds after the first
// symbol started streaming. Samples arriving in that window must be neither
// dropped nor mistaken for leaked handles.
const (
	// subscribeRaceWindow extends the guard past the last commit, covering
	// the gap between the insert and the in-flight counter reaching zero.
	subscribeRaceWindow = 100 * time.Millisecond
	// earlySampleMaxHandles bounds the buffer. Reaching it means far more
	// unknown handles are in flight than any real subscribe produces.
	earlySampleMaxHandles = 4096
	// subscribeRaceMaxOpen caps how long an in-flight subscribe may keep the
	// reaper suppressed, so a wedged one cannot disable it indefinitely.
	subscribeRaceMaxOpen = 30 * time.Second
	// earlySampleMaxBytes bounds the buffer in memory as well as in entries.
	// Generous for its purpose — one sample per symbol being subscribed — while
	// keeping a flood of large unknown-handle samples from growing without limit.
	earlySampleMaxBytes = 8 << 20
)

// subscribeRaceActive reports whether an unknown handle is presumed one of ours
// mid-registration rather than leaked. The in-flight counter is authoritative but
// not unconditional -- a wedged subscribe would otherwise disable the orphan reaper
// for the session's life -- so the window expires once a subscribe has made no
// progress for subscribeRaceMaxOpen. Age alone is not wedged: a TwinCAT 2 batch
// registers one symbol at a time and can take minutes under load.
func (sess *Session) subscribeRaceActive() bool {
	mgr := sess.notifications
	now := monoNanos()
	// Judged on the MOST RECENTLY opened subscribe still in flight: its handles are
	// what the PLC may be streaming now, so the window stays open even if an older
	// sibling wedged -- and a wedged one alone cannot hold it open, since nothing
	// younger vouches for it. A single timestamp answers neither question; only
	// per-subscribe starts do.
	if newest, open := mgr.newestOpenSubscribe(); open {
		return now-newest < subscribeRaceMaxOpen.Nanoseconds()
	}
	// Nothing in flight: the short tail covers the gap between the last commit
	// and the PLC's first sample for it.
	last := mgr.lastSubscribeNs.Load()
	return last != 0 && now-last < subscribeRaceWindow.Nanoseconds()
}

// subscribeInProgress reports whether a subscribe is in flight and has made
// progress within subscribeRaceMaxOpen, so a wedged one cannot block recovery.
func (sess *Session) subscribeInProgress() bool {
	newest, open := sess.notifications.newestOpenSubscribe()
	return open && monoNanos()-newest < subscribeRaceMaxOpen.Nanoseconds()
}

// newestOpenSubscribe returns the start time of the most recently opened
// subscribe that has not closed yet. open is false when none are in flight.
func (m *notificationManager) newestOpenSubscribe() (int64, bool) {
	m.openMu.Lock()
	defer m.openMu.Unlock()
	if len(m.openSubscribes) == 0 {
		return 0, false
	}
	newest := int64(math.MinInt64)
	for _, start := range m.openSubscribes {
		newest = max(newest, start)
	}
	return newest, true
}

// subscribeProgress records that an open subscribe just completed an Add, which
// keeps a slow but working subscribe from being judged wedged.
func (sess *Session) subscribeProgress(tok subscribeToken) {
	mgr := sess.notifications
	mgr.openMu.Lock()
	defer mgr.openMu.Unlock()
	if _, open := mgr.openSubscribes[tok]; open {
		mgr.openSubscribes[tok] = monoNanos()
	}
}

// beginSubscribe marks a subscribe in flight and returns the token that closes it;
// every call pairs with endSubscribe, which is why callers defer it at once. The
// token tracks each subscribe individually: one shared counter and timestamp were
// not atomic across goroutines, and the resulting "in flight but no clock" state
// suppressed the orphan reaper permanently.
func (sess *Session) beginSubscribe() subscribeToken {
	mgr := sess.notifications
	now := monoNanos()

	mgr.openMu.Lock()
	mgr.nextSubscribeToken++
	tok := subscribeToken(mgr.nextSubscribeToken)
	if mgr.openSubscribes == nil {
		mgr.openSubscribes = make(map[subscribeToken]int64)
	}
	mgr.openSubscribes[tok] = now
	mgr.openMu.Unlock()

	mgr.lastSubscribeNs.Store(now)
	return tok
}

// endSubscribe replays samples buffered for committed handles, then discards what
// remains once nothing is in flight -- a leftover belongs to a handle that never
// committed, and if it really is leaked PLC-side its next sample takes the orphan
// path. MUST run after notifications.lock is released, since the replay takes
// cache.lock; deferring it before the unlock defer gives that ordering for free.
func (sess *Session) endSubscribe(ctx context.Context, tok subscribeToken, committed []uint32) {
	mgr := sess.notifications
	mgr.lastSubscribeNs.Store(monoNanos())
	sess.replayEarlySamples(ctx, committed)

	// Closing this subscribe and deciding whether anything may be discarded is one
	// critical section. Split apart, a subscribe beginning between them would see
	// the window still open, buffer a sample, and have this call throw it away.
	// Both locks are leaves and are always taken in this order, openMu first.
	mgr.openMu.Lock()
	delete(mgr.openSubscribes, tok)
	remaining := len(mgr.openSubscribes)

	mgr.earlyMu.Lock()
	dropped := 0
	if remaining == 0 {
		dropped = len(mgr.earlySamples)
		if dropped > 0 {
			mgr.earlySamples = nil
			mgr.earlyBytes = 0
		}
	}
	mgr.earlyMu.Unlock()
	mgr.openMu.Unlock()

	if dropped > 0 {
		sess.logger.Debug("discarded buffered samples for handles that never committed", "count", dropped)
	}
}

// bufferEarlySample parks the most recent sample for an uncommitted handle.
func (sess *Session) bufferEarlySample(ctx context.Context, handle uint32, timestamp uint64, content []byte) {
	mgr := sess.notifications
	// Copy: content is freshly allocated per sample today, but the handler
	// signature is exported and this buffer outlives the dispatch call.
	buf := make([]byte, len(content))
	copy(buf, content)

	mgr.earlyMu.Lock()
	if mgr.earlySamples == nil {
		mgr.earlySamples = make(map[uint32]earlySample)
	}
	prev, known := mgr.earlySamples[handle]
	// Replacing an entry frees its bytes, so only the delta counts.
	delta := len(buf)
	if known {
		delta -= len(prev.content)
	}
	full := (!known && len(mgr.earlySamples) >= earlySampleMaxHandles) ||
		mgr.earlyBytes+delta > earlySampleMaxBytes
	if !full {
		mgr.earlySamples[handle] = earlySample{timestamp: timestamp, content: buf}
		mgr.earlyBytes += delta
	}
	held := mgr.earlyBytes
	mgr.earlyMu.Unlock()

	if full {
		if ok, dropped := sess.gate.every("earlyDrop", orphanReportInterval, time.Now()); ok {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifEarlyBufferFull, nil, "early notification samples dropped (buffer full)",
				"handle", handle, "max_handles", earlySampleMaxHandles, "max_bytes", earlySampleMaxBytes, "held_bytes", held, "sinceLastReport", dropped+1)
		}
		return
	}
	sess.logger.Debug("buffered early notification sample (handle registration still in flight)", "handle", handle)

	// The commit can land between the map miss that sent us here and the insert
	// above. If it did, the replay that would have collected this sample has
	// already run, and no later one will look for a handle that is already
	// bound — so the sample would sit parked until some unrelated subscribe
	// discarded it. For a static symbol that is the only sample it will ever
	// send. Whoever loses that race cleans up after itself: replayEarlySamples
	// takes the sample only if the handle is bound by now, so this is a no-op
	// in the common case.
	sess.replayEarlySamples(ctx, []uint32{handle})
}

// replayEarlySamples dispatches buffered samples for handles that are bound in
// activeNotifications, removing them from the buffer as it goes.
//
// A handle that is NOT bound is left parked on purpose: its commit may still be
// coming, and dispatching it would take the unknown-handle path and schedule an
// orphan delete for a handle we may be about to own.
func (sess *Session) replayEarlySamples(ctx context.Context, handles []uint32) {
	if len(handles) == 0 {
		return
	}
	mgr := sess.notifications
	type replay struct {
		handle uint32
		sample earlySample
	}
	var pending []replay

	// notifications.lock first and released before earlyMu — the two are never
	// held together, in either order, anywhere.
	bound := make(map[uint32]struct{}, len(handles))
	mgr.lock.Lock()
	for _, h := range handles {
		if _, ok := mgr.activeNotifications[h]; ok {
			bound[h] = struct{}{}
		}
	}
	mgr.lock.Unlock()

	mgr.earlyMu.Lock()
	for _, h := range handles {
		if _, ok := bound[h]; !ok {
			continue
		}
		if s, ok := mgr.earlySamples[h]; ok {
			delete(mgr.earlySamples, h)
			mgr.earlyBytes -= len(s.content)
			pending = append(pending, replay{handle: h, sample: s})
		}
	}
	mgr.earlyMu.Unlock()

	for _, p := range pending {
		sess.logger.Debug("replaying buffered early notification sample", "handle", p.handle)
		sess.dispatchSample(ctx, p.handle, p.sample.timestamp, p.sample.content, false)
	}
}

// Orphan-Delete frees handles left by a prior process sharing our source
// NetID+port; uncleaned they fill the PLC's handle table (Beckhoff #268).
// Throttled per handle, concurrency-bounded, and re-checked against
// activeNotifications before firing so we never delete our own subscription.
const (
	orphanDeleteThrottle       = 60 * time.Second
	orphanDeleteMaxConcurrency = 10
	orphanDeleteSeenMaxAge     = 5 * time.Minute
	orphanDeleteRPCTimeout     = 5 * time.Second
)

// isBestEffortDeleteSuccess reports whether the handle is gone, which is all
// best-effort cleanup wants: deleted, 0x714 (already gone), or 0x715 (client
// identity dropped, so our handles went with it). Beckhoff's AdsLib refuses
// 0x715; here it is routine on reconnect and counting it as failure is spam.
func isBestEffortDeleteSuccess(code ReturnCode) bool {
	return code == ReturnCodeNoErrors ||
		code == ReturnCodeDeviceNotifyHandleInvalid ||
		code == ReturnCodeDeviceClientUnknown
}

// isBestEffortDeleteSuccessErr is the error-wrapped variant of
// isBestEffortDeleteSuccess for call sites that receive a Go error rather
// than a bare ReturnCode (e.g., orphan-Delete's RPC return). Unwraps the
// error chain via errors.Is for ReturnCodeDeviceNotifyHandleInvalid and
// ReturnCodeDeviceClientUnknown — the two codes that mean "PLC has
// nothing of yours to free".
func isBestEffortDeleteSuccessErr(err error) bool {
	if err == nil {
		return true
	}
	return errors.Is(err, ReturnCodeDeviceNotifyHandleInvalid) ||
		errors.Is(err, ReturnCodeDeviceClientUnknown)
}

// orphanDeleteAbortReason re-checks, immediately before the RPC, whether the
// handle is ours after all: both windows open between scheduling and firing, and
// deleting a live subscription is the failure this area exists to prevent. Named
// so it can be tested directly rather than raced against inside a goroutine.
func (sess *Session) orphanDeleteAbortReason(handle uint32) (string, bool) {
	mgr := sess.notifications
	// A concurrent subscribe may have committed this very handle since the delete
	// was scheduled: handle IDs are not recycled (allocation is monotonic on both
	// TC2 and TC3), but a sample can arrive before its own commit lands.
	mgr.lock.Lock()
	_, present := mgr.activeNotifications[handle]
	mgr.lock.Unlock()
	if present {
		return "handle reappeared in activeNotifications", true
	}
	// Or a subscribe started after we scheduled this and simply has not
	// committed its handles yet, so absence is not proof of a leak.
	if sess.subscribeInProgress() {
		return "a subscribe is in flight", true
	}
	return "", false
}

func (sess *Session) tryOrphanDelete(handle uint32) {
	// Lifecycle guards: never fire during shutdown or active reconnect.
	if sess.isClosed() || sess.isReconnecting() {
		sess.logger.Debug("orphan delete skipped: session closing or reconnecting", "handle", handle)
		return
	}

	// Throttle map + bounded sem may be uninitialised on Session{} struct
	// literals used in some tests. Skip silently — these tests don't
	// exercise the orphan path.
	mgr := sess.notifications
	if mgr.orphanSeen == nil || mgr.orphanSem == nil {
		return
	}

	// Throttle check + GC old entries under orphanMu. Don't write the
	// throttle entry yet — only commit it after we've successfully
	// acquired a sem slot, otherwise a sem-full drop would 60s-lock the
	// handle even though no RPC fired.
	mgr.orphanMu.Lock()
	now := time.Now()
	cutoff := now.Add(-orphanDeleteSeenMaxAge)
	for h, t := range mgr.orphanSeen {
		if t.Before(cutoff) {
			delete(mgr.orphanSeen, h)
		}
	}
	if last, seen := mgr.orphanSeen[handle]; seen && now.Sub(last) < orphanDeleteThrottle {
		mgr.orphanMu.Unlock()
		sess.logger.Debug("orphan delete throttled (recent attempt for same handle)",
			"handle", handle,
			"last_attempt_ago", now.Sub(last))
		return
	}
	mgr.orphanMu.Unlock()

	// Bounded concurrency: non-blocking acquire. If sem full, drop this
	// attempt without writing throttle entry; the next orphan sample
	// retries immediately rather than waiting out a 60s throttle window.
	select {
	case mgr.orphanSem <- struct{}{}:
	default:
		sess.logger.Debug("orphan delete skipped: max concurrent deletes in flight",
			"handle", handle,
			"max_concurrent", orphanDeleteMaxConcurrency)
		return
	}

	// Record the attempt now, before scheduling: a high-rate orphan stream would
	// otherwise slip several deletes through the gap before the goroutine runs.
	// The goroutine clears it again if it aborts, so an attempt that sends no RPC
	// does not lock the handle out for the throttle window.
	mgr.orphanMu.Lock()
	mgr.orphanSeen[handle] = now
	mgr.orphanMu.Unlock()

	// Track the goroutine so Close waits for in-flight orphan deletes. Via
	// trackGoroutine, because the isClosed() check far above is a TOCTOU: Close can
	// finish in the gap and its Wait return before this Add lands, which panics the
	// process. Refusal means releasing what was reserved for the goroutine.
	started := sess.trackGoroutine(func() {
		defer func() { <-mgr.orphanSem }()
		defer func() {
			if r := recover(); r != nil {
				logCode(context.Background(), sess.logger, slog.LevelError, CodeInternalPanicRecovered, nil, "orphan delete goroutine panic recovered", "handle", handle, "panic", r)
			}
		}()

		if reason, abort := sess.orphanDeleteAbortReason(handle); abort {
			// No RPC went out, so do not hold the throttle: a genuinely leaked
			// handle would otherwise go unreaped for the whole window because it
			// happened to fire while someone was subscribing.
			mgr.orphanMu.Lock()
			delete(mgr.orphanSeen, handle)
			mgr.orphanMu.Unlock()
			sess.logger.Debug("orphan delete aborted", "handle", handle, "reason", reason)
			return
		}

		c := sess.client.Load()
		if c == nil {
			sess.logger.Debug("orphan delete aborted: client not initialised", "handle", handle)
			return
		}

		// Snapshot lifecycle.ctx under ctxMu.RLock — Reconnect replaces it
		// via tearDownAndReset under ctxMu.Lock, so a raw read races with
		// the swap. RLock + snapshot matches the pattern at session.go's
		// Close/triggerReconnect call sites.
		sess.lifecycle.ctxMu.RLock()
		parentCtx := sess.lifecycle.ctx
		sess.lifecycle.ctxMu.RUnlock()
		if err := parentCtx.Err(); err != nil {
			sess.logger.Debug("orphan delete aborted: lifecycle context done", "handle", handle, "error", err)
			return
		}

		ctx, cancel := context.WithTimeout(parentCtx, orphanDeleteRPCTimeout)
		defer cancel()
		if err := c.DeleteDeviceNotification(ctx, handle); err != nil {
			// 0x714 (already reaped) and 0x715 (client identity dropped, so the handle
			// went with it) are expected and stay at Debug, or they flood under a
			// high-rate orphan stream. Everything else is a real failure at Warn.
			if isBestEffortDeleteSuccessErr(err) {
				sess.logger.Debug("orphan delete RPC: handle already gone PLC-side (expected)",
					"handle", handle, "error", err)
				return
			}
			logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifOrphanDeleteFailed, err, "orphan delete RPC failed", "handle", handle)
			return
		}
		// State the observation, not a guess at the cause. The old wording
		// claimed the handle "was leaked by a prior session/process" — during
		// the v2.2.0 subscribe-race regression it was saying that about
		// subscriptions this very session had created milliseconds earlier,
		// which sent the diagnosis in the wrong direction for months.
		// Rate-limited with a count: a reconnect leaves one orphan per handle, so
		// this arrives 40-odd at a time and one line per handle says nothing extra.
		if ok, held := sess.gate.every("orphanDelete", orphanReportInterval, time.Now()); ok {
			sess.logger.Info("deleted a PLC notification handle this session does not own",
				"handle", handle, "deletedSinceLastReport", held+1,
				"hint", "usually a subscription left behind by an earlier process sharing this source NetID and port")
		} else {
			sess.logger.Debug("deleted a PLC notification handle this session does not own", "handle", handle)
		}
	})
	if !started {
		// Release what was reserved for a goroutine that will not run: the semaphore
		// slot, and the throttle entry — a genuinely leaked handle should not be
		// locked out for the whole window because it fired as the session closed.
		<-mgr.orphanSem
		mgr.orphanMu.Lock()
		delete(mgr.orphanSeen, handle)
		mgr.orphanMu.Unlock()
		sess.logger.Debug("orphan delete not started: the session is closed", "handle", handle)
	}
}

// Heartbeat: proving the caller's subscriptions are alive without asking the PLC.
// A runtime restart kills subscriptions while leaving the connection, symbol
// version and ADS state unchanged, so one cyclic subscription of our own turns
// silence into proof. See notificationManager.heartbeatHandle.
//
// HeartbeatRecovery selects what happens when it goes silent. Recovery is not
// free -- a delete and an add per handle, 82 requests on a 41-symbol session --
// but Immediate stays the default as the behaviour that has been in the field.
type HeartbeatRecovery int

const (
	// HeartbeatRecoveryImmediate re-subscribes as soon as the silence window is
	// exceeded. The default.
	HeartbeatRecoveryImmediate HeartbeatRecovery = iota + 1
	// HeartbeatRecoveryConfirm requires two consecutive silent windows before
	// re-subscribing, trading time-to-notice for not firing the burst at a device
	// that was merely late.
	HeartbeatRecoveryConfirm
	// HeartbeatRecoveryObserve never re-subscribes. The silence is reported (log
	// plus the WithOnSymbolVersionChanged callback) and left to the consumer, for
	// a caller that would rather rebuild the session itself than have handles
	// churned underneath it.
	HeartbeatRecoveryObserve
)

func (h HeartbeatRecovery) String() string {
	switch h {
	case HeartbeatRecoveryImmediate:
		return "immediate"
	case HeartbeatRecoveryConfirm:
		return "confirm"
	case HeartbeatRecoveryObserve:
		return "observe"
	default:
		return "unset"
	}
}

const (
	defaultHeartbeatInterval = 2 * time.Second
	defaultHeartbeatMissed   = 5

	// heartbeatFailuresBeforeReconnect is how many silent windows may pass, with
	// no frame arriving on either socket, before the transport itself is treated
	// as the fault. Re-subscribing cannot fix a link that is gone, and repeated
	// attempts against one keep the socket busy enough that TCP's keepalive timer
	// never runs -- measured, the session then survives the whole outage and only
	// reconnects when the peer's RST arrives. Two is roughly 20-30s, against 107s
	// observed without this.
	heartbeatFailuresBeforeReconnect = 2
	// maxADSCycleTime is the longest cycle an ADS notification can carry: the
	// wire field is 32-bit 100ns ticks.
	maxADSCycleTime = 400 * time.Second

	// maxHeartbeatRecoveryBackoff caps the wait between failing recovery attempts
	// on a PLC without sum commands: each attempt re-subscribes everything, up to
	// ~1,500 requests, so a PLC that cannot carry the load is not hammered with it.
	maxHeartbeatRecoveryBackoff = 5 * time.Minute
	// sumRecoveryBackoff is the cap where sum commands make an attempt a few
	// requests, so a recovery is never more than this away.
	sumRecoveryBackoff = 30 * time.Second

	// maxFailureBackoffShift bounds the doubling at base * 64, so the shift itself
	// can never run off into a nonsense window if failures keep counting up.
	maxFailureBackoffShift = 6
)

// heartbeatAllowedTicks reports the silent ticks tolerated before a recovery: the
// base window doubled per consecutive failure, capped in wall-clock terms. Pure
// and separate because both ways the arithmetic goes wrong are invisible -- the
// session just retries at the wrong rate.
//
// The cap is a duration in ticks, floored at base: at a long cycle it is fewer
// ticks than base and would run the backoff backwards, and once the cycle exceeds
// the budget the division truncates to zero and the window grows unbounded.
func heartbeatAllowedTicks(base, consecutiveFailures int, cycle, ceiling time.Duration) int {
	if consecutiveFailures <= 0 || base <= 0 || cycle <= 0 {
		return base
	}
	shift := min(consecutiveFailures, maxFailureBackoffShift)
	capTicks := max(int(ceiling/cycle), base)
	return min(base<<shift, capTicks)
}

// recoveryBackoffCeiling is the longest wait between recovery attempts:
// sumRecoveryBackoff, unless the PLC refused sum notification commands or the
// recoveries keep failing (flapping), where retrying sooner only re-adds a load
// the PLC has shown it cannot carry.
func (sess *Session) recoveryBackoffCeiling(failures int) time.Duration {
	if failures >= flappingAfter {
		return maxHeartbeatRecoveryBackoff
	}
	if c := sess.client.Load(); c != nil && c.capabilities.SumAddNotifStateLoad() == 2 {
		return maxHeartbeatRecoveryBackoff
	}
	return sumRecoveryBackoff
}

// normalizeHeartbeatOptions resolves the interdependent options once, after the
// option loop and before any goroutine exists. WithNotificationSilenceTimeout is
// stated in time but enforced in ticks, so it needs a cycle a later option may
// change -- and resolving it lazily would be a data race against the watcher.
// Last-wins between the two ways of saying it.
func (sess *Session) normalizeHeartbeatOptions() {
	if sess.heartbeatSilence <= 0 {
		return
	}
	cycle := sess.heartbeatCycle()
	// Round up: a silence timeout is "do not conclude anything before this much
	// quiet", so truncating would conclude early.
	missed := int((sess.heartbeatSilence + cycle - 1) / cycle)
	if missed < 2 {
		// Same floor as WithNotificationHeartbeat, for the same reason: a single
		// late beat is not evidence of anything.
		missed = 2
	}
	sess.heartbeatMissed = missed
}

// heartbeatRecoveryMode reports the configured recovery mode, defaulting to
// Immediate for a session built without the option (including test fixtures that
// construct a Session literal).
func (sess *Session) heartbeatRecoveryMode() HeartbeatRecovery {
	if sess.heartbeatRecovery == 0 {
		return HeartbeatRecoveryImmediate
	}
	return sess.heartbeatRecovery
}

// heartbeatEnabled reports whether this session keeps a heartbeat.
func (sess *Session) heartbeatEnabled() bool {
	return !sess.heartbeatDisabled
}

func (sess *Session) heartbeatCycle() time.Duration {
	if sess.heartbeatInterval > 0 {
		return sess.heartbeatInterval
	}
	return defaultHeartbeatInterval
}

func (sess *Session) heartbeatAllowedMisses() int {
	if sess.heartbeatMissed >= 2 {
		return sess.heartbeatMissed
	}
	return defaultHeartbeatMissed
}

// registerBeat adds the internal cyclic notification; only the subs table calls
// it. A failure is not fatal: until a retry works, a quiet death goes unnoticed.
func (sess *Session) registerBeat(ctx context.Context) (uint32, error) {
	c := sess.client.Load()
	if c == nil {
		return 0, newError(CodeSessionDisconnected, "", ErrDisconnected)
	}
	// Cyclic, one byte, on the symbol-version group: runtime-served (so it dies
	// with the runtime's notification table, which is the event being detected),
	// present regardless of the caller's program, and its payload is the version.
	handle, err := c.AddDeviceNotification(ctx, uint32(GroupSymbolVersion), 0, 1,
		TransModeServerCycle, 0, sess.heartbeatCycle())
	if err != nil {
		// First failure is worth a Warn; the rest are Debug, because a device that
		// refuses cyclic notifications altogether would Warn on every retry.
		msg := "could not establish the notification heartbeat; retrying, and until it succeeds a silent subscription death will go unnoticed"
		logCode(ctx, sess.logger, sess.gate.once(0, "beatUnavailable", slog.LevelWarn), CodeNotifHeartbeatUnavailable, err, msg)
		return 0, err
	}
	sess.gate.forget(0, "beatUnavailable")
	// A handle that is already one of the caller's would make every sample for
	// that subscription look like a beat and be swallowed.
	sess.notifications.lock.Lock()
	_, collides := sess.notifications.activeNotifications[handle]
	sess.notifications.lock.Unlock()
	if collides {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifHeartbeatHandleCollision, nil, "PLC returned a heartbeat handle that is already in use by a subscription; not using it", "handle", handle)
		if derr := c.DeleteDeviceNotification(ctx, handle); derr != nil {
			sess.logger.Debug("releasing the colliding heartbeat handle failed", "error", derr)
		}
		return 0, newError(CodeNotifHeartbeatHandleCollision, "", nil)
	}
	sess.logger.Debug("notification heartbeat established", "handle", handle, "cycle", sess.heartbeatCycle())
	return handle, nil
}

// consumeHeartbeat records a beat. Returns true when the sample was the heartbeat
// and must not reach the caller.
func (sess *Session) consumeHeartbeat(handle uint32, content []byte) bool {
	if handle == 0 || handle != sess.notifications.heartbeatHandle.Load() {
		return false
	}
	sess.notifications.heartbeatBeats.Add(1)
	// The payload is the symbol version, so the beat carries online-change
	// detection for free — no extra request needed.
	if len(content) > 0 {
		// Record what we saw before acting on it, under the same lock that read the
		// old value. Without the write-back every following beat re-detects the same
		// change: under SymbolVersionIgnore that is a markAllHandlesStale and a fresh
		// versionCallback goroutine per interval, forever, against the documented
		// once-per-detection contract. AutoReload only escaped it because LoadSymbols
		// rewrites the field on its way through.
		if known, changed := sess.symbolVersionSeen(content[0]); changed {
			sess.logger.Info("symbol version changed (seen on the heartbeat)", "old", known, "new", content[0])
			sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
		}
	}
	return true
}

// symbolVersionSeen records a symbol version read from the PLC and reports the
// one known before and whether this is a change. Recording it before acting is
// what keeps one change from being detected again on every later read.
func (sess *Session) symbolVersionSeen(v uint8) (known uint8, changed bool) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	known = sess.cache.symbolVersion
	changed = known != 0 && v != known
	if changed || known == 0 {
		sess.cache.symbolVersion = v // an unknown version is seeded (M4)
	}
	return known, changed
}

// flappingAfter is how many recoveries in a row without a stable stretch mean the
// PLC cannot carry the subscription set, rather than having lost it once.
const flappingAfter = 3

// warnIfFlapping reports, at Error once per connection, a PLC that keeps losing
// the subscriptions soon after each re-subscribe.
func (sess *Session) warnIfFlapping(failures int) {
	if failures < flappingAfter {
		return
	}
	level := slog.LevelDebug
	if sess.warnOncePerConnection("recoveryFlapping") {
		level = slog.LevelError
	}
	logCode(context.Background(), sess.logger, level, CodeNotifRecoveryFlapping, nil, "the PLC keeps dropping the subscriptions soon after each re-subscribe; it cannot carry this notification load", "recoveries", failures, "maxRetryInterval", sess.recoveryBackoffCeiling(failures), "detail", "subscribe to fewer symbols, to structs or arrays instead of their members, use a longer CycleTime, or poll with ReadMultipleSymbols")
}

// recoveryStreak sets the recovery backoff. Every recovery counts as an attempt
// until delivery has stayed healthy for stableTicks ticks in a row.
type recoveryStreak struct {
	failures, healthy, stableTicks int
	// stable is set once delivery has held for stableTicks since the last
	// (re)subscribe: only then is a loss treated as one-off and recovered at once.
	stable bool
}

// attempt records a recovery or re-establish attempt, successful or not: a
// PLC that accepts the re-subscribe and goes silent again must still back off.
func (r *recoveryStreak) attempt() {
	r.failures++
	r.healthy = 0
	r.stable = false
}

func (r *recoveryStreak) healthyTick() {
	r.healthy++
	if r.healthy >= r.stableTicks {
		r.failures = 0
		r.stable = true
	}
}

func (r *recoveryStreak) unhealthyTick() { r.healthy = 0 }
