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

// Raw single-symbol notification RPCs on *Client; the Session wrappers own persistence and
// activeNotifications cleanup. handleNotification lives here for its Update/handle bookkeeping.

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
		// Debug: the caller gets the error (R-CL-014).
		logCode(ctx, c.logger, slog.LevelDebug, CodeNotifDecodeFailed, err, "failed to parse notification response")
		return 0, err
	}
	if notificationResponse.Error != 0 {
		// Debug: the caller gets the code and decides what it means (R-CL-014).
		logCode(ctx, c.logger, slog.LevelDebug, CodeNotifAddRefused, notificationResponse.Error, "failed to add notification handler")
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
		logCode(ctx, c.logger, slog.LevelDebug, CodeNotifReleaseFailed, err, "error deleting handle", "handle", handle)
		return err
	}
	respBuffer := bytes.NewBuffer(resp)
	var adsError ReturnCode
	if err = binary.Read(respBuffer, binary.LittleEndian, &adsError); err != nil {
		return newError(CodeNotifDecodeFailed, "DeleteDeviceNotification", err)
	}
	if adsError > 0 {
		// Debug: the caller gets the code and decides what it means (R-CL-014).
		logCode(ctx, c.logger, slog.LevelDebug, CodeNotifReleaseFailed, adsError, "error deleting handle", "handle", handle)
		if adsError == ReturnCodeDeviceClientUnknown {
			return newError(CodeNotifClientUnknown, "DeleteDeviceNotification", adsError)
		}
		return newError(CodeNotifReleaseFailed, "DeleteDeviceNotification", adsError)
	}
	// Debug, not Info: no symbol name at this layer, and teardown of N symbols would print N lines.
	// The Session wrappers log the named line and the summary.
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
	return c.sumDeleteWithFallback(ctx, handles)
}

const (
	windowsTick    int64 = 10000000
	secToUnixEpoch int64 = 11644473600
)

// NotificationStream is the outer header of a DeviceNotification payload.
//
// Deprecated: a wire detail the library decodes itself. It goes unexported in v3.
type NotificationStream struct {
	Length uint32
	Stamps uint32
}

// StampHeader prefixes the samples that share one PLC timestamp (FILETIME ticks).
//
// Deprecated: a wire detail the library decodes itself. It goes unexported in v3.
type StampHeader struct {
	Timestamp uint64
	Samples   uint32
}

// NotificationSample is the per-handle prefix of one value in a stamp record.
//
// Deprecated: a wire detail the library decodes itself. It goes unexported in v3.
type NotificationSample struct {
	Handle uint32
	Size   uint32
}

// The ADS cmd 8 packet decoder is Client.deviceNotification; handleNotification is the cache-aware
// handler installed through Client.SetNotificationHandler.

func (sess *Session) handleNotification(ctx context.Context, handle uint32, timestamp uint64, content []byte) {
	sess.dispatchSample(ctx, handle, timestamp, content, true)
}

// dispatchSample is the body of handleNotification. buffer is false when replaying a buffered
// sample, so a handle that never committed cannot bounce between buffer and replay.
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
		// Unknown handles are expected during Close, during Reconnect, and in the first-sample race:
		// the PLC handle exists once Add returns, before our activeNotifications insert.
		switch {
		case sess.isClosed():
			sess.logger.Debug("received notification for deleted handle (expected during close)", "handle", handle)
		case buffer && sess.subscribeRaceActive():
			// Our subscribe is mid-flight: park the sample, as a static symbol emits only one, at subscribe
			// time. Precedes reconnecting because the post-reconnect resubscribe races its commits too.
			sess.bufferEarlySample(ctx, handle, timestamp, content)
		case sess.isReconnecting():
			sess.logger.Debug("received notification for deleted handle (expected during reconnect)", "handle", handle)
		default:
			// Genuine orphan: on the PLC, not in our map (usually a prior process on our source
			// NetID+port). Delete it or the router crashes (Beckhoff #268); Warn once per interval.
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
	// cache.lock for parse(), which mutates Value/Valid; only after notifications.lock is released.
	sess.cache.lock.Lock()
	// Re-resolve: a reload since subscribe may have swapped the cache, stranding the old symbol.
	live := sess.cache.symbols[symbolKey(fullName)]
	if live == nil {
		sess.cache.lock.Unlock()
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolCacheStranded, nil, "notification target symbol no longer in cache; skipping parse", "handle", handle, "symbol", fullName)
		return
	}
	// R-CACHE-009: a 0-byte terminal sample on the dead handle means the symbol is gone after an
	// online change. Intercept before parse so the strategy fires and no spurious Update goes out.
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

// deliverNotification sends without blocking and recovers from a send on a channel the caller
// closed (select/default does not prevent that panic). Callers must not close it.
func (sess *Session) deliverNotification(ctx context.Context, ch chan<- *Update, update *Update, handle uint32, fullName string) {
	defer func() {
		if r := recover(); r != nil {
			logCode(ctx, sess.logger, slog.LevelError, CodeNotifChannelClosed, nil, "notification send panicked — caller closed the update channel?", "handle", handle, "symbol", fullName, "panic", r)
		}
	}()
	// Drop if the channel is full: callers size the buffer for bursts; the pipeline never blocks.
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

// Subscribe race: the PLC handle exists before our insert, and on TC2 (sum command answers
// 0x0701) a batch commits one Add per symbol over hundreds of ms. Do not drop or reap those.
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
	// earlySampleMaxBytes bounds the buffer in memory: generous for one sample per subscribed symbol,
	// but a flood of large unknown-handle samples cannot grow it without limit.
	earlySampleMaxBytes = 8 << 20
)

// subscribeRaceActive reports whether an unknown handle is presumed ours, mid-registration. It
// expires after subscribeRaceMaxOpen without progress; age alone is not wedged (TC2 takes minutes).
func (sess *Session) subscribeRaceActive() bool {
	mgr := sess.notifications
	now := monoNanos()
	// Judge the newest in-flight subscribe: its handles are what the PLC may be streaming, and a
	// wedged older one alone cannot hold the window open.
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

// beginSubscribe marks a subscribe in flight; callers defer endSubscribe with the token at once.
// Tracked per subscribe: a shared counter and timestamp are not atomic across goroutines.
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

// endSubscribe replays buffered samples for committed handles, then drops leftovers once nothing
// is in flight. MUST run after notifications.lock is released (replay takes cache.lock).
func (sess *Session) endSubscribe(ctx context.Context, tok subscribeToken, committed []uint32) {
	mgr := sess.notifications
	mgr.lastSubscribeNs.Store(monoNanos())
	sess.replayEarlySamples(ctx, committed)

	// Closing and deciding to discard is one critical section: split, a subscribe beginning between
	// would buffer a sample this call then drops. Both locks are leaves, taken openMu first.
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

	// A commit between the map miss and the insert above has already replayed, so nothing would
	// collect this sample (a static symbol's only one). Replay here; it needs the handle bound.
	sess.replayEarlySamples(ctx, []uint32{handle})
}

// replayEarlySamples dispatches and removes buffered samples for bound handles. Unbound ones stay
// parked: their commit may be coming, and dispatching would schedule an orphan delete.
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

// Orphan-delete frees handles left by a prior process on our source NetID+port (Beckhoff #268).
// Throttled per handle, concurrency-bounded, and re-checked against activeNotifications.
const (
	orphanDeleteThrottle       = 60 * time.Second
	orphanDeleteMaxConcurrency = 10
	orphanDeleteSeenMaxAge     = 5 * time.Minute
	orphanDeleteRPCTimeout     = 5 * time.Second
)

// isBestEffortDeleteSuccess reports whether the handle is gone: deleted, 0x714 (already gone) or
// 0x715 (client identity dropped with its handles; routine on reconnect, so not a failure).
func isBestEffortDeleteSuccess(code ReturnCode) bool {
	return code == ReturnCodeNoErrors ||
		code == ReturnCodeDeviceNotifyHandleInvalid ||
		code == ReturnCodeDeviceClientUnknown
}

// isBestEffortDeleteSuccessErr is isBestEffortDeleteSuccess for a Go error: errors.Is on 0x714
// and 0x715, the two that mean the PLC has nothing of ours to free.
func isBestEffortDeleteSuccessErr(err error) bool {
	if err == nil {
		return true
	}
	return errors.Is(err, ReturnCodeDeviceNotifyHandleInvalid) ||
		errors.Is(err, ReturnCodeDeviceClientUnknown)
}

// orphanDeleteAbortReason re-checks just before the RPC whether the handle is ours after all;
// deleting a live subscription must never happen. Separate so tests can call it directly.
func (sess *Session) orphanDeleteAbortReason(handle uint32) (string, bool) {
	mgr := sess.notifications
	// A concurrent subscribe may have committed this handle since scheduling: IDs are not recycled
	// (monotonic on TC2 and TC3), but a sample can arrive before its own commit.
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

	// orphanSeen and orphanSem are nil on the Session{} literals of tests that skip the orphan path.
	mgr := sess.notifications
	if mgr.orphanSeen == nil || mgr.orphanSem == nil {
		return
	}

	// Throttle check and GC under orphanMu. Write the entry only after taking a sem slot, or a
	// sem-full drop would lock the handle out though no RPC fired.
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

	// Non-blocking acquire; if full, drop with no throttle entry so the next sample retries at once.
	select {
	case mgr.orphanSem <- struct{}{}:
	default:
		sess.logger.Debug("orphan delete skipped: max concurrent deletes in flight",
			"handle", handle,
			"max_concurrent", orphanDeleteMaxConcurrency)
		return
	}

	// Record the attempt before scheduling, or a high-rate orphan stream slips several deletes through
	// before the goroutine runs. The goroutine clears it if it aborts without an RPC.
	mgr.orphanMu.Lock()
	mgr.orphanSeen[handle] = now
	mgr.orphanMu.Unlock()

	// Via trackGoroutine so Close waits: the isClosed() check above is a TOCTOU, and an Add after
	// Close's Wait returned panics. A refusal means releasing what was reserved.
	started := sess.trackGoroutine(func() {
		defer func() { <-mgr.orphanSem }()
		defer func() {
			if r := recover(); r != nil {
				logCode(context.Background(), sess.logger, slog.LevelError, CodeInternalPanicRecovered, nil, "orphan delete goroutine panic recovered", "handle", handle, "panic", r)
			}
		}()

		if reason, abort := sess.orphanDeleteAbortReason(handle); abort {
			// No RPC went out, so release the throttle or a leaked handle stays unreaped for the window.
			mgr.orphanMu.Lock()
			delete(mgr.orphanSeen, handle)
			mgr.orphanMu.Unlock()
			sess.logger.Debug("orphan delete aborted", "handle", handle, "reason", reason)
			return
		}

		c := sess.client.Load()
		if c == nil {
			sess.logger.Debug("orphan delete aborted: client not initialized", "handle", handle)
			return
		}

		parentCtx := sess.currentLifecycleCtx()
		if err := parentCtx.Err(); err != nil {
			sess.logger.Debug("orphan delete aborted: lifecycle context done", "handle", handle, "error", err)
			return
		}

		ctx, cancel := context.WithTimeout(parentCtx, orphanDeleteRPCTimeout)
		defer cancel()
		if err := c.DeleteDeviceNotification(ctx, handle); err != nil {
			// 0x714 (already reaped) and 0x715 (client identity dropped) are expected: Debug, or they flood
			// under a high-rate orphan stream. Anything else is a real failure at Warn.
			if isBestEffortDeleteSuccessErr(err) {
				sess.logger.Debug("orphan delete RPC: handle already gone PLC-side (expected)",
					"handle", handle, "error", err)
				return
			}
			logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifOrphanDeleteFailed, err, "orphan delete RPC failed", "handle", handle)
			return
		}
		// State the observation, not a guess at the cause. Rate-limited with a count: a reconnect leaves
		// one orphan per handle, so these arrive in bursts.
		if ok, held := sess.gate.every("orphanDelete", orphanReportInterval, time.Now()); ok {
			sess.logger.Info("deleted a PLC notification handle this session does not own",
				"handle", handle, "deletedSinceLastReport", held+1,
				"hint", "usually a subscription left behind by an earlier process sharing this source NetID and port")
		} else {
			sess.logger.Debug("deleted a PLC notification handle this session does not own", "handle", handle)
		}
	})
	if !started {
		// Release what a goroutine that will not run reserved: the sem slot and the throttle entry,
		// so a leaked handle is not locked out because it fired as the session closed.
		<-mgr.orphanSem
		mgr.orphanMu.Lock()
		delete(mgr.orphanSeen, handle)
		mgr.orphanMu.Unlock()
		sess.logger.Debug("orphan delete not started: the session is closed", "handle", handle)
	}
}

// HeartbeatRecovery selects what happens when the heartbeat goes silent. The heartbeat is one
// cyclic subscription of our own (notificationManager.heartbeatHandle): a runtime restart kills
// subscriptions leaving connection and symbol version unchanged. Recovery costs a delete and
// an add per handle (82 requests for 41 symbols); Immediate is the default.
type HeartbeatRecovery int

const (
	// HeartbeatRecoveryImmediate re-subscribes as soon as the silence window is
	// exceeded. The default.
	HeartbeatRecoveryImmediate HeartbeatRecovery = iota + 1
	// HeartbeatRecoveryConfirm requires two consecutive silent windows, trading time-to-notice for not
	// firing the burst at a device that was merely late.
	HeartbeatRecoveryConfirm
	// HeartbeatRecoveryObserve never re-subscribes: the silence is logged and reported through
	// WithOnSymbolVersionChanged, for callers who would rather rebuild the session themselves.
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

	// heartbeatFailuresBeforeReconnect is the silent windows, with no frame on either socket,
	// before the transport is blamed: retries on a dead link starve TCP keepalive. Two is ~20-30s.
	heartbeatFailuresBeforeReconnect = 2
	// maxADSCycleTime is the longest cycle an ADS notification can carry: the
	// wire field is 32-bit 100ns ticks.
	maxADSCycleTime = 400 * time.Second

	// maxHeartbeatRecoveryBackoff caps the wait between failing recoveries on a PLC without sum
	// commands, where each attempt re-subscribes everything (up to ~1,500 requests).
	maxHeartbeatRecoveryBackoff = 5 * time.Minute
	// sumRecoveryBackoff is the cap where sum commands make an attempt a few
	// requests, so a recovery is never more than this away.
	sumRecoveryBackoff = 30 * time.Second

	// maxFailureBackoffShift bounds the doubling at base * 64, so the shift itself
	// can never run off into a nonsense window if failures keep counting up.
	maxFailureBackoffShift = 6
)

// heartbeatAllowedTicks reports the silent ticks tolerated before a recovery: base doubled per
// failure, capped in wall-clock terms and floored at base so a long cycle cannot invert the cap.
func heartbeatAllowedTicks(base int, consecutiveFailures int, cycle time.Duration, ceiling time.Duration) int {
	if consecutiveFailures <= 0 || base <= 0 || cycle <= 0 {
		return base
	}
	shift := min(consecutiveFailures, maxFailureBackoffShift)
	capTicks := max(int(ceiling/cycle), base)
	return min(base<<shift, capTicks)
}

// recoveryBackoffCeiling is the longest wait between recoveries: sumRecoveryBackoff, unless sum
// commands were refused or recoveries keep failing, where sooner retries re-add load it can't take.
func (sess *Session) recoveryBackoffCeiling(failures int) time.Duration {
	if failures >= flappingAfter {
		return maxHeartbeatRecoveryBackoff
	}
	if c := sess.client.Load(); c != nil && c.capabilities.sumAddNotifState.Load() == 2 {
		return maxHeartbeatRecoveryBackoff
	}
	return sumRecoveryBackoff
}

// normalizeHeartbeatOptions resolves the silence timeout (time in, ticks enforced) once, before any
// goroutine exists: it needs a cycle a later option may change, and lazy resolution would race.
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

// heartbeatRecoveryMode reports the recovery mode, defaulting to Immediate for sessions built
// without the option (including Session literals in tests).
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
	// Cyclic, one byte, on the symbol-version group: runtime-served, so it dies with the runtime's
	// table (the event detected), always present, and its payload is the version.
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
	if handle != 0 && handle == sess.notifications.firstBeatHandle.Load() {
		sess.notifications.firstBeatBeats.Add(1)
		return true
	}
	if handle == 0 || handle != sess.notifications.heartbeatHandle.Load() {
		return false
	}
	sess.notifications.heartbeatBeats.Add(1)
	// The payload is the symbol version, so the beat carries online-change
	// detection for free — no extra request needed.
	if len(content) > 0 {
		// Record before acting, or every later beat re-detects the change: under
		// SymbolVersionIgnore, a markAllHandlesStale and a callback goroutine per interval.
		if known, changed := sess.symbolVersionSeen(content[0]); changed {
			sess.logger.Info("symbol version changed (seen on the heartbeat)", "old", known, "new", content[0])
			sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
		}
	}
	return true
}

// symbolVersionSeen records a version read from the PLC and reports the prior one and whether it
// changed; recording first stops later reads re-detecting the same change.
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
