package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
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
		return 0, fmt.Errorf("%s must be non-negative, got %v", name, d)
	}
	ticks := d.Nanoseconds() / 100
	if ticks > math.MaxUint32 {
		return 0, fmt.Errorf("%s exceeds ADS 32-bit 100ns limit (~429.5s), got %v", name, d)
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
		return 0, fmt.Errorf("binary.Write failed: %w", err)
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
		c.logger.Error("failed to parse notification response", "error", err)
		return 0, err
	}
	if notificationResponse.Error != 0 {
		// Warn, not Error: the PLC refusing an Add is the normal answer while the
		// runtime is in CONFIG, and the heartbeat watcher retries on a cadence — an
		// Error per attempt is what produced 28% of one integration log. The code is
		// returned to the caller either way, so nothing loses its signal.
		c.logger.Warn("failed to add notification handler", "errorCode", uint32(notificationResponse.Error))
		return 0, fmt.Errorf("unable to create notification: %w", notificationResponse.Error)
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
		return fmt.Errorf("binary.Write failed: %w", err)
	}
	resp, err := c.sendRequest(ctx, CommandIDDeleteDeviceNotification, request.Bytes())
	if err != nil {
		c.logger.Warn("error deleting handle", "handle", handle, "error", err)
		return err
	}
	respBuffer := bytes.NewBuffer(resp)
	var adsError ReturnCode
	if err = binary.Read(respBuffer, binary.LittleEndian, &adsError); err != nil {
		return fmt.Errorf("failed to parse DeleteDeviceNotification response: %w", err)
	}
	if adsError > 0 {
		level := slog.LevelWarn
		if isBestEffortDeleteSuccess(adsError) {
			level = slog.LevelDebug // already gone PLC-side; the caller decides what it means
		}
		c.logger.Log(ctx, level, "error deleting handle", "handle", handle, "errorCode", uint32(adsError))
		return fmt.Errorf("ADS error in DeleteDeviceNotification: %w", adsError)
	}
	// Debug, not Info: at this layer there is no symbol name to report, and
	// teardown of an N-symbol subscription would print N unhelpful lines. The
	// Session wrappers log the named line and the summary.
	c.logger.Debug("deleted notification handle", "handle", handle)
	return nil
}

// DeleteDeviceNotification on Session wraps the raw Client RPC with
// notifications.lock cleanup: removes the entry from activeNotifications, drops
// the cached notificationConfig, and clears notificationChannel when the
// last subscription dies. Callers that want raw delete behavior use
// the Client method directly.
func (sess *Session) DeleteDeviceNotification(ctx context.Context, handle uint32) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	// Snapshot symbol name BEFORE PLC RPC so a concurrent Reconnect clearing
	// activeNotifications mid-flight doesn't strand notificationConfigs (which
	// would cause resubscribeNotifications to re-subscribe a deleted symbol).
	sess.notifications.lock.Lock()
	var symbolName string
	entry, ours := sess.notifications.activeNotifications[handle]
	if ours && entry.Sym != nil {
		symbolName = entry.Sym.FullName
	}
	sess.notifications.lock.Unlock()

	err := sess.client.Load().DeleteDeviceNotification(ctx, handle)
	// 0x714 NotifyHandleInvalid and 0x715 DeviceClientUnknown mean the PLC has no
	// such registration — after a runtime restart or a dropped client identity that
	// is the normal answer, and the batch path has always counted them as
	// success-equivalent. Returning early on them stranded the entry forever (every
	// retry gets the same code) and left the config on file, so the next reconnect
	// re-subscribed a symbol the caller had deleted. Report the error, but clean up.
	if err != nil && !isBestEffortDeleteSuccessErr(err) {
		return err
	}
	sess.notifications.lock.Lock()
	if symbolName != "" {
		sess.removeNotificationConfig(symbolName)
	}
	delete(sess.notifications.activeNotifications, handle)
	// The caller asked for this one to go, so a healthy session holds what is still
	// wanted: not what is live, or subscriptions a recovery has yet to bring back
	// would never be retried.
	sess.notifications.registered.Store(int64(len(sess.notifications.pending)))
	// Gated on the handle having actually been ours, not merely on the map being
	// empty. A raw-handle caller — or one of AddSymbolNotification's own refusal
	// paths releasing a handle it never committed — would otherwise clear the
	// channel whenever the map happened to be empty, which is exactly the state a
	// sweep leaves behind. resubscribeNotifications then returns early on the nil
	// channel while the reconnect reports success, and every subscription is
	// silently dropped.
	if ours && len(sess.notifications.activeNotifications) == 0 {
		sess.notifications.notificationChannel = nil
	}
	sess.notifications.lock.Unlock()
	// Name the symbol: a handle alone cannot be tied back to a tag when
	// reading a shutdown trace, and this layer is the only one that knows the
	// mapping. Empty when the handle was not ours (raw-handle caller).
	if err != nil {
		// Cleaned up, but say what the PLC actually answered rather than reporting
		// a clean delete.
		sess.logger.Info("notification bookkeeping cleared; the PLC had already dropped the registration",
			"handle", handle, "symbol", symbolName, "error", err)
		return err
	}
	// Per handle; the aggregate "notifications deleted" line below carries the
	// counts an operator actually needs.
	sess.logger.Debug("notification deleted", "handle", handle, "symbol", symbolName)
	return nil
}

// SumDeleteDeviceNotification wraps the raw RPC with activeNotifications cleanup,
// returning the per-handle codes. On a partial result the codes processed so far
// are still flushed and both the partial slice and the error are returned, so
// in-memory state matches what the PLC saw rather than leaving phantom entries for
// the next reconnect to re-clean.
func (sess *Session) SumDeleteDeviceNotification(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	if err := sess.requireClient(); err != nil {
		return nil, err
	}
	return sess.sumDeleteDeviceNotification(ctx, handles, true)
}

// sumDeleteDeviceNotification is SumDeleteDeviceNotification with control over the
// "last subscription died" bookkeeping. userTeardown=false is internal cleanup --
// reconnect and reload, which wipe activeNotifications before deleting, so the
// empty-map rule would fire every reconnect, clear notificationChannel and leave
// resubscribe returning early on a nil channel with the FSM reporting Connected.
func (sess *Session) sumDeleteDeviceNotification(ctx context.Context, handles []uint32, userTeardown bool) ([]ReturnCode, error) {
	codes, rpcErr := sess.client.Load().SumDeleteDeviceNotification(ctx, handles)
	if len(codes) == 0 {
		return codes, rpcErr
	}
	sess.notifications.lock.Lock()
	// Flush only handles for which we have a code. On partial-codes-plus-
	// error, len(codes) < len(handles) — leave the untried handles in
	// activeNotifications; the caller's retry / reconnect path picks them
	// up. min() guards against any future signature change where codes
	// might exceed handles.
	limit := len(codes)
	if len(handles) < limit {
		limit = len(handles)
	}
	deleted := 0
	for i := 0; i < limit; i++ {
		if !isBestEffortDeleteSuccess(codes[i]) {
			continue
		}
		h := handles[i]
		// Resolve the name before dropping the entry — this is the only place
		// it is still known, and a handle with no symbol is not traceable back
		// to a tag by the consumer (NotifyResult carries no handle).
		symbolName := ""
		if entry, ok := sess.notifications.activeNotifications[h]; ok && entry.Sym != nil {
			symbolName = entry.Sym.FullName
			sess.removeNotificationConfig(symbolName)
		}
		delete(sess.notifications.activeNotifications, h)
		// Only a caller teardown lowers the baseline. A release done by recovery
		// leaves it where it was, so the gap it opens is visible as want > have.
		if userTeardown {
			sess.notifications.registered.Store(int64(len(sess.notifications.activeNotifications)))
		}
		deleted++
		// Debug per handle: routine teardown of an N-symbol subscription is not
		// worth N Info lines. The summary below is the Info-worthy event.
		sess.logger.Debug("batch deleted notification handle",
			"handle", h, "symbol", symbolName, "errorCode", uint32(codes[i]))
	}
	// Only a user deleting their last subscription releases the channel, so a
	// later Add may bring a different one. Internal cleanup is mid-recovery: the
	// same channel is about to be reused by the resubscribe.
	if userTeardown && len(sess.notifications.activeNotifications) == 0 {
		sess.notifications.notificationChannel = nil
	}
	remaining := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if deleted > 0 {
		sess.logger.Info("notifications deleted",
			"deleted", deleted, "requested", len(handles), "remaining", remaining)
	}
	return codes, rpcErr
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
			n := sess.notifications.orphanSamples.Add(1)
			if reportNow(&sess.notifications.orphanWarnNs, orphanReportInterval) {
				sess.logger.Warn("received notification for unknown handle", "handle", handle,
					"sinceLastReport", n,
					"detail", "a previous session's subscriptions are still registered on the PLC; deleting them")
				sess.notifications.orphanSamples.Store(0)
			} else {
				sess.logger.Debug("received notification for unknown handle", "handle", handle, "sinceLastReport", n)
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
		sess.logger.Warn("notification target symbol no longer in cache; skipping parse",
			"handle", handle, "symbol", fullName)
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
		sess.logger.Log(ctx, level, "error during parse of notification",
			"handle", handle, "symbol", fullName, "dataType", live.DataType, "error", err)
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
		updateStruct.Stale = &StaleInfo{Reason: reason}
	} else if sess.onlineChangeChecking() {
		updateStruct.Stale = &StaleInfo{Reason: ReasonOnlineChange}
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
			sess.logger.Error("notification send panicked — caller closed the update channel?",
				"handle", handle,
				"symbol", fullName,
				"panic", r)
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
		sess.logger.Warn("notification dropped (channel full, receiver too slow)",
			"handle", handle,
			"symbol", fullName)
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
	now := time.Now().UnixNano()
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
	return now-mgr.lastSubscribeNs.Load() < subscribeRaceWindow.Nanoseconds()
}

// subscribeInProgress reports whether a subscribe is in flight and has made
// progress within subscribeRaceMaxOpen, so a wedged one cannot block recovery.
func (sess *Session) subscribeInProgress() bool {
	newest, open := sess.notifications.newestOpenSubscribe()
	return open && time.Now().UnixNano()-newest < subscribeRaceMaxOpen.Nanoseconds()
}

// newestOpenSubscribe returns the start time of the most recently opened
// subscribe that has not closed yet. open is false when none are in flight.
func (m *notificationManager) newestOpenSubscribe() (int64, bool) {
	m.openMu.Lock()
	defer m.openMu.Unlock()
	newest := int64(0)
	for _, start := range m.openSubscribes {
		if start > newest {
			newest = start
		}
	}
	return newest, newest != 0
}

// subscribeProgress records that an open subscribe just completed an Add, which
// keeps a slow but working subscribe from being judged wedged.
func (sess *Session) subscribeProgress(tok subscribeToken) {
	mgr := sess.notifications
	mgr.openMu.Lock()
	defer mgr.openMu.Unlock()
	if _, open := mgr.openSubscribes[tok]; open {
		mgr.openSubscribes[tok] = time.Now().UnixNano()
	}
}

// beginSubscribe marks a subscribe in flight and returns the token that closes it;
// every call pairs with endSubscribe, which is why callers defer it at once. The
// token tracks each subscribe individually: one shared counter and timestamp were
// not atomic across goroutines, and the resulting "in flight but no clock" state
// suppressed the orphan reaper permanently.
func (sess *Session) beginSubscribe() subscribeToken {
	mgr := sess.notifications
	now := time.Now().UnixNano()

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
	mgr.lastSubscribeNs.Store(time.Now().UnixNano())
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
		sess.logger.Warn("early notification sample dropped (buffer full)",
			"handle", handle, "max_handles", earlySampleMaxHandles,
			"max_bytes", earlySampleMaxBytes, "held_bytes", held)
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
				sess.logger.Error("orphan delete goroutine panic recovered",
					"handle", handle, "panic", r)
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
			sess.logger.Warn("orphan delete RPC failed",
				"handle", handle, "error", err)
			return
		}
		// State the observation, not a guess at the cause. The old wording
		// claimed the handle "was leaked by a prior session/process" — during
		// the v2.2.0 subscribe-race regression it was saying that about
		// subscriptions this very session had created milliseconds earlier,
		// which sent the diagnosis in the wrong direction for months.
		// Rate-limited with a count: a reconnect leaves one orphan per handle, so
		// this arrives 40-odd at a time and one line per handle says nothing extra.
		d := sess.notifications.orphanDeletes.Add(1)
		if reportNow(&sess.notifications.orphanDeleteNs, orphanReportInterval) {
			sess.logger.Info("deleted a PLC notification handle this session does not own",
				"handle", handle, "deletedSinceLastReport", d,
				"hint", "usually a subscription left behind by an earlier process sharing this source NetID and port")
			sess.notifications.orphanDeletes.Store(0)
		} else {
			sess.logger.Debug("deleted a PLC notification handle this session does not own",
				"handle", handle, "deletedSinceLastReport", d)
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

// establishHeartbeat registers the internal cyclic notification, if enabled and not
// already present. Failing is not fatal: the session works, it just loses the
// ability to notice its subscriptions dying quietly. The error is returned so a
// caller can tell a PLC that refused from one that did not answer; most callers
// have nothing to do with it.
func (sess *Session) establishHeartbeat(ctx context.Context) error {
	// Same window as recoverDeadSubscriptions: registering a beat on a session that
	// has already released its PLC resources strands it.
	if sess.isClosed() || !sess.heartbeatEnabled() || sess.notifications.heartbeatHandle.Load() != 0 {
		return nil
	}
	c := sess.client.Load()
	if c == nil {
		return nil
	}
	// Cyclic, one byte, on the symbol-version group: runtime-served (so it dies
	// with the runtime's notification table, which is the event being detected),
	// present regardless of the caller's program, and its payload is the version.
	handle, err := c.AddDeviceNotification(ctx, uint32(GroupSymbolVersion), 0, 1,
		TransModeServerCycle, 0, sess.heartbeatCycle())
	if err != nil {
		// First failure is worth a Warn; the rest are Debug, because the watcher
		// retries on a cadence and a device that refuses cyclic notifications
		// altogether would otherwise produce one Warn per interval forever.
		msg := "could not establish the notification heartbeat; retrying, and until it succeeds a silent subscription death will go unnoticed"
		if sess.notifications.heartbeatEstablishFailures.Add(1) == 1 {
			sess.logger.Warn(msg, "error", err)
		} else {
			sess.logger.Debug(msg, "error", err)
		}
		// Start the watcher anyway. It used to run only after a SUCCESSFUL establish,
		// so a session whose first attempt failed had no watchdog for its entire life
		// — no retry, and a later silent death went unnoticed with one Warn as the
		// only trace. The watcher re-attempts the beat itself (see heartbeatWatch).
		sess.startHeartbeatWatch()
		return err
	}
	sess.notifications.heartbeatEstablishFailures.Store(0)
	// A handle that is already one of the caller's would make every sample for
	// that subscription look like a beat and be swallowed. No real PLC issues
	// duplicates, but the consequence is bad enough to check for.
	sess.notifications.lock.Lock()
	_, collides := sess.notifications.activeNotifications[handle]
	sess.notifications.lock.Unlock()
	if collides {
		sess.logger.Warn("PLC returned a heartbeat handle that is already in use by a subscription; not using it",
			"handle", handle)
		if derr := c.DeleteDeviceNotification(ctx, handle); derr != nil {
			sess.logger.Debug("releasing the colliding heartbeat handle failed", "error", derr)
		}
		// Same reason as the establish-failure path above: returning without a
		// watcher leaves this session with no watchdog for its entire life, so
		// nothing retries the beat and a later silent subscription death goes
		// unnoticed. The collision itself is transient — the next attempt asks the
		// PLC for a fresh handle.
		sess.startHeartbeatWatch()
		return nil
	}
	// CompareAndSwap, not Store: two concurrent first subscribes both see no
	// heartbeat, both register one, and the second Store would orphan the first —
	// a cyclic registration the PLC keeps pushing that belongs to nothing. The
	// loser deletes what it just created.
	if !sess.notifications.heartbeatHandle.CompareAndSwap(0, handle) {
		sess.logger.Debug("another subscribe established the heartbeat first; releasing this one", "handle", handle)
		if derr := c.DeleteDeviceNotification(ctx, handle); derr != nil {
			sess.logger.Debug("releasing the redundant heartbeat handle failed", "handle", handle, "error", derr)
		}
		return nil
	}
	sess.logger.Debug("notification heartbeat established", "handle", handle, "cycle", sess.heartbeatCycle())
	sess.startHeartbeatWatch()
	return nil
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
	if changed {
		sess.cache.symbolVersion = v
	}
	return known, changed
}

// startHeartbeatWatch runs the watcher once per session.
func (sess *Session) startHeartbeatWatch() {
	sess.heartbeatOnce.Do(func() {
		// Through the admission gate, not a bare Add: Close now waits this group, so
		// a raw Add is the same TOCTOU spawnMu exists to close. establishHeartbeat
		// runs on a USER goroutine and does a full PLC round-trip between its
		// isClosed() check and this call, which is plenty of room for Close to
		// complete its own Wait — and an Add landing after that is documented
		// WaitGroup misuse, i.e. a process-level panic.
		if !sess.trackGoroutineOn(&sess.heartbeatWG, sess.heartbeatWatch) {
			sess.logger.Debug("not starting the heartbeat watch: the session is closed")
		}
	})
}

// probeWithHeartbeat drops the subscriptions and registers only the heartbeat, so
// a PLC that keeps losing them is checked with one Add instead of one per symbol.
func (sess *Session) probeWithHeartbeat() recoveryOutcome {
	if !sess.admitBackgroundWork() {
		return recoveryFailed
	}
	if state, known := sess.knownRuntimeState(); known && runtimeDefinitelyNotServing(state) {
		return recoveryDeferred
	}
	ctx := sess.currentLifecycleCtx()
	sess.notifications.resubscribeMu.Lock()
	defer sess.notifications.resubscribeMu.Unlock()
	stale := sess.takeNotificationHandles(true)
	sess.releaseNotificationHandles(ctx, stale, "dead subscriptions before checking with the heartbeat alone")
	if err := sess.establishHeartbeat(ctx); err != nil {
		sess.logger.Debug("heartbeat-only check could not register the beat", "error", err)
		return recoveryFailed
	}
	sess.rewatchOnlineChanges(ctx)
	return recoveryDone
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
	sess.logger.Log(context.Background(), level,
		"the PLC keeps dropping the subscriptions soon after each re-subscribe; it cannot carry this notification load",
		"recoveries", failures, "maxRetryInterval", sess.recoveryBackoffCeiling(failures),
		"detail", "subscribe to fewer symbols, to structs or arrays instead of their members, use a longer CycleTime, or poll with ReadMultipleSymbols")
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

func (r *recoveryStreak) reset() { r.failures, r.healthy, r.stable = 0, 0, false }

// needsSlowStart reports whether the next recovery should ramp the subscriptions
// back in chunks: they have not held since the last (re)subscribe, so the PLC
// may not carry them all, and re-adding everything at once filled a CX7000's
// router in tests.
func (r *recoveryStreak) needsSlowStart() bool { return !r.stable }

// recoveryMode chooses how recoverDeadSubscriptions brings subscriptions back.
type recoveryMode int

const (
	// recoverAll releases every handle and re-adds everything at once.
	recoverAll recoveryMode = iota + 1
	// recoverRampAll releases every handle and ramps them back in chunks.
	recoverRampAll
	// recoverRampMissing keeps the live subscriptions and ramps in the missing.
	recoverRampMissing
)

// recoveryModeFor picks the mode for a recovery: at once after a stable stretch
// or when the runtime left RUN (the loss is explained, not an overload),
// otherwise a ramp, keeping live subscriptions when some still deliver.
func recoveryModeFor(r *recoveryStreak, someLive, runtimeRestarted bool) recoveryMode {
	switch {
	case !r.needsSlowStart() || runtimeRestarted:
		return recoverAll
	case someLive:
		return recoverRampMissing
	default:
		return recoverRampAll
	}
}

// heartbeatWatch re-subscribes when the beats stop. Retrying matters as much as
// detecting: in CONFIG the re-subscribe cannot succeed, and the watcher keeps
// trying so the session recovers by itself once the runtime serves again.
//
// On a leash, though: uncapped it produced 1468 silence warnings in one run, 28%
// of the log. A closed transport was treated like a PLC in CONFIG, failures slowed
// nothing down, and each attempt re-queued every config.
func (sess *Session) heartbeatWatch() {
	// No Done here: trackGoroutineOn owns the Add and the Done.
	cycle := sess.heartbeatCycle()
	// lastBeats/quietTicks are the whole state of the detector: how many beats had
	// arrived at the previous tick, and how many ticks have passed with none.
	var lastBeats uint64
	quietTicks := 0
	// lastGen is the connected generation this detector state belongs to. A
	// reconnect deletes and re-adds every subscription and registers a fresh beat,
	// so a count carried across the gap is about handles that no longer exist.
	lastGen := sess.connectedGen()
	ticker := time.NewTicker(cycle)
	defer ticker.Stop()

	// streak backs the retry off and keeps the log to one line per episode.
	// Goroutine-local: this is the only writer.
	streak := recoveryStreak{stableTicks: 2 * sess.heartbeatAllowedMisses()}
	// Frames seen when the last silent window opened, and how many windows have
	// passed without that number moving. A PLC that answers -- even to refuse --
	// moves it, which is the whole discriminator: anything arriving means the link
	// works and the subscriptions are worth retrying. Nothing arriving is the only
	// evidence about the transport, and it cannot be misread the way an error can.
	framesAtWindow := uint64(0)
	framelessWindows := 0
	// Ticks since the subscription gap was last acted on. Separate from quietTicks,
	// which a beat resets.
	gapTicks := 0
	// Delivery-rate check: samples per handle at the last check, every rateEvery ticks.
	rateEvery := max(1, int(deliveryCheckWindow/cycle))
	rateTicks := 0
	var rateSnap map[*symbolRate]uint64
	// Router watch while subscriptions run, every routerEvery ticks.
	routerEvery := max(1, int(routerWatchEvery/cycle))
	routerTicks := 0
	var routerReadings routerWatch
	// Opt-in task monitor: task statistics at the last check, every taskEvery ticks.
	taskEvery := max(1, int(sess.taskMonitorInterval/cycle))
	taskTicks := 0
	var taskSnap map[int]taskStat
	// silentWindows counts consecutive silent windows, for
	// HeartbeatRecoveryConfirm. Reset whenever a beat arrives or a recovery runs,
	// so "2" always means two in a row rather than two ever.
	silentWindows := 0
	// probing: only the heartbeat is registered until beats flow again.
	probing := false
	var lastFull time.Duration // monoNow() of the last full re-subscribe
	beatTries := 0             // failed attempts to register the heartbeat itself

	for {
		select {
		case <-sess.lifecycle.closedCh:
			return
		case <-ticker.C:
		}
		// A completed reconnect restarts the detector: otherwise a session that
		// dropped one tick short of the threshold fired recovery on its first
		// Connected tick, re-adding every handle the reconnect had just registered.
		// Strictly conservative -- it can only delay a recovery, and a frozen-but-
		// alive PLC does not reconnect, so its generation never moves.
		if gen := sess.connectedGen(); gen != lastGen {
			lastGen = gen
			// The beat counter is monotonic across reconnects, so re-read it rather
			// than leaving a pre-drop value that would read as a fresh beat.
			lastBeats = sess.notifications.heartbeatBeats.Load()
			quietTicks = 0
			// Also the backoff: the reconnect resubscribed everything, so how hard
			// recovery was on the previous transport says nothing about this one, and
			// an inflated window delays detection of a genuinely dead new set by up
			// to maxHeartbeatRecoveryBackoff. A PLC that flaps faster than the window
			// therefore regains the un-backed-off rate on each reconnect; that is
			// bounded by reconnectSleep, not by this counter.
			streak.reset()
			probing, beatTries = false, 0
			rateTicks, rateSnap = 0, nil
			taskTicks, taskSnap = 0, nil
		}
		// Connected, not merely "not disconnected": dialAndStart clears the flag
		// before the route, reload and resubscribe steps, so a reconnect's tail
		// looks live and ticking through it churns handles it is still restoring.
		// No reset here -- every path back to Connected bumps the generation above,
		// and resetting per non-Connected tick is the masking bug from the other side.
		if sess.lifecycle.state.load() != SessionStateConnected {
			continue // a drop has its own recovery path; do not compete with it
		}
		// A transport that is gone cannot carry a re-subscribe, and getting it back
		// is the reconnect path's job, not ours. Without this the watcher spun at
		// the heartbeat interval for the life of the process on any session whose
		// client died while the FSM still said Connected.
		if c := sess.client.Load(); c == nil || (c.ctx != nil && c.ctx.Err() != nil) {
			continue
		}
		sess.notifications.lock.Lock()
		active := len(sess.notifications.activeNotifications)
		wanted := len(sess.notifications.pending)
		// Under the same lock as active, not re-read later: every writer updates
		// the map and this counter together while holding it, so reading them a
		// lock apart can pair a fresh registered with a stale active, and a reconnect
		// committing a batch in between then looks like a full gap.
		registered := int(sess.notifications.registered.Load())
		sess.notifications.lock.Unlock()
		if wanted == 0 && active == 0 {
			continue // the caller has asked for nothing; nothing to protect
		}
		// A subscribe in flight owns the subscription set; recovering under it
		// re-subscribed a half-registered batch. Restart the detector instead.
		if sess.subscribeInProgress() {
			lastBeats = sess.notifications.heartbeatBeats.Load()
			quietTicks, gapTicks = 0, 0
			continue
		}
		if rateTicks++; rateTicks >= rateEvery {
			rateTicks = 0
			rateSnap = sess.checkDeliveryRates(rateSnap, time.Duration(rateEvery)*cycle)
		}
		if routerTicks++; routerTicks >= routerEvery {
			routerTicks = 0
			sess.watchRouter(sess.currentLifecycleCtx(), &routerReadings)
		}
		// Subscriptions can die while the beat keeps arriving, and silence is the
		// only other trigger for recovery. Read the beat once and share it with the
		// silence check: the gap branch must not fire on a dead beat.
		beats := sess.notifications.heartbeatBeats.Load()
		beatArrived := beats != lastBeats
		// Its reads would only time out on a silent PLC and hold up the silence
		// check, so a due check waits for a tick that saw a beat.
		if sess.taskMonitorInterval > 0 {
			if taskTicks++; taskTicks >= taskEvery && beatArrived {
				taskTicks = 0
				taskSnap = sess.checkTasks(taskSnap)
			}
		}

		gapTicks++
		if registered > active && !probing {
			// Count the gap regardless, act only on a tick that saw a beat: the
			// ticker runs at the beat's period, so gating the count on beatArrived
			// lets jitter reset it before it ever reaches allowed.
			if beatArrived {
				allowed := heartbeatAllowedTicks(sess.heartbeatAllowedMisses(), streak.failures, cycle, sess.recoveryBackoffCeiling(streak.failures))
				if gapTicks >= allowed {
					gapTicks = 0
					sess.logger.Error("subscriptions are missing; recovering",
						"want", registered, "have", active,
						"detail", "the beat is arriving, so silence would never have revealed this")
					// Runtime not serving yet (deferred): wait, exactly as the silence path does.
					if sess.recoverDeadSubscriptions(recoveryModeFor(&streak, active > 0, sess.runtimeLeftRun.Load())) != recoveryDeferred {
						streak.attempt()
					}
					// This tick saw a beat, so record it exactly as the silence check
					// would have. Skipping it leaves lastBeats stale, and beatArrived
					// then stays true for ever -- including after the beat dies.
					lastBeats = beats
					quietTicks = 0
					continue
				}
			}
		} else {
			gapTicks = 0
		}
		// Silence measured in ticks of this ticker, not in wall-clock time: the
		// ticker is monotonic, so a clock step cannot make a healthy session look
		// dead (or a dead one look healthy). See notificationManager.heartbeatBeats.
		if beatArrived {
			lastBeats = beats
			quietTicks = 0
			// A beat is proof of life, so a previously-observed silent window no
			// longer counts toward Confirm's two-in-a-row.
			silentWindows = 0
			beatTries = 0
			// The heartbeat alone is back: re-subscribe everything, once the backoff
			// for re-subscribes that held only briefly has passed.
			if probing {
				gate := time.Duration(heartbeatAllowedTicks(sess.heartbeatAllowedMisses(), streak.failures, cycle, sess.recoveryBackoffCeiling(streak.failures))) * cycle
				if monoNow()-lastFull >= gate {
					switch sess.recoverDeadSubscriptions(recoveryModeFor(&streak, false, sess.runtimeLeftRun.Load())) {
					case recoveryDone:
						probing = false
						streak.attempt()
						sess.warnIfFlapping(streak.failures)
						lastFull = monoNow()
					case recoveryOverloaded:
						streak.attempt()
						sess.warnIfFlapping(streak.failures)
						lastFull = monoNow()
					case recoveryDeferred:
					default:
						lastFull = monoNow() // refused although beats flow: wait a gate
					}
				}
				continue
			}
			// The beat proves the table delivers, not that every subscription does:
			// a cyclic one silent far past its cycle has died on its own.
			floor := time.Duration(heartbeatAllowedTicks(sess.heartbeatAllowedMisses(), streak.failures, cycle, sess.recoveryBackoffCeiling(streak.failures))) * cycle
			if stalled, example := sess.stalledSubscriptions(floor); len(stalled) > 0 {
				streak.unhealthyTick()
				sess.handleStalled(stalled, example, &streak)
				continue
			}
			// The failure counter clears only after a stable stretch: a PLC that
			// serves a beat or two after each re-subscribe and dies again is flapping.
			if registered <= active {
				streak.healthyTick()
			} else {
				streak.unhealthyTick()
			}
			continue
		}
		quietTicks++
		streak.unhealthyTick()
		// One decision for every path reaching a silent window: has any frame arrived
		// since the last one? Attempts that keep failing are evidence about the link,
		// not the subscriptions. Spawned, not inline: this runs on the heartbeat
		// watcher and Close waits heartbeatWG.
		escalate := func() {
			frames := uint64(0)
			if c := sess.client.Load(); c != nil {
				frames = c.framesSeen()
			}
			if frames != framesAtWindow {
				framesAtWindow = frames
				framelessWindows = 0
				return
			}
			framelessWindows++
			if framelessWindows < heartbeatFailuresBeforeReconnect {
				return
			}
			sess.logger.Error("no frame has arrived on either socket; treating the transport as dead and reconnecting",
				"windows", framelessWindows, "framesSeen", frames,
				"detail", "re-subscribing cannot fix a link that is gone, and retrying on it keeps TCP from noticing")
			framelessWindows = 0
			go sess.triggerReconnect()
		}
		// The base window: after a failed re-subscribe a silence costs one cheap check,
		// so detection need not slow down; only registering the beat itself backs off.
		allowed := sess.heartbeatAllowedMisses()
		if sess.notifications.heartbeatHandle.Load() == 0 {
			allowed = heartbeatAllowedTicks(allowed, beatTries, cycle, sess.recoveryBackoffCeiling(0))
		}
		if quietTicks < allowed {
			continue
		}
		// No beat registered at all: re-attempt that first. It is the cheap
		// explanation for silence — one Add, versus tearing down and re-subscribing
		// everything — and it is the only way a session whose first attempt failed
		// ever gets a watchdog. Only if the beat is in place does continued silence
		// mean the subscriptions are dead.
		if sess.notifications.heartbeatHandle.Load() == 0 {
			quietTicks = 0
			// Counted so the interval grows: a device that refuses cyclic notifications
			// outright would otherwise get a round-trip every `allowed` ticks forever.
			beatTries++
			ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), cycle)
			_ = sess.establishHeartbeat(ctx)
			cancel()
			// Checked here too, not only after a recovery: recoverDeadSubscriptions
			// releases the heartbeat handle, so once one attempt has failed the loop
			// lives in this branch and never reaches the recovery path again.
			escalate() // the watcher outlives any reconnect it starts
			continue
		}
		quietTicks = 0

		// One Error per episode, because nothing is being delivered and a
		// notification session loses the samples in the window. Repeats go to Debug:
		// the operator needs to know the subscriptions died, not to be told again
		// every interval until they recover.
		msg := "no notification heartbeat within the allowed window; treating this session's subscriptions as dead and re-subscribing"
		args := []any{
			"cycle", cycle, "missedTicks", allowed,
			// Wall clock, so only ever informational — the decision above is made in
			// ticks. A stepped clock makes this number odd, not the outcome wrong.
			"silentForApprox", time.Duration(allowed) * cycle,
			"detail", "a runtime restart or CONFIG toggle stops delivery without dropping the connection, " +
				"changing the symbol version or reporting an error",
		}
		if streak.failures == 0 {
			sess.logger.Error(msg, args...)
		} else {
			sess.logger.Debug(msg, append(args, "retry", streak.failures)...)
		}

		switch mode := sess.heartbeatRecoveryMode(); mode {
		case HeartbeatRecoveryConfirm:
			// One silent window is not evidence enough for this caller: require a
			// second consecutive one before churning every handle. silentWindows is
			// reset by any beat arriving (quietTicks going back to zero above resets
			// the tick count; this counter is reset on recovery and on a beat below),
			// so two here means two in a row.
			silentWindows++
			if silentWindows < 2 {
				sess.logger.Info("heartbeat silent, waiting for a second window before re-subscribing",
					"mode", mode.String(), "window", 1)
				continue
			}
			silentWindows = 0
		case HeartbeatRecoveryObserve:
			// Report and do nothing. The consumer owns the decision; churning 41
			// handles under a caller that would rather rebuild the session is the
			// thing this mode exists to avoid.
			if streak.failures == 0 {
				sess.logger.Error("heartbeat silent; not re-subscribing (WithHeartbeatRecovery(Observe))",
					"detail", "this session's subscriptions are dead until the consumer rebuilds it")
				// Spawned, never called inline: Close waits heartbeatWG, and this
				// runs ON the heartbeat watcher, so a callback that rebuilds the
				// session by calling Close would deadlock against the goroutine it
				// is running in. Rebuilding is precisely what this mode is for.
				// Matches every other versionCallback site.
				if cb := sess.versionCallback; cb != nil {
					go cb(ReasonHeartbeatSilent)
				}
			}
			streak.attempt()
			continue
		default:
			silentWindows = 0
		}

		// A re-subscribe that was refused or did not hold: check with the heartbeat
		// alone, and re-subscribe everything once beats flow again (see probing).
		if probing || streak.failures > 0 {
			if sess.probeWithHeartbeat() != recoveryDeferred {
				probing = true
			}
			escalate()
			continue
		}
		switch sess.recoverDeadSubscriptions(recoveryModeFor(&streak, false, sess.runtimeLeftRun.Load())) {
		case recoveryDone:
			streak.attempt()
			lastFull = monoNow()
			sess.warnIfFlapping(streak.failures)
		case recoveryOverloaded:
			streak.attempt()
			lastFull = monoNow()
			sess.warnIfFlapping(streak.failures)
			probing = true
		case recoveryDeferred:
			// Nothing was attempted, so this says nothing about how hard recovery is.
			// Counting it doubled the wait every window while a runtime sat in CONFIG,
			// so by the time it returned to RUN the next attempt was minutes out —
			// measured on 192.168.3.118, which never recovered inside a 2 minute grace.
		default:
			// Refused: the PLC is not serving, so wait for its beats before trying
			// everything again. Not a flap, so it does not lengthen the backoff.
			probing = true
			escalate()
		}
	}
}

// recoverDeadSubscriptions releases what the PLC may still hold and re-subscribes
// from the stored configs, then re-establishes the heartbeat.
//
// Reports the outcome so the watcher can tell the three cases apart: recovered,
// failed (back off), and deferred because the runtime is not serving (do not back
// off — nothing was attempted, and the state poll will say when to try again).
type recoveryOutcome int

const (
	recoveryFailed recoveryOutcome = iota
	recoveryDone
	recoveryDeferred
	// recoveryOverloaded: a ramp could not keep even its smallest step; the PLC
	// does not carry the load, so the watcher backs off as from a flap.
	recoveryOverloaded
)

func (sess *Session) recoverDeadSubscriptions(mode recoveryMode) recoveryOutcome {
	// Atomic with markClosed, not a bare check, which heartbeatWatch's own is: Close
	// releases the PLC resources BEFORE cancelling the context, so a recovery
	// entering that window still has a live transport and registers handles after
	// the release meant to be terminal -- nobody will ever delete them.
	if !sess.admitBackgroundWork() {
		sess.logger.Debug("skipping subscription recovery: the session is closed")
		return recoveryFailed
	}
	// Before touching anything: a runtime that is not serving cannot accept a
	// re-subscribe, so releasing the handles and attempting one only to fail is pure
	// churn — and the attempt used to be counted as a failure, which doubled the
	// backoff every window. On hardware that meant the session was minutes away from
	// its next try by the time the runtime came back.
	if state, known := sess.knownRuntimeState(); known && runtimeDefinitelyNotServing(state) {
		sess.logger.Info("re-subscribe deferred: the PLC runtime is not in RUN",
			"state", uint16(state))
		return recoveryDeferred
	}

	ctx := sess.currentLifecycleCtx()

	// Held across the whole sequence below — snapshot the intent, try, restore on
	// failure — so no other re-subscribe can run between the snapshot and the
	// restore. Serialising only the attempt would still let a reconnect's
	// re-subscribe read the intent this one has already cleared.
	sess.notifications.resubscribeMu.Lock()
	defer sess.notifications.resubscribeMu.Unlock()

	// The transport is alive here — only the PLC's notification table died — so
	// quiesce dispatch. Takes the old heartbeat with it, so a stale handle cannot
	// be mistaken for a beat once a new one is registered, and so
	// establishHeartbeat below is not a no-op.
	//
	// bestEffortDeleteNotifications runs with userTeardown=false, so
	// notificationChannel survives for the resubscribe that follows.
	if mode != recoverRampMissing {
		stale := sess.takeNotificationHandles(true)
		sess.releaseNotificationHandles(ctx, stale, "dead subscriptions before re-subscribing")
	}

	// Snapshot the caller's intent before trying. resubscribeNotifications treats
	// a failed attempt as one of a bounded number of retries and drops the config
	// after three — which is right for a reconnect, and wrong here: while the PLC
	// is in CONFIG every attempt fails, and burning the budget threw away
	// subscriptions the caller never cancelled. Measured on hardware: three
	// refusals and the session was silent for good.
	sess.notifications.lock.Lock()
	intent := make([]pendingNotification, len(sess.notifications.pending))
	copy(intent, sess.notifications.pending)
	channel := sess.notifications.notificationChannel
	sess.notifications.lock.Unlock()

	restoreIntent := func() {
		sess.notifications.lock.Lock()
		// Merge, not overwrite: a subscribe that landed while this attempt was in
		// flight must not be erased by a snapshot taken before it existed.
		sess.notifications.restoreConfigs(intent)
		if sess.notifications.notificationChannel == nil {
			sess.notifications.notificationChannel = channel
		}
		sess.notifications.lock.Unlock()
	}

	if mode != recoverAll {
		live, wanted, stopped := sess.rampSubscriptionsLocked(ctx)
		restoreIntent()
		if live == 0 && wanted > 0 {
			sess.logger.Error("the PLC carried none of the subscriptions, not even the smallest step of the ramp; keeping them on file and retrying later",
				"configs", wanted,
				"detail", "the PLC stops delivering as soon as subscriptions are added. Subscribe fewer symbols, use a longer CycleTime, set a MaxDelay, or poll")
			return recoveryOverloaded
		}
		if stopped {
			level := slog.LevelDebug
			if sess.warnOncePerConnection("rampStopped") {
				level = slog.LevelError
			}
			sess.logger.Log(ctx, level, "the PLC carries only part of the subscriptions; the rest stay wanted and are retried later",
				"live", live, "wanted", wanted,
				"detail", "after the last chunk added, the PLC stopped delivering or its router fell below the reserve. Subscribe fewer symbols, use a longer CycleTime, set a MaxDelay, or poll")
		}
		sess.rewatchOnlineChanges(ctx)
		sess.notifications.lock.Lock()
		sess.notifications.raiseRegistered()
		sess.notifications.lock.Unlock()
		sess.logger.Info("subscriptions re-established in steps after the heartbeat stopped", "live", live, "wanted", wanted)
		return recoveryDone
	}
	// A recovery at once means the set had held or the runtime restarted: what
	// earlier ramps learned about collapses no longer applies.
	sess.lastRampLive, sess.rampCollapseAt = 0, 0
	if err := sess.resubscribeNotificationsLocked(); err != nil {
		restoreIntent()
		if errors.Is(err, ErrRuntimeNotRunning) {
			// The gate refused mid-flight: the runtime stopped serving between the
			// check above and the attempt. Deferred, not failed.
			sess.logger.Info("re-subscribe deferred: the PLC runtime stopped serving", "error", err)
			return recoveryDeferred
		}
		sess.logger.Error("re-subscribe after a heartbeat timeout failed; keeping the subscriptions on file and retrying in the next window",
			"error", err, "configs", len(intent))
		return recoveryFailed
	}
	// A "successful" resubscribe that bound nothing is the CONFIG case: the PLC
	// refused every item. Same treatment — keep the intent, try again later.
	sess.notifications.lock.Lock()
	bound := len(sess.notifications.activeNotifications)
	sess.notifications.lock.Unlock()
	if bound == 0 && len(intent) > 0 {
		restoreIntent()
		sess.logger.Error("re-subscribe bound nothing (PLC not serving yet); keeping the subscriptions on file and retrying in the next window",
			"configs", len(intent))
		return recoveryFailed
	}
	_ = sess.establishHeartbeat(ctx)
	sess.rewatchOnlineChanges(ctx)
	sess.notifications.lock.Lock()
	sess.notifications.raiseRegistered()
	sess.notifications.lock.Unlock()
	sess.runtimeLeftRun.Store(false)
	sess.logger.Info("subscriptions re-established after the heartbeat stopped")
	return recoveryDone
}
