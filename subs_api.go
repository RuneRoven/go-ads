package ads

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
)

// restoreBudget is how long a reconnect waits for its subscriptions; past it
// the session is ready and the rest are restored behind it.
const restoreBudget = time.Minute

// AddSymbolNotification subscribes one symbol; it stays requested, and retried,
// until deleted or Close. Keep updateReceiver open while any is active.
func (sess *Session) AddSymbolNotification(ctx context.Context, symbolName string, maxDelay time.Duration, cycleTime time.Duration, transMode TransMode, updateReceiver chan *Update) (uint32, error) {
	cfg := NotificationConfig{SymbolName: symbolName, MaxDelay: maxDelay, CycleTime: cycleTime, TransmissionMode: transMode}
	res, err := sess.AddSymbolNotifications(ctx, []NotificationConfig{cfg}, updateReceiver)
	switch {
	case err != nil:
		return 0, err
	case len(res) != 1:
		return 0, newError(CodeInternalInvariant, "AddSymbolNotification", fmt.Errorf("%d results for one symbol", len(res)))
	case res[0].Skipped != nil:
		return 0, res[0].Skipped
	case res[0].Error != ReturnCodeNoErrors:
		return 0, fmt.Errorf("notification for %q: %w", symbolName, res[0].Error)
	default:
		return res[0].Handle, nil
	}
}

// AddSymbolNotifications subscribes several symbols, results parallel to configs
// (Skipped: not bound; else Error is the PLC's verdict). See README for retries.
func (sess *Session) AddSymbolNotifications(ctx context.Context, configs []NotificationConfig, ch chan *Update) ([]SumNotificationResult, error) {
	if len(configs) == 0 {
		return nil, nil
	}
	out := make([]SumNotificationResult, len(configs))
	seen := make(map[string]bool, len(configs))
	order := sess.largestFirst(ctx, configs)
	send := make([]NotificationConfig, 0, len(configs))
	index := make([]int, 0, len(configs))
	for _, i := range order {
		key := symbolKey(configs[i].SymbolName)
		if seen[key] {
			out[i].Skipped = newError(CodeNotifDuplicate, "", fmt.Errorf("symbol %q duplicated within the batch", configs[i].SymbolName))
			continue
		}
		seen[key] = true
		send, index = append(send, configs[i]), append(index, i)
	}
	rep, err := sess.subsRequest(ctx, shellMsg{subs: &subsEvent{Kind: subsKindAdd, Configs: send}, ch: ch})
	if err != nil {
		return nil, err
	}
	if rep.Err != nil {
		return nil, rep.Err
	}
	for j, r := range rep.Results {
		if j < len(index) {
			out[index[j]] = r
		}
	}
	return out, nil
}

// DeleteDeviceNotification ends the subscription AddSymbolNotification numbered
// handle, valid across recoveries; any other number is deleted on the PLC as is.
func (sess *Session) DeleteDeviceNotification(ctx context.Context, handle uint32) error {
	codes, err := sess.SumDeleteDeviceNotification(ctx, []uint32{handle})
	if err != nil {
		return err
	}
	if len(codes) == 1 {
		return deleteError(codes[0])
	}
	return nil
}

// SumDeleteDeviceNotification ends the subscriptions named by handles and
// returns the PLC's answer per handle.
func (sess *Session) SumDeleteDeviceNotification(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	if len(handles) == 0 {
		return nil, nil
	}
	rep, err := sess.subsRequest(ctx, shellMsg{subs: &subsEvent{Kind: subsKindDelete, Handles: append([]uint32(nil), handles...)}})
	if err != nil {
		return nil, err
	}
	return rep.Codes, rep.Err
}

// deleteError turns the PLC's answer to a delete into the caller's error.
func deleteError(code ReturnCode) error {
	switch code {
	case ReturnCodeNoErrors:
		return nil
	case ReturnCodeDeviceClientUnknown:
		return newError(CodeNotifClientUnknown, "DeleteDeviceNotification", code)
	default:
		return newError(CodeNotifReleaseFailed, "DeleteDeviceNotification", code)
	}
}

// subsRequest hands a caller's add or delete to the subs table and waits for
// its answer. A caller that stops waiting keeps what was accepted.
func (sess *Session) subsRequest(ctx context.Context, msg shellMsg) (actReply, error) {
	if sess.isClosed() {
		return actReply{}, errSessionClosed
	}
	sh := sess.startShell()
	if sh == nil {
		return actReply{}, errSessionClosed
	}
	msg.subs.ReqID = sess.nextReq.Add(1)
	msg.reply = make(chan actReply, 1)
	if !sh.send(msg) {
		return actReply{}, errSessionClosed
	}
	select {
	case r := <-msg.reply:
		return r, nil
	case <-ctx.Done():
		sh.postAsync(shellMsg{subs: &subsEvent{Kind: subsKindCancel, ReqID: msg.subs.ReqID}})
		return actReply{}, ctx.Err()
	case <-sh.done:
		return actReply{}, errSessionClosed
	}
}

// restoreSubscriptions starts a pass on a new connection and waits for it; out
// of RUN it refuses, so the reconnect waits for RUN without spending an attempt.
func (sess *Session) restoreSubscriptions() error {
	if sess.subsRequested.Load() > 0 {
		if err := sess.requireRunningRuntime("restoring subscriptions"); err != nil {
			return err
		}
	}
	return sess.postSettled(sess.startShell(), subsEvent{Kind: subsKindRestore, Gen: sess.subsGen.Add(1)})
}

// postSettled hands ev to subs and waits until subs settles, at most
// restoreBudget; past it the rest is done behind the caller.
func (sess *Session) postSettled(sh *shell, ev subsEvent) error {
	if sh == nil {
		return errSessionClosed
	}
	settle := make(chan struct{})
	if !sh.send(shellMsg{subs: &ev, settle: settle}) {
		return errSessionClosed
	}
	budget := time.NewTimer(restoreBudget)
	defer budget.Stop()
	select {
	case <-settle:
	case <-budget.C:
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSessionRestoreSlow, nil,
			"subscriptions are still being restored; the session is ready and the rest follow", "budget", restoreBudget)
	case <-sh.done:
		return errSessionClosed
	}
	return nil
}

// suspendSubscriptions parks the subscriptions for the next connection: what
// the PLC may still hold is deleted before the next pass adds anything.
func (sess *Session) suspendSubscriptions() {
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{subs: &subsEvent{Kind: subsKindSuspend}})
	}
}

// subscriptionsChanged hands the keys an online change moved to subs and waits
// for them to be added again; nil keys with all set means every subscription.
func (sess *Session) subscriptionsChanged(keys []subKey, all bool) {
	if sh := sess.sh.Load(); sh != nil {
		_ = sess.postSettled(sh, subsEvent{Kind: subsKindChanged, Keys: keys, All: all})
	}
}

// requestedNames lists the symbols the caller subscribed and has not deleted.
func (sess *Session) requestedNames() []string {
	sh := sess.sh.Load()
	if sh == nil {
		return nil
	}
	var names []string
	sh.postWait(shellMsg{do: func(sh *shell) {
		for _, r := range sh.subs.requested {
			names = append(names, r.cfg.SymbolName)
		}
	}})
	return names
}

// addOnPLC adds configs on the PLC in one round-trip and posts each outcome as
// it arrives; a non-nil error means the rest were not attempted.
func (sess *Session) addOnPLC(ctx context.Context, configs []NotificationConfig, post func(key subKey, h uint32, err error, item resolvedItem)) error {
	if err := sess.requireRunningRuntime("AddSymbolNotifications"); err != nil {
		return err
	}
	if err := sess.requireClient(); err != nil {
		return err
	}
	type pending struct {
		cfg  NotificationConfig
		key  subKey
		item resolvedItem
	}
	names := make([]string, len(configs))
	for i, c := range configs {
		names[i] = c.SymbolName
	}
	sess.prefetchHandles(ctx, names)
	var todo []pending
	var requests []SumNotificationRequest
	var checks []notifRequest
	var fallbacks int
	var firstFallback string
	for _, cfg := range configs {
		key := subKey(symbolKey(cfg.SymbolName))
		sym, err := sess.getSymbol(ctx, cfg.SymbolName)
		if err != nil && !isDeviceVerdict(err) && ctx.Err() == nil {
			// A timeout says nothing about the symbol: ask once more.
			sym, err = sess.getSymbol(ctx, cfg.SymbolName)
			if isUnservedError(err) {
				return newError(CodeNotifAddTransportFailed, "", fmt.Errorf("the PLC answers no symbol lookup (%v)", err)) //nolint:errorlint // not a timeout to retry on
			}
		}
		if err != nil {
			sess.logger.Debug("error getting symbol for batch notification", "error", err, "symbol", cfg.SymbolName)
			post(key, 0, fmt.Errorf("resolve symbol %q: %w", cfg.SymbolName, err), resolvedItem{})
			continue
		}
		// A reload zeroes handles under the cache lock; read them the same way.
		sess.cache.lock.Lock()
		handle, length, ctxMask := sym.Handle, sym.Length, sym.ContextMask
		sess.cache.lock.Unlock()
		if handle == 0 {
			post(key, 0, fmt.Errorf("resolve symbol %q: its handle was dropped by a reload", cfg.SymbolName), resolvedItem{})
			continue
		}
		mode, cycleField, ctxNo := sess.inContextField(ctx, cfg.TransmissionMode, ctxMask, cfg.CycleTime)
		if mode != cfg.TransmissionMode {
			if fallbacks == 0 {
				firstFallback = cfg.SymbolName
			}
			fallbacks++
			sess.logger.Debug(inContextFallbackMsg, "symbol", cfg.SymbolName, "requested", cfg.TransmissionMode.String(),
				"using", mode.String(), "cycleTime", cfg.CycleTime)
		}
		sess.noteInContextTask(ctx, cfg.SymbolName, ctxMask, mode, ctxNo)
		req := notifRequest{mode: mode, cycle: cfg.CycleTime, maxDelay: cfg.MaxDelay, ctxMask: ctxNo, name: cfg.SymbolName}
		checks = append(checks, req)
		todo = append(todo, pending{cfg: cfg, key: key, item: resolvedItem{sym: sym, expected: sess.expectedInterval(req)}})
		requests = append(requests, SumNotificationRequest{
			Group: uint32(GroupSymbolValueByHandle), Offset: handle, Length: length,
			TransmissionMode: mode, MaxDelay: cfg.MaxDelay, CycleTime: cycleField,
		})
	}
	if fallbacks > 0 {
		logCode(ctx, sess.logger, sess.gate.once(0, "inContextFallback", slog.LevelWarn), CodeNotifInContextFallback, nil, "in-context mode not possible for some symbols, falling back to the plain mode: they have no task context and no task runs at their CycleTime; taskCycles lists the CycleTimes that select a task, each symbol is logged at Debug",
			"symbols", fallbacks, "first", firstFallback, "taskCycles", sess.taskCycles(ctx))
	}
	if len(requests) == 0 {
		return nil
	}
	if keep, why := sess.routerBudget(ctx, requests); keep < len(requests) {
		for _, p := range todo[keep:] {
			post(p.key, 0, fmt.Errorf("symbol %q: %w", p.cfg.SymbolName, why), resolvedItem{})
		}
		todo, requests, checks = todo[:keep], requests[:keep], checks[:keep]
		if keep == 0 {
			return nil
		}
	}
	sess.checkNotificationCycles(ctx, checks)

	// The window opens before the add: a handle streams as soon as the PLC made
	// it, and its first sample may come before the bind.
	tok := sess.beginSubscribe()
	var bound []uint32
	defer func() { sess.endSubscribe(ctx, tok, bound) }()
	// Refusals log one line per chunk; each symbol is at Debug.
	var refused refusalTally
	defer refused.log(ctx, sess.logger)
	onItem := func(i int, r SumNotificationResult) {
		sess.subscribeProgress(tok)
		if i < 0 || i >= len(todo) {
			logCode(ctx, sess.logger, slog.LevelError, CodeInternalInvariant, nil, "notification batch callback got an out-of-range index", "index", i, "items", len(todo))
			return
		}
		p := todo[i]
		switch {
		case r.Skipped != nil:
			post(p.key, 0, r.Skipped, resolvedItem{})
		case r.Error != ReturnCodeNoErrors:
			level := slog.LevelError
			if stale, _ := detectStaleCache(r.Error); stale {
				level = slog.LevelWarn // the expected answer after a runtime restart
			}
			sess.logger.Debug("error adding notification in batch", "symbol", p.cfg.SymbolName, "error", r.Error)
			refused.add(level, p.cfg.SymbolName, r.Error)
			post(p.key, 0, r.Error, resolvedItem{})
		case r.Handle == 0:
			logCode(ctx, sess.logger, slog.LevelError, CodeNotifZeroHandle, nil, "notification batch: success with a zero handle", "symbol", p.cfg.SymbolName)
			post(p.key, 0, newError(CodeNotifZeroHandle, "", fmt.Errorf("symbol %q", p.cfg.SymbolName)), resolvedItem{})
		default:
			post(p.key, r.Handle, nil, p.item)
			bound = append(bound, r.Handle)
			sess.replayEarlySamples(ctx, []uint32{r.Handle})
			sess.logger.Debug("notification created", "handle", r.Handle, "symbol", p.cfg.SymbolName)
			sess.warnUnresolvedBaseType(p.cfg.SymbolName)
		}
	}
	results, err := sess.client.Load().sumAddDeviceNotificationFunc(ctx, requests, onItem)
	if err != nil {
		return newError(CodeNotifAddTransportFailed, "AddSymbolNotifications", err)
	}
	for _, r := range results {
		if stale, _ := detectStaleCache(r.Error); stale {
			sess.handleStaleDetection(r.Error) // once per chunk (R-SES-011)
			break
		}
	}
	return nil
}

// refusalTally sums one chunk's refused items for a single log line.
type refusalTally struct {
	count  int
	level  slog.Level
	first  string
	code   ReturnCode
	byCode map[ReturnCode]int
}

func (t *refusalTally) add(level slog.Level, symbol string, code ReturnCode) {
	if t.count == 0 {
		t.first, t.code, t.level = symbol, code, level
		t.byCode = map[ReturnCode]int{}
	}
	t.count++
	t.byCode[code]++
	t.level = max(t.level, level)
}

func (t *refusalTally) log(ctx context.Context, logger *slog.Logger) {
	if t.count == 0 {
		return
	}
	parts := make([]string, 0, len(t.byCode))
	for _, rc := range slices.Sorted(maps.Keys(t.byCode)) {
		parts = append(parts, fmt.Sprintf("0x%04X=%d", uint32(rc), t.byCode[rc]))
	}
	logCode(ctx, logger, t.level, CodeNotifAddRefused, t.code, "notification batch: items rejected",
		"refused", t.count, "by_code", strings.Join(parts, " "), "first", t.first)
}

// closeSubsGrace bounds how long Close waits for the subs table to release.
const closeSubsGrace = 10 * time.Second

// closeConnTable closes the conn table, which closes subs first; its own
// budget bounds the wait, this one only guards against a stuck shell.
func (sess *Session) closeConnTable() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*closeSubsGrace)
	defer cancel()
	if err := sess.connCall(ctx, connKindClose); err != nil && ctx.Err() != nil {
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSessionCloseTimeout, nil, "Close proceeded before the subscriptions were released", "grace", closeSubsGrace)
	}
}
