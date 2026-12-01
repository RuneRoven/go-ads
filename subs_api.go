package ads

import (
	"context"
	"errors"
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
		return 0, coded(CodeNotifAddRefused, "AddSymbolNotification", fmt.Errorf("notification for %q: %w", symbolName, res[0].Error))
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
	sh := sess.startShell() //nolint:contextcheck // the shell goroutine outlives this call; it ends with the session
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
		return actReply{}, newError(CodeRequestCancelled, "subsRequest", ctx.Err())
	case <-sh.done:
		return actReply{}, errSessionClosed
	}
}

// postSettled hands ev to subs and waits until subs settles, at most
// restoreBudget; past it the rest is done behind the caller.
func (sess *Session) postSettled(ctx context.Context, sh *shell, ev subsEvent) error {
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
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSessionRestoreSlow, nil, "budget", restoreBudget)
	case <-sh.done:
		return errSessionClosed
	}
	return nil
}

// subscriptionsChanged hands the keys an online change moved to subs and waits
// for them to be added again; nil keys with all set means every subscription.
func (sess *Session) subscriptionsChanged(ctx context.Context, keys []subKey, all bool) {
	if sh := sess.sh.Load(); sh != nil {
		_ = sess.postSettled(ctx, sh, subsEvent{Kind: subsKindChanged, Keys: keys, All: all})
	}
}

// requestedNames lists the symbols the caller subscribed and has not deleted.
func (sess *Session) requestedNames() []string {
	sh := sess.sh.Load()
	if sh == nil {
		return nil
	}
	var names []string
	sh.postWait(shellMsg{do: func(sh *shell) { names = sh.requestedNames() }})
	return names
}

// requestedNames is requestedNames for the shell itself, which must not wait on its own queue.
func (sh *shell) requestedNames() []string {
	names := make([]string, 0, len(sh.subs.requested))
	for _, r := range sh.subs.requested {
		names = append(names, r.cfg.SymbolName)
	}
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
	batch, err := sess.prepareAdds(ctx, configs, post)
	if err != nil {
		return err
	}
	todo, requests, checks := batch.todo, batch.requests, batch.checks
	if len(requests) == 0 {
		return nil
	}
	if keep, why := sess.routerBudget(ctx, requests); keep < len(requests) {
		for _, p := range todo[keep:] {
			post(p.key, 0, coded(CodeNotifAddRefused, "", fmt.Errorf("symbol %q: %w", p.cfg.SymbolName, why)), resolvedItem{})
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
	settle := func(i int, r SumNotificationResult) {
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
			post(p.key, r.Handle, r.Error, resolvedItem{}) // a handle with an error is deleted
		case r.Handle == 0:
			logCode(ctx, sess.logger, slog.LevelError, CodeNotifZeroHandle, nil, "symbol", p.cfg.SymbolName)
			post(p.key, 0, newError(CodeNotifZeroHandle, "", fmt.Errorf("symbol %q", p.cfg.SymbolName)), resolvedItem{})
		default:
			post(p.key, r.Handle, nil, p.item)
			bound = append(bound, r.Handle)
			sess.replayEarlySamples(ctx, []uint32{r.Handle})
			sess.logger.Debug("notification created", "handle", r.Handle, "symbol", p.cfg.SymbolName)
			sess.warnUnresolvedBaseType(ctx, p.cfg.SymbolName)
		}
	}
	// A batch refusal with 0x704 is asked once more as a single add: a PLC
	// answered that per item while it accepted the same subscription alone.
	var single []int
	onItem := func(i int, r SumNotificationResult) {
		sess.subscribeProgress(tok)
		if i < 0 || i >= len(todo) {
			logCode(ctx, sess.logger, slog.LevelError, CodeInternalInvariant, nil, "index", i, "items", len(todo))
			return
		}
		if r.Skipped == nil && r.Error == ReturnCodeDeviceInvalidAccess {
			single = append(single, i)
			return
		}
		settle(i, r)
	}
	results, err := sess.client.Load().sumAddDeviceNotificationFunc(ctx, requests, onItem)
	if err != nil {
		// Unreached today (items are reported only on success); keeps every item settled.
		for _, i := range single {
			settle(i, SumNotificationResult{Error: ReturnCodeDeviceInvalidAccess})
		}
		return newError(CodeNotifAddTransportFailed, "AddSymbolNotifications", err)
	}
	sess.addSingly(ctx, single, requests, todo, settle)
	for _, r := range results {
		if stale, _ := detectStaleCache(r.Error); stale {
			sess.handleStaleDetection(ctx, r.Error) // once per chunk (R-SES-011)
			break
		}
	}
	return nil
}

// addSingly asks each held-back item once as a single add in its standard
// mode and settles the answer; one line says how many the PLC took that way.
func (sess *Session) addSingly(ctx context.Context, items []int, requests []SumNotificationRequest, todo []pendingAdd, settle func(int, SumNotificationResult)) {
	if len(items) == 0 {
		return
	}
	c := sess.client.Load()
	accepted := 0
	for _, i := range items {
		req := requests[i]
		mode, cycle := downgradeTransMode(req.TransmissionMode), req.CycleTime
		if mode != req.TransmissionMode {
			cycle = todo[i].cfg.CycleTime // the in-context field held a task number
		}
		var r SumNotificationResult
		h, err := c.AddDeviceNotification(ctx, req.Group, req.Offset, req.Length, mode, req.MaxDelay, cycle)
		var rc ReturnCode
		switch {
		case err == nil:
			r.Handle = h
			accepted++
		case errors.As(err, &rc):
			r.Error = rc
		default:
			r.Skipped = newError(CodeNotifAddTransportFailed, "", err)
		}
		settle(i, r)
	}
	logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifAddSingleRetry, nil,
		"refusedInBatch", len(items), "acceptedSingly", accepted, "first", todo[items[0]].cfg.SymbolName)
}

// pendingAdd is one resolved config of an add batch.
type pendingAdd struct {
	cfg  NotificationConfig
	key  subKey
	item resolvedItem
}

// addBatch is an add batch ready to send: items, requests and cycle checks in step.
type addBatch struct {
	todo     []pendingAdd
	requests []SumNotificationRequest
	checks   []notifRequest
}

// prepareAdds resolves each config into a request, posting the ones that fail;
// an error means the PLC answers no lookup and nothing was attempted.
func (sess *Session) prepareAdds(ctx context.Context, configs []NotificationConfig, post func(key subKey, h uint32, err error, item resolvedItem)) (addBatch, error) {
	names := make([]string, len(configs))
	for i, c := range configs {
		names[i] = c.SymbolName
	}
	sess.prefetchHandles(ctx, names)
	var batch addBatch
	var fallbacks int
	var firstFallback string
	for _, cfg := range configs {
		key := subKey(symbolKey(cfg.SymbolName))
		t, abort, err := sess.resolveAdd(ctx, cfg.SymbolName)
		if abort {
			return addBatch{}, newError(CodeNotifAddTransportFailed, "", fmt.Errorf("the PLC answers no symbol lookup (%v)", err)) //nolint:errorlint // not a timeout to retry on
		}
		if err != nil {
			post(key, 0, err, resolvedItem{})
			continue
		}
		sym, handle, length, ctxMask := t.sym, t.handle, t.length, t.ctxMask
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
		batch.checks = append(batch.checks, req)
		batch.todo = append(batch.todo, pendingAdd{cfg: cfg, key: key, item: resolvedItem{sym: sym, expected: sess.expectedInterval(req)}})
		batch.requests = append(batch.requests, SumNotificationRequest{
			Group: uint32(GroupSymbolValueByHandle), Offset: handle, Length: length,
			TransmissionMode: mode, MaxDelay: cfg.MaxDelay, CycleTime: cycleField,
		})
	}
	if fallbacks > 0 {
		logCode(ctx, sess.logger, sess.gate.once(0, "inContextFallback", slog.LevelWarn), CodeNotifInContextFallback, nil,
			"symbols", fallbacks, "first", firstFallback, "taskCycles", sess.taskCycles(ctx))
	}
	return batch, nil
}

// addTarget is a symbol's add fields, read under the cache lock.
type addTarget struct {
	sym            *symbol
	handle, length uint32
	ctxMask        uint8
}

// resolveAdd looks up one symbol for an add, asking twice when the first lookup
// is unanswered; abort means the second went unanswered too.
func (sess *Session) resolveAdd(ctx context.Context, name string) (addTarget, bool, error) {
	sym, err := sess.getSymbol(ctx, name)
	if err != nil && !isDeviceVerdict(err) && ctx.Err() == nil {
		// A timeout says nothing about the symbol: ask once more.
		sym, err = sess.getSymbol(ctx, name)
		if isUnservedError(err) {
			return addTarget{}, true, err
		}
	}
	if err != nil {
		sess.logger.Debug("error getting symbol for batch notification", "error", err, "symbol", name)
		return addTarget{}, false, coded(CodeNotifAddRefused, "", fmt.Errorf("resolve symbol %q: %w", name, err))
	}
	// A reload zeroes handles under the cache lock; read them the same way.
	sess.cache.lock.Lock()
	handle, length, ctxMask := sym.Handle, sym.Length, sym.ContextMask
	sess.cache.lock.Unlock()
	if handle == 0 {
		return addTarget{}, false, newError(CodeSymbolCacheStranded, "", fmt.Errorf("symbol %q", name))
	}
	return addTarget{sym: sym, handle: handle, length: length, ctxMask: ctxMask}, false, nil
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
	logCode(ctx, logger, t.level, CodeNotifAddRefused, t.code,
		"refused", t.count, "by_code", strings.Join(parts, " "), "first", t.first)
}

// closeSubsGrace bounds how long Close waits for the subs table to release.
const closeSubsGrace = 10 * time.Second

// closeConnTable closes the conn table, which closes subs first; its own
// budget bounds the wait, this one only guards against a stuck shell.
func (sess *Session) closeConnTable(ctx context.Context) {
	ctx, cancel := context.WithTimeout(ctx, 2*closeSubsGrace)
	defer cancel()
	if err := sess.connCall(ctx, connKindClose); err != nil && ctx.Err() != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSessionCloseTimeout, nil, "grace", closeSubsGrace)
	}
}
