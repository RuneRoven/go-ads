package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// onlineChangeCounters count online changes: TwinCAT 3 has the first, a TwinCAT 2 project with
// TcSystem.lib the second. The symbol version does not move on a change: these are the only signal.
var onlineChangeCounters = []string{
	"TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt",
	".SYSTEMINFO.ONLINECHANGECOUNT",
}

// onlineChangeCounterOrder puts the target's TwinCAT version's counter first: each name the PLC
// lacks is logged as an error in its event log (a TC2 runtime, ports 800-849, must not see TC3's).
func onlineChangeCounterOrder(port uint16) []string {
	if port >= 800 && port < 850 {
		return []string{onlineChangeCounters[1], onlineChangeCounters[0]}
	}
	return onlineChangeCounters
}

// defaultOnlineChangeRecheck is how often a PLC without a counter has the
// symbols in use checked; 0 turns the check off.
const defaultOnlineChangeRecheck = time.Minute

// onlineChangeCycle is how often the PLC checks the counter for a change.
const onlineChangeCycle = 100 * time.Millisecond

// onlineChangeEvent is one online change the PLC reported.
type onlineChangeEvent struct {
	// At is the PLC's time of the sample that carried the new count, or local time when a
	// ReadMultipleSymbols saw it first. Samples stamped at or after it may be decoded with old types.
	At       time.Time
	Previous uint32
	Current  uint32
}

// onlineChangeWatch tracks the counter subscription and the check that runs
// after a change.
type onlineChangeWatch struct {
	notif     atomic.Uint32 // PLC notification handle on the counter; 0 = not watching
	symHandle atomic.Uint32 // symbol handle of the counter on this connection
	size      atomic.Uint32 // counter width: 4 on TwinCAT 3, 2 on TwinCAT 2
	absent    atomic.Bool   // this PLC has no counter
	recheck   sync.Once     // starts the periodic check for a PLC without one

	mu        sync.Mutex
	known     uint32
	haveKnown bool
	last      onlineChangeEvent
	haveLast  bool
	done      chan struct{}   // non-nil while reads wait for a check, closed when it ends
	changed   map[string]bool // keys found changed by this run of checks
	removed   map[string]bool // keys found removed by this run of checks
}

// forgetOnlineChangeWatch drops the subscription state after the connection or
// the runtime went away, which took the PLC-side registration with it.
func (sess *Session) forgetOnlineChangeWatch() {
	sess.onlineChange.notif.Store(0)
	sess.onlineChange.symHandle.Store(0)
	sess.onlineChange.absent.Store(false)
}

// watchOnlineChanges subscribes to the PLC's online-change counter unless done, turned off, or the
// PLC has none. A count that differs from the last seen means a change happened unwatched.
func (sess *Session) watchOnlineChanges(ctx context.Context) {
	w := &sess.onlineChange
	if sess.isClosed() || w.notif.Load() != 0 || w.absent.Load() {
		return
	}
	c := sess.client.Load()
	if c == nil {
		return
	}
	for _, name := range onlineChangeCounterOrder(c.target.Port) {
		sym, err := c.GetSymbolInfoByName(ctx, name)
		if errors.Is(err, ReturnCodeDeviceSymbolNoFound) {
			continue
		}
		if err != nil {
			sess.logger.Debug("could not look up the online-change counter; trying again later", "error", err)
			return
		}
		if sym.Length != 2 && sym.Length != 4 {
			continue
		}
		sess.subscribeCounter(ctx, c, name, sym.Length)
		return
	}
	w.absent.Store(true)
	logCode(ctx, sess.logger, sess.gate.once(0, "onlineChangeCounterMissing", slog.LevelWarn), CodeCapabilityNoOnlineChangeCounter, nil, "checkedEvery", sess.onlineChangeRecheck)
	w.recheck.Do(func() {
		if sess.onlineChangeRecheck > 0 {
			sess.goViaShell(sess.recheckSymbolsPeriodically)
		}
	})
}

// rewatchOnlineChanges re-registers the counter after registrations were found dead without a
// disconnect. The last count is kept, so a change in the meantime is still reported.
func (sess *Session) rewatchOnlineChanges(ctx context.Context) {
	if old := sess.onlineChange.notif.Swap(0); old != 0 {
		if c := sess.client.Load(); c != nil {
			_ = c.DeleteDeviceNotification(ctx, old) // most likely already gone
		}
	}
	sess.watchOnlineChanges(ctx)
}

// subscribeCounter reads the counter once, then subscribes to its changes.
func (sess *Session) subscribeCounter(ctx context.Context, c *Client, name string, size uint32) {
	w := &sess.onlineChange
	h, err := c.GetHandleByName(ctx, name)
	if err != nil {
		sess.logger.Debug("could not get a handle for the online-change counter; trying again later", "error", err)
		return
	}
	data, err := c.Read(ctx, uint32(GroupSymbolValueByHandle), h, size)
	if err != nil || uint32(len(data)) < size {
		sess.logger.Debug("could not read the online-change counter; trying again later", "error", err)
		return
	}
	notif, err := c.AddDeviceNotification(ctx, uint32(GroupSymbolValueByHandle), h, size,
		TransModeServerOnChange, 0, onlineChangeCycle)
	if err != nil {
		sess.logger.Debug("could not subscribe to the online-change counter; trying again later", "error", err)
		return
	}
	w.size.Store(size)
	if !w.notif.CompareAndSwap(0, notif) {
		_ = c.DeleteDeviceNotification(ctx, notif) // another caller got there first
		return
	}
	w.symHandle.Store(h)
	sess.logger.Debug("watching the online-change counter", "symbol", name, "handle", notif)
	sess.countSeen(ctx, counterValue(data, size), time.Now())
}

// counterValue reads a 2- or 4-byte little-endian count.
func counterValue(b []byte, size uint32) uint32 {
	if size == 2 {
		return uint32(binary.LittleEndian.Uint16(b))
	}
	return binary.LittleEndian.Uint32(b)
}

// recheckSymbolsPeriodically is the fallback for a PLC without a counter: it checks the symbols in
// use every onlineChangeRecheck. Reads are not held, as no change is known.
func (sess *Session) recheckSymbolsPeriodically() {
	t := time.NewTicker(sess.onlineChangeRecheck)
	defer t.Stop()
	for {
		select {
		case <-sess.lifecycle.closedCh:
			return
		case <-t.C:
		}
		if sh := sess.sh.Load(); sh != nil {
			sh.postAsync(shellMsg{conn: &connEvent{Kind: connKindCounter, Periodic: true}})
		}
	}
}

// consumeOnlineChange takes the counter's samples out of the dispatch path.
// Returns true when the sample was the counter's.
func (sess *Session) consumeOnlineChange(ctx context.Context, handle uint32, timestamp uint64, content []byte) bool {
	if handle == 0 || handle != sess.onlineChange.notif.Load() {
		return false
	}
	if size := sess.onlineChange.size.Load(); uint32(len(content)) >= size {
		sess.countSeen(ctx, counterValue(content, size), filetimeToTime(timestamp))
	}
	return true
}

// countSeen records a counter value; a value different from the last one
// starts the check. Reports whether it was a change.
func (sess *Session) countSeen(ctx context.Context, count uint32, at time.Time) bool {
	w := &sess.onlineChange
	w.mu.Lock()
	if !w.haveKnown || count == w.known {
		w.known, w.haveKnown = count, true
		w.mu.Unlock()
		return false
	}
	ev := onlineChangeEvent{At: at, Previous: w.known, Current: count}
	w.known = count
	w.last, w.haveLast = ev, true
	if w.done == nil {
		w.done = make(chan struct{})
	}
	w.mu.Unlock()

	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolOnlineChange, nil, "previous", ev.Previous, "current", ev.Current, "plcTime", ev.At)
	sess.tellVersion(ReasonOnlineChange)
	// A kick, not a send: a full shell queue must not stall the reader.
	sh := sess.sh.Load()
	if sh == nil {
		sess.endOnlineChangeCheck()
		return true
	}
	kick(sh.countKick)
	return true
}

// onlineChangeSettle is how long after a change the symbols are checked again.
const onlineChangeSettle = time.Second

// checkOnlineChange is one check the conn table asked for. TwinCAT 2 moves its
// counter before it rewrites the symbol table, so a signaled check looks twice.
func (sess *Session) checkOnlineChange(ctx context.Context, mode checkMode, snap *staleSnapshot) error {
	switch mode {
	case checkFull:
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolCheckFailedReload, nil)
		return sess.reloadSymbolsAndResubscribe(ctx)
	case checkPeriodic:
		return sess.checkPass(ctx, "periodic", false)
	case checkStale:
		return sess.autoReloadPass(ctx, snap)
	default:
	}
	if err := sess.checkPass(ctx, "first", true); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return newError(CodeRequestCancelled, "checkOnlineChange", ctx.Err())
	case <-time.After(onlineChangeSettle):
	}
	return sess.checkPass(ctx, "second", true)
}

func (sess *Session) checkPass(ctx context.Context, pass string, useTable bool) error {
	start := time.Now()
	changed, err := sess.checkSymbols(ctx, useTable)
	if err != nil {
		sess.logger.Debug("checking the symbols failed; the check is retried", "pass", pass, "error", err)
		return err
	}
	if pass == "periodic" {
		if len(changed) > 0 {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolChangedUnsignalled, nil, "changed", changed)
		}
		return nil
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolOnlineChangeChecked, nil, "pass", pass, "changed", changed, "took", time.Since(start).Round(time.Millisecond))
	return nil
}

// onlineChangeApplied reports a check that ran to its end; only one the
// counter started is an online change.
func (sess *Session) onlineChangeApplied(counted bool) {
	w := &sess.onlineChange
	w.mu.Lock()
	ev := Event{Kind: EventOnlineChangeApplied, Changed: len(w.changed), Removed: len(w.removed)}
	w.changed, w.removed = nil, nil
	w.mu.Unlock()
	if counted {
		sess.emit(ev)
	}
}

func (sess *Session) endOnlineChangeCheck() {
	w := &sess.onlineChange
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done != nil {
		close(w.done)
		w.done = nil
	}
	w.changed, w.removed = nil, nil
}

// onlineChangeChecking reports whether a check is running, during which every
// sample is flagged.
func (sess *Session) onlineChangeChecking() bool {
	sess.onlineChange.mu.Lock()
	defer sess.onlineChange.mu.Unlock()
	return sess.onlineChange.done != nil
}

// awaitOnlineChangeCheck holds a read or write until a running check ends, so
// none uses a type the online change may have replaced.
func (sess *Session) awaitOnlineChangeCheck(ctx context.Context) error {
	sess.onlineChange.mu.Lock()
	done := sess.onlineChange.done
	sess.onlineChange.mu.Unlock()
	if done == nil {
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return newError(CodeRequestCancelled, "awaitOnlineChangeCheck", ctx.Err())
	}
}

// awaitReload waits until an automatic reload set off by a stale detection has
// finished.
func (sess *Session) awaitReload(ctx context.Context) error {
	for sess.reloadInProgress.Load() {
		select {
		case <-ctx.Done():
			return newError(CodeRequestCancelled, "awaitReload", ctx.Err())
		case <-sess.lifecycle.closedCh:
			return newError(CodeSessionDisconnected, "waiting for the symbol reload", nil)
		case <-time.After(20 * time.Millisecond):
		}
	}
	return nil
}

// symbolInUse is what the check compares for one name.
type symbolInUse struct {
	name       string
	subscribed bool
	old        *symbol
}

// checkSymbols compares every symbol in use with the PLC, drops those differing from the cache and
// re-subscribes subscribed ones; returns the differing names. useTable reloads the table in one go.
func (sess *Session) checkSymbols(ctx context.Context, useTable bool) ([]string, error) {
	inUse, oldTypes, fullTable := sess.symbolsInUse(sess.requestedNames())
	return sess.checkSymbolsInUse(ctx, inUse, oldTypes, fullTable && useTable)
}

// recheck is what the PLC says now about the symbols in use and their types.
type recheck struct {
	fresh   map[string]*symbol
	removed map[string]bool
	types   map[string]SymbolUploadDataType
}

// recheckByTable downloads the whole table; afterwards the cache already
// describes the new program, and only subscriptions need attention.
func (sess *Session) recheckByTable(ctx context.Context, names []string) (recheck, error) {
	if err := sess.LoadSymbols(ctx); err != nil {
		return recheck{}, coded(CodeSymbolLoadFailed, "checkSymbolsInUse", err)
	}
	fresh := make(map[string]*symbol, len(names))
	removed := map[string]bool{}
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	for _, n := range names {
		if s := sess.cache.symbols[symbolKey(n)]; s != nil {
			fresh[symbolKey(n)] = s
		} else {
			removed[symbolKey(n)] = true
		}
	}
	return recheck{fresh: fresh, removed: removed, types: sess.cache.datatypes}, nil
}

// recheckByName asks the PLC for each name and each old type again.
func (sess *Session) recheckByName(ctx context.Context, names []string, oldTypes map[string]SymbolUploadDataType) (recheck, error) {
	results, err := sess.client.Load().infoByName(ctx, names)
	if err != nil {
		return recheck{}, coded(CodeSymbolLoadFailed, "checkSymbolsInUse", err)
	}
	fresh := make(map[string]*symbol, len(names))
	removed := map[string]bool{}
	for i, r := range results {
		switch {
		case r.err == nil:
			fresh[symbolKey(names[i])] = r.sym
		case errors.Is(r.err, ReturnCodeDeviceSymbolNoFound):
			removed[symbolKey(names[i])] = true
		default:
			return recheck{}, coded(CodeSymbolLoadFailed, "checkSymbolsInUse", fmt.Errorf("re-reading %s: %w", names[i], r.err))
		}
	}
	typeNames := make([]string, 0, len(oldTypes))
	for n := range oldTypes {
		typeNames = append(typeNames, n)
	}
	found, _, err := sess.client.Load().dataTypesByName(ctx, typeNames)
	if err != nil {
		return recheck{}, coded(CodeSymbolLoadFailed, "checkSymbolsInUse", err)
	}
	return recheck{fresh: fresh, removed: removed, types: found}, nil
}

// checkSymbolsInUse is checkSymbols over a list taken earlier, for a caller
// that must drop the handles before the PLC can be asked.
func (sess *Session) checkSymbolsInUse(ctx context.Context, inUse []symbolInUse, oldTypes map[string]SymbolUploadDataType, fullTable bool) ([]string, error) {
	if len(inUse) == 0 {
		return nil, nil
	}
	names := make([]string, len(inUse))
	for i, u := range inUse {
		names[i] = u.name
	}

	var now recheck
	var err error
	if fullTable {
		now, err = sess.recheckByTable(ctx, names)
	} else {
		now, err = sess.recheckByName(ctx, names, oldTypes)
	}
	if err != nil {
		return nil, err
	}
	fresh, removed, freshTypes := now.fresh, now.removed, now.types

	changedTypes := map[string]bool{}
	for n, dt := range oldTypes {
		if f, ok := freshTypes[n]; !ok || !reflect.DeepEqual(dt, f) {
			changedTypes[n] = true
		}
	}
	var changed []symbolInUse
	for _, u := range inUse {
		k := symbolKey(u.name)
		// A subscribed symbol missing from the cache was removed earlier: it is
		// added again once it is back, and left alone while it is still gone.
		if u.old == nil {
			if fresh[k] != nil {
				changed = append(changed, u)
				sess.noteChecked(k, false, true)
			}
			continue
		}
		if removed[k] || symbolDiffers(u.old, fresh[k]) || usesChangedType(u.old.DataType, oldTypes, changedTypes) {
			changed = append(changed, u)
			sess.noteChecked(k, removed[k], fresh[k] != nil)
		}
	}
	if len(changed) == 0 {
		return nil, nil
	}
	var retired []retiredHandle
	if !fullTable {
		retired = sess.dropFromCache(changed, changedTypes)
	}
	sess.bumpEpoch()
	differed := make([]string, 0, len(changed))
	for _, u := range changed {
		differed = append(differed, u.name)
	}
	sess.resubscribeChanged(ctx, changed, removed)
	// After the re-subscribe, so the ended subscriptions no longer hold them.
	sess.releaseRetiredHandles(sess.client.Load(), retired) //nolint:contextcheck // retired handles are released after this call returns
	return differed, nil
}

// noteChecked records one key's outcome for the run's event.
func (sess *Session) noteChecked(key string, gone bool, present bool) {
	w := &sess.onlineChange
	w.mu.Lock()
	defer w.mu.Unlock()
	switch {
	case gone:
		w.removed = mapSet(w.removed, key)
	case present:
		w.changed = mapSet(w.changed, key)
	default:
	}
}

func mapSet(m map[string]bool, key string) map[string]bool {
	if m == nil {
		m = map[string]bool{}
	}
	m[key] = true
	return m
}

// symbolsInUse lists subscribed symbols and cached symbols holding a handle,
// with the datatypes they reach.
func (sess *Session) symbolsInUse(requested []string) ([]symbolInUse, map[string]SymbolUploadDataType, bool) {
	var inUse []symbolInUse
	var types map[string]SymbolUploadDataType
	subscribed := map[string]string{}
	for _, name := range requested {
		subscribed[symbolKey(name)] = name
	}

	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	types = map[string]SymbolUploadDataType{}
	seen := map[string]bool{}
	add := func(key string, name string, sub bool) {
		s := sess.cache.symbols[key]
		if (s == nil && !sub) || seen[key] {
			return
		}
		seen[key] = true
		// A subscribed symbol not cached was removed by an earlier change.
		inUse = append(inUse, symbolInUse{name: name, subscribed: sub, old: s})
		if s != nil {
			collectTypes(s.DataType, sess.cache.datatypes, types)
		}
	}
	for key, name := range subscribed {
		add(key, name, true)
	}
	for key, s := range sess.cache.symbols {
		if s.Handle != 0 {
			add(key, s.FullName, false)
		}
	}
	return inUse, types, sess.cache.symbolsFullyLoaded
}

// collectTypes adds name and every type its members use to out.
func collectTypes(name string, all map[string]SymbolUploadDataType, out map[string]SymbolUploadDataType) {
	dt, ok := all[name]
	if !ok {
		return
	}
	if _, done := out[name]; done {
		return
	}
	out[name] = dt
	for _, c := range dt.Children {
		collectTypes(c.DataType, all, out)
	}
}

// usesChangedType reports whether name or a type its members use changed.
func usesChangedType(name string, types map[string]SymbolUploadDataType, changed map[string]bool) bool {
	if changed[name] {
		return true
	}
	dt, ok := types[name]
	if !ok {
		return false
	}
	for _, c := range dt.Children {
		if c.DataType != name && usesChangedType(c.DataType, types, changed) {
			return true
		}
	}
	return false
}

// symbolDiffers compares what decides how a value is read and decoded: type,
// size and address. An address change means the variable moved.
func symbolDiffers(old *symbol, fresh *symbol) bool {
	if fresh == nil {
		return true
	}
	return !strings.EqualFold(normalizeStringDataType(old.DataType), normalizeStringDataType(fresh.DataType)) ||
		old.Length != fresh.Length || old.Group != fresh.Group || absOffset(old) != absOffset(fresh)
}

func absOffset(s *symbol) uint32 {
	off := s.Offset
	for p := s.Parent; p != nil; p = p.Parent {
		off += p.Offset
	}
	return off
}

// dropFromCache removes changed symbols, their members and the changed types,
// so the next use resolves them from the PLC again. Returns their handles.
func (sess *Session) dropFromCache(changed []symbolInUse, changedTypes map[string]bool) []retiredHandle {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	dropped := map[string]*symbol{}
	for _, u := range changed {
		k := symbolKey(u.name)
		for key, sym := range sess.cache.symbols {
			if key == k || strings.HasPrefix(key, k+".") || strings.HasPrefix(key, k+"[") {
				dropped[key] = sym
				delete(sess.cache.symbols, key)
				delete(sess.cache.onDemandSymbols, key)
			}
		}
	}
	if len(changedTypes) > 0 {
		// Readers keep the map past the lock: replace it, never edit it.
		dts := make(map[string]SymbolUploadDataType, len(sess.cache.datatypes))
		maps.Copy(dts, sess.cache.datatypes)
		for n := range changedTypes {
			delete(dts, n)
		}
		sess.cache.datatypes = dts
	}
	sess.cache.missingTypes = nil
	return retireHandles(dropped)
}

// resubscribeChanged has the subscriptions of changed symbols released and
// added again; a removed symbol stays requested and is retried.
func (sess *Session) resubscribeChanged(ctx context.Context, changed []symbolInUse, removed map[string]bool) {
	var keys []subKey
	for _, u := range changed {
		if !u.subscribed {
			continue
		}
		k := symbolKey(u.name)
		if removed[k] {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolRemovedByOnlineChange, nil, "symbol", u.name)
		}
		keys = append(keys, subKey(k))
	}
	if len(keys) > 0 {
		sess.subscriptionsChanged(ctx, keys, false)
	}
}

// filetimeToTime converts a PLC timestamp (100 ns since 1601) to time.Time;
// zero means none and gives the local time.
func filetimeToTime(ts uint64) time.Time {
	if ts == 0 {
		return time.Now()
	}
	return time.Unix(int64(ts)/windowsTick-secToUnixEpoch, int64(ts)%windowsTick*100)
}
