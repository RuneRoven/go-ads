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

// onlineChangeCounters count online changes: TwinCAT 3 has the first, and a
// TwinCAT 2 project with TcSystem.lib the second. The symbol version does not
// move on an online change, not even when a variable changes type, so these
// are the only signal.
var onlineChangeCounters = []string{
	"TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt",
	".SYSTEMINFO.ONLINECHANGECOUNT",
}

// onlineChangeCounterOrder puts the counter of the target's TwinCAT version
// first. Every name the PLC does not have is logged as an error in its event
// log, so asking a TwinCAT 2 runtime (ports 800-849) for the TwinCAT 3 name
// first left one on every connection.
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
	// At is the PLC's time of the sample that carried the new count, or the
	// local time when a ReadMultipleSymbols saw the count first. Samples
	// stamped at or after it may have been decoded with the old types.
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
	done      chan struct{}   // non-nil while a check runs, closed when it ends
	again     bool            // another change arrived during the running check
	changed   map[string]bool // keys found changed by this run of checks
	removed   map[string]bool // keys found removed by this run of checks
}

// lastOnlineChange returns the most recent online change this session saw,
// and false if it has seen none.
func (sess *Session) lastOnlineChange() (onlineChangeEvent, bool) {
	sess.onlineChange.mu.Lock()
	defer sess.onlineChange.mu.Unlock()
	return sess.onlineChange.last, sess.onlineChange.haveLast
}

// forgetOnlineChangeWatch drops the subscription state after the connection or
// the runtime went away, which took the PLC-side registration with it.
func (sess *Session) forgetOnlineChangeWatch() {
	sess.onlineChange.notif.Store(0)
	sess.onlineChange.symHandle.Store(0)
	sess.onlineChange.absent.Store(false)
}

// watchOnlineChanges subscribes to the PLC's online-change counter unless that
// is already done, turned off, or the PLC has none. A count that differs from
// the last one seen means a change happened while nobody was watching.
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
	logCode(ctx, sess.logger, sess.gate.once(0, "onlineChangeCounterMissing", slog.LevelWarn), CodeCapabilityNoOnlineChangeCounter, nil, "this PLC has no online-change counter: an online change that changes a variable's type can deliver wrong values until the symbols in use are checked again", "checkedEvery", sess.onlineChangeRecheck, "detail", "TwinCAT 3 has TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt; on TwinCAT 2 link TcSystem.lib and export SYSTEMINFO, or load changes with a full download")
	w.recheck.Do(func() {
		if sess.onlineChangeRecheck > 0 {
			sess.trackGoroutineOn(&sess.onlineChangeWG, sess.recheckSymbolsPeriodically)
		}
	})
}

// rewatchOnlineChanges registers the counter again after this session's
// registrations were found dead without a disconnect. The count seen before is
// kept, so a change in the meantime is still reported.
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
	sess.countSeen(counterValue(data, size), time.Now())
}

// counterValue reads a 2- or 4-byte little-endian count.
func counterValue(b []byte, size uint32) uint32 {
	if size == 2 {
		return uint32(binary.LittleEndian.Uint16(b))
	}
	return binary.LittleEndian.Uint32(b)
}

// recheckSymbolsPeriodically is the fallback for a PLC without a counter: it
// checks the symbols in use every onlineChangeRecheck. Reads are not held,
// since no change is known to have happened.
func (sess *Session) recheckSymbolsPeriodically() {
	t := time.NewTicker(sess.onlineChangeRecheck)
	defer t.Stop()
	for {
		select {
		case <-sess.lifecycle.closedCh:
			return
		case <-t.C:
		}
		if sess.lifecycle.state.load() != SessionStateConnected || sess.onlineChangeChecking() {
			continue
		}
		changed, err := sess.checkSymbols(sess.currentLifecycleCtx(), false)
		switch {
		case err != nil:
			sess.logger.Debug("periodic symbol check failed", "error", err)
		case len(changed) > 0:
			logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSymbolStaleDetected, nil, "symbols changed on the PLC without an online-change signal; re-subscribed them, and values read before this may have been wrong", "changed", changed)
		default:
		}
	}
}

// consumeOnlineChange takes the counter's samples out of the dispatch path.
// Returns true when the sample was the counter's.
func (sess *Session) consumeOnlineChange(handle uint32, timestamp uint64, content []byte) bool {
	if handle == 0 || handle != sess.onlineChange.notif.Load() {
		return false
	}
	if size := sess.onlineChange.size.Load(); uint32(len(content)) >= size {
		sess.countSeen(counterValue(content, size), filetimeToTime(timestamp))
	}
	return true
}

// countSeen records a counter value; a value different from the last one
// starts the check. Reports whether it was a change.
func (sess *Session) countSeen(count uint32, at time.Time) bool {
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
	starting := w.done == nil
	if starting {
		w.done = make(chan struct{})
	} else {
		w.again = true
	}
	w.mu.Unlock()

	sess.logger.Info("PLC online change detected; samples are flagged and reads wait until the symbols in use are checked",
		"previous", ev.Previous, "current", ev.Current, "plcTime", ev.At)
	if sess.versionCallback != nil {
		go sess.versionCallback(ReasonOnlineChange)
	}
	if starting && !sess.trackGoroutineOn(&sess.onlineChangeWG, sess.runOnlineChangeChecks) {
		sess.endOnlineChangeCheck()
	}
	return true
}

// runOnlineChangeChecks checks until no further change arrived meanwhile.
func (sess *Session) runOnlineChangeChecks() {
	for {
		// TwinCAT 2 moves its counter before it rewrites the symbol table, so the
		// first look can still show the old types: look again after a moment.
		sess.checkAfterOnlineChange("first")
		select {
		case <-sess.lifecycle.closedCh:
		case <-time.After(onlineChangeSettle):
			sess.checkAfterOnlineChange("second")
		}
		w := &sess.onlineChange
		w.mu.Lock()
		if w.again && !sess.isClosed() {
			w.again = false
			w.mu.Unlock()
			continue
		}
		ev := Event{Kind: EventOnlineChangeApplied, Changed: len(w.changed), Removed: len(w.removed)}
		w.changed, w.removed = nil, nil
		w.mu.Unlock()
		sess.endOnlineChangeCheck()
		sess.emit(ev)
		return
	}
}

// onlineChangeSettle is how long after a change the symbols are checked again.
const onlineChangeSettle = time.Second

// checkAfterOnlineChange runs one check; a failed one falls back to reloading
// everything.
func (sess *Session) checkAfterOnlineChange(pass string) {
	if sess.isClosed() {
		return
	}
	start := time.Now()
	changed, err := sess.checkSymbols(sess.currentLifecycleCtx(), true)
	if err != nil {
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err, "checking the symbols after an online change failed; reloading all symbols and re-subscribing", "pass", pass)
		if rerr := sess.reloadSymbolsAndResubscribe(); rerr != nil {
			logCode(context.Background(), sess.logger, slog.LevelError, CodeSymbolReloadFailed, rerr, "reload after an online change failed")
		}
		return
	}
	sess.logger.Info("symbols checked after the online change",
		"pass", pass, "changed", changed, "took", time.Since(start).Round(time.Millisecond))
}

func (sess *Session) endOnlineChangeCheck() {
	w := &sess.onlineChange
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.done != nil {
		close(w.done)
		w.done = nil
	}
	w.again = false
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
		return fmt.Errorf("waiting for the check after a PLC online change: %w", ctx.Err())
	}
}

// awaitReload waits until an automatic reload set off by a stale detection has
// finished.
func (sess *Session) awaitReload(ctx context.Context) error {
	for sess.reloadInProgress.Load() {
		select {
		case <-ctx.Done():
			return fmt.Errorf("waiting for the symbol reload: %w", ctx.Err())
		case <-sess.lifecycle.closedCh:
			return fmt.Errorf("waiting for the symbol reload: %w", ErrDisconnected)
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

// checkSymbols compares every symbol in use with what the PLC has now, drops
// the ones that differ from the cache, and re-subscribes those that are
// subscribed. Returns the names that differed. After a known change a session holding
// the whole table reloads it in one transfer (useTable); otherwise the entries
// in use are read one batch at a time.
func (sess *Session) checkSymbols(ctx context.Context, useTable bool) ([]string, error) {
	inUse, oldTypes, fullTable := sess.symbolsInUse()
	return sess.checkSymbolsInUse(ctx, inUse, oldTypes, fullTable && useTable)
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

	fresh := make(map[string]*symbol, len(inUse))
	var freshTypes map[string]SymbolUploadDataType
	removed := map[string]bool{}
	if fullTable {
		// The table download is one bulk transfer; afterwards the cache already
		// describes the new program, and only subscriptions need attention.
		if err := sess.LoadSymbols(ctx); err != nil {
			return nil, fmt.Errorf("reloading the symbol table: %w", err)
		}
		sess.cache.lock.Lock()
		for _, n := range names {
			if s := sess.cache.symbols[symbolKey(n)]; s != nil {
				fresh[symbolKey(n)] = s
			} else {
				removed[symbolKey(n)] = true
			}
		}
		freshTypes = sess.cache.datatypes
		sess.cache.lock.Unlock()
	} else {
		results, err := sess.client.Load().infoByName(ctx, names)
		if err != nil {
			return nil, fmt.Errorf("re-reading symbol entries: %w", err)
		}
		for i, r := range results {
			switch {
			case r.err == nil:
				fresh[symbolKey(names[i])] = r.sym
			case errors.Is(r.err, ReturnCodeDeviceSymbolNoFound):
				removed[symbolKey(names[i])] = true
			default:
				return nil, fmt.Errorf("re-reading %s: %w", names[i], r.err)
			}
		}
		typeNames := make([]string, 0, len(oldTypes))
		for n := range oldTypes {
			typeNames = append(typeNames, n)
		}
		found, _, err := sess.client.Load().dataTypesByName(ctx, typeNames)
		if err != nil {
			return nil, fmt.Errorf("re-reading datatypes: %w", err)
		}
		freshTypes = found
	}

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
	names = names[:0]
	for _, u := range changed {
		names = append(names, u.name)
	}
	err := sess.resubscribeChanged(ctx, changed, removed)
	// After the re-subscribe, so the ended subscriptions no longer hold them.
	sess.releaseRetiredHandles(sess.client.Load(), retired)
	return names, err
}

// noteChecked records one key's outcome for the run's event.
func (sess *Session) noteChecked(key string, gone, present bool) {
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
func (sess *Session) symbolsInUse() (inUse []symbolInUse, types map[string]SymbolUploadDataType, fullTable bool) {
	subscribed := map[string]string{}
	for _, name := range sess.requestedNames() {
		subscribed[symbolKey(name)] = name
	}

	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	types = map[string]SymbolUploadDataType{}
	seen := map[string]bool{}
	add := func(key, name string, sub bool) {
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
func symbolDiffers(old, fresh *symbol) bool {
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
func (sess *Session) resubscribeChanged(ctx context.Context, changed []symbolInUse, removed map[string]bool) error {
	var keys []subKey
	for _, u := range changed {
		if !u.subscribed {
			continue
		}
		k := symbolKey(u.name)
		if removed[k] {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolNotFound, nil, "an online change removed a subscribed symbol; it stays requested and returns if the symbol does", "symbol", u.name)
		}
		keys = append(keys, subKey(k))
	}
	if len(keys) > 0 {
		sess.subscriptionsChanged(keys, false)
	}
	return nil
}

// filetimeToTime converts a PLC timestamp (100 ns since 1601) to time.Time;
// zero means none and gives the local time.
func filetimeToTime(ts uint64) time.Time {
	if ts == 0 {
		return time.Now()
	}
	return time.Unix(int64(ts)/windowsTick-secToUnixEpoch, int64(ts)%windowsTick*100)
}
