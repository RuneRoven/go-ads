package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"
)

// WriteToSymbol writes a value to a PLC symbol by name (handle resolved
// on-demand and cached).
func (sess *Session) WriteToSymbol(ctx context.Context, symbolName string, value string) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
		return err
	}
	return sess.writeToSymbol(ctx, symbolName, value)
}

// writeToSymbol sends the write once: a failed write may already be applied,
// so only the caller can decide whether repeating it is safe.
func (sess *Session) writeToSymbol(ctx context.Context, symbolName string, value string) error {
	symbol, err := sess.getSymbol(ctx, symbolName)
	if err != nil {
		return coded(CodeRequestRefused, "WriteToSymbol", fmt.Errorf("write to %q: %w", symbolName, err))
	}

	// Serialize under cache.lock like the parse paths: a child rebuild swaps
	// symbol.Children, and writeToNode walks it.
	sess.cache.lock.Lock()
	handle := symbol.Handle
	data, err := symbol.writeToNode(ctx, value, sess.cache.datatypes)
	sess.cache.lock.Unlock()
	if err != nil {
		return newError(CodeValueUnserializable, "WriteToSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}

	// Network I/O without lock
	err = sess.client.Load().Write(ctx, uint32(GroupSymbolValueByHandle), handle, data)
	if err != nil {
		// Online-change detection (R-CACHE-009).
		var rc ReturnCode
		if errors.As(err, &rc) {
			sess.handleStaleDetection(ctx, rc)
		}
		return coded(CodeWriteItemFailed, "WriteToSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}

	// Re-resolve via cache.symbols: the captured symbol may be stranded if loadSymbols swapped the
	// cache during the Write; invalidate the live entry so the next read is fresh.
	sess.cache.lock.Lock()
	if live := sess.cache.symbols[symbolKey(symbolName)]; live != nil {
		live.Value = ""
		live.ValueParsed = false
	}
	sess.cache.lock.Unlock()

	sess.logger.Log(ctx, LevelTrace, "wrote to symbol",
		"symbol", symbolName,
		"value", value)
	return nil
}

// ReadFromSymbol reads a PLC symbol by name and returns its stringified
// value (handle resolved on-demand and cached).
func (sess *Session) ReadFromSymbol(ctx context.Context, symbolName string) (string, error) {
	if err := sess.requireClient(); err != nil {
		return "", err
	}
	if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
		return "", err
	}
	return sess.readFromSymbolRetry(ctx, symbolName, 1)
}

func (sess *Session) readFromSymbolRetry(ctx context.Context, symbolName string, retriesLeft int) (string, error) {
	gen := sess.epoch()

	symbol, err := sess.getSymbol(ctx, symbolName)
	if err != nil {
		return "", coded(CodeRequestRefused, "ReadFromSymbol", fmt.Errorf("read %q: %w", symbolName, err))
	}

	// Always read the PLC: nothing invalidates a cached value when the PLC or
	// another write changes it, and ReadMultipleSymbols never cached.
	sess.cache.lock.Lock()
	handle := symbol.Handle
	length := symbol.Length
	datatypes := sess.cache.datatypes
	sess.cache.lock.Unlock()

	// Network I/O without lock
	data, err := sess.client.Load().Read(ctx, uint32(GroupSymbolValueByHandle), handle, length)
	if err != nil {
		// Online-change detection (R-CACHE-009).
		var rc ReturnCode
		if errors.As(err, &rc) {
			sess.handleStaleDetection(ctx, rc)
		}
		// If a reconnect happened during our operation, retry once with fresh handles
		sess.waitForReconnect()
		if retriesLeft > 0 && sess.epoch() != gen {
			return sess.readFromSymbolRetry(ctx, symbolName, retriesLeft-1)
		}
		return "", coded(CodeReadItemFailed, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}

	// R-CACHE-009: cached symbol.Length differing from the payload length means an online change;
	// parse() would fail without a ReturnCode and bypass handleStaleDetection. Return a ReturnCode.
	if data != nil && length > 0 && uint32(len(data)) != length {
		sess.handleStaleDetection(ctx, ReturnCodeDeviceInvalidSize)
		return "", newError(CodeSymbolStaleDetected, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, ReturnCodeDeviceInvalidSize))
	}

	// parse() mutates symbol fields (Value, Valid, etc.) so it must
	// run under lock to avoid racing with handleNotification.
	sess.cache.lock.Lock()
	value, err := symbol.parse(ctx, data, 0, datatypes)
	if err != nil {
		sess.cache.lock.Unlock()
		return "", newError(CodeValueUnparsable, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}
	symbol.LastUpdateTime = time.Now()
	symbol.Value = value
	sess.cache.lock.Unlock()

	sess.logger.Log(ctx, LevelTrace, "Read from symbol",
		"symbol", symbolName,
		"Value", value)

	return value, nil
}

// symbolSumAddress returns the group and offset for a symbol in a sum command. Prefers the handle:
// process-image group/offset fails in sum reads on some TwinCAT. Caller MUST hold cache.lock.
func symbolSumAddress(sym *symbol) (uint32, uint32) {
	if sym.Handle != 0 {
		return uint32(GroupSymbolValueByHandle), sym.Handle
	}
	if sym.Group != 0 {
		absOffset := sym.Offset
		for p := sym.Parent; p != nil; p = p.Parent {
			absOffset += p.Offset
		}
		return sym.Group, absOffset
	}
	// Handle and Group both zero — shouldn't happen in normal operation.
	// Return handle-based addressing; PLC will return an error for handle 0.
	return uint32(GroupSymbolValueByHandle), sym.Handle
}

// ReadMultipleSymbols reads several symbols in one round-trip into a name to value map. Failures
// are named in a *BatchError (errors.As), the map stays usable; other errors mean no outcome is
// known. Reading none returns nil, nil.
func (sess *Session) ReadMultipleSymbols(ctx context.Context, names []string) (map[string]string, error) {
	if err := sess.requireClient(); err != nil {
		return nil, err
	}
	if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
		return nil, err
	}
	return sess.readMultipleSymbolsRetry(ctx, names, 1)
}

func (sess *Session) readMultipleSymbolsRetry(ctx context.Context, names []string, retriesLeft int) (map[string]string, error) {
	if len(names) == 0 {
		return nil, nil //nolint:nilnil // public contract: an empty request has a nil result
	}
	gen := sess.epoch()
	infos, requests, failed := sess.resolveBatchRead(ctx, names)
	if len(requests) == 0 {
		// Every name failed to resolve; the all-failed contract must not depend on where the items died.
		return nil, newBatchError("read", len(names), 0, failed)
	}
	// The online-change counter rides along as one extra item, so a change the
	// watch has not reported yet cannot slip into these values.
	counter := sess.onlineChange.symHandle.Load()
	counterSize := sess.onlineChange.size.Load()
	if counter != 0 {
		requests = append(requests, SumReadRequest{Group: uint32(GroupSymbolValueByHandle), Offset: counter, Length: counterSize})
	}
	// So does the symbol version, which moves on a full download or restart:
	// without it a session that only polls has nothing watching for those.
	requests = append(requests, SumReadRequest{Group: uint32(GroupSymbolVersion), Length: 1})

	results, err := sess.client.Load().sumReadWithFallback(ctx, requests)
	if err != nil {
		// If a reconnect happened during our operation, retry once with fresh handles
		sess.waitForReconnect()
		if retriesLeft > 0 && sess.epoch() != gen {
			return sess.readMultipleSymbolsRetry(ctx, names, retriesLeft-1)
		}
		return nil, coded(CodeRequestRefused, "ReadMultipleSymbols", err)
	}
	results, again, err := sess.takeBatchGuards(ctx, results, len(requests), len(infos), counter != 0, retriesLeft)
	if err != nil {
		return nil, err
	}
	if again {
		return sess.readMultipleSymbolsRetry(ctx, names, retriesLeft-1)
	}
	// R-CACHE-009: fire online-change detection once per batch for the first stale per-item code
	// (R-SES-011 "once per detection").
	for _, r := range results {
		if stale, _ := detectStaleCache(r.Error); r.Error != ReturnCodeNoErrors && stale {
			sess.handleStaleDetection(ctx, r.Error)
			break
		}
	}
	values, failed := sess.collectBatchRead(ctx, results, infos, failed)
	return values, newBatchError("read", len(names), len(values), failed)
}

// batchReadItem is one resolved name of a batch read.
type batchReadItem struct {
	name   string
	symbol *symbol
}

// resolveBatchRead resolves names into SumRead requests. failed collects every
// name without a value, so a dropped name is never silent.
func (sess *Session) resolveBatchRead(ctx context.Context, names []string) ([]batchReadItem, []SumReadRequest, []BatchItemError) {
	var infos []batchReadItem
	var requests []SumReadRequest
	var failed []BatchItemError
	sess.prefetchHandles(ctx, names)
	for _, name := range names {
		symbol, err := sess.getSymbol(ctx, name)
		if err != nil {
			sess.logger.Debug("error getting symbol for batch read", "error", err, "symbol", name)
			failed = append(failed, BatchItemError{Symbol: name, Skipped: newError(CodeSymbolNotFound, "", err)})
			continue
		}
		// Snapshot Handle under cache.lock: autoReload's zeroOldSymbolHandles writes it there. Length is
		// write-once at construction.
		sess.cache.lock.Lock()
		group, offset := symbolSumAddress(symbol)
		length := symbol.Length
		sess.cache.lock.Unlock()
		infos = append(infos, batchReadItem{name: name, symbol: symbol})
		requests = append(requests, SumReadRequest{Group: group, Offset: offset, Length: length})
	}
	return infos, requests, failed
}

// takeBatchGuards strips the symbol-version and counter items off a batch
// read's results; again means the values may be stale and the read repeats.
func (sess *Session) takeBatchGuards(ctx context.Context, results []SumReadResult, requested int, items int, withCounter bool, retriesLeft int) ([]SumReadResult, bool, error) {
	if len(results) == requested {
		v := results[len(results)-1]
		results = results[:len(results)-1]
		again, err := sess.versionGuard(ctx, v, retriesLeft)
		if again || err != nil {
			return nil, again, err
		}
	}
	if !withCounter || len(results) != items+1 {
		return results, false, nil
	}
	c := results[items]
	results = results[:items]
	counterSize := sess.onlineChange.size.Load()
	if !itemOK(c) || uint32(len(c.Data)) < counterSize ||
		!sess.countSeen(ctx, counterValue(c.Data, counterSize), time.Now()) {
		return results, false, nil
	}
	// Read before the check: wait for it and read again, once.
	if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
		return nil, false, err
	}
	if retriesLeft == 0 {
		return nil, false, newError(CodeReadChangedDuringRead, "ReadMultipleSymbols", nil)
	}
	return nil, true, nil
}

// itemOK reports whether the PLC answered an item without a return code.
func itemOK(r SumReadResult) bool { return r.Error == ReturnCodeNoErrors }

// versionGuard reports a changed symbol version seen on a read; under
// AutoReload the values may come from reassigned handles, so it says read again.
func (sess *Session) versionGuard(ctx context.Context, v SumReadResult, retriesLeft int) (bool, error) {
	if !itemOK(v) || len(v.Data) != 1 {
		return false, nil
	}
	known, changed := sess.symbolVersionSeen(v.Data[0])
	if !changed {
		return false, nil
	}
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolVersionChanged, nil, "via", "read", "old", known, "new", v.Data[0])
	sess.handleStaleDetection(ctx, ReturnCodeDeviceSymbolVersionInvalid)
	if sess.versionStrategy != SymbolVersionAutoReload || retriesLeft == 0 {
		return false, nil
	}
	if err := sess.awaitReload(ctx); err != nil {
		return false, err
	}
	return true, nil
}

// collectBatchRead parses each result into the live cache entry; a result
// without a value, and a name without a result, goes to failed.
func (sess *Session) collectBatchRead(ctx context.Context, results []SumReadResult, infos []batchReadItem, failed []BatchItemError) (map[string]string, []BatchItemError) {
	values := make(map[string]string, len(results))
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	// More results than requests cannot be attributed to symbols: stop rather than guess.
	for i, result := range results[:min(len(results), len(infos))] {
		name := infos[i].name
		if result.Error != ReturnCodeNoErrors {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeReadItemFailed, result.Error, "symbol", name)
			failed = append(failed, BatchItemError{Symbol: name, Error: result.Error})
			continue
		}
		// Re-resolve via cache.symbols: infos[i].symbol may be stranded by a cache swap during the
		// SumRead; parse and Value must hit the live entry or ReadFromSymbol returns "".
		live := sess.cache.symbols[symbolKey(name)]
		if live == nil {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolCacheStranded, nil, "symbol", name)
			failed = append(failed, BatchItemError{Symbol: name, Skipped: newError(CodeSymbolCacheStranded, "", nil)})
			continue
		}
		value, err := live.parse(ctx, result.Data, 0, sess.cache.datatypes)
		if err != nil {
			sess.logger.Debug("error parsing symbol in batch read", "error", err, "symbol", name)
			failed = append(failed, BatchItemError{Symbol: name, Skipped: newError(CodeValueUnparsable, "", err)})
			continue
		}
		live.LastUpdateTime = time.Now()
		live.Value = value
		values[name] = value
	}
	// Fewer results than requests: the tail has no verdict, still a dropped name for the caller.
	for i := len(results); i < len(infos); i++ {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeReadNoResult, nil, "symbol", infos[i].name)
		failed = append(failed, BatchItemError{Symbol: infos[i].name, Skipped: newError(CodeReadNoResult, "", nil)})
	}
	return values, failed
}

// WriteMultipleSymbols writes several symbols in one round-trip into a name to code map. NoErrors
// is 0, so an unwritten symbol is absent, not failed: read failures from the *BatchError
// (errors.As), which says whether the PLC rejected it or it was never sent. Other errors mean no
// outcome is known. Writing none returns nil, nil.
func (sess *Session) WriteMultipleSymbols(ctx context.Context, values map[string]string) (map[string]ReturnCode, error) {
	if err := sess.requireClient(); err != nil {
		return nil, err
	}
	if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
		return nil, err
	}
	return sess.writeMultipleSymbols(ctx, values)
}

// writeMultipleSymbols sends the batch once, like writeToSymbol.
func (sess *Session) writeMultipleSymbols(ctx context.Context, values map[string]string) (map[string]ReturnCode, error) {
	if len(values) == 0 {
		return nil, nil //nolint:nilnil // public contract: an empty request has a nil result
	}

	// Snapshot datatypes under lock
	sess.cache.lock.Lock()
	datatypes := sess.cache.datatypes
	sess.cache.lock.Unlock()

	type symbolInfo struct {
		name   string
		symbol *symbol
	}
	var infos []symbolInfo
	var requests []SumWriteRequest
	// failed collects every symbol not written (pre-flight drops, per-item PLC codes); an absent code
	// would read as NoErrors, i.e. success.
	var failed []BatchItemError

	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	sess.prefetchHandles(ctx, names)
	for name, value := range values {
		symbol, err := sess.getSymbol(ctx, name)
		if err != nil {
			sess.logger.Debug("error getting symbol for batch write", "error", err, "symbol", name)
			failed = append(failed, BatchItemError{
				Symbol:  name,
				Skipped: newError(CodeSymbolNotFound, "", err),
			})
			continue
		}

		sess.cache.lock.Lock()
		data, err := symbol.writeToNode(ctx, value, datatypes)
		sess.cache.lock.Unlock()
		if err != nil {
			sess.logger.Debug("error serializing symbol for batch write", "error", err, "symbol", name)
			failed = append(failed, BatchItemError{
				Symbol:  name,
				Skipped: newError(CodeValueUnserializable, "", err),
			})
			continue
		}

		// Snapshot Handle under cache.lock — see readMultipleSymbolsRetry for rationale.
		sess.cache.lock.Lock()
		group, offset := symbolSumAddress(symbol)
		sess.cache.lock.Unlock()
		req := SumWriteRequest{Group: group, Offset: offset, Data: data}

		infos = append(infos, symbolInfo{name: name, symbol: symbol})
		requests = append(requests, req)
	}

	if len(requests) == 0 {
		// Nothing reached the wire — same shape as any other all-failed batch.
		return nil, newBatchError("write", len(values), 0, sortBatchItems(failed))
	}

	results, err := sess.client.Load().sumWriteWithFallback(ctx, requests)
	if err != nil {
		return nil, coded(CodeRequestRefused, "WriteMultipleSymbols", err)
	}

	// R-CACHE-009: fire online-change detection for first stale per-item code.
	// Once-per-batch semantics — see readMultipleSymbolsRetry for rationale.
	for _, r := range results {
		if r.Error == ReturnCodeNoErrors {
			continue
		}
		if stale, _ := detectStaleCache(r.Error); stale {
			sess.handleStaleDetection(ctx, r.Error)
			break
		}
	}

	codes := make(map[string]ReturnCode, len(results))
	succeeded := 0
	sess.cache.lock.Lock()
	for i, result := range results {
		if i >= len(infos) {
			break // more results than requests; cannot attribute them
		}
		codes[infos[i].name] = result.Error
		if result.Error == ReturnCodeNoErrors {
			succeeded++
		} else {
			failed = append(failed, BatchItemError{Symbol: infos[i].name, Error: result.Error})
		}
		// Invalidate the cached value of successful writes. Re-resolve via cache.symbols: infos[i].symbol
		// may be stranded by a cache swap during the SumWrite.
		if result.Error == ReturnCodeNoErrors {
			if live := sess.cache.symbols[symbolKey(infos[i].name)]; live != nil {
				live.Value = ""
				live.ValueParsed = false
			}
		}
	}
	sess.cache.lock.Unlock()

	// Fewer results than requests: those writes have no verdict at all.
	for i := len(results); i < len(infos); i++ {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeWriteNoResult, nil, "symbol", infos[i].name)
		failed = append(failed, BatchItemError{Symbol: infos[i].name, Skipped: newError(CodeWriteNoResult, "", nil)})
	}

	return codes, newBatchError("write", len(values), succeeded, sortBatchItems(failed))
}

// BatchItemError is the per-item failure of a batch read or write, with the same contract as
// SumNotificationResult: Skipped != nil means the library never sent it or could not use the
// answer and Error is meaningless; otherwise Error is the PLC's return code. Only failures appear.
type BatchItemError struct {
	// Symbol is the symbol name as the caller passed it.
	Symbol string
	// Error is the PLC's per-item return code. Meaningful only when Skipped is nil.
	Error ReturnCode
	// Skipped is non-nil when the library produced no value for this item.
	Skipped error
}

// String renders one item as "MAIN.a (code 0x710)" or "MAIN.a (skipped: ...)".
func (i BatchItemError) String() string {
	if i.Skipped != nil {
		return fmt.Sprintf("%s (skipped: %v)", i.Symbol, i.Skipped)
	}
	return fmt.Sprintf("%s (code 0x%X)", i.Symbol, uint32(i.Error))
}

// BatchError reports the items of a batch read or write that produced no value; successes stay
// in the call's map. It is the only error that leaves the map usable; any other means the
// transport failed and no outcome is known. Recover it with errors.As.
type BatchError struct {
	// Op is "read" or "write".
	Op string
	// Requested is how many symbols the caller asked for.
	Requested int
	// Succeeded is how many produced a valid result.
	Succeeded int
	// Items holds one entry per failed symbol, never empty.
	Items []BatchItemError
}

// maxNamedBatchItems caps the symbols an Error() string names; the full set is in Items.
const maxNamedBatchItems = 8

// Error names the failed symbols and their reasons.
func (e *BatchError) Error() string {
	var b strings.Builder
	fmt.Fprintf(&b, "batch %s: %d of %d symbols failed: ", e.Op, len(e.Items), e.Requested)
	for i, item := range e.Items {
		if i == maxNamedBatchItems {
			fmt.Fprintf(&b, " and %d more", len(e.Items)-i)
			break
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(item.String())
	}
	return b.String()
}

// Unwrap exposes the library-side skip reasons so errors.Is can match the
// ErrBatch* sentinels through the BatchError. Per-item PLC codes are not
// unwrapped: a ReturnCode reached through errors.As would be indistinguishable
// from a call-level failure, which is the ambiguity this type exists to remove.
func (e *BatchError) Unwrap() []error {
	var errs []error
	for _, item := range e.Items {
		if item.Skipped != nil {
			errs = append(errs, item.Skipped)
		}
	}
	return errs
}

// sortBatchItems orders items by symbol name; the write path iterates a map, so otherwise
// the error text differs run to run.
func sortBatchItems(items []BatchItemError) []BatchItemError {
	sort.Slice(items, func(i int, j int) bool { return items[i].Symbol < items[j].Symbol })
	return items
}

// newBatchError builds the error for a batch that had at least one failure.
// Returns nil when items is empty, so call sites can return it unconditionally.
func newBatchError(op string, requested int, succeeded int, items []BatchItemError) error {
	if len(items) == 0 {
		return nil
	}
	return &BatchError{Op: op, Requested: requested, Succeeded: succeeded, Items: items}
}
