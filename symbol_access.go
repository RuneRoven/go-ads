package ads

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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
		return fmt.Errorf("write to %q: %w", symbolName, err)
	}

	// Serialize under cache.lock like the parse paths: a child rebuild swaps
	// symbol.Children, and writeToNode walks it.
	sess.cache.lock.Lock()
	handle := symbol.Handle
	data, err := symbol.writeToNode(value, sess.cache.datatypes)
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
			sess.handleStaleDetection(rc)
		}
		return plcVerdict(CodeWriteItemFailed, "WriteToSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}

	// Invalidate cached value so the next ReadFromSymbol fetches fresh data.
	// Re-resolve via cache.symbols: the symbol pointer captured at the top of
	// this function may be stranded if loadSymbols swapped the cache during
	// the Write roundtrip. writeMultipleSymbols uses the same pattern at
	// the per-item commit site; symmetric here.
	sess.cache.lock.Lock()
	if live := sess.cache.symbols[symbolKey(symbolName)]; live != nil {
		live.Value = ""
		live.ValueParsed = false
	}
	sess.cache.lock.Unlock()

	sess.logger.Log(context.Background(), LevelTrace, "wrote to symbol",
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
		return "", fmt.Errorf("read %q: %w", symbolName, err)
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
			sess.handleStaleDetection(rc)
		}
		// If a reconnect happened during our operation, retry once with fresh handles
		sess.waitForReconnect()
		if retriesLeft > 0 && sess.epoch() != gen {
			return sess.readFromSymbolRetry(ctx, symbolName, retriesLeft-1)
		}
		return "", plcVerdict(CodeReadItemFailed, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}

	// R-CACHE-009 supplementary detection: the cached symbol.Length disagreeing
	// with the PLC-returned payload length indicates an online change (e.g.
	// operator toggled nProbeA INT↔LREAL). The PLC ships data of the new size,
	// but our cache still has the old size — parse() would fail with
	// "symbol.Length N exceeds data buffer size M" and never surface a
	// ReturnCode, so handleStaleDetection would be bypassed. Detect here
	// (Session-wrapper layer where sess is in scope) and dispatch the
	// configured strategy. Returns a ReturnCode-typed error so chained
	// errors.As on the caller side keeps matching.
	if data != nil && length > 0 && uint32(len(data)) != length {
		sess.handleStaleDetection(ReturnCodeDeviceInvalidSize)
		return "", newError(CodeSymbolStaleDetected, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, ReturnCodeDeviceInvalidSize))
	}

	// parse() mutates symbol fields (Value, Valid, etc.) so it must
	// run under lock to avoid racing with handleNotification.
	sess.cache.lock.Lock()
	value, err := symbol.parse(data, 0, datatypes)
	if err != nil {
		sess.cache.lock.Unlock()
		return "", newError(CodeValueUnparsable, "ReadFromSymbol", fmt.Errorf("%q: %w", symbolName, err))
	}
	symbol.LastUpdateTime = time.Now()
	symbol.Value = value
	sess.cache.lock.Unlock()

	sess.logger.Log(context.Background(), LevelTrace, "Read from symbol",
		"symbol", symbolName,
		"Value", value)

	return value, nil
}

// symbolSumAddress returns the group and offset for a symbol inside a sum command.
// Prefers handle-based addressing, because direct group/offset with process image
// groups does not work inside sum reads on some TwinCAT versions even with correct
// offsets; falls back to direct when no handle exists yet. Caller MUST hold
// cache.lock -- it reads sym.Handle.
func symbolSumAddress(sym *symbol) (group, offset uint32) {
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

// ReadMultipleSymbols reads several symbols in one round-trip, returning a map of
// name to parsed value for those that succeeded. Failures are named in a
// *BatchError (errors.As), and the map stays usable -- one absent symbol in forty
// leaves thirty-nine present. Any other error means the transport failed and no
// outcome is known. Reading none returns nil, nil.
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
		return nil, nil
	}

	gen := sess.epoch()

	// Resolve symbols and build SumRead requests
	type symbolInfo struct {
		name   string
		symbol *symbol
	}
	var infos []symbolInfo
	var requests []SumReadRequest
	// failed accumulates one entry per symbol that yields no value, from every
	// site that can drop one: resolve failure here, then per-item PLC code,
	// cache swap and parse failure in the decode loop below. All of them ride
	// out in a single *BatchError so a dropped name is never silent.
	var failed []BatchItemError

	sess.prefetchHandles(ctx, names)
	for _, name := range names {
		symbol, err := sess.getSymbol(ctx, name)
		if err != nil {
			sess.logger.Debug("error getting symbol for batch read", "error", err, "symbol", name)
			failed = append(failed, BatchItemError{
				Symbol:  name,
				Skipped: fmt.Errorf("%w: %w", ErrBatchSymbolUnresolved, err),
			})
			continue
		}
		// Snapshot Handle under cache.lock — autoReload's zeroOldSymbolHandles
		// writes symbol.Handle under cache.lock, so racing reads here without
		// the lock would trip -race and could see an in-flight zero. Length is
		// write-once at construction; snapshot it together for symmetry.
		sess.cache.lock.Lock()
		group, offset := symbolSumAddress(symbol)
		length := symbol.Length
		sess.cache.lock.Unlock()
		infos = append(infos, symbolInfo{name: name, symbol: symbol})
		requests = append(requests, SumReadRequest{Group: group, Offset: offset, Length: length})
	}

	if len(requests) == 0 {
		// Every name failed to resolve. Same shape as any other all-failed
		// batch: the contract must not depend on where in the call the items
		// died, nor on how many were asked for.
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

	results, err := sess.client.Load().SumRead(ctx, requests)
	if err != nil {
		// If a reconnect happened during our operation, retry once with fresh handles
		sess.waitForReconnect()
		if retriesLeft > 0 && sess.epoch() != gen {
			return sess.readMultipleSymbolsRetry(ctx, names, retriesLeft-1)
		}
		return nil, fmt.Errorf("batch read failed: %w", err)
	}
	if len(results) == len(requests) {
		v := results[len(results)-1]
		results = results[:len(results)-1]
		if v.Error == ReturnCodeNoErrors && len(v.Data) == 1 {
			if known, changed := sess.symbolVersionSeen(v.Data[0]); changed {
				sess.logger.Info("symbol version changed (seen on a read)", "old", known, "new", v.Data[0])
				sess.handleStaleDetection(ReturnCodeDeviceSymbolVersionInvalid)
				if sess.versionStrategy == SymbolVersionAutoReload && retriesLeft > 0 {
					// These values may come from handles the download gave to other
					// variables: wait for the reload and read again.
					if err := sess.awaitReload(ctx); err != nil {
						return nil, err
					}
					return sess.readMultipleSymbolsRetry(ctx, names, retriesLeft-1)
				}
			}
		}
	}
	if counter != 0 && len(results) == len(infos)+1 {
		c := results[len(infos)]
		results = results[:len(infos)]
		if c.Error == ReturnCodeNoErrors && uint32(len(c.Data)) >= counterSize &&
			sess.countSeen(counterValue(c.Data, counterSize), time.Now()) {
			// Read before the check: wait for it and read again, once.
			if err := sess.awaitOnlineChangeCheck(ctx); err != nil {
				return nil, err
			}
			if retriesLeft == 0 {
				return nil, newError(CodeReadChangedDuringRead, "ReadMultipleSymbols", nil)
			}
			return sess.readMultipleSymbolsRetry(ctx, names, retriesLeft-1)
		}
	}

	// R-CACHE-009: fire online-change detection for first stale per-item code.
	// Once-per-batch semantics avoid callback amplification when N items in
	// the same response carry the same stale code (R-SES-011 "once per
	// detection").
	for _, r := range results {
		if r.Error == ReturnCodeNoErrors {
			continue
		}
		if stale, _ := detectStaleCache(r.Error); stale {
			sess.handleStaleDetection(r.Error)
			break
		}
	}

	values := make(map[string]string, len(results))
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()

	for i, result := range results {
		if i >= len(infos) {
			// More results than requests: the response cannot be attributed to
			// symbols, so stop rather than guess.
			break
		}
		if result.Error != ReturnCodeNoErrors {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeReadItemFailed, result.Error, "symbol read error in batch", "symbol", infos[i].name)
			failed = append(failed, BatchItemError{Symbol: infos[i].name, Error: result.Error})
			continue
		}
		// Re-resolve via cache.symbols: infos[i].symbol may be stranded if
		// loadSymbols swapped the cache during the SumRead roundtrip. Parse
		// + Value mutation must target the live entry, otherwise
		// ReadFromSymbol returns "" while parse silently writes the orphan.
		live := sess.cache.symbols[symbolKey(infos[i].name)]
		if live == nil {
			logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolCacheStranded, nil, "batch read result for symbol no longer in cache; skipping", "symbol", infos[i].name)
			failed = append(failed, BatchItemError{Symbol: infos[i].name, Skipped: newError(CodeSymbolCacheStranded, "", nil)})
			continue
		}
		value, err := live.parse(result.Data, 0, sess.cache.datatypes)
		if err != nil {
			sess.logger.Debug("error parsing symbol in batch read", "error", err, "symbol", infos[i].name)
			failed = append(failed, BatchItemError{
				Symbol:  infos[i].name,
				Skipped: newError(CodeValueUnparsable, "", err),
			})
			continue
		}
		now := time.Now()
		live.LastUpdateTime = now
		live.Value = value
		values[infos[i].name] = value
	}

	// Fewer results than requests: the tail has no verdict at all, which is
	// still a dropped name from the caller's side.
	for i := len(results); i < len(infos); i++ {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeReadNoResult, nil, "no batch read result for symbol", "symbol", infos[i].name)
		failed = append(failed, BatchItemError{Symbol: infos[i].name, Skipped: newError(CodeReadNoResult, "", nil)})
	}

	return values, newBatchError("read", len(names), len(values), failed)
}

// WriteMultipleSymbols writes several symbols in one round-trip, returning a map
// of name to per-symbol code for those that reached the PLC.
//
// Do not read success from the map alone: NoErrors is 0, so a symbol that was
// never written is indistinguishable from one that succeeded. Failures are named
// in a *BatchError (errors.As), which says whether the PLC rejected it or the
// library never sent it; any other error means the transport failed and no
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
		return nil, nil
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
	// failed accumulates one entry per symbol that was not written: the two
	// pre-flight drops here, plus the per-item PLC codes below. Without it a
	// dropped write is absent from codes and reads as the zero value, i.e. as
	// success — the one finding in this API that can move a physical output.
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
				Skipped: fmt.Errorf("%w: %w", ErrBatchSymbolUnresolved, err),
			})
			continue
		}

		sess.cache.lock.Lock()
		data, err := symbol.writeToNode(value, datatypes)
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

	results, err := sess.client.Load().SumWrite(ctx, requests)
	if err != nil {
		return nil, fmt.Errorf("batch write failed: %w", err)
	}

	// R-CACHE-009: fire online-change detection for first stale per-item code.
	// Once-per-batch semantics — see readMultipleSymbolsRetry for rationale.
	for _, r := range results {
		if r.Error == ReturnCodeNoErrors {
			continue
		}
		if stale, _ := detectStaleCache(r.Error); stale {
			sess.handleStaleDetection(r.Error)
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
		// Invalidate cached value for successful writes so next read is fresh.
		// Re-resolve via cache.symbols: infos[i].symbol may be stranded if
		// loadSymbols swapped during the SumWrite roundtrip; clearing the
		// orphan would leave the live entry showing stale Value.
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
		logCode(ctx, sess.logger, slog.LevelWarn, CodeWriteNoResult, nil, "no batch write result for symbol", "symbol", infos[i].name)
		failed = append(failed, BatchItemError{Symbol: infos[i].name, Skipped: newError(CodeWriteNoResult, "", nil)})
	}

	return codes, newBatchError("write", len(values), succeeded, sortBatchItems(failed))
}
