package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

// sleepCtx sleeps for d or returns early on ctx cancellation.
// Returns ctx.Err() on cancellation, nil otherwise. Non-positive d
// returns nil immediately without checking ctx (matches time.Sleep
// semantics).
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// isChunkedDownloadUnsupportedErr reports whether err from the first
// chunked-download Read indicates the PLC genuinely does not implement
// offset-based reads on the upload groups (TwinCAT 2 behaviour).
// Conservative: only ADS-level rejections that name the service / offset
// as the cause count. Transport, context, marshaling, and arbitrary
// device errors are deliberately excluded so a transient failure cannot
// poison the session-wide ChunkedDownloadSupported flag.
func isChunkedDownloadUnsupportedErr(err error) bool {
	var rc ReturnCode
	if !errors.As(err, &rc) {
		return false
	}
	switch rc {
	case ReturnCodeDeviceServiceNotSupported, // 0x701
		ReturnCodeDeviceInvalidOffset: // 0x703
		return true
	default:
		return false
	}
}

// ListSymbols returns the full symbol table.
// Requires LoadSymbols() or LoadSymbolsSlow() to have been called first.
// Returns an error if full discovery has not been performed.
//
// ListSymbols returns read-only SymbolViews for every symbol discovered
// via LoadSymbols/LoadSymbolsSlow. Keys are PLC-cased FullNames.
func (sess *Session) ListSymbols() (map[string]SymbolView, error) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if !sess.cache.symbolsFullyLoaded {
		return nil, newError(CodeSymbolNotLoaded, "", errors.New("call LoadSymbols() or LoadSymbolsSlow() first"))
	}
	out := make(map[string]SymbolView, len(sess.cache.symbols))
	for _, v := range sess.cache.symbols {
		out[v.FullName] = v.view(sess)
	}
	return out, nil
}

// LoadSymbols performs full symbol and datatype discovery from the PLC.
// After calling this, ListSymbols() returns all symbols, and struct/array
// children are available. Write operations with type aliases also work.
// This downloads the entire symbol and datatype tables in single requests,
// which may cause real-time jitter on the PLC. For large programs, consider
// LoadSymbolsSlow() instead.
func (sess *Session) LoadSymbols(ctx context.Context) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	// Refuse outside RUN rather than produce a misleading failure: in CONFIG the
	// runtime port does not exist, so this cannot succeed, and the PLC's answer is
	// an AMS "port not found" rather than anything about symbols. Permits when no
	// state has been observed — see requireRunningRuntime.
	if err := sess.requireRunningRuntime("LoadSymbols"); err != nil {
		return err
	}
	err := sess.loadSymbols(ctx)
	if err != nil {
		return err
	}
	sess.cache.lock.Lock()
	sess.cache.symbolsFullyLoaded = true
	sess.cache.onDemandSymbols = map[string]bool{}
	sess.cache.lock.Unlock()
	return nil
}

// SlowDiscoveryConfig configures chunked symbol table download.
type SlowDiscoveryConfig struct {
	// ChunkSize is the number of bytes to download per request.
	// Default: 4096 bytes.
	ChunkSize uint32

	// ChunkDelay is the delay between chunk requests, giving the PLC
	// time to handle its real-time tasks. Default: 100ms.
	ChunkDelay time.Duration
}

// applyDefaults fills in zero-valued fields with sensible defaults.
func (cfg *SlowDiscoveryConfig) applyDefaults() {
	if cfg.ChunkSize == 0 {
		cfg.ChunkSize = 4096
	}
	if cfg.ChunkDelay == 0 {
		cfg.ChunkDelay = 100 * time.Millisecond
	}
}

// LoadSymbolsSlow downloads the full symbol table in chunks with delays
// between each chunk, to minimize disruption to the PLC's real-time task.
// If the PLC does not support offset-based chunked reads, it falls back
// to downloading each table in a single request with a delay between them.
func (sess *Session) LoadSymbolsSlow(ctx context.Context, cfg SlowDiscoveryConfig) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	// Gated like LoadSymbols: which discovery mode a caller picked should not change
	// whether a PLC in CONFIG produces a clear refusal or an obscure AMS error. The
	// unexported loadSymbols stays ungated on purpose — the reconnect loop calls it
	// and handles the not-running case itself.
	if err := sess.requireRunningRuntime("LoadSymbolsSlow"); err != nil {
		return err
	}
	cfg.applyDefaults()

	// Step 1: Read symbol version
	version, err := sess.client.Load().GetSymbolVersion(ctx)
	if err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err, "failed to read symbol version during slow discovery")
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	// Step 2: Get upload info (small request)
	uploadInfo, err := sess.client.Load().GetSymbolUploadInfo(ctx)
	if err != nil {
		return fmt.Errorf("failed to get symbol upload info: %w", err)
	}

	if err := sleepCtx(ctx, cfg.ChunkDelay); err != nil {
		return err
	}

	// Step 3: Download datatypes in chunks
	datatypesData, err := sess.client.Load().DownloadInChunks(ctx,
		uint32(GroupSymbolDataTypeUpload),
		uploadInfo.DataTypeLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download datatypes in one request
		sess.logger.Info("chunked datatype download failed, falling back to single request", "error", err)
		datatypesData, err = sess.client.Load().DownloadDataTypes(ctx, uploadInfo.DataTypeLength)
		if err != nil {
			return fmt.Errorf("failed to download datatypes: %w", err)
		}
	}
	datatypes, err := parseUploadSymbolInfoDataTypes(datatypesData, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse datatypes: %w", err)
	}

	if err := sleepCtx(ctx, cfg.ChunkDelay); err != nil {
		return err
	}

	// Step 4: Download symbols in chunks
	symbolsData, err := sess.client.Load().DownloadInChunks(ctx,
		uint32(GroupSymbolUpload),
		uploadInfo.SymbolLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download symbols in one request
		sess.logger.Info("chunked symbol download failed, falling back to single request", "error", err)
		symbolsData, err = sess.client.Load().DownloadSymbolList(ctx, uploadInfo.SymbolLength)
		if err != nil {
			return fmt.Errorf("failed to download symbols: %w", err)
		}
	}
	symbols, err := parseUploadSymbolInfoSymbols(symbolsData, datatypes, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse symbols: %w", err)
	}

	// Step 5: Store results
	sess.cache.lock.Lock()
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	// Stamp the session's logger onto every symbol as the cache takes ownership,
	// so records produced later while parsing or serialising them reach the
	// caller's handler instead of stderr. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(sess.client.Load(), retired)
	sess.cache.symbols = symbols
	sess.cache.symbolsFullyLoaded = true
	sess.cache.onDemandSymbols = map[string]bool{}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	sess.logger.Info("slow symbol discovery complete",
		"symbolCount", uploadInfo.SymbolCount,
		"datatypeCount", uploadInfo.DataTypeCount)

	return nil
}

// downloadInChunks reads a large blob in chunkSize pieces via the Read command's
// offset, with an optional inter-chunk delay, so the loaders do not overwhelm the
// PLC's real-time loop. Returns immediately when chunking is already known to be
// unsupported, so the caller takes the single-request fallback.
func (c *Client) DownloadInChunks(ctx context.Context, group uint32, totalLength uint32, chunkSize uint32, delay time.Duration) ([]byte, error) {
	if totalLength == 0 {
		return []byte{}, nil
	}
	if c.capabilities.ChunkedDownloadCheckedLoad() && !c.capabilities.ChunkedDownloadSupportedLoad() {
		return nil, fmt.Errorf("chunked download not supported by this PLC")
	}
	const maxDownloadSize = 64 * 1024 * 1024 // 64 MB sanity limit
	if totalLength > maxDownloadSize {
		return nil, fmt.Errorf("download size %d exceeds sanity limit of %d bytes", totalLength, maxDownloadSize)
	}
	result := make([]byte, 0, totalLength)
	var offset uint32
	for offset < totalLength {
		remaining := totalLength - offset
		readLen := chunkSize
		if remaining < readLen {
			readLen = remaining
		}
		chunk, err := c.Read(ctx, group, offset, readLen)
		if err != nil {
			// Flip the capability only on an unambiguous "not implemented", and only
			// on the first chunk: a transient error would otherwise poison the
			// session-wide flag and send every later call down the fallback.
			if offset == 0 && !c.capabilities.ChunkedDownloadCheckedLoad() && isChunkedDownloadUnsupportedErr(err) {
				c.capabilities.ChunkedDownloadSupportedStore(false)
				c.capabilities.ChunkedDownloadCheckedStore(true)
			}
			return nil, fmt.Errorf("chunk read at offset %d failed: %w", offset, err)
		}
		if len(chunk) == 0 {
			return nil, fmt.Errorf("chunk read at offset %d returned empty response", offset)
		}
		result = append(result, chunk...)
		offset += uint32(len(chunk))
		if offset < totalLength && delay > 0 {
			if err := sleepCtx(ctx, delay); err != nil {
				return nil, err
			}
		}
	}
	if !c.capabilities.ChunkedDownloadCheckedLoad() {
		c.capabilities.ChunkedDownloadSupportedStore(true)
		c.capabilities.ChunkedDownloadCheckedStore(true)
	}
	if uint32(len(result)) != totalLength {
		return nil, fmt.Errorf("downloaded %d bytes but expected %d", len(result), totalLength)
	}
	return result, nil
}

// GetSymbol returns a read-only SymbolView for the named symbol.
// Resolves on-demand if the symbol is not in the cache (single-symbol
// lookup against the PLC).
func (sess *Session) GetSymbol(ctx context.Context, symbolName string) (SymbolView, error) {
	sym, err := sess.getSymbol(ctx, symbolName)
	if err != nil {
		return SymbolView{}, err
	}
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	return sym.view(sess), nil
}

// logSymbolGot traces a symbol without handing the live *symbol to the logger:
// slog would format it by reflection, reading the very fields updateValue writes
// under cache.lock from the recvWorker. -race stayed green only because slog skips
// args at a disabled level, so the defect was armed for the field, never CI. The
// snapshot is taken under the lock and logged after releasing it.
func (sess *Session) logSymbolGot(sym *symbol) {
	ctx := context.Background()
	if !sess.logger.Enabled(ctx, LevelTrace) {
		return
	}
	sess.cache.lock.Lock()
	name, handle, dataType := sym.FullName, sym.Handle, sym.DataType
	value, valid, parsed, updated := sym.Value, sym.Valid, sym.ValueParsed, sym.LastUpdateTime
	sess.cache.lock.Unlock()
	sess.logger.Log(ctx, LevelTrace, "symbol got",
		"symbol", name, "handle", handle, "dataType", dataType,
		"value", value, "valid", valid, "valueParsed", parsed, "lastUpdate", updated)
}

// getSymbol returns the internal *symbol for the named symbol. Used by
// in-package code paths that need direct access to mutable symbol state
// (notifications, reads, writes). External callers should use GetSymbol.
// symbolLookupError codes a lookup the PLC refused because it does not know
// the name; any other failure keeps its own code.
func symbolLookupError(name string, err error) error {
	if !errors.Is(err, ReturnCodeDeviceSymbolNoFound) {
		return fmt.Errorf("symbol %q: %w", name, err)
	}
	return newError(CodeSymbolNotFound, "", fmt.Errorf("symbol %q: %w", name, err))
}

func (sess *Session) getSymbol(ctx context.Context, symbolName string) (*symbol, error) {
	sess.cache.lock.Lock()
	localSymbol, ok := sess.cache.symbols[symbolKey(symbolName)]
	needHandle := ok && localSymbol.Handle == 0
	sess.cache.lock.Unlock()

	if ok {
		if needHandle {
			if err := sess.requireClient(); err != nil {
				return nil, err
			}
			// Network I/O must happen outside the lock to avoid deadlock
			// with handleNotification which also acquires cache.lock.
			handle, err := sess.client.Load().GetHandleByName(ctx, symbolName)
			if err != nil {
				return nil, err
			}
			sess.cache.lock.Lock()
			// Re-check the cache map for our entry. LoadSymbols /
			// reloadSymbolsAndResubscribe can swap sess.cache.symbols
			// wholesale while GetHandleByName is in flight. If the swap
			// happened, localSymbol now points to a stranded *symbol —
			// writing the acquired handle into it would leak the PLC
			// handle (no live cache entry tracks it) and leave the live
			// entry with Handle=0.
			currentEntry, stillInMap := sess.cache.symbols[symbolKey(symbolName)]
			swapped := !stillInMap || currentEntry != localSymbol
			switch {
			case swapped:
				sess.cache.lock.Unlock()
				sess.releaseSymbolHandle(ctx, symbolName, handle, "failed to release orphan symbol handle after cache swap")
				return nil, newError(CodeSymbolCacheStranded, "", fmt.Errorf("cache reloaded while getting the handle of %q; retry", symbolName))
			case localSymbol.Handle != 0:
				// Another goroutine set the handle while we were waiting — release ours.
				sess.cache.lock.Unlock()
				sess.releaseSymbolHandle(ctx, symbolName, handle, "failed to release duplicate symbol handle")
			default:
				localSymbol.Handle = handle
				sess.cache.lock.Unlock()
			}
		}
		sess.logSymbolGot(localSymbol)
		return localSymbol, nil
	}

	// On-demand resolution: query the PLC for this specific symbol
	if err := sess.requireClient(); err != nil {
		return nil, err
	}
	gen := sess.epoch()
	sym, err := sess.client.Load().GetSymbolInfoByName(ctx, symbolName)
	if err != nil {
		return nil, symbolLookupError(symbolName, err)
	}
	// Members are linked before the symbol is shared; an incomplete lookup is
	// not cached, so the next call asks again.
	if err := sess.ensureTypes(ctx, []*symbol{sym}); err != nil {
		return nil, fmt.Errorf("symbol %q: %w", symbolName, err)
	}

	handle, err := sess.client.Load().GetHandleByName(ctx, symbolName)
	if err != nil {
		return nil, symbolLookupError(symbolName, err)
	}
	sym.Handle = handle

	sess.cache.lock.Lock()
	// A reload meanwhile may have left sym unlinked and describes another cache.
	if sess.epoch() != gen {
		sess.cache.lock.Unlock()
		sess.releaseSymbolHandle(ctx, symbolName, handle, "failed to release symbol handle after a reload during resolution")
		return nil, newError(CodeSymbolCacheStranded, "", fmt.Errorf("cache reloaded while resolving %q; retry", symbolName))
	}
	// Check if another goroutine resolved this symbol while we were waiting
	if existing, ok := sess.cache.symbols[symbolKey(symbolName)]; ok {
		sess.cache.lock.Unlock()
		sess.releaseSymbolHandle(ctx, symbolName, handle, "failed to release duplicate symbol handle")
		return existing, nil
	}
	stampLogger(sym, sess.logger, 0)
	sess.cache.symbols[symbolKey(symbolName)] = sym
	sess.cache.onDemandSymbols[symbolKey(symbolName)] = true
	sess.cache.lock.Unlock()

	// Debug, not Info: one record per symbol per resolution. A consumer with 40
	// symbols got 40 of these against a handful of lines that actually describe the
	// connection, which is what drove benthos-umh to filter any Info record
	// carrying a symbol attribute. Per-item bookkeeping is Debug; per-connection
	// events stay Info.
	sess.logger.Debug("symbol resolved on-demand",
		"symbol", symbolName,
		"dataType", sym.DataType,
		"length", sym.Length)

	return sym, nil
}

// releaseSymbolHandle gives back a handle no cache entry keeps; failure is only logged.
func (sess *Session) releaseSymbolHandle(ctx context.Context, name string, handle uint32, warning string) {
	if err := sess.client.Load().ReleaseHandle(ctx, handle); err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolHandleReleaseFailed, err, warning, "symbol", name, "handle", handle)
	}
}

// getSymbolInfoByName queries a single symbol's metadata from the PLC
// using GroupSymbolInfoByNameEx (0xF009).
// GetSymbolInfoByName resolves a single symbol on the PLC and returns a
// populated symbol with Group, Offset, Length, DataType, etc. Does NOT
// populate Children (struct / array children require full discovery via
// LoadSymbols / LoadSymbolList + LoadDataTypes). This is a raw RPC and bypasses the symbol cache; the caller is responsible for decoding the response.
func (c *Client) GetSymbolInfoByName(ctx context.Context, symbolName string) (*symbol, error) {
	resp, err := c.WriteRead(
		ctx,
		uint32(GroupSymbolInfoByNameEx),
		0,
		2048,
		append([]byte(symbolName), 0),
	)
	if err != nil {
		return nil, fmt.Errorf("GetSymbolInfoByName(%s) failed: %w", symbolName, err)
	}
	return parseSymbolInfo(resp, symbolName)
}

// parseSymbolInfo decodes one 0xF009 answer. Names are read by their declared
// length, so the garbage TC2 2.11 leaves where the terminating NUL belongs is skipped.
func parseSymbolInfo(resp []byte, symbolName string) (*symbol, error) {
	buff := bytes.NewBuffer(resp)
	entry := symbolEntry{}
	if err := binary.Read(buff, binary.LittleEndian, &entry); err != nil {
		return nil, fmt.Errorf("failed to parse symbol entry for %s: %w", symbolName, err)
	}
	name := make([]byte, entry.NameLength)
	if err := binary.Read(buff, binary.LittleEndian, name); err != nil {
		return nil, fmt.Errorf("reading symbol name for %s: %w", symbolName, err)
	}
	buff.Next(1) // null terminator
	dt := make([]byte, entry.TypeLength)
	if err := binary.Read(buff, binary.LittleEndian, dt); err != nil {
		return nil, fmt.Errorf("reading symbol type for %s: %w", symbolName, err)
	}
	buff.Next(1) // null terminator
	comment := make([]byte, entry.CommentLength)
	if err := binary.Read(buff, binary.LittleEndian, comment); err != nil {
		return nil, fmt.Errorf("reading symbol comment for %s: %w", symbolName, err)
	}
	dataType := normalizeStringDataType(cString(dt))
	flags := SymbolFlag(entry.Flags)
	return &symbol{
		FullName:       cString(name), // PLC-returned casing (authoritative)
		Name:           cString(name),
		DataType:       dataType,
		Comment:        cString(comment),
		Group:          entry.IGroup,
		Offset:         entry.IOffs,
		Length:         entry.Size,
		BaseType:       ADSDataType(entry.DataType),
		Flags:          flags,
		ContextMask:    flags.ContextMask(),
		LastUpdateTime: time.Now(),
	}, nil
}

// GetHandleByName resolves a symbol name to its PLC-side handle; no cache. Handles
// are reference counted per name and outlive the connection: release each lookup.
func (c *Client) GetHandleByName(ctx context.Context, symbolName string) (uint32, error) {
	resp, err := c.WriteRead(ctx, uint32(GroupSymbolHandleByName), 0, 4, append([]byte(symbolName), 0))
	if err != nil {
		return 0, fmt.Errorf("getting handle for %q: %w", symbolName, err)
	}
	if len(resp) < 4 {
		return 0, fmt.Errorf("getting handle for %q: response too short (%d bytes)", symbolName, len(resp))
	}
	return binary.LittleEndian.Uint32(resp), nil
}

// GetSymbolUploadInfo reads the symbol-table size header from the PLC.
// Tries extended info (0xF00F, 24 bytes) first; falls back to basic info
// (0xF00C, 16 bytes) for older PLCs. Used by LoadSymbols / LoadSymbolList /
// LoadDataTypes to size the subsequent download. This is a raw RPC and bypasses the symbol cache; the caller is responsible for decoding the response.
func (c *Client) GetSymbolUploadInfo(ctx context.Context) (SymbolUploadInfo, error) {
	var uploadInfo SymbolUploadInfo
	res, err := c.Read(ctx, uint32(GroupSymbolUploadInfo2), 0, 24)
	if err != nil {
		c.logger.Debug("GroupSymbolUploadInfo2 not supported, falling back to GroupSymbolUploadInfo", "error", err)
		res, err = c.Read(ctx, uint32(GroupSymbolUploadInfo), 0, 16)
		if err != nil {
			return uploadInfo, fmt.Errorf("GetSymbolUploadInfo failed: %w", err)
		}
	}
	buff := bytes.NewBuffer(res)
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.SymbolCount); err != nil {
		return uploadInfo, fmt.Errorf("reading SymbolCount: %w", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.SymbolLength); err != nil {
		return uploadInfo, fmt.Errorf("reading SymbolLength: %w", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.DataTypeCount); err != nil {
		return uploadInfo, fmt.Errorf("reading DataTypeCount: %w", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.DataTypeLength); err != nil {
		return uploadInfo, fmt.Errorf("reading DataTypeLength: %w", err)
	}
	if buff.Len() >= 8 {
		if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.ExtraCount); err != nil {
			return uploadInfo, fmt.Errorf("reading ExtraCount: %w", err)
		}
		if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.ExtraLength); err != nil {
			return uploadInfo, fmt.Errorf("reading ExtraLength: %w", err)
		}
	}
	return uploadInfo, nil
}

// DownloadSymbolList downloads the raw symbol-table bytes (group 0xF00B).
// Caller decodes per parseUploadSymbolInfoSymbols. This is a raw RPC and bypasses the symbol cache; the caller is responsible for decoding the response.
func (c *Client) DownloadSymbolList(ctx context.Context, length uint32) ([]byte, error) {
	res, err := c.Read(ctx, uint32(GroupSymbolUpload), 0, length)
	if err != nil {
		return nil, fmt.Errorf("DownloadSymbolList failed: %w", err)
	}
	return res, nil
}

// DownloadDataTypes downloads the raw datatype-table bytes (group 0xF00E).
// Caller decodes via parseUploadSymbolInfoDataTypes. This is a raw RPC and bypasses the symbol cache; the caller is responsible for decoding the response.
func (c *Client) DownloadDataTypes(ctx context.Context, length uint32) ([]byte, error) {
	res, err := c.Read(ctx, uint32(GroupSymbolDataTypeUpload), 0x0, length)
	if err != nil {
		return nil, fmt.Errorf("DownloadDataTypes failed: %w", err)
	}
	return res, nil
}

// GetSymbolVersion reads the current PLC symbol version (single byte).
// Increments on online-change or download. This is a raw RPC and bypasses the symbol cache; the caller is responsible for decoding the response.
func (c *Client) GetSymbolVersion(ctx context.Context) (uint8, error) {
	data, err := c.Read(ctx, uint32(GroupSymbolVersion), 0, 1)
	if err != nil {
		return 0, fmt.Errorf("failed to read symbol version: %w", err)
	}
	if len(data) < 1 {
		return 0, fmt.Errorf("symbol version response too short: %d bytes", len(data))
	}
	return data[0], nil
}

// CheckSymbolVersion compares the current PLC symbol version against the stored version.
// Returns true if the version has changed. It only reports: RefreshSymbols
// reloads, and the session already watches the version on its own (heartbeat
// and every ReadMultipleSymbols). The version does not move on an online
// change; the session's online-change watch catches those.
func (sess *Session) CheckSymbolVersion(ctx context.Context) (changed bool, err error) {
	if err := sess.requireClient(); err != nil {
		return false, err
	}
	version, err := sess.client.Load().GetSymbolVersion(ctx)
	if err != nil {
		return false, err
	}
	sess.cache.lock.Lock()
	oldVersion := sess.cache.symbolVersion
	sess.cache.lock.Unlock()
	if version != oldVersion {
		sess.logger.Info("symbol version changed",
			"old", oldVersion,
			"new", version)
		return true, nil
	}
	return false, nil
}

// RefreshSymbols reloads the symbol table if the symbol version has changed.
// It releases old handles, reloads symbol/datatype tables, and re-acquires handles for active symbols.
func (sess *Session) RefreshSymbols(ctx context.Context) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	changed, err := sess.CheckSymbolVersion(ctx)
	if err != nil {
		return err
	}
	if !changed {
		return nil
	}

	// Released in the background, except those subscriptions were added with:
	// releasing those ended the subscriptions.
	sess.cache.lock.Lock()
	retired := retireHandles(sess.cache.symbols)
	sess.cache.lock.Unlock()
	sess.releaseRetiredHandles(sess.client.Load(), retired)

	// Reload symbols
	err = sess.loadSymbols(ctx)
	if err != nil {
		return fmt.Errorf("failed to refresh symbols: %w", err)
	}

	sess.cache.lock.Lock()
	v := sess.cache.symbolVersion
	sess.cache.lock.Unlock()
	sess.logger.Info("symbols refreshed", "version", v)
	return nil
}

// LoadSymbolList downloads only the symbol table (0xF00B) from the PLC in chunks.
// This is the smaller of the two tables and enables browsing top-level symbol names.
// After calling this, BrowseSymbols() can list root symbols and navigate by prefix.
// To also expand struct/array children, call LoadDataTypes() afterwards.
func (sess *Session) LoadSymbolList(ctx context.Context, cfg SlowDiscoveryConfig) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	cfg.applyDefaults()

	// Read symbol version
	version, err := sess.client.Load().GetSymbolVersion(ctx)
	if err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err, "failed to read symbol version during LoadSymbolList")
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	// Get upload info
	uploadInfo, err := sess.client.Load().GetSymbolUploadInfo(ctx)
	if err != nil {
		return fmt.Errorf("failed to get symbol upload info: %w", err)
	}

	time.Sleep(cfg.ChunkDelay)

	// Download symbols in chunks
	symbolsData, err := sess.client.Load().DownloadInChunks(ctx,
		uint32(GroupSymbolUpload),
		uploadInfo.SymbolLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download symbols in one request
		sess.logger.Info("chunked symbol download failed, falling back to single request", "error", err)
		symbolsData, err = sess.client.Load().DownloadSymbolList(ctx, uploadInfo.SymbolLength)
		if err != nil {
			return fmt.Errorf("failed to download symbols: %w", err)
		}
	}

	// Parse without datatypes — no child expansion
	symbols, err := parseUploadSymbolInfoSymbols(symbolsData, nil, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse symbols: %w", err)
	}

	sess.cache.lock.Lock()
	// Stamp the session's logger onto every symbol as the cache takes ownership,
	// so records produced later while parsing or serialising them reach the
	// caller's handler instead of stderr. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(sess.client.Load(), retired)
	sess.cache.symbols = symbols
	sess.cache.symbolListLoaded = true
	// The list replaces a full table: its symbols have no children until datatypes load.
	sess.cache.symbolsFullyLoaded = false
	sess.cache.onDemandSymbols = map[string]bool{}

	// If datatypes were already loaded, retroactively expand children
	if sess.cache.datatypesLoaded && sess.cache.datatypes != nil {
		sess.rebuildSymbolChildrenLocked()
	}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	sess.logger.Info("symbol list loaded (browse mode)",
		"symbolCount", uploadInfo.SymbolCount)

	return nil
}

// LoadDataTypes downloads only the datatype table (0xF00E) from the PLC in chunks.
// After calling this along with LoadSymbolList(), struct/array children can be
// browsed and expanded via BrowseSymbols().
func (sess *Session) LoadDataTypes(ctx context.Context, cfg SlowDiscoveryConfig) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	cfg.applyDefaults()

	// Get upload info
	uploadInfo, err := sess.client.Load().GetSymbolUploadInfo(ctx)
	if err != nil {
		return fmt.Errorf("failed to get symbol upload info: %w", err)
	}

	time.Sleep(cfg.ChunkDelay)

	// Download datatypes in chunks
	datatypesData, err := sess.client.Load().DownloadInChunks(ctx,
		uint32(GroupSymbolDataTypeUpload),
		uploadInfo.DataTypeLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download datatypes in one request
		sess.logger.Info("chunked datatype download failed, falling back to single request", "error", err)
		datatypesData, err = sess.client.Load().DownloadDataTypes(ctx, uploadInfo.DataTypeLength)
		if err != nil {
			return fmt.Errorf("failed to download datatypes: %w", err)
		}
	}

	datatypes, err := parseUploadSymbolInfoDataTypes(datatypesData, sess.logger)
	if err != nil {
		return fmt.Errorf("failed to parse datatypes: %w", err)
	}

	sess.cache.lock.Lock()
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	sess.cache.datatypesLoaded = true

	// If symbols were already loaded, retroactively expand children
	if sess.cache.symbolListLoaded && sess.cache.symbols != nil {
		sess.rebuildSymbolChildrenLocked()
	}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	sess.logger.Info("datatypes loaded",
		"datatypeCount", uploadInfo.DataTypeCount)

	return nil
}

// rebuildSymbolChildrenLocked rebuilds children for all symbols using the datatype table.
// Must be called with cache.lock held.
func (sess *Session) rebuildSymbolChildrenLocked() {
	if sess.cache.symbols == nil || sess.cache.datatypes == nil {
		return
	}

	// Collect top-level symbol names (those without a dot, i.e., not children)
	// We rebuild from the original top-level symbols only
	topLevel := make(map[string]*symbol)
	for name, sym := range sess.cache.symbols {
		topLevel[name] = sym
	}

	for _, sym := range topLevel {
		dt, ok := sess.cache.datatypes[sym.DataType]
		if ok {
			sym.Children = dt.addOffset(sym, sess.cache.datatypes, sym.Group, sess.logger)
			addChildren(sym, sess.cache.symbols)
		}
	}

	sess.logger.Info("symbol children rebuilt from datatypes", "symbols", len(sess.cache.symbols))
}
