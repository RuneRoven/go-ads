package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"
)

// sleepCtx sleeps for d or returns ctx.Err() on cancellation.
// Non-positive d returns nil at once without checking ctx.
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
		return newError(CodeRequestCancelled, "sleepCtx", ctx.Err())
	}
}

// isChunkedDownloadUnsupportedErr reports whether the PLC lacks offset reads on the upload
// groups (TwinCAT 2). Only service/offset rejections count: no poisoning the session flag.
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

// ListSymbols returns read-only SymbolViews keyed by PLC-cased FullName. It errors
// unless LoadSymbols or LoadSymbolsSlow has run.
func (sess *Session) ListSymbols() (map[string]SymbolView, error) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if !sess.cache.symbolsFullyLoaded {
		return nil, newError(CodeSymbolNotLoaded, "ListSymbols", nil)
	}
	out := make(map[string]SymbolView, len(sess.cache.symbols))
	for _, v := range sess.cache.symbols {
		out[v.FullName] = v.view(sess)
	}
	return out, nil
}

// LoadSymbols downloads the whole symbol and datatype tables, enabling ListSymbols, struct
// and array children, and type-alias writes. Single large requests can jitter the PLC's
// real time; for large programs use LoadSymbolsSlow.
func (sess *Session) LoadSymbols(ctx context.Context) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	// Refuse outside RUN: in CONFIG the runtime port is absent and the PLC answers with
	// an AMS "port not found". Permits when no state was observed (requireRunningRuntime).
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
	// Gated like LoadSymbols. The unexported loadSymbols stays ungated: the reconnect
	// loop calls it and handles the not-running case itself.
	if err := sess.requireRunningRuntime("LoadSymbolsSlow"); err != nil {
		return err
	}
	cfg.applyDefaults()

	// Step 1: Read symbol version
	version, err := sess.client.Load().GetSymbolVersion(ctx)
	if err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err)
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	// Step 2: Get upload info (small request)
	uploadInfo, err := sess.client.Load().GetSymbolUploadInfo(ctx)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadSymbolsSlow", err)
	}

	if sleepErr := sleepCtx(ctx, cfg.ChunkDelay); sleepErr != nil {
		return sleepErr
	}

	// Step 3: Download datatypes in chunks
	datatypesData, err := sess.client.Load().downloadInChunksMemo(ctx,
		uint32(GroupSymbolDataTypeUpload),
		uploadInfo.DataTypeLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download datatypes in one request
		logCode(ctx, sess.logger, slog.LevelInfo, CodeCapabilityChunkedUnsupported, err, "table", "datatypes")
		datatypesData, err = sess.client.Load().DownloadDataTypes(ctx, uploadInfo.DataTypeLength)
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadSymbolsSlow", err)
		}
	}
	datatypes, err := parseUploadSymbolInfoDataTypes(ctx, datatypesData, sess.logger)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadSymbolsSlow", err)
	}

	if sleepErr := sleepCtx(ctx, cfg.ChunkDelay); sleepErr != nil {
		return sleepErr
	}

	// Step 4: Download symbols in chunks
	symbolsData, err := sess.client.Load().downloadInChunksMemo(ctx,
		uint32(GroupSymbolUpload),
		uploadInfo.SymbolLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download symbols in one request
		logCode(ctx, sess.logger, slog.LevelInfo, CodeCapabilityChunkedUnsupported, err, "table", "symbols")
		symbolsData, err = sess.client.Load().DownloadSymbolList(ctx, uploadInfo.SymbolLength)
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadSymbolsSlow", err)
		}
	}
	symbols, err := parseUploadSymbolInfoSymbols(ctx, symbolsData, datatypes, sess.logger)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadSymbolsSlow", err)
	}

	// Step 5: Store results
	sess.cache.lock.Lock()
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	// Stamp the session logger on every symbol so later records reach the caller's
	// handler, not stderr. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(sess.client.Load(), retired) //nolint:contextcheck // retired handles are released after this call returns
	sess.cache.symbols = symbols
	sess.cache.symbolsFullyLoaded = true
	sess.cache.onDemandSymbols = map[string]bool{}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolLoaded, nil, "symbolCount", uploadInfo.SymbolCount,
		"datatypeCount", uploadInfo.DataTypeCount)

	return nil
}

// DownloadInChunks reads a large blob in chunkSize pieces via the Read command's
// offset, with an optional delay between chunks, and returns the first error as
// it is.
func (c *Client) DownloadInChunks(ctx context.Context, group uint32, totalLength uint32, chunkSize uint32, delay time.Duration) ([]byte, error) {
	return c.downloadInChunks(ctx, group, totalLength, chunkSize, delay, false)
}

// downloadInChunksMemo is the Session's download: it remembers a refusal of
// chunked reads for the connection, so the loaders go straight to one request.
func (c *Client) downloadInChunksMemo(ctx context.Context, group uint32, totalLength uint32, chunkSize uint32, delay time.Duration) ([]byte, error) {
	if c.capabilities.chunkedDownloadChecked.Load() && !c.capabilities.chunkedDownloadSupported.Load() {
		return nil, newError(CodeCapabilityChunkedUnsupported, "", nil)
	}
	return c.downloadInChunks(ctx, group, totalLength, chunkSize, delay, true)
}

func (c *Client) downloadInChunks(ctx context.Context, group uint32, totalLength uint32, chunkSize uint32, delay time.Duration, memo bool) ([]byte, error) {
	if totalLength == 0 {
		return []byte{}, nil
	}
	const maxDownloadSize = 64 * 1024 * 1024 // 64 MB sanity limit
	if totalLength > maxDownloadSize {
		return nil, newError(CodeFrameMalformed, "", fmt.Errorf("download size %d exceeds sanity limit of %d bytes", totalLength, maxDownloadSize))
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
			// Flip only on an unambiguous "not implemented" at the first chunk: a transient
			// error would poison the session-wide flag and force every call to the fallback.
			if memo && offset == 0 && !c.capabilities.chunkedDownloadChecked.Load() && isChunkedDownloadUnsupportedErr(err) {
				c.capabilities.chunkedDownloadSupported.Store(false)
				c.capabilities.chunkedDownloadChecked.Store(true)
			}
			return nil, coded(CodeSymbolLoadFailed, "DownloadInChunks", fmt.Errorf("chunk read at offset %d failed: %w", offset, err))
		}
		if len(chunk) == 0 {
			return nil, newError(CodeFrameMalformed, "", fmt.Errorf("chunk read at offset %d returned 0 bytes", offset))
		}
		result = append(result, chunk...)
		offset += uint32(len(chunk))
		if offset < totalLength && delay > 0 {
			if err := sleepCtx(ctx, delay); err != nil {
				return nil, err
			}
		}
	}
	if memo && !c.capabilities.chunkedDownloadChecked.Load() {
		c.capabilities.chunkedDownloadSupported.Store(true)
		c.capabilities.chunkedDownloadChecked.Store(true)
	}
	if uint32(len(result)) != totalLength {
		return nil, newError(CodeFrameMalformed, "", fmt.Errorf("downloaded %d bytes, want %d", len(result), totalLength))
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

// logSymbolGot traces a symbol from a snapshot taken under the lock, logged after release:
// slog would reflect over the live *symbol, racing updateValue's writes under cache.lock.
func (sess *Session) logSymbolGot(ctx context.Context, sym *symbol) {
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

// symbolLookupError codes a lookup the PLC refused because it does not know
// the name; any other failure keeps its own code.
func symbolLookupError(name string, err error) error {
	if !errors.Is(err, ReturnCodeDeviceSymbolNoFound) {
		return coded(CodeSymbolLookupFailed, "", fmt.Errorf("symbol %q: %w", name, err))
	}
	return newError(CodeSymbolNotFound, "", fmt.Errorf("symbol %q: %w", name, err))
}

// attachHandle gets the PLC handle for a cached symbol that has none, unless a
// reload replaced the entry or another goroutine got there first.
func (sess *Session) attachHandle(ctx context.Context, symbolName string, localSymbol *symbol) error {
	if err := sess.requireClient(); err != nil {
		return err
	}
	// Network I/O must happen outside the lock to avoid deadlock
	// with handleNotification which also acquires cache.lock.
	handle, err := sess.client.Load().GetHandleByName(ctx, symbolName)
	if err != nil {
		return err
	}
	sess.cache.lock.Lock()
	// Re-check: a reload can swap sess.cache.symbols mid-flight, stranding localSymbol;
	// writing the handle there would leak it and leave the live entry with Handle=0.
	currentEntry, stillInMap := sess.cache.symbols[symbolKey(symbolName)]
	swapped := !stillInMap || currentEntry != localSymbol
	switch {
	case swapped:
		sess.cache.lock.Unlock()
		sess.releaseSymbolHandle(ctx, symbolName, handle)
		return newError(CodeSymbolCacheStranded, "", fmt.Errorf("cache reloaded while getting the handle of %q; retry", symbolName))
	case localSymbol.Handle != 0:
		// Another goroutine set the handle while we were waiting — release ours.
		sess.cache.lock.Unlock()
		sess.releaseSymbolHandle(ctx, symbolName, handle)
	default:
		localSymbol.Handle = handle
		sess.cache.lock.Unlock()
	}
	return nil
}

// getSymbol returns the internal *symbol, acquiring its handle if it has none.
// External callers use GetSymbol.
func (sess *Session) getSymbol(ctx context.Context, symbolName string) (*symbol, error) {
	sess.cache.lock.Lock()
	localSymbol, ok := sess.cache.symbols[symbolKey(symbolName)]
	needHandle := ok && localSymbol.Handle == 0
	sess.cache.lock.Unlock()

	if ok {
		if needHandle {
			if err := sess.attachHandle(ctx, symbolName, localSymbol); err != nil {
				return nil, err
			}
		}
		sess.logSymbolGot(ctx, localSymbol)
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
	if typesErr := sess.ensureTypes(ctx, []*symbol{sym}); typesErr != nil {
		return nil, coded(CodeSymbolLoadFailed, "", fmt.Errorf("symbol %q: %w", symbolName, typesErr))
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
		sess.releaseSymbolHandle(ctx, symbolName, handle)
		return nil, newError(CodeSymbolCacheStranded, "", fmt.Errorf("cache reloaded while resolving %q; retry", symbolName))
	}
	// Check if another goroutine resolved this symbol while we were waiting
	if existing, ok := sess.cache.symbols[symbolKey(symbolName)]; ok {
		sess.cache.lock.Unlock()
		sess.releaseSymbolHandle(ctx, symbolName, handle)
		return existing, nil
	}
	stampLogger(sym, sess.logger, 0)
	sess.cache.symbols[symbolKey(symbolName)] = sym
	sess.cache.onDemandSymbols[symbolKey(symbolName)] = true
	sess.cache.lock.Unlock()

	// Debug, not Info: one record per symbol. Per-item bookkeeping is Debug;
	// per-connection events stay Info.
	sess.logger.Debug("symbol resolved on-demand",
		"symbol", symbolName,
		"dataType", sym.DataType,
		"length", sym.Length)

	return sym, nil
}

// releaseSymbolHandle gives back a handle no cache entry keeps; failure is only logged.
func (sess *Session) releaseSymbolHandle(ctx context.Context, name string, handle uint32) {
	if err := sess.client.Load().ReleaseHandle(ctx, handle); err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolHandleReleaseFailed, err, "symbol", name, "handle", handle)
	}
}

// GetSymbolInfoByName resolves one symbol via GroupSymbolInfoByNameEx (0xF009). It bypasses
// the symbol cache and leaves Children unset: struct/array children need LoadSymbols.
func (c *Client) GetSymbolInfoByName(ctx context.Context, symbolName string) (*symbol, error) { //nolint:revive // exporting the type is the Client API change of stage 3.4
	resp, err := c.WriteRead(
		ctx,
		uint32(GroupSymbolInfoByNameEx),
		0,
		2048,
		append([]byte(symbolName), 0),
	)
	if err != nil {
		return nil, coded(CodeSymbolLookupFailed, "GetSymbolInfoByName", fmt.Errorf("GetSymbolInfoByName(%s) failed: %w", symbolName, err))
	}
	return parseSymbolInfo(resp, symbolName)
}

// parseSymbolInfo decodes one 0xF009 answer. Names are read by their declared
// length, so the garbage TC2 2.11 leaves where the terminating NUL belongs is skipped.
func parseSymbolInfo(resp []byte, symbolName string) (*symbol, error) {
	buff := bytes.NewBuffer(resp)
	entry := symbolEntry{}
	if err := binary.Read(buff, binary.LittleEndian, &entry); err != nil {
		return nil, coded(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("failed to parse symbol entry for %s: %w", symbolName, err))
	}
	name := make([]byte, entry.NameLength)
	if err := binary.Read(buff, binary.LittleEndian, name); err != nil {
		return nil, coded(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("reading symbol name for %s: %w", symbolName, err))
	}
	buff.Next(1) // null terminator
	dt := make([]byte, entry.TypeLength)
	if err := binary.Read(buff, binary.LittleEndian, dt); err != nil {
		return nil, coded(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("reading symbol type for %s: %w", symbolName, err))
	}
	buff.Next(1) // null terminator
	comment := make([]byte, entry.CommentLength)
	if err := binary.Read(buff, binary.LittleEndian, comment); err != nil {
		return nil, coded(CodeSymbolDatatypeDecodeFailed, "", fmt.Errorf("reading symbol comment for %s: %w", symbolName, err))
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
		return 0, coded(CodeSymbolLookupFailed, "GetHandleByName", fmt.Errorf("getting handle for %q: %w", symbolName, err))
	}
	if len(resp) < 4 {
		return 0, newError(CodeFrameMalformed, "", fmt.Errorf("handle for %q: %d bytes", symbolName, len(resp)))
	}
	return binary.LittleEndian.Uint32(resp), nil
}

// GetSymbolUploadInfo reads the symbol-table size header from the PLC.
// Tries extended info (0xF00F, 24 bytes) first; falls back to basic info
// (0xF00C, 16 bytes) for older PLCs. Used by LoadSymbols / LoadSymbolList /
// LoadDataTypes to size the subsequent download. Raw RPC: bypasses the symbol cache.
func (c *Client) GetSymbolUploadInfo(ctx context.Context) (SymbolUploadInfo, error) {
	var uploadInfo SymbolUploadInfo
	res, err := c.Read(ctx, uint32(GroupSymbolUploadInfo2), 0, 24)
	if err != nil {
		c.logger.Debug("GroupSymbolUploadInfo2 not supported, falling back to GroupSymbolUploadInfo", "error", err)
		res, err = c.Read(ctx, uint32(GroupSymbolUploadInfo), 0, 16)
		if err != nil {
			return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
		}
	}
	buff := bytes.NewBuffer(res)
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.SymbolCount); err != nil {
		return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.SymbolLength); err != nil {
		return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.DataTypeCount); err != nil {
		return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
	}
	if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.DataTypeLength); err != nil {
		return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
	}
	if buff.Len() >= 8 {
		if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.ExtraCount); err != nil {
			return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
		}
		if err := binary.Read(buff, binary.LittleEndian, &uploadInfo.ExtraLength); err != nil {
			return uploadInfo, coded(CodeSymbolLoadFailed, "GetSymbolUploadInfo", err)
		}
	}
	return uploadInfo, nil
}

// DownloadSymbolList downloads the raw symbol-table bytes (group 0xF00B).
// Caller decodes per parseUploadSymbolInfoSymbols. Raw RPC: bypasses the symbol cache.
func (c *Client) DownloadSymbolList(ctx context.Context, length uint32) ([]byte, error) {
	res, err := c.Read(ctx, uint32(GroupSymbolUpload), 0, length)
	if err != nil {
		return nil, coded(CodeSymbolLoadFailed, "DownloadSymbolList", err)
	}
	return res, nil
}

// DownloadDataTypes downloads the raw datatype-table bytes (group 0xF00E).
// Caller decodes via parseUploadSymbolInfoDataTypes. Raw RPC: bypasses the symbol cache.
func (c *Client) DownloadDataTypes(ctx context.Context, length uint32) ([]byte, error) {
	res, err := c.Read(ctx, uint32(GroupSymbolDataTypeUpload), 0x0, length)
	if err != nil {
		return nil, coded(CodeSymbolLoadFailed, "DownloadDataTypes", err)
	}
	return res, nil
}

// GetSymbolVersion reads the current PLC symbol version (single byte).
// Increments on online-change or download. Raw RPC: bypasses the symbol cache.
func (c *Client) GetSymbolVersion(ctx context.Context) (uint8, error) {
	data, err := c.Read(ctx, uint32(GroupSymbolVersion), 0, 1)
	if err != nil {
		return 0, coded(CodeSymbolVersionReadFailed, "GetSymbolVersion", err)
	}
	if len(data) < 1 {
		return 0, newError(CodeFrameMalformed, "", fmt.Errorf("symbol version answer: %d bytes", len(data)))
	}
	return data[0], nil
}

// CheckSymbolVersion reports whether the PLC symbol version differs from the stored one;
// RefreshSymbols reloads. The version does not move on an online change (separate watch).
func (sess *Session) CheckSymbolVersion(ctx context.Context) (bool, error) {
	var err error
	if err = sess.requireClient(); err != nil {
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
		logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolVersionChanged, nil, "via", "load", "old", oldVersion,
			"new", version)
		return true, nil
	}
	return false, nil
}

// RefreshSymbols reloads the symbol table if the symbol version has changed.
// It releases old handles, reloads both tables, and re-acquires handles for active symbols.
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
	sess.releaseRetiredHandles(sess.client.Load(), retired) //nolint:contextcheck // retired handles are released after this call returns

	// Reload symbols
	err = sess.loadSymbols(ctx)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "RefreshSymbols", err)
	}

	sess.cache.lock.Lock()
	v := sess.cache.symbolVersion
	sess.cache.lock.Unlock()
	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolRefreshed, nil, "version", v)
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
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolVersionReadFailed, err)
	} else {
		sess.cache.lock.Lock()
		sess.cache.symbolVersion = version
		sess.cache.lock.Unlock()
	}

	// Get upload info
	uploadInfo, err := sess.client.Load().GetSymbolUploadInfo(ctx)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadSymbolList", err)
	}

	time.Sleep(cfg.ChunkDelay)

	// Download symbols in chunks
	symbolsData, err := sess.client.Load().downloadInChunksMemo(ctx,
		uint32(GroupSymbolUpload),
		uploadInfo.SymbolLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download symbols in one request
		logCode(ctx, sess.logger, slog.LevelInfo, CodeCapabilityChunkedUnsupported, err, "table", "symbols")
		symbolsData, err = sess.client.Load().DownloadSymbolList(ctx, uploadInfo.SymbolLength)
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadSymbolList", err)
		}
	}

	// Parse without datatypes — no child expansion
	symbols, err := parseUploadSymbolInfoSymbols(ctx, symbolsData, nil, sess.logger)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadSymbolList", err)
	}

	sess.cache.lock.Lock()
	// Stamp the session logger on every symbol so later records reach the caller's
	// handler, not stderr. See symbol.logger.
	stampLoggerOnAll(symbols, sess.logger)
	retired := retireHandles(sess.cache.symbols)
	defer sess.releaseRetiredHandles(sess.client.Load(), retired) //nolint:contextcheck // retired handles are released after this call returns
	sess.cache.symbols = symbols
	sess.cache.symbolListLoaded = true
	// The list replaces a full table: its symbols have no children until datatypes load.
	sess.cache.symbolsFullyLoaded = false
	sess.cache.onDemandSymbols = map[string]bool{}

	// If datatypes were already loaded, retroactively expand children
	if sess.cache.datatypesLoaded && sess.cache.datatypes != nil {
		sess.rebuildSymbolChildrenLocked(ctx)
	}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolLoaded, nil, "symbolCount", uploadInfo.SymbolCount)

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
		return coded(CodeSymbolLoadFailed, "LoadDataTypes", err)
	}

	time.Sleep(cfg.ChunkDelay)

	// Download datatypes in chunks
	datatypesData, err := sess.client.Load().downloadInChunksMemo(ctx,
		uint32(GroupSymbolDataTypeUpload),
		uploadInfo.DataTypeLength,
		cfg.ChunkSize,
		cfg.ChunkDelay,
	)
	if err != nil {
		// Fallback: download datatypes in one request
		logCode(ctx, sess.logger, slog.LevelInfo, CodeCapabilityChunkedUnsupported, err, "table", "datatypes")
		datatypesData, err = sess.client.Load().DownloadDataTypes(ctx, uploadInfo.DataTypeLength)
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadDataTypes", err)
		}
	}

	datatypes, err := parseUploadSymbolInfoDataTypes(ctx, datatypesData, sess.logger)
	if err != nil {
		return coded(CodeSymbolLoadFailed, "LoadDataTypes", err)
	}

	sess.cache.lock.Lock()
	sess.cache.datatypes = datatypes
	sess.cache.missingTypes = nil
	sess.cache.datatypesLoaded = true

	// If symbols were already loaded, retroactively expand children
	if sess.cache.symbolListLoaded && sess.cache.symbols != nil {
		sess.rebuildSymbolChildrenLocked(ctx)
	}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()

	logCode(ctx, sess.logger, slog.LevelInfo, CodeSymbolDatatypesLoaded, nil, "datatypeCount", uploadInfo.DataTypeCount)

	return nil
}

// rebuildSymbolChildrenLocked rebuilds children for all symbols using the datatype table.
// Must be called with cache.lock held.
func (sess *Session) rebuildSymbolChildrenLocked(ctx context.Context) {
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
			sym.Children = dt.addOffset(ctx, sym, sess.cache.datatypes, sym.Group, sess.logger)
			addChildren(sym, sess.cache.symbols)
		}
	}

	sess.logger.Debug("symbol children rebuilt from datatypes", "symbols", len(sess.cache.symbols))
}

// Bounds on one batched data-type lookup; a type larger than typeInfoReserve is
// retried alone with typeSingleReserve.
const (
	maxTypeBatch      = 16
	typeInfoReserve   = 16 * 1024
	typeSingleReserve = 256 * 1024
	typeFetchMaxDepth = 32
)

// needsTypeLookup reports whether decoding dt needs its datatype definition:
// everything except the primitives the codec parses directly.
func needsTypeLookup(dt string) bool {
	if dt == "" || slices.Contains(parseableTypes, dt) {
		return false
	}
	return !strings.HasPrefix(dt, "STRING") && !strings.HasPrefix(dt, "WSTRING")
}

// dataTypesByName fetches datatype definitions by name (0xF011), maxTypeBatch per
// SumReadWrite. Names the PLC does not know come back in missing.
func (c *Client) dataTypesByName(ctx context.Context, names []string) (map[string]SymbolUploadDataType, []string, error) {
	var found map[string]SymbolUploadDataType
	var missing []string
	found = make(map[string]SymbolUploadDataType, len(names))
	for start := 0; start < len(names); start += maxTypeBatch {
		chunk := names[start:min(start+maxTypeBatch, len(names))]
		if err := c.fetchTypes(ctx, chunk, found, &missing); err != nil {
			return found, missing, err
		}
	}
	return found, missing, nil
}

// fetchTypes resolves one chunk, batched when the PLC allows it. A transient
// refusal leaves a type neither found nor missing and is returned at the end.
func (c *Client) fetchTypes(ctx context.Context, names []string, found map[string]SymbolUploadDataType, missing *[]string) error {
	single := names
	var transient error
	if c.capabilities.sumReadWriteState.Load() != 2 {
		items, err := c.typeChunk(ctx, names)
		switch {
		case errors.Is(err, errSumReadWriteUnsupported): // all go one by one
		case err != nil:
			return err
		default:
			single = nil
			for i, it := range items {
				switch {
				case it.code == ReturnCodeNoErrors:
					c.addParsedType(ctx, found, names[i], it.data, missing)
				case it.code == ReturnCodeDeviceInvalidSize:
					single = append(single, names[i])
				case isTransientDeviceCode(it.code):
					transient = coded(CodeSymbolLoadFailed, "LoadDataTypes", fmt.Errorf("datatype %q: %w", names[i], it.code))
				default:
					*missing = append(*missing, names[i])
				}
			}
		}
	}
	for _, name := range single {
		b, err := c.WriteRead(ctx, 0xF011, 0, typeSingleReserve, append([]byte(name), 0))
		switch {
		case err == nil:
			c.addParsedType(ctx, found, name, b, missing)
		case isDeviceVerdict(err):
			*missing = append(*missing, name)
		default:
			return coded(CodeSymbolLoadFailed, "LoadDataTypes", fmt.Errorf("datatype %q: %w", name, err))
		}
	}
	return transient
}

func (c *Client) typeChunk(ctx context.Context, names []string) ([]sumRWItem, error) {
	reqs := make([]sumRWRequest, len(names))
	for i, name := range names {
		reqs[i] = sumRWRequest{group: 0xF011, readLen: typeInfoReserve, name: name}
	}
	return c.sumReadWrite(ctx, reqs, "batch datatype lookup", "fetching datatypes one at a time")
}

// addParsedType decodes one 0xF011 answer; it has the same layout as a bulk
// datatype table entry.
func (c *Client) addParsedType(ctx context.Context, found map[string]SymbolUploadDataType, name string, b []byte, missing *[]string) {
	parsed, err := parseUploadSymbolInfoDataTypes(ctx, b, c.logger)
	if err != nil || len(parsed) == 0 {
		c.logger.Debug("datatype answer did not parse", "type", name, "error", err)
		*missing = append(*missing, name)
		return
	}
	if dt, ok := parsed[name]; ok {
		found[name] = dt
		return
	}
	for key, dt := range parsed { // its own name may differ only in spelling
		if len(parsed) == 1 || symbolKey(key) == symbolKey(name) {
			found[name] = dt
			return
		}
	}
	c.logger.Debug("datatype answer names other types", "type", name, "entries", len(parsed))
	*missing = append(*missing, name)
}

// ensureTypes fetches and links the datatypes syms need; call it before syms
// reach the cache, as Children is read unlocked. An error means try again.
func (sess *Session) ensureTypes(ctx context.Context, syms []*symbol) error {
	gen := sess.epoch()
	sess.cache.lock.Lock()
	queue := sess.unknownTypesLocked(syms)
	sess.cache.lock.Unlock()

	c := sess.client.Load()
	for depth := 0; len(queue) > 0 && depth < typeFetchMaxDepth; depth++ {
		found, missing, err := c.dataTypesByName(ctx, queue)
		next, current := sess.mergeTypes(gen, found, missing)
		if !current {
			return nil // a reload ran meanwhile; these answers may describe the old program
		}
		if err != nil {
			return coded(CodeSymbolLoadFailed, "LoadDataTypes", err)
		}
		queue = next
	}

	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sess.epoch() != gen {
		return nil
	}
	for _, sym := range syms {
		if len(sym.Children) > 0 {
			continue
		}
		if dt, ok := sess.cache.datatypes[sym.DataType]; ok && !isEnumDataType(&dt) {
			sym.Children = dt.addOffset(ctx, sym, sess.cache.datatypes, sym.Group, sess.logger)
		}
	}
	return nil
}

// mergeTypes adds one round's answers to the cache and lists the member types
// still unknown; not current means a reload replaced the cache meanwhile.
func (sess *Session) mergeTypes(gen uint64, found map[string]SymbolUploadDataType, missing []string) ([]string, bool) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sess.epoch() != gen {
		return nil, false
	}
	if len(found) > 0 {
		// Readers keep the map past the lock (writeToNode): replace it, never edit it.
		dts := make(map[string]SymbolUploadDataType, len(sess.cache.datatypes)+len(found))
		maps.Copy(dts, sess.cache.datatypes)
		maps.Copy(dts, found)
		sess.cache.datatypes = dts
	}
	if sess.cache.missingTypes == nil {
		sess.cache.missingTypes = map[string]bool{}
	}
	for _, name := range missing {
		sess.cache.missingTypes[name] = true
	}
	var next []string
	seen := map[string]bool{}
	for _, dt := range found {
		if isEnumDataType(&dt) {
			continue // enum constants are not members
		}
		for _, child := range dt.Children {
			if sess.typeUnknownLocked(child.DataType) && !seen[child.DataType] {
				seen[child.DataType] = true
				next = append(next, child.DataType)
			}
		}
	}
	return next, true
}

// unknownTypesLocked lists the distinct types of syms that are neither
// primitive, cached, nor known to be missing. Caller holds cache.lock.
func (sess *Session) unknownTypesLocked(syms []*symbol) []string {
	var out []string
	seen := map[string]bool{}
	for _, sym := range syms {
		if len(sym.Children) == 0 && sess.typeUnknownLocked(sym.DataType) && !seen[sym.DataType] {
			seen[sym.DataType] = true
			out = append(out, sym.DataType)
		}
	}
	return out
}

// typeUnknownLocked: caller holds cache.lock.
func (sess *Session) typeUnknownLocked(dt string) bool {
	if !needsTypeLookup(dt) || sess.cache.missingTypes[dt] {
		return false
	}
	_, known := sess.cache.datatypes[dt]
	return !known
}
