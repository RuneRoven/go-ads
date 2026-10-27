package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
)

// Bounds on one 0xF082 request; small enough for the weakest supported device.
const (
	maxHandleBatch      = 256
	maxHandleBatchBytes = 32 * 1024

	// maxResolveBatch names per info+handle request, resolveInfoReserve bytes each.
	maxResolveBatch    = 64
	resolveInfoReserve = 1024
)

// handleResult is one name's outcome from getHandlesByName. Handle is valid
// only when Error is ReturnCodeNoErrors.
type handleResult struct {
	Handle uint32
	Error  ReturnCode
}

// encodeHandleBatch builds a SumReadWrite (0xF082) request of one
// GetHandleByName sub-request per name: N descriptors, then the NUL-terminated names.
func encodeHandleBatch(names []string) (writeData []byte, readLen uint32) {
	size := len(names) * 16
	for _, name := range names {
		size += len(name) + 1
	}
	writeData = make([]byte, size)
	payload := len(names) * 16
	for i, name := range names {
		d := writeData[i*16:]
		binary.LittleEndian.PutUint32(d[0:], uint32(GroupSymbolHandleByName))
		binary.LittleEndian.PutUint32(d[4:], 0)
		binary.LittleEndian.PutUint32(d[8:], 4)
		binary.LittleEndian.PutUint32(d[12:], uint32(len(name)+1))
		payload += copy(writeData[payload:], name) + 1 // NUL already zero
	}
	return writeData, uint32(len(names) * (8 + 4))
}

// parseHandleBatchResponse decodes N x {error, length} plus data. A short data
// section or a non-4-byte success breaks alignment and fails every later item.
func parseHandleBatchResponse(resp []byte, n int) ([]handleResult, error) {
	if len(resp) < n*8 {
		return nil, fmt.Errorf("handle batch response too short: got %d bytes, want at least %d for %d items", len(resp), n*8, n)
	}
	results := make([]handleResult, n)
	off := uint64(n * 8)
	for i := range results {
		rc := ReturnCode(binary.LittleEndian.Uint32(resp[i*8:]))
		length := uint64(binary.LittleEndian.Uint32(resp[i*8+4:]))
		if off+length > uint64(len(resp)) || (rc == ReturnCodeNoErrors && length != 4) {
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		results[i].Error = rc
		if rc == ReturnCodeNoErrors {
			results[i].Handle = binary.LittleEndian.Uint32(resp[off:])
		}
		off += length
	}
	return results, nil
}

// getHandlesByName resolves names to handles in bounded SumReadWrite batches.
// On error the results cover the completed chunks.
func (c *Client) getHandlesByName(ctx context.Context, names []string) ([]handleResult, error) {
	results := make([]handleResult, 0, len(names))
	for start := 0; start < len(names); {
		end, size := start, 0
		for end < len(names) && end-start < maxHandleBatch {
			item := 16 + len(names[end]) + 1
			if end > start && size+item > maxHandleBatchBytes {
				break
			}
			size += item
			end++
		}
		got, err := c.getHandleChunk(ctx, names[start:end])
		if err != nil {
			return results, err
		}
		results = append(results, got...)
		start = end
	}
	return results, nil
}

func (c *Client) getHandleChunk(ctx context.Context, names []string) ([]handleResult, error) {
	if c.capabilities.SumReadWriteStateLoad() == 2 {
		return c.getHandlesOneByOne(ctx, names)
	}
	writeData, readLen := encodeHandleBatch(names)
	resp, err := c.WriteRead(ctx, uint32(GroupSumupReadWrite), uint32(len(names)), readLen, writeData)
	if err != nil {
		// Any ADS code means the device answered and refused; only a transport
		// failure is worth retrying the batch for.
		var rc ReturnCode
		if !errors.As(err, &rc) {
			return nil, fmt.Errorf("batch handle acquisition (%d names): %w", len(names), err)
		}
		if c.capabilities.SumReadWriteStateCAS(0, 2) {
			c.logger.Warn("PLC refused SumReadWrite, acquiring handles one at a time", "error", err)
		}
		return c.getHandlesOneByOne(ctx, names)
	}
	c.capabilities.SumReadWriteStateCAS(0, 1)
	return parseHandleBatchResponse(resp, len(names))
}

func (c *Client) getHandlesOneByOne(ctx context.Context, names []string) ([]handleResult, error) {
	results := make([]handleResult, len(names))
	for i, name := range names {
		h, err := c.GetHandleByName(ctx, name)
		var rc ReturnCode
		switch {
		case err == nil:
			results[i].Handle = h
		case errors.As(err, &rc):
			results[i].Error = rc
		default:
			return results[:i], err
		}
	}
	return results, nil
}

// errSumReadWriteUnsupported marks a PLC that refused 0xF082 for this connection;
// callers fall back to per-name lookups without logging it as a failure.
var errSumReadWriteUnsupported = errors.New("SumReadWrite (0xF082) refused by the PLC")

// resolveResult is one name's info (sym) and handle from resolveByName. Either may
// be missing; err says why the info is.
type resolveResult struct {
	sym    *symbol
	handle uint32
	err    error
}

// resolveByName looks up info (0xF009) and handle (0xF003) per name in one
// SumReadWrite per chunk. On error the results cover the completed chunks.
func (c *Client) resolveByName(ctx context.Context, names []string) ([]resolveResult, error) {
	results := make([]resolveResult, 0, len(names))
	for start := 0; start < len(names); {
		end, size := start, 0
		for end < len(names) && end-start < maxResolveBatch {
			item := 2 * (16 + len(names[end]) + 1)
			if end > start && size+item > maxHandleBatchBytes {
				break
			}
			size += item
			end++
		}
		got, err := c.resolveChunk(ctx, names[start:end])
		if err != nil {
			return results, err
		}
		results = append(results, got...)
		start = end
	}
	return results, nil
}

func (c *Client) resolveChunk(ctx context.Context, names []string) ([]resolveResult, error) {
	if c.capabilities.SumReadWriteStateLoad() == 2 {
		return nil, errSumReadWriteUnsupported
	}
	n := len(names)
	desc := make([]byte, 0, 2*n*16)
	var payload []byte
	for _, name := range names {
		desc = appendSubRequest(desc, uint32(GroupSymbolInfoByNameEx), resolveInfoReserve, len(name)+1)
		desc = appendSubRequest(desc, uint32(GroupSymbolHandleByName), 4, len(name)+1)
		payload = append(append(payload, name...), 0)
		payload = append(append(payload, name...), 0)
	}
	readLen := uint32(n * (8 + resolveInfoReserve + 8 + 4))
	resp, err := c.WriteRead(ctx, uint32(GroupSumupReadWrite), uint32(2*n), readLen, append(desc, payload...))
	if err != nil {
		var rc ReturnCode
		if !errors.As(err, &rc) {
			return nil, fmt.Errorf("batch symbol resolution (%d names): %w", n, err)
		}
		if c.capabilities.SumReadWriteStateCAS(0, 2) {
			c.logger.Warn("PLC refused SumReadWrite, resolving symbols one at a time", "error", err)
		}
		return nil, errSumReadWriteUnsupported
	}
	c.capabilities.SumReadWriteStateCAS(0, 1)
	items, err := parseSumRWResponse(resp, 2*n)
	if err != nil {
		return nil, err
	}
	results := make([]resolveResult, n)
	for i, name := range names {
		info, h := items[2*i], items[2*i+1]
		if h.code == ReturnCodeNoErrors && len(h.data) == 4 {
			results[i].handle = binary.LittleEndian.Uint32(h.data)
		}
		if info.code != ReturnCodeNoErrors {
			results[i].err = info.code
			continue
		}
		results[i].sym, results[i].err = parseSymbolInfo(info.data, name)
	}
	return results, nil
}

// appendSubRequest adds one SumReadWrite descriptor: group, offset 0, read and
// write lengths.
func appendSubRequest(desc []byte, group, readLen uint32, writeLen int) []byte {
	desc = binary.LittleEndian.AppendUint32(desc, group)
	desc = binary.LittleEndian.AppendUint32(desc, 0)
	desc = binary.LittleEndian.AppendUint32(desc, readLen)
	return binary.LittleEndian.AppendUint32(desc, uint32(writeLen))
}

type sumRWItem struct {
	code ReturnCode
	data []byte
}

// parseSumRWResponse splits N x {error, length} plus the data section. Once the
// data runs short, that item and all after it read ReturnCodeDeviceInvalidSize.
func parseSumRWResponse(resp []byte, n int) ([]sumRWItem, error) {
	if len(resp) < n*8 {
		return nil, fmt.Errorf("SumReadWrite response too short: got %d bytes, want at least %d for %d items", len(resp), n*8, n)
	}
	items := make([]sumRWItem, n)
	off := uint64(n * 8)
	for i := range items {
		code := ReturnCode(binary.LittleEndian.Uint32(resp[i*8:]))
		length := uint64(binary.LittleEndian.Uint32(resp[i*8+4:]))
		if off+length > uint64(len(resp)) {
			for j := i; j < n; j++ {
				items[j].code = ReturnCodeDeviceInvalidSize
			}
			break
		}
		items[i] = sumRWItem{code: code, data: resp[off : off+length]}
		off += length
	}
	return items, nil
}

// prefetchHandles batches what getSymbol does one round-trip at a time. Best
// effort: getSymbol still resolves and reports whatever it misses.
func (sess *Session) prefetchHandles(ctx context.Context, names []string) {
	if sess.batchHandlesDisabled {
		return
	}
	gen := sess.epoch()
	sess.cache.lock.Lock()
	want := make([]string, 0, len(names))
	syms := make([]*symbol, 0, len(names))
	var unknown []string
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		key := symbolKey(name)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		sym, ok := sess.cache.symbols[key]
		switch {
		case !ok:
			unknown = append(unknown, name)
		case sym.Handle == 0:
			want = append(want, name)
			syms = append(syms, sym)
		default: // already has a handle
		}
	}
	sess.cache.lock.Unlock()

	c := sess.client.Load()
	if c == nil {
		return // not connected: the per-symbol path reports it
	}
	var orphans []uint32
	// One name gains nothing from a handle-only batch; an unknown one saves a
	// round-trip even alone (info and handle in one request).
	if len(want) >= 2 {
		orphans = append(orphans, sess.prefetchLoaded(ctx, c, gen, want, syms)...)
	}
	if len(unknown) > 0 {
		orphans = append(orphans, sess.prefetchUnknown(ctx, c, gen, unknown)...)
	}
	sess.releaseBatchOrphans(ctx, c, orphans)
}

func (sess *Session) prefetchLoaded(ctx context.Context, c *Client, gen uint64, want []string, syms []*symbol) []uint32 {
	results, err := c.getHandlesByName(ctx, want)
	if err != nil {
		sess.logger.Debug("batch handle acquisition incomplete, the rest resolve one by one",
			"resolved", len(results), "requested", len(want), "error", err)
	}
	var orphans []uint32
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	stale := sess.epoch() != gen
	for i, r := range results {
		if r.Error != ReturnCodeNoErrors || r.Handle == 0 {
			continue
		}
		// A reload swapped the cache, or another caller got there first.
		if stale || sess.cache.symbols[symbolKey(want[i])] != syms[i] || syms[i].Handle != 0 {
			orphans = append(orphans, r.Handle)
			continue
		}
		syms[i].Handle = r.Handle
	}
	return orphans
}

func (sess *Session) prefetchUnknown(ctx context.Context, c *Client, gen uint64, names []string) []uint32 {
	results, err := c.resolveByName(ctx, names)
	if err != nil && !errors.Is(err, errSumReadWriteUnsupported) {
		sess.logger.Debug("batch symbol resolution incomplete, the rest resolve one by one",
			"resolved", len(results), "requested", len(names), "error", err)
	}
	var orphans []uint32
	var inserted []*symbol
	defer func() {
		if len(inserted) > 0 {
			sess.ensureTypes(ctx, inserted)
		}
	}()
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	stale := sess.epoch() != gen
	for i, r := range results {
		if r.handle == 0 {
			continue
		}
		key := symbolKey(names[i])
		// No info means getSymbol redoes this name alone; a cache entry that
		// appeared meanwhile belongs to whoever put it there.
		if r.sym == nil || stale || sess.cache.symbols[key] != nil {
			orphans = append(orphans, r.handle)
			continue
		}
		r.sym.Handle = r.handle
		stampLogger(r.sym, sess.logger, 0)
		sess.cache.symbols[key] = r.sym
		sess.cache.onDemandSymbols[key] = true
		inserted = append(inserted, r.sym)
	}
	return orphans
}

// releaseBatchOrphans gives back handles a batch took but nobody kept; never on a
// replaced connection, where the numbers may already belong to someone else.
func (sess *Session) releaseBatchOrphans(ctx context.Context, c *Client, orphans []uint32) {
	if len(orphans) == 0 || sess.client.Load() != c {
		return
	}
	buf := make([]byte, 4)
	for _, h := range orphans {
		binary.LittleEndian.PutUint32(buf, h)
		if err := c.Write(ctx, uint32(GroupSymbolReleaseHandle), 0, buf); err != nil {
			sess.logger.Warn("failed to release orphan symbol handle from batch", "handle", h, "error", err)
		}
	}
}
