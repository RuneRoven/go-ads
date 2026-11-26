package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"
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

// sumRWRequest is one SumReadWrite sub-request: an index group, how many bytes
// to read back, and the name it writes, NUL-terminated.
type sumRWRequest struct {
	group, readLen uint32
	name           string
}

// encodeSumRW builds a SumReadWrite (0xF082) request: one descriptor per
// sub-request, then the names; readLen is what the answer can take.
func encodeSumRW(reqs []sumRWRequest) (writeData []byte, readLen uint32) {
	desc := make([]byte, 0, len(reqs)*16)
	var payload []byte
	for _, r := range reqs {
		desc = appendSubRequest(desc, r.group, r.readLen, len(r.name)+1)
		payload = append(append(payload, r.name...), 0)
		readLen += 8 + r.readLen
	}
	return append(desc, payload...), readLen
}

// encodeHandleBatch builds a SumReadWrite request of one GetHandleByName per name.
func encodeHandleBatch(names []string) (writeData []byte, readLen uint32) {
	reqs := make([]sumRWRequest, len(names))
	for i, name := range names {
		reqs[i] = sumRWRequest{group: uint32(GroupSymbolHandleByName), readLen: 4, name: name}
	}
	return encodeSumRW(reqs)
}

// parseHandleBatchResponse decodes a handle batch answer.
func parseHandleBatchResponse(resp []byte, n int) ([]handleResult, error) {
	items, err := parseSumRWResponse(resp, n)
	if err != nil {
		return nil, err
	}
	return handleResults(items), nil
}

// handleResults reads one handle per item. A success that is not 4 bytes means
// the answer is misaligned, so it and every later item fail.
func handleResults(items []sumRWItem) []handleResult {
	results := make([]handleResult, len(items))
	for i, it := range items {
		if it.code == ReturnCodeNoErrors && len(it.data) != 4 {
			for j := i; j < len(items); j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		results[i].Error = it.code
		if it.code == ReturnCodeNoErrors {
			results[i].Handle = binary.LittleEndian.Uint32(it.data)
		}
	}
	return results
}

// nextNameChunk returns where the chunk of names starting at start ends: at most
// max names and maxHandleBatchBytes of request, each name sent copies times.
func nextNameChunk(names []string, start, max, copies int) int {
	end, size := start, 0
	for end < len(names) && end-start < max {
		item := copies * (16 + len(names[end]) + 1)
		if end > start && size+item > maxHandleBatchBytes {
			break
		}
		size += item
		end++
	}
	return end
}

// sumReadWrite sends reqs as one SumReadWrite and splits the answer. A refusal
// returns errSumReadWriteUnsupported; what names the request in other errors.
func (c *Client) sumReadWrite(ctx context.Context, reqs []sumRWRequest, what, fallback string) ([]sumRWItem, error) {
	if c.capabilities.SumReadWriteStateLoad() == 2 {
		return nil, errSumReadWriteUnsupported
	}
	writeData, readLen := encodeSumRW(reqs)
	resp, err := c.WriteRead(ctx, uint32(GroupSumupReadWrite), uint32(len(reqs)), readLen, writeData)
	if err != nil {
		// A transport failure is returned for the caller to retry; an ADS code is
		// the device refusing, see sumReadWriteRefused.
		var rc ReturnCode
		if !errors.As(err, &rc) {
			return nil, fmt.Errorf("%s (%d items): %w", what, len(reqs), err)
		}
		c.sumReadWriteRefused(err, fallback)
		return nil, errSumReadWriteUnsupported
	}
	c.capabilities.SumReadWriteStateCAS(0, 1)
	return parseSumRWResponse(resp, len(reqs))
}

// getHandlesByName resolves names to handles in bounded SumReadWrite batches.
// On error the results cover the completed chunks.
func (c *Client) getHandlesByName(ctx context.Context, names []string) ([]handleResult, error) {
	results := make([]handleResult, 0, len(names))
	for start := 0; start < len(names); {
		end := nextNameChunk(names, start, maxHandleBatch, 1)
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
	reqs := make([]sumRWRequest, len(names))
	for i, name := range names {
		reqs[i] = sumRWRequest{group: uint32(GroupSymbolHandleByName), readLen: 4, name: name}
	}
	items, err := c.sumReadWrite(ctx, reqs, "batch handle acquisition", "acquiring handles one at a time")
	if errors.Is(err, errSumReadWriteUnsupported) {
		return c.getHandlesOneByOne(ctx, names)
	}
	if err != nil {
		return nil, err
	}
	return handleResults(items), nil
}

// sumReadWriteRefused stops batching for the connection only when the device
// says it has no such command; any other code refused this request alone.
func (c *Client) sumReadWriteRefused(err error, fallback string) {
	if !isSumCommandUnsupportedError(err) {
		c.logger.Debug("PLC refused SumReadWrite for this request; falling back", "fallback", fallback, "error", err)
		return
	}
	if c.capabilities.SumReadWriteStateCAS(0, 2) {
		logCode(c.ctx, c.logger, slog.LevelInfo, CodeCapabilitySumUnsupported, err, "PLC refused SumReadWrite; falling back", "fallback", fallback)
	}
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
		end := nextNameChunk(names, start, maxResolveBatch, 2)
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
	n := len(names)
	reqs := make([]sumRWRequest, 0, 2*n)
	for _, name := range names {
		reqs = append(reqs,
			sumRWRequest{group: uint32(GroupSymbolInfoByNameEx), readLen: resolveInfoReserve, name: name},
			sumRWRequest{group: uint32(GroupSymbolHandleByName), readLen: 4, name: name})
	}
	items, err := c.sumReadWrite(ctx, reqs, "batch symbol resolution", "resolving symbols one at a time")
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
	results = sess.retryHandlePoolRefusal(ctx, c, want, results)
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
	// Members are linked before the symbols are shared; after an incomplete
	// lookup none are kept, and getSymbol asks again per name.
	var resolved []*symbol
	for _, r := range results {
		if r.handle != 0 && r.sym != nil {
			resolved = append(resolved, r.sym)
		}
	}
	typesErr := sess.ensureTypes(ctx, resolved)
	if typesErr != nil {
		sess.logger.Debug("batch symbol resolution left datatypes unresolved, the names resolve one by one",
			"requested", len(names), "error", typesErr)
	}
	var orphans []uint32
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
		if r.sym == nil || stale || typesErr != nil || sess.cache.symbols[key] != nil {
			orphans = append(orphans, r.handle)
			continue
		}
		r.sym.Handle = r.handle
		stampLogger(r.sym, sess.logger, 0)
		sess.cache.symbols[key] = r.sym
		sess.cache.onDemandSymbols[key] = true
	}
	return orphans
}

// releaseHandlesOneByOne is releaseHandles on a PLC without SumWrite.
func (c *Client) releaseHandlesOneByOne(ctx context.Context, handles []uint32) (int, error) {
	released := 0
	for _, h := range handles {
		err := c.ReleaseHandle(ctx, h)
		if isUnservedError(err) || isTransportDead(err) {
			return released, err
		}
		if err == nil {
			released++
		}
	}
	return released, nil
}

// handlePoolRetryWait is how long a refused burst waits before asking again: a
// freshly started PLC grows its handle pool while it refuses.
const handlePoolRetryWait = 100 * time.Millisecond

// retryHandlePoolRefusal asks once more, in a batch, for the names a PLC refused
// because its handle pool was full. A fresh PLC gives out ~2000 (TwinCAT 3) or
// 8343 (TwinCAT 2) handles, refuses the rest of a burst while the pool grows,
// and logs each refusal in its event log. The refusal is 0x716, or on a CX7000
// 0x710 "symbol not found" for every name from that point on; all of these
// names are in the symbol table. A single missing name is not retried.
func (sess *Session) retryHandlePoolRefusal(ctx context.Context, c *Client, want []string, results []handleResult) []handleResult {
	first := -1
	full := false
	for i, r := range results {
		switch r.Error {
		case ReturnCodeDeviceNoMoreHandles:
			full = true
			if first < 0 {
				first = i
			}
		case ReturnCodeDeviceSymbolNoFound:
			if first < 0 {
				first = i
			}
		default:
			if first >= 0 && !full {
				first = -1 // a name refused before one that resolved: missing, not a full pool
			}
		}
	}
	if first < 0 || len(results) < len(want) || (!full && len(results)-first < 2) {
		return results
	}
	select {
	case <-ctx.Done():
		return results
	case <-time.After(handlePoolRetryWait):
	}
	// Only the refused names: one that resolved would take a second reference.
	var idx []int
	var names []string
	for i := first; i < len(results); i++ {
		if r := results[i]; r.Error == ReturnCodeDeviceNoMoreHandles || r.Error == ReturnCodeDeviceSymbolNoFound {
			idx = append(idx, i)
			names = append(names, want[i])
		}
	}
	retry, err := c.getHandlesByName(ctx, names)
	sess.logger.Debug("the PLC refused a burst of handles while its pool grew; asked again",
		"refused", len(idx), "resolvedNow", countHandles(retry), "error", err)
	for j, r := range retry {
		results[idx[j]] = r
	}
	return results
}

func countHandles(rs []handleResult) int {
	n := 0
	for _, r := range rs {
		if r.Error == ReturnCodeNoErrors && r.Handle != 0 {
			n++
		}
	}
	return n
}

// releaseBatchOrphans gives back handles a batch took but nobody kept; never on a
// replaced connection, where the numbers may already belong to someone else.
func (sess *Session) releaseBatchOrphans(ctx context.Context, c *Client, orphans []uint32) {
	if len(orphans) == 0 || sess.client.Load() != c {
		return
	}
	if n, err := c.releaseHandles(ctx, orphans); err != nil || n < len(orphans) {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeSymbolHandleReleaseFailed, err, "failed to release orphan symbol handles from batch", "released", n, "orphans", len(orphans))
	}
}

// releaseHandles gives handles back in sum writes of up to maxHandleBatch, one
// request per batch rather than per handle (5000 single releases took a Close
// 30-50 s). On a PLC without sum writes it releases one by one. Either way it
// stops at the first request the PLC does not answer, so a dead PLC costs one
// timeout, and returns how many the PLC confirmed.
func (c *Client) releaseHandles(ctx context.Context, handles []uint32) (int, error) {
	if c.sumReleaseRefused.Load() {
		return c.releaseHandlesOneByOne(ctx, handles)
	}
	released := 0
	for start := 0; start < len(handles); start += maxHandleBatch {
		chunk := handles[start:min(start+maxHandleBatch, len(handles))]
		reqs := make([]SumWriteRequest, len(chunk))
		for i, h := range chunk {
			reqs[i] = SumWriteRequest{Group: uint32(GroupSymbolReleaseHandle), Data: binary.LittleEndian.AppendUint32(nil, h)}
		}
		res, err := c.sumWriteBatch(ctx, reqs)
		if errors.Is(err, errSumWriteUnsupported) {
			n, err := c.releaseHandlesOneByOne(ctx, handles[start:])
			return released + n, err
		}
		if err != nil {
			return released, err
		}
		var refusedHere []uint32
		for i, r := range res {
			switch r.Error {
			case ReturnCodeNoErrors:
				released++
			case ReturnCodeDeviceInvalidGroup, ReturnCodeDeviceServiceNotSupported:
				refusedHere = append(refusedHere, chunk[i])
			default: // e.g. an invalid handle: the PLC's answer for that handle
			}
		}
		if len(refusedHere) > 0 {
			c.sumReleaseRefused.Store(true)
			rest := append(refusedHere, handles[start+len(chunk):]...)
			n, err := c.releaseHandlesOneByOne(ctx, rest)
			return released + n, err
		}
	}
	return released, nil
}

// infoByName reads each name's symbol entry (0xF009) in bounded SumReadWrite
// batches, one name at a time where the PLC refuses those.
func (c *Client) infoByName(ctx context.Context, names []string) ([]resolveResult, error) {
	results := make([]resolveResult, 0, len(names))
	for start := 0; start < len(names); {
		end := nextNameChunk(names, start, maxResolveBatch, 1)
		chunk := names[start:end]
		reqs := make([]sumRWRequest, len(chunk))
		for i, n := range chunk {
			reqs[i] = sumRWRequest{group: uint32(GroupSymbolInfoByNameEx), readLen: resolveInfoReserve, name: n}
		}
		items, err := c.sumReadWrite(ctx, reqs, "batch symbol info", "reading symbol entries one at a time")
		switch {
		case errors.Is(err, errSumReadWriteUnsupported):
			for _, n := range chunk {
				sym, err := c.GetSymbolInfoByName(ctx, n)
				results = append(results, resolveResult{sym: sym, err: err})
			}
		case err != nil:
			return results, err
		default:
			for i, it := range items {
				var r resolveResult
				switch it.code {
				case ReturnCodeNoErrors:
					r.sym, r.err = parseSymbolInfo(it.data, chunk[i])
				case ReturnCodeDeviceInvalidSize: // entry larger than the reserve
					r.sym, r.err = c.GetSymbolInfoByName(ctx, chunk[i])
				default:
					r.err = it.code
				}
				results = append(results, r)
			}
		}
		start = end
	}
	return results, nil
}
