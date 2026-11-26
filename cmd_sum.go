package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"time"
)

// Batched ADS sum commands: SumRead, SumWrite, SumAddDeviceNotification,
// SumDeleteDeviceNotification. Each falls back to individual commands when
// the PLC does not support the sum variant. Capability state is tracked via
// the capabilities type on *Client (see capabilities.go).

// sumCmdSpec describes a single sum-command's protocol contract for use
// with executeSumCommand. SumAddDeviceNotification and SumDeleteDeviceNotification
// fit this shape (fixed-size per-item request, fixed-size per-item response).
// SumRead has a two-command-ID fallback; SumWrite has a variable-size data
// section. Both retain custom orchestration — see their respective doc
// comments for rationale.
type sumCmdSpec[Req any, Res any] struct {
	stateLoad             func() uint32
	stateCASToSupported   func() bool
	stateCASToUnsupported func() bool
	group                 Group
	itemWriteSize         int
	itemReadSize          int
	encode                func(buf []byte, req Req) error
	decode                func(resp []byte, n int) ([]Res, error)
	fallback              func(ctx context.Context, requests []Req) ([]Res, error)
}

// executeSumCommand orchestrates a sum command end-to-end:
//  1. If state is "unsupported" (2), call fallback directly.
//  2. Encode requests into a contiguous buffer of n × itemWriteSize bytes.
//  3. Issue WriteRead.
//  4. On error: if isSumCommandUnsupportedError, CAS state to unsupported,
//     log Warn, call fallback. Otherwise propagate.
//  5. On success: CAS state to supported, length-check response, decode.
func executeSumCommand[Req any, Res any](ctx context.Context, c *Client, spec sumCmdSpec[Req, Res], requests []Req) ([]Res, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	if spec.stateLoad() == 2 {
		return spec.fallback(ctx, requests)
	}
	n := len(requests)
	// Guard against uint32 overflow on response-size accounting. SumRead has the
	// same check at SumRead:128-130; mirror here for the generic executor so
	// SumAddDeviceNotification / SumDeleteDeviceNotification get the same defense.
	if uint64(n)*uint64(spec.itemReadSize) > uint64(math.MaxUint32) {
		return nil, fmt.Errorf("sum command (group 0x%X) response size overflow: %d items × %d bytes", uint32(spec.group), n, spec.itemReadSize)
	}
	if uint64(n)*uint64(spec.itemWriteSize) > uint64(math.MaxUint32) {
		return nil, fmt.Errorf("sum command (group 0x%X) request size overflow: %d items × %d bytes", uint32(spec.group), n, spec.itemWriteSize)
	}
	writeData := make([]byte, n*spec.itemWriteSize)
	for i, req := range requests {
		if err := spec.encode(writeData[i*spec.itemWriteSize:(i+1)*spec.itemWriteSize], req); err != nil {
			return nil, fmt.Errorf("encode item %d: %w", i, err)
		}
	}
	readLen := uint32(n * spec.itemReadSize)
	resp, err := c.WriteRead(ctx, uint32(spec.group), uint32(n), readLen, writeData)
	if err != nil {
		if isSumCommandUnsupportedError(err) {
			// Once per command and client: the fallback works, so this is not a fault.
			level := slog.LevelDebug
			if spec.stateCASToUnsupported() {
				level = slog.LevelInfo
			}
			logCode(ctx, c.logger, level, CodeCapabilitySumUnsupported, err, "sum command not supported by PLC, using fallback", "group", uint32(spec.group))
			return spec.fallback(ctx, requests)
		}
		return nil, fmt.Errorf("sum command (group 0x%X) failed: %w", uint32(spec.group), err)
	}
	spec.stateCASToSupported()
	if len(resp) < n*spec.itemReadSize {
		return nil, fmt.Errorf("sum command (group 0x%X) response too short: got %d, expected at least %d", uint32(spec.group), len(resp), n*spec.itemReadSize)
	}
	return spec.decode(resp, n)
}

// SumReadRequest represents a single read request within a sum/batch read.
type SumReadRequest struct {
	Group  uint32
	Offset uint32
	Length uint32
}

// SumReadResult represents the result of a single read within a sum/batch read.
type SumReadResult struct {
	Error ReturnCode
	Data  []byte
}

// SumRead performs a batch read of multiple index group/offset/length combinations
// in a single ADS round-trip.
//
// Tries SumRead (0xF080), then SumReadEx2 (0xF084), then SumReadEx (0xF083),
// then individual reads. The detected level is cached until reconnect. Deliberately not on executeSumCommand: the
// two-command-ID fallback does not fit its single-spec contract.
func (c *Client) SumRead(ctx context.Context, requests []SumReadRequest) ([]SumReadResult, error) {
	if len(requests) == 0 {
		return nil, nil
	}

	cmd := c.capabilities.SumReadCmdLoad()
	if cmd == 1 {
		// Already determined: no sum read support
		return c.sumReadFallback(ctx, requests)
	}

	n := len(requests)

	// Build write data: N × 12 bytes (group + offset + length per request)
	writeData := make([]byte, n*12)
	var totalReadLen uint64
	for i, req := range requests {
		binary.LittleEndian.PutUint32(writeData[i*12:], req.Group)
		binary.LittleEndian.PutUint32(writeData[i*12+4:], req.Offset)
		binary.LittleEndian.PutUint32(writeData[i*12+8:], req.Length)
		totalReadLen += uint64(req.Length)
	}

	// Response: [N × (error(4), length(4))][data]
	total := uint64(n)*8 + totalReadLen
	if total > math.MaxUint32 {
		return nil, fmt.Errorf("SumRead total response size %d exceeds uint32 max", total)
	}
	readLen := uint32(total)

	if cmd != 0 {
		// Already probed — use cached command
		return c.sumReadExec(ctx, Group(cmd), uint32(n), readLen, writeData, requests)
	}

	// First call: probe starting with Ex2, then Ex
	return c.sumReadProbe(ctx, uint32(n), readLen, writeData, requests)
}

// sumReadProbe tries SumRead (0xF080), then SumReadEx2 (0xF084), then SumReadEx
// (0xF083), caching the first the PLC accepts. 0xF080 first: every lab PLC
// answers it, faster than the Ex variants (550 values on a CX8190: 6.4 ms
// against 10.1 ms), and online changes are caught by the online-change counter
// rather than by the lengths 0xF084 reports.
func (c *Client) sumReadProbe(ctx context.Context, count uint32, readLen uint32, writeData []byte, requests []SumReadRequest) ([]SumReadResult, error) {
	for _, g := range []Group{GroupSumupRead, GroupSumupReadEx2, GroupSumupReadEx} {
		n := readLen
		if g == GroupSumupRead {
			n = sumReadPlainLen(requests)
		}
		resp, err := c.WriteRead(ctx, uint32(g), count, n, writeData)
		if err == nil {
			c.capabilities.SumReadCmdStore(uint32(g))
			c.logger.Info("SumRead command chosen", "group", fmt.Sprintf("0x%X", uint32(g)))
			if g == GroupSumupRead {
				return c.parseSumReadPlainResponse(resp, requests)
			}
			return c.parseSumReadResponse(resp, int(count), requests)
		}
		if !isSumCommandUnsupportedError(err) {
			return nil, fmt.Errorf("SumRead failed: %w", err)
		}
		c.logger.Info("SumRead command not supported, trying the next", "group", fmt.Sprintf("0x%X", uint32(g)), "error", err)
	}
	logCode(ctx, c.logger, slog.LevelInfo, CodeCapabilitySumUnsupported, nil, "no sum read command supported, using individual reads")
	c.capabilities.SumReadCmdStore(1)
	return c.sumReadFallback(ctx, requests)
}

// sumReadExec performs a sum read with a known-good command.
func (c *Client) sumReadExec(ctx context.Context, group Group, count uint32, readLen uint32, writeData []byte, requests []SumReadRequest) ([]SumReadResult, error) {
	if group == GroupSumupRead {
		readLen = sumReadPlainLen(requests)
	}
	resp, err := c.WriteRead(ctx, uint32(group), count, readLen, writeData)
	if err != nil {
		return nil, fmt.Errorf("SumRead failed: %w", err)
	}
	if group == GroupSumupRead {
		return c.parseSumReadPlainResponse(resp, requests)
	}
	return c.parseSumReadResponse(resp, int(count), requests)
}

// sumReadPlainLen is the 0xF080 answer size: N codes, then each item's
// requested bytes. SumRead has already checked it fits a uint32.
func sumReadPlainLen(requests []SumReadRequest) uint32 {
	n := uint32(len(requests)) * 4
	for _, r := range requests {
		n += r.Length
	}
	return n
}

// parseSumReadPlainResponse parses a 0xF080 answer: [N × error][data]. Every
// item, failed or not, fills its requested length (measured on TwinCAT 2 and 3),
// so anything but the exact size cannot be split.
func (c *Client) parseSumReadPlainResponse(resp []byte, requests []SumReadRequest) ([]SumReadResult, error) {
	if want := sumReadPlainLen(requests); uint32(len(resp)) != want {
		return nil, fmt.Errorf("SumRead (0xF080) answer is %d bytes, want %d for %d items", len(resp), want, len(requests))
	}
	results := make([]SumReadResult, len(requests))
	off := uint32(len(requests)) * 4
	for i, r := range requests {
		results[i].Error = ReturnCode(binary.LittleEndian.Uint32(resp[i*4:]))
		if results[i].Error == ReturnCodeNoErrors {
			results[i].Data = resp[off : off+r.Length]
		}
		off += r.Length
	}
	return results, nil
}

// parseSumReadResponse parses the [N × (error, length)][data] response format
// shared by both SumReadEx (0xF083) and SumReadEx2 (0xF084).
//
// Note: The official Beckhoff PDF shows 0xF083 with a separate error array (like 0xF080),
// but empirical testing on both TwinCAT 2 and TwinCAT 3 confirms 0xF083 returns the
// interleaved format identical to 0xF084. See PROTOCOL.md for details.
func (c *Client) parseSumReadResponse(resp []byte, n int, requests []SumReadRequest) ([]SumReadResult, error) {
	if len(resp) < n*8 {
		return nil, fmt.Errorf("SumRead response too short: got %d bytes, expected at least %d", len(resp), n*8)
	}

	results := make([]SumReadResult, n)
	lengths := make([]uint32, n)
	for i := 0; i < n; i++ {
		results[i].Error = ReturnCode(binary.LittleEndian.Uint32(resp[i*8:]))
		lengths[i] = binary.LittleEndian.Uint32(resp[i*8+4:])
	}

	dataOffset := n * 8
	for i := 0; i < n; i++ {
		// Errored items: skip data-section validation but STILL advance dataOffset
		// by the declared length so subsequent items align. Beckhoff is silent
		// on whether failed items emit data bytes; we treat lengths[i] as the
		// truth and only bail if it would overflow the response buffer.
		if results[i].Error != ReturnCodeNoErrors {
			remaining := uint32(len(resp) - dataOffset)
			if lengths[i] > remaining {
				logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead errored-item declared length exceeds remaining bytes — protocol drift", "item_index", i, "declared_length", lengths[i], "bytes_remaining", remaining, "items_lost", n-i)
				for j := i; j < n; j++ {
					results[j].Error = ReturnCodeDeviceInvalidSize
				}
				break
			}
			dataOffset += int(lengths[i])
			continue
		}
		// Reject per-item undersize: protocol contract says a successful read
		// returns exactly requests[i].Length bytes. Anything shorter shifts
		// subsequent offsets in the data section.
		if lengths[i] < requests[i].Length {
			logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead per-item undersize — protocol drift", "item_index", i, "declared_length", lengths[i], "requested_length", requests[i].Length)
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		// reject per-item oversize. PLC declaring a bigger length than
		// requested would shift all subsequent items' offsets even if total
		// bytes fit in the response. Reject and break (cascade marks remaining).
		if lengths[i] > requests[i].Length {
			logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead per-item oversize — protocol drift or wire corruption", "item_index", i, "declared_length", lengths[i], "requested_length", requests[i].Length)
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		// Compare in uint32 space first to avoid int wrap on 32-bit Go.
		// On 32-bit, int(uint32(0xFFFFFFFE)) = -2, so dataOffset + that wraps
		// below len(resp) and the guard misfires; allocations after that panic.
		remaining := uint32(len(resp) - dataOffset)
		if lengths[i] > remaining {
			// Data section is position-dependent: each item's offset depends on
			// the cumulative lengths of all preceding items. Once one item is
			// truncated, all subsequent offsets are wrong and unrecoverable.
			logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead truncated — likely protocol corruption", "items_lost", n-i, "declared_length", lengths[i], "bytes_remaining", remaining, "item_index", i)
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		end := dataOffset + int(lengths[i])
		results[i].Data = make([]byte, lengths[i])
		copy(results[i].Data, resp[dataOffset:end])
		dataOffset = end
	}

	return results, nil
}

// sumReadFallback performs individual reads when no sum read command is supported.
func (c *Client) sumReadFallback(ctx context.Context, requests []SumReadRequest) ([]SumReadResult, error) {
	results := make([]SumReadResult, len(requests))
	for i, req := range requests {
		data, err := c.Read(ctx, req.Group, req.Offset, req.Length)
		if err == nil {
			results[i].Data = data
			continue
		}
		var rc ReturnCode
		if !errors.As(err, &rc) {
			// Not the PLC's answer: the link failed, and every further item would cost a timeout.
			return results[:i], fmt.Errorf("SumRead fallback stopped at item %d of %d: %w", i, len(requests), err)
		}
		results[i].Error = rc
		logCode(ctx, c.logger, slog.LevelWarn, CodeReadItemFailed, err, "individual read failed in SumRead fallback", "index", i)
	}
	return results, nil
}

// SumWriteRequest represents a single write request within a sum/batch write.
type SumWriteRequest struct {
	Group  uint32
	Offset uint32
	Data   []byte
}

// SumWriteResult represents the result of a single write within a sum/batch write.
type SumWriteResult struct {
	Error ReturnCode
}

// SumWrite performs a batch write using GroupSumupWrite (0xF081).
// This writes multiple index group/offset combinations in a single ADS round-trip.
// If the sum command fails (e.g. on older PLCs), it falls back to individual writes.
//
// SumWrite is intentionally NOT migrated to executeSumCommand. The request payload
// has a header section (Group+Offset+Length per item) followed by a concatenated
// data section (variable-size Data bytes per item). The generic helper's fixed
// itemWriteSize cannot represent this. Custom orchestration is required.
func (c *Client) SumWrite(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	results, err := c.sumWriteBatch(ctx, requests)
	if errors.Is(err, errSumWriteUnsupported) {
		return c.sumWriteFallback(ctx, requests)
	}
	return results, err
}

// errSumWriteUnsupported means the PLC has no SumWrite (0xF081).
var errSumWriteUnsupported = errors.New("SumWrite not supported by the PLC")

// sumWriteBatch is SumWrite without the per-item fallback, for callers that
// fall back their own way.
func (c *Client) sumWriteBatch(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
	if c.capabilities.SumWriteStateLoad() == 2 {
		return nil, errSumWriteUnsupported
	}

	n := len(requests)

	// Build write data: N × 12 byte headers [Group(4) + Offset(4) + Length(4)] + concatenated data
	var totalDataLen int
	for _, req := range requests {
		totalDataLen += len(req.Data)
	}

	writeData := make([]byte, n*12+totalDataLen)
	for i, req := range requests {
		binary.LittleEndian.PutUint32(writeData[i*12:], req.Group)
		binary.LittleEndian.PutUint32(writeData[i*12+4:], req.Offset)
		binary.LittleEndian.PutUint32(writeData[i*12+8:], uint32(len(req.Data)))
	}
	dataOffset := n * 12
	for _, req := range requests {
		copy(writeData[dataOffset:], req.Data)
		dataOffset += len(req.Data)
	}

	// Response: N × 4 bytes (one uint32 error code per item)
	readLen := uint32(n * 4)

	resp, err := c.WriteRead(ctx, uint32(GroupSumupWrite), uint32(n), readLen, writeData)
	if err != nil {
		if isSumCommandUnsupportedError(err) {
			c.capabilities.SumWriteStateCAS(0, 2) // atomic: only first prober sets
			logCode(ctx, c.logger, slog.LevelInfo, CodeCapabilitySumUnsupported, err, "SumWrite not supported by PLC, using individual writes")
			return nil, errSumWriteUnsupported
		}
		// Don't fall back for transient errors — writes are not idempotent
		// and the PLC may have partially applied the batch
		return nil, fmt.Errorf("SumWrite failed: %w", err)
	}

	c.capabilities.SumWriteStateCAS(0, 1) // atomic: only first prober sets

	if len(resp) < n*4 {
		return nil, fmt.Errorf("SumWrite response too short: got %d bytes, expected %d", len(resp), n*4)
	}

	results := make([]SumWriteResult, n)
	for i := 0; i < n; i++ {
		results[i].Error = ReturnCode(binary.LittleEndian.Uint32(resp[i*4:]))
	}

	return results, nil
}

// sumWriteFallback performs individual writes when sum write is not supported.
func (c *Client) sumWriteFallback(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
	results := make([]SumWriteResult, len(requests))
	for i, req := range requests {
		err := c.Write(ctx, req.Group, req.Offset, req.Data)
		if err == nil {
			continue
		}
		var rc ReturnCode
		if !errors.As(err, &rc) {
			// Not the PLC's answer: item i's outcome is unknown, and the rest are not sent.
			return results[:i], fmt.Errorf("SumWrite fallback stopped at item %d of %d: %w", i, len(requests), err)
		}
		results[i].Error = rc
		logCode(ctx, c.logger, slog.LevelWarn, CodeWriteItemFailed, err, "individual write failed in SumWrite fallback", "index", i)
	}
	return results, nil
}

// SumNotificationRequest represents a single notification add request within a batch.
type SumNotificationRequest struct {
	Group            uint32
	Offset           uint32
	Length           uint32
	TransmissionMode TransMode
	MaxDelay         time.Duration
	CycleTime        time.Duration
}

// SumNotificationResult is a per-item result from SumAddDeviceNotification.
// Either Skipped is non-nil (library refused to send this entry — duplicate,
// resolution failure, transport-aborted batch) or Skipped is nil and Error
// carries the PLC-side return code. Handle is valid only when Skipped == nil
// AND Error == ReturnCodeNoErrors.
type SumNotificationResult struct {
	Handle  uint32
	Error   ReturnCode // PLC-side return code; valid only when Skipped == nil
	Skipped error      // non-nil if library skipped this entry; Error/Handle not meaningful
}

// SumAddDeviceNotification adds multiple device notifications in a single ADS
// round-trip using GroupSumupAddDeviceNotification (0xF085). Falls back to
// individual AddDeviceNotification calls on older PLCs.
func (c *Client) SumAddDeviceNotification(ctx context.Context, requests []SumNotificationRequest) ([]SumNotificationResult, error) {
	return c.sumAddDeviceNotificationFunc(ctx, requests, nil)
}

// sumAddDeviceNotificationFunc is SumAddDeviceNotification with a per-item
// callback fired as each result is known. It exists for the PLC that rejects the
// sum command: the call degrades to one Add per request and the PLC streams each
// handle as it creates it, so a caller waiting for the whole batch cannot
// recognise the early ones -- several hundred ms on a 40-symbol TC2 batch.
//
// onItem runs on the calling goroutine, once per request, in order: progressively
// on the fallback path and after decode on the batched one, so callers get a
// single commit path either way.
func (c *Client) sumAddDeviceNotificationFunc(
	ctx context.Context,
	requests []SumNotificationRequest,
	onItem func(index int, res SumNotificationResult),
) ([]SumNotificationResult, error) {
	// Set by the fallback closure so the batched-path emit below doesn't
	// double-report items the fallback already reported.
	fellBack := false
	spec := sumCmdSpec[SumNotificationRequest, SumNotificationResult]{
		stateLoad:             c.capabilities.SumAddNotifStateLoad,
		stateCASToSupported:   func() bool { return c.capabilities.SumAddNotifStateCAS(0, 1) },
		stateCASToUnsupported: func() bool { return c.capabilities.SumAddNotifStateCAS(0, 2) },
		group:                 GroupSumupAddDeviceNotification,
		itemWriteSize:         40, // Group + Offset + Length + TransMode + MaxDelay + CycleTime + 16 reserved
		itemReadSize:          8,  // error(4) + handle(4)
		encode: func(buf []byte, req SumNotificationRequest) error {
			maxDelayTicks, err := durationToADSTicks(req.MaxDelay, "MaxDelay")
			if err != nil {
				return err
			}
			cycleTimeTicks, err := durationToADSTicks(req.CycleTime, "CycleTime")
			if err != nil {
				return err
			}
			binary.LittleEndian.PutUint32(buf[0:], req.Group)
			binary.LittleEndian.PutUint32(buf[4:], req.Offset)
			binary.LittleEndian.PutUint32(buf[8:], req.Length)
			binary.LittleEndian.PutUint32(buf[12:], uint32(req.TransmissionMode))
			binary.LittleEndian.PutUint32(buf[16:], maxDelayTicks)
			binary.LittleEndian.PutUint32(buf[20:], cycleTimeTicks)
			// bytes 24-39 reserved (already zero)
			return nil
		},
		decode: func(resp []byte, n int) ([]SumNotificationResult, error) {
			items := make([]SumNotificationResult, n)
			for i := 0; i < n; i++ {
				items[i].Error = ReturnCode(binary.LittleEndian.Uint32(resp[i*8:]))
				items[i].Handle = binary.LittleEndian.Uint32(resp[i*8+4:])
			}
			return items, nil
		},
		fallback: func(ctx context.Context, reqs []SumNotificationRequest) ([]SumNotificationResult, error) {
			fellBack = true
			return c.sumAddNotificationFallback(ctx, reqs, onItem)
		},
	}
	results, err := executeSumCommand(ctx, c, spec, requests)
	if err != nil || onItem == nil || fellBack {
		return results, err
	}
	for i, r := range results {
		onItem(i, r)
	}
	return results, nil
}

// SumDeleteDeviceNotification deletes multiple device notifications by handle
// in a single ADS round-trip using GroupSumupDeleteDeviceNotification (0xF086).
// Falls back to individual DeleteDeviceNotification calls on older PLCs.
//
// Returns the per-handle ReturnCode slice from the PLC. Persistent
// activeNotifications cleanup is the caller's responsibility; Session
// wraps this with its notifications.lock cleanup in Session.SumDeleteDeviceNotification.
func (c *Client) SumDeleteDeviceNotification(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	spec := sumCmdSpec[uint32, ReturnCode]{
		stateLoad:             c.capabilities.SumDeleteNotifStateLoad,
		stateCASToSupported:   func() bool { return c.capabilities.SumDeleteNotifStateCAS(0, 1) },
		stateCASToUnsupported: func() bool { return c.capabilities.SumDeleteNotifStateCAS(0, 2) },
		group:                 GroupSumupDeleteDeviceNotification,
		itemWriteSize:         4, // handle
		itemReadSize:          4, // error
		encode: func(buf []byte, h uint32) error {
			binary.LittleEndian.PutUint32(buf, h)
			return nil
		},
		decode: func(resp []byte, n int) ([]ReturnCode, error) {
			out := make([]ReturnCode, n)
			for i := 0; i < n; i++ {
				out[i] = ReturnCode(binary.LittleEndian.Uint32(resp[i*4:]))
			}
			return out, nil
		},
		fallback: c.sumDeleteNotificationFallback,
	}
	return executeSumCommand(ctx, c, spec, handles)
}

// fallbackWindow is how many single requests a fallback keeps in flight: 4x
// faster on TC2 than one at a time, and no failures on any lab PLC.
const fallbackWindow = 4

// inFlight runs do(i) for i in [0, n) and calls done(i) on this goroutine in index
// order. Fewer than window calls are ever started but not yet done, so done(i) has
// run before do(i+window) starts. After a do reports stop nothing new starts; it
// waits for every started call and returns how many started.
func inFlight(n, window int, do func(i int) (stop bool), done func(i int)) int {
	finished := make(chan int, window)
	stop := make([]bool, n)
	complete := make([]bool, n)
	started, next, halted := 0, 0, false
	for {
		for !halted && started < n && started-next < window {
			go func(i int) {
				stop[i] = do(i)
				finished <- i
			}(started)
			started++
		}
		if next == started {
			return started
		}
		i := <-finished
		complete[i] = true
		halted = halted || stop[i]
		for next < started && complete[next] {
			done(next)
			next++
		}
	}
}

// sumAddNotificationFallback adds notifications individually when sum commands are not supported.
// It also downgrades v2 transmission modes to v1 equivalents since older PLCs silently ignore v2 modes.
//
// onItem, when non-nil, is called with each result in index order on this goroutine,
// before Add i+fallbackWindow is sent: the PLC streams a handle from its Add on.
func (c *Client) sumAddNotificationFallback(ctx context.Context, requests []SumNotificationRequest, onItem func(int, SumNotificationResult)) ([]SumNotificationResult, error) {
	results := make([]SumNotificationResult, len(requests))
	transport := make([]error, len(requests))
	report := func(i int) {
		if onItem != nil {
			onItem(i, results[i])
		}
	}
	started := inFlight(len(requests), fallbackWindow, func(i int) bool {
		req := requests[i]
		// Downgrade v2 modes for older PLCs that don't support them
		transMode := downgradeTransMode(req.TransmissionMode)
		if transMode != req.TransmissionMode {
			c.logger.Info("downgraded transmission mode for older PLC",
				"from", req.TransmissionMode.String(),
				"to", transMode.String(),
				"index", i)
		}
		h, err := c.AddDeviceNotification(ctx, req.Group, req.Offset, req.Length, transMode, req.MaxDelay, req.CycleTime)
		if err == nil {
			results[i].Handle = h
			return false
		}
		var rc ReturnCode
		if !errors.As(err, &rc) {
			// Not a PLC verdict: the transport or the context failed, and every
			// further Add would burn its own timeout on a connection that is gone.
			transport[i] = err
			results[i].Skipped = fmt.Errorf("%w: %w", ErrNotificationTransportFailure, err)
			return true
		}
		results[i].Error = rc
		logCode(ctx, c.logger, slog.LevelWarn, CodeNotifAddRefused, err, "individual AddDeviceNotification failed in fallback", "index", i)
		return false
	}, report)
	failedAt := slices.IndexFunc(transport[:started], func(err error) bool { return err != nil })
	if failedAt < 0 {
		return results, nil
	}
	// Adds already in flight when the transport failed keep their outcome: one that
	// succeeded is registered on the PLC and must be bound, not abandoned.
	for j := started; j < len(requests); j++ {
		results[j].Skipped = fmt.Errorf("%w: batch aborted at item %d", ErrNotificationTransportFailure, failedAt)
		report(j)
	}
	logCode(ctx, c.logger, slog.LevelWarn, CodeNotifAddTransportFailed, transport[failedAt], "AddDeviceNotification fallback aborted: transport failed mid-batch", "index", failedAt, "abandoned", len(requests)-started)
	return results, transport[failedAt]
}

// bestEffortDeleteNotifications deletes handles for cleanup paths that cannot act
// on a failure, logging errors rather than returning them, and reports how many
// went. 0x714 and 0x715 count as gone. On *Session because it routes through the
// wrapper that keeps activeNotifications consistent with the PLC.
func (sess *Session) bestEffortDeleteNotifications(ctx context.Context, handles []uint32) int {
	tally, _ := sess.bestEffortDeleteReporting(ctx, handles)
	return tally.gone()
}

// deleteTally counts how a batch of deletes went. The PLC's answer matters
// beyond cleanup: 0x715 means it dropped this client and every handle with it.
type deleteTally struct {
	deleted    int // the PLC deleted the handle
	handleGone int // 0x714: no such handle, the client is still known
	clientGone int // 0x715: the PLC no longer knows this client at all
}

// gone is how many handles no longer exist on the PLC, whoever removed them.
func (d deleteTally) gone() int { return d.deleted + d.handleGone + d.clientGone }

func (d *deleteTally) add(code ReturnCode) {
	switch code {
	case ReturnCodeNoErrors:
		d.deleted++
	case ReturnCodeDeviceNotifyHandleInvalid:
		d.handleGone++
	case ReturnCodeDeviceClientUnknown:
		d.clientGone++
	default:
	}
}

// bestEffortDeleteReporting is bestEffortDeleteNotifications that also returns the
// handles no delete reached, because the transport or the context failed first.
func (sess *Session) bestEffortDeleteReporting(ctx context.Context, handles []uint32) (deleteTally, []uint32) {
	var tally deleteTally
	if len(handles) == 0 {
		return tally, nil
	}
	codes, err := sess.sumDeleteDeviceNotification(ctx, handles)
	// The fallback returns partial codes with an error on a transport failure;
	// handles deleted before it still count.
	for _, code := range codes {
		tally.add(code)
	}
	if err != nil {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifReleaseFailed, err, "bestEffortDelete: SumDeleteDeviceNotification failed", "partial_gone", tally.gone(), "handles", len(handles))
		if isDeviceAnswer(err) || len(codes) >= len(handles) {
			return tally, nil // the PLC answered: asking again gets the same answer
		}
		return tally, slices.Clone(handles[len(codes):])
	}
	if tally.gone() < len(handles) {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifReleaseFailed, nil, "bestEffortDelete: some handles not cleaned up", "gone", tally.gone(), "requested", len(handles))
	}
	return tally, nil
}

// sumDeleteNotificationFallback deletes individually when sum commands are
// unsupported, fallbackWindow at a time. An ADS code is stored and the rest go on;
// anything else (transport closed, ctx cancelled) ends it with the codes before it.
func (c *Client) sumDeleteNotificationFallback(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	codes := make([]ReturnCode, len(handles))
	transport := make([]error, len(handles))
	started := inFlight(len(handles), fallbackWindow, func(i int) bool {
		err := c.DeleteDeviceNotification(ctx, handles[i])
		if err == nil {
			return false
		}
		var rc ReturnCode
		if !errors.As(err, &rc) {
			transport[i] = err
			return true
		}
		codes[i] = rc
		// 0x715: the PLC no longer knows this client, so none of its handles exist.
		return rc == ReturnCodeDeviceClientUnknown
	}, func(int) {})
	if i := slices.IndexFunc(transport[:started], func(err error) bool { return err != nil }); i >= 0 {
		// Don't synthesize codes that would lie about the cause downstream.
		logCode(ctx, c.logger, slog.LevelWarn, CodeNotifReleaseFailed, transport[i], "individual DeleteDeviceNotification: transport-level failure, aborting fallback", "handle", handles[i], "processed", i, "remaining", len(handles)-i)
		return codes[:i], fmt.Errorf("sumDeleteNotificationFallback aborted at handle index %d: %w", i, transport[i])
	}
	if started < len(handles) {
		for j := started; j < len(handles); j++ {
			codes[j] = ReturnCodeDeviceClientUnknown
		}
		c.logger.Debug("individual DeleteDeviceNotification: PLC no longer knows this client, the rest are gone too",
			"skipped", len(handles)-started)
	}
	for i, code := range codes[:started] {
		switch {
		case code == ReturnCodeNoErrors:
		case isBestEffortDeleteSuccess(code):
			// 0x714 / 0x715: already gone PLC-side, typical after a reconnect.
			c.logger.Debug("individual DeleteDeviceNotification: handle already gone PLC-side", "handle", handles[i], "ads_code", code)
		default:
			logCode(ctx, c.logger, slog.LevelWarn, CodeNotifReleaseFailed, code, "individual DeleteDeviceNotification failed in fallback", "handle", handles[i])
		}
	}
	return codes, nil
}
