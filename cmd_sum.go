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

// Batched ADS sum commands. Exported Client methods send the one request they name (R-CL-013);
// the Session's ...WithFallback variants fall back to singles and remember refusals (R-SES-029).

// sumCmdSpec is what executeSumCommand runs: fixed-size items each way (add/delete notification).
// SumRead (several command IDs) and SumWrite (variable data) stay custom.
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

// executeSumCommand calls fallback if state is unsupported (2) or the PLC refuses the command
// (state flips to unsupported); other errors propagate, success marks the command supported.
func executeSumCommand[Req any, Res any](ctx context.Context, c *Client, spec sumCmdSpec[Req, Res], requests []Req) ([]Res, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	if spec.stateLoad() == 2 {
		return spec.fallback(ctx, requests)
	}
	res, err := sumCommandOnce(ctx, c, spec, requests)
	if err != nil && isSumCommandUnsupportedError(err) {
		// Once per command and client: the fallback works, so this is not a fault.
		level := slog.LevelDebug
		if spec.stateCASToUnsupported() {
			level = slog.LevelInfo
		}
		logCode(ctx, c.logger, level, CodeCapabilitySumUnsupported, err, "sum command not supported by PLC, using fallback", "group", uint32(spec.group))
		return spec.fallback(ctx, requests)
	}
	if err == nil {
		spec.stateCASToSupported()
	}
	return res, err
}

// sumCommandOnce sends one sum command and decodes the answer; it neither
// falls back nor remembers anything.
func sumCommandOnce[Req any, Res any](ctx context.Context, c *Client, spec sumCmdSpec[Req, Res], requests []Req) ([]Res, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	n := len(requests)
	// Guard uint32 overflow in the request and response size accounting, as SumRead does.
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
		return nil, fmt.Errorf("sum command (group 0x%X) failed: %w", uint32(spec.group), err)
	}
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

// SumRead reads every request in one SumRead (0xF080) round-trip and returns
// the PLC's answer, or its refusal, as it is.
func (c *Client) SumRead(ctx context.Context, requests []SumReadRequest) ([]SumReadResult, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	writeData, _, err := encodeSumRead(requests)
	if err != nil {
		return nil, err
	}
	resp, err := c.WriteRead(ctx, uint32(GroupSumupRead), uint32(len(requests)), sumReadPlainLen(requests), writeData)
	if err != nil {
		return nil, fmt.Errorf("SumRead failed: %w", err)
	}
	return c.parseSumReadPlainResponse(resp, requests)
}

// encodeSumRead builds the N x 12 byte request and the Ex answer size.
func encodeSumRead(requests []SumReadRequest) (writeData []byte, readLen uint32, err error) {
	n := len(requests)
	writeData = make([]byte, n*12)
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
		return nil, 0, fmt.Errorf("SumRead total response size %d exceeds uint32 max", total)
	}
	return writeData, uint32(total), nil
}

// sumReadWithFallback tries 0xF080, 0xF084, 0xF083, then single reads, and keeps what worked
// per connection. Not on executeSumCommand: it has three command IDs.
func (c *Client) sumReadWithFallback(ctx context.Context, requests []SumReadRequest) ([]SumReadResult, error) {
	if len(requests) == 0 {
		return nil, nil
	}

	cmd := c.capabilities.sumReadCmd.Load()
	if cmd == 1 {
		// Already determined: no sum read support
		return c.sumReadFallback(ctx, requests)
	}

	n := len(requests)
	writeData, readLen, err := encodeSumRead(requests)
	if err != nil {
		return nil, err
	}

	if cmd != 0 {
		// Already probed — use cached command
		return c.sumReadExec(ctx, Group(cmd), uint32(n), readLen, writeData, requests)
	}

	// First call: probe starting with Ex2, then Ex
	return c.sumReadProbe(ctx, uint32(n), readLen, writeData, requests)
}

// sumReadProbe tries 0xF080, 0xF084, 0xF083 and caches the first the PLC accepts. 0xF080 goes
// first: it is faster than the Ex variants, and the online-change counter catches online changes.
func (c *Client) sumReadProbe(ctx context.Context, count uint32, readLen uint32, writeData []byte, requests []SumReadRequest) ([]SumReadResult, error) {
	for _, g := range []Group{GroupSumupRead, GroupSumupReadEx2, GroupSumupReadEx} {
		n := readLen
		if g == GroupSumupRead {
			n = sumReadPlainLen(requests)
		}
		resp, err := c.WriteRead(ctx, uint32(g), count, n, writeData)
		if err == nil {
			c.capabilities.sumReadCmd.Store(uint32(g))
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
	c.capabilities.sumReadCmd.Store(1)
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

// parseSumReadPlainResponse parses a 0xF080 answer: [N × error][data]. Every item, failed or
// not, fills its requested length (TwinCAT 2 and 3), so any other total size cannot be split.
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

// parseSumReadResponse parses [N × (error, length)][data] of 0xF083 and 0xF084. Beckhoff documents
// a separate error array for 0xF083; TwinCAT 2 and 3 interleave it (PROTOCOL.md).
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
		// Failed items still advance dataOffset by their declared length so later items
		// align; bail only if it overflows the response.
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
		// A successful read returns exactly requests[i].Length bytes; shorter shifts later offsets.
		if lengths[i] < requests[i].Length {
			logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead per-item undersize — protocol drift", "item_index", i, "declared_length", lengths[i], "requested_length", requests[i].Length)
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		// Oversize shifts later offsets even when the total fits; reject, the cascade marks the rest.
		if lengths[i] > requests[i].Length {
			logCode(context.Background(), c.logger, slog.LevelError, CodeReadSumResponseInvalid, nil, "SumRead per-item oversize — protocol drift or wire corruption", "item_index", i, "declared_length", lengths[i], "requested_length", requests[i].Length)
			for j := i; j < n; j++ {
				results[j].Error = ReturnCodeDeviceInvalidSize
			}
			break
		}
		// Compare in uint32: on 32-bit int(0xFFFFFFFE) is -2, which defeats the guard and panics later.
		remaining := uint32(len(resp) - dataOffset)
		if lengths[i] > remaining {
			// Offsets depend on all preceding lengths, so one truncated item makes later ones unrecoverable.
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

// SumWrite writes every request in one SumWrite (0xF081) round-trip and returns
// the PLC's answer, or its refusal, as it is. Not on executeSumCommand: its
// items carry data of their own length.
func (c *Client) SumWrite(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
	if len(requests) == 0 {
		return nil, nil
	}
	return c.sumWriteOnce(ctx, requests)
}

// sumWriteWithFallback writes one by one where the PLC has no SumWrite.
func (c *Client) sumWriteWithFallback(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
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
	if c.capabilities.sumWriteState.Load() == 2 {
		return nil, errSumWriteUnsupported
	}
	results, err := c.sumWriteOnce(ctx, requests)
	if err != nil {
		if isSumCommandUnsupportedError(err) {
			c.capabilities.sumWriteState.CompareAndSwap(0, 2) // atomic: only first prober sets
			logCode(ctx, c.logger, slog.LevelInfo, CodeCapabilitySumUnsupported, err, "SumWrite not supported by PLC, using individual writes")
			return nil, errSumWriteUnsupported
		}
		// Writes are not idempotent and the PLC may have applied part of the batch.
		return nil, err
	}
	c.capabilities.sumWriteState.CompareAndSwap(0, 1) // atomic: only first prober sets
	return results, nil
}

// sumWriteOnce sends one SumWrite and decodes the answer.
func (c *Client) sumWriteOnce(ctx context.Context, requests []SumWriteRequest) ([]SumWriteResult, error) {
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
		return nil, fmt.Errorf("SumWrite failed: %w", err)
	}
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

// SumNotificationResult is one item of SumAddDeviceNotification. Skipped non-nil: the library did
// not send it (duplicate, resolution failure, aborted batch); else Error is the PLC's code.
// Handle is valid only when Skipped == nil and Error == ReturnCodeNoErrors.
type SumNotificationResult struct {
	Handle  uint32
	Error   ReturnCode // PLC-side return code; valid only when Skipped == nil
	Skipped error      // non-nil if library skipped this entry; Error/Handle not meaningful
}

// SumAddDeviceNotification adds every request in one SumAddDeviceNotification
// (0xF085) round-trip, modes as given, and returns the PLC's answer, or its
// refusal, as it is. TwinCAT 2 accepts in-context modes and delivers nothing.
func (c *Client) SumAddDeviceNotification(ctx context.Context, requests []SumNotificationRequest) ([]SumNotificationResult, error) {
	return sumCommandOnce(ctx, c, sumAddSpec(), requests)
}

// sumAddSpec is the wire shape of SumAddDeviceNotification.
func sumAddSpec() sumCmdSpec[SumNotificationRequest, SumNotificationResult] {
	return sumCmdSpec[SumNotificationRequest, SumNotificationResult]{
		group:         GroupSumupAddDeviceNotification,
		itemWriteSize: 40, // Group + Offset + Length + TransMode + MaxDelay + CycleTime + 16 reserved
		itemReadSize:  8,  // error(4) + handle(4)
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
			return nil // bytes 24-39 reserved, already zero
		},
		decode: func(resp []byte, n int) ([]SumNotificationResult, error) {
			items := make([]SumNotificationResult, n)
			for i := 0; i < n; i++ {
				items[i].Error = ReturnCode(binary.LittleEndian.Uint32(resp[i*8:]))
				items[i].Handle = binary.LittleEndian.Uint32(resp[i*8+4:])
			}
			return items, nil
		},
	}
}

// sumAddDeviceNotificationFunc adds onItem, run in order on this goroutine: per Add on the fallback
// path, since the PLC streams each handle before the batch ends; after decode otherwise.
func (c *Client) sumAddDeviceNotificationFunc(
	ctx context.Context,
	requests []SumNotificationRequest,
	onItem func(index int, res SumNotificationResult),
) ([]SumNotificationResult, error) {
	// Set by the fallback closure so the batched-path emit below doesn't
	// double-report items the fallback already reported.
	fellBack := false
	spec := sumAddSpec()
	spec.stateLoad = c.capabilities.sumAddNotifState.Load
	spec.stateCASToSupported = func() bool { return c.capabilities.sumAddNotifState.CompareAndSwap(0, 1) }
	spec.stateCASToUnsupported = func() bool { return c.capabilities.sumAddNotifState.CompareAndSwap(0, 2) }
	spec.fallback = func(ctx context.Context, reqs []SumNotificationRequest) ([]SumNotificationResult, error) {
		fellBack = true
		return c.sumAddNotificationFallback(ctx, reqs, onItem)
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

// SumDeleteDeviceNotification deletes every handle in one
// SumDeleteDeviceNotification (0xF086) round-trip and returns the PLC's
// per-handle codes, or its refusal, as they are.
func (c *Client) SumDeleteDeviceNotification(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	return sumCommandOnce(ctx, c, sumDeleteSpec(), handles)
}

// sumDeleteWithFallback deletes one by one where the PLC has no sum delete.
func (c *Client) sumDeleteWithFallback(ctx context.Context, handles []uint32) ([]ReturnCode, error) {
	spec := sumDeleteSpec()
	spec.stateLoad = c.capabilities.sumDeleteNotifState.Load
	spec.stateCASToSupported = func() bool { return c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 1) }
	spec.stateCASToUnsupported = func() bool { return c.capabilities.sumDeleteNotifState.CompareAndSwap(0, 2) }
	spec.fallback = c.sumDeleteNotificationFallback
	return executeSumCommand(ctx, c, spec, handles)
}

// sumDeleteSpec is the wire shape of SumDeleteDeviceNotification.
func sumDeleteSpec() sumCmdSpec[uint32, ReturnCode] {
	return sumCmdSpec[uint32, ReturnCode]{
		group:         GroupSumupDeleteDeviceNotification,
		itemWriteSize: 4, // handle
		itemReadSize:  4, // error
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
	}
}

// fallbackWindow is how many single requests a fallback keeps in flight: 4x
// faster on TC2 than one at a time, and no failures on any lab PLC.
const fallbackWindow = 4

// inFlight runs do(i) for i in [0, n), fewer than window open, done(i) in order on this goroutine.
// After a do reports stop nothing new starts; it waits for started ones and returns their count.
func inFlight(n int, window int, do func(i int) (stop bool), done func(i int)) int {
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

// sumAddNotificationFallback adds one by one, v2 modes downgraded to v1 (older PLCs ignore v2).
// onItem, if set, gets each result in order on this goroutine before Add i+fallbackWindow is sent.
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

// bestEffortDeleteNotifications deletes for cleanup, logs errors, returns how many went (0x714 and
// 0x715 count as gone). On *Session to go through the wrapper that keeps activeNotifications true.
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
func (d *deleteTally) gone() int { return d.deleted + d.handleGone + d.clientGone }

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

// sumDeleteNotificationFallback deletes one by one, fallbackWindow at a time. An ADS code is kept
// and the rest go on; any other error (closed, ctx done) ends it with the codes so far.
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
