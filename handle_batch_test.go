package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// handleBatchItem is one decoded sub-request of a 0xF082 handle batch, parsed
// here independently of the production encoder so the two cannot agree on a bug.
type handleBatchItem struct {
	group, offset, readLen, writeLen uint32
	payload                          []byte
}

func decodeHandleBatchRequest(t *testing.T, count uint32, req []byte) []handleBatchItem {
	t.Helper()
	descLen := int(count) * 16
	if len(req) < descLen {
		t.Fatalf("0xF082 request: %d bytes, want at least %d for %d descriptors", len(req), descLen, count)
	}
	items := make([]handleBatchItem, count)
	off := descLen
	for i := range items {
		d := req[i*16:]
		items[i] = handleBatchItem{
			group:    binary.LittleEndian.Uint32(d[0:]),
			offset:   binary.LittleEndian.Uint32(d[4:]),
			readLen:  binary.LittleEndian.Uint32(d[8:]),
			writeLen: binary.LittleEndian.Uint32(d[12:]),
		}
		end := off + int(items[i].writeLen)
		if end > len(req) {
			t.Fatalf("0xF082 item %d: payload runs past the request (%d > %d)", i, end, len(req))
		}
		items[i].payload = req[off:end]
		off = end
	}
	if off != len(req) {
		t.Fatalf("0xF082 request: %d trailing bytes after the last payload", len(req)-off)
	}
	return items
}

// buildHandleBatchResponse lays out N x {error, length} then the data section,
// the way TwinCAT answers 0xF082. A failed item carries no data bytes.
func buildHandleBatchResponse(codes []ReturnCode, handles []uint32) []byte {
	var hdr, data bytes.Buffer
	for i, rc := range codes {
		_ = binary.Write(&hdr, binary.LittleEndian, uint32(rc))
		if rc != ReturnCodeNoErrors {
			_ = binary.Write(&hdr, binary.LittleEndian, uint32(0))
			continue
		}
		_ = binary.Write(&hdr, binary.LittleEndian, uint32(4))
		_ = binary.Write(&data, binary.LittleEndian, handles[i])
	}
	return append(hdr.Bytes(), data.Bytes()...)
}

// fakeHandlePLC resolves names to handles over both 0xF082 and 0xF003, and
// counts each, so a test can tell which path the library took.
type fakeHandlePLC struct {
	t       *testing.T
	mu      sync.Mutex
	handles map[string]uint32 // lower-cased name -> handle; absent = 0x710

	batches   atomic.Int32 // 0xF082 round-trips
	batchSize []int        // items per 0xF082, in order
	singles   atomic.Int32 // 0xF003 round-trips
	released  []uint32

	infoSingles atomic.Int32                  // single 0xF009 round-trips
	tooBig      map[string]bool               // lower-cased names whose batched info answers 0x705
	garbageTerm bool                          // TC2 2.11: garbage instead of NUL after the name
	onBatch     func(items []handleBatchItem) // test hook, runs under f.mu
	refuse      atomic.Bool                   // fail every symbol info lookup
	// poolLeft, when >= 0, is how many handles the PLC's pool still gives out; past it each name is
	// refused with poolCode until the next batch, by which time the pool has grown.
	poolLeft atomic.Int32
	poolCode ReturnCode
}

func newFakeHandlePLC(t *testing.T, srv *scriptableServer, names ...string) *fakeHandlePLC {
	t.Helper()
	f := &fakeHandlePLC{t: t, handles: map[string]uint32{}, tooBig: map[string]bool{}}
	f.poolLeft.Store(-1)
	for i, n := range names {
		f.handles[strings.ToLower(n)] = 0x1000 + uint32(i)
	}
	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		f.batches.Add(1)
		if f.refuse.Load() {
			return ReturnCodeDeviceNotInitialized, nil
		}
		items := decodeHandleBatchRequest(t, count, req)
		codes := make([]ReturnCode, len(items))
		data := make([][]byte, len(items))
		f.mu.Lock()
		defer f.mu.Unlock()
		f.batchSize = append(f.batchSize, len(items))
		if f.onBatch != nil {
			f.onBatch(items)
		}
		for i, it := range items {
			h, ok := f.lookup(it.payload)
			switch {
			case it.offset != 0:
				t.Errorf("0xF082 item %d: IO=%d, want 0", i, it.offset)
			case !ok:
				codes[i] = ReturnCodeDeviceSymbolNoFound
			case it.group == uint32(GroupSymbolHandleByName):
				if it.readLen != 4 {
					t.Errorf("0xF082 handle item %d: RL=%d, want 4", i, it.readLen)
				}
				if left := f.poolLeft.Load(); left == 0 {
					codes[i] = f.poolCode
					continue
				} else if left > 0 {
					f.poolLeft.Add(-1)
				}
				data[i] = buildHandlePayload(h)
			case it.group == uint32(GroupSymbolInfoByNameEx):
				name := string(it.payload[:len(it.payload)-1])
				info := f.infoPayload(name, h)
				if f.tooBig[strings.ToLower(name)] || uint32(len(info)) > it.readLen {
					codes[i] = ReturnCodeDeviceInvalidSize
					continue
				}
				data[i] = info
			default:
				t.Errorf("0xF082 item %d: unexpected IG=0x%X", i, it.group)
				codes[i] = ReturnCodeDeviceServiceNotSupported
			}
		}
		if f.poolLeft.Load() == 0 {
			f.poolLeft.Store(-1) // the pool grows while the PLC refuses
		}
		return ReturnCodeNoErrors, buildSumRWResponse(codes, data)
	})
	srv.onWriteReadCode(GroupSymbolInfoByNameEx, func(req []byte) (ReturnCode, []byte) {
		f.infoSingles.Add(1)
		f.mu.Lock()
		defer f.mu.Unlock()
		h, ok := f.lookup(req)
		switch {
		case f.refuse.Load():
			return ReturnCodeNoErrors, nil // parses as an error on the client
		case !ok:
			return ReturnCodeDeviceSymbolNoFound, nil
		default:
			return ReturnCodeNoErrors, f.infoPayload(string(req[:len(req)-1]), h)
		}
	})
	srv.onWriteRead(GroupSymbolHandleByName, func(req []byte) []byte {
		f.singles.Add(1)
		f.mu.Lock()
		h, _ := f.lookup(req)
		f.mu.Unlock()
		// The stub cannot fail a WriteRead per handler; an unknown name gets
		// handle 0, which no test here asks for over this path.
		return buildHandlePayload(h)
	})
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, data []byte) ReturnCode {
		f.mu.Lock()
		f.released = append(f.released, binary.LittleEndian.Uint32(data))
		f.mu.Unlock()
		return ReturnCodeNoErrors
	})
	return f
}

// infoPayload is the 0xF009 answer for a known name: a DINT whose offset is
// derived from its handle, so every name has its own address. Caller holds f.mu.
func (f *fakeHandlePLC) infoPayload(name string, h uint32) []byte {
	b := buildSymbolInfoPayload(name, "DINT", "", 0x4040, h*4, 4, ADSTInt32, 0)
	if f.garbageTerm {
		b[30+len(name)] = 'A' // where the NUL after the name belongs
	}
	return b
}

func (f *fakeHandlePLC) offsetFor(name string) uint32 { return f.handleFor(name) * 4 }

// buildSumRWResponse lays out N x {error, length} then each item's data.
func buildSumRWResponse(codes []ReturnCode, data [][]byte) []byte {
	var hdr, body bytes.Buffer
	for i, rc := range codes {
		_ = binary.Write(&hdr, binary.LittleEndian, uint32(rc))
		_ = binary.Write(&hdr, binary.LittleEndian, uint32(len(data[i])))
		body.Write(data[i])
	}
	return append(hdr.Bytes(), body.Bytes()...)
}

// lookup expects name+NUL, as GetHandleByName sends it. Caller holds f.mu.
func (f *fakeHandlePLC) lookup(payload []byte) (uint32, bool) {
	if len(payload) == 0 || payload[len(payload)-1] != 0 {
		f.t.Errorf("handle request payload %q is not NUL-terminated", payload)
		return 0, false
	}
	h, ok := f.handles[strings.ToLower(string(payload[:len(payload)-1]))]
	return h, ok
}

func (f *fakeHandlePLC) handleFor(name string) uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.handles[strings.ToLower(name)]
}

func (f *fakeHandlePLC) releasedHandles() []uint32 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint32(nil), f.released...)
}

// seedLoadedSymbol caches a symbol the way LoadSymbols leaves it: full metadata,
// no handle yet.
func seedLoadedSymbol(sess *Session, name string) *symbol {
	sym := &symbol{FullName: name, Name: name, DataType: "BOOL", Length: 1}
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(name)] = sym
	sess.cache.lock.Unlock()
	return sym
}

func cachedHandle(sess *Session, name string) uint32 {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if sym, ok := sess.cache.symbols[symbolKey(name)]; ok {
		return sym.Handle
	}
	return 0
}

func testNames(prefix string, n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("%s[%d]", prefix, i)
	}
	return names
}

func TestEncodeHandleBatch(t *testing.T) {
	names := []string{"MAIN.a", "GVL.bb"}
	writeData, readLen := encodeSumRW(handleRequests(names))

	var want bytes.Buffer
	for _, n := range names {
		for _, v := range []uint32{uint32(GroupSymbolHandleByName), 0, 4, uint32(len(n) + 1)} {
			_ = binary.Write(&want, binary.LittleEndian, v)
		}
	}
	want.WriteString("MAIN.a\x00GVL.bb\x00")

	if !bytes.Equal(writeData, want.Bytes()) {
		t.Errorf("handle batch for %q: write data:\n got %x\nwant %x", names, writeData, want.Bytes())
	}
	if wantLen := uint32(2*8 + 2*4); readLen != wantLen {
		t.Errorf("handle batch for %q: readLen = %d, want %d (N headers + N handles)", names, readLen, wantLen)
	}
}

func TestParseHandleBatchResponse(t *testing.T) {
	le := func(vs ...uint32) []byte {
		out := make([]byte, 4*len(vs))
		for i, v := range vs {
			binary.LittleEndian.PutUint32(out[i*4:], v)
		}
		return out
	}
	const invalid = ReturnCodeDeviceInvalidSize
	tests := []struct {
		name    string
		resp    []byte
		n       int
		want    []handleResult
		wantErr bool
	}{
		{
			name: "all succeed",
			resp: le(0, 4, 0, 4, 0xAA, 0xBB),
			n:    2,
			want: []handleResult{{Handle: 0xAA}, {Handle: 0xBB}},
		},
		{
			name: "failed item without data keeps the next one aligned",
			resp: le(0, 4, 0x710, 0, 0, 4, 0xAA, 0xCC),
			n:    3,
			want: []handleResult{{Handle: 0xAA}, {Error: ReturnCodeDeviceSymbolNoFound}, {Handle: 0xCC}},
		},
		{
			name: "failed item that still declares data is skipped over",
			resp: le(0x710, 4, 0, 4, 0xDEAD, 0xBB),
			n:    2,
			want: []handleResult{{Error: ReturnCodeDeviceSymbolNoFound}, {Handle: 0xBB}},
		},
		{
			name: "success with a wrong length is not a handle",
			resp: le(0, 2, 0, 4, 0xAA, 0xBB),
			n:    2,
			want: []handleResult{{Error: invalid}, {Error: invalid}},
		},
		{
			name: "truncated data section fails every item from the cut",
			resp: le(0, 4, 0, 4, 0xAA),
			n:    2,
			want: []handleResult{{Handle: 0xAA}, {Error: invalid}},
		},
		{
			name:    "header section shorter than N items",
			resp:    le(0, 4),
			n:       2,
			wantErr: true,
		},
		{
			name: "zero items",
			resp: nil,
			n:    0,
			want: []handleResult{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := parseHandleBatchResponse(tt.resp, tt.n)
			if tt.wantErr {
				if err == nil {
					t.Fatalf("parseHandleBatchResponse(%x, %d) = %+v, want an error", tt.resp, tt.n, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("parseHandleBatchResponse(%x, %d): %v", tt.resp, tt.n, err)
			}
			if fmt.Sprint(got) != fmt.Sprint(tt.want) {
				t.Errorf("parseHandleBatchResponse(%x, %d)\n got %+v\nwant %+v", tt.resp, tt.n, got, tt.want)
			}
		})
	}
}

func TestGetHandlesByName_OneRoundTripPerChunk(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.arr", maxHandleBatch+1)
	plc := newFakeHandlePLC(t, srv, names...)
	_, client := newWiredTestSession(t, srv)

	got, err := client.getHandlesByName(context.Background(), names)
	if err != nil {
		t.Fatalf("getHandlesByName(%d names): %v", len(names), err)
	}
	if len(got) != len(names) {
		t.Fatalf("got %d results for %d names", len(got), len(names))
	}
	for i, r := range got {
		if r.Error != ReturnCodeNoErrors || r.Handle != plc.handleFor(names[i]) {
			t.Errorf("result %d (%s) = %+v, want handle 0x%X", i, names[i], r, plc.handleFor(names[i]))
		}
	}
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 2 || s != 0 {
		t.Errorf("%d names took %d 0xF082 and %d 0xF003 round-trips, want 2 and 0 (chunk %d)", len(names), b, s, maxHandleBatch)
	}
	plc.mu.Lock()
	sizes := append([]int(nil), plc.batchSize...)
	plc.mu.Unlock()
	if fmt.Sprint(sizes) != fmt.Sprint([]int{maxHandleBatch, 1}) {
		t.Errorf("chunk sizes = %v, want [%d 1]", sizes, maxHandleBatch)
	}
}

func TestGetHandlesByName_PerItemErrorKeepsTheRest(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeHandlePLC(t, srv, "MAIN.a", "MAIN.c")
	_, client := newWiredTestSession(t, srv)

	got, err := client.getHandlesByName(context.Background(), []string{"MAIN.a", "MAIN.missing", "MAIN.c"})
	if err != nil {
		t.Fatalf("getHandlesByName: %v", err)
	}
	want := []handleResult{
		{Handle: plc.handleFor("MAIN.a")},
		{Error: ReturnCodeDeviceSymbolNoFound},
		{Handle: plc.handleFor("MAIN.c")},
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("got %+v, want %+v", got, want)
	}
}

// A PLC without 0xF082 must cost what the per-symbol path always cost, and be
// probed once per connection, not once per call.
func TestGetHandlesByName_FallsBackWhenUnsupported(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.b", "MAIN.c"}
	plc := newFakeHandlePLC(t, srv, names...)
	srv.onSumReadWrite(func(uint32, []byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceServiceNotSupported, nil
	})
	_, client := newWiredTestSession(t, srv)

	for call := 1; call <= 2; call++ {
		got, err := client.getHandlesByName(context.Background(), names)
		if err != nil {
			t.Fatalf("call %d: getHandlesByName: %v", call, err)
		}
		for i, r := range got {
			if r.Error != ReturnCodeNoErrors || r.Handle != plc.handleFor(names[i]) {
				t.Errorf("call %d result %d = %+v, want handle 0x%X", call, i, r, plc.handleFor(names[i]))
			}
		}
	}
	if s := plc.singles.Load(); s != 6 {
		t.Errorf("fallback made %d 0xF003 round-trips over 2 calls of 3 names, want 6", s)
	}
	if n := countWriteReads(srv, GroupSumupReadWrite); n != 1 {
		t.Errorf("0xF082 was tried %d times, want 1: the unsupported verdict must stick", n)
	}
}

func countWriteReads(srv *scriptableServer, group Group) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if CommandID(binary.LittleEndian.Uint16(body[16:18])) != CommandIDReadWrite || len(body) < 36 {
			continue
		}
		if binary.LittleEndian.Uint32(body[32:36]) == uint32(group) {
			n++
		}
	}
	return n
}

func TestReadMultipleSymbols_AcquiresHandlesInOneRoundTrip(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.flags", 50)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	for _, n := range names {
		seedLoadedSymbol(sess, n)
	}

	var mu sync.Mutex
	var readOffsets []uint32
	srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
		mu.Lock()
		defer mu.Unlock()
		n := len(req) / 12
		codes := make([]ReturnCode, n)
		lengths := make([]uint32, n)
		data := make([]byte, n)
		for i := 0; i < n; i++ {
			readOffsets = append(readOffsets, binary.LittleEndian.Uint32(req[i*12+4:]))
			lengths[i] = 1
			data[i] = 1
		}
		return craftSumReadResponse(codes, lengths, data)
	})

	values, err := sess.ReadMultipleSymbols(context.Background(), names)
	if err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if len(values) != len(names) {
		t.Errorf("got %d values, want %d", len(values), len(names))
	}
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 1 || s != 0 {
		t.Errorf("cold read of %d loaded symbols took %d 0xF082 and %d 0xF003 round-trips, want 1 and 0", len(names), b, s)
	}
	mu.Lock()
	readOffsets = append([]uint32(nil), readOffsets...)
	mu.Unlock()
	for i, n := range names {
		if i < len(readOffsets) && readOffsets[i] != plc.handleFor(n) {
			t.Errorf("sum read item %d (%s) addressed handle 0x%X, want 0x%X", i, n, readOffsets[i], plc.handleFor(n))
		}
		if h := cachedHandle(sess, n); h != plc.handleFor(n) {
			t.Errorf("cached handle for %s = 0x%X, want 0x%X", n, h, plc.handleFor(n))
		}
	}

	// Warm: handles are cached, so no handle traffic at all.
	if _, err := sess.ReadMultipleSymbols(context.Background(), names); err != nil {
		t.Fatalf("warm ReadMultipleSymbols: %v", err)
	}
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 1 || s != 0 {
		t.Errorf("warm read added handle traffic: %d 0xF082, %d 0xF003 in total, want 1 and 0", b, s)
	}
}

func TestWriteMultipleSymbols_AcquiresHandlesInOneRoundTrip(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.outs", 20)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	values := make(map[string]string, len(names))
	for _, n := range names {
		seedLoadedSymbol(sess, n)
		values[n] = "true"
	}
	srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
		return make([]byte, 4*(len(req)/13)) // BOOL items: 12B header + 1B data each
	})

	if _, err := sess.WriteMultipleSymbols(context.Background(), values); err != nil {
		t.Fatalf("WriteMultipleSymbols: %v", err)
	}
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 1 || s != 0 {
		t.Errorf("cold write of %d loaded symbols took %d 0xF082 and %d 0xF003 round-trips, want 1 and 0", len(names), b, s)
	}
}

func TestAddSymbolNotifications_AcquiresHandlesInOneRoundTrip(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.sensors", 30)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		seedLoadedSymbol(sess, n)
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange}
	}

	var mu sync.Mutex
	var addOffsets []uint32
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		mu.Lock()
		defer mu.Unlock()
		n := len(req) / 40
		resp := make([]byte, 8*n)
		for i := 0; i < n; i++ {
			addOffsets = append(addOffsets, binary.LittleEndian.Uint32(req[i*40+4:]))
			binary.LittleEndian.PutUint32(resp[i*8+4:], 0x9000+uint32(i))
		}
		return resp
	})

	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, len(names)))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Errorf("result %d (%s): Skipped=%v Error=%v, want subscribed", i, names[i], r.Skipped, r.Error)
		}
	}
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 1 || s != 0 {
		t.Errorf("subscribe of %d loaded symbols took %d 0xF082 and %d 0xF003 round-trips, want 1 and 0", len(names), b, s)
	}
	mu.Lock()
	defer mu.Unlock()
	for i, n := range names {
		if i < len(addOffsets) && addOffsets[i] != plc.handleFor(n) {
			t.Errorf("notification %d (%s) registered on handle 0x%X, want 0x%X", i, n, addOffsets[i], plc.handleFor(n))
		}
	}
}

// A name the batch could not resolve takes the per-symbol path, so the caller
// sees the same failure it always did, and the rest still succeed.
func TestReadMultipleSymbols_BatchItemFailureFallsBackPerSymbol(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeHandlePLC(t, srv, "MAIN.a", "MAIN.c")
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	for _, n := range []string{"MAIN.a", "MAIN.gone", "MAIN.c"} {
		seedLoadedSymbol(sess, n)
	}
	srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
		n := len(req) / 12
		lengths := make([]uint32, n)
		for i := range lengths {
			lengths[i] = 1
		}
		return craftSumReadResponse(make([]ReturnCode, n), lengths, make([]byte, n))
	})

	_, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.a", "MAIN.gone", "MAIN.c"})
	_ = err // the stub hands MAIN.gone handle 0 over 0xF003; the read outcome is not under test
	if b, s := plc.batches.Load(), plc.singles.Load(); b != 1 || s != 1 {
		t.Errorf("got %d 0xF082 and %d 0xF003 round-trips, want 1 batch plus 1 single retry for the failed name", b, s)
	}
	for _, n := range []string{"MAIN.a", "MAIN.c"} {
		if h := cachedHandle(sess, n); h != plc.handleFor(n) {
			t.Errorf("cached handle for %s = 0x%X, want 0x%X from the batch", n, h, plc.handleFor(n))
		}
	}
}

// A freshly started PLC hands out handles from a small pool and refuses a burst
// past it while the pool grows: 0x716 on most PLCs, 0x710 "symbol not found" on
// a CX7000, for every name from that point on. The refused names are asked
// for again in a batch after a short wait, not one by one.
func TestReadMultipleSymbols_RetriesAHandlePoolRefusal(t *testing.T) {
	for _, code := range []ReturnCode{ReturnCodeDeviceNoMoreHandles, ReturnCodeDeviceSymbolNoFound} {
		t.Run(code.Error(), func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			names := testNames("MAIN.v", 10)
			plc := newFakeHandlePLC(t, srv, names...)
			plc.poolLeft.Store(4)
			plc.poolCode = code
			sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
			for _, n := range names {
				seedLoadedSymbol(sess, n)
			}
			srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
				n := len(req) / 12
				lengths := make([]uint32, n)
				for i := range lengths {
					lengths[i] = 1
				}
				return craftSumReadResponse(make([]ReturnCode, n), lengths, make([]byte, n))
			})

			_, _ = sess.ReadMultipleSymbols(context.Background(), names)
			if b, s := plc.batches.Load(), plc.singles.Load(); b != 2 || s != 0 {
				t.Errorf("%d 0xF082 and %d 0xF003 round-trips, want 2 batches (the retry) and no single lookups", b, s)
			}
			for _, n := range names {
				if h := cachedHandle(sess, n); h != plc.handleFor(n) {
					t.Errorf("cached handle for %s = 0x%X, want 0x%X", n, h, plc.handleFor(n))
				}
			}
		})
	}
}

// Handles acquired for a cache that was swapped mid-flight belong to nobody:
// they must go back to the PLC, not onto the stranded symbols.
func TestPrefetchHandles_CacheSwapReleasesTheBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.swap", 5)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv)
	stranded := make([]*symbol, 0, len(names))
	for _, n := range names {
		stranded = append(stranded, seedLoadedSymbol(sess, n))
	}

	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		// What LoadSymbols does to a running session: a fresh map, a new epoch.
		sess.cache.lock.Lock()
		sess.cache.symbols = map[string]*symbol{}
		sess.cache.lock.Unlock()
		sess.bumpEpoch()
		items := decodeHandleBatchRequest(t, count, req)
		codes := make([]ReturnCode, len(items))
		handles := make([]uint32, len(items))
		for i, it := range items {
			handles[i] = plc.handleFor(string(it.payload[:len(it.payload)-1]))
		}
		return ReturnCodeNoErrors, buildHandleBatchResponse(codes, handles)
	})

	sess.prefetchHandles(context.Background(), names)

	for i, sym := range stranded {
		if sym.Handle != 0 {
			t.Errorf("stranded symbol %s got handle 0x%X, want 0", names[i], sym.Handle)
		}
	}
	released := plc.releasedHandles()
	if len(released) != len(names) {
		t.Errorf("released %d handles (%x), want all %d from the orphaned batch", len(released), released, len(names))
	}
}

// Only loaded symbols without a handle are batched: cached handles cost
// nothing, and unknown names keep the on-demand path that also fetches metadata.
func TestPrefetchHandles_SendsOnlyLoadedSymbolsWithoutHandle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeHandlePLC(t, srv, "MAIN.cold1", "MAIN.cold2", "MAIN.warm", "MAIN.unknown")
	sess, _ := newWiredTestSession(t, srv)
	seedLoadedSymbol(sess, "MAIN.cold1")
	seedLoadedSymbol(sess, "MAIN.cold2")
	seedLoadedSymbol(sess, "MAIN.warm").Handle = 0x77

	var requests []string
	plc.onBatch = func(items []handleBatchItem) {
		parts := make([]string, 0, len(items))
		for _, it := range items {
			parts = append(parts, fmt.Sprintf("%X:%s", it.group, it.payload[:len(it.payload)-1]))
		}
		requests = append(requests, strings.Join(parts, ","))
	}

	sess.prefetchHandles(context.Background(), []string{"MAIN.cold1", "MAIN.warm", "MAIN.unknown", "MAIN.cold2", "main.COLD1"})

	plc.mu.Lock()
	defer plc.mu.Unlock()
	want := []string{
		"F003:MAIN.cold1,F003:MAIN.cold2",     // loaded, no handle: handle only
		"F009:MAIN.unknown,F003:MAIN.unknown", // not cached: info and handle
	}
	if fmt.Sprint(requests) != fmt.Sprint(want) {
		t.Errorf("requests %q, want %q (cached handle never sent, duplicates once)", requests, want)
	}
	if h := cachedHandle(sess, "MAIN.warm"); h != 0x77 {
		t.Errorf("warm handle changed to 0x%X, want 0x77", h)
	}
}

// One name gains nothing from a batch; it stays on the per-symbol path.
func TestPrefetchHandles_SingleNameSkipsTheBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeHandlePLC(t, srv, "MAIN.only")
	sess, _ := newWiredTestSession(t, srv)
	seedLoadedSymbol(sess, "MAIN.only")

	sess.prefetchHandles(context.Background(), []string{"MAIN.only"})

	if b := plc.batches.Load(); b != 0 {
		t.Errorf("one name sent %d 0xF082 batches, want 0", b)
	}
}

// A request refused with 0x705 is served one by one for this call only, and
// the next call batches again: the code says nothing about the command.
func TestGetHandlesByName_InvalidSizeFallsBackForThisCallOnly(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.b"}
	plc := newFakeHandlePLC(t, srv, names...)
	srv.onSumReadWrite(func(uint32, []byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceInvalidSize, nil
	})
	_, client := newWiredTestSession(t, srv)

	for call := 1; call <= 2; call++ {
		got, err := client.getHandlesByName(context.Background(), names)
		if err != nil {
			t.Fatalf("call %d: getHandlesByName: %v", call, err)
		}
		for i, r := range got {
			if r.Error != ReturnCodeNoErrors || r.Handle != plc.handleFor(names[i]) {
				t.Errorf("call %d result %d = %+v, want handle 0x%X", call, i, r, plc.handleFor(names[i]))
			}
		}
	}
	if n := countWriteReads(srv, GroupSumupReadWrite); n != 2 {
		t.Errorf("0xF082 was tried %d times over two calls refused with 0x705, want 2", n)
	}
}

// Only a code saying the command does not exist turns batching off for the
// connection.
func TestGetHandlesByName_UnsupportedCommandStopsTheBatch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.b"}
	plc := newFakeHandlePLC(t, srv, names...)
	srv.onSumReadWrite(func(uint32, []byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceServiceNotSupported, nil
	})
	_, client := newWiredTestSession(t, srv)

	for call := 1; call <= 2; call++ {
		got, err := client.getHandlesByName(context.Background(), names)
		if err != nil {
			t.Fatalf("call %d: getHandlesByName: %v", call, err)
		}
		for i, r := range got {
			if r.Error != ReturnCodeNoErrors || r.Handle != plc.handleFor(names[i]) {
				t.Errorf("call %d result %d = %+v, want handle 0x%X", call, i, r, plc.handleFor(names[i]))
			}
		}
	}
	if n := countWriteReads(srv, GroupSumupReadWrite); n != 1 {
		t.Errorf("0xF082 was tried %d times after a 0x701, want 1", n)
	}
}

// A busy PLC refuses this request only: it is served one by one and the next
// request batches again, rather than costing one round-trip per name for good.
func TestGetHandlesByName_TransientDeviceErrorFallsBackOnce(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.b"}
	plc := newFakeHandlePLC(t, srv, names...)
	srv.onSumReadWrite(func(uint32, []byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceBusy, nil
	})
	_, client := newWiredTestSession(t, srv)

	for call := 1; call <= 2; call++ {
		got, err := client.getHandlesByName(context.Background(), names)
		if err != nil {
			t.Fatalf("call %d: getHandlesByName: %v", call, err)
		}
		for i, r := range got {
			if r.Error != ReturnCodeNoErrors || r.Handle != plc.handleFor(names[i]) {
				t.Errorf("call %d result %d = %+v, want handle 0x%X", call, i, r, plc.handleFor(names[i]))
			}
		}
	}
	if n := countWriteReads(srv, GroupSumupReadWrite); n != 2 {
		t.Errorf("0xF082 was tried %d times over two calls refused with 0x708, want 2", n)
	}
}

// Long names split a batch by bytes before the name count is reached.
func TestGetHandlesByName_ChunksByRequestBytes(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	long := strings.Repeat("x", 240)
	names := testNames("GVL."+long, 200) // ~265 B each: 53 KB over 200 names
	plc := newFakeHandlePLC(t, srv, names...)
	_, client := newWiredTestSession(t, srv)

	got, err := client.getHandlesByName(context.Background(), names)
	if err != nil {
		t.Fatalf("getHandlesByName: %v", err)
	}
	for i, r := range got {
		if r.Handle != plc.handleFor(names[i]) {
			t.Fatalf("result %d = %+v, want handle 0x%X: chunks lost their order", i, r, plc.handleFor(names[i]))
		}
	}
	plc.mu.Lock()
	sizes := append([]int(nil), plc.batchSize...)
	plc.mu.Unlock()
	if len(sizes) < 2 {
		t.Fatalf("200 names of ~265 B went in %d request(s), want a split at %d B", len(sizes), maxHandleBatchBytes)
	}
	start := 0
	for _, n := range sizes {
		w, _ := encodeSumRW(handleRequests(names[start : start+n]))
		if len(w) > maxHandleBatchBytes {
			t.Errorf("chunk of %d names is %d B, over the %d B cap", n, len(w), maxHandleBatchBytes)
		}
		start += n
	}
}

// A name longer than the byte cap still goes out, alone, rather than looping.
func TestGetHandlesByName_OversizedNameGoesAlone(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	huge := "GVL." + strings.Repeat("y", maxHandleBatchBytes)
	plc := newFakeHandlePLC(t, srv, huge, "MAIN.small")
	_, client := newWiredTestSession(t, srv)

	got, err := client.getHandlesByName(context.Background(), []string{huge, "MAIN.small"})
	if err != nil {
		t.Fatalf("getHandlesByName: %v", err)
	}
	if len(got) != 2 || got[0].Handle != plc.handleFor(huge) || got[1].Handle != plc.handleFor("MAIN.small") {
		t.Errorf("got %+v, want both handles", got)
	}
}

func TestWithoutBatchHandleAcquisition_UsesPerSymbolLookups(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.flags", 10)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv, withoutBatchHandleAcquisition())
	for _, n := range names {
		seedLoadedSymbol(sess, n)
	}

	sess.prefetchHandles(context.Background(), names)

	if b := plc.batches.Load(); b != 0 {
		t.Errorf("opted out, yet %d 0xF082 batches were sent", b)
	}
}

// sumReadEcho answers SumReadEx2 with a 4-byte value per item derived from its
// offset (offset+1), so a read through the right handle/address is checkable.
func sumReadEcho(t *testing.T, srv *scriptableServer, _ *fakeHandlePLC) {
	t.Helper()
	srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
		n := len(req) / 12
		codes := make([]ReturnCode, n)
		lengths := make([]uint32, n)
		var data []byte
		for i := 0; i < n; i++ {
			lengths[i] = binary.LittleEndian.Uint32(req[i*12+8:])
			var word [4]byte
			binary.LittleEndian.PutUint32(word[:], binary.LittleEndian.Uint32(req[i*12+4:])+1)
			v := make([]byte, lengths[i])
			copy(v, word[:])
			data = append(data, v...)
		}
		return craftSumReadResponse(codes, lengths, data)
	})
}

// Without LoadSymbols, unknown names are resolved (info + handle) in one
// request instead of two round-trips each, and land in the cache.
func TestPrefetch_UnknownNamesResolvedInOneRequest(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.flags", 50)
	plc := newFakeHandlePLC(t, srv, names...)
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	values, err := sess.ReadMultipleSymbols(context.Background(), names)
	if err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if len(values) != len(names) {
		t.Errorf("got %d values, want %d", len(values), len(names))
	}
	if b, s, i := plc.batches.Load(), plc.singles.Load(), plc.infoSingles.Load(); b != 1 || s != 0 || i != 0 {
		t.Errorf("cold read of %d unknown names: %d batches, %d single handle and %d single info lookups, want 1, 0, 0", len(names), b, s, i)
	}
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	for _, n := range names {
		sym, ok := sess.cache.symbols[symbolKey(n)]
		switch {
		case !ok:
			t.Errorf("%s not cached", n)
		case sym.Handle != plc.handleFor(n) || sym.Offset != plc.offsetFor(n) || sym.Length != 4 || sym.DataType != "DINT":
			t.Errorf("%s cached as handle 0x%X offset 0x%X len %d type %q, want 0x%X 0x%X 4 DINT",
				n, sym.Handle, sym.Offset, sym.Length, sym.DataType, plc.handleFor(n), plc.offsetFor(n))
		case !sess.cache.onDemandSymbols[symbolKey(n)]:
			t.Errorf("%s not marked on-demand: a reconnect would not re-resolve it", n)
		default: // cached as wanted
		}
	}
}

func TestPrefetch_UnknownNamesChunked(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.many", 150)
	plc := newFakeHandlePLC(t, srv, names...)
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	if _, err := sess.ReadMultipleSymbols(context.Background(), names); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	plc.mu.Lock()
	sizes := append([]int(nil), plc.batchSize...)
	plc.mu.Unlock()
	want := []int{2 * maxResolveBatch, 2 * maxResolveBatch, 2 * (150 - 2*maxResolveBatch)}
	if fmt.Sprint(sizes) != fmt.Sprint(want) {
		t.Errorf("request item counts %v, want %v (info+handle per name, %d names a request)", sizes, want, maxResolveBatch)
	}
}

// An unknown name fails on its own, with the same error as before batching.
func TestPrefetch_UnknownNameFailsAlone(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeHandlePLC(t, srv, "MAIN.a", "MAIN.c")
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	values, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.a", "MAIN.missing", "MAIN.c"})
	batchErr := batchErrorFor(t, err)
	if len(batchErr.Items) != 1 || batchErr.Items[0].Symbol != "MAIN.missing" {
		t.Errorf("failed items %+v, want only MAIN.missing", batchErr.Items)
	}
	if len(values) != 2 {
		t.Errorf("got %d values, want 2", len(values))
	}
	if i := plc.infoSingles.Load(); i != 1 {
		t.Errorf("%d single info lookups, want 1 (the per-name retry for the unknown one)", i)
	}
}

// An info answer that does not fit its reserve is retried alone.
func TestPrefetch_OversizedInfoFallsBackToSingle(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.a", "MAIN.big", "MAIN.c"}
	plc := newFakeHandlePLC(t, srv, names...)
	plc.tooBig["main.big"] = true
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	values, err := sess.ReadMultipleSymbols(context.Background(), names)
	if err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if len(values) != 3 {
		t.Errorf("got %d values, want 3", len(values))
	}
	if i, s := plc.infoSingles.Load(), plc.singles.Load(); i != 1 || s != 1 {
		t.Errorf("%d single info and %d single handle lookups, want 1 and 1 for MAIN.big", i, s)
	}
}

// Loaded symbols need only a handle, unknown ones need info too; neither falls
// back to per-name round-trips.
func TestPrefetch_MixedLoadedAndUnknown(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	loaded, unknown := testNames("GVL.loaded", 10), testNames("GVL.unknown", 10)
	plc := newFakeHandlePLC(t, srv, append(append([]string{}, loaded...), unknown...)...)
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	for _, n := range loaded {
		seedLoadedSymbol(sess, n)
	}

	if _, err := sess.ReadMultipleSymbols(context.Background(), append(append([]string{}, loaded...), unknown...)); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if b, s, i := plc.batches.Load(), plc.singles.Load(), plc.infoSingles.Load(); b > 2 || s != 0 || i != 0 {
		t.Errorf("%d batches, %d single handle, %d single info lookups; want at most 2, 0, 0", b, s, i)
	}
}

// TC2 2.11 puts garbage where the NUL after the name belongs; the cached name
// must still be exactly the symbol's.
func TestPrefetch_GarbageTerminatorKeepsName(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := []string{"MAIN.first", "MAIN.second"}
	plc := newFakeHandlePLC(t, srv, names...)
	plc.garbageTerm = true
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	if _, err := sess.ReadMultipleSymbols(context.Background(), names); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	for _, n := range names {
		if sym, ok := sess.cache.symbols[symbolKey(n)]; !ok || sym.FullName != n || sym.DataType != "DINT" {
			t.Errorf("%s cached as %+v, want FullName %q, DataType DINT", n, sym, n)
		}
	}
}

// Another caller resolved the same name while our batch was in flight: theirs
// stays cached, our handle goes back to the PLC.
func TestPrefetch_UnknownNameRaceReleasesOurs(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.race", 3)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, _ := newWiredTestSession(t, srv)
	theirs := &symbol{FullName: names[1], Name: names[1], DataType: "DINT", Length: 4, Handle: 0x7777}
	plc.onBatch = func([]handleBatchItem) {
		sess.cache.lock.Lock()
		sess.cache.symbols[symbolKey(names[1])] = theirs
		sess.cache.lock.Unlock()
	}

	sess.prefetchHandles(context.Background(), names)

	sess.cache.lock.Lock()
	got := sess.cache.symbols[symbolKey(names[1])]
	sess.cache.lock.Unlock()
	if got != theirs || got.Handle != 0x7777 {
		t.Errorf("concurrently cached symbol replaced or changed: %+v", got)
	}
	if fmt.Sprint(plc.releasedHandles()) != fmt.Sprint([]uint32{plc.handleFor(names[1])}) {
		t.Errorf("released %x, want only our duplicate 0x%X", plc.releasedHandles(), plc.handleFor(names[1]))
	}
}

func TestAddSymbolNotifications_UnknownNamesBatched(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.subs", 30)
	plc := newFakeHandlePLC(t, srv, names...)
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	// The task table is known, so only symbol lookups are counted.
	seedTasks(sess, c, map[int]plcTask{1: {exists: true, cycle: 10 * time.Millisecond}})
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 40
		resp := make([]byte, 8*n)
		for i := 0; i < n; i++ {
			binary.LittleEndian.PutUint32(resp[i*8+4:], 0x9000+uint32(i))
		}
		return resp
	})
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange}
	}

	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, len(names)))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Errorf("%s: Skipped=%v Error=%v", names[i], r.Skipped, r.Error)
		}
	}
	if b, s, i := plc.batches.Load(), plc.singles.Load(), plc.infoSingles.Load(); b != 1 || s != 0 || i != 0 {
		t.Errorf("subscribing %d unknown names: %d batches, %d single handle, %d single info; want 1, 0, 0", len(names), b, s, i)
	}
}

// A PLC without 0xF082 resolves unknown names one by one, as before.
func TestPrefetch_UnknownNamesWithoutSumReadWrite(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.old", 5)
	plc := newFakeHandlePLC(t, srv, names...)
	srv.onSumReadWrite(func(uint32, []byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceServiceNotSupported, nil
	})
	sumReadEcho(t, srv, plc)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	if _, err := sess.ReadMultipleSymbols(context.Background(), names); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if i, s := plc.infoSingles.Load(), plc.singles.Load(); i != 5 || s != 5 {
		t.Errorf("%d single info and %d single handle lookups, want 5 and 5", i, s)
	}
	if n := countWriteReads(srv, GroupSumupReadWrite); n != 1 {
		t.Errorf("0xF082 tried %d times, want once", n)
	}
}

// A batch item that fails for the caller's reasons (missing name, value that
// cannot be decoded or encoded) is returned per item and logged at Debug only.
func TestBatch_ItemFailuresReturnedNotLoggedAsError(t *testing.T) {
	cases := map[string]struct {
		logged string
		run    func(t *testing.T, sess *Session)
	}{
		"read missing": {"getting symbol for batch read", func(t *testing.T, sess *Session) {
			_, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.a", "MAIN.missing"})
			itemFor(t, batchErrorFor(t, err), "MAIN.missing")
		}},
		"read undecodable": {"parsing symbol in batch read", func(t *testing.T, sess *Session) {
			p := seedLoadedSymbol(sess, "MAIN.p")
			p.DataType, p.Length = "POINTER TO BYTE", 8
			_, err := sess.ReadMultipleSymbols(context.Background(), []string{"MAIN.a", "MAIN.p"})
			itemFor(t, batchErrorFor(t, err), "MAIN.p")
		}},
		"write missing": {"getting symbol for batch write", func(t *testing.T, sess *Session) {
			_, err := sess.WriteMultipleSymbols(context.Background(), map[string]string{"MAIN.a": "true", "MAIN.missing": "true"})
			itemFor(t, batchErrorFor(t, err), "MAIN.missing")
		}},
		"write unencodable": {"serializing symbol for batch write", func(t *testing.T, sess *Session) {
			_, err := sess.WriteMultipleSymbols(context.Background(), map[string]string{"MAIN.a": "true", "MAIN.p": "not-a-bool"})
			itemFor(t, batchErrorFor(t, err), "MAIN.p")
		}},
		"subscribe missing": {"getting symbol for batch notification", func(t *testing.T, sess *Session) {
			cfgs := []NotificationConfig{
				{SymbolName: "MAIN.a", TransmissionMode: TransModeServerOnChange},
				{SymbolName: "MAIN.missing", TransmissionMode: TransModeServerOnChange},
			}
			results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, 2))
			if err != nil {
				t.Fatalf("AddSymbolNotifications: %v", err)
			}
			if results[1].Skipped == nil {
				t.Errorf("MAIN.missing: Skipped is nil, want the resolve failure")
			}
		}},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			plc := newFakeHandlePLC(t, srv, "MAIN.a", "MAIN.p")
			sumReadEcho(t, srv, plc)
			srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
				return make([]byte, 4*(len(req)/13))
			})
			srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
				resp := make([]byte, 8*(len(req)/40))
				binary.LittleEndian.PutUint32(resp[4:], 0x9000)
				return resp
			})
			logs := &testLogHandler{}
			sess, _ := newWiredTestSession(t, srv, WithLogger(slog.New(logs)), WithoutNotificationHeartbeat(), WithSymbolVersionStrategy(SymbolVersionIgnore))
			seedLoadedSymbol(sess, "MAIN.a")
			seedLoadedSymbol(sess, "MAIN.p")

			tc.run(t, sess)
			for _, r := range logs.recordsByLevel(slog.LevelError) {
				if strings.Contains(r.Message, "batch") {
					t.Errorf("item failure logged at Error: %q", r.Message)
				}
			}
			if !slices.ContainsFunc(logs.recordsByLevel(slog.LevelDebug), func(r logRecord) bool {
				return strings.Contains(r.Message, tc.logged)
			}) {
				t.Errorf("no Debug record %q for the failed item", tc.logged)
			}
		})
	}
}

// A lookup that times out says nothing about the symbol: the subscribe asks once
// more instead of skipping it, which would lose the tag for good.
func TestAddSymbolNotifications_RetriesALookupThatTimedOut(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("GVL.slow", 3)
	newFakeHandlePLC(t, srv, names...)
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), withoutBatchHandleAcquisition())
	c.requestTimeout = 300 * time.Millisecond
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 40
		resp := make([]byte, 8*n)
		for i := 0; i < n; i++ {
			binary.LittleEndian.PutUint32(resp[i*8+4:], 0x9000+uint32(i))
		}
		return resp
	})
	// Only the first info lookup is held past the timeout.
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), 400*time.Millisecond)
	go func() {
		for countWriteReads(srv, GroupSymbolInfoByNameEx) == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), 0)
	}()
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange}
	}

	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, make(chan *Update, len(names)))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Errorf("%s: Skipped=%v Error=%v", names[i], r.Skipped, r.Error)
		}
	}
}

// A symbol the PLC says does not exist is skipped at once: asking again cannot help.
func TestAddSymbolNotifications_DoesNotRetryAMissingSymbol(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), withoutBatchHandleAcquisition())
	srv.onWriteReadCode(GroupSymbolInfoByNameEx, func([]byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceSymbolNoFound, nil
	})

	results, err := sess.AddSymbolNotifications(context.Background(),
		[]NotificationConfig{{SymbolName: "GVL.nope", TransmissionMode: TransModeServerOnChange}}, make(chan *Update, 1))
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	if results[0].Skipped == nil {
		t.Fatal("a missing symbol was not skipped")
	}
	if n := countWriteReads(srv, GroupSymbolInfoByNameEx); n != 1 {
		t.Errorf("looked up a missing symbol %d times, want 1", n)
	}
}

// After a pool refusal only the refused names are asked again: a name that
// resolved keeps its handle, and asking again would take a second reference
// on the PLC that nothing releases.
func TestRetryHandlePoolRefusal_AsksOnlyForRefusedNames(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	names := testNames("MAIN.v", 4)
	plc := newFakeHandlePLC(t, srv, names...)
	var asked [][]string
	plc.onBatch = func(items []handleBatchItem) {
		got := make([]string, 0, len(items))
		for _, it := range items {
			got = append(got, strings.TrimRight(string(it.payload), "\x00"))
		}
		asked = append(asked, got)
	}
	sess, c := newWiredTestSession(t, srv)
	first := []handleResult{
		{Handle: plc.handleFor(names[0])},
		{Error: ReturnCodeDeviceNoMoreHandles},
		{Handle: plc.handleFor(names[2])},
		{Error: ReturnCodeDeviceNoMoreHandles},
	}
	got := sess.retryHandlePoolRefusal(context.Background(), c, names, first)

	if len(asked) != 1 || !slices.Equal(asked[0], []string{names[1], names[3]}) {
		t.Errorf("retry asked for %v, want only the refused %v", asked, []string{names[1], names[3]})
	}
	for i, n := range names {
		if got[i].Error != ReturnCodeNoErrors || got[i].Handle != plc.handleFor(n) {
			t.Errorf("result %d (%s) = %+v, want handle 0x%X", i, n, got[i], plc.handleFor(n))
		}
	}
}

// parseHandleBatchResponse decodes a handle batch answer as getHandleChunk does.
func parseHandleBatchResponse(resp []byte, n int) ([]handleResult, error) {
	items, err := parseSumRWResponse(resp, n)
	if err != nil {
		return nil, err
	}
	return handleResults(items), nil
}
