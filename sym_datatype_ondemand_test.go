package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// dtEntry builds one datatype entry as 0xF00E and 0xF011 return it: header,
// NUL-terminated name, type and comment, then array bounds or member entries.
func dtEntry(name string, typ string, size uint32, offs uint32, adst ADSDataType, arr []datatypeArrayInfo, subs ...[]byte) []byte {
	var tail bytes.Buffer
	tail.WriteString(name)
	tail.WriteByte(0)
	tail.WriteString(typ)
	tail.WriteByte(0)
	tail.WriteByte(0) // empty comment
	for _, a := range arr {
		_ = binary.Write(&tail, binary.LittleEndian, a)
	}
	for _, s := range subs {
		tail.Write(s)
	}
	hdr := datatypeEntry{
		Size: size, Offs: offs, DataType: uint32(adst),
		NameLength: uint16(len(name)), TypeLength: uint16(len(typ)),
		ArrayDim: uint16(len(arr)), SubItems: uint16(len(subs)),
	}
	hdr.EntryLength = uint32(binary.Size(hdr) + tail.Len())
	var out bytes.Buffer
	_ = binary.Write(&out, binary.LittleEndian, hdr)
	out.Write(tail.Bytes())
	return out.Bytes()
}

type fakeTypeSym struct {
	typ          string
	size, offset uint32
	adst         ADSDataType
	handle       uint32
}

// fakeTypePLC answers by-name lookups only (0xF009, 0xF003, 0xF011, single and
// in 0xF082) plus SumRead by handle; it never serves the bulk upload.
type fakeTypePLC struct {
	t       *testing.T
	mu      sync.Mutex
	syms    map[string]*fakeTypeSym // lower-cased name
	types   map[string][]byte       // type name -> entry
	memory  []byte
	fetched map[string]int // type name -> times served
	busy    map[string]int // type name -> answers left that report the device busy

	typeBatches atomic.Int32 // 0xF082 requests carrying 0xF011 items
	typeSingles atomic.Int32
}

func newFakeTypePLC(t *testing.T, srv *scriptableServer) *fakeTypePLC {
	t.Helper()
	f := &fakeTypePLC{t: t, syms: map[string]*fakeTypeSym{}, types: map[string][]byte{}, memory: make([]byte, 0x400), fetched: map[string]int{}, busy: map[string]int{}}
	str := func(p []byte) string { return string(p[:len(p)-1]) }
	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		items := decodeHandleBatchRequest(t, count, req)
		codes := make([]ReturnCode, len(items))
		data := make([][]byte, len(items))
		f.mu.Lock()
		defer f.mu.Unlock()
		hasType := false
		for i, it := range items {
			name := str(it.payload)
			switch it.group {
			case 0xF011:
				hasType = true
				codes[i], data[i] = f.typeAnswer(name)
			case uint32(GroupSymbolInfoByNameEx):
				codes[i], data[i] = f.infoAnswer(name)
			case uint32(GroupSymbolHandleByName):
				codes[i] = ReturnCodeDeviceSymbolNoFound
				if s, ok := f.syms[strings.ToLower(name)]; ok {
					codes[i], data[i] = ReturnCodeNoErrors, buildHandlePayload(s.handle)
				}
			default:
				codes[i] = ReturnCodeDeviceServiceNotSupported
			}
		}
		if hasType {
			f.typeBatches.Add(1)
		}
		return ReturnCodeNoErrors, buildSumRWResponse(codes, data)
	})
	srv.onWriteRead(0xF011, func(req []byte) []byte {
		f.typeSingles.Add(1)
		f.mu.Lock()
		defer f.mu.Unlock()
		_, b := f.typeAnswer(str(req))
		return b
	})
	srv.onWriteRead(GroupSymbolInfoByNameEx, func(req []byte) []byte {
		f.mu.Lock()
		defer f.mu.Unlock()
		_, b := f.infoAnswer(str(req))
		return b
	})
	srv.onWriteRead(GroupSymbolHandleByName, func(req []byte) []byte {
		f.mu.Lock()
		defer f.mu.Unlock()
		if s, ok := f.syms[strings.ToLower(str(req))]; ok {
			return buildHandlePayload(s.handle)
		}
		return nil
	})
	srv.onWriteRead(GroupSumupReadEx2, func(req []byte) []byte {
		f.mu.Lock()
		defer f.mu.Unlock()
		n := len(req) / 12
		codes := make([]ReturnCode, n)
		lengths := make([]uint32, n)
		var data []byte
		for i := 0; i < n; i++ {
			h := binary.LittleEndian.Uint32(req[i*12+4:])
			l := binary.LittleEndian.Uint32(req[i*12+8:])
			lengths[i] = l
			for _, s := range f.syms {
				if s.handle == h {
					data = append(data, f.memory[s.offset:s.offset+l]...)
				}
			}
		}
		return craftSumReadResponse(codes, lengths, data)
	})
	return f
}

// Caller holds f.mu.
func (f *fakeTypePLC) typeAnswer(name string) (ReturnCode, []byte) {
	if f.busy[name] > 0 {
		f.busy[name]--
		return ReturnCodeDeviceBusy, nil
	}
	b, ok := f.types[name]
	if !ok {
		return ReturnCodeDeviceSymbolNoFound, nil
	}
	f.fetched[name]++
	return ReturnCodeNoErrors, b
}

// Caller holds f.mu.
func (f *fakeTypePLC) infoAnswer(name string) (ReturnCode, []byte) {
	s, ok := f.syms[strings.ToLower(name)]
	if !ok {
		return ReturnCodeDeviceSymbolNoFound, nil
	}
	return ReturnCodeNoErrors, buildSymbolInfoPayload(name, s.typ, "", 0x4040, s.offset, s.size, s.adst, 0)
}

func (f *fakeTypePLC) addSym(name string, typ string, size uint32, offset uint32, adst ADSDataType) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.syms[strings.ToLower(name)] = &fakeTypeSym{typ: typ, size: size, offset: offset, adst: adst, handle: 0x3000 + uint32(len(f.syms))}
}

func (f *fakeTypePLC) fetchCount(typ string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.fetched[typ]
}

// motorTypes registers ST_Motor { bOn BOOL; eState E_State (INT alias);
// nCount DINT; stInner ST_Inner { nVal DINT; fVal REAL } } and an array of two.
func (f *fakeTypePLC) motorTypes() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.types["ST_Inner"] = dtEntry("ST_Inner", "", 8, 0, ADSTBigType, nil,
		dtEntry("nVal", "DINT", 4, 0, ADSTInt32, nil),
		dtEntry("fVal", "REAL", 4, 4, ADSTReal32, nil))
	f.types["E_State"] = dtEntry("E_State", "INT", 2, 0, ADSTInt16, nil)
	f.types["ST_Motor"] = dtEntry("ST_Motor", "", 16, 0, ADSTBigType, nil,
		dtEntry("bOn", "BOOL", 1, 0, ADSTBool, nil),
		dtEntry("eState", "E_State", 2, 2, ADSTInt16, nil),
		dtEntry("nCount", "DINT", 4, 4, ADSTInt32, nil),
		dtEntry("stInner", "ST_Inner", 8, 8, ADSTBigType, nil))
	f.types["ARRAY [0..1] OF ST_Motor"] = dtEntry("ARRAY [0..1] OF ST_Motor", "ST_Motor", 32, 0, ADSTBigType,
		[]datatypeArrayInfo{{LBound: 0, Elements: 2}})
}

// putMotor writes one ST_Motor image at off.
func (f *fakeTypePLC) putMotor(off uint32, on bool, state int16, count int32, nVal int32, fVal float32) {
	f.mu.Lock()
	defer f.mu.Unlock()
	m := f.memory[off:]
	if on {
		m[0] = 1
	}
	binary.LittleEndian.PutUint16(m[2:], uint16(state))
	binary.LittleEndian.PutUint32(m[4:], uint32(count))
	binary.LittleEndian.PutUint32(m[8:], uint32(nVal))
	binary.LittleEndian.PutUint32(m[12:], math.Float32bits(fVal))
}

func decodeJSON(t *testing.T, s string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(s), &m); err != nil {
		t.Fatalf("value %q is not a JSON object: %v", s, err)
	}
	return m
}

func checkMotor(t *testing.T, name string, m map[string]any, on bool, state float64, count float64, nVal float64, fVal float64) {
	t.Helper()
	inner, _ := m["stInner"].(map[string]any)
	if m["bOn"] != on || m["eState"] != state || m["nCount"] != count || inner == nil || inner["nVal"] != nVal || inner["fVal"] != fVal {
		t.Errorf("%s decoded as %v, want bOn=%v eState=%v nCount=%v stInner{nVal=%v fVal=%v}", name, m, on, state, count, nVal, fVal)
	}
}

// A whole struct, nested struct and enum-like alias inside, decodes without
// LoadSymbols; each type is fetched once.
func TestOnDemandTypes_WholeStructWithoutLoadSymbols(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	plc.putMotor(0x100, true, 3, 1234, -7, 1.5)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	vals, err := sess.ReadMultipleSymbols(context.Background(), []string{"GVL.stMotor"})
	if err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	checkMotor(t, "GVL.stMotor", decodeJSON(t, vals["GVL.stMotor"]), true, 3, 1234, -7, 1.5)
	for _, typ := range []string{"ST_Motor", "ST_Inner", "E_State"} {
		if n := plc.fetchCount(typ); n != 1 {
			t.Errorf("type %s fetched %d times, want 1", typ, n)
		}
	}
}

// Types are cached: a second struct of the same type costs no type lookup.
func TestOnDemandTypes_CachedAcrossSymbols(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stA", "ST_Motor", 16, 0x100, ADSTBigType)
	plc.addSym("GVL.stB", "ST_Motor", 16, 0x120, ADSTBigType)
	plc.putMotor(0x100, true, 1, 1, 1, 1)
	plc.putMotor(0x120, false, 2, 2, 2, 2)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	ctx := context.Background()

	if _, err := sess.ReadMultipleSymbols(ctx, []string{"GVL.stA"}); err != nil {
		t.Fatalf("first read: %v", err)
	}
	vals, err := sess.ReadMultipleSymbols(ctx, []string{"GVL.stB"})
	if err != nil {
		t.Fatalf("second read: %v", err)
	}
	checkMotor(t, "GVL.stB", decodeJSON(t, vals["GVL.stB"]), false, 2, 2, 2, 2)
	if n := plc.fetchCount("ST_Motor"); n != 1 {
		t.Errorf("ST_Motor fetched %d times over two symbols, want 1", n)
	}
}

// An array of structs, and one element addressed by path, both decode.
func TestOnDemandTypes_ArrayOfStructs(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.aMotors", "ARRAY [0..1] OF ST_Motor", 32, 0x200, ADSTBigType)
	plc.addSym("GVL.aMotors[1]", "ST_Motor", 16, 0x210, ADSTBigType)
	plc.putMotor(0x200, true, 1, 10, 11, 0.5)
	plc.putMotor(0x210, false, 2, 20, 21, 2.5)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	vals, err := sess.ReadMultipleSymbols(context.Background(), []string{"GVL.aMotors", "GVL.aMotors[1]"})
	if err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	checkMotor(t, "GVL.aMotors[1]", decodeJSON(t, vals["GVL.aMotors[1]"]), false, 2, 20, 21, 2.5)
	arr := decodeJSON(t, vals["GVL.aMotors"])
	// Element keys come out as "\"[0]\"" from the shared JSON path, as they
	// do with LoadSymbols; accept either spelling.
	elem := func(i int) map[string]any {
		for _, k := range []string{fmt.Sprintf("[%d]", i), fmt.Sprintf("%q", fmt.Sprintf("[%d]", i))} {
			if m, ok := arr[k].(map[string]any); ok {
				return m
			}
		}
		return nil
	}
	first, second := elem(0), elem(1)
	if first == nil || second == nil {
		t.Fatalf("array decoded as %v, want elements [0] and [1]", arr)
	}
	checkMotor(t, "GVL.aMotors[0]", first, true, 1, 10, 11, 0.5)
	checkMotor(t, "GVL.aMotors[1] in array", second, false, 2, 20, 21, 2.5)
}

// Types needed at the same depth go out in one request, not one each.
func TestOnDemandTypes_Batched(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	plc.addSym("GVL.stInner", "ST_Inner", 8, 0x140, ADSTBigType)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))

	if _, err := sess.ReadMultipleSymbols(context.Background(), []string{"GVL.stMotor", "GVL.stInner"}); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	// Round 1: ST_Motor + ST_Inner; round 2: E_State (ST_Inner already known).
	if b, s := plc.typeBatches.Load(), plc.typeSingles.Load(); b > 2 || s != 0 {
		t.Errorf("type lookups took %d batches and %d singles, want at most 2 batches, 0 singles", b, s)
	}
}

// A type the PLC cannot resolve leaves the read failing the way it does today,
// once, without retrying the lookup on every read.
func TestOnDemandTypes_UnknownTypeFailsCleanly(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.addSym("GVL.stOdd", "ST_Missing", 16, 0x100, ADSTBigType)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	ctx := context.Background()

	for i := 0; i < 3; i++ {
		_, err := sess.ReadMultipleSymbols(ctx, []string{"GVL.stOdd"})
		if err == nil || !strings.Contains(err.Error(), "ST_Missing") {
			t.Fatalf("read %d: err = %v, want a parse failure naming ST_Missing", i, err)
		}
	}
	if n := plc.typeBatches.Load() + plc.typeSingles.Load(); n > 1 {
		t.Errorf("unknown type looked up %d times over three reads, want at most once", n)
	}
}

// With LoadSymbols the table is already complete: no by-name type lookups.
func TestOnDemandTypes_NotUsedWhenTableLoaded(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	dts, err := parseUploadSymbolInfoDataTypes(context.Background(), bytes.Join([][]byte{plc.types["ST_Motor"], plc.types["ST_Inner"], plc.types["E_State"]}, nil), nil)
	if err != nil {
		t.Fatalf("parse types: %v", err)
	}
	sess.cache.lock.Lock()
	sess.cache.datatypes = dts
	sym := addSymbol(context.Background(), symbolUploadSymbol{
		Name: "GVL.stMotor", DataType: "ST_Motor",
		SymbolEntry: symbolEntry{IGroup: 0x4040, IOffs: 0x100, Size: 16, DataType: uint32(ADSTBigType)},
	}, dts, nil)
	sess.cache.symbols[symbolKey("GVL.stMotor")] = sym
	sess.cache.lock.Unlock()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)

	if _, err := sess.ReadMultipleSymbols(context.Background(), []string{"GVL.stMotor"}); err != nil {
		t.Fatalf("ReadMultipleSymbols: %v", err)
	}
	if n := plc.typeBatches.Load() + plc.typeSingles.Load(); n != 0 {
		t.Errorf("%d by-name type lookups with the table loaded, want 0", n)
	}
}

// In list-only mode (LoadSymbolList, no LoadDataTypes) a reload must drop types
// fetched on demand: a download may have changed them under the same name.
func TestOnDemandTypes_ClearedOnReloadInListMode(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onRead(GroupSymbolUploadInfo2, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, make([]byte, 24) })
	srv.onRead(GroupSymbolUpload, func(_ uint32, _ uint32, _ uint32) (ReturnCode, []byte) { return ReturnCodeNoErrors, nil })
	sess, _ := newWiredTestSession(t, srv)
	sess.cache.lock.Lock()
	sess.cache.symbolListLoaded = true
	sess.cache.datatypes = map[string]SymbolUploadDataType{"ST_Old": {Name: "ST_Old"}}
	sess.cache.missingTypes = map[string]bool{"ST_Gone": true}
	sess.cache.lock.Unlock()

	if err := sess.reloadSymbols(context.Background()); err != nil {
		t.Fatalf("reloadSymbols: %v", err)
	}
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	if len(sess.cache.datatypes) != 0 || len(sess.cache.missingTypes) != 0 {
		t.Errorf("after reload: datatypes %v, missingTypes %v; want both empty", sess.cache.datatypes, sess.cache.missingTypes)
	}
}

// A reload during the fetch makes its answers suspect: they are not stored and
// no children are linked from them.
func TestOnDemandTypes_DroppedWhenReloadRacesTheFetch(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	sess, _ := newWiredTestSession(t, srv)
	sym := &symbol{FullName: "GVL.stInner", Name: "GVL.stInner", DataType: "ST_Inner", Length: 8}
	served := srv.sumReadWriteFn
	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		sess.bumpEpoch() // what a reload does while this request is in flight
		return served(count, req)
	})

	sess.ensureTypes(context.Background(), []*symbol{sym})

	sess.cache.lock.Lock()
	_, kept := sess.cache.datatypes["ST_Inner"]
	sess.cache.lock.Unlock()
	if kept || len(sym.Children) != 0 {
		t.Errorf("type fetched across a reload: stored=%v, children linked=%d; want neither", kept, len(sym.Children))
	}
}

// A busy answer to a type lookup says nothing about the type: it is asked for
// again instead of being treated as missing for the rest of the connection.
func TestOnDemandTypes_TransientFailureIsRetried(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	plc.putMotor(0x100, true, 3, 1234, -7, 1.5)
	plc.mu.Lock()
	plc.busy["ST_Motor"] = 1
	plc.mu.Unlock()
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	ctx := context.Background()

	_, _ = sess.ReadMultipleSymbols(ctx, []string{"GVL.stMotor"}) // may meet the busy answer
	vals, err := sess.ReadMultipleSymbols(ctx, []string{"GVL.stMotor"})
	if err != nil {
		t.Fatalf("read after a busy type lookup: %v", err)
	}
	checkMotor(t, "GVL.stMotor", decodeJSON(t, vals["GVL.stMotor"]), true, 3, 1234, -7, 1.5)
}

// A symbol resolved on demand becomes visible to other callers only with its
// members linked, so a concurrent caller never gets one that cannot decode.
func TestOnDemandTypes_ConcurrentCallerGetsLinkedSymbol(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSumupReadWrite), 300*time.Millisecond)
	ctx := context.Background()

	firstErr := make(chan error, 1)
	go func() {
		_, err := sess.getSymbol(ctx, "GVL.stMotor")
		firstErr <- err
	}()
	time.Sleep(100 * time.Millisecond) // the first caller is waiting for the types
	sym, err := sess.getSymbol(ctx, "GVL.stMotor")
	if err != nil {
		t.Fatalf("second getSymbol: %v", err)
	}
	members := len(sym.Children) // as the caller got it, before the first one finishes
	if err := <-firstErr; err != nil {
		t.Fatalf("first getSymbol: %v", err)
	}
	if members == 0 {
		t.Error("the concurrent caller got GVL.stMotor without its members")
	}
}

// Readers snapshot cache.datatypes under the lock and read it after unlocking, so
// fetching a new type must replace the map, never add to the one they hold.
func TestOnDemandTypes_NewTypeLeavesSnapshotsUntouched(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	plc.addSym("GVL.aMotors", "ARRAY [0..1] OF ST_Motor", 32, 0x200, ADSTBigType)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	ctx := context.Background()
	if _, err := sess.getSymbol(ctx, "GVL.stMotor"); err != nil {
		t.Fatalf("getSymbol: %v", err)
	}
	sess.cache.lock.Lock()
	snapshot := sess.cache.datatypes
	before := len(snapshot)
	sess.cache.lock.Unlock()

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() { // a writeToNode-style reader working on its snapshot
		defer close(done)
		for {
			select {
			case <-stop:
				return
			default:
				_ = snapshot["ST_Motor"]
			}
		}
	}()
	if _, err := sess.getSymbol(ctx, "GVL.aMotors"); err != nil {
		t.Fatalf("getSymbol: %v", err)
	}
	close(stop)
	<-done
	if len(snapshot) != before {
		t.Errorf("a snapshot taken earlier grew from %d to %d entries: the map was edited in place", before, len(snapshot))
	}
}

// A reload that lands while a symbol's types are being fetched leaves it
// unlinked; it must not enter the new cache that way.
func TestOnDemandTypes_ReloadDuringLookupKeepsUnlinkedOut(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	plc := newFakeTypePLC(t, srv)
	plc.motorTypes()
	plc.addSym("GVL.stMotor", "ST_Motor", 16, 0x100, ADSTBigType)
	sess, _ := newWiredTestSession(t, srv, WithSymbolVersionStrategy(SymbolVersionIgnore))
	srv.delayBefore(CommandIDReadWrite, uint32(GroupSumupReadWrite), 300*time.Millisecond)

	got := make(chan error, 1)
	go func() {
		_, err := sess.getSymbol(context.Background(), "GVL.stMotor")
		got <- err
	}()
	time.Sleep(100 * time.Millisecond) // the lookup is waiting for the types
	sess.cache.lock.Lock()
	sess.cache.symbols = map[string]*symbol{}
	sess.bumpEpoch()
	sess.cache.lock.Unlock()
	err := <-got

	sess.cache.lock.Lock()
	cached := sess.cache.symbols[symbolKey("GVL.stMotor")]
	sess.cache.lock.Unlock()
	if cached != nil && len(cached.Children) == 0 {
		t.Errorf("GVL.stMotor entered the reloaded cache without members (getSymbol err=%v)", err)
	}
}
