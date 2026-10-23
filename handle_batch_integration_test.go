//go:build integration

package ads

import (
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Hardware tests for batched handle acquisition (0xF082).
//
//	ADS_BATCH_BASE      "@loaded" takes every loaded leaf symbol the PLC resolves
//	                    by name. Otherwise comma-separated name patterns; "%d" is
//	                    the element index, a pattern without one gets "[%d]" appended.
//	ADS_BATCH_ARRAY_LEN elements per pattern (default 100)
//	ADS_BATCH_N         names for the large batch and cold read (default 1000)
//	ADS_BATCH_NOTIF_N   names to subscribe (default 50; keep low on TC2, see router budget)
//	ADS_BATCH_SIZE_MAX  largest single request the size probe sends (default 65536 bytes)
//
// Connection settings are the usual ADS_PLC_IP / ADS_TARGET_AMS / ADS_TARGET_PORT;
// the write test uses the ADS_WRITE_* variables.

// hardwareNames returns up to n distinct names. Fewer than asked is logged, not
// fatal: a small PLC still exercises the path, only the timing bounds need volume.
func hardwareNames(t *testing.T, sess *Session, envN string, defN int) []string {
	t.Helper()
	base := os.Getenv("ADS_BATCH_BASE")
	if base == "" {
		t.Skip("ADS_BATCH_BASE not set")
	}
	n := envInt(t, envN, defN)
	names := patternNames(t, base, n)
	if base == "@loaded" {
		names = loadedLeafNames(t, sess, n)
	}
	if len(names) < n {
		t.Logf("only %d names available, wanted %d", len(names), n)
	}
	return names
}

// patternNames expands comma-separated patterns ("%d" = index, else "[%d]" appended).
func patternNames(t *testing.T, base string, n int) []string {
	t.Helper()
	if base == "@loaded" {
		return nil
	}
	arrayLen := envInt(t, "ADS_BATCH_ARRAY_LEN", 100)
	var names []string
	for _, pattern := range strings.Split(base, ",") {
		if !strings.Contains(pattern, "%d") {
			pattern += "[%d]"
		}
		for i := 0; i < arrayLen && len(names) < n; i++ {
			names = append(names, fmt.Sprintf(pattern, i))
		}
	}
	return names
}

// loadedLeafNames lists parseable leaves from the symbol table and keeps those
// the PLC resolves by name: TC2 lists constants it then refuses with 0x710.
func loadedLeafNames(t *testing.T, sess *Session, n int) []string {
	t.Helper()
	ctx := context.Background()
	if err := sess.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	sess.cache.lock.Lock()
	var candidates []string
	for _, s := range sess.cache.symbols {
		if len(s.Children) == 0 && s.Length > 0 && parseableSet[s.DataType] {
			candidates = append(candidates, s.FullName)
		}
	}
	sess.cache.lock.Unlock()
	sort.Strings(candidates)

	c := sess.client.Load()
	results, err := c.getHandlesByName(ctx, candidates)
	if err != nil {
		t.Fatalf("resolving %d loaded leaves: %v", len(candidates), err)
	}
	var names []string
	var handles []uint32
	for i, r := range results {
		if r.Error == ReturnCodeNoErrors && r.Handle != 0 {
			handles = append(handles, r.Handle)
			if len(names) < n {
				names = append(names, candidates[i])
			}
		}
	}
	releaseHandles(t, c, handles)
	t.Logf("@loaded: %d parseable leaves, %d resolve by name, using %d", len(candidates), len(handles), len(names))
	return names
}

func envInt(t *testing.T, key string, def int) int {
	t.Helper()
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		t.Fatalf("%s=%q: %v", key, v, err)
	}
	return n
}

func releaseHandles(t *testing.T, c *Client, handles []uint32) {
	t.Helper()
	buf := make([]byte, 4)
	for _, h := range handles {
		if h == 0 {
			continue
		}
		binary.LittleEndian.PutUint32(buf, h)
		if err := c.Write(context.Background(), uint32(GroupSymbolReleaseHandle), 0, buf); err != nil {
			t.Logf("releasing handle 0x%X: %v", h, err)
		}
	}
}

// symbolLength reads a name's byte size from the PLC, cache untouched.
func symbolLength(t *testing.T, c *Client, name string) uint32 {
	t.Helper()
	info, err := c.GetSymbolInfoByName(context.Background(), name)
	if err != nil {
		t.Fatalf("GetSymbolInfoByName(%s): %v", name, err)
	}
	return info.Length
}

// Batched and single handles must read the same variable (one SumRead, so live
// values agree), and a bad name mid-batch must not shift the handles after it.
func TestHardwareHandleBatch_MatchesIndividualLookups(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_PROBE_N", 40)
	mid := len(names) / 2
	const bogus = "MAIN.doesNotExist_go_ads_batch"
	withBogus := append(append(append([]string{}, names[:mid]...), bogus), names[mid:]...)
	c := sess.client.Load()
	ctx := context.Background()

	batch, err := c.getHandlesByName(ctx, withBogus)
	if err != nil {
		t.Fatalf("getHandlesByName(%d names): %v", len(withBogus), err)
	}
	acquired := make([]uint32, 0, 2*len(batch))
	defer func() { releaseHandles(t, c, acquired) }()
	for _, r := range batch {
		acquired = append(acquired, r.Handle)
	}
	if len(batch) != len(withBogus) {
		t.Fatalf("got %d results for %d names", len(batch), len(withBogus))
	}
	if batch[mid].Error == ReturnCodeNoErrors {
		t.Errorf("bogus name %q resolved to handle 0x%X, want a per-item error", bogus, batch[mid].Handle)
	}
	t.Logf("bogus name answered 0x%X (%v)", uint32(batch[mid].Error), batch[mid].Error)

	var reqs []SumReadRequest
	var checked []string
	sameNumber := 0
	for i, name := range withBogus {
		if i == mid {
			continue
		}
		r := batch[i]
		if r.Error != ReturnCodeNoErrors || r.Handle == 0 {
			t.Errorf("%s: batch result %+v, want a handle", name, r)
			continue
		}
		single, err := c.GetHandleByName(ctx, name)
		if err != nil {
			t.Errorf("%s: GetHandleByName: %v", name, err)
			continue
		}
		acquired = append(acquired, single)
		if single == r.Handle {
			sameNumber++
		}
		length := symbolLength(t, c, name)
		reqs = append(reqs,
			SumReadRequest{Group: uint32(GroupSymbolValueByHandle), Offset: r.Handle, Length: length},
			SumReadRequest{Group: uint32(GroupSymbolValueByHandle), Offset: single, Length: length})
		checked = append(checked, name)
	}
	res, err := c.SumRead(ctx, reqs)
	if err != nil {
		t.Fatalf("SumRead of %d handle pairs: %v", len(checked), err)
	}
	for i, name := range checked {
		viaBatch, viaSingle := res[2*i], res[2*i+1]
		if viaBatch.Error != ReturnCodeNoErrors || viaSingle.Error != ReturnCodeNoErrors {
			t.Errorf("%s: read via batch handle 0x%X, via single 0x%X", name, uint32(viaBatch.Error), uint32(viaSingle.Error))
			continue
		}
		if string(viaBatch.Data) != string(viaSingle.Data) {
			t.Errorf("%s: batch handle reads %x, single handle reads %x", name, viaBatch.Data, viaSingle.Data)
		}
	}
	t.Logf("compared %d names; %d got the same handle number from both paths", len(checked), sameNumber)
}

// A batch larger than one chunk resolves completely and beats the per-symbol
// loop by a wide margin.
func TestHardwareHandleBatch_LargeBatch(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_N", 1000)
	c := sess.client.Load()
	ctx := context.Background()

	t0 := time.Now()
	batch, err := c.getHandlesByName(ctx, names)
	batchDur := time.Since(t0)
	acquired := make([]uint32, 0, len(names)+100)
	defer func() { releaseHandles(t, c, acquired) }()
	if err != nil {
		t.Fatalf("getHandlesByName(%d): %v", len(names), err)
	}
	ok := 0
	for _, r := range batch {
		acquired = append(acquired, r.Handle)
		if r.Error == ReturnCodeNoErrors && r.Handle != 0 {
			ok++
		}
	}
	if ok != len(names) {
		t.Errorf("batch resolved %d of %d names", ok, len(names))
	}

	// Per-symbol baseline on a sample, extrapolated, so the test does not pay
	// the full per-symbol cost it exists to remove.
	sample := names[:min(100, len(names))]
	t1 := time.Now()
	for _, name := range sample {
		h, err := c.GetHandleByName(ctx, name)
		if err != nil {
			t.Fatalf("GetHandleByName(%s): %v", name, err)
		}
		acquired = append(acquired, h)
	}
	perSymbol := time.Since(t1) / time.Duration(len(sample))
	estimate := perSymbol * time.Duration(len(names))

	t.Logf("BATCH n=%d chunks=%d took=%s | per-symbol %s/name -> est %s | speedup %.0fx",
		len(names), (len(names)+maxHandleBatch-1)/maxHandleBatch, batchDur.Round(time.Millisecond),
		perSymbol.Round(time.Microsecond), estimate.Round(time.Millisecond), float64(estimate)/float64(batchDur))
	if len(names) >= 200 && batchDur*5 > estimate {
		t.Errorf("batch of %d took %s, want at least 5x under the per-symbol estimate %s", len(names), batchDur, estimate)
	}
}

// Measures the largest single 0xF082 request the PLC accepts, doubling from
// 8 KB to ADS_BATCH_SIZE_MAX. Repeating one name is fine: size is what counts.
func TestHardwareHandleBatch_RequestSizeLimit(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_PROBE_N", 1)
	if len(names) == 0 {
		t.Fatal("no name to repeat")
	}
	limit := envInt(t, "ADS_BATCH_SIZE_MAX", 65536)
	c := sess.client.Load()
	ctx := context.Background()
	perName := 16 + len(names[0]) + 1

	largestOK := 0
	for size := 8192; size <= limit; size *= 2 {
		k := size / perName
		batch := make([]string, k)
		for i := range batch {
			batch[i] = names[0]
		}
		writeData, readLen := encodeHandleBatch(batch)
		resp, err := c.WriteRead(ctx, uint32(GroupSumupReadWrite), uint32(k), readLen, writeData)
		if err != nil {
			t.Logf("SIZE request=%d B (%d names) REFUSED: %v", len(writeData), k, err)
			break
		}
		results, perr := parseHandleBatchResponse(resp, k)
		handles := make([]uint32, 0, k)
		ok := 0
		for _, r := range results {
			if r.Error == ReturnCodeNoErrors {
				ok++
				handles = append(handles, r.Handle)
			}
		}
		releaseHandles(t, c, handles)
		t.Logf("SIZE request=%d B (%d names) accepted: %d/%d handles, parse err=%v", len(writeData), k, ok, k, perr)
		if perr != nil || ok != k {
			break
		}
		largestOK = len(writeData)
	}
	// 256 names of 100 characters is about 30 KB; the chunk has to fit.
	if worst := maxHandleBatch * (16 + 101); largestOK < worst {
		t.Errorf("largest accepted request %d B is under %d B, a full chunk of 100-character names", largestOK, worst)
	}
}

// With 0xF082 marked unsupported the cold read must still work, one handle at a
// time, exactly as before batching existed.
func TestHardwareHandleBatch_ForcedFallback(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_PROBE_N", 100)
	ctx := context.Background()
	if err := sess.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	sess.client.Load().capabilities.sumReadWriteState.Store(2)

	t0 := time.Now()
	values, err := sess.ReadMultipleSymbols(ctx, names)
	dur := time.Since(t0)
	requireBatchOK(t, "ReadMultipleSymbols (fallback)", err)
	if len(values) != len(names) {
		t.Errorf("fallback read returned %d of %d values", len(values), len(names))
	}
	t.Logf("FALLBACK n=%d cold=%s (%.1fms/sym)", len(names), dur.Round(time.Millisecond),
		float64(dur.Microseconds())/1000/float64(len(names)))
}

// First read of loaded-but-unhandled symbols goes through the batch and costs
// about one warm read.
func TestHardwareReadMultipleSymbols_ColdPathBatched(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_N", 1000)
	ctx := context.Background()
	if err := sess.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}

	t0 := time.Now()
	cold, err := sess.ReadMultipleSymbols(ctx, names)
	coldDur := time.Since(t0)
	requireBatchOK(t, "cold ReadMultipleSymbols", err)
	t1 := time.Now()
	_, err = sess.ReadMultipleSymbols(ctx, names)
	warmDur := time.Since(t1)
	requireBatchOK(t, "warm ReadMultipleSymbols", err)

	if len(cold) != len(names) {
		t.Errorf("cold read returned %d of %d values", len(cold), len(names))
	}
	t.Logf("READ n=%d cold=%s warm=%s", len(names), coldDur.Round(time.Millisecond), warmDur.Round(time.Millisecond))
	// Per-name acquisition costs several ms a name; batched it is a few round-trips.
	if limit := time.Duration(len(names)) * time.Millisecond; len(names) >= 200 && coldDur > limit {
		t.Errorf("cold read of %d took %s, want under %s: handle acquisition is not batched", len(names), coldDur, limit)
	}
}

// A cold WriteMultipleSymbols lands every value. Originals are saved and
// restored through raw handles so the session under test stays cold.
func TestHardwareWriteMultipleSymbols_ColdPathBatched(t *testing.T) {
	values := map[string]string{}
	alt := map[string]string{}
	for _, tc := range writeTestCases {
		if name := os.Getenv(tc.envVar); name != "" {
			values[name] = tc.testValue
			alt[name] = tc.altValue
		}
	}
	if len(values) < 2 {
		t.Skip("need at least 2 ADS_WRITE_* variables")
	}
	sess := setupConnection(t)
	defer sess.Close()
	ctx := context.Background()
	if err := sess.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	c := sess.client.Load()

	type saved struct {
		handle uint32
		data   []byte
	}
	originals := map[string]saved{}
	for name := range values {
		h, err := c.GetHandleByName(ctx, name)
		if err != nil {
			t.Fatalf("GetHandleByName(%s): %v", name, err)
		}
		data, err := c.Read(ctx, uint32(GroupSymbolValueByHandle), h, symbolLength(t, c, name))
		if err != nil {
			t.Fatalf("saving %s: %v", name, err)
		}
		originals[name] = saved{h, data}
	}
	defer func() {
		for name, o := range originals {
			if err := c.Write(context.Background(), uint32(GroupSymbolValueByHandle), o.handle, o.data); err != nil {
				t.Errorf("restoring %s: %v", name, err)
			}
			releaseHandles(t, c, []uint32{o.handle})
		}
	}()
	// A test value equal to what is there already proves nothing; swap it.
	for name := range values {
		cur, err := parseRaw(sess, name, originals[name].data)
		if err == nil && valuesApproxEqual(values[name], cur, "") {
			values[name] = alt[name]
		}
	}
	sess.cache.lock.Lock()
	for name := range values {
		if sym, ok := sess.cache.symbols[symbolKey(name)]; ok && sym.Handle != 0 {
			t.Errorf("%s already has handle 0x%X before the write: the test is not cold", name, sym.Handle)
		}
	}
	sess.cache.lock.Unlock()

	t0 := time.Now()
	codes, err := sess.WriteMultipleSymbols(ctx, values)
	dur := time.Since(t0)
	requireBatchOK(t, "cold WriteMultipleSymbols", err)
	for name, code := range codes {
		if code != ReturnCodeNoErrors {
			t.Errorf("write %s: 0x%X", name, uint32(code))
		}
	}

	names := make([]string, 0, len(values))
	for name := range values {
		names = append(names, name)
	}
	readBack, err := sess.ReadMultipleSymbols(ctx, names)
	requireBatchOK(t, "read-back", err)
	for name, want := range values {
		if !valuesApproxEqual(want, readBack[name], "") {
			t.Errorf("%s: wrote %q, read back %q", name, want, readBack[name])
		}
	}
	t.Logf("WRITE n=%d cold=%s", len(values), dur.Round(time.Millisecond))
}

// parseRaw decodes bytes with the symbol's loaded type, for choosing a test
// value that differs from the current one.
func parseRaw(sess *Session, name string, data []byte) (string, error) {
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	sym, ok := sess.cache.symbols[symbolKey(name)]
	if !ok {
		return "", fmt.Errorf("%s not loaded", name)
	}
	probe := *sym
	return probe.parse(data, 0, sess.cache.datatypes)
}

func subscribeAndAwaitFirst(t *testing.T, sess *Session, names []string, ch chan *Update) ([]uint32, time.Duration) {
	t.Helper()
	cfgs := make([]NotificationConfig, len(names))
	for i, n := range names {
		cfgs[i] = NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerOnChange, CycleTime: 100 * time.Millisecond}
	}
	t0 := time.Now()
	results, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch)
	dur := time.Since(t0)
	if err != nil {
		t.Fatalf("AddSymbolNotifications(%d): %v", len(names), err)
	}
	var handles []uint32
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Errorf("%s: Skipped=%v Error=%v", names[i], r.Skipped, r.Error)
			continue
		}
		handles = append(handles, r.Handle)
	}
	awaitSamples(t, ch, names, "first")
	return handles, dur
}

// awaitSamples waits until every name has delivered at least one sample.
func awaitSamples(t *testing.T, ch chan *Update, names []string, what string) {
	t.Helper()
	want := make(map[string]bool, len(names))
	for _, n := range names {
		want[symbolKey(n)] = true
	}
	deadline := time.After(15 * time.Second)
	for len(want) > 0 {
		select {
		case u := <-ch:
			delete(want, symbolKey(u.Variable))
		case <-deadline:
			t.Fatalf("%s samples missing for %d of %d subscriptions", what, len(want), len(names))
		}
	}
}

// Subscribing loaded symbols acquires their handles in one batch, and every
// subscription delivers its first sample.
func TestHardwareAddSymbolNotifications_ColdPathBatched(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_NOTIF_N", 50)
	if err := sess.LoadSymbols(context.Background()); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	ch := make(chan *Update, 8*len(names))
	handles, dur := subscribeAndAwaitFirst(t, sess, names, ch)
	defer func() {
		for _, h := range handles {
			_ = sess.DeleteDeviceNotification(context.Background(), h)
		}
	}()
	t.Logf("SUBSCRIBE n=%d took=%s (%.1fms/sym)", len(names), dur.Round(time.Millisecond),
		float64(dur.Microseconds())/1000/float64(len(names)))
}

// A dropped connection clears every handle; the resubscribe goes through
// AddSymbolNotifications again and must bring every subscription back.
func TestHardwareResubscribeAfterReconnect_Batched(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_NOTIF_N", 50)
	if err := sess.LoadSymbols(context.Background()); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	ch := make(chan *Update, 16*len(names))
	subscribeAndAwaitFirst(t, sess, names, ch)

	// Drain before the drop: the resubscribe's initial samples land right after
	// the reconnect, and draining then would throw them away.
	for len(ch) > 0 {
		<-ch
	}
	sess.tx.connMu.Lock()
	sess.tx.connection.Close()
	sess.tx.connMu.Unlock()
	t0 := time.Now()
	waitForReconnect(t, sess, 30*time.Second)
	awaitSamples(t, ch, names, "post-reconnect")
	t.Logf("RESUBSCRIBE n=%d all delivering %s after the drop", len(names), time.Since(t0).Round(time.Millisecond))
}

// Two lookups of one name share a reference-counted handle: releasing one copy
// must leave the other working, or "release the duplicate" kills a live handle.
func TestHardwareHandle_DuplicateReleaseKeepsTheOtherAlive(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_PROBE_N", 1)
	c := sess.client.Load()
	ctx := context.Background()
	name := names[0]
	length := symbolLength(t, c, name)
	read := func(h uint32) error {
		_, err := c.Read(ctx, uint32(GroupSymbolValueByHandle), h, length)
		return err
	}

	for _, via := range []string{"single", "batch"} {
		t.Run(via, func(t *testing.T) {
			var first, second uint32
			lookup := func() uint32 {
				switch via {
				case "single":
					h, err := c.GetHandleByName(ctx, name)
					if err != nil {
						t.Fatalf("GetHandleByName: %v", err)
					}
					return h
				default:
					got, err := c.getHandlesByName(ctx, []string{name})
					if err != nil || got[0].Error != ReturnCodeNoErrors {
						t.Fatalf("batch lookup: %v %+v", err, got)
					}
					return got[0].Handle
				}
			}
			first, second = lookup(), lookup()
			t.Logf("%s: handles 0x%X and 0x%X (same number: %v)", name, first, second, first == second)

			releaseHandles(t, c, []uint32{second})
			if err := read(first); err != nil {
				t.Errorf("after releasing one of two lookups, the other handle 0x%X fails: %v", first, err)
			}
			// Not asserted: handles outlive the TCP connection that took them, so
			// an earlier test's dropped connection can still hold a reference.
			releaseHandles(t, c, []uint32{first})
			t.Logf("after both releases, read: %v", read(first))
		})
	}
}

// Without LoadSymbols, unknown names resolve in batches: cached addresses match
// the single info lookup, and the cold read beats the per-name path by 5x.
func TestHardwareResolveUnknown_ColdRead(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_N", 1000)
	ctx := context.Background()
	c := sess.client.Load()
	sess.cache.lock.Lock()
	sess.cache.symbols = map[string]*symbol{} // undo hardwareNames' LoadSymbols in @loaded mode
	sess.cache.lock.Unlock()

	t0 := time.Now()
	cold, err := sess.ReadMultipleSymbols(ctx, names)
	coldDur := time.Since(t0)
	requireBatchOK(t, "cold ReadMultipleSymbols without LoadSymbols", err)
	t1 := time.Now()
	_, err = sess.ReadMultipleSymbols(ctx, names)
	warmDur := time.Since(t1)
	requireBatchOK(t, "warm ReadMultipleSymbols", err)
	if len(cold) != len(names) {
		t.Errorf("cold read returned %d of %d values", len(cold), len(names))
	}
	for _, name := range names[:min(40, len(names))] {
		single, err := c.GetSymbolInfoByName(ctx, name)
		if err != nil {
			t.Fatalf("GetSymbolInfoByName(%s): %v", name, err)
		}
		sess.cache.lock.Lock()
		sym := sess.cache.symbols[symbolKey(name)]
		sess.cache.lock.Unlock()
		if sym == nil || sym.Group != single.Group || sym.Offset != single.Offset || sym.Length != single.Length || sym.DataType != single.DataType || sym.FullName != single.FullName {
			t.Errorf("%s: cached %+v, single lookup says IG=0x%X IO=0x%X len=%d type=%s name=%s", name, sym, single.Group, single.Offset, single.Length, single.DataType, single.FullName)
		}
	}
	// What the per-name path costs on this PLC: info + handle for a sample.
	sample := names[:min(20, len(names))]
	t2 := time.Now()
	hs := make([]uint32, 0, len(sample))
	for _, name := range sample {
		if _, err := c.GetSymbolInfoByName(ctx, name); err != nil {
			t.Fatalf("GetSymbolInfoByName(%s): %v", name, err)
		}
		h, err := c.GetHandleByName(ctx, name)
		if err != nil {
			t.Fatalf("GetHandleByName(%s): %v", name, err)
		}
		hs = append(hs, h)
	}
	estimate := time.Since(t2) / time.Duration(len(sample)) * time.Duration(len(names))
	releaseHandles(t, c, hs)
	t.Logf("RESOLVE n=%d cold=%s warm=%s | per-name estimate %s | speedup %.0fx (no LoadSymbols)", len(names), coldDur.Round(time.Millisecond),
		warmDur.Round(time.Millisecond), estimate.Round(time.Millisecond), float64(estimate)/float64(coldDur))
	if len(names) >= 200 && coldDur*5 > estimate {
		t.Errorf("cold read of %d unknown names took %s, want at least 5x under the per-name estimate %s", len(names), coldDur, estimate)
	}
}

// Subscribing unknown names (no LoadSymbols) resolves them in batches and every
// subscription delivers.
func TestHardwareResolveUnknown_Subscribe(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_NOTIF_N", 50)
	sess.cache.lock.Lock()
	sess.cache.symbols = map[string]*symbol{}
	sess.cache.lock.Unlock()
	ch := make(chan *Update, 8*len(names))
	handles, dur := subscribeAndAwaitFirst(t, sess, names, ch)
	defer func() {
		for _, h := range handles {
			_ = sess.DeleteDeviceNotification(context.Background(), h)
		}
	}()
	t.Logf("RESOLVE subscribe n=%d took=%s (no LoadSymbols)", len(names), dur.Round(time.Millisecond))
}

// After a dropped connection, on-demand symbols are re-resolved and reads work.
func TestHardwareResolveUnknown_Reconnect(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	names := hardwareNames(t, sess, "ADS_BATCH_PROBE_N", 100)
	ctx := context.Background()
	sess.cache.lock.Lock()
	sess.cache.symbols = map[string]*symbol{}
	sess.cache.lock.Unlock()
	if _, err := sess.ReadMultipleSymbols(ctx, names); err != nil {
		t.Fatalf("first read: %v", err)
	}
	sess.tx.connMu.Lock()
	sess.tx.connection.Close()
	sess.tx.connMu.Unlock()
	t0 := time.Now()
	waitForReconnect(t, sess, 30*time.Second)
	vals, err := sess.ReadMultipleSymbols(ctx, names)
	requireBatchOK(t, "read after reconnect", err)
	if len(vals) != len(names) {
		t.Errorf("after reconnect got %d of %d values", len(vals), len(names))
	}
	t.Logf("RESOLVE reconnect + re-resolve of %d names + read: %s", len(names), time.Since(t0).Round(time.Millisecond))
}
