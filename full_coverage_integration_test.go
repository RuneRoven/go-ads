//go:build integration

package ads

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"
)

// Full-table coverage: every symbol the PLC lists, read with and without
// LoadSymbols, a subscription per datatype, and the write path on the test vars.

// fullTableNames returns every symbol in a loaded cache, keeping only the first
// two and the last element of each array so big arrays do not dominate.
func fullTableNames(sess *Session) []string {
	sess.cache.lock.Lock()
	all := make([]string, 0, len(sess.cache.symbols))
	for _, s := range sess.cache.symbols {
		all = append(all, s.FullName)
	}
	sess.cache.lock.Unlock()
	sort.Strings(all)
	lastIndex := regexp.MustCompile(`^(.*)\[(-?\d+(?:,-?\d+)*)\]$`)
	groups := map[string][]string{}
	var out []string
	for _, n := range all {
		m := lastIndex.FindStringSubmatch(n)
		if m == nil {
			out = append(out, n)
			continue
		}
		groups[m[1]] = append(groups[m[1]], n)
	}
	for _, g := range groups {
		sort.Slice(g, func(i int, j int) bool {
			return slices.Compare(indexTuple(lastIndex, g[i]), indexTuple(lastIndex, g[j])) < 0
		})
		out = append(out, g[0])
		if len(g) > 1 {
			out = append(out, g[1])
		}
		if len(g) > 2 {
			out = append(out, g[len(g)-1])
		}
	}
	sort.Strings(out)
	return out
}

// indexTuple parses the trailing [i,j,...] of an element name.
func indexTuple(re *regexp.Regexp, name string) []int {
	parts := strings.Split(re.FindStringSubmatch(name)[2], ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		v, _ := strconv.Atoi(p)
		out = append(out, v)
	}
	return out
}

// fullConn connects with a timeout long enough for a whole-table LoadSymbols.
func fullConn(t *testing.T) *Session {
	t.Helper()
	return setupConnection(t, WithRequestTimeout(time.Minute))
}

// readAll reads names in chunks; failed names map to their error text.
func readAll(ctx context.Context, sess *Session, names []string) (map[string]string, map[string]string) {
	var vals map[string]string
	var fails map[string]string
	vals, fails = map[string]string{}, map[string]string{}
	for start := 0; start < len(names); start += 200 {
		chunk := names[start:min(start+200, len(names))]
		got, err := sess.ReadMultipleSymbols(ctx, chunk)
		for k, v := range got {
			vals[k] = v
		}
		if be := asBatchError(err); be != nil {
			for _, it := range be.Items {
				fails[it.Symbol] = fmt.Sprint(it.Error, it.Skipped)
			}
			continue
		}
		if err != nil {
			for _, n := range chunk {
				fails[n] = err.Error()
			}
		}
	}
	return vals, fails
}

func typeKeyOf(dt string) string {
	if i := strings.LastIndex(dt, " OF "); strings.HasPrefix(dt, "ARRAY") && i > 0 {
		return "ARRAY OF " + dt[i+4:]
	}
	return dt
}

// sameShape compares JSON structure; for scalars the kind, and for user types
// (alias, enum) also the rough size, so a wrong-type decode does not pass.
func sameShape(a string, b string, dt string) bool {
	var x, y any
	ex, ey := json.Unmarshal([]byte(a), &x), json.Unmarshal([]byte(b), &y)
	_, xm := x.(map[string]any)
	_, ym := y.(map[string]any)
	if ex == nil && ey == nil && xm && ym {
		return strings.Join(jsonShape(a), ",") == strings.Join(jsonShape(b), ",")
	}
	if xm || ym {
		return false
	}
	return sameScalar(a, b, needsTypeLookup(dt))
}

// sameScalar: both bools, both strings, or two numbers (of similar magnitude
// when checkSize; a REAL decoded as DINT lands around 1e9).
func sameScalar(a string, b string, checkSize bool) bool {
	fa, ea := strconv.ParseFloat(a, 64)
	fb, eb := strconv.ParseFloat(b, 64)
	switch {
	case ea == nil && eb == nil:
		hi := math.Max(math.Abs(fa), math.Abs(fb))
		lo := math.Min(math.Abs(fa), math.Abs(fb))
		return !checkSize || hi < 1e6 || hi <= 1e3*math.Max(lo, 1)
	case ea == nil || eb == nil:
		return false
	default:
		isBool := func(v string) bool { return v == "true" || v == "false" }
		return isBool(a) == isBool(b)
	}
}

// Every listed symbol must decode on demand whenever LoadSymbols decodes it,
// to the same value (static) or structure (live).
func TestHardwareFullTable_Read(t *testing.T) {
	ctx := context.Background()
	ref := fullConn(t)
	if err := ref.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	names := fullTableNames(ref)
	types := map[string]string{}
	ref.cache.lock.Lock()
	for _, n := range names {
		types[n] = typeKeyOf(ref.cache.symbols[symbolKey(n)].DataType)
	}
	ref.cache.lock.Unlock()
	t0 := time.Now()
	refVals, refFails := readAll(ctx, ref, names)
	refDur := time.Since(t0)
	time.Sleep(time.Second)
	refAgain, _ := readAll(ctx, ref, names)
	ref.Close()
	if len(refVals) < len(names)*9/10 {
		t.Fatalf("LoadSymbols reference decoded only %d of %d symbols; the comparison would prove nothing", len(refVals), len(names))
	}

	od := fullConn(t)
	t1 := time.Now()
	odVals, odFails := readAll(ctx, od, names)
	odDur := time.Since(t1)
	od.Close()

	type tally struct{ same, live, worse, both, better int }
	byType := map[string]*tally{}
	var worse, suspects []string
	for _, n := range names {
		tk := types[n]
		if byType[tk] == nil {
			byType[tk] = &tally{}
		}
		tl := byType[tk]
		_, rok := refVals[n]
		_, ook := odVals[n]
		switch {
		case rok && ook && refVals[n] == refAgain[n]:
			if odVals[n] != refVals[n] {
				suspects = append(suspects, n)
			}
			tl.same++
		case rok && ook:
			if !sameShape(odVals[n], refVals[n], types[n]) {
				t.Errorf("%s (%s): structure differs: on demand %.120q, LoadSymbols %.120q", n, tk, odVals[n], refVals[n])
			}
			tl.live++
		case rok:
			tl.worse++
			worse = append(worse, fmt.Sprintf("%s (%s): %.160s", n, tk, odFails[n]))
		case ook:
			tl.better++
		default:
			tl.both++
		}
	}
	for _, w := range worse {
		t.Errorf("decodes with LoadSymbols but not on demand: %s", w)
	}
	for _, n := range confirmMismatches(ctx, t, suspects) {
		t.Errorf("%s (%s): on demand %.120q, LoadSymbols %.120q", n, types[n], odVals[n], refVals[n])
	}
	keys := make([]string, 0, len(byType))
	for k := range byType {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		tl := byType[k]
		if tl.both > 0 || tl.better > 0 || tl.worse > 0 {
			t.Logf("FULL type %-38.38s same=%d live=%d onlyLoadSymbols=%d onlyOnDemand=%d neither=%d", k, tl.same, tl.live, tl.worse, tl.better, tl.both)
		}
	}
	bothFail := 0
	for _, n := range names {
		if _, r := refVals[n]; !r {
			if _, o := odVals[n]; !o {
				bothFail++
				if bothFail <= 15 {
					t.Logf("FULL neither mode decodes %s (%s): %.140s", n, types[n], refFails[n])
				}
			}
		}
	}
	t.Logf("FULL %d symbols, %d types | LoadSymbols read %s, on demand %s | failing in both modes: %d",
		len(names), len(keys), refDur.Round(time.Millisecond), odDur.Round(time.Millisecond), bothFail)
}

// confirmMismatches keeps the names whose on-demand value differs from a
// LoadSymbols value that held still over six reads around it, three rounds running.
func confirmMismatches(ctx context.Context, t *testing.T, names []string) []string {
	for round := 0; round < 3 && len(names) > 0; round++ {
		before := fullConn(t)
		if err := before.LoadSymbols(ctx); err != nil {
			t.Fatalf("LoadSymbols: %v", err)
		}
		ref := spreadReads(ctx, before, names)
		before.Close()
		sess := fullConn(t)
		od, _ := readAll(ctx, sess, names)
		if err := sess.LoadSymbols(ctx); err != nil {
			t.Fatalf("LoadSymbols: %v", err)
		}
		ref = append(ref, spreadReads(ctx, sess, names)...)
		sess.Close()
		var keep []string
		for _, n := range names {
			if stable(ref, n) && od[n] != ref[0][n] {
				keep = append(keep, n)
			}
		}
		t.Logf("FULL mismatch round %d: %d of %d still differ", round, len(keep), len(names))
		names = keep
	}
	return names
}

// spreadReads reads names three times at uneven gaps, so a periodic value
// cannot be caught at the same phase every time.
func spreadReads(ctx context.Context, sess *Session, names []string) []map[string]string {
	out := make([]map[string]string, 0, 3)
	for _, gap := range []time.Duration{37, 89, 151} {
		v, _ := readAll(ctx, sess, names)
		out = append(out, v)
		time.Sleep(gap * time.Millisecond)
	}
	return out
}

// stable: every read decoded n to the same value.
func stable(reads []map[string]string, n string) bool {
	for _, r := range reads {
		if r[n] == "" || r[n] != reads[0][n] {
			return false
		}
	}
	return true
}

// One subscription per datatype, on demand: each delivers a first sample with
// the same structure LoadSymbols reads.
func TestHardwareFullTable_Subscribe(t *testing.T) {
	ctx := context.Background()
	ref := fullConn(t)
	if err := ref.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	names := fullTableNames(ref)
	refVals, _ := readAll(ctx, ref, names)
	pick := map[string]string{}
	dtOf := map[string]string{}
	ref.cache.lock.Lock()
	for _, n := range names {
		s := ref.cache.symbols[symbolKey(n)]
		if _, ok := refVals[n]; !ok || s.Length == 0 || s.Length > 8192 {
			continue
		}
		if _, have := pick[typeKeyOf(s.DataType)]; !have {
			pick[typeKeyOf(s.DataType)] = n
			dtOf[n] = s.DataType
		}
	}
	ref.cache.lock.Unlock()
	ref.Close()
	if len(pick) == 0 {
		t.Fatalf("no decodable symbol to subscribe to (reference decoded %d of %d)", len(refVals), len(names))
	}

	od := fullConn(t)
	defer od.Close()
	cfgs := make([]NotificationConfig, 0, len(pick))
	for _, n := range pick {
		cfgs = append(cfgs, NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: 500 * time.Millisecond})
	}
	ch := make(chan *Update, 8*len(cfgs))
	results, err := od.AddSymbolNotifications(ctx, cfgs, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications(%d): %v", len(cfgs), err)
	}
	defer func() {
		for _, r := range results {
			_ = od.DeleteDeviceNotification(context.Background(), r.Handle)
		}
	}()
	want := map[string]string{}
	for i, r := range results {
		if r.Skipped != nil || r.Error != ReturnCodeNoErrors {
			t.Errorf("subscribe %s: Skipped=%v Error=%v", cfgs[i].SymbolName, r.Skipped, r.Error)
			continue
		}
		want[symbolKey(cfgs[i].SymbolName)] = cfgs[i].SymbolName
	}
	if len(want) == 0 {
		t.Fatalf("none of %d subscriptions registered", len(cfgs))
	}
	got := map[string]string{}
	deadline := time.After(15 * time.Second)
	for len(got) < len(want) {
		select {
		case u := <-ch:
			k := symbolKey(u.Variable)
			if _, ok := want[k]; ok {
				got[k] = u.Value
			}
		case <-deadline:
			for k, n := range want {
				if _, ok := got[k]; !ok {
					t.Errorf("no sample for %s", n)
				}
			}
			return
		}
	}
	for k, n := range want {
		if !sameShape(got[k], refVals[n], dtOf[n]) {
			t.Errorf("%s: sample %.100q, LoadSymbols read %.100q", n, got[k], refVals[n])
		}
	}
	t.Logf("FULLSUB %d datatypes subscribed on demand, all delivered", len(want))
}

// writeTargets lists the PLC's dedicated write-test variables.
func writeTargets(t *testing.T, sess *Session) []string {
	t.Helper()
	pattern := regexp.MustCompile(`(?i)^(GVL_WriteTest\.|\.)(n|f|b|s|e|d|dt|tod|t|ws|an|st)Write[A-Za-z0-9]*$`)
	sess.cache.lock.Lock()
	defer sess.cache.lock.Unlock()
	var out []string
	for _, s := range sess.cache.symbols {
		if s.Parent == nil && pattern.MatchString(s.FullName) && !strings.Contains(strings.ToLower(s.FullName), "echo") {
			out = append(out, s.FullName)
		}
	}
	sort.Strings(out)
	return out
}

var scalarWriteValues = map[string][2]string{
	"BOOL": {"true", "false"}, "SINT": {"-42", "100"}, "USINT": {"200", "100"}, "BYTE": {"170", "85"},
	"INT": {"1234", "-1234"}, "INT16": {"1234", "-1234"}, "UINT": {"50000", "30000"}, "UINT16": {"50000", "30000"},
	"WORD": {"43690", "21845"}, "DINT": {"100000", "-100000"}, "UDINT": {"3000000", "1000000"},
	"DWORD": {"2863311530", "1431655765"}, "LINT": {"-9000000000", "9000000000"}, "ULINT": {"9000000000", "1"},
	"LWORD": {"9000000000", "1"}, "REAL": {"3.5", "-1.25"}, "LREAL": {"2.718281828", "-1.5"},
	"STRING": {"go-ads write test", "alt"}, "WSTRING": {"go-ads wide test", "alt"},
	"TIME": {"01:23:45.678", "00:00:01"}, "DATE": {"2024-06-15", "2000-01-01"},
	"DT": {"2024-06-15 13:30:00", "2000-01-01 00:00:00"}, "DATE_AND_TIME": {"2024-06-15 13:30:00", "2000-01-01 00:00:00"},
	"TOD": {"13:45", "00:01"}, "TIME_OF_DAY": {"13:45", "00:01"},
}

// mutateJSON changes every number and bool in a JSON value, leaving strings.
func mutateJSON(v any) any {
	switch x := v.(type) {
	case map[string]any:
		for k, c := range x {
			x[k] = mutateJSON(c)
		}
		return x
	case float64:
		if x < 100 {
			return x + 1
		}
		return x - 1
	case bool:
		return !x
	default:
		return x
	}
}

// jsonApproxEqual compares two JSON values, numbers within a small tolerance.
func jsonApproxEqual(a any, b any) bool {
	switch x := a.(type) {
	case map[string]any:
		y, ok := b.(map[string]any)
		if !ok || len(x) != len(y) {
			return false
		}
		for k, v := range x {
			if !jsonApproxEqual(v, y[k]) {
				return false
			}
		}
		return true
	case float64:
		y, ok := b.(float64)
		return ok && math.Abs(x-y) <= 1e-4*math.Max(1, math.Abs(x))
	default:
		return fmt.Sprint(a) == fmt.Sprint(b)
	}
}

// The write path, with and without LoadSymbols: scalars in one batched
// WriteMultipleSymbols, structs and arrays as JSON round trips. Restored after.
func TestHardwareFullTable_Write(t *testing.T) {
	ctx := context.Background()
	probe := fullConn(t)
	if err := probe.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	targets := writeTargets(t, probe)
	if len(targets) == 0 {
		t.Skip("no write-test variables on this PLC")
	}
	kind := map[string]string{}
	probe.cache.lock.Lock()
	for _, n := range targets {
		s := probe.cache.symbols[symbolKey(n)]
		kind[n] = s.DataType
		if len(s.Children) > 0 {
			kind[n] = "COMPOSITE"
		}
	}
	probe.cache.lock.Unlock()

	// Originals, saved and restored through raw handles so no session cache is involved.
	c := probe.client.Load()
	type saved struct {
		h    uint32
		data []byte
	}
	orig := map[string]saved{}
	for _, n := range targets {
		h, err := c.GetHandleByName(ctx, n)
		if err != nil {
			t.Fatalf("handle %s: %v", n, err)
		}
		data, err := c.Read(ctx, uint32(GroupSymbolValueByHandle), h, symbolLength(t, c, n))
		if err != nil {
			t.Fatalf("save %s: %v", n, err)
		}
		orig[n] = saved{h, data}
	}
	probe.Close() // the PLC keeps one connection per client address
	defer func() {
		rs := fullConn(t)
		defer rs.Close()
		rc := rs.client.Load()
		for n, o := range orig {
			if err := rc.Write(context.Background(), uint32(GroupSymbolValueByHandle), o.h, o.data); err != nil {
				t.Errorf("restore %s FAILED, PLC keeps the test value: %v", n, err)
			}
			b := make([]byte, 4)
			binary.LittleEndian.PutUint32(b, o.h)
			_ = rc.Write(context.Background(), uint32(GroupSymbolReleaseHandle), 0, b)
		}
	}()

	for _, mode := range []string{"ondemand", "loadsymbols"} {
		t.Run(mode, func(t *testing.T) {
			sess := fullConn(t)
			defer sess.Close()
			if mode == "loadsymbols" {
				if err := sess.LoadSymbols(ctx); err != nil {
					t.Fatalf("LoadSymbols: %v", err)
				}
			}
			cur, _ := readAll(ctx, sess, targets)
			scalars := map[string]string{}
			var skipped []string
			for _, n := range targets {
				vals, ok := scalarWriteValues[kind[n]]
				switch {
				case kind[n] == "COMPOSITE":
				case strings.HasPrefix(kind[n], "E_"):
					scalars[n] = "2"
					if cur[n] == "2" {
						scalars[n] = "1"
					}
				case ok:
					scalars[n] = vals[0]
					if valuesApproxEqual(vals[0], cur[n], "") {
						scalars[n] = vals[1]
					}
				default:
					skipped = append(skipped, n+" ("+kind[n]+")")
				}
			}
			codes, err := sess.WriteMultipleSymbols(ctx, scalars)
			requireBatchOK(t, "WriteMultipleSymbols", err)
			for n, code := range codes {
				if code != ReturnCodeNoErrors {
					t.Errorf("write %s: 0x%X", n, uint32(code))
				}
			}
			back, _ := readAll(ctx, sess, targets)
			for n, want := range scalars {
				if !valuesApproxEqual(want, back[n], "") {
					t.Errorf("%s (%s): wrote %q, read back %q", n, kind[n], want, back[n])
				}
			}
			for _, n := range targets {
				if kind[n] != "COMPOSITE" {
					continue
				}
				var v any
				if err := json.Unmarshal([]byte(cur[n]), &v); err != nil {
					t.Errorf("%s: current value %q is not JSON: %v", n, cur[n], err)
					continue
				}
				want := mutateJSON(v)
				body, _ := json.Marshal(want)
				if err := sess.WriteToSymbol(ctx, n, string(body)); err != nil {
					t.Errorf("write %s as JSON: %v", n, err)
					continue
				}
				got, gerr := readAll(ctx, sess, []string{n})
				var gv any
				if gerr[n] != "" || json.Unmarshal([]byte(got[n]), &gv) != nil || !jsonApproxEqual(want, gv) {
					t.Errorf("%s: wrote %.160s, read back %.160s %s", n, body, got[n], gerr[n])
				}
			}
			t.Logf("FULLWRITE %s: %d scalars, %d composites written and read back; no test value for %v",
				mode, len(scalars), len(targets)-len(scalars)-len(skipped), skipped)
		})
	}
}
