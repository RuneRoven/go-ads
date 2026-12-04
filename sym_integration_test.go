//go:build integration

package ads

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strings"
	"testing"
	"time"
)

// jsonShape lists every key path in a JSON value, so two reads of a live
// struct can be compared by structure even when the values have moved.
func jsonShape(s string) []string {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return []string{"<not JSON: " + s + ">"}
	}
	var out []string
	var walk func(prefix string, v any)
	walk = func(prefix string, v any) {
		m, ok := v.(map[string]any)
		if !ok {
			out = append(out, prefix)
			return
		}
		for k, child := range m {
			walk(prefix+"."+k, child)
		}
	}
	walk("", v)
	sort.Strings(out)
	return out
}

// onDemandNames: the struct, deep struct and enum from the env file, plus one
// long-name array element whose members are static (ADS_BATCH_STATIC_STRUCT).
func onDemandNames(t *testing.T) []string {
	t.Helper()
	var names []string
	for _, k := range []string{"ADS_READ_STRUCT", "ADS_READ_DEEP_STRUCT", "ADS_READ_ENUM", "ADS_BATCH_STATIC_STRUCT"} {
		if v := os.Getenv(k); v != "" {
			names = append(names, v)
		}
	}
	if len(names) == 0 {
		t.Skip("no ADS_READ_STRUCT / ADS_READ_DEEP_STRUCT / ADS_READ_ENUM / ADS_BATCH_STATIC_STRUCT set")
	}
	return names
}

// Whole structs, nested structs, arrays of structs and enums read without
// LoadSymbols decode to the same structure as with it.
func TestHardwareOnDemandTypes_Read(t *testing.T) {
	names := onDemandNames(t)
	ctx := context.Background()
	ref := setupConnection(t)
	if err := ref.LoadSymbols(ctx); err != nil {
		t.Fatalf("LoadSymbols: %v", err)
	}
	want, err := ref.ReadMultipleSymbols(ctx, names)
	requireBatchOK(t, "reference read with LoadSymbols", err)
	ref.Close()

	sess := setupConnection(t)
	defer sess.Close()
	t0 := time.Now()
	got, err := sess.ReadMultipleSymbols(ctx, names)
	dur := time.Since(t0)
	requireBatchOK(t, "read without LoadSymbols", err)
	for _, n := range names {
		g, w := jsonShape(got[n]), jsonShape(want[n])
		if strings.Join(g, ",") != strings.Join(w, ",") {
			t.Errorf("%s: structure without LoadSymbols %v, with LoadSymbols %v", n, g, w)
		}
		if n == os.Getenv("ADS_BATCH_STATIC_STRUCT") && got[n] != want[n] {
			t.Errorf("%s: static struct reads %s without LoadSymbols, %s with", n, got[n], want[n])
		}
	}
	sess.cache.lock.Lock()
	types := len(sess.cache.datatypes)
	sess.cache.lock.Unlock()
	t.Logf("ONDEMAND read %d names in %s without LoadSymbols, fetched %d types", len(names), dur.Round(time.Millisecond), types)
}

// A whole struct subscribed without LoadSymbols delivers decoded samples.
func TestHardwareOnDemandTypes_Subscribe(t *testing.T) {
	name := os.Getenv("ADS_READ_STRUCT")
	if name == "" {
		t.Skip("ADS_READ_STRUCT not set")
	}
	sess := setupConnection(t)
	defer sess.Close()
	ch := make(chan *Update, 16)
	h, err := sess.AddSymbolNotification(context.Background(), name, 100*time.Millisecond, 100*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe %s without LoadSymbols: %v", name, err)
	}
	defer func() { _ = sess.DeleteDeviceNotification(context.Background(), h) }()
	select {
	case u := <-ch:
		if shape := jsonShape(u.Value); len(shape) < 2 {
			t.Errorf("first sample of %s is %q, want a decoded struct", name, u.Value)
		}
		t.Logf("ONDEMAND subscribe %s first sample: %s", name, fmt.Sprintf("%.120s", u.Value))
	case <-time.After(10 * time.Second):
		t.Fatalf("no sample for %s within 10s", name)
	}
}

// Needs on the PLC (GVL on TC3, global list on TC2), static values:
//	aNegBound : ARRAY[-2..2] OF DINT       := -200, -100, 0, 100, 200

//	aMultiDim : ARRAY[0..1, 0..2] OF INT   := 11, 12, 13, 21, 22, 23
//	aNegMulti : ARRAY[-1..0, 1..2] OF INT  := -11, -12, 1, 2

// boundPrefix returns the symbol prefix: "." on port 801 (TC2), else "GVL.".
func boundPrefix() string {
	if os.Getenv("ADS_TARGET_PORT") == "801" {
		return "."
	}
	return "GVL."
}

var boundWant = map[string]map[string]float64{
	"aNegBound": {"[-2]": -200, "[-1]": -100, "[0]": 0, "[1]": 100, "[2]": 200},
	"aMultiDim": {"[0,0]": 11, "[0,1]": 12, "[0,2]": 13, "[1,0]": 21, "[1,1]": 22, "[1,2]": 23},
	"aNegMulti": {"[-1,1]": -11, "[-1,2]": -12, "[0,1]": 1, "[0,2]": 2},
}

// flattenJSON maps each leaf of a JSON value to its index path, quotes dropped.
func flattenJSON(s string) (map[string]float64, error) {
	var v any
	if err := json.Unmarshal([]byte(s), &v); err != nil {
		return nil, err
	}
	out := map[string]float64{}
	var walk func(path string, v any)
	walk = func(path string, v any) {
		switch x := v.(type) {
		case map[string]any:
			for k, c := range x {
				walk(path+strings.Trim(k, `"`), c)
			}
		case float64:
			out[path] = x
		default:
			out[path+"<?>"] = 0
		}
	}
	walk("", v)
	return out, nil
}

// Negative lower bounds and multi-dimensional arrays decode to the exact
// values, with and without LoadSymbols, whole and per element.
func TestHardwareArrayBounds_Values(t *testing.T) {
	ctx := context.Background()
	pre := boundPrefix()
	for _, mode := range []string{"ondemand", "loadsymbols"} {
		t.Run(mode, func(t *testing.T) {
			sess := setupConnection(t)
			defer sess.Close()
			if mode == "loadsymbols" {
				if err := sess.LoadSymbols(ctx); err != nil {
					t.Fatalf("LoadSymbols: %v", err)
				}
			}
			names := make([]string, 0, len(boundWant))
			for n := range boundWant {
				names = append(names, pre+n)
			}
			got, err := sess.ReadMultipleSymbols(ctx, names)
			requireBatchOK(t, "read whole arrays", err)
			for n, want := range boundWant {
				flat, err := flattenJSON(got[pre+n])
				if err != nil {
					t.Errorf("%s: %q is not JSON: %v", n, got[pre+n], err)
					continue
				}
				if fmt.Sprint(flat) != fmt.Sprint(want) {
					t.Errorf("%s: read %v, want %v", n, flat, want)
				}
			}

			elems := map[string]string{
				pre + "aNegBound[-2]":   "-200",
				pre + "aNegBound[2]":    "200",
				pre + "aMultiDim[1,2]":  "23",
				pre + "aMultiDim[0,1]":  "12",
				pre + "aNegMulti[-1,2]": "-12",
				pre + "aNegMulti[0,1]":  "1",
			}
			en := make([]string, 0, len(elems))
			for n := range elems {
				en = append(en, n)
			}
			ev, err := sess.ReadMultipleSymbols(ctx, en)
			requireBatchOK(t, "read elements by PLC name", err)
			for n, want := range elems {
				if ev[n] != want {
					t.Errorf("%s: read %q, want %q", n, ev[n], want)
				}
			}

			// Every element name the session lists must resolve on the PLC.
			var listed []string
			sess.cache.lock.Lock()
			for n := range boundWant {
				if s := sess.cache.symbols[symbolKey(pre+n)]; s != nil {
					for _, c := range s.Children {
						listed = append(listed, c.FullName)
					}
				}
			}
			sess.cache.lock.Unlock()
			lv, err := sess.ReadMultipleSymbols(ctx, listed)
			requireBatchOK(t, "read listed element names", err)
			if len(lv) != 15 {
				t.Errorf("read %d listed elements, want 15: %v", len(lv), lv)
			}
		})
	}
}

// A subscription to a negative-bound 2-D array delivers the exact values.
func TestHardwareArrayBounds_Subscribe(t *testing.T) {
	name := boundPrefix() + "aNegMulti"
	sess := setupConnection(t)
	defer sess.Close()
	ch := make(chan *Update, 4)
	h, err := sess.AddSymbolNotification(context.Background(), name, 100*time.Millisecond, 100*time.Millisecond, TransModeServerCycle, ch)
	if err != nil {
		t.Fatalf("subscribe %s: %v", name, err)
	}
	defer func() { _ = sess.DeleteDeviceNotification(context.Background(), h) }()
	select {
	case u := <-ch:
		flat, err := flattenJSON(u.Value)
		if err != nil || fmt.Sprint(flat) != fmt.Sprint(boundWant["aNegMulti"]) {
			t.Errorf("first sample %q (%v), want %v", u.Value, err, boundWant["aNegMulti"])
		}
	case <-time.After(10 * time.Second):
		t.Fatalf("no sample for %s within 10s", name)
	}
}

// TestBrowseAllSymbols loads all symbols slowly (chunked) and writes a .var file listing every
// symbol with its type, size, group and offset. Run per PLC after sourcing .env.integration, with
// -tags integration -run TestBrowseAllSymbols -timeout 60s.
// Validates: R-CACHE-001, R-VIEW-005.
func TestBrowseAllSymbols(t *testing.T) {
	conn := browseSetupConnection(t)

	ip := getEnvOrDefault("ADS_PLC_IP", "192.168.0.1")

	// Load all symbols + datatypes slowly to avoid disrupting PLC real-time tasks.
	err := conn.LoadSymbolsSlow(context.Background(), SlowDiscoveryConfig{
		ChunkSize:  4096,
		ChunkDelay: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("LoadSymbolsSlow failed: %v", err)
	}

	symbols, err := conn.ListSymbols()
	if err != nil {
		t.Fatalf("ListSymbols failed: %v", err)
	}

	t.Logf("Loaded %d symbols from %s", len(symbols), ip)

	// Get device info for the header.
	info, err := conn.client.Load().ReadDeviceInfo(context.Background())
	if err != nil {
		t.Fatalf("ReadDeviceInfo failed: %v", err)
	}

	// Collect and sort symbol names for deterministic output.
	names := make([]string, 0, len(symbols))
	for name := range symbols {
		names = append(names, name)
	}
	sort.Strings(names)

	// Build .var file content.
	var buf strings.Builder
	fmt.Fprintf(&buf, "(* symbol dump from %s — %s v%d.%d.%d *)\n",
		ip, info.DeviceName, info.Major, info.Minor, info.Version)
	fmt.Fprintf(&buf, "(* %d symbols, generated %s *)\n\n",
		len(symbols), time.Now().Format("2006-01-02 15:04:05"))

	// Header line
	fmt.Fprintf(&buf, "%-60s %-20s %6s  %10s  %10s  %s\n",
		"Name", "DataType", "Size", "Group", "Offset", "Comment")
	buf.WriteString(strings.Repeat("-", 120) + "\n")

	for _, name := range names {
		sym := symbols[name]
		comment := ""
		if sym.Comment != "" {
			comment = sym.Comment
		}
		fmt.Fprintf(&buf, "%-60s %-20s %6d  0x%08X  0x%08X  %s\n",
			sym.FullName, sym.DataType, sym.Length, sym.Group, sym.Offset, comment)
	}

	filename := fmt.Sprintf("plc_%s.var", strings.ReplaceAll(ip, ".", "_"))
	err = os.WriteFile(filename, []byte(buf.String()), 0o600)
	if err != nil {
		t.Fatalf("failed to write %s: %v", filename, err)
	}

	t.Logf("Wrote %s (%d symbols)", filename, len(symbols))
}

func browseSetupConnection(t *testing.T) *Session {
	t.Helper()
	return setupConnectionWithDefaults(t, connDefaults{
		ip:        "192.168.0.1",
		targetAMS: "5.0.0.1.1.1",
		routeName: "go-ads-browse",
	})
}
