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
