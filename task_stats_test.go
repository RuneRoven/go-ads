package ads

import (
	"encoding/binary"
	"testing"
	"time"
)

func TestDecodeTaskCounters(t *testing.T) {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint32(b[0:], 10098)
	binary.LittleEndian.PutUint32(b[4:], 54888995)
	binary.LittleEndian.PutUint32(b[8:], 54822468)
	s := TaskStats{}
	if err := s.decodeCounters(b); err != nil {
		t.Fatal(err)
	}
	if s.Cycles != 10098 || s.CPU != 54888995 || s.Total != 54822468 {
		t.Errorf("decoded %+v", s)
	}
	if err := s.decodeCounters(b[:8]); err == nil {
		t.Error("a short reply decoded without an error")
	}
}

func TestTaskStatsLoadSince(t *testing.T) {
	cases := []struct {
		name       string
		prev, cur  TaskStats
		want       float64
		wantResult bool
	}{
		{
			name: "half the cycle",
			prev: TaskStats{CycleTime: time.Millisecond, Cycles: 1000, CPU: 0},
			cur:  TaskStats{CycleTime: time.Millisecond, Cycles: 2000, CPU: 5_000_000}, // 1000 cycles x 0.5 ms
			want: 0.5, wantResult: true,
		},
		{
			name: "counters wrapped",
			prev: TaskStats{CycleTime: time.Millisecond, Cycles: 4294967000, CPU: 4294967000},
			cur:  TaskStats{CycleTime: time.Millisecond, Cycles: 704, CPU: 2_499_704}, // 1000 cycles, 2.5 M ticks
			want: 0.25, wantResult: true,
		},
		{
			name: "no cycle ran",
			prev: TaskStats{CycleTime: time.Millisecond, Cycles: 5},
			cur:  TaskStats{CycleTime: time.Millisecond, Cycles: 5},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.cur.LoadSince(tc.prev)
			if ok != tc.wantResult || (ok && (got < tc.want-1e-9 || got > tc.want+1e-9)) {
				t.Errorf("LoadSince = %v, %v; want %v, %v", got, ok, tc.want, tc.wantResult)
			}
		})
	}
}

func TestCPUUsageNearLimit(t *testing.T) {
	cases := []struct {
		u    CPUUsage
		want bool
	}{
		{CPUUsage{Percent: 40, Limit: 100}, false},
		{CPUUsage{Percent: 91, Limit: 100}, true},
		{CPUUsage{Percent: 72, Limit: 80}, true},
		{CPUUsage{Percent: 71, Limit: 80}, false},
		{CPUUsage{Percent: 50, Limit: 0}, false}, // no limit reported
	}
	for _, tc := range cases {
		if got := tc.u.nearLimit(); got != tc.want {
			t.Errorf("%+v nearLimit = %v, want %v", tc.u, got, tc.want)
		}
	}
}

func TestTaskStatsLoadSince_TwinCAT2Fallbacks(t *testing.T) {
	t0 := time.Unix(1000, 0)
	cases := []struct {
		name      string
		prev, cur TaskStats
		want      float64
	}{
		{
			name: "cycle time measured from the read times",
			prev: TaskStats{Cycles: 0, CPU: 0, ReadAt: t0},
			cur:  TaskStats{Cycles: 1000, CPU: 2_000_000, ReadAt: t0.Add(time.Second)}, // 1 ms cycles, 0.2 ms each
			want: 0.2,
		},
		{
			name: "no CPU time reported, total time instead",
			prev: TaskStats{CycleTime: time.Millisecond, Cycles: 0, ReadAt: t0},
			cur:  TaskStats{CycleTime: time.Millisecond, Cycles: 1000, Total: 3_000_000, ReadAt: t0.Add(time.Second)},
			want: 0.3,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.cur.LoadSince(tc.prev)
			if !ok || got < tc.want-1e-9 || got > tc.want+1e-9 {
				t.Errorf("LoadSince = %v, %v; want %v", got, ok, tc.want)
			}
		})
	}
}
