//go:build integration

package ads

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

// Every task reports a port and counters that advance with its cycle; on
// TwinCAT 3 also its name and cycle time, which TwinCAT 2 does not expose.
func TestHardwareTaskStats(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	ctx := context.Background()
	first, err := sess.readTaskStats(ctx)
	if errors.Is(err, errTaskStatsUnsupported) {
		t.Logf("TASKSTATS not supported on this PLC: %v", err)
		return
	}
	if err != nil {
		t.Fatalf("taskStat: %v", err)
	}
	const wait = 5 * time.Second
	time.Sleep(wait)
	second, err := sess.readTaskStats(ctx)
	if err != nil {
		t.Fatalf("taskStat again: %v", err)
	}
	if len(second) != len(first) {
		t.Fatalf("%d tasks, then %d", len(first), len(second))
	}
	for i, s := range second {
		p := first[i]
		if s.Name == "" || s.Port == 0 {
			t.Errorf("task %d incomplete: %+v", s.Index, s)
			continue
		}
		cycles := float64(s.Cycles - p.Cycles)
		load, ok := s.loadSince(p)
		t.Logf("TASKSTATS %s port=%d cycle=%s cycles=%d load=%.1f%% exceeded=%d", s.Name, s.Port, s.CycleTime, s.Cycles-p.Cycles, 100*load, s.Exceeded)
		if s.CycleTime > 0 {
			want := float64(wait) / float64(s.CycleTime)
			if cycles < 0.8*want || cycles > 1.3*want {
				t.Errorf("%s ran %.0f cycles in %s, want about %.0f", s.Name, cycles, wait, want)
			}
		} else if cycles == 0 {
			t.Errorf("%s ran no cycle in %s", s.Name, wait)
		}
		if !ok || load <= 0 || load > 1 {
			t.Errorf("%s load %.3f (measured %v), want between 0 and 1", s.Name, load, ok)
		}
	}
}

// The real-time CPU load reads on TwinCAT 2 and 3 and agrees with the PLC's own
// TC_CpuUsage where the PLC program publishes it.
func TestHardwareCPUUsage(t *testing.T) {
	sess := setupConnection(t)
	defer sess.Close()
	ctx := context.Background()
	u, err := sess.readCPULoad(ctx)
	if err != nil {
		t.Fatalf("cpuLoad: %v", err)
	}
	t.Logf("CPUUSAGE %d%% of a %d%% limit", u.Percent, u.Limit)
	if u.Percent > 100 || u.Limit == 0 || u.Limit > 100 {
		t.Errorf("implausible %+v", u)
	}
	ref, err := sess.ReadFromSymbol(ctx, "PRG_Load.nCpuUsagePct")
	if err != nil {
		t.Logf("no PLC reference: %v", err)
		return
	}
	var want int
	fmt.Sscan(ref, &want)
	if d := int(u.Percent) - want; d < -10 || d > 10 {
		t.Errorf("cpuLoad %d%%, the PLC's TC_CpuUsage %d%%", u.Percent, want)
	}
}
