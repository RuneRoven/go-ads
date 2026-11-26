package ads

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"time"
)

const (
	// taskCountersGroup is the index group each task answers on its own ADS port
	// with the counters TwinCAT XAE shows on the task's Online tab.
	taskCountersGroup = 0xF200
	// taskCountersOffset holds cycles, CPU time and total time, 4 bytes each.
	taskCountersOffset = 0x000
	// taskExceedOffset holds the exceed counter, 4 bytes.
	taskExceedOffset = 0x100
	// maxPLCTasks bounds the walk over TwinCAT_SystemInfoVarList._TaskInfo.
	maxPLCTasks = 16
)

// errTaskStatsUnsupported means the PLC answered neither with a task table nor
// on the ports where a TwinCAT 2 runtime's tasks answer.
var errTaskStatsUnsupported = errors.New("the PLC exposes no task statistics")

// taskStat is one PLC task's counters as the real-time system keeps them, read
// from the task's own ADS port: what the task's Online tab in TwinCAT XAE shows.
// Cycles, CPU and Total are free-running 32-bit counters that wrap; compare two
// snapshots with loadSince rather than reading them as absolute values.
type taskStat struct {
	Index     int // 1-based, as TwinCAT_SystemInfoVarList._TaskInfo
	Name      string
	Port      uint16 // the task's own ADS port
	CycleTime time.Duration
	Cycles    uint32 // cycles run
	CPU       uint32 // CPU time spent in the task, in 100 ns ticks
	Total     uint32 // time from start to end of each cycle including preemption, in 100 ns ticks
	Exceeded  uint32 // cycles that overran the cycle time: XAE's exceed counter
	ReadAt    time.Time
}

// decodeCounters fills Cycles, CPU and Total from the 16-byte counter block.
func (s *taskStat) decodeCounters(b []byte) error {
	if len(b) < 12 {
		return fmt.Errorf("task counters: %d bytes, want at least 12", len(b))
	}
	s.Cycles = binary.LittleEndian.Uint32(b[0:])
	s.CPU = binary.LittleEndian.Uint32(b[4:])
	s.Total = binary.LittleEndian.Uint32(b[8:])
	return nil
}

// loadSince returns the share of the cycle time the task spent computing between
// prev and s, two snapshots of the same task taken less than a few minutes apart
// (the CPU counter wraps after 2^32 ticks). ok is false when no cycle ran.
// Where the cycle time is unknown (TwinCAT 2) it is measured from the read
// times; where the PLC reports no CPU time (TwinCAT 2.10) the total time is
// used, which includes interruptions and so overstates the load.
func (s taskStat) loadSince(prev taskStat) (load float64, ok bool) {
	cycles := s.Cycles - prev.Cycles // unsigned subtraction survives one wrap
	if cycles == 0 {
		return 0, false
	}
	cycle := s.CycleTime
	if cycle <= 0 {
		cycle = s.ReadAt.Sub(prev.ReadAt) / time.Duration(cycles)
	}
	if cycle <= 0 {
		return 0, false
	}
	ticks := s.CPU - prev.CPU
	if ticks == 0 {
		ticks = s.Total - prev.Total
	}
	busy := time.Duration(ticks) * 100 * time.Nanosecond
	return float64(busy) / (float64(cycles) * float64(cycle)), true
}

// taskStat reads every PLC task's counters: two small reads per task on its own
// ADS port, plus the task table on the first call per connection. On TwinCAT 2,
// which has no task table, the tasks are found on the runtime's port + 1, + 2, ...
// and carry no name or cycle time.
func (sess *Session) readTaskStats(ctx context.Context) ([]taskStat, error) {
	if err := sess.requireClient(); err != nil {
		return nil, err
	}
	c := sess.client.Load()
	sess.plcTasksMu.Lock()
	sess.plcTasksFor(c)
	var stats []taskStat
	for i := 1; i <= maxPLCTasks; i++ {
		t, err := sess.taskAt(ctx, c, i)
		if err != nil {
			sess.plcTasksMu.Unlock()
			return nil, fmt.Errorf("task table entry %d: %w", i, err)
		}
		if !t.exists {
			break
		}
		if t.port != 0 {
			stats = append(stats, taskStat{Index: i, Name: t.name, Port: t.port, CycleTime: t.cycle})
		}
	}
	sess.plcTasksMu.Unlock()
	if len(stats) == 0 {
		stats = twinCAT2Tasks(ctx, c)
	}
	if len(stats) == 0 {
		return nil, errTaskStatsUnsupported
	}
	for i := range stats {
		s := &stats[i]
		b, err := c.readOnPort(ctx, s.Port, taskCountersGroup, taskCountersOffset, 16)
		if err != nil {
			return nil, fmt.Errorf("task %q counters on port %d: %w", s.Name, s.Port, err)
		}
		if err := s.decodeCounters(b); err != nil {
			return nil, fmt.Errorf("task %q on port %d: %w", s.Name, s.Port, err)
		}
		s.ReadAt = time.Now()
		e, err := c.readOnPort(ctx, s.Port, taskCountersGroup, taskExceedOffset, 4)
		if err != nil {
			return nil, fmt.Errorf("task %q exceed counter on port %d: %w", s.Name, s.Port, err)
		}
		if len(e) < 4 {
			return nil, fmt.Errorf("task %q exceed counter on port %d: %d bytes, want 4", s.Name, s.Port, len(e))
		}
		s.Exceeded = binary.LittleEndian.Uint32(e)
	}
	return stats, nil
}

// twinCAT2Tasks finds the tasks of a TwinCAT 2 runtime, which has no task table:
// its Task 0, 1, ... answer on the runtime's port + 1, + 2, ... Cycle times are
// unknown there; loadSince measures them instead.
func twinCAT2Tasks(ctx context.Context, c *Client) []taskStat {
	var stats []taskStat
	for i := 1; i <= maxPLCTasks; i++ {
		port := c.target.Port + uint16(i)
		if _, err := c.readOnPort(ctx, port, taskCountersGroup, taskCountersOffset, 16); err != nil {
			break
		}
		// Named as the TwinCAT 2 System Manager lists them: Task 0 is on port + 1.
		stats = append(stats, taskStat{Index: i, Name: fmt.Sprintf("Task %d", i-1), Port: port})
	}
	return stats
}

// readOnPort is Read addressed to another ADS port of the same target, such as a
// task's own port.
func (c *Client) readOnPort(ctx context.Context, port uint16, group, offset, length uint32) ([]byte, error) {
	target := c.target
	target.Port = port
	return c.readOn(ctx, target, group, offset, length)
}

// taskLoadWarn is the share of its cycle a task may use before the monitor warns.
const taskLoadWarn = 0.8

// checkTasks warns when the real-time CPU load nears its limit, compares fresh
// task statistics with prev for overruns and high load, and returns them for the
// next check. Each warning is once per connection; later episodes go to Debug.
func (sess *Session) checkTasks(prev map[int]taskStat) map[int]taskStat {
	ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), 10*time.Second)
	defer cancel()
	if u, err := sess.readCPULoad(ctx); err == nil && u.nearLimit() {
		level := slog.LevelDebug
		if sess.warnOncePerConnection("cpuLimit") {
			level = slog.LevelWarn
		}
		logCode(ctx, sess.logger, level, CodeRuntimeCPUNearLimit, nil, "PLC real-time CPU load is near its configured limit", "cpu", fmt.Sprintf("%d%%", u.Percent), "limit", fmt.Sprintf("%d%%", u.Limit))
	}
	stats, err := sess.readTaskStats(ctx)
	if err != nil {
		sess.logger.Debug("task monitor: no task statistics", "error", err)
		return prev
	}
	next := make(map[int]taskStat, len(stats))
	for _, s := range stats {
		next[s.Index] = s
		p, seen := prev[s.Index]
		if !seen || p.Port != s.Port {
			continue
		}
		load, measured := s.loadSince(p)
		sess.logger.Debug("task monitor", "task", s.Name, "load", load, "exceeded", s.Exceeded)
		if overruns := s.Exceeded - p.Exceeded; s.Exceeded > p.Exceeded {
			level := slog.LevelDebug
			if sess.warnOncePerConnection("taskExceed:" + s.Name) {
				level = slog.LevelWarn
			}
			logCode(ctx, sess.logger, level, CodeRuntimeTaskOverrun, nil, "PLC task overran its cycle", "task", s.Name, "overruns", overruns, "total", s.Exceeded, "cycleTime", s.CycleTime, "detail", "the task did not finish within its cycle; on the PLC's first task this also delays notifications")
		}
		if measured && load > taskLoadWarn {
			level := slog.LevelDebug
			if sess.warnOncePerConnection("taskLoad:" + s.Name) {
				level = slog.LevelWarn
			}
			logCode(ctx, sess.logger, level, CodeRuntimeTaskLoadHigh, nil, "PLC task uses most of its cycle", "task", s.Name, "load", fmt.Sprintf("%.0f%%", 100*load), "cycleTime", s.CycleTime)
		}
	}
	return next
}

const (
	// realtimePort is the ADS port of the TwinCAT real-time system.
	realtimePort = 200
	// realtimeGroup with cpuUsageOffset and cpuLimitOffset answers what
	// TC_CpuUsage and the real-time settings show, on TwinCAT 2 and 3.
	realtimeGroup  = 1
	cpuUsageOffset = 6
	cpuLimitOffset = 7
	// cpuNearLimit is the share of the configured CPU limit the monitor warns at.
	cpuNearLimit = 0.9
)

// cpuLoad is the real-time CPU load as TwinCAT reports it, the value of the
// TC_CpuUsage function block, and the CPU limit configured for the real-time
// system, both in percent.
type cpuLoad struct {
	Percent uint32
	Limit   uint32
}

func (u cpuLoad) nearLimit() bool {
	return u.Limit > 0 && float64(u.Percent) >= cpuNearLimit*float64(u.Limit)
}

// cpuLoad reads the real-time CPU load and its configured limit from the
// real-time port (200): two small reads, on TwinCAT 2 and 3.
func (sess *Session) readCPULoad(ctx context.Context) (cpuLoad, error) {
	if err := sess.requireClient(); err != nil {
		return cpuLoad{}, err
	}
	c := sess.client.Load()
	var u cpuLoad
	for _, f := range []struct {
		offset uint32
		dst    *uint32
	}{{cpuUsageOffset, &u.Percent}, {cpuLimitOffset, &u.Limit}} {
		b, err := c.readOnPort(ctx, realtimePort, realtimeGroup, f.offset, 4)
		if err != nil {
			return cpuLoad{}, fmt.Errorf("real-time CPU usage (offset %d): %w", f.offset, err)
		}
		if len(b) < 4 {
			return cpuLoad{}, fmt.Errorf("real-time CPU usage (offset %d): %d bytes", f.offset, len(b))
		}
		*f.dst = binary.LittleEndian.Uint32(b)
	}
	return u, nil
}
