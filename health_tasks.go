package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"regexp"
	"slices"
	"strconv"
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

// taskStat is one PLC task's counters, read from the task's own ADS port. Cycles, CPU and
// Total are free-running 32-bit counters that wrap; compare snapshots with loadSince.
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
		return newError(CodeFrameMalformed, "", fmt.Errorf("task counters: %d bytes, want at least 12", len(b)))
	}
	s.Cycles = binary.LittleEndian.Uint32(b[0:])
	s.CPU = binary.LittleEndian.Uint32(b[4:])
	s.Total = binary.LittleEndian.Uint32(b[8:])
	return nil
}

// loadSince returns the share of cycle time spent computing between snapshots; ok is false if
// no cycle ran. Unknown cycle time (TC2) is measured; no CPU time (TC2.10) uses total, overstating.
func (s *taskStat) loadSince(prev taskStat) (float64, bool) {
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

// readTaskStats reads two small counters per task on its own ADS port, plus the task table
// on the first call per connection. TwinCAT 2 has none: tasks are on port + 1, + 2, ..., unnamed.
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
			return nil, coded(CodeRuntimeTaskStatsFailed, "readTaskStats", fmt.Errorf("task table entry %d: %w", i, err))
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
			return nil, coded(CodeRuntimeTaskStatsFailed, "readTaskStats", fmt.Errorf("task %q counters on port %d: %w", s.Name, s.Port, err))
		}
		if decErr := s.decodeCounters(b); decErr != nil {
			return nil, coded(CodeRuntimeTaskStatsFailed, "readTaskStats", fmt.Errorf("task %q on port %d: %w", s.Name, s.Port, decErr))
		}
		s.ReadAt = time.Now()
		e, err := c.readOnPort(ctx, s.Port, taskCountersGroup, taskExceedOffset, 4)
		if err != nil {
			return nil, coded(CodeRuntimeTaskStatsFailed, "readTaskStats", fmt.Errorf("task %q exceed counter on port %d: %w", s.Name, s.Port, err))
		}
		if len(e) < 4 {
			return nil, newError(CodeFrameMalformed, "", fmt.Errorf("task %q exceed counter on port %d: %d bytes, want 4", s.Name, s.Port, len(e)))
		}
		s.Exceeded = binary.LittleEndian.Uint32(e)
	}
	return stats, nil
}

// firstTaskCycles reads the first task's cycle counter, which restarts with the
// runtime. TwinCAT 2 has no task table; its first task is on the runtime port + 1.
func (sess *Session) firstTaskCycles(ctx context.Context, c *Client) (uint32, bool) {
	sess.plcTasksMu.Lock()
	sess.plcTasksFor(c)
	if sess.plcTasks.noCounter {
		sess.plcTasksMu.Unlock()
		return 0, false
	}
	t, err := sess.taskAt(ctx, c, 1)
	sess.plcTasksMu.Unlock()
	if err != nil {
		return 0, false
	}
	port := t.port
	if !t.exists || port == 0 {
		port = c.target.Port + 1
	}
	b, err := c.readOnPort(ctx, port, taskCountersGroup, taskCountersOffset, 16)
	if err != nil || len(b) < 4 {
		if isDeviceAnswer(err) {
			sess.plcTasksMu.Lock()
			sess.plcTasks.noCounter = sess.plcTasks.client == c
			sess.plcTasksMu.Unlock()
		}
		return 0, false
	}
	return binary.LittleEndian.Uint32(b), true
}

// twinCAT2Tasks finds TwinCAT 2 tasks (no task table) on the runtime's port + 1, + 2, ...
// Cycle times are unknown there; loadSince measures them.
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
func (c *Client) readOnPort(ctx context.Context, port uint16, group uint32, offset uint32, length uint32) ([]byte, error) {
	target := c.target
	target.Port = port
	return c.readOn(ctx, target, group, offset, length)
}

// taskLoadWarn is the share of its cycle a task may use before the monitor warns.
const taskLoadWarn = 0.8

// checkTasks warns on CPU load near its limit, task overruns and high load versus prev,
// and returns fresh stats. Each warning is once per connection; later ones go to Debug.
func (sess *Session) checkTasks(prev map[int]taskStat) map[int]taskStat {
	ctx, cancel := context.WithTimeout(sess.currentLifecycleCtx(), 10*time.Second)
	defer cancel()
	if u, err := sess.readCPULoad(ctx); err == nil && u.nearLimit() {
		level := slog.LevelDebug
		if sess.warnOncePerConnection("cpuLimit") {
			level = slog.LevelWarn
		}
		logCode(ctx, sess.logger, level, CodeRuntimeCPUNearLimit, nil, "cpu", fmt.Sprintf("%d%%", u.Percent), "limit", fmt.Sprintf("%d%%", u.Limit))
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
			logCode(ctx, sess.logger, level, CodeRuntimeTaskOverrun, nil, "task", s.Name, "overruns", overruns, "total", s.Exceeded, "cycleTime", s.CycleTime)
		}
		if measured && load > taskLoadWarn {
			level := slog.LevelDebug
			if sess.warnOncePerConnection("taskLoad:" + s.Name) {
				level = slog.LevelWarn
			}
			logCode(ctx, sess.logger, level, CodeRuntimeTaskLoadHigh, nil, "task", s.Name, "load", fmt.Sprintf("%.0f%%", 100*load), "cycleTime", s.CycleTime)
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

// cpuLoad is the real-time CPU load (TC_CpuUsage) and the configured CPU limit, in percent.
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
			return cpuLoad{}, coded(CodeRuntimeTaskStatsFailed, "readCPULoad", fmt.Errorf("real-time CPU usage (offset %d): %w", f.offset, err))
		}
		if len(b) < 4 {
			return cpuLoad{}, newError(CodeFrameMalformed, "", fmt.Errorf("real-time CPU usage (offset %d): %d bytes", f.offset, len(b)))
		}
		*f.dst = binary.LittleEndian.Uint32(b)
	}
	return u, nil
}

// plcTask is one entry of the PLC's task table; cycle 0 means it could not be
// read, as on TwinCAT 2, which has no TwinCAT_SystemInfoVarList.
type plcTask struct {
	exists bool // the PLC has a _TaskInfo entry at this index
	name   string
	cycle  time.Duration
	port   uint16 // the task's own ADS port; 0 for a disabled slot
}

// plcTasks caches the task table per connection for the notification checks.
type plcTasks struct {
	client *Client
	tasks  map[int]plcTask
	// count is the task table's upper bound once read; counted says it was.
	count   int
	counted bool
	// noCounter: the first task's cycle counter could not be read on this connection.
	noCounter bool
}

// notifRequest is the part of a subscription the task checks look at.
type notifRequest struct {
	mode     TransMode
	cycle    time.Duration
	maxDelay time.Duration
	ctxMask  uint8
	name     string
}

// subMsTask is the first-task cycle below which a maxDelay of 0 lost
// subscriptions in tests.
const subMsTask = time.Millisecond

// dropsWithoutMaxDelay reports whether r is the shape the PLC deleted by itself
// after about a second when its first task ran faster than subMsTask.
func dropsWithoutMaxDelay(r notifRequest) bool {
	return isStandardMode(r.mode) && r.maxDelay == 0 && r.cycle < subMsTask
}

func isStandardMode(m TransMode) bool {
	return m == TransModeServerCycle || m == TransModeServerOnChange
}

func isInContextMode(m TransMode) bool {
	return m == TransModeServerCycle2 || m == TransModeServerOnChange2
}

// checkNotificationCycles warns once per connection when a subscription's cycle
// cannot be met by the PLC's tasks: first task, writing task, or in-context owner.
func (sess *Session) checkNotificationCycles(ctx context.Context, reqs []notifRequest) {
	c := sess.client.Load()
	if c == nil || !slices.ContainsFunc(reqs, needsTaskTable) {
		return
	}
	sess.plcTasksMu.Lock()
	defer sess.plcTasksMu.Unlock()
	sess.plcTasksFor(c)
	// A task that could not be read skips the checks that need it, and one failure
	// ends the PLC reads for this call: each would wait out its own timeout.
	failed := false
	task := func(i int) plcTask {
		if t, ok := sess.plcTasks.tasks[i]; ok || failed {
			return t
		}
		t, err := sess.taskAt(ctx, c, i)
		failed = err != nil
		return t
	}
	first := task(1)
	if first.cycle == 0 {
		return
	}
	sess.warnOverloadingCombinations(ctx, reqs, first)
	sess.reportCycles(ctx, classifyCycles(reqs, first, task), first, task)
}

// cycleFindings are the requests each cycle check flags.
type cycleFindings struct {
	slow, repeat, ignored, unbuffered []notifRequest
}

// classifyCycles sorts requests by the check they fail: below the first task,
// oversampling the writer, ignored in context, or unbuffered on a fast task.
func classifyCycles(reqs []notifRequest, first plcTask, task func(int) plcTask) cycleFindings {
	var f cycleFindings
	for _, r := range reqs {
		if first.cycle < subMsTask && dropsWithoutMaxDelay(r) {
			f.unbuffered = append(f.unbuffered, r)
		}
		switch {
		case isStandardMode(r.mode) && r.cycle > 0 && r.cycle < first.cycle:
			f.slow = append(f.slow, r)
		case isInContextMode(r.mode) && r.ctxMask != 0:
			if owner := task(int(r.ctxMask) + 1); owner.cycle > 0 && r.cycle > owner.cycle {
				f.ignored = append(f.ignored, r)
			}
		default:
		}
		if r.mode == TransModeServerCycle && r.ctxMask != 0 {
			sampled := max(r.cycle, first.cycle)
			if owner := task(int(r.ctxMask) + 1); owner.cycle > 0 && sampled < owner.cycle {
				f.repeat = append(f.repeat, r)
			}
		}
	}
	return f
}

// reportCycles warns once per connection for each check that flagged a request.
func (sess *Session) reportCycles(ctx context.Context, f cycleFindings, first plcTask, task func(int) plcTask) {
	if len(f.slow) > 0 && sess.warnOncePerConnection("slow") {
		r := fastest(f.slow)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleBelowFirstTask, nil, "requested", r.cycle, "firstTask", first.name, "firstTaskCycle", first.cycle, "symbol", r.name, "affectedSubscriptions", len(f.slow))
	}
	if len(f.repeat) > 0 && sess.warnOncePerConnection("repeat") {
		r := fastest(f.repeat)
		owner := task(int(r.ctxMask) + 1)
		sampled := max(r.cycle, first.cycle)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleOversampled, nil, "requested", r.cycle, "sampledEvery", sampled, "writtenBy", owner.name, "writtenEvery", owner.cycle, "samplesPerValue", fmt.Sprintf("%.0f", float64(owner.cycle)/float64(sampled)), "symbol", r.name, "affectedSubscriptions", len(f.repeat))
	}
	if len(f.unbuffered) > 0 && sess.warnOncePerConnection("unbuffered") {
		r := f.unbuffered[0]
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifRiskFastFirstTask, nil, "firstTask", first.name, "firstTaskCycle", first.cycle, "cycleTime", r.cycle, "symbol", r.name, "affectedSubscriptions", len(f.unbuffered))
	}
	if len(f.ignored) > 0 && sess.warnOncePerConnection("ignored") {
		r := f.ignored[0]
		owner := task(int(r.ctxMask) + 1)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleIgnoredInContext, nil, "requested", r.cycle, "deliveredEvery", owner.cycle, "owningTask", owner.name, "symbol", r.name, "affectedSubscriptions", len(f.ignored))
	}
}

// needsTaskTable reports whether a request can trigger any of the cycle checks;
// the table is read once per connection.
func needsTaskTable(r notifRequest) bool {
	return isStandardMode(r.mode) || r.ctxMask != 0
}

// Thresholds for warnOverloadingCombinations, below what overloaded a lab PLC.
const (
	fastLongDelaySamples = 50_000  // per second, sampling faster than the first task
	unbatchedSamples     = 10_000  // per second, MaxDelay 0 at cycles of 10 ms or less
	onChangeChecks       = 200_000 // on-change subscriptions times first-task cycles per second
)

// warnOverloadingCombinations warns once per connection about settings that overload
// TwinCAT 3 PLCs, with the projected rate, per subscribe call. Caller holds plcTasksMu.
func (sess *Session) warnOverloadingCombinations(ctx context.Context, reqs []notifRequest, first plcTask) {
	var fastLong, onChange int
	var unbatched float64
	for _, r := range reqs {
		if !isStandardMode(r.mode) {
			continue
		}
		eff := max(r.cycle, first.cycle)
		if r.cycle < first.cycle && r.maxDelay >= 100*time.Millisecond {
			fastLong++
		}
		if r.maxDelay == 0 && eff <= 10*time.Millisecond {
			unbatched += float64(time.Second) / float64(eff)
		}
		if r.mode == TransModeServerOnChange {
			onChange++
		}
	}
	perSecond := float64(time.Second) / float64(first.cycle)
	if rate := float64(fastLong) * perSecond; rate >= fastLongDelaySamples && sess.warnOncePerConnection("fastLongDelay") {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifRiskRouterFill, nil, "subscriptions", fastLong, "projectedSamplesPerSecond", int64(rate), "firstTaskCycle", first.cycle)
	}
	if unbatched >= unbatchedSamples && sess.warnOncePerConnection("unbatchedFast") {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifRiskUnbatched, nil, "projectedSamplesPerSecond", int64(unbatched))
	}
	if checks := float64(onChange) * perSecond; checks >= onChangeChecks && sess.warnOncePerConnection("onChangeLoad") {
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifRiskOnChangeLoad, nil, "subscriptions", onChange, "checksPerSecond", int64(checks), "firstTaskCycle", first.cycle)
	}
}

// warnOncePerConnection reports whether kind is first seen on this connection.
func (sess *Session) warnOncePerConnection(kind string) bool {
	return sess.gate.once(sess.connectedGen()+1, kind, slog.LevelWarn) == slog.LevelWarn
}

// plcTasksFor starts the task cache afresh when c is a new connection. Caller
// holds plcTasksMu.
func (sess *Session) plcTasksFor(c *Client) {
	if sess.plcTasks.client != c {
		sess.plcTasks = plcTasks{client: c, tasks: map[int]plcTask{}}
	}
}

func fastest(reqs []notifRequest) notifRequest {
	f := reqs[0]
	for _, r := range reqs[1:] {
		if r.cycle < f.cycle {
			f = r
		}
	}
	return f
}

// taskAt returns task i (1-based, as _TaskInfo), caching only a PLC verdict so
// a timeout is read again next call. Caller holds plcTasksMu.
func (sess *Session) taskAt(ctx context.Context, c *Client, i int) (plcTask, error) {
	if t, ok := sess.plcTasks.tasks[i]; ok {
		return t, nil
	}
	if !sess.plcTasks.counted {
		n, err := readTaskCount(ctx, c)
		if err != nil {
			return plcTask{}, err
		}
		sess.plcTasks.count, sess.plcTasks.counted = n, true
	}
	if i > sess.plcTasks.count {
		return plcTask{}, nil
	}
	t, err := readTask(ctx, c, i)
	if err != nil {
		return plcTask{}, err
	}
	sess.plcTasks.tasks[i] = t
	return t, nil
}

// taskTableBound matches the upper bound of "ARRAY [1..n] OF ...".
var taskTableBound = regexp.MustCompile(`\[\s*-?\d+\s*\.\.\s*(\d+)\s*\]`)

// readTaskCount reads the _TaskInfo array bound so the walk stays inside it (past it logs
// "invalid array index" in the PLC). TC2: 0; unparsable type: maxPLCTasks.
func readTaskCount(ctx context.Context, c *Client) (int, error) {
	info, err := c.GetSymbolInfoByName(ctx, "TwinCAT_SystemInfoVarList._TaskInfo")
	if err != nil {
		return 0, unlessVerdict(err)
	}
	m := taskTableBound.FindStringSubmatch(info.DataType)
	if m == nil {
		return maxPLCTasks, nil
	}
	n, err := strconv.Atoi(m[1])
	if err != nil {
		return maxPLCTasks, nil //nolint:nilerr // an unreadable bound means the full table
	}
	return min(n, maxPLCTasks), nil
}

// readTask reads a task's name, cycle and port. A missing entry, as on
// TwinCAT 2, is a zero task; an error means the PLC did not answer.
func readTask(ctx context.Context, c *Client, i int) (plcTask, error) {
	prefix := fmt.Sprintf("TwinCAT_SystemInfoVarList._TaskInfo[%d].", i)
	cycle, err := readTaskField(ctx, c, prefix+"CycleTime", 4)
	if err != nil || cycle == nil {
		return plcTask{}, err
	}
	t := plcTask{exists: true, cycle: time.Duration(binary.LittleEndian.Uint32(cycle)) * 100 * time.Nanosecond}
	port, err := readTaskField(ctx, c, prefix+"AdsPort", 2)
	if err != nil {
		return plcTask{}, err
	}
	if port != nil {
		t.port = binary.LittleEndian.Uint16(port)
	}
	name, err := readTaskField(ctx, c, prefix+"TaskName", 0)
	if err != nil {
		return plcTask{}, err
	}
	if n := bytes.IndexByte(name, 0); n >= 0 {
		name = name[:n]
	}
	t.name = string(name)
	return t, nil
}

// readTaskField reads a system symbol with raw requests, so it never enters the
// symbol cache; size 0 reads all of it. nil, nil means the PLC has no such field.
func readTaskField(ctx context.Context, c *Client, name string, size uint32) ([]byte, error) {
	info, err := c.GetSymbolInfoByName(ctx, name)
	if err != nil {
		return nil, unlessVerdict(err)
	}
	if size == 0 {
		size = info.Length
	}
	b, err := c.Read(ctx, info.Group, info.Offset, size)
	if err != nil {
		return nil, unlessVerdict(err)
	}
	if uint32(len(b)) < size {
		return nil, nil
	}
	return b, nil
}

// unlessVerdict drops an error that is the PLC's final answer, keeping the ones
// that say nothing about the request.
func unlessVerdict(err error) error {
	if isDeviceVerdict(err) {
		return nil
	}
	return err
}

// inContextField returns mode, cycle field and task context. In-context uses the symbol's task
// (globals: the task whose cycle equals CycleTime), else the plain mode; CycleTime never changes.
func (sess *Session) inContextField(ctx context.Context, mode TransMode, ctxMask uint8, cycle time.Duration) (TransMode, time.Duration, uint8) {
	if !isInContextMode(mode) {
		return mode, cycle, ctxMask
	}
	if ctxMask != 0 {
		return mode, time.Duration(ctxMask) * 100 * time.Nanosecond, ctxMask
	}
	if cycle > 0 {
		for i, t := range sess.taskList(ctx) {
			if t.cycle == cycle {
				return mode, time.Duration(i) * 100 * time.Nanosecond, uint8(i)
			}
		}
	}
	return downgradeTransMode(mode), cycle, 0
}

// taskList returns the PLC's tasks in order; index i is task context i. It is
// empty without a task table (TwinCAT 2) or when the PLC does not answer.
func (sess *Session) taskList(ctx context.Context) []plcTask {
	c := sess.client.Load()
	if c == nil {
		return nil
	}
	sess.plcTasksMu.Lock()
	defer sess.plcTasksMu.Unlock()
	sess.plcTasksFor(c)
	var tasks []plcTask
	for i := 1; i <= maxPLCTasks; i++ {
		t, err := sess.taskAt(ctx, c, i)
		if err != nil || !t.exists {
			break
		}
		tasks = append(tasks, t)
	}
	return tasks
}

// taskCycles lists the distinct task cycles, for telling a caller which
// CycleTimes an in-context mode accepts.
func (sess *Session) taskCycles(ctx context.Context) []time.Duration {
	var cycles []time.Duration
	for _, t := range sess.taskList(ctx) {
		if !slices.Contains(cycles, t.cycle) {
			cycles = append(cycles, t.cycle)
		}
	}
	slices.Sort(cycles)
	return cycles
}

// inContextFallbackMsg is logged when an in-context mode falls back to the plain one.
const inContextFallbackMsg = "in-context mode not possible for this symbol, using the plain mode: it has no task context and no task runs at its CycleTime; taskCycles lists the CycleTimes that select a task"

// noteInContextTask logs at Info, once per task and connection, that context-less symbols
// are checked in the task whose cycle equals their CycleTime; repeats go to Debug.
func (sess *Session) noteInContextTask(ctx context.Context, name string, ctxMask uint8, mode TransMode, ctxNo uint8) {
	if ctxMask != 0 || !isInContextMode(mode) {
		return
	}
	level := slog.LevelDebug
	if sess.warnOncePerConnection(fmt.Sprintf("inContextTask%d", ctxNo)) {
		level = slog.LevelInfo
	}
	var task plcTask
	if tasks := sess.taskList(ctx); int(ctxNo) < len(tasks) {
		task = tasks[ctxNo]
	}
	logCode(ctx, sess.logger, level, CodeNotifInContextByCycle, nil, "symbol", name, "taskContext", ctxNo, "task", task.name, "taskCycle", task.cycle)
}
