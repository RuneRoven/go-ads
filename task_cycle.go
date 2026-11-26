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
	sess.warnOverloadingCombinations(reqs, first)
	var slow, repeat, ignored, unbuffered []notifRequest
	for _, r := range reqs {
		if first.cycle < subMsTask && dropsWithoutMaxDelay(r) {
			unbuffered = append(unbuffered, r)
		}
		switch {
		case isStandardMode(r.mode) && r.cycle > 0 && r.cycle < first.cycle:
			slow = append(slow, r)
		case isInContextMode(r.mode) && r.ctxMask != 0:
			if owner := task(int(r.ctxMask) + 1); owner.cycle > 0 && r.cycle > owner.cycle {
				ignored = append(ignored, r)
			}
		default:
		}
		if r.mode == TransModeServerCycle && r.ctxMask != 0 {
			sampled := max(r.cycle, first.cycle)
			if owner := task(int(r.ctxMask) + 1); owner.cycle > 0 && sampled < owner.cycle {
				repeat = append(repeat, r)
			}
		}
	}
	if len(slow) > 0 && sess.warnOncePerConnection("slow") {
		r := fastest(slow)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleBelowFirstTask, nil, "notifications cannot arrive faster than the PLC's first task", "requested", r.cycle, "firstTask", first.name, "firstTaskCycle", first.cycle, "symbol", r.name, "affectedSubscriptions", len(slow), "detail", "ServerCycle and ServerOnChange are checked in the first task's cycle; make the fast task the first task, or use ServerCycle2/ServerOnChange2 for a variable owned by a faster task")
	}
	if len(repeat) > 0 && sess.warnOncePerConnection("repeat") {
		r := fastest(repeat)
		owner := task(int(r.ctxMask) + 1)
		sampled := max(r.cycle, first.cycle)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleOversampled, nil, "ServerCycle samples faster than the task that writes the variable; most samples repeat the previous value", "requested", r.cycle, "sampledEvery", sampled, "writtenBy", owner.name, "writtenEvery", owner.cycle, "samplesPerValue", fmt.Sprintf("%.0f", float64(owner.cycle)/float64(sampled)), "symbol", r.name, "affectedSubscriptions", len(repeat), "detail", "use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 to sample at the end of that task's cycle")
	}
	if len(unbuffered) > 0 && sess.warnOncePerConnection("unbuffered") {
		r := unbuffered[0]
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifLoadRisk, nil, "subscriptions with maxDelay 0 on a PLC whose first task runs faster than 1 ms may stop", "firstTask", first.name, "firstTaskCycle", first.cycle, "cycleTime", r.cycle, "symbol", r.name, "affectedSubscriptions", len(unbuffered), "detail", "in tests the PLC delivered for about a second and then deleted such subscriptions itself; a maxDelay of 10 ms or more kept every sample")
	}
	if len(ignored) > 0 && sess.warnOncePerConnection("ignored") {
		r := ignored[0]
		owner := task(int(r.ctxMask) + 1)
		logCode(ctx, sess.logger, slog.LevelWarn, CodeNotifCycleIgnoredInContext, nil, "in-context notifications ignore the CycleTime and arrive every cycle of the owning task", "requested", r.cycle, "deliveredEvery", owner.cycle, "owningTask", owner.name, "symbol", r.name, "affectedSubscriptions", len(ignored), "detail", "ServerCycle2/ServerOnChange2 send the task context in place of the cycle time; use ServerCycle/ServerOnChange to get a slower rate")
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

// warnOverloadingCombinations warns once per connection about the settings that
// overloaded TwinCAT 3 PLCs in tests, with the projected rate. It judges one
// subscribe call. Caller holds plcTasksMu.
func (sess *Session) warnOverloadingCombinations(reqs []notifRequest, first plcTask) {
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
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifLoadRisk, nil, "subscriptions that sample faster than the first task with a long MaxDelay can fill the PLC's router", "subscriptions", fastLong, "projectedSamplesPerSecond", int64(rate), "firstTaskCycle", first.cycle, "detail", "in tests 200 such subscriptions at CycleTime 0 with MaxDelay 100 ms filled a CX7000's router until a power cycle; use a CycleTime of at least the first task's, a MaxDelay of 20 ms or less, or fewer subscriptions")
	}
	if unbatched >= unbatchedSamples && sess.warnOncePerConnection("unbatchedFast") {
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifLoadRisk, nil, "MaxDelay 0 at fast cycles sends one message per sample; smaller PLCs drop such subscriptions", "projectedSamplesPerSecond", int64(unbatched), "detail", "in tests a CX7000 dropped 50 subscriptions at 10 ms with MaxDelay 0 and carried 400 with MaxDelay 20 ms; set a MaxDelay")
	}
	if checks := float64(onChange) * perSecond; checks >= onChangeChecks && sess.warnOncePerConnection("onChangeLoad") {
		logCode(context.Background(), sess.logger, slog.LevelWarn, CodeNotifLoadRisk, nil, "on-change subscriptions are checked every first-task cycle; this many can overload the PLC", "subscriptions", onChange, "checksPerSecond", int64(checks), "firstTaskCycle", first.cycle, "detail", "with a 1 ms first task a CX8190 carried about 660 and a CX7000 about 200 on-change subscriptions at 100 ms in tests; make a slower task the first task, subscribe fewer symbols, or poll")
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

// readTaskCount reads the upper bound of TwinCAT_SystemInfoVarList._TaskInfo,
// so the walk never asks past it: each such lookup is an "invalid array index"
// error in the PLC's event log. No table (TwinCAT 2) is 0; a type it cannot
// parse keeps the old walk, up to maxPLCTasks.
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
		return maxPLCTasks, nil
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

// inContextField returns the mode, the cycle field to send and the task context
// of a subscription. An in-context mode carries a task context in the cycle
// field: the symbol's own (program variables), or for a symbol that reports none
// (globals) the task whose cycle equals CycleTime. Without either it falls back
// to the plain mode, so the caller's CycleTime is never silently changed.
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

// noteInContextTask says at Info, once per task and connection, that in-context
// subscriptions of symbols without a task context are checked in the task whose
// cycle equals their CycleTime; the rest go to Debug.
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
	logCode(ctx, sess.logger, level, CodeNotifInContextFallback, nil, "in-context subscription without a task context of its own is checked in the task whose cycle equals its CycleTime", "symbol", name, "taskContext", ctxNo, "task", task.name, "taskCycle", task.cycle)
}
