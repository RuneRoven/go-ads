package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"slices"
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

// plcTasks caches the task table per connection for the notification checks
// and remembers which warnings were already given on it.
type plcTasks struct {
	client *Client
	tasks  map[int]plcTask
	warned map[string]bool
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
	if len(slow) > 0 && sess.warnOnce("slow") {
		r := fastest(slow)
		sess.logger.Warn("notifications cannot arrive faster than the PLC's first task",
			"requested", r.cycle, "firstTask", first.name, "firstTaskCycle", first.cycle,
			"symbol", r.name, "affectedSubscriptions", len(slow),
			"detail", "ServerCycle and ServerOnChange are checked in the first task's cycle; make the fast task the first task, or use ServerCycle2/ServerOnChange2 for a variable owned by a faster task")
	}
	if len(repeat) > 0 && sess.warnOnce("repeat") {
		r := fastest(repeat)
		owner := task(int(r.ctxMask) + 1)
		sampled := max(r.cycle, first.cycle)
		sess.logger.Warn("ServerCycle samples faster than the task that writes the variable; most samples repeat the previous value",
			"requested", r.cycle, "sampledEvery", sampled, "writtenBy", owner.name, "writtenEvery", owner.cycle,
			"samplesPerValue", fmt.Sprintf("%.0f", float64(owner.cycle)/float64(sampled)),
			"symbol", r.name, "affectedSubscriptions", len(repeat),
			"detail", "use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 to sample at the end of that task's cycle")
	}
	if len(unbuffered) > 0 && sess.warnOnce("unbuffered") {
		r := unbuffered[0]
		sess.logger.Warn("subscriptions with maxDelay 0 on a PLC whose first task runs faster than 1 ms may stop",
			"firstTask", first.name, "firstTaskCycle", first.cycle, "cycleTime", r.cycle,
			"symbol", r.name, "affectedSubscriptions", len(unbuffered),
			"detail", "in tests the PLC delivered for about a second and then deleted such subscriptions itself; a maxDelay of 10 ms or more kept every sample")
	}
	if len(ignored) > 0 && sess.warnOnce("ignored") {
		r := ignored[0]
		owner := task(int(r.ctxMask) + 1)
		sess.logger.Warn("in-context notifications ignore the CycleTime and arrive every cycle of the owning task",
			"requested", r.cycle, "deliveredEvery", owner.cycle, "owningTask", owner.name,
			"symbol", r.name, "affectedSubscriptions", len(ignored),
			"detail", "ServerCycle2/ServerOnChange2 send the task context in place of the cycle time; use ServerCycle/ServerOnChange to get a slower rate")
	}
}

// needsTaskTable reports whether a request can trigger any of the cycle checks.
// The table is read once per connection; a request with a maxDelay and a cycle
// of at least the first task's never reads it.
func needsTaskTable(r notifRequest) bool {
	return (isStandardMode(r.mode) && r.cycle > 0) || r.ctxMask != 0 || dropsWithoutMaxDelay(r)
}

// warnOncePerConnection is warnOnce for callers that do not hold plcTasksMu.
func (sess *Session) warnOncePerConnection(kind string) bool {
	c := sess.client.Load()
	sess.plcTasksMu.Lock()
	defer sess.plcTasksMu.Unlock()
	sess.plcTasksFor(c)
	return sess.warnOnce(kind)
}

// plcTasksFor starts the task cache and warnings afresh when c is a new
// connection. Caller holds plcTasksMu.
func (sess *Session) plcTasksFor(c *Client) {
	if sess.plcTasks.client != c {
		sess.plcTasks = plcTasks{client: c, tasks: map[int]plcTask{}, warned: map[string]bool{}}
	}
}

func (sess *Session) warnOnce(kind string) bool {
	if sess.plcTasks.warned[kind] {
		return false
	}
	sess.plcTasks.warned[kind] = true
	return true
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
	t, err := readTask(ctx, c, i)
	if err != nil {
		return plcTask{}, err
	}
	sess.plcTasks.tasks[i] = t
	return t, nil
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
