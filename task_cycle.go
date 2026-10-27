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
	mode    TransMode
	cycle   time.Duration
	ctxMask uint8
	name    string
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
	if sess.plcTasks.client != c {
		sess.plcTasks = plcTasks{client: c, tasks: map[int]plcTask{}, warned: map[string]bool{}}
	}
	first := sess.taskAt(ctx, c, 1)
	if first.cycle == 0 {
		return
	}
	var slow, repeat, ignored []notifRequest
	for _, r := range reqs {
		switch {
		case isStandardMode(r.mode) && r.cycle > 0 && r.cycle < first.cycle:
			slow = append(slow, r)
		case isInContextMode(r.mode) && r.ctxMask != 0:
			if owner := sess.taskAt(ctx, c, int(r.ctxMask)+1); owner.cycle > 0 && r.cycle > owner.cycle {
				ignored = append(ignored, r)
			}
		default:
		}
		if r.mode == TransModeServerCycle && r.ctxMask != 0 {
			sampled := max(r.cycle, first.cycle)
			if owner := sess.taskAt(ctx, c, int(r.ctxMask)+1); owner.cycle > 0 && sampled < owner.cycle {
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
		owner := sess.taskAt(ctx, c, int(r.ctxMask)+1)
		sampled := max(r.cycle, first.cycle)
		sess.logger.Warn("ServerCycle samples faster than the task that writes the variable; most samples repeat the previous value",
			"requested", r.cycle, "sampledEvery", sampled, "writtenBy", owner.name, "writtenEvery", owner.cycle,
			"samplesPerValue", fmt.Sprintf("%.0f", float64(owner.cycle)/float64(sampled)),
			"symbol", r.name, "affectedSubscriptions", len(repeat),
			"detail", "use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 to sample at the end of that task's cycle")
	}
	if len(ignored) > 0 && sess.warnOnce("ignored") {
		r := ignored[0]
		owner := sess.taskAt(ctx, c, int(r.ctxMask)+1)
		sess.logger.Warn("in-context notifications ignore the CycleTime and arrive every cycle of the owning task",
			"requested", r.cycle, "deliveredEvery", owner.cycle, "owningTask", owner.name,
			"symbol", r.name, "affectedSubscriptions", len(ignored),
			"detail", "ServerCycle2/ServerOnChange2 send the task context in place of the cycle time; use ServerCycle/ServerOnChange to get a slower rate")
	}
}

// needsTaskTable reports whether a request can trigger any of the cycle checks,
// so the common case (cycle 0, default task) costs no extra requests.
func needsTaskTable(r notifRequest) bool {
	return (isStandardMode(r.mode) && r.cycle > 0) || r.ctxMask != 0
}

// warnOncePerConnection is warnOnce for callers that do not hold plcTasksMu.
func (sess *Session) warnOncePerConnection(kind string) bool {
	c := sess.client.Load()
	sess.plcTasksMu.Lock()
	defer sess.plcTasksMu.Unlock()
	if sess.plcTasks.client != c {
		sess.plcTasks = plcTasks{client: c, tasks: map[int]plcTask{}, warned: map[string]bool{}}
	}
	return sess.warnOnce(kind)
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

// taskAt returns task index i (1-based, as _TaskInfo), reading it on first use.
// Caller holds plcTasksMu.
func (sess *Session) taskAt(ctx context.Context, c *Client, i int) plcTask {
	if t, ok := sess.plcTasks.tasks[i]; ok {
		return t
	}
	t := readTask(ctx, c, i)
	sess.plcTasks.tasks[i] = t
	return t
}

// readTask reads a task's name and cycle with raw requests, so the system
// symbols never enter the cache. Any failure yields a zero cycle.
func readTask(ctx context.Context, c *Client, i int) plcTask {
	prefix := fmt.Sprintf("TwinCAT_SystemInfoVarList._TaskInfo[%d].", i)
	info, err := c.GetSymbolInfoByName(ctx, prefix+"CycleTime")
	if err != nil {
		return plcTask{}
	}
	data, err := c.Read(ctx, info.Group, info.Offset, 4)
	if err != nil || len(data) < 4 {
		return plcTask{}
	}
	t := plcTask{exists: true, cycle: time.Duration(binary.LittleEndian.Uint32(data)) * 100 * time.Nanosecond}
	if info, err := c.GetSymbolInfoByName(ctx, prefix+"AdsPort"); err == nil {
		if p, err := c.Read(ctx, info.Group, info.Offset, 2); err == nil && len(p) >= 2 {
			t.port = binary.LittleEndian.Uint16(p)
		}
	}
	info, err = c.GetSymbolInfoByName(ctx, prefix+"TaskName")
	if err != nil {
		return t
	}
	name, err := c.Read(ctx, info.Group, info.Offset, info.Length)
	if err != nil {
		return t
	}
	if n := bytes.IndexByte(name, 0); n >= 0 {
		name = name[:n]
	}
	t.name = string(name)
	return t
}
