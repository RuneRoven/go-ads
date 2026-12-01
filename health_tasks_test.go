package ads

import (
	"context"
	"encoding/binary"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestDecodeTaskCounters(t *testing.T) {
	b := make([]byte, 16)
	binary.LittleEndian.PutUint32(b[0:], 10098)
	binary.LittleEndian.PutUint32(b[4:], 54888995)
	binary.LittleEndian.PutUint32(b[8:], 54822468)
	s := taskStat{}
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
		prev, cur  taskStat
		want       float64
		wantResult bool
	}{
		{
			name: "half the cycle",
			prev: taskStat{CycleTime: time.Millisecond, Cycles: 1000, CPU: 0},
			cur:  taskStat{CycleTime: time.Millisecond, Cycles: 2000, CPU: 5_000_000}, // 1000 cycles x 0.5 ms
			want: 0.5, wantResult: true,
		},
		{
			name: "counters wrapped",
			prev: taskStat{CycleTime: time.Millisecond, Cycles: 4294967000, CPU: 4294967000},
			cur:  taskStat{CycleTime: time.Millisecond, Cycles: 704, CPU: 2_499_704}, // 1000 cycles, 2.5 M ticks
			want: 0.25, wantResult: true,
		},
		{
			name: "no cycle ran",
			prev: taskStat{CycleTime: time.Millisecond, Cycles: 5},
			cur:  taskStat{CycleTime: time.Millisecond, Cycles: 5},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.cur.loadSince(tc.prev)
			if ok != tc.wantResult || (ok && (got < tc.want-1e-9 || got > tc.want+1e-9)) {
				t.Errorf("loadSince = %v, %v; want %v, %v", got, ok, tc.want, tc.wantResult)
			}
		})
	}
}

func TestCPUUsageNearLimit(t *testing.T) {
	cases := []struct {
		u    cpuLoad
		want bool
	}{
		{cpuLoad{Percent: 40, Limit: 100}, false},
		{cpuLoad{Percent: 91, Limit: 100}, true},
		{cpuLoad{Percent: 72, Limit: 80}, true},
		{cpuLoad{Percent: 71, Limit: 80}, false},
		{cpuLoad{Percent: 50, Limit: 0}, false}, // no limit reported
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
		prev, cur taskStat
		want      float64
	}{
		{
			name: "cycle time measured from the read times",
			prev: taskStat{Cycles: 0, CPU: 0, ReadAt: t0},
			cur:  taskStat{Cycles: 1000, CPU: 2_000_000, ReadAt: t0.Add(time.Second)}, // 1 ms cycles, 0.2 ms each
			want: 0.2,
		},
		{
			name: "no CPU time reported, total time instead",
			prev: taskStat{CycleTime: time.Millisecond, Cycles: 0, ReadAt: t0},
			cur:  taskStat{CycleTime: time.Millisecond, Cycles: 1000, Total: 3_000_000, ReadAt: t0.Add(time.Second)},
			want: 0.3,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := tc.cur.loadSince(tc.prev)
			if !ok || got < tc.want-1e-9 || got > tc.want+1e-9 {
				t.Errorf("loadSince = %v, %v; want %v", got, ok, tc.want)
			}
		})
	}
}

// fakeTaskTable answers TwinCAT_SystemInfoVarList._TaskInfo[1] by name: a
// 10 ms task called PlcTask on ADS port 350. It counts the lookups it serves.
func fakeTaskTable(srv *scriptableServer) *atomic.Int32 {
	const group = 0x4040
	var lookups atomic.Int32
	fields := map[string]struct{ offset, size uint32 }{
		"cycletime": {0x00, 4},
		"adsport":   {0x10, 2},
		"taskname":  {0x20, 16},
	}
	memory := make([]byte, 0x40)
	binary.LittleEndian.PutUint32(memory[0x00:], 100_000) // 10 ms in 100 ns ticks
	binary.LittleEndian.PutUint16(memory[0x10:], 350)
	copy(memory[0x20:], "PlcTask")
	srv.onWriteRead(GroupSymbolInfoByNameEx, func(req []byte) []byte {
		lookups.Add(1)
		name := strings.ToLower(string(req[:len(req)-1]))
		taskTableLookups.Store(append(taskTableLookupsLoad(), name))
		if name == "twincat_systeminfovarlist._taskinfo" {
			return buildSymbolInfoPayload(name, "ARRAY [1..1] OF PlcTaskSystemInfo", "", group, 0, 0x40, ADSTBigType, 0)
		}
		field, ok := strings.CutPrefix(name, "twincat_systeminfovarlist._taskinfo[1].")
		if !ok {
			return nil
		}
		f := fields[field]
		return buildSymbolInfoPayload(name, "UDINT", "", group, f.offset, f.size, ADSTUint32, 0)
	})
	srv.onRead(group, func(_ uint32, offset uint32, length uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, memory[offset : offset+length]
	})
	return &lookups
}

// taskTableLookups records every name fakeTaskTable was asked for.
var taskTableLookups atomic.Value

func taskTableLookupsLoad() []string {
	v, _ := taskTableLookups.Load().([]string)
	return v
}

// The walk over the task table stops at the array's upper bound: asking for
// _TaskInfo[n+1] makes the PLC log "invalid array index" in its event log on
// every connection, visible to whoever looks at TwinCAT XAE.
func TestTaskList_NeverAsksPastTheTable(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	taskTableLookups.Store([]string(nil))
	fakeTaskTable(srv)
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	tasks := sess.taskList(context.Background())
	if len(tasks) != 1 || tasks[0].name != "PlcTask" {
		t.Fatalf("taskList = %+v, want the one PlcTask", tasks)
	}
	for _, name := range taskTableLookupsLoad() {
		if strings.Contains(name, "_taskinfo[2]") {
			t.Errorf("looked up %q, past the end of a one-task table", name)
		}
	}
}

// A lookup that times out says nothing about the task table, so it must not be
// remembered for the connection: the next call reads the table again.
func TestTaskAt_TransientFailureIsNotCached(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	fakeTaskTable(srv)
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	seedTasks(sess, c, map[int]plcTask{})

	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), 300*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	sess.plcTasksMu.Lock()
	first, err := sess.taskAt(ctx, c, 1)
	sess.plcTasksMu.Unlock()
	cancel()
	if err == nil || first.exists {
		t.Fatalf("taskAt under a timeout = %+v, %v; want no task and an error", first, err)
	}

	srv.delayBefore(CommandIDReadWrite, uint32(GroupSymbolInfoByNameEx), 0)
	sess.plcTasksMu.Lock()
	second, err := sess.taskAt(context.Background(), c, 1)
	sess.plcTasksMu.Unlock()
	if err != nil {
		t.Fatalf("taskAt after the timeout: %v", err)
	}
	if !second.exists || second.cycle != 10*time.Millisecond || second.port != 350 || second.name != "PlcTask" {
		t.Errorf("taskAt after the timeout = %+v, want PlcTask, 10ms, port 350", second)
	}
}

// A PLC without a task table (TwinCAT 2 answers an ADS error) is asked once
// per connection, not on every check.
func TestTaskAt_DeviceAnswerIsCached(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onWriteReadCode(GroupSymbolInfoByNameEx, func([]byte) (ReturnCode, []byte) {
		return ReturnCodeDeviceSymbolNoFound, nil
	})
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	seedTasks(sess, c, map[int]plcTask{})

	for call := 1; call <= 2; call++ {
		sess.plcTasksMu.Lock()
		got, err := sess.taskAt(context.Background(), c, 1)
		sess.plcTasksMu.Unlock()
		if err != nil || got.exists {
			t.Fatalf("call %d: taskAt = %+v, %v on a PLC without a task table, want no task", call, got, err)
		}
	}
	if n := countWriteReads(srv, GroupSymbolInfoByNameEx); n != 1 {
		t.Errorf("task table looked up %d times over two calls, want 1", n)
	}
}

// framesToPort counts the requests the stub received for one target ADS port.
func framesToPort(srv *scriptableServer, port uint16) int {
	n := 0
	for _, f := range srv.frames() {
		if body := f[6:]; len(body) >= 8 && binary.LittleEndian.Uint16(body[6:8]) == port {
			n++
		}
	}
	return n
}

// The diagnostics goroutine runs on its own ticker: a session without the
// heartbeat still gets the task monitor (M8).
func TestDiagnostics_RunWithoutHeartbeat(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat(), WithTaskMonitor(time.Minute))
	sess.taskMonitorInterval = 100 * time.Millisecond // the option's floor is 10 s
	sess.startShell().postWait(shellMsg{do: (*shell).startDiagnostics})
	deadline := time.Now().Add(5 * time.Second)
	for framesToPort(srv, realtimePort) == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the task monitor never read the PLC on a session without the heartbeat")
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestWithTaskMonitor_ZeroIsOff(t *testing.T) {
	for _, tc := range []struct {
		in, want time.Duration
	}{{0, 0}, {-time.Second, 0}, {time.Second, 10 * time.Second}, {time.Minute, time.Minute}} {
		s := &Session{lifecycle: newTestLifecycle()}
		WithTaskMonitor(tc.in)(s)
		if s.taskMonitorInterval != tc.want {
			t.Errorf("WithTaskMonitor(%v) set %v, want %v", tc.in, s.taskMonitorInterval, tc.want)
		}
	}
}

// A PLC that fails a task lookup costs one lookup per check, not one per
// subscription: each would otherwise wait out its own timeout under plcTasksMu.
func TestCheckNotificationCycles_StopsReadingAfterAFailure(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.amsErrorAfter(CommandIDReadWrite, 1, ReturnCodeGlobalInsertMailboxError)
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	seedTasks(sess, c, map[int]plcTask{1: {exists: true, name: "PlcTask", cycle: 10 * time.Millisecond}})

	var reqs []notifRequest
	for mask := uint8(1); mask <= 5; mask++ {
		reqs = append(reqs, notifRequest{mode: TransModeServerCycle, cycle: 10 * time.Millisecond, ctxMask: mask, name: "MAIN.n"})
	}
	sess.checkNotificationCycles(context.Background(), reqs)
	if n := countWriteReads(srv, GroupSymbolInfoByNameEx); n > 1 {
		t.Errorf("task table looked up %d times after the first failure in one check, want 1", n)
	}
}

// In-context modes on a symbol without a task context (globals report 0) use
// the CycleTime to pick the task to check in: the one with that cycle, else the
// next slower one. A symbol's own context still wins; without a task table, a
// CycleTime of 0, or no task slow enough, the plain mode is used as before.
func TestInContextField(t *testing.T) {
	ms := time.Millisecond
	tc118 := map[int]plcTask{
		1: {exists: true, name: "SoakTask", cycle: ms},
		2: {exists: true, name: "RouterTask", cycle: 10 * ms},
		3: {exists: true, name: "PlcTask", cycle: 10 * ms},
		4: {exists: false},
	}
	cases := []struct {
		name     string
		tasks    map[int]plcTask
		mode     TransMode
		ctxMask  uint8
		cycle    time.Duration
		wantMode TransMode
		wantCtx  uint8
		wantCyc  time.Duration // the field sent: a context number for in-context modes
	}{
		{name: "global, cycle of a task", tasks: tc118, mode: TransModeServerOnChange2, cycle: 10 * ms, wantMode: TransModeServerOnChange2, wantCtx: 1, wantCyc: 100},
		{name: "global, between task cycles stays plain", tasks: tc118, mode: TransModeServerCycle2, cycle: 5 * ms, wantMode: TransModeServerCycle, wantCyc: 5 * ms},
		{name: "global, the first task's cycle", tasks: tc118, mode: TransModeServerOnChange2, cycle: ms, wantMode: TransModeServerOnChange2, wantCtx: 0, wantCyc: 0},
		{name: "global, slower than every task", tasks: tc118, mode: TransModeServerOnChange2, cycle: 100 * ms, wantMode: TransModeServerOnChange, wantCyc: 100 * ms},
		{name: "global, CycleTime 0", tasks: tc118, mode: TransModeServerOnChange2, cycle: 0, wantMode: TransModeServerOnChange},
		{name: "program variable keeps its own context", tasks: tc118, mode: TransModeServerOnChange2, ctxMask: 2, cycle: ms, wantMode: TransModeServerOnChange2, wantCtx: 2, wantCyc: 200},
		{name: "no task table (TwinCAT 2)", tasks: map[int]plcTask{1: {exists: false}}, mode: TransModeServerOnChange2, cycle: 10 * ms, wantMode: TransModeServerOnChange, wantCyc: 10 * ms},
		{name: "standard mode untouched", tasks: tc118, mode: TransModeServerCycle, cycle: 100 * ms, wantMode: TransModeServerCycle, wantCyc: 100 * ms},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			seedTasks(sess, c, tc.tasks)
			mode, field, ctxNo := sess.inContextField(context.Background(), tc.mode, tc.ctxMask, tc.cycle)
			if mode != tc.wantMode || field != tc.wantCyc || ctxNo != tc.wantCtx {
				t.Errorf("got mode=%s field=%d ctx=%d, want mode=%s field=%d ctx=%d",
					mode, field, ctxNo, tc.wantMode, tc.wantCyc, tc.wantCtx)
			}
		})
	}
}
