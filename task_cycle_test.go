package ads

import (
	"context"
	"encoding/binary"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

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
		field, ok := strings.CutPrefix(name, "twincat_systeminfovarlist._taskinfo[1].")
		if !ok {
			return nil
		}
		f := fields[field]
		return buildSymbolInfoPayload(name, "UDINT", "", group, f.offset, f.size, ADSTUint32, 0)
	})
	srv.onRead(group, func(_, offset, length uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, memory[offset : offset+length]
	})
	return &lookups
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

// Committing a subscription must not wait for the task table while holding
// notifications.lock: that lock is what every incoming sample needs.
func TestCommitNotification_DoesNotHoldDispatchWhileWaitingForTasks(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	seedTasks(sess, c, map[int]plcTask{1: {exists: true, cycle: 10 * time.Millisecond}})
	seedLoadedSymbol(sess, "MAIN.n")
	ch := make(chan *Update, 1)
	cfg := NotificationConfig{SymbolName: "MAIN.n", TransmissionMode: TransModeServerCycle, CycleTime: 100 * time.Millisecond}

	sess.plcTasksMu.Lock() // a task-table read in flight elsewhere
	done := make(chan error, 1)
	go func() { done <- sess.commitNotification(cfg, 7, ch, sess.epoch()) }()
	time.Sleep(50 * time.Millisecond)
	free := sess.notifications.lock.TryLock()
	if free {
		sess.notifications.lock.Unlock()
	}
	sess.plcTasksMu.Unlock()
	if err := <-done; err != nil {
		t.Fatalf("commitNotification: %v", err)
	}
	if !free {
		t.Error("notifications.lock was held while the commit waited for plcTasksMu")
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

// The task monitor reads the PLC from the heartbeat watcher. While the beat is
// silent those reads can only time out and delay the silence check, so they wait.
func TestTaskMonitor_SkippedWhileTheBeatIsSilent(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var nextHandle atomic.Uint32
	nextHandle.Store(0x700)
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: nextHandle.Add(1)}
	})
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode { return ReturnCodeNoErrors })
	sess, c := newWiredTestSession(t, srv,
		WithNotificationHeartbeat(100*time.Millisecond, 20),
		WithTaskMonitor(time.Minute))
	sess.taskMonitorInterval = 100 * time.Millisecond // the option's floor is 10 s
	c.SetNotificationHandler(sess.handleNotification)
	if !c.capabilities.SumAddNotifStateCAS(0, 2) || !c.capabilities.SumDeleteNotifStateCAS(0, 2) {
		t.Fatal("could not force the sum commands into the unsupported state")
	}
	preSeedTypedSymbol(sess, "MAIN.n", 0xF300)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.n", 0, 0, TransModeServerOnChange, make(chan *Update, 16)); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	time.Sleep(600 * time.Millisecond) // no beat at all
	if n := framesToPort(srv, realtimePort); n != 0 {
		t.Errorf("task monitor sent %d requests while the heartbeat was silent, want 0", n)
	}

	hb := sess.notifications.heartbeatHandle.Load()
	for range 8 {
		if err := sess.drivePacket(sess.currentLifecycleCtx(), buildNotificationPacket(hb, 0, []byte{1})); err != nil {
			t.Fatalf("drivePacket: %v", err)
		}
		time.Sleep(60 * time.Millisecond)
	}
	if framesToPort(srv, realtimePort) == 0 {
		t.Error("task monitor never ran while the heartbeat was arriving")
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
