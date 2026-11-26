package ads

import (
	"context"
	"encoding/binary"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

// The streak counts as stable only after a stretch of healthy ticks, and a
// recovery starts the stretch again.
func TestRecoveryStreak_StableAfterAStretch(t *testing.T) {
	r := recoveryStreak{stableTicks: 3}
	if r.stable {
		t.Error("before any healthy tick: want not stable")
	}
	for range 3 {
		r.healthyTick()
	}
	if !r.stable {
		t.Error("after a stable stretch: want stable")
	}
	r.attempt()
	if r.stable {
		t.Error("right after a recovery: want not stable until it holds again")
	}
}

// A PLC that carries fewer than requested keeps every entry requested: the
// rest are added once it can carry them again.
func TestRecovery_RestoresTheFullSetWhenThePLCCarriesFewer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		r.plc.capacity.Store(3)
		r.plc.dropHandles()
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := r.plc.liveUser(); got != 3 {
			t.Fatalf("%d user registrations while the PLC carries 3", got)
		}
		if got := r.sess.subsRequested.Load(); got != int64(len(contractNames)) {
			t.Errorf("%d requested while the PLC carries fewer, want all %d", got, len(contractNames))
		}
		r.plc.capacity.Store(0)
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if got := r.counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d delivering once the PLC carries them all", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// A cyclic subscription that stops on its own is re-added alone; the others
// keep their registrations.
func TestRecovery_StalledOneIsReAddedAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		before := r.plc.userAddCount()
		r.plc.mute(r.handles[0])
		time.Sleep(time.Minute)
		synctest.Wait()
		if got := r.plc.userAddCount() - before; got != 1 {
			t.Errorf("%d user adds after one subscription stalled, want 1", got)
		}
		if got := r.counts.delivering(time.Second); got != len(contractNames) {
			t.Errorf("%d of %d delivering after the stall", got, len(contractNames))
		}
		r.sess.Close()
	})
}

// Deleting a live subscription while another waits for the PLC removes only
// the deleted one from what is requested.
func TestDelete_KeepsTheWaitingSubscriptionsWanted(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames[:2])
		r.plc.capacity.Store(2)
		r.plc.sym.setName("MAIN.c", true)
		_, _ = r.sess.AddSymbolNotifications(context.Background(), cyclicConfigs("MAIN.c"), r.ch)
		if err := r.sess.DeleteDeviceNotification(context.Background(), r.handles[0]); err != nil {
			t.Fatalf("delete: %v", err)
		}
		if got := r.sess.subsRequested.Load(); got != 2 {
			t.Errorf("%d requested after deleting one of three, want 2", got)
		}
		time.Sleep(5 * time.Minute)
		synctest.Wait()
		if !r.counts.deliveringName("MAIN.c", time.Second) {
			t.Error("the waiting subscription did not come once a slot was free")
		}
		r.sess.Close()
	})
}

// A pass that ends short, because the PLC refused some adds, says so at Error
// once per episode.
func TestRecovery_PartialRestoreIsReportedAtError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		logs := &testLogHandler{}
		r := contractSession(t, contractNames, WithLogger(slog.New(logs)))
		r.plc.capacity.Store(3)
		r.plc.dropHandles()
		time.Sleep(3 * time.Minute)
		synctest.Wait()
		n := 0
		for _, rec := range logs.recordsByLevel(slog.LevelError) {
			if rec.Attrs["code"] == string(CodeNotifResubscribePartial) {
				n++
			}
		}
		if n != 1 {
			t.Errorf("%d Error records with %s for one short episode, want 1", n, CodeNotifResubscribePartial)
		}
		r.sess.Close()
	})
}

// Each delete answer lands in its own count; anything else is not gone.
func TestDeleteTally(t *testing.T) {
	tests := []struct {
		name  string
		codes []ReturnCode
		want  deleteTally
	}{
		{name: "deleted", codes: []ReturnCode{ReturnCodeNoErrors}, want: deleteTally{deleted: 1}},
		{name: "handle invalid", codes: []ReturnCode{ReturnCodeDeviceNotifyHandleInvalid}, want: deleteTally{handleGone: 1}},
		{name: "client unknown", codes: []ReturnCode{ReturnCodeDeviceClientUnknown}, want: deleteTally{clientGone: 1}},
		{name: "other refusal", codes: []ReturnCode{ReturnCodeDeviceServiceNotSupported}, want: deleteTally{}},
		{name: "mixed", codes: []ReturnCode{ReturnCodeNoErrors, ReturnCodeDeviceClientUnknown, ReturnCodeDeviceClientUnknown}, want: deleteTally{deleted: 1, clientGone: 2}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var got deleteTally
			for _, c := range tt.codes {
				got.add(c)
			}
			if got != tt.want {
				t.Errorf("tally of %v = %+v, want %+v", tt.codes, got, tt.want)
			}
		})
	}
}

// A sum delete (0xF086) answered with 0x715 per item is counted as a dropped
// client, as the one-by-one fallback is.
func TestRelease_SumDeleteCountsClientUnknown(t *testing.T) {
	srv := startScriptableServer(t)
	t.Cleanup(srv.stop)
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		n := len(req) / 4
		out := make([]byte, 0, 4*n)
		for range n {
			out = binary.LittleEndian.AppendUint32(out, uint32(ReturnCodeDeviceClientUnknown))
		}
		return out
	})
	sess, _ := newWiredTestSession(t, srv)

	tally := sess.releaseNotificationHandles(context.Background(), []uint32{0x11, 0x12, 0x13}, "test")
	if tally != (deleteTally{clientGone: 3}) {
		t.Errorf("tally %+v, want 3 client unknown", tally)
	}
}
