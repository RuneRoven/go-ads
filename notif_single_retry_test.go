package ads

import (
	"context"
	"encoding/binary"
	"sync/atomic"
	"testing"
	"time"
)

// A PLC that refuses an item of a batched add with 0x704 may still accept the
// same subscription as a single add in a standard mode; the session asks once.
func TestAddSymbolNotifications_BatchRefusal704RetriesOnceAsSingleAdd(t *testing.T) {
	cases := []struct {
		name       string
		single     ReturnCode
		wantHandle uint32
		wantErr    ReturnCode
	}{
		{name: "single add accepted", single: ReturnCodeNoErrors, wantHandle: 0x2001},
		{name: "single add refused too", single: ReturnCodeDeviceInvalidAccess, wantErr: ReturnCodeDeviceInvalidAccess},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
				return buildSumAddNotifPayload([]sumNotifResponse{{Error: ReturnCodeDeviceInvalidAccess}})
			})
			var singles atomic.Int32
			var sentMode atomic.Uint32
			srv.onAddDeviceNotification(func(req addNotifRequest) addNotifResponse {
				singles.Add(1)
				sentMode.Store(req.TransMode)
				if tc.single != ReturnCodeNoErrors {
					return addNotifResponse{Error: tc.single}
				}
				return addNotifResponse{Handle: 0x2001}
			})
			sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
			seedContextSymbol(sess, "MAIN.x", 1)

			ch := make(chan *Update, 1)
			cfg := NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerCycle2, CycleTime: 10 * time.Millisecond}
			res, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, ch)
			if err != nil {
				t.Fatalf("AddSymbolNotifications: %v", err)
			}
			if n := singles.Load(); n != 1 {
				t.Fatalf("single adds = %d, want exactly 1", n)
			}
			if m := TransMode(sentMode.Load()); m != TransModeServerCycle {
				t.Errorf("single add mode = %v, want the standard mode %v", m, TransModeServerCycle)
			}
			if len(res) != 1 || res[0].Handle != tc.wantHandle || res[0].Error != tc.wantErr {
				t.Errorf("result = %+v, want handle %#x error %v", res, tc.wantHandle, tc.wantErr)
			}
		})
	}
}

// A handle the PLC returns together with an error is registered on the PLC
// all the same; the session deletes it rather than leaving it to stream.
func TestAddSymbolNotifications_HandleWithErrorIsDeleted(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	const stray = 0x3003
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(_ []byte) []byte {
		return buildSumAddNotifPayload([]sumNotifResponse{{Error: ReturnCodeDeviceInvalidData, Handle: stray}})
	})
	deleted := make(chan uint32, 8)
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		for i := 0; i+4 <= len(req); i += 4 {
			deleted <- binary.LittleEndian.Uint32(req[i:])
		}
		return buildSumDeleteNotifPayload(make([]ReturnCode, len(req)/4))
	})
	srv.onDeleteDeviceNotification(func(h uint32) ReturnCode {
		deleted <- h
		return ReturnCodeNoErrors
	})
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	seedContextSymbol(sess, "MAIN.x", 0)

	ch := make(chan *Update, 1)
	cfg := NotificationConfig{SymbolName: "MAIN.x", TransmissionMode: TransModeServerCycle, CycleTime: 10 * time.Millisecond}
	if _, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg}, ch); err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case h := <-deleted:
			if h == stray {
				return
			}
		case <-deadline:
			t.Fatalf("handle %#x returned with an error was never deleted", stray)
		}
	}
}
