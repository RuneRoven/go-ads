package ads

import (
	"context"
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
