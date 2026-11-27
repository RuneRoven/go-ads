package ads

import (
	"context"
	"errors"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"
)

// refusingPLC is a stub whose sum commands answer "service not supported" and
// counts the single requests a fallback would send instead.
type refusingPLC struct {
	srv     *scriptableServer
	sums    atomic.Int32 // sum requests of any kind
	singles atomic.Int32 // single reads and adds
}

func startRefusingPLC(t *testing.T) (*refusingPLC, *Client) {
	t.Helper()
	p := &refusingPLC{srv: startScriptableServer(t)}
	t.Cleanup(p.srv.stop)
	for _, g := range []Group{
		GroupSumupRead, GroupSumupReadEx, GroupSumupReadEx2, GroupSumupWrite,
		GroupSumupAddDeviceNotification, GroupSumupDeleteDeviceNotification,
	} {
		p.srv.onWriteReadCode(g, func([]byte) (ReturnCode, []byte) {
			p.sums.Add(1)
			return ReturnCodeDeviceServiceNotSupported, nil
		})
	}
	p.srv.onRead(Group(0x4020), func(uint32, uint32, uint32) (ReturnCode, []byte) {
		p.singles.Add(1)
		return ReturnCodeNoErrors, []byte{1, 2}
	})
	p.srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		p.singles.Add(1)
		return addNotifResponse{Handle: 7}
	})
	c, err := Dial(p.srv.host, p.srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return p, c
}

// R-CL-013: the raw Client returns a refused SumRead as it is; it sends no
// other sum read and no single reads.
func TestClient_SumReadRefusalIsReturned(t *testing.T) {
	p, c := startRefusingPLC(t)
	_, err := c.SumRead(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
	if !errors.Is(err, ReturnCodeDeviceServiceNotSupported) {
		t.Errorf("SumRead = %v, want the PLC's refusal", err)
	}
	if s, n := p.sums.Load(), p.singles.Load(); s != 1 || n != 0 {
		t.Errorf("sent %d sum and %d single requests, want 1 and 0", s, n)
	}
}

// R-CL-013: the raw Client sends an in-context mode as asked and returns the
// refusal; it does not add the notification one by one in a standard mode.
func TestClient_SumAddKeepsInContextMode(t *testing.T) {
	p, c := startRefusingPLC(t)
	req := SumNotificationRequest{Group: 0x4020, Length: 2, TransmissionMode: TransModeServerCycle2, CycleTime: 10 * time.Millisecond}
	_, err := c.SumAddDeviceNotification(context.Background(), []SumNotificationRequest{req})
	if !errors.Is(err, ReturnCodeDeviceServiceNotSupported) {
		t.Errorf("SumAddDeviceNotification = %v, want the PLC's refusal", err)
	}
	if n := p.singles.Load(); n != 0 {
		t.Errorf("sent %d single adds, want none", n)
	}
}

// R-CL-013: the raw Client remembers nothing: a refused sum command is sent
// again on the next call.
func TestClient_RemembersNothing(t *testing.T) {
	p, c := startRefusingPLC(t)
	for range 2 {
		_, _ = c.SumRead(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
		_, _ = c.SumWrite(context.Background(), []SumWriteRequest{{Group: 0x4020, Data: []byte{1}}})
		_, _ = c.SumDeleteDeviceNotification(context.Background(), []uint32{7})
	}
	if s := p.sums.Load(); s != 6 {
		t.Errorf("sent %d sum requests over two rounds of three calls, want 6", s)
	}
}

// R-SES-029: the Session's path falls back to single reads where the PLC has
// no sum read, and remembers it for the connection.
func TestSession_SumReadFallsBackToSingles(t *testing.T) {
	p, c := startRefusingPLC(t)
	for range 2 {
		res, err := c.sumReadWithFallback(context.Background(), []SumReadRequest{{Group: 0x4020, Length: 2}})
		if err != nil || len(res) != 1 || res[0].Error != ReturnCodeNoErrors {
			t.Fatalf("sumReadWithFallback = %v, %v; want one good result", res, err)
		}
	}
	if s, n := p.sums.Load(), p.singles.Load(); s != 3 || n != 2 {
		t.Errorf("sent %d sum and %d single requests, want 3 (probed once) and 2", s, n)
	}
}

// R-CL-014: an outcome the raw Client returns is not also logged at Warn or
// Error; the caller decides what a refusal means.
func TestClient_ReturnedOutcomesAreNotLogged(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse {
		return addNotifResponse{Error: ReturnCodeDeviceSymbolNoFound}
	})
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode { return ReturnCodeDeviceInvalidSize })
	logs := &testLogHandler{}
	c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 2*time.Second, WithClientLogger(slog.New(logs)))
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	defer c.Close()
	if _, err := c.AddDeviceNotification(context.Background(), 0x4020, 0, 2, TransModeServerOnChange, 0, 0); err == nil {
		t.Fatal("AddDeviceNotification succeeded against a refusing PLC")
	}
	if err := c.DeleteDeviceNotification(context.Background(), 7); err == nil {
		t.Fatal("DeleteDeviceNotification succeeded against a refusing PLC")
	}
	for _, r := range logs.all() {
		if r.Level >= slog.LevelWarn {
			t.Errorf("logged %v %q for an outcome the caller already gets", r.Level, r.Message)
		}
	}
}
