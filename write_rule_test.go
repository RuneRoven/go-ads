package ads

import (
	"context"
	"encoding/binary"
	"testing"
	"testing/synctest"
	"time"
)

// writesSent counts the value writes that reached the fake PLC.
func writesSent(srv *scriptableServer) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if CommandID(binary.LittleEndian.Uint16(body[16:18])) != CommandIDWrite || len(body) < 36 {
			continue
		}
		if Group(binary.LittleEndian.Uint32(body[32:36])) == GroupSymbolValueByHandle {
			n++
		}
	}
	return n
}

// writeCase sets up how the fake PLC answers a value write.
type writeCase struct {
	name  string
	setup func(srv *scriptableServer)
}

var writeCases = []writeCase{
	// The connection drops after the write reached the PLC: it may be applied.
	{name: "transport error", setup: func(srv *scriptableServer) { srv.dropConnAlways(CommandIDWrite) }},
	// The PLC says the handle is stale: the cache refreshes, the write is not repeated.
	{name: "stale handle", setup: func(srv *scriptableServer) {
		srv.onWrite(GroupSymbolValueByHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode { return ReturnCodeDeviceSymbolNoFound })
	}},
	{name: "timeout", setup: func(srv *scriptableServer) {
		srv.delayBefore(CommandIDWrite, uint32(GroupSymbolValueByHandle), time.Hour)
	}},
}

// A write is sent exactly once, whatever goes wrong: a failed write may have
// been applied, and repeating it applies it twice. The caller decides.
func TestWrite_SentOnce(t *testing.T) {
	for _, tc := range writeCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := startPipeServer(t)
				newFakeHandlePLC(t, srv, "MAIN.a")
				sess := pipeSession(t, srv, WithAutoReconnect(true))
				if err := sess.Connect(context.Background()); err != nil {
					t.Fatalf("Connect: %v", err)
				}
				tc.setup(srv)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				if err := sess.WriteToSymbol(ctx, "MAIN.a", "5"); err == nil {
					t.Error("WriteToSymbol returned no error")
				}
				if got := writesSent(srv); got != 1 {
					t.Errorf("the write reached the PLC %d times, want exactly once", got)
				}
				sess.Close()
			})
		})
	}
}

func TestWriteMultiple_SentOnce(t *testing.T) {
	for _, tc := range writeCases {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				srv := startPipeServer(t)
				newFakeHandlePLC(t, srv, "MAIN.a")
				sess := pipeSession(t, srv, WithAutoReconnect(true))
				if err := sess.Connect(context.Background()); err != nil {
					t.Fatalf("Connect: %v", err)
				}
				tc.setup(srv)
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
				defer cancel()
				codes, err := sess.WriteMultipleSymbols(ctx, map[string]string{"MAIN.a": "5"})
				if err == nil && codes["MAIN.a"] == ReturnCodeNoErrors {
					t.Error("WriteMultipleSymbols reported success")
				}
				if got := writesSent(srv); got != 1 {
					t.Errorf("the write reached the PLC %d times, want exactly once", got)
				}
				sess.Close()
			})
		})
	}
}

// Reads, unlike writes, keep one retry across a reconnect: repeating a read
// changes nothing on the PLC.
func TestRead_RetriedOnceAcrossReconnect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		srv := startPipeServer(t)
		newFakeHandlePLC(t, srv, "MAIN.a")
		srv.onRead(GroupSymbolValueByHandle, func(_ uint32, _ uint32, length uint32) (ReturnCode, []byte) {
			return ReturnCodeNoErrors, make([]byte, length)
		})
		sess := pipeSession(t, srv, WithAutoReconnect(true))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		before := valueReads(srv)
		srv.dropConnAfter(CommandIDRead, 1)
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		if _, err := sess.ReadFromSymbol(ctx, "MAIN.a"); err != nil {
			t.Errorf("ReadFromSymbol after one dropped connection: %v", err)
		}
		if got := valueReads(srv) - before; got != 2 {
			t.Errorf("the read reached the PLC %d times, want twice (the original and one retry)", got)
		}
		sess.Close()
	})
}

func valueReads(srv *scriptableServer) int {
	n := 0
	for _, f := range srv.frames() {
		body := f[6:]
		if CommandID(binary.LittleEndian.Uint16(body[16:18])) == CommandIDRead && len(body) >= 36 &&
			Group(binary.LittleEndian.Uint32(body[32:36])) == GroupSymbolValueByHandle {
			n++
		}
	}
	return n
}
