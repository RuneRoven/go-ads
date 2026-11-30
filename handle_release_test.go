package ads

import (
	"context"
	"encoding/binary"
	"strconv"
	"sync/atomic"
	"testing"
)

// releaseCounter counts single handle releases and sum-write releases on srv;
// sum writes answer success for every sub-request.
func releaseCounter(srv *scriptableServer) (*atomic.Int32, *atomic.Int32, *atomic.Int32) {
	var singles *atomic.Int32
	var sums *atomic.Int32
	var released *atomic.Int32
	singles, sums, released = &atomic.Int32{}, &atomic.Int32{}, &atomic.Int32{}
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		singles.Add(1)
		released.Add(1)
		return ReturnCodeNoErrors
	})
	srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
		sums.Add(1)
		n := len(req) / 16 // 12-byte descriptor + 4-byte handle each
		released.Add(int32(n))
		return make([]byte, 4*n)
	})
	return singles, sums, released
}

// Handles go back in sum writes of up to maxHandleBatch, not one request each:
// 5000 single releases took a Close 30-50 s over Wi-Fi.
func TestReleaseHandles_UsesSumWrites(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	singles, sums, released := releaseCounter(srv)
	_, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	handles := make([]uint32, 600)
	for i := range handles {
		handles[i] = uint32(0x1000 + i)
	}
	n, err := c.releaseHandles(context.Background(), handles)
	if err != nil || n != 600 {
		t.Fatalf("releaseHandles = %d, %v; want 600, nil", n, err)
	}
	if singles.Load() != 0 || sums.Load() != 3 || released.Load() != 600 {
		t.Errorf("singles=%d sums=%d released=%d, want 0 singles and 600 in 3 sum writes",
			singles.Load(), sums.Load(), released.Load())
	}
}

// Close's release step gives the cache's handles back in sum writes too.
func TestClose_ReleasesHandlesInSumWrites(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	singles, sums, released := releaseCounter(srv)
	sess, _ := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	sess.cache.lock.Lock()
	for i := range 300 {
		name := "MAIN.h" + strconv.Itoa(i)
		sess.cache.symbols[symbolKey(name)] = &symbol{FullName: name, Handle: uint32(0x2000 + i), Length: 4}
	}
	sess.cache.lock.Unlock()

	sess.releasePLCResources(false)
	if singles.Load() != 0 || sums.Load() != 2 || released.Load() != 300 {
		t.Errorf("singles=%d sums=%d released=%d, want 300 in 2 sum writes", singles.Load(), sums.Load(), released.Load())
	}
}

// A TwinCAT 2 PLC whose sum write accepts the request but refuses each handle
// release inside it (0x702, measured) gets them one by one, then for the rest
// of the connection.
func TestReleaseHandles_SumWriteRefusingReleasesFallsBack(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	var singles, sums atomic.Int32
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode {
		singles.Add(1)
		return ReturnCodeNoErrors
	})
	srv.onWriteRead(GroupSumupWrite, func(req []byte) []byte {
		sums.Add(1)
		n := len(req) / 16
		out := make([]byte, 0, 4*n)
		for range n {
			out = binary.LittleEndian.AppendUint32(out, uint32(ReturnCodeDeviceInvalidGroup))
		}
		return out
	})
	_, c := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())

	handles := make([]uint32, 300)
	for i := range handles {
		handles[i] = uint32(0x1000 + i)
	}
	n, err := c.releaseHandles(context.Background(), handles)
	if err != nil || n != 300 {
		t.Fatalf("releaseHandles = %d, %v; want all 300 released one by one", n, err)
	}
	if sums.Load() != 1 || singles.Load() != 300 {
		t.Errorf("sums=%d singles=%d, want 1 sum write (then no more) and 300 single releases", sums.Load(), singles.Load())
	}
	n, _ = c.releaseHandles(context.Background(), handles[:10])
	if n != 10 || sums.Load() != 1 {
		t.Errorf("second call: released %d with %d sum writes in total, want 10 and no new sum write", n, sums.Load())
	}
}
