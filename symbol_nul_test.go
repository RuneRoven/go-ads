package ads

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Raw 0xF009 replies captured from a CX on TwinCAT 2.11.2234. For struct
// members and array elements NameLength counts the NUL terminator.
const (
	// .stMachineStatus.stMotor1.fSpeed: nameLen=33 for a 32-char name.
	tc211StructMemberReply = "4700000040400000c30f0000080000000500000002000000" +
		"2100050000002e53544d414348494e455354415455532e53544d4f544f52312e4653504545440000" +
		"4c5245414c0000"
	// .anCounters[1]: nameLen=15 for a 14-char name; the byte after it is '.', not NUL.
	tc211ArrayElementReply = "7100000040400000d7120000040000000300000001000000" +
		"0f0004003d002e414e434f554e544552535b315d002e44494e5400" +
		"205772697465206563686f202d20504c4320696e6372656d656e7473207768656e20616e79" +
		"207772697465207661726961626c65206368616e6765732000"
)

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("bad fixture: %v", err)
	}
	return b
}

func TestCString(t *testing.T) {
	cases := []struct {
		in   []byte
		want string
	}{
		{[]byte("MAIN.x"), "MAIN.x"},
		{[]byte("MAIN.x\x00"), "MAIN.x"},
		{[]byte("MAIN.x\x00junk"), "MAIN.x"},
		{[]byte{0}, ""},
		{nil, ""},
	}
	for _, c := range cases {
		if got := cString(c.in); got != c.want {
			t.Errorf("cString(%q) = %q, want %q", c.in, got, c.want)
		}
	}
}

func TestGetSymbolInfoByName_TC211NulCountedInName(t *testing.T) {
	cases := []struct {
		reply, wantName, wantType string
	}{
		{tc211StructMemberReply, ".STMACHINESTATUS.STMOTOR1.FSPEED", "LREAL"},
		{tc211ArrayElementReply, ".ANCOUNTERS[1]", "DINT"},
	}
	for _, c := range cases {
		t.Run(c.wantName, func(t *testing.T) {
			srv := startScriptableServer(t)
			defer srv.stop()
			reply := mustHex(t, c.reply)
			srv.onWriteRead(GroupSymbolInfoByNameEx, func(_ []byte) []byte { return reply })
			_, client := newWiredTestSession(t, srv)

			sym, err := client.GetSymbolInfoByName(context.Background(), strings.ToLower(c.wantName))
			if err != nil {
				t.Fatalf("GetSymbolInfoByName: %v", err)
			}
			if sym.FullName != c.wantName || sym.Name != c.wantName {
				t.Errorf("FullName=%q Name=%q, want %q", sym.FullName, sym.Name, c.wantName)
			}
			if sym.DataType != c.wantType {
				t.Errorf("DataType = %q, want %q", sym.DataType, c.wantType)
			}
			if strings.ContainsRune(sym.Comment, 0) {
				t.Errorf("Comment %q contains NUL", sym.Comment)
			}
		})
	}
}

func TestParseUploadSymbolInfoSymbols_TC211NulCountedInName(t *testing.T) {
	data := append(mustHex(t, tc211StructMemberReply), mustHex(t, tc211ArrayElementReply)...)
	syms, err := parseUploadSymbolInfoSymbols(context.Background(), data, nil, nil)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	for _, name := range []string{".STMACHINESTATUS.STMOTOR1.FSPEED", ".ANCOUNTERS[1]"} {
		sym, ok := syms[symbolKey(name)]
		if !ok {
			t.Errorf("%q missing from parsed table (%d entries)", name, len(syms))
			continue
		}
		if sym.FullName != name {
			t.Errorf("FullName = %q, want %q", sym.FullName, name)
		}
	}
}

// The customer symptom: every sample dropped with "notification target
// symbol no longer in cache" because the cache key carried the NUL.
func TestAddSymbolNotification_TC211NulName_DeliversSamples(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	reply := mustHex(t, tc211StructMemberReply)
	srv.onWriteRead(GroupSymbolInfoByNameEx, func(_ []byte) []byte { return reply })
	srv.onWriteRead(GroupSymbolHandleByName, func(_ []byte) []byte { return buildHandlePayload(7) })
	srv.onWrite(GroupSymbolReleaseHandle, func(_ uint32, _ uint32, _ []byte) ReturnCode { return ReturnCodeNoErrors })
	// Distinct handles: the heartbeat subscription takes one too.
	var nextHandle atomic.Uint32
	srv.onAddDeviceNotification(func(_ addNotifRequest) addNotifResponse {
		return addNotifResponse{Handle: 0x50 + nextHandle.Add(1), Error: ReturnCodeNoErrors}
	})
	srv.onDeleteDeviceNotification(func(_ uint32) ReturnCode { return ReturnCodeNoErrors })

	sess, client := newWiredTestSession(t, srv)
	client.SetNotificationHandler(sess.handleNotification)
	ctx := context.Background()

	ch := make(chan *Update, 1)
	notifHandle, err := sess.AddSymbolNotification(ctx, ".stMachineStatus.stMotor1.fSpeed", 0, 0, TransModeServerOnChange, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	sample := make([]byte, 8)
	binary.LittleEndian.PutUint64(sample, math.Float64bits(12.5))
	if err := sess.drivePacket(ctx, buildNotificationPacket(notifHandle, 0, sample)); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}
	select {
	case u := <-ch:
		if u.Variable != ".STMACHINESTATUS.STMOTOR1.FSPEED" {
			t.Errorf("Variable = %q", u.Variable)
		}
		if u.Value != "12.5" {
			t.Errorf("Value = %q, want 12.5", u.Value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("sample dropped: no update delivered")
	}
}

// The batched resolution path must cut the NUL TC2 2.11 counts into NameLength,
// or notifications for struct members and array elements are dropped again.
func TestPrefetch_TC211NulCountedInName_BatchPath(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	replies := map[string][]byte{
		".stmachinestatus.stmotor1.fspeed": mustHex(t, tc211StructMemberReply),
		".ancounters[1]":                   mustHex(t, tc211ArrayElementReply),
	}
	handles := map[string]uint32{".stmachinestatus.stmotor1.fspeed": 0x501, ".ancounters[1]": 0x502}
	srv.onSumReadWrite(func(count uint32, req []byte) (ReturnCode, []byte) {
		items := decodeHandleBatchRequest(t, count, req)
		codes := make([]ReturnCode, len(items))
		data := make([][]byte, len(items))
		for i, it := range items {
			name := strings.ToLower(string(it.payload[:len(it.payload)-1]))
			switch it.group {
			case uint32(GroupSymbolInfoByNameEx):
				data[i] = replies[name]
			case uint32(GroupSymbolHandleByName):
				data[i] = buildHandlePayload(handles[name])
			default:
				codes[i] = ReturnCodeDeviceServiceNotSupported
			}
		}
		return ReturnCodeNoErrors, buildSumRWResponse(codes, data)
	})
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		n := len(req) / 40
		resp := make([]byte, 8*n)
		for i := 0; i < n; i++ {
			binary.LittleEndian.PutUint32(resp[i*8+4:], 0x9100+uint32(i))
		}
		return resp
	})
	sess, client := newWiredTestSession(t, srv, WithoutNotificationHeartbeat())
	client.SetNotificationHandler(sess.handleNotification)
	ctx := context.Background()

	names := []string{".stMachineStatus.stMotor1.fSpeed", ".anCounters[1]"}
	ch := make(chan *Update, 4)
	results, err := sess.AddSymbolNotifications(ctx, []NotificationConfig{
		{SymbolName: names[0], TransmissionMode: TransModeServerOnChange},
		{SymbolName: names[1], TransmissionMode: TransModeServerOnChange},
	}, ch)
	if err != nil {
		t.Fatalf("AddSymbolNotifications: %v", err)
	}
	sess.cache.lock.Lock()
	for _, n := range names {
		if sym := sess.cache.symbols[symbolKey(n)]; sym == nil || strings.ContainsRune(sym.FullName, 0) {
			t.Errorf("%s cached as %+v, want a FullName without NUL", n, sym)
		}
	}
	sess.cache.lock.Unlock()

	sample := make([]byte, 8)
	binary.LittleEndian.PutUint64(sample, math.Float64bits(12.5))
	if err := sess.drivePacket(ctx, buildNotificationPacket(results[0].Handle, 0, sample)); err != nil {
		t.Fatalf("drivePacket: %v", err)
	}
	select {
	case u := <-ch:
		if strings.ContainsRune(u.Variable, 0) || u.Value != "12.5" {
			t.Errorf("update Variable=%q Value=%q, want a clean name and 12.5", u.Variable, u.Value)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no update for the struct member: the NUL bug is back on the batch path")
	}
}
