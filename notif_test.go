package ads

import (
	"bytes"
	"context"
	"encoding/binary"
	"log/slog"
	"math"
	"testing"
	"time"
)

func TestDurationToADSTicks(t *testing.T) {
	tests := []struct {
		name    string
		d       time.Duration
		wantErr bool
		want    uint32
	}{
		{"zero", 0, false, 0},
		{"1ms", time.Millisecond, false, 10_000},
		{"max valid", time.Duration(math.MaxUint32) * 100 * time.Nanosecond, false, math.MaxUint32},
		{"negative", -time.Millisecond, true, 0},
		{"overflow", time.Duration(math.MaxUint32)*100*time.Nanosecond + 100*time.Nanosecond, true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := durationToADSTicks(tt.d, "test")
			if (err != nil) != tt.wantErr {
				t.Fatalf("durationToADSTicks(%v) error = %v, wantErr %v", tt.d, err, tt.wantErr)
			}
			if !tt.wantErr && got != tt.want {
				t.Errorf("durationToADSTicks(%v) = %d, want %d", tt.d, got, tt.want)
			}
		})
	}
}

// Verify that sending to a closed user channel does NOT panic the listen goroutine.
// Go runtime panics on send-to-closed-channel regardless of select default,
// so deliverNotification must guard with defer recover().
// Validates: R-NOT-006.
func TestDeliverNotification_ClosedChannelDoesNotPanic(t *testing.T) {
	ch := make(chan *Update, 1)
	close(ch)

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("expected no panic, got recovered panic: %v", r)
		}
	}()

	conn := &Session{lifecycle: newTestLifecycle(), logger: getDefaultLogger()}
	ctx := context.Background()
	update := &Update{Variable: "x", Value: "1", TimeStamp: time.Now()}

	conn.deliverNotification(ctx, ch, update, 42, "x")
}

// Verify normal happy-path delivery on an open buffered channel.
// Validates: R-NOT-006.
func TestDeliverNotification_DeliversOnOpenChannel(t *testing.T) {
	ch := make(chan *Update, 1)
	conn := &Session{lifecycle: newTestLifecycle(), logger: getDefaultLogger()}
	ctx := context.Background()
	update := &Update{Variable: "x", Value: "1", TimeStamp: time.Now()}

	conn.deliverNotification(ctx, ch, update, 42, "x")

	select {
	case got := <-ch:
		if got != update {
			t.Errorf("got %v, want %v", got, update)
		}
	default:
		t.Errorf("update was not delivered to channel")
	}
}

// Verify drop on full buffered channel (default branch of select fires).
// Validates: R-NOT-006.
func TestDeliverNotification_DropsWhenChannelFull(t *testing.T) {
	ch := make(chan *Update, 1)
	ch <- &Update{Variable: "filler"} // fill buffer

	defer func() {
		if r := recover(); r != nil {
			t.Errorf("expected no panic, got recovered panic: %v", r)
		}
	}()

	conn := &Session{lifecycle: newTestLifecycle(), logger: getDefaultLogger()}
	ctx := context.Background()
	update := &Update{Variable: "x", Value: "1", TimeStamp: time.Now()}

	conn.deliverNotification(ctx, ch, update, 42, "x")
	// Should drop without panic; channel still has only the filler.
	if len(ch) != 1 {
		t.Errorf("expected channel to keep filler, got len=%d", len(ch))
	}
}

// DeviceNotification parsing — binary packet tests

// Validates: R-NOT-005, R-NOT-012.
func TestDeviceNotification_SingleSample(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	// Register a notification for handle 42
	ch := make(chan *Update, 10)
	sym := &symbol{
		FullName: "MAIN.testVar",
		DataType: "INT",
		Length:   2,
	}
	conn.notifications.activeNotifications[42] = activeNotification{Sym: sym, Ch: ch}
	conn.cache.symbols[symbolKey(sym.FullName)] = sym

	// Build INT value = 1234
	data := make([]byte, 2)
	binary.LittleEndian.PutUint16(data, 1234)

	// Windows FILETIME for 2024-01-01 00:00:00 UTC
	// = (Unix epoch offset + unix timestamp) * ticks per second
	unixTS := int64(1704067200) // 2024-01-01 00:00:00 UTC
	filetime := uint64((unixTS + secToUnixEpoch) * windowsTick)

	packet := buildNotificationPacket(42, filetime, data)
	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("DeviceNotification error: %v", err)
	}

	select {
	case update := <-ch:
		if update.Variable != "MAIN.testVar" {
			t.Errorf("variable = %q, want %q", update.Variable, "MAIN.testVar")
		}
		if update.Value != "1234" {
			t.Errorf("value = %q, want %q", update.Value, "1234")
		}
		// Verify timestamp is approximately correct (within a second)
		expectedTime := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
		if update.TimeStamp.Sub(expectedTime).Abs() > time.Second {
			t.Errorf("timestamp = %v, want ~%v", update.TimeStamp, expectedTime)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for notification")
	}
}

// Validates: R-NOT-007 (partial).
func TestDeviceNotification_UnknownHandle(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	// No notifications registered — handle 99 is unknown
	data := make([]byte, 2)
	binary.LittleEndian.PutUint16(data, 42)
	packet := buildNotificationPacket(99, 0, data)

	// Should not error, just log warning
	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// Validates: R-NOT-007.
func TestDeviceNotification_UnknownHandleDuringClose(t *testing.T) {
	handler := &testLogHandler{}
	conn := newTestConnection()
	conn.logger = slog.New(handler)
	conn.lifecycle.closedCh = make(chan struct{})
	defer conn.lifecycle.shutdown()

	// Mark connection as closed via the FSM (flag removed in Phase 3.b).
	conn.lifecycle.state.set(SessionStateClosed)
	close(conn.lifecycle.closedCh)

	data := make([]byte, 2)
	binary.LittleEndian.PutUint16(data, 42)
	packet := buildNotificationPacket(99, 0, data)

	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// During Close(), stale notifications should be Debug, not Warn
	rec := handler.findByMessage("received notification for deleted handle")
	if rec == nil {
		t.Fatal("expected debug log for stale notification during close")
	}
	if rec.Level != slog.LevelDebug {
		t.Errorf("expected Debug level during close, got %v", rec.Level)
	}
}

// Validates: R-NOT-007.
func TestDeviceNotification_UnknownHandleNormalCondition(t *testing.T) {
	handler := &testLogHandler{}
	conn := newTestConnection()
	conn.logger = slog.New(handler)
	defer conn.lifecycle.shutdown()

	// No close, no recent reconnect — should be Warn
	data := make([]byte, 2)
	binary.LittleEndian.PutUint16(data, 42)
	packet := buildNotificationPacket(99, 0, data)

	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	rec := handler.findByAttr("code", string(CodeNotifOrphanHandle))
	if rec == nil {
		t.Fatal("expected warn log for unknown handle in normal conditions")
	}
	if rec.Level != slog.LevelWarn {
		t.Errorf("expected Warn level in normal conditions, got %v", rec.Level)
	}
}

// Validates: R-NOT-005 (partial).
func TestDeviceNotification_MultipleStampsAndSamples(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	ch := make(chan *Update, 10)
	sym1 := &symbol{FullName: "var1", DataType: "BYTE", Length: 1}
	sym2 := &symbol{FullName: "var2", DataType: "BYTE", Length: 1}
	conn.notifications.activeNotifications[1] = activeNotification{Sym: sym1, Ch: ch}
	conn.notifications.activeNotifications[2] = activeNotification{Sym: sym2, Ch: ch}
	conn.cache.symbols[symbolKey(sym1.FullName)] = sym1
	conn.cache.symbols[symbolKey(sym2.FullName)] = sym2

	stamps := []struct {
		timestamp uint64
		samples   []struct {
			handle uint32
			data   []byte
		}
	}{
		{
			timestamp: 0,
			samples: []struct {
				handle uint32
				data   []byte
			}{
				{1, []byte{10}},
				{2, []byte{20}},
			},
		},
		{
			timestamp: 0,
			samples: []struct {
				handle uint32
				data   []byte
			}{
				{1, []byte{30}},
			},
		},
	}

	packet := buildNotificationPacketMultiSample(stamps)
	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("error: %v", err)
	}

	// Should receive 3 updates total
	var updates []*Update
	for i := 0; i < 3; i++ {
		select {
		case u := <-ch:
			updates = append(updates, u)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out after %d updates", len(updates))
		}
	}
	if len(updates) != 3 {
		t.Errorf("expected 3 updates, got %d", len(updates))
	}
}

// Validates: R-CMD-007.
func TestDeviceNotification_EmptyPacket(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	// Too short — should return error
	err := conn.drivePacket(conn.lifecycle.ctx, []byte{1, 2, 3})
	if err == nil {
		t.Error("expected error for truncated packet")
	}
}

// Validates: NO-SPEC.
func TestDeviceNotification_ZeroStamps(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	// Valid header with 0 stamps
	buf := new(bytes.Buffer)
	binary.Write(buf, binary.LittleEndian, uint32(8)) // length
	binary.Write(buf, binary.LittleEndian, uint32(0)) // 0 stamps

	err := conn.drivePacket(conn.lifecycle.ctx, buf.Bytes())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

// Validates: R-CMD-007 (sum-up).
func TestDeviceNotification_SampleSizeExceedsData(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	buf := new(bytes.Buffer)
	binary.Write(buf, binary.LittleEndian, uint32(100))      // length (fake)
	binary.Write(buf, binary.LittleEndian, uint32(1))        // 1 stamp
	binary.Write(buf, binary.LittleEndian, uint64(0))        // timestamp
	binary.Write(buf, binary.LittleEndian, uint32(1))        // 1 sample
	binary.Write(buf, binary.LittleEndian, uint32(42))       // handle
	binary.Write(buf, binary.LittleEndian, uint32(99999999)) // size > remaining

	err := conn.drivePacket(conn.lifecycle.ctx, buf.Bytes())
	if err == nil {
		t.Error("expected error for sample size exceeding data")
	}
}

// Validates: R-PARSE-007 (BOOL).
func TestDeviceNotification_BoolType(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	ch := make(chan *Update, 5)
	sym := &symbol{FullName: "MAIN.bFlag", DataType: "BOOL", Length: 1}
	conn.notifications.activeNotifications[10] = activeNotification{Sym: sym, Ch: ch}
	conn.cache.symbols[symbolKey(sym.FullName)] = sym

	packet := buildNotificationPacket(10, 0, []byte{1})
	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("error: %v", err)
	}

	select {
	case u := <-ch:
		if u.Value != "true" {
			t.Errorf("BOOL value = %q, want %q", u.Value, "true")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out")
	}
}

// Validates: R-PARSE-005 + R-PARSE-007 (STRING).
func TestDeviceNotification_StringType(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	ch := make(chan *Update, 5)
	sym := &symbol{FullName: "MAIN.sName", DataType: "STRING", Length: 20}
	conn.notifications.activeNotifications[11] = activeNotification{Sym: sym, Ch: ch}
	conn.cache.symbols[symbolKey(sym.FullName)] = sym

	strData := make([]byte, 20)
	copy(strData, "Hello\x00")

	packet := buildNotificationPacket(11, 0, strData)
	err := conn.drivePacket(conn.lifecycle.ctx, packet)
	if err != nil {
		t.Fatalf("error: %v", err)
	}

	select {
	case u := <-ch:
		if u.Value != "Hello" {
			t.Errorf("STRING value = %q, want %q", u.Value, "Hello")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out")
	}
}

// Notification timestamp conversion

// TestWindowsFiletimeConversion drives literal Windows FILETIME values (external references)
// through deviceNotification → handleNotification and asserts Update.TimeStamp. Re-deriving the
// encoding from the same constants would let a constant drift shift both sides and still pass.
// Validates: R-NOT-012 (Windows-100ns to time.Time conversion).
func TestWindowsFiletimeConversion(t *testing.T) {
	tests := []struct {
		name     string
		filetime uint64    // raw Windows FILETIME, externally calculated.
		want     time.Time // expected UTC instant.
	}{
		// Unix epoch, 1970-01-01 00:00:00 UTC.
		// 11644473600 sec since 1601-01-01, * 10^7 ticks/sec.
		{"unix_epoch", 116444736000000000, time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)},
		// Y2K, 2000-01-01 00:00:00 UTC.
		// (11644473600 + 946684800) * 10^7.
		{"y2k", 125911584000000000, time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)},
		// 2024-01-01 00:00:00 UTC.
		// (11644473600 + 1704067200) * 10^7.
		{"2024", 133485408000000000, time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conn := newTestConnection()
			defer conn.lifecycle.shutdown()

			ch := make(chan *Update, 1)
			sym := &symbol{
				FullName: "MAIN.x",
				DataType: "INT",
				Length:   2,
			}
			conn.notifications.activeNotifications[7] = activeNotification{Sym: sym, Ch: ch}
			conn.cache.symbols[symbolKey(sym.FullName)] = sym

			data := make([]byte, 2)
			binary.LittleEndian.PutUint16(data, 1)
			packet := buildNotificationPacket(7, tt.filetime, data)

			if err := conn.drivePacket(conn.lifecycle.ctx, packet); err != nil {
				t.Fatalf("drivePacket: %v", err)
			}

			select {
			case update := <-ch:
				if !update.TimeStamp.Equal(tt.want) {
					t.Errorf("TimeStamp = %v, want %v", update.TimeStamp.UTC(), tt.want)
				}
			case <-time.After(time.Second):
				t.Fatal("no update received")
			}
		})
	}
}

// TestNotification_TerminalZeroByteSample_TriggersDetection: after an online change TC3 drops the
// old handle silently and sends one 0-byte terminal sample; the listener must intercept it BEFORE
// the parse-error log and fire the online-change callback with ReasonSymbolNotFound, delivering
// no Update. Validates: R-CACHE-009 supplementary detection + R-NOT-016 (callback reason).
func TestNotification_TerminalZeroByteSample_TriggersDetection(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()

	cbReason := make(chan Reason, 1)
	conn.versionStrategy = SymbolVersionIgnore
	conn.versionCallback = func(r Reason) {
		select {
		case cbReason <- r:
		default:
		}
	}

	ch := make(chan *Update, 4)
	sym := &symbol{
		FullName: "MAIN.x",
		DataType: "DINT",
		Length:   4,
	}
	conn.notifications.activeNotifications[42] = activeNotification{Sym: sym, Ch: ch}
	conn.cache.symbols[symbolKey(sym.FullName)] = sym

	// Inject a 0-byte terminal sample. drivePacket may or may not error; what matters is the callback
	// firing with ReasonSymbolNotFound BEFORE the (downgraded) parse log.
	packet := buildNotificationPacket(42, 0, []byte{})
	if err := conn.drivePacket(conn.lifecycle.ctx, packet); err != nil {
		t.Logf("drivePacket err (acceptable, detection still must fire): %v", err)
	}

	select {
	case r := <-cbReason:
		if r != ReasonSymbolNotFound {
			t.Errorf("callback reason = %q, want %q", r, ReasonSymbolNotFound)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("0-byte terminal sample did not trigger online-change callback")
	}

	// No Update delivered for dead handle — terminal sample, not a value.
	select {
	case u := <-ch:
		t.Errorf("unexpected Update delivered for terminal 0-byte sample: %+v", u)
	case <-time.After(50 * time.Millisecond):
		// expected: nothing on the channel
	}
}

// Validates: R-NOT-016 + R-NOT-017 — Ignore strategy flags next sample
// Stale=true, Reason=detected reason; flag is one-shot.
func TestNotification_StaleFlag_OneShotAfterDetection(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()

	ch := make(chan *Update, 4)
	sym := &symbol{
		FullName: "MAIN.x", DataType: "INT", Length: 2,
	}
	const handle uint32 = 7
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[handle] = activeNotification{Sym: sym, Ch: ch}
	sess.notifications.lock.Unlock()
	sess.cache.lock.Lock()
	sess.cache.symbols[symbolKey(sym.FullName)] = sym
	sess.cache.lock.Unlock()

	// Mark stale (simulates prior R-CACHE-009 detection under Ignore).
	sess.markSymbolStale(handle, ReasonSymbolVersionInvalid)

	// First sample: must carry Stale=true.
	pkt := buildNotificationPacket(handle, 0, []byte{0x01, 0x00})
	if err := sess.drivePacket(sess.lifecycle.ctx, pkt); err != nil {
		t.Fatalf("drivePacket #1: %v", err)
	}
	select {
	case u := <-ch:
		if u.Stale == nil || u.Stale.Reason != ReasonSymbolVersionInvalid || u.Stale.Code != CodeSymbolStaleDetected {
			t.Errorf("first sample: got Stale=%v, want Reason=%q and Code %s",
				u.Stale, ReasonSymbolVersionInvalid, CodeSymbolStaleDetected)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no first sample")
	}

	// Second sample: flag consumed, must NOT be Stale.
	pkt2 := buildNotificationPacket(handle, 0, []byte{0x02, 0x00})
	if err := sess.drivePacket(sess.lifecycle.ctx, pkt2); err != nil {
		t.Fatalf("drivePacket #2: %v", err)
	}
	select {
	case u := <-ch:
		if u.Stale != nil {
			t.Errorf("second sample: got Stale=%+v, want nil", u.Stale)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no second sample")
	}
}

// Validates: R-CACHE-012 + R-NOT-017 — Ignore strategy detection marks ALL
// active handles, not just the one that triggered detection.
func TestNotification_StaleFlag_IgnoreMarksAllHandles(t *testing.T) {
	sess := newTestConnection()
	defer sess.lifecycle.shutdown()
	sess.versionStrategy = SymbolVersionIgnore

	const h1, h2 uint32 = 11, 22
	sess.notifications.lock.Lock()
	sess.notifications.activeNotifications[h1] = activeNotification{Sym: &symbol{FullName: "a"}}
	sess.notifications.activeNotifications[h2] = activeNotification{Sym: &symbol{FullName: "b"}}
	sess.notifications.lock.Unlock()

	// Trigger detection through the strategy dispatcher.
	stale, reason := sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
	if !stale {
		t.Fatal("expected stale=true")
	}
	if reason != ReasonSymbolVersionInvalid {
		t.Fatalf("reason = %q, want %q", reason, ReasonSymbolVersionInvalid)
	}

	r1, ok1 := sess.consumeStaleFlag(h1)
	r2, ok2 := sess.consumeStaleFlag(h2)
	if !ok1 || r1 != ReasonSymbolVersionInvalid {
		t.Errorf("h1: ok=%v reason=%q", ok1, r1)
	}
	if !ok2 || r2 != ReasonSymbolVersionInvalid {
		t.Errorf("h2: ok=%v reason=%q", ok2, r2)
	}
}

// TestNotification_ListenerPathTriggersIgnoreMarksOtherHandles: end-to-end from listener-path
// 0-byte terminal detection through the Ignore branch; a terminal sample on Hdead marks every
// OTHER active handle stale (Stale=true on next delivery). Validates: R-CACHE-009 + R-CACHE-012 +
// R-NOT-016 + R-NOT-017.
func TestNotification_ListenerPathTriggersIgnoreMarksOtherHandles(t *testing.T) {
	conn := newTestConnection()
	defer conn.lifecycle.shutdown()
	conn.versionStrategy = SymbolVersionIgnore

	cbReason := make(chan Reason, 1)
	conn.versionCallback = func(r Reason) {
		select {
		case cbReason <- r:
		default:
		}
	}

	const hDead, hLive uint32 = 100, 200
	chDead := make(chan *Update, 4)
	chLive := make(chan *Update, 4)
	symDead := &symbol{FullName: "MAIN.dead", DataType: "DINT", Length: 4}
	symLive := &symbol{FullName: "MAIN.live", DataType: "INT", Length: 2}

	conn.notifications.activeNotifications[hDead] = activeNotification{Sym: symDead, Ch: chDead}
	conn.notifications.activeNotifications[hLive] = activeNotification{Sym: symLive, Ch: chLive}
	conn.cache.symbols[symbolKey(symDead.FullName)] = symDead
	conn.cache.symbols[symbolKey(symLive.FullName)] = symLive

	// Inject 0-byte terminal sample on hDead — listener path fires
	// handleStaleDetection(0x710), Ignore branch must mark BOTH handles.
	terminal := buildNotificationPacket(hDead, 0, []byte{})
	if err := conn.drivePacket(conn.lifecycle.ctx, terminal); err != nil {
		t.Logf("drivePacket terminal err (acceptable): %v", err)
	}

	// Callback must fire with symbol-not-found.
	select {
	case r := <-cbReason:
		if r != ReasonSymbolNotFound {
			t.Errorf("callback reason = %q, want %q", r, ReasonSymbolNotFound)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("callback did not fire from listener-path detection")
	}

	// Dead handle: by design no Update emitted.
	select {
	case u := <-chDead:
		t.Errorf("unexpected Update on dead handle: %+v", u)
	case <-time.After(50 * time.Millisecond):
	}

	// Live handle: next normal sample must carry Stale=true,
	// Reason=ReasonSymbolNotFound (Ignore branch marked it).
	livePkt := buildNotificationPacket(hLive, 0, []byte{0x05, 0x00})
	if err := conn.drivePacket(conn.lifecycle.ctx, livePkt); err != nil {
		t.Fatalf("drivePacket live: %v", err)
	}
	select {
	case u := <-chLive:
		if u.Stale == nil || u.Stale.Reason != ReasonSymbolNotFound {
			t.Errorf("live first post-detection sample: Stale=%v, want non-nil with Reason=%q",
				u.Stale, ReasonSymbolNotFound)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no live sample after listener-path detection")
	}

	// Live handle: second sample must NOT be Stale (one-shot consumed).
	livePkt2 := buildNotificationPacket(hLive, 0, []byte{0x06, 0x00})
	if err := conn.drivePacket(conn.lifecycle.ctx, livePkt2); err != nil {
		t.Fatalf("drivePacket live #2: %v", err)
	}
	select {
	case u := <-chLive:
		if u.Stale != nil {
			t.Errorf("live second sample: Stale=%+v, want nil", u.Stale)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("no live sample #2")
	}
}

// Validates: consumeStaleFlag idempotency.
func TestSession_ConsumeStaleFlag_IdempotentSecondCallEmpty(t *testing.T) {
	sess := newNotifTestSession()
	sess.notifications.activeNotifications[99] = activeNotification{Sym: &symbol{FullName: "a"}}
	sess.markSymbolStale(99, ReasonSymbolNotFound)
	r, ok := sess.consumeStaleFlag(99)
	if !ok || r != ReasonSymbolNotFound {
		t.Errorf("first consume: ok=%v r=%q", ok, r)
	}
	r2, ok2 := sess.consumeStaleFlag(99)
	if ok2 || r2 != "" {
		t.Errorf("second consume: ok=%v r=%q, want (false, \"\")", ok2, r2)
	}
}

// --- Fix 1 (orphan-Delete on unknown handle) ---

// orphanReported reports whether dispatch handed h to the subs table.
func orphanReported(sess *Session, h uint32) bool {
	sess.notifications.orphanMu.Lock()
	defer sess.notifications.orphanMu.Unlock()
	_, ok := sess.notifications.orphanSeen[h]
	return ok
}

// An unknown handle past the first-sample window is reported, each handle on its own.
func TestOrphanReport_UnknownHandlesAreReported(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	sess.notifications.lastSubscribeNs.Store(monoAt(-1 * time.Second))
	for _, h := range []uint32{0xAAA, 0xBBB, 0xCCC} {
		if err := sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(h, 0, []byte{0x00})); err != nil {
			t.Fatalf("drivePacket: %v", err)
		}
		if !orphanReported(sess, h) {
			t.Errorf("unknown handle 0x%X was not reported", h)
		}
	}
}

// Within the first-sample window an unknown handle is most likely our own pending add.
func TestOrphanReport_SuppressedDuringRaceWindow(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	sess.notifications.lastSubscribeNs.Store(monoNanos())
	_ = sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(0xBEEF, 0, []byte{0x42}))
	if orphanReported(sess, 0xBEEF) {
		t.Error("a handle inside the first-sample window was reported as an orphan")
	}
}

// While reconnecting, unknown handles belong to the connection being replaced.
func TestOrphanReport_SuppressedDuringReconnect(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	sess, c := newWiredTestSession(t, srv)
	c.SetNotificationHandler(sess.handleNotification)
	sess.notifications.lastSubscribeNs.Store(monoAt(-1 * time.Second))
	sess.lifecycle.state.value.Store(uint32(SessionStateReconnecting))
	_ = sess.drivePacket(sess.lifecycle.ctx, buildNotificationPacket(0x1111, 0, []byte{0x00}))
	if orphanReported(sess, 0x1111) {
		t.Error("a handle seen while reconnecting was reported as an orphan")
	}
}

// Orphan samples interleaved with healthy ones must still produce one Warn.
// The previous throttle reset its counter on every owned sample, so after a
// reconnect -- the one time orphans actually arrive in bulk -- the episode ended
// on the next healthy sample and every orphan warned again.
func TestDeviceNotification_UnknownHandleWarnsOnceWhileInterleaved(t *testing.T) {
	handler := &testLogHandler{}
	conn := newTestConnection()
	conn.logger = slog.New(handler)
	defer conn.lifecycle.shutdown()

	owned := uint32(0xA1)
	preSeedTypedSymbol(conn, "MAIN.owned", owned)
	ch := make(chan *Update, 64)
	conn.notifications.lock.Lock()
	conn.notifications.activeNotifications[owned] = activeNotification{
		Sym: conn.cache.symbols[symbolKey("MAIN.owned")], Ch: ch,
	}
	conn.notifications.lock.Unlock()

	data := make([]byte, 2)
	binary.LittleEndian.PutUint16(data, 42)
	for i := 0; i < 20; i++ {
		// One orphan, then one owned, repeatedly: the shape after a reconnect.
		if err := conn.drivePacket(conn.lifecycle.ctx, buildNotificationPacket(uint32(0x900+i), 0, data)); err != nil {
			t.Fatalf("orphan packet %d: %v", i, err)
		}
		if err := conn.drivePacket(conn.lifecycle.ctx, buildNotificationPacket(owned, 0, data)); err != nil {
			t.Fatalf("owned packet %d: %v", i, err)
		}
	}

	warns := 0
	for _, rec := range handler.recordsByLevel(slog.LevelWarn) {
		if rec.Attrs["code"] == string(CodeNotifOrphanHandle) {
			warns++
		}
	}
	if warns != 1 {
		t.Errorf("got %d warns for 20 interleaved orphans, want 1 — the throttle resets on owned samples again", warns)
	}
}

// A slow consumer loses samples per sample; the log says so once per interval
// with a count, not once per dropped sample.
func TestSlowConsumer_ReportsOncePerInterval(t *testing.T) {
	ch := make(chan *Update, 1)
	ch <- &Update{Variable: "filler"}
	logs := &testLogHandler{}
	sess := &Session{lifecycle: newTestLifecycle(), logger: slog.New(logs)}
	for range 50 {
		sess.deliverNotification(context.Background(), ch, &Update{Variable: "x"}, 42, "x")
	}
	if n := logs.countByAttr("code", string(CodeNotifConsumerSlow)); n != 1 {
		t.Errorf("%d drop lines for 50 dropped samples, want 1", n)
	}
	sess.gate.last["consumerDrop"] = time.Now().Add(-orphanReportInterval)
	sess.deliverNotification(context.Background(), ch, &Update{Variable: "x"}, 42, "x")
	rec := logs.lastByMessage(codeText(CodeNotifConsumerSlow))
	if rec == nil || rec.attr("sinceLastReport") != "50" {
		t.Errorf("second report %+v, want sinceLastReport=50 (49 held back plus this one)", rec)
	}
}
