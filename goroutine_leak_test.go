package ads

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// libraryGoroutines counts the live goroutines started by this package's
// non-test code, keyed by the function that started them.
func libraryGoroutines() (map[string]int, string) {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	counts := map[string]int{}
	var owned []string
	for _, g := range strings.Split(string(buf), "\n\n") {
		i := strings.Index(g, "\ncreated by github.com/RuneRoven/go-ads/v2.")
		if i < 0 {
			continue
		}
		rest := g[i+len("\ncreated by "):]
		creator, file, _ := strings.Cut(rest, "\n")
		if strings.Contains(file, "_test.go") {
			continue
		}
		creator, _, _ = strings.Cut(creator, " in goroutine")
		counts[creator]++
		owned = append(owned, g)
	}
	return counts, strings.Join(owned, "\n\n")
}

// requireNoLibraryGoroutinesBeyond waits for the package's goroutines to fall
// back to baseline and fails with their stacks when they do not.
func requireNoLibraryGoroutinesBeyond(t *testing.T, baseline map[string]int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		now, stacks := libraryGoroutines()
		var extra []string
		for creator, n := range now {
			if n > baseline[creator] {
				extra = append(extra, fmt.Sprintf("%s: %d more", creator, n-baseline[creator]))
			}
		}
		if len(extra) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutines left behind after Close: %v\n\n%s", extra, stacks)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// leakTestPLC answers subscribe, delete and version reads, issuing a fresh
// handle per subscription, and remembers every handle it ever gave out.
type leakTestPLC struct {
	next   atomic.Uint32
	mu     sync.Mutex
	issued []uint32
}

func newLeakTestPLC(srv *scriptableServer) *leakTestPLC {
	p := &leakTestPLC{}
	p.next.Store(0x1000)
	issue := func() uint32 {
		h := p.next.Add(1)
		p.mu.Lock()
		p.issued = append(p.issued, h)
		p.mu.Unlock()
		return h
	}
	srv.onAddDeviceNotification(func(addNotifRequest) addNotifResponse { return addNotifResponse{Handle: issue()} })
	srv.onDeleteDeviceNotification(func(uint32) ReturnCode { return ReturnCodeNoErrors })
	srv.onWriteRead(GroupSumupAddDeviceNotification, func(req []byte) []byte {
		items := make([]sumNotifResponse, len(req)/40)
		for i := range items {
			items[i] = sumNotifResponse{Handle: issue()}
		}
		return buildSumAddNotifPayload(items)
	})
	srv.onWriteRead(GroupSumupDeleteDeviceNotification, func(req []byte) []byte {
		return buildSumDeleteNotifPayload(make([]ReturnCode, len(req)/4))
	})
	srv.onRead(GroupSymbolVersion, func(_, _, _ uint32) (ReturnCode, []byte) {
		return ReturnCodeNoErrors, []byte{9}
	})
	return p
}

func (p *leakTestPLC) handles() []uint32 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]uint32(nil), p.issued...)
}

// A session that subscribes, takes a flood of samples, reconnects several times
// and is closed must leave none of its goroutines behind: not the notification
// workers and shards, not the heartbeat watcher, not orphan deletes.
func TestGoroutines_SessionLifecycleUnderLoadLeavesNone(t *testing.T) {
	for _, tc := range []struct {
		name    string
		consume bool
	}{
		{name: "consumer reading", consume: true},
		{name: "consumer stopped with a full channel", consume: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			baseline, _ := libraryGoroutines()
			srv := startScriptableServer(t)
			defer srv.stop()
			plc := newLeakTestPLC(srv)

			sess := newDialableTestSession(t, srv.host, srv.port, 5)
			sess.heartbeatInterval = 100 * time.Millisecond
			sess.taskMonitorInterval = 100 * time.Millisecond
			sess.lifecycle.state.transitionTo(SessionStateDisconnected)
			if err := sess.Reconnect(context.Background()); err != nil {
				t.Fatalf("initial reconnect: %v", err)
			}

			const tags = 300
			cfgs := make([]NotificationConfig, tags)
			for i := range cfgs {
				name := fmt.Sprintf("MAIN.n%d", i)
				preSeedTypedSymbol(sess, name, 0x2000+uint32(i))
				cfgs[i] = NotificationConfig{SymbolName: name, TransmissionMode: TransModeServerCycle, CycleTime: 10 * time.Millisecond}
			}
			ch := make(chan *Update, 16)
			if _, err := sess.AddSymbolNotifications(context.Background(), cfgs, ch); err != nil {
				t.Fatalf("AddSymbolNotifications: %v", err)
			}
			stopConsumer := make(chan struct{})
			consumerDone := make(chan struct{})
			go func() {
				defer close(consumerDone)
				for tc.consume {
					select {
					case <-ch:
					case <-stopConsumer:
						return
					}
				}
			}()

			// Every handle ever issued, so the stale ones of earlier connections
			// arrive as orphans after each reconnect.
			stopFlood := make(chan struct{})
			floodDone := make(chan struct{})
			go func() {
				defer close(floodDone)
				var stamp uint64
				for {
					select {
					case <-stopFlood:
						return
					default:
					}
					for _, h := range plc.handles() {
						stamp++
						var v [2]byte
						binary.LittleEndian.PutUint16(v[:], uint16(stamp))
						srv.pushNotification(buildNotificationPacket(h, stamp, v[:]))
					}
				}
			}()

			for i := 0; i < 5; i++ {
				time.Sleep(150 * time.Millisecond)
				sess.lifecycle.state.transitionTo(SessionStateDisconnected)
				if err := sess.Reconnect(context.Background()); err != nil {
					t.Fatalf("reconnect %d: %v", i+1, err)
				}
			}
			time.Sleep(150 * time.Millisecond)
			running, _ := libraryGoroutines()
			t.Logf("library goroutines while running: %v", running)
			if running["github.com/RuneRoven/go-ads/v2.(*Client).notifWorker"] == 0 {
				t.Fatal("no notification workers seen while running; the test is not exercising them")
			}
			var delivered uint64
			sess.notifications.lock.Lock()
			for _, r := range sess.notifications.rates {
				delivered += r.samples.Load()
			}
			sess.notifications.lock.Unlock()
			if delivered == 0 {
				t.Fatal("no sample reached dispatch; the flood is not exercising the shards")
			}
			t.Logf("samples dispatched: %d", delivered)

			// A hang detector, not a speed limit: Close releases each symbol handle
			// with its own request, behind the flood, which is slow under -race.
			closed := make(chan error, 1)
			closeStart := time.Now()
			go func() { closed <- sess.Close() }() // with the flood still running
			select {
			case err := <-closed:
				if err != nil {
					t.Fatalf("Close: %v", err)
				}
				t.Logf("Close took %v", time.Since(closeStart).Round(time.Millisecond))
			case <-time.After(60 * time.Second):
				buf := make([]byte, 8<<20)
				t.Fatalf("Close did not return within 60s\n\n%s", buf[:runtime.Stack(buf, true)])
			}
			close(stopFlood)
			<-floodDone
			close(stopConsumer)
			<-consumerDone

			requireNoLibraryGoroutinesBeyond(t, baseline)
		})
	}
}

// watcherRunning reports whether the session's heartbeat watcher goroutine exists.
// watcherRunning reports whether the subs table's beat detector is armed.
func watcherRunning(sess *Session) bool {
	armed := false
	if sh := sess.sh.Load(); sh != nil {
		sh.postWait(shellMsg{do: func(sh *shell) { _, armed = sh.subs.timers[subsTimerBeat] }})
	}
	return armed
}

// When the watcher declares the transport dead it hands over to the reconnect;
// it must keep running afterwards, or no silence is ever noticed again.
func TestHeartbeat_WatcherSurvivesTransportEscalation(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	newLeakTestPLC(srv)
	logs := &testLogHandler{}
	sess := newDialableTestSession(t, srv.host, srv.port, 50)
	sess.logger = slog.New(logs) // before the reconnect starts the shell, which logs
	sess.heartbeatInterval = 100 * time.Millisecond
	sess.lifecycle.autoReconnect = true // as NewSession sets it
	sess.lifecycle.state.transitionTo(SessionStateDisconnected)
	if err := sess.Reconnect(context.Background()); err != nil {
		t.Fatalf("initial reconnect: %v", err)
	}
	t.Cleanup(func() { sess.Close() })
	preSeedTypedSymbol(sess, "MAIN.n", 0x2000)
	if _, err := sess.AddSymbolNotification(context.Background(), "MAIN.n", 0, 0, TransModeServerOnChange, make(chan *Update, 16)); err != nil {
		t.Fatalf("AddSymbolNotification: %v", err)
	}

	srv.answerViaPeerConnection("127.0.0.1:1") // the PLC stops answering anything
	const escalated = "no frame has arrived on either socket; treating the transport as dead and reconnecting"
	waitUntil(t, 15*time.Second, "the watcher to escalate", func() bool { return logs.findByMessage(escalated) != nil })
	srv.peerAddr.Store(nil) // and answers again
	waitUntil(t, 15*time.Second, "the reconnect", func() bool {
		return sess.lifecycle.state.load() == SessionStateConnected
	})
	time.Sleep(500 * time.Millisecond)
	if !watcherRunning(sess) {
		t.Error("the heartbeat watcher is gone after the reconnect it triggered; silence is no longer detected")
	}
}

func waitUntil(t *testing.T, limit time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", limit, what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}
