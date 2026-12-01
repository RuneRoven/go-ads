package ads

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

// An auto-reload that starts while a batch subscribe waits on the PLC must not
// lose that subscribe or leave a second registration behind.
func TestReload_WhileSubscribeInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		all := append(append([]string(nil), contractNames...), "MAIN.late")
		srv := startPipeServer(t)
		plc := startLivePLC(t, srv, all...)
		logs := &testLogHandler{}
		sess := pipeSession(t, srv, WithLogger(slog.New(logs)))
		if err := sess.Connect(context.Background()); err != nil {
			t.Fatalf("Connect: %v", err)
		}
		counts := &sampleCount{n: map[string]int{}, done: make(chan struct{})}
		ch := make(chan *Update, 4096)
		go counts.drain(ch)
		defer close(counts.done)
		cfg := func(n string) NotificationConfig {
			return NotificationConfig{SymbolName: n, TransmissionMode: TransModeServerCycle, CycleTime: sampleEvery, MaxDelay: sampleEvery}
		}
		first := make([]NotificationConfig, 0, len(contractNames))
		for _, n := range contractNames {
			first = append(first, cfg(n))
		}
		if _, err := sess.AddSymbolNotifications(context.Background(), first, ch); err != nil {
			t.Fatalf("subscribe: %v", err)
		}
		time.Sleep(time.Second)
		synctest.Wait()

		gate := make(chan struct{})
		plc.hold.Store(&gate)
		added := make(chan error, 1)
		go func() {
			_, err := sess.AddSymbolNotifications(context.Background(), []NotificationConfig{cfg("MAIN.late")}, ch)
			added <- err
		}()
		time.Sleep(100 * time.Millisecond)
		sess.handleStaleDetection(context.Background(), ReturnCodeDeviceSymbolVersionInvalid)
		time.Sleep(100 * time.Millisecond)
		plc.hold.Store(nil)
		close(gate)
		if err := <-added; err != nil {
			t.Fatalf("subscribe in flight across the reload: %v", err)
		}
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if got := counts.delivering(time.Second); got != len(all) {
			t.Errorf("%d of %d symbols delivering after the reload", got, len(all))
		}
		if logs.findByAttr("code", string(CodeSymbolReloadDone)) == nil {
			t.Fatal("no reload ran; the test proves nothing")
		}
		if got := plc.liveUser(); got != len(all) {
			t.Errorf("%d user registrations on the PLC, want %d (one per symbol)", got, len(all))
		}
		sess.Close()
	})
}
