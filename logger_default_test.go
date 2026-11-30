package ads

import (
	"context"
	"log/slog"
	"testing"
	"testing/synctest"
	"time"
)

// withProductionLoggers runs fn with the package default as it ships and
// slog.Default recording, then puts both back.
func withProductionLoggers(t *testing.T, fn func(slogDefault *testLogHandler)) {
	t.Helper()
	pkgDefault, stdDefault := getDefaultLogger(), slog.Default()
	defaultLoggerPtr.Store(slog.New(slog.DiscardHandler))
	rec := &testLogHandler{}
	slog.SetDefault(slog.New(rec))
	defer func() {
		defaultLoggerPtr.Store(pkgDefault)
		slog.SetDefault(stdDefault)
	}()
	fn(rec)
}

// A library logs only when asked to: a session given no logger writes nothing,
// not even to slog.Default, through connect, warnings, reads, a drop and close.
func TestDefaultSession_WritesNothingToSlogDefault(t *testing.T) {
	withProductionLoggers(t, func(slogDefault *testLogHandler) {
		synctest.Test(t, func(t *testing.T) {
			srv := startPipeServer(t)
			newFakeHandlePLC(t, srv, "MAIN.a")
			sess := pipeSession(t, srv, WithLocalBindIP("not an ip"), WithAutoReconnect(true))
			if err := sess.Connect(context.Background()); err != nil {
				t.Fatalf("Connect: %v", err)
			}
			_, _ = sess.ReadFromSymbol(context.Background(), "MAIN.a")
			srv.closeClientConns()
			time.Sleep(5 * time.Second)
			sess.Close()
		})
		if n := len(slogDefault.all()); n != 0 {
			t.Errorf("a session without a logger wrote %d records to slog.Default, want 0; first: %+v", n, slogDefault.all()[0])
		}
	})
}

func TestDefaultClient_WritesNothing(t *testing.T) {
	withProductionLoggers(t, func(slogDefault *testLogHandler) {
		srv := startScriptableServer(t)
		defer srv.stop()
		c, err := Dial(srv.host, srv.port, AMSAddress{}, AMSAddress{}, 200*time.Millisecond)
		if err != nil {
			t.Fatalf("Dial: %v", err)
		}
		srv.delayBefore(CommandIDRead, uint32(GroupSymbolVersion), time.Second)
		_, _ = c.GetSymbolVersion(t.Context()) // a timeout logs Warn when a logger is set
		_ = c.Close()
		if n := len(slogDefault.all()); n != 0 {
			t.Errorf("a client without a logger wrote %d records to slog.Default, want 0", n)
		}
	})
}

func TestWithLogger_ReceivesCodeAndCategory(t *testing.T) {
	logs := &testLogHandler{}
	sess := &Session{lifecycle: newTestLifecycle(), logger: getDefaultLogger()}
	WithLogger(slog.New(logs))(sess)
	WithLocalBindIP("not an ip")(sess)

	r := logs.findByAttr("option", "WithLocalBindIP")
	if r == nil {
		t.Fatal("the rejected option logged nothing to the given logger")
	}
	if r.Level != slog.LevelWarn || r.Attrs["code"] != string(CodeConfigOptionRejected) || r.Attrs["category"] != string(CategoryConfig) {
		t.Errorf("record = %+v, want Warn with code %s and category %s", r, CodeConfigOptionRejected, CategoryConfig)
	}
}
