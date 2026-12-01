package ads

import (
	"context"
	"errors"
	"testing"
)

// RouterStatus reads the PLC router's size and free memory on demand.
func TestRouterStatus_ReadsTheRouter(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 450_000)
	sess, _, _ := guardSession(t, srv)
	st, err := sess.RouterStatus(context.Background())
	if err != nil {
		t.Fatalf("RouterStatus: %v", err)
	}
	if st.Size != 2_000_000 || st.Free != 450_000 {
		t.Errorf("RouterStatus = %+v, want size 2000000 free 450000", st)
	}
	r.ok.Store(false)
	if _, err := sess.RouterStatus(context.Background()); !errors.Is(err, CodeRouterMemoryUnreadable) {
		t.Errorf("unreadable router: err = %v, want %s", err, CodeRouterMemoryUnreadable)
	}
}

// Health's router check reports the last reading; it never reads the PLC itself.
func TestHealth_RouterFromTheLastReading(t *testing.T) {
	srv := startScriptableServer(t)
	defer srv.stop()
	r := newFakeRouter(srv, 2_000_000, 1_900_000)
	sess, _, _ := guardSession(t, srv)
	sess.startShell()
	router := func() string {
		for _, c := range sess.Health() {
			if c.Name == HealthRouter {
				return c.Value
			}
		}
		return "missing"
	}
	if got := router(); got != "Unknown" {
		t.Fatalf("before any reading: %q, want Unknown", got)
	}
	for _, tc := range []struct {
		avail uint32
		want  string
	}{{1_900_000, "Ok"}, {450_000, "Low"}, {150_000, "Critical"}} {
		r.avail.Store(tc.avail)
		var w routerWatch
		sess.watchRouter(context.Background(), &w)
		if got := router(); got != tc.want {
			t.Errorf("free %d: %q, want %q", tc.avail, got, tc.want)
		}
	}
}
