package ads

import (
	"testing"
	"testing/synctest"
	"time"
)

func healthOf(t *testing.T, s *Session) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, c := range s.Health() {
		out[c.Name] = c.Value
	}
	return out
}

// Health names what each check sees: a working session is Up, in RUN, with
// its notifications delivering; dead subscriptions turn notifications Stale.
func TestHealth_ReportsEachCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := contractSession(t, contractNames)
		settle(30 * time.Second)
		h := healthOf(t, r.sess)
		want := map[string]string{HealthLink: "Up", HealthRuntime: "Run", HealthNotifications: "Ok"}
		for k, v := range want {
			if h[k] != v {
				t.Errorf("healthy: %s = %q, want %q (all %v)", k, h[k], v, h)
			}
		}
		r.plc.deaf.Store(true) // re-adds do not deliver either
		r.plc.deafen(true)     // the beat flows, the subscriptions do not
		settle(time.Minute)
		if got := healthOf(t, r.sess)[HealthNotifications]; got != "Stale" {
			t.Errorf("subscriptions silent, beat alive: notifications = %q, want Stale", got)
		}
		r.sess.Close()
		if got := healthOf(t, r.sess)[HealthLink]; got != "Down" {
			t.Errorf("closed: link = %q, want Down", got)
		}
	})
}
