package ads

import "strings"

// Names of the checks Health reports.
const (
	HealthLink          = "link"          // Up, Down
	HealthRuntime       = "runtime"       // Run, NotServing, Other, Unknown, Off
	HealthNotifications = "notifications" // Ok, Stale, OldDropped, Unknown
)

// HealthCheck is what one check sees now.
type HealthCheck struct {
	Name  string
	Value string
}

// Health reports what the session's checks see: whether the link is up, the
// PLC runtime's state, and whether the subscriptions deliver. It never blocks
// on the PLC; a closed session reports Down and Unknown.
func (sess *Session) Health() []HealthCheck {
	out := []HealthCheck{
		{Name: HealthLink, Value: "Down"},
		{Name: HealthRuntime, Value: "Unknown"},
		{Name: HealthNotifications, Value: "Unknown"},
	}
	if sess.lifecycle.state.load() == SessionStateConnected {
		out[0].Value = "Up"
	}
	sh := sess.sh.Load()
	if sh == nil {
		return out
	}
	sh.postWait(shellMsg{do: func(sh *shell) {
		out[1].Value = strings.TrimPrefix(string(sh.rt.value()), "Rt_")
		if sh.subs != nil {
			out[2].Value = sh.subs.notif.value()
		}
	}})
	return out
}
