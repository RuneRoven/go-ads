package ads

import "time"

// EventKind names a change in a session's state that a caller may act on.
// The values are stable; new kinds may be added, so a switch needs a default.
type EventKind int

const (
	// EventReconnecting: the connection was lost; Err holds the cause.
	EventReconnecting EventKind = iota + 1
	// EventReconnected: the connection is ready again.
	EventReconnected
	// EventReconnectGaveUp: the reconnect attempts are used up; the session is closed.
	EventReconnectGaveUp
	// EventSubscriptionsLost: subscriptions stopped delivering (Lost, Live, Requested).
	EventSubscriptionsLost
	// EventSubscriptionsRestored: a restore pass ended (Restored, Live, Requested, Pending, Failed).
	EventSubscriptionsRestored
	// EventClientDropped: the PLC dropped this client and every registration of it (Count).
	EventClientDropped
	// EventCollapse: the restored subscriptions were lost again soon after a restore.
	EventCollapse
	// EventRepeatCollapse: three collapses without a stable stretch.
	EventRepeatCollapse
	// EventRuntimeLeftRun: the PLC runtime left RUN (State).
	EventRuntimeLeftRun
	// EventRuntimeReturnedToRun: the PLC runtime is in RUN again (State).
	EventRuntimeReturnedToRun
	// EventOnlineChangeApplied: an online change was checked (Changed, Removed).
	EventOnlineChangeApplied
	// EventSymbolsReloaded: the symbols were reloaded; Err is set when it failed.
	EventSymbolsReloaded
	// EventSubscriptionsDormant: subscriptions stopped being retried (Count).
	EventSubscriptionsDormant
)

var eventKindNames = map[EventKind]string{
	EventReconnecting:          "reconnecting",
	EventReconnected:           "reconnected",
	EventReconnectGaveUp:       "reconnect_gave_up",
	EventSubscriptionsLost:     "subscriptions_lost",
	EventSubscriptionsRestored: "subscriptions_restored",
	EventClientDropped:         "client_dropped",
	EventCollapse:              "collapse",
	EventRepeatCollapse:        "repeat_collapse",
	EventRuntimeLeftRun:        "runtime_left_run",
	EventRuntimeReturnedToRun:  "runtime_returned_to_run",
	EventOnlineChangeApplied:   "online_change_applied",
	EventSymbolsReloaded:       "symbols_reloaded",
	EventSubscriptionsDormant:  "subscriptions_dormant",
}

func (k EventKind) String() string {
	if name, ok := eventKindNames[k]; ok {
		return name
	}
	return "unknown"
}

// eventCodes is the code a failure event carries when no more specific one
// applies; a kind not listed is not a failure.
var eventCodes = map[EventKind]Code{
	EventReconnecting:         CodeSessionDisconnected,
	EventReconnectGaveUp:      CodeSessionReconnectExhausted,
	EventSubscriptionsLost:    CodeNotifSubscriptionsMissing,
	EventClientDropped:        CodeNotifClientUnknown,
	EventCollapse:             CodeNotifSubscriptionsMissing,
	EventRepeatCollapse:       CodeNotifRecoveryFlapping,
	EventRuntimeLeftRun:       CodeRuntimeNotRunning,
	EventSymbolsReloaded:      CodeSymbolReloadFailed,
	EventSubscriptionsDormant: CodeNotifSubscriptionDormant,
}

// Event reports a change in a session's state; see WithOnEvent. Only the
// counts that belong to Kind are set.
type Event struct {
	Kind EventKind
	// At is the wall time of the event, for display only.
	At time.Time

	Requested, Live, Pending, Failed        int
	Lost, Restored, Changed, Removed, Count int

	// State is the runtime state, for the runtime events.
	State ADSState
	// Err is set when the event is a failure; it carries Code and Category.
	Err *Error
}

// reasonCodes gives each stale-sample Reason its code.
var reasonCodes = map[Reason]Code{
	ReasonSymbolVersionInvalid: CodeSymbolStaleDetected,
	ReasonSymbolNotFound:       CodeSymbolNotFound,
	ReasonInvalidOffset:        CodeSymbolStaleDetected,
	ReasonSymbolNotActive:      CodeSymbolStaleDetected,
	ReasonNotifyHandleInvalid:  CodeNotifSubscriptionsMissing,
	ReasonInvalidSize:          CodeSymbolStaleDetected,
	ReasonReloadCapExhausted:   CodeSymbolReloadCapExhausted,
	ReasonReloadInProgress:     CodeSymbolStaleDetected,
	ReasonHeartbeatSilent:      CodeNotifHeartbeatObserveOnly,
	ReasonOnlineChange:         CodeSymbolStaleDetected,
}

// staleInfo is the StaleInfo for reason, with its code.
func staleInfo(reason Reason) *StaleInfo {
	return &StaleInfo{Reason: reason, Code: reasonCodes[reason]}
}
