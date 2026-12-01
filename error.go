package ads

import (
	"errors"
	"fmt"
)

// Error is how the library reports a failure: a stable code, who has to act,
// the operation, and the cause underneath. Match it with errors.Is on a Code or
// on one of the older Err* values; reach the PLC's ReturnCode with errors.As.
type Error struct {
	Code     Code
	Category Category
	Op       string
	Err      error
}

func (e *Error) Error() string {
	msg := fmt.Sprintf("%s (%s)", catalog[e.Code].doc, e.Code)
	if e.Op != "" {
		msg = e.Op + ": " + msg
	}
	if e.Err != nil {
		msg += ": " + e.Err.Error()
	}
	return msg
}

func (e *Error) Unwrap() error { return e.Err }

// Is matches the error's own code, an *Error with the same code, and the older
// sentinel errors the catalog maps to that code.
func (e *Error) Is(target error) bool {
	switch t := target.(type) {
	case Code:
		return t == e.Code
	case *Error:
		return t.Code == e.Code
	default:
	}
	for _, s := range catalog[e.Code].sentinels {
		if target == s {
			return true
		}
	}
	return false
}

// newError builds an *Error for code, with the category the catalog gives it.
func newError(code Code, op string, err error) *Error {
	return &Error{Code: code, Category: categoryOf(code, err), Op: op, Err: err}
}

// categoryOf is the code's category, or for a code that carries a PLC answer
// the category of that answer's return code.
func categoryOf(code Code, err error) Category {
	def := catalog[code]
	var rc ReturnCode
	if def.byReturnCode && errors.As(err, &rc) {
		return returnCodeCategory(rc)
	}
	return def.category
}

// returnCodeCategories sorts the PLC's answers by who acts on them; any code not
// listed is the PLC's to fix (plc).
var returnCodeCategories = map[ReturnCode]Category{
	ReturnCode(0x0702): CategoryConfig,    // invalid index group
	ReturnCode(0x0703): CategoryConfig,    // invalid index offset
	ReturnCode(0x0704): CategoryConfig,    // access not permitted
	ReturnCode(0x0705): CategoryConfig,    // size not correct
	ReturnCode(0x0706): CategoryConfig,    // invalid parameter value
	ReturnCode(0x0707): CategoryTransient, // device not ready
	ReturnCode(0x0708): CategoryTransient, // device busy
	ReturnCode(0x070B): CategoryConfig,    // invalid parameter value
	ReturnCode(0x0710): CategoryConfig,    // symbol not found
	ReturnCode(0x0711): CategoryTransient, // symbol version invalid: reload
	ReturnCode(0x0713): CategoryConfig,    // transmission mode not supported
	ReturnCode(0x0714): CategoryTransient, // notification handle invalid
	ReturnCode(0x0715): CategoryTransient, // notification client unknown
	ReturnCode(0x0717): CategoryConfig,    // notification size too large
	ReturnCode(0x0719): CategoryTransient, // device timeout
	ReturnCode(0x071E): CategoryTransient, // request pending
	ReturnCode(0x0721): CategoryConfig,    // invalid array index
	ReturnCode(0x0722): CategoryTransient, // symbol not active: release and retry
	ReturnCode(0x0723): CategoryConfig,    // access denied
	ReturnCode(0x0734): CategoryConfig,    // outside the valid range
}

func returnCodeCategory(rc ReturnCode) Category {
	if c, ok := returnCodeCategories[rc]; ok {
		return c
	}
	return CategoryPLC
}

// coded gives err code unless it already carries one, so a code is set once,
// where the failure is first understood.
func coded(code Code, op string, err error) error {
	var e *Error
	if err == nil || errors.As(err, &e) {
		return err
	}
	return newError(code, op, err)
}

// invalidArg is the error for an argument or option the library cannot use.
func invalidArg(format string, args ...any) error {
	return newError(CodeConfigInvalidArgument, "", fmt.Errorf(format, args...))
}

// sentinel is an error constant: match it with errors.Is; no importer can reassign it.
type sentinel string

func (e sentinel) Error() string { return string(e) }

// The v2.3 sentinels. Each is matched by the codes named in its Deprecated line;
// errors.Is keeps working for old callers until the next major version.
const (
	// ErrDisconnected: no connection: not connected yet, closed, or reconnecting gave up.
	//
	// Deprecated: match CodeSessionDisconnected, CodeSessionNotConnected or CodeSessionClosed with errors.Is.
	ErrDisconnected sentinel = "connection is disconnected"
	// ErrRuntimeNotRunning: the PLC runtime is not in RUN.
	//
	// Deprecated: match CodeRuntimeNotRunning with errors.Is.
	ErrRuntimeNotRunning sentinel = "ads: PLC runtime is not in RUN"
	// ErrTransportClosed: the client's transport is closed.
	//
	// Deprecated: match CodeTCPClosed or CodeSessionClosed with errors.Is.
	ErrTransportClosed sentinel = "ads: client transport closed"
	// ErrRouteNotServed: dropped before any frame: check the route and addressing.
	//
	// Deprecated: match CodeRouteNotServed with errors.Is.
	ErrRouteNotServed sentinel = "connection dropped before the PLC served any frame"
	// ErrRouterUnresponsive: the PLC's AMS router answered nothing; retry.
	//
	// Deprecated: match CodeRouterUnresponsive with errors.Is.
	ErrRouterUnresponsive sentinel = "the PLC's AMS router answered nothing; it is briefly unreachable, not misconfigured"
	// ErrEstablishedDropped: a connection that had carried frames was dropped.
	//
	// Deprecated: match CodeTCPDroppedEstablished with errors.Is.
	ErrEstablishedDropped sentinel = "established connection dropped by the PLC or the network"
	// ErrNotificationDuplicate: the symbol already has a subscription.
	//
	// Deprecated: match CodeNotifDuplicate with errors.Is.
	ErrNotificationDuplicate sentinel = "symbol already subscribed"
	// ErrNotificationChannelMismatch: all subscriptions of a session share one update channel.
	//
	// Deprecated: match CodeNotifChannelMismatch with errors.Is.
	ErrNotificationChannelMismatch sentinel = "all notifications on a connection must use the same updateReceiver channel"
	// ErrNotificationSymbolVanished: the symbol left the cache during the subscribe.
	//
	// Deprecated: match CodeNotifSymbolVanished with errors.Is.
	ErrNotificationSymbolVanished sentinel = "symbol removed from cache during subscribe"
	// ErrNotificationStrandedByReload: a reload during the batch subscribe stranded this entry.
	//
	// Deprecated: match CodeNotifSymbolVanished with errors.Is.
	ErrNotificationStrandedByReload sentinel = "symbol cache reloaded during batch subscribe"
	// ErrNotificationTransportFailure: the batch subscribe could not be sent.
	//
	// Deprecated: match CodeNotifAddTransportFailed with errors.Is.
	ErrNotificationTransportFailure sentinel = "batch transport failure"
	// ErrBatchSymbolUnresolved: the batch item's symbol could not be resolved.
	//
	// Deprecated: match CodeSymbolNotFound with errors.Is.
	ErrBatchSymbolUnresolved sentinel = "symbol could not be resolved for batch"
	// ErrBatchValueUnserializable: the batch item's value could not be encoded.
	//
	// Deprecated: match CodeValueUnserializable with errors.Is.
	ErrBatchValueUnserializable sentinel = "value could not be serialized for batch write"
	// ErrBatchValueUnparsable: the batch item's bytes did not decode.
	//
	// Deprecated: match CodeValueUnparsable with errors.Is.
	ErrBatchValueUnparsable sentinel = "batch value could not be parsed"
	// ErrBatchSymbolVanished: the symbol left the cache during the batch.
	//
	// Deprecated: match CodeSymbolCacheStranded with errors.Is.
	ErrBatchSymbolVanished sentinel = "symbol removed from cache during batch"
	// ErrBatchNoResult: the PLC answered no result for the batch item.
	//
	// Deprecated: match CodeReadNoResult or CodeWriteNoResult with errors.Is.
	ErrBatchNoResult sentinel = "no result returned for symbol"
)

// Internal causes; they never reach a caller unwrapped.
const (
	errStepBudget        sentinel = "the step ran out of its time budget"
	errConnectInProgress sentinel = "ads: Connect already in progress or session past Constructed state"
	// errRouteRegistered is why Connect wants a fresh connection right after registering.
	errRouteRegistered sentinel = "route registered; the PLC may reset connections from a NetID it did not know"
	// errTaskStatsUnsupported means the PLC answered neither with a task table nor
	// on the ports where a TwinCAT 2 runtime's tasks answer.
	errTaskStatsUnsupported sentinel = "the PLC exposes no task statistics"
	errReloadParked         sentinel = "ads: the auto-reload waits for the PLC to return to RUN"
	// errSumWriteUnsupported means the PLC has no SumWrite (0xF081).
	errSumWriteUnsupported sentinel = "SumWrite not supported by the PLC"
	// errSumReadWriteUnsupported marks a PLC that refused 0xF082 for this connection;
	// callers fall back to per-name lookups without logging it as a failure.
	errSumReadWriteUnsupported sentinel = "SumReadWrite (0xF082) refused by the PLC"
)

// Code names one situation the library reports, as layer.area.case. Codes are
// API: never renamed or reused. A Code is an error, so errors.Is can match it.
type Code string

func (c Code) Error() string { return string(c) }

// Category says who has to act on an error.
type Category string

const (
	CategoryTransient Category = "transient" // a retry or reconnect fixes it
	CategoryConfig    Category = "config"    // wrong configuration; the user acts
	CategoryPLC       Category = "plc"       // the PLC is overloaded, not in RUN or misconfigured
	CategoryBug       Category = "bug"       // a defect in this library
	CategoryEvent     Category = "event"     // normal operation; nobody acts
)

// The catalog: every code the library returns or logs. ERRORS.md is generated
// from it (go test -run TestErrorCatalogueMatchesDoc -update).
const (
	// ams layer
	CodeTCPDialFailed         Code = "ams.tcp.dial_failed"
	CodeTCPDroppedEstablished Code = "ams.tcp.dropped_established"
	CodeTCPReadFailed         Code = "ams.tcp.read_failed"
	CodeTCPWriteFailed        Code = "ams.tcp.write_failed" //nolint:gosec // a code name, not a credential
	CodeTCPLinkSilent         Code = "ams.tcp.link_silent"
	CodeTCPClosed             Code = "ams.tcp.closed"
	CodeFrameMalformed        Code = "ams.frame.malformed"
	CodeFrameStreamCorrupt    Code = "ams.frame.stream_corrupt"
	CodeFrameEncodeFailed     Code = "ams.frame.encode_failed"
	CodeQueueNotifOverflow    Code = "ams.queue.notif_overflow"
	CodeQueueRecvOverflow     Code = "ams.queue.recv_overflow"
	CodeRequestTimeout        Code = "ams.request.timeout"
	CodeRequestCancelled      Code = "ams.request.cancelled"
	CodeRequestRefused        Code = "ams.request.refused"
	CodeRouterMailboxFull     Code = "ams.router.mailbox_full"
	CodeRouterUnresponsive    Code = "ams.router.unresponsive"
	CodeRouteNotServed        Code = "ams.route.not_served"
	CodeRouteSilent           Code = "ams.route.silent"
	CodeRouteActivationFailed Code = "ams.route.activation_failed"
	CodeRouteRegisterFailed   Code = "ams.route.register_failed"
	CodeRoutePeerRoute        Code = "ams.route.peer_route"
	CodeRoutePeerListenFailed Code = "ams.route.peer_listen_failed"
	CodeRouteSourceIPMismatch Code = "ams.route.source_ip_mismatch"
	CodeTargetNetIDMismatch   Code = "ams.target.netid_mismatch"
	CodeTargetDiscoveryFailed Code = "ams.target.discovery_failed"
	CodeTargetPortNotFound    Code = "ams.target.port_not_found"
	CodeTargetUnreachable     Code = "ams.target.unreachable"

	// ads layer
	CodeSessionDisconnected           Code = "ads.session.disconnected"
	CodeSessionReconnectFailed        Code = "ads.session.reconnect_failed"
	CodeSessionReconnectExhausted     Code = "ads.session.reconnect_exhausted"
	CodeSessionFlapping               Code = "ads.session.flapping"
	CodeSessionRestoreSlow            Code = "ads.session.restore_slow"
	CodeSessionNotConnected           Code = "ads.session.not_connected"
	CodeSessionClosed                 Code = "ads.session.closed"
	CodeSessionCloseTimeout           Code = "ads.session.close_timeout"
	CodeSessionCloseFailed            Code = "ads.session.close_failed"
	CodeSessionReconnectTakeover      Code = "ads.session.reconnect_takeover"
	CodeSessionHandshakeUnbalanced    Code = "ads.session.handshake_unbalanced"
	CodeSessionLocalHandshakeFailed   Code = "ads.session.local_handshake_failed"
	CodeConfigOptionRejected          Code = "ads.config.option_rejected"
	CodeConfigOptionClamped           Code = "ads.config.option_clamped"
	CodeConfigInvalidArgument         Code = "ads.config.invalid_argument"
	CodeRuntimeNotRunning             Code = "ads.runtime.not_running"
	CodeRuntimeStateUnavailable       Code = "ads.runtime.state_unavailable"
	CodeRuntimeCPUNearLimit           Code = "ads.runtime.cpu_near_limit"
	CodeRuntimeTaskOverrun            Code = "ads.runtime.task_overrun"
	CodeRuntimeTaskLoadHigh           Code = "ads.runtime.task_load_high"
	CodeRuntimeTaskStatsUnsupported   Code = "ads.runtime.task_stats_unsupported"
	CodeRuntimeTaskStatsFailed        Code = "ads.runtime.task_stats_failed"
	CodeRuntimeRestartUnseen          Code = "ads.runtime.restart_unseen"
	CodeNotifHeartbeatSilent          Code = "ads.notif.heartbeat_silent"
	CodeNotifDroppedAfterRestore      Code = "ads.notif.dropped_after_restore"
	CodeNotifHeartbeatObserveOnly     Code = "ads.notif.heartbeat_observe_only"
	CodeNotifHeartbeatUnavailable     Code = "ads.notif.heartbeat_unavailable"
	CodeNotifHeartbeatHandleCollision Code = "ads.notif.heartbeat_handle_collision"
	CodeNotifSubscriptionsMissing     Code = "ads.notif.subscriptions_missing"
	CodeNotifResubscribeFailed        Code = "ads.notif.resubscribe_failed"
	CodeNotifResubscribeEmpty         Code = "ads.notif.resubscribe_empty"
	CodeNotifResubscribePartial       Code = "ads.notif.resubscribe_partial"
	CodeNotifResubscribeDropped       Code = "ads.notif.resubscribe_dropped"
	CodeNotifRecoveryFlapping         Code = "ads.notif.recovery_flapping"
	CodeNotifCyclicStalled            Code = "ads.notif.cyclic_stalled"
	CodeNotifOldDropped               Code = "ads.notif.old_dropped"
	CodeNotifDeliverySlow             Code = "ads.notif.delivery_slow"
	CodeNotifCycleBelowFirstTask      Code = "ads.notif.cycle_below_first_task"
	CodeNotifCycleOversampled         Code = "ads.notif.cycle_oversampled"
	CodeNotifCycleIgnoredInContext    Code = "ads.notif.cycle_ignored_incontext"
	CodeNotifInContextFallback        Code = "ads.notif.incontext_fallback"
	CodeNotifPausedNotRunning         Code = "ads.notif.paused_not_running"
	CodeNotifInContextByCycle         Code = "ads.notif.incontext_by_cycle"
	CodeNotifOrphanHandle             Code = "ads.notif.orphan_handle"
	CodeNotifOrphanDeleteFailed       Code = "ads.notif.orphan_delete_failed"
	CodeNotifReleaseFailed            Code = "ads.notif.release_failed"
	CodeNotifOwedGivenUp              Code = "ads.notif.owed_given_up"
	CodeNotifOwedOffline              Code = "ads.notif.owed_offline"
	CodeSessionCloseReleaseCut        Code = "ads.session.close_release_cut"
	CodeNotifReleasePartial           Code = "ads.notif.release_partial"
	CodeNotifReleaseAborted           Code = "ads.notif.release_aborted"
	CodeNotifHandlesReleased          Code = "ads.notif.handles_released"
	CodeNotifOwedReleased             Code = "ads.notif.owed_released"
	CodeNotifAddRefused               Code = "ads.notif.add_refused"
	CodeNotifSubscriptionDormant      Code = "ads.notif.subscription_dormant"
	CodeNotifAddUnbound               Code = "ads.notif.add_unbound"
	CodeNotifAddSingleRetry           Code = "ads.notif.add_single_retry"
	CodeNotifAddTransportFailed       Code = "ads.notif.add_transport_failed"
	CodeNotifChunkTimeout             Code = "ads.notif.chunk_timeout"
	CodeNotifDuplicate                Code = "ads.notif.duplicate"
	CodeNotifChannelMismatch          Code = "ads.notif.channel_mismatch"
	CodeNotifSymbolVanished           Code = "ads.notif.symbol_vanished"
	CodeNotifZeroHandle               Code = "ads.notif.zero_handle"
	CodeNotifConsumerSlow             Code = "ads.notif.consumer_slow"
	CodeNotifEarlyBufferFull          Code = "ads.notif.early_buffer_full"
	CodeNotifChannelClosed            Code = "ads.notif.channel_closed"
	CodeNotifDecodeFailed             Code = "ads.notif.decode_failed"
	CodeNotifAddReplyMalformed        Code = "ads.notif.add_reply_malformed"
	CodeSymbolNotFound                Code = "ads.symbol.not_found"
	CodeSymbolRemovedByOnlineChange   Code = "ads.symbol.removed_by_online_change"
	CodeSymbolGoneAfterReconnect      Code = "ads.symbol.gone_after_reconnect"
	CodeSymbolCacheStranded           Code = "ads.symbol.cache_stranded"
	CodeSymbolVersionReadFailed       Code = "ads.symbol.version_read_failed"
	CodeSymbolCheckFailedReload       Code = "ads.symbol.check_failed_reload"
	CodeSymbolStaleDetected           Code = "ads.symbol.stale_detected"
	CodeSymbolChangedUnsignalled      Code = "ads.symbol.changed_unsignalled"
	CodeSymbolReloadCapExhausted      Code = "ads.symbol.reload_cap_exhausted"
	CodeSymbolReloadFailed            Code = "ads.symbol.reload_failed"
	CodeSymbolBaseTypeUnresolved      Code = "ads.symbol.base_type_unresolved"
	CodeSymbolBaseTypeInferred        Code = "ads.symbol.base_type_inferred"
	CodeSymbolTypeCycle               Code = "ads.symbol.type_cycle"
	CodeSymbolDatatypeDecodeFailed    Code = "ads.symbol.datatype_decode_failed"
	CodeSymbolArrayInvalid            Code = "ads.symbol.array_invalid"
	CodeSymbolArrayUneven             Code = "ads.symbol.array_uneven"
	CodeSymbolHandleReleaseFailed     Code = "ads.symbol.handle_release_failed"
	CodeSymbolNotLoaded               Code = "ads.symbol.not_loaded"
	CodeSymbolLookupFailed            Code = "ads.symbol.lookup_failed"
	CodeSymbolLoadFailed              Code = "ads.symbol.load_failed"
	CodeValueUnparsable               Code = "ads.value.unparsable"
	CodeValueJSONDefault              Code = "ads.value.json_default"
	CodeValueUnserializable           Code = "ads.value.unserializable"
	CodeValueMarshalFailed            Code = "ads.value.marshal_failed"
	CodeValueInvalidText              Code = "ads.value.invalid_text"
	CodeReadItemFailed                Code = "ads.read.item_failed"
	CodeReadNoResult                  Code = "ads.read.no_result"
	CodeReadSumResponseInvalid        Code = "ads.read.sum_response_invalid"
	CodeWriteItemFailed               Code = "ads.write.item_failed"
	CodeWriteNoResult                 Code = "ads.write.no_result"
	CodeCapabilitySumUnsupported      Code = "ads.capability.sum_unsupported"
	CodeCapabilityChunkedUnsupported  Code = "ads.capability.chunked_unsupported"
	CodeInternalInvariant             Code = "ads.internal.invariant"
	CodeInternalPanicRecovered        Code = "ads.internal.panic_recovered"

	// ams layer
	CodeRouterMemoryLow        Code = "ams.router.memory_low"
	CodeRouterMemoryFalling    Code = "ams.router.memory_falling"
	CodeRouterMemoryNearlyFull Code = "ams.router.memory_nearly_full"
	CodeRouterMemoryQuarter    Code = "ams.router.memory_quarter"
	CodeRouterMemoryUnreadable Code = "ams.router.memory_unreadable"

	// ads layer
	CodeNotifClientUnknown              Code = "ads.notif.client_unknown"
	CodeNotifHandleAmbiguous            Code = "ads.notif.handle_ambiguous"
	CodeNotifAliasCollision             Code = "ads.notif.alias_collision"
	CodeCallbackSlow                    Code = "ads.callback.slow"
	CodeReadChangedDuringRead           Code = "ads.read.changed_during_read"
	CodeNotifRiskOnChangeLoad           Code = "ads.notif.risk_onchange_load"
	CodeNotifRiskUnbatched              Code = "ads.notif.risk_unbatched"
	CodeNotifRiskRouterFill             Code = "ads.notif.risk_router_fill"
	CodeNotifRiskFastFirstTask          Code = "ads.notif.risk_fast_first_task"
	CodeCapabilityNoOnlineChangeCounter Code = "ads.capability.no_online_change_counter"
)

// Events: normal operation, logged at Info. Nobody has to act.
const (
	CodeTCPConnected                  Code = "ams.tcp.connected"
	CodeTargetDiscovered              Code = "ams.target.discovered"
	CodeTargetUnverified              Code = "ams.target.unverified"
	CodeSourceNetIDDerived            Code = "ams.source.netid_derived"
	CodeSourceContainerNetID          Code = "ams.source.container_netid"
	CodeRouterWaiting                 Code = "ams.router.waiting"
	CodeRouterAnsweringAgain          Code = "ams.router.answering_again"
	CodeRouteRegistering              Code = "ams.route.registering"
	CodeRouteRegistered               Code = "ams.route.registered"
	CodeRouteExists                   Code = "ams.route.exists"
	CodeRouteActive                   Code = "ams.route.active"
	CodeRoutePeerListenFirst          Code = "ams.route.peer_listen_first"
	CodeRoutePeerWait                 Code = "ams.route.peer_wait"
	CodeRoutePeerListening            Code = "ams.route.peer_listening"
	CodeRoutePeerAdopted              Code = "ams.route.peer_adopted"
	CodeSessionAddressing             Code = "ads.session.addressing"
	CodeSessionReconnected            Code = "ads.session.reconnected"
	CodeSessionLocalHandshake         Code = "ads.session.local_handshake"
	CodeSessionCloseStarted           Code = "ads.session.close_started"
	CodeSessionCloseDone              Code = "ads.session.close_done"
	CodeRuntimeStateChanged           Code = "ads.runtime.state_changed"
	CodeSymbolVersionChanged          Code = "ads.symbol.version_changed"
	CodeSymbolStaleClose              Code = "ads.symbol.stale_close"
	CodeSymbolReloadStarted           Code = "ads.symbol.reload_started"
	CodeSymbolReloadWaitingRun        Code = "ads.symbol.reload_waiting_run"
	CodeSymbolReloadDone              Code = "ads.symbol.reload_done"
	CodeSymbolLoaded                  Code = "ads.symbol.loaded"
	CodeSymbolDatatypesLoaded         Code = "ads.symbol.datatypes_loaded"
	CodeSymbolRefreshed               Code = "ads.symbol.refreshed"
	CodeSymbolOnlineChange            Code = "ads.symbol.online_change"
	CodeSymbolOnlineChangeChecked     Code = "ads.symbol.online_change_checked"
	CodeCapabilitySumChosen           Code = "ads.capability.sum_chosen"
	CodeCapabilityTransModeDowngraded Code = "ads.capability.transmode_downgraded"
)

// codeDef is a code's fixed properties.
type codeDef struct {
	category Category
	// byReturnCode: the category comes from the PLC's return code instead.
	byReturnCode bool
	sentinels    []error // older errors the code also matches
	doc          string
	hint         string // what to do or why; logged as the hint attribute
}

var catalog = map[Code]codeDef{
	CodeTCPDialFailed:                   {category: CategoryTransient, doc: "TCP connect to the PLC failed"},
	CodeTCPDroppedEstablished:           {category: CategoryTransient, sentinels: []error{ErrEstablishedDropped}, doc: "the PLC closed a connection that had carried frames", hint: "the connection had carried AMS frames, so the route was served: suspect another client on this host IP taking the router's single per-host TCP slot, a runtime restart or CONFIG toggle, or the network path (VPN or subnet router)"},
	CodeTCPReadFailed:                   {category: CategoryTransient, doc: "socket read failed for another reason"},
	CodeTCPWriteFailed:                  {category: CategoryTransient, doc: "socket write/deadline failed"},
	CodeTCPLinkSilent:                   {category: CategoryTransient, doc: "no frame arrived on either socket for N windows; reconnecting", hint: "re-subscribing cannot fix a link that is gone, and retrying on it keeps TCP from noticing"},
	CodeTCPClosed:                       {category: CategoryTransient, sentinels: []error{ErrTransportClosed}, doc: "request on a closed transport"},
	CodeFrameMalformed:                  {category: CategoryBug, doc: "inbound frame fails AMS framing checks"},
	CodeFrameStreamCorrupt:              {category: CategoryBug, doc: "the byte stream from the PLC cannot be framed; the connection is closed"},
	CodeFrameEncodeFailed:               {category: CategoryBug, doc: "request could not be encoded"},
	CodeQueueNotifOverflow:              {category: CategoryPLC, doc: "the inbound notification queue is full; frames dropped (PLC overrun or slow handler)"},
	CodeQueueRecvOverflow:               {category: CategoryPLC, doc: "the inbound reply queue is full; frames dropped (PLC overrun or slow handler)"},
	CodeRequestTimeout:                  {category: CategoryTransient, doc: "no reply within requestTimeout"},
	CodeRequestCancelled:                {category: CategoryTransient, doc: "request cancelled by caller or shutdown"},
	CodeRequestRefused:                  {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused the request"},
	CodeRouterMailboxFull:               {category: CategoryPLC, doc: "the PLC's AMS router mailbox is full and refused a request; the PLC is not keeping up", hint: "usually too many notifications or too short cycle times for this CPU; on small PLCs the router may stay full until the runtime restarts"},
	CodeRouterUnresponsive:              {category: CategoryTransient, sentinels: []error{ErrRouterUnresponsive}, doc: "the PLC answered neither router read; it is overloaded or unreachable", hint: "an overloaded PLC stops answering requests shortly before it drops every subscription; subscribe again once it answers"},
	CodeRouteNotServed:                  {category: CategoryConfig, sentinels: []error{ErrRouteNotServed}, doc: "reset before any frame (route/NetID/port/credentials/eviction)", hint: "a reset right after TCP connect means one of: no route on the PLC for sourceNetID, targetNetID does not exist on this PLC, rejected route credentials, targetPort addresses no running runtime (851 on TwinCAT 3, 801 on TwinCAT 2), or another client on this host IP took the router's single per-host TCP slot"},
	CodeRouteSilent:                     {category: CategoryConfig, doc: "the PLC accepted the connection but answered neither GetSymbolVersion nor ReadState; backing off before trying again", hint: "a stale or duplicate route entry for this source NetID, or another client using this IP, can hold a TwinCAT router in this state"},
	CodeRouteActivationFailed:           {category: CategoryConfig, doc: "route registered but never served"},
	CodeRouteRegisterFailed:             {category: CategoryConfig, doc: "UDP route registration refused or unanswered"},
	CodeRoutePeerRoute:                  {category: CategoryConfig, doc: "PLC answers only on its own inbound connection", hint: "the device treats its route to this host as a peer route. Its route table most likely holds more than one entry for this source NetID; a client that cannot accept the inbound connection sees every request time out"},
	CodeRoutePeerListenFailed:           {category: CategoryConfig, doc: "the inbound AMS port could not be bound; a device that needs it may time out every request", hint: "pass WithAmsPeerListen(port) to use a different port, or WithoutAmsPeerFallback() to opt out"},
	CodeRouteSourceIPMismatch:           {category: CategoryConfig, doc: "TCP and UDP source IPs differ (NAT, Docker or VPN?)", hint: "set WithHostIP() to the IP the PLC can reach"},
	CodeTargetNetIDMismatch:             {category: CategoryConfig, doc: "the configured target NetID differs from the one the device reports", hint: "usually a wrong or stale target NetID; legitimate when this host is a router and the target sits behind it"},
	CodeTargetDiscoveryFailed:           {category: CategoryConfig, doc: "target address could not be discovered"},
	CodeTargetPortNotFound:              {category: CategoryConfig, doc: "AMS port not served. In CONFIG this is plc: see ads.runtime.not_running"},
	CodeTargetUnreachable:               {category: CategoryConfig, doc: "router does not know the target NetID"},
	CodeSessionDisconnected:             {category: CategoryTransient, sentinels: []error{ErrDisconnected}, doc: "the session lost its connection; no data is read until it reconnects"},
	CodeSessionReconnectFailed:          {category: CategoryTransient, doc: "a reconnect attempt failed; retrying"},
	CodeSessionReconnectExhausted:       {category: CategoryTransient, doc: "reconnect attempts exhausted; the session is closed"},
	CodeSessionFlapping:                 {category: CategoryPLC, doc: "the connection keeps dropping soon after each reconnect; cooling down before the next"},
	CodeSessionRestoreSlow:              {category: CategoryPLC, doc: "the session is ready before all subscriptions were restored"},
	CodeSessionNotConnected:             {category: CategoryConfig, sentinels: []error{ErrDisconnected}, doc: "call before Connect"},
	CodeSessionClosed:                   {category: CategoryTransient, sentinels: []error{ErrDisconnected, ErrTransportClosed}, doc: "session closed while an operation ran"},
	CodeSessionCloseTimeout:             {category: CategoryTransient, doc: "Close went on before the PLC resources were released"},
	CodeSessionCloseFailed:              {category: CategoryBug, doc: "Close returned an error in the stale-detection path"},
	CodeSessionReconnectTakeover:        {category: CategoryBug, doc: "leftover Reconnecting state adopted"},
	CodeSessionHandshakeUnbalanced:      {category: CategoryBug, doc: "handshake counter imbalance"},
	CodeSessionLocalHandshakeFailed:     {category: CategoryConfig, doc: "the handshake with the local AMS router failed"},
	CodeConfigOptionRejected:            {category: CategoryConfig, doc: "invalid option ignored; the previous value is kept"},
	CodeConfigOptionClamped:             {category: CategoryConfig, doc: "option value clamped to the ADS limit"},
	CodeConfigInvalidArgument:           {category: CategoryConfig, doc: "bad API argument"},
	CodeRuntimeNotRunning:               {category: CategoryPLC, sentinels: []error{ErrRuntimeNotRunning}, doc: "PLC runtime not in RUN (CONFIG/STOP); waiting for it", hint: "in CONFIG the runtime port does not exist, so those calls cannot succeed"},
	CodeRuntimeStateUnavailable:         {category: CategoryPLC, doc: "system service gives no runtime state"},
	CodeRuntimeCPUNearLimit:             {category: CategoryPLC, doc: "PLC real-time CPU load is near its configured limit"},
	CodeRuntimeTaskOverrun:              {category: CategoryPLC, doc: "a PLC task overran its cycle", hint: "the task did not finish within its cycle; on the PLC's first task this also delays notifications"},
	CodeRuntimeTaskLoadHigh:             {category: CategoryPLC, doc: "a PLC task uses most of its cycle"},
	CodeRuntimeTaskStatsUnsupported:     {category: CategoryPLC, sentinels: []error{errTaskStatsUnsupported}, doc: "no task statistics exposed"},
	CodeRuntimeRestartUnseen:            {category: CategoryPLC, doc: "the PLC runtime restarted between two state polls: the first task's cycle counter went back; symbol handles are resolved again", hint: "a restart hands out handle numbers again, so an old handle can read another variable"},
	CodeRuntimeTaskStatsFailed:          {category: CategoryTransient, doc: "task statistics could not be read"},
	CodeNotifHeartbeatSilent:            {category: CategoryTransient, doc: "no notification heartbeat within the allowed window; re-subscribing"},
	CodeNotifDroppedAfterRestore:        {category: CategoryPLC, doc: "the PLC dropped the subscriptions again soon after they were restored"},
	CodeNotifHeartbeatObserveOnly:       {category: CategoryTransient, doc: "subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe))"},
	CodeNotifHeartbeatUnavailable:       {category: CategoryPLC, doc: "the notification heartbeat could not be created; retrying, and until then a silent subscription loss goes unnoticed"},
	CodeNotifHeartbeatHandleCollision:   {category: CategoryPLC, doc: "the PLC returned a heartbeat handle already used by a subscription; not using it"},
	CodeNotifSubscriptionsMissing:       {category: CategoryTransient, doc: "registered > active while beat arrives"},
	CodeNotifResubscribeFailed:          {category: CategoryTransient, doc: "re-subscribe attempt failed"},
	CodeNotifResubscribeEmpty:           {category: CategoryPLC, doc: "re-subscribe bound zero items"},
	CodeNotifResubscribePartial:         {category: CategoryTransient, doc: "subscriptions were restored only partly; the missing ones deliver nothing until a later pass"},
	CodeNotifResubscribeDropped:         {category: CategoryConfig, doc: "configs dropped after per-config retry cap"},
	CodeNotifRecoveryFlapping:           {category: CategoryPLC, doc: "the PLC drops the subscriptions soon after each re-subscribe; it cannot carry this notification load", hint: "subscribe to fewer symbols, to structs or arrays instead of their members, use a longer CycleTime, or poll with ReadMultipleSymbols"},
	CodeNotifCyclicStalled:              {category: CategoryPLC, doc: "cyclic subscriptions stopped delivering while the heartbeat arrives; re-subscribing them"},
	CodeNotifOldDropped:                 {category: CategoryPLC, doc: "the first heartbeat stopped while the last one arrives: the PLC dropped its older registrations; re-subscribing them"},
	CodeNotifDeliverySlow:               {category: CategoryPLC, doc: "notifications arrive far slower than their cycle; the PLC is not keeping up", hint: "too many notifications or too short cycle times for this PLC; raise the cycle times, subscribe to structs or arrays instead of single members, or use fewer subscriptions"},
	CodeNotifCycleBelowFirstTask:        {category: CategoryConfig, doc: "notifications cannot arrive faster than the PLC's first task", hint: "ServerCycle and ServerOnChange are checked in the first task's cycle; make the fast task the first task, or use ServerCycle2/ServerOnChange2 for a variable owned by a faster task"},
	CodeNotifCycleOversampled:           {category: CategoryConfig, doc: "ServerCycle samples faster than the task that writes the variable; most samples repeat", hint: "use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 to sample at the end of that task's cycle"},
	CodeNotifCycleIgnoredInContext:      {category: CategoryConfig, doc: "in-context notifications ignore CycleTime and arrive every cycle of the owning task", hint: "ServerCycle2/ServerOnChange2 send the task context in place of the cycle time; use ServerCycle/ServerOnChange to get a slower rate"},
	CodeNotifInContextFallback:          {category: CategoryConfig, doc: "in-context mode unavailable; fell back"},
	CodeNotifPausedNotRunning:           {category: CategoryPLC, doc: "subscriptions wait for the PLC runtime to return to RUN"},
	CodeNotifInContextByCycle:           {category: CategoryConfig, doc: "an in-context subscription without a task context of its own is checked in the task whose cycle equals its CycleTime"},
	CodeNotifOrphanHandle:               {category: CategoryTransient, doc: "samples arrive for a notification handle this session does not own", hint: "a previous session's subscriptions are still registered on the PLC; deleting them"},
	CodeNotifOrphanDeleteFailed:         {category: CategoryTransient, doc: "deleting an orphan handle failed"},
	CodeNotifReleaseFailed:              {category: CategoryTransient, doc: "notification handle delete failed"},
	CodeNotifOwedGivenUp:                {category: CategoryTransient, doc: "gave up deleting handles of an earlier connection; the orphan path deletes them if they stream"},
	CodeNotifOwedOffline:                {category: CategoryTransient, doc: "closed without a connection; handles of an earlier connection were not deleted"},
	CodeSessionCloseReleaseCut:          {category: CategoryTransient, doc: "Close stopped releasing notification handles before all were released"},
	CodeNotifReleasePartial:             {category: CategoryPLC, doc: "the PLC did not release some notification handles"},
	CodeNotifReleaseAborted:             {category: CategoryTransient, doc: "releasing notification handles stopped: the transport failed"},
	CodeNotifHandlesReleased:            {category: CategoryTransient, doc: "released PLC notification handles"},
	CodeNotifOwedReleased:               {category: CategoryTransient, doc: "released the notification handles of an earlier connection"},
	CodeNotifAddRefused:                 {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused a notification add"},
	CodeNotifSubscriptionDormant:        {category: CategoryConfig, doc: "a subscription stopped being retried after its attempts were refused; it stays requested"},
	CodeNotifAddUnbound:                 {category: CategoryTransient, doc: "the PLC accepted a subscription the session could not bind; it stays requested and is retried until Close"},
	CodeNotifAddSingleRetry:             {category: CategoryPLC, doc: "the PLC refused items of a batched notification add with 0x704; each was asked once more as a single add", hint: "acceptedSingly says how many it took that way; if none, the PLC refuses notifications for these symbols or this client (route or TwinCAT security settings)"},
	CodeNotifAddTransportFailed:         {category: CategoryTransient, sentinels: []error{ErrNotificationTransportFailure}, doc: "notification adds could not be sent; the transport failed"},
	CodeNotifChunkTimeout:               {category: CategoryPLC, doc: "subscribe chunk timed out; halving"},
	CodeNotifDuplicate:                  {category: CategoryConfig, sentinels: []error{ErrNotificationDuplicate}, doc: "symbol already subscribed"},
	CodeNotifChannelMismatch:            {category: CategoryConfig, sentinels: []error{ErrNotificationChannelMismatch}, doc: "different update channel on same session"},
	CodeNotifSymbolVanished:             {category: CategoryTransient, sentinels: []error{ErrNotificationSymbolVanished, ErrNotificationStrandedByReload}, doc: "cache reload during subscribe"},
	CodeNotifZeroHandle:                 {category: CategoryPLC, doc: "the PLC answered success with notification handle 0"},
	CodeNotifConsumerSlow:               {category: CategoryConfig, doc: "the caller's update channel is full; samples dropped"},
	CodeNotifEarlyBufferFull:            {category: CategoryPLC, doc: "samples that arrived before their subscription was registered were dropped (buffer full)"},
	CodeNotifChannelClosed:              {category: CategoryConfig, doc: "the caller closed its update channel while still subscribed"},
	CodeNotifDecodeFailed:               {category: CategoryBug, doc: "notification frame/response not decodable"},
	CodeNotifAddReplyMalformed:          {category: CategoryBug, doc: "the PLC's reply to a notification add could not be decoded"},
	CodeSymbolNotFound:                  {category: CategoryConfig, sentinels: []error{ErrBatchSymbolUnresolved}, doc: "symbol name unknown to PLC"},
	CodeSymbolRemovedByOnlineChange:     {category: CategoryPLC, doc: "an online change removed a subscribed symbol; it stays requested and returns if the symbol does"},
	CodeSymbolGoneAfterReconnect:        {category: CategoryConfig, doc: "a subscribed symbol is missing after reconnect; skipped"},
	CodeSymbolCacheStranded:             {category: CategoryTransient, sentinels: []error{ErrBatchSymbolVanished}, doc: "answer for a symbol the cache dropped"},
	CodeSymbolVersionReadFailed:         {category: CategoryTransient, doc: "symbol version read failed; continuing"},
	CodeSymbolCheckFailedReload:         {category: CategoryTransient, doc: "checking the symbols after an online change kept failing; reloading all symbols and re-subscribing"},
	CodeSymbolStaleDetected:             {category: CategoryTransient, doc: "the PLC reports the cached symbols as stale"},
	CodeSymbolChangedUnsignalled:        {category: CategoryTransient, doc: "symbols changed on the PLC without an online-change signal; re-subscribed them, and values read before may have been wrong"},
	CodeSymbolReloadCapExhausted:        {category: CategoryPLC, doc: "too many reloads in the window; falling back to Ignore"},
	CodeSymbolReloadFailed:              {category: CategoryTransient, doc: "the online-change check and the full reload both failed; symbols stay as they were"},
	CodeSymbolBaseTypeUnresolved:        {category: CategoryConfig, doc: "no datatype table loaded; a user-defined type's value is delivered unconverted (LoadSymbols recommended)", hint: "4- and 8-byte widths are ambiguous (DINT/REAL, LINT/LREAL share them), so they cannot be inferred from size; call LoadSymbols (or LoadDataTypes) to load the datatype table; without it this symbol's value is delivered as an unconverted string"},
	CodeSymbolBaseTypeInferred:          {category: CategoryConfig, doc: "no datatype table loaded; the base type is inferred from size (LoadSymbols recommended)"},
	CodeSymbolTypeCycle:                 {category: CategoryBug, doc: "type/children depth cap hit"},
	CodeSymbolDatatypeDecodeFailed:      {category: CategoryBug, doc: "a datatype or symbol table entry could not be decoded"},
	CodeSymbolArrayInvalid:              {category: CategoryBug, doc: "array dimensions invalid or inconsistent"},
	CodeSymbolArrayUneven:               {category: CategoryBug, doc: "the array size is not a whole number of elements; member offsets may be wrong"},
	CodeSymbolHandleReleaseFailed:       {category: CategoryTransient, doc: "symbol handle release failed"},
	CodeSymbolNotLoaded:                 {category: CategoryConfig, doc: "call needs LoadSymbols first"},
	CodeSymbolLookupFailed:              {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused a symbol lookup by name"},
	CodeSymbolLoadFailed:                {category: CategoryTransient, doc: "symbols or datatypes could not be loaded from the PLC"},
	CodeValueUnparsable:                 {category: CategoryBug, sentinels: []error{ErrBatchValueUnparsable}, doc: "bytes don't decode against cached type"},
	CodeValueJSONDefault:                {category: CategoryBug, doc: "a cached value could not be converted to JSON; a zero value is used instead"},
	CodeValueUnserializable:             {category: CategoryConfig, sentinels: []error{ErrBatchValueUnserializable}, doc: "value can't be encoded for type"},
	CodeValueMarshalFailed:              {category: CategoryBug, doc: "JSON marshal of value failed"},
	CodeValueInvalidText:                {category: CategoryBug, doc: "cached value text not parseable for type"},
	CodeReadItemFailed:                  {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused a read item"},
	CodeReadNoResult:                    {category: CategoryPLC, sentinels: []error{ErrBatchNoResult}, doc: "the PLC answered fewer items than requested"},
	CodeReadSumResponseInvalid:          {category: CategoryBug, doc: "sum response lengths inconsistent"},
	CodeWriteItemFailed:                 {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused a write item"},
	CodeWriteNoResult:                   {category: CategoryPLC, sentinels: []error{ErrBatchNoResult}, doc: "the PLC answered fewer write results than requests"},
	CodeCapabilitySumUnsupported:        {category: CategoryPLC, doc: "sum command unsupported; falling back"},
	CodeCapabilityChunkedUnsupported:    {category: CategoryPLC, doc: "chunked download unsupported; fallback"},
	CodeInternalInvariant:               {category: CategoryBug, doc: "internal invariant violated"},
	CodeInternalPanicRecovered:          {category: CategoryBug, doc: "panic recovered in library goroutine"},
	CodeRouterMemoryLow:                 {category: CategoryPLC, doc: "subscribing would leave the PLC router below its reserve; not subscribing all", hint: "on TwinCAT 2 a full router stopped the whole runtime in tests and only a power cycle recovered it; subscribe fewer symbols, or structs and arrays instead of their members, or poll"},
	CodeRouterMemoryFalling:             {category: CategoryPLC, doc: "the PLC router's free memory is falling fast while subscriptions run", hint: "a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll"},
	CodeRouterMemoryNearlyFull:          {category: CategoryPLC, doc: "the PLC router is nearly full while subscriptions run", hint: "a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll"},
	CodeRouterMemoryQuarter:             {category: CategoryPLC, doc: "the PLC router has less than a quarter of its memory free", hint: "a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll"},
	CodeRouterMemoryUnreadable:          {category: CategoryPLC, doc: "the PLC router's memory could not be read; subscriptions are not checked against it"},
	CodeNotifClientUnknown:              {category: CategoryPLC, doc: "the PLC dropped this client and every registration of it (0x715)"},
	CodeNotifHandleAmbiguous:            {category: CategoryConfig, doc: "a delete names a handle number that two subscriptions were given"},
	CodeNotifAliasCollision:             {category: CategoryTransient, doc: "the PLC handed out a handle number the caller holds for another subscription; adding again"},
	CodeCallbackSlow:                    {category: CategoryConfig, doc: "an event callback runs long; later events wait for it"},
	CodeReadChangedDuringRead:           {category: CategoryTransient, doc: "the online-change counter moved again during a batched read"},
	CodeNotifRiskOnChangeLoad:           {category: CategoryConfig, doc: "on-change subscriptions are checked every first-task cycle; this many can overload the PLC", hint: "with a 1 ms first task a CX8190 carried about 660 and a CX7000 about 200 on-change subscriptions at 100 ms in tests; make a slower task the first task, subscribe fewer symbols, or poll"},
	CodeNotifRiskUnbatched:              {category: CategoryConfig, doc: "MaxDelay 0 at fast cycles sends one message per sample; smaller PLCs drop such subscriptions", hint: "in tests a CX7000 dropped 50 subscriptions at 10 ms with MaxDelay 0 and carried 400 with MaxDelay 20 ms; set a MaxDelay"},
	CodeNotifRiskRouterFill:             {category: CategoryConfig, doc: "subscriptions that sample faster than the first task with a long MaxDelay can fill the PLC's router", hint: "in tests 200 such subscriptions at CycleTime 0 with MaxDelay 100 ms filled a CX7000's router until a power cycle; use a CycleTime of at least the first task's, a MaxDelay of 20 ms or less, or fewer subscriptions"},
	CodeNotifRiskFastFirstTask:          {category: CategoryConfig, doc: "subscriptions with maxDelay 0 on a PLC whose first task runs faster than 1 ms may stop", hint: "in tests the PLC delivered for about a second and then deleted such subscriptions itself; a maxDelay of 10 ms or more kept every sample"},
	CodeCapabilityNoOnlineChangeCounter: {category: CategoryPLC, doc: "the PLC has no online-change counter: a change of a variable's type can deliver wrong values until the symbols are checked again", hint: "TwinCAT 3 has TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt; on TwinCAT 2 link TcSystem.lib and export SYSTEMINFO, or load changes with a full download"},
	CodeTCPConnected:                    {category: CategoryEvent, doc: "the TCP connection to the PLC is open; the ADS route is not yet verified"},
	CodeTargetDiscovered:                {category: CategoryEvent, doc: "discovered the target's AMS address"},
	CodeTargetUnverified:                {category: CategoryEvent, doc: "the target NetID was not verified: the device did not answer the identify service; continuing"},
	CodeSourceNetIDDerived:              {category: CategoryEvent, doc: "derived the source AMS NetID from the local IP"},
	CodeSourceContainerNetID:            {category: CategoryEvent, doc: "running in a container; the derived NetID is used for route registration"},
	CodeRouterWaiting:                   {category: CategoryEvent, doc: "the PLC's AMS router is not answering; waiting for it rather than assuming the route is missing"},
	CodeRouterAnsweringAgain:            {category: CategoryEvent, doc: "the PLC's AMS router is answering again"},
	CodeRouteRegistering:                {category: CategoryEvent, doc: "registering a route on the PLC"},
	CodeRouteRegistered:                 {category: CategoryEvent, doc: "the PLC registered the route"},
	CodeRouteExists:                     {category: CategoryEvent, doc: "the route already exists on the PLC; not registering"},
	CodeRouteActive:                     {category: CategoryEvent, doc: "the route is served after registration"},
	CodeRoutePeerListenFirst:            {category: CategoryEvent, doc: "the device answers on its own connection; listening before probing"},
	CodeRoutePeerWait:                   {category: CategoryEvent, doc: "the PLC answered nothing on our connection; listening for one it may open to us"},
	CodeRoutePeerListening:              {category: CategoryEvent, doc: "listening for inbound PLC connections"},
	CodeRoutePeerAdopted:                {category: CategoryEvent, doc: "adopted an inbound connection from the PLC"},
	CodeSessionAddressing:               {category: CategoryEvent, doc: "the session's ADS source and target addresses"},
	CodeSessionReconnected:              {category: CategoryEvent, doc: "reconnected to the PLC"},
	CodeSessionLocalHandshake:           {category: CategoryEvent, doc: "the handshake with the local AMS router finished"},
	CodeSessionCloseStarted:             {category: CategoryEvent, doc: "Close called; shutting down"},
	CodeSessionCloseDone:                {category: CategoryEvent, doc: "Close finished"},
	CodeRuntimeStateChanged:             {category: CategoryEvent, doc: "the PLC runtime state changed"},
	CodeSymbolVersionChanged:            {category: CategoryEvent, doc: "the PLC's symbol version changed"},
	CodeSymbolStaleClose:                {category: CategoryEvent, doc: "stale symbols detected; the Close strategy closes the session"},
	CodeSymbolReloadStarted:             {category: CategoryEvent, doc: "reloading symbols"},
	CodeSymbolReloadWaitingRun:          {category: CategoryEvent, doc: "the symbol reload waits for the PLC to return to RUN"},
	CodeSymbolReloadDone:                {category: CategoryEvent, doc: "symbols reloaded"},
	CodeSymbolLoaded:                    {category: CategoryEvent, doc: "symbol list loaded"},
	CodeSymbolDatatypesLoaded:           {category: CategoryEvent, doc: "datatypes loaded"},
	CodeSymbolRefreshed:                 {category: CategoryEvent, doc: "symbols refreshed"},
	CodeSymbolOnlineChange:              {category: CategoryEvent, doc: "PLC online change detected; samples are flagged and reads wait until the symbols in use are checked"},
	CodeSymbolOnlineChangeChecked:       {category: CategoryEvent, doc: "symbols checked after the online change"},
	CodeCapabilitySumChosen:             {category: CategoryEvent, doc: "SumRead command chosen"},
	CodeCapabilityTransModeDowngraded:   {category: CategoryEvent, doc: "downgraded the notification transmission mode for an older PLC"},
}
