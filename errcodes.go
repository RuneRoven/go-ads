package ads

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
	CodeFrameEncodeFailed     Code = "ams.frame.encode_failed"
	CodeQueueNotifOverflow    Code = "ams.queue.notif_overflow"
	CodeQueueRecvOverflow     Code = "ams.queue.recv_overflow"
	CodeRequestTimeout        Code = "ams.request.timeout"
	CodeRequestCancelled      Code = "ams.request.cancelled"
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
	CodeConfigOptionRejected          Code = "ads.config.option_rejected"
	CodeConfigOptionClamped           Code = "ads.config.option_clamped"
	CodeConfigInvalidArgument         Code = "ads.config.invalid_argument"
	CodeRuntimeNotRunning             Code = "ads.runtime.not_running"
	CodeRuntimeStateUnavailable       Code = "ads.runtime.state_unavailable"
	CodeRuntimeCPUNearLimit           Code = "ads.runtime.cpu_near_limit"
	CodeRuntimeTaskOverrun            Code = "ads.runtime.task_overrun"
	CodeRuntimeTaskLoadHigh           Code = "ads.runtime.task_load_high"
	CodeRuntimeTaskStatsUnsupported   Code = "ads.runtime.task_stats_unsupported"
	CodeNotifHeartbeatSilent          Code = "ads.notif.heartbeat_silent"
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
	CodeNotifOrphanHandle             Code = "ads.notif.orphan_handle"
	CodeNotifOrphanDeleteFailed       Code = "ads.notif.orphan_delete_failed"
	CodeNotifReleaseFailed            Code = "ads.notif.release_failed"
	CodeNotifHandlesReleased          Code = "ads.notif.handles_released"
	CodeNotifAddRefused               Code = "ads.notif.add_refused"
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
	CodeSymbolNotFound                Code = "ads.symbol.not_found"
	CodeSymbolGoneAfterReconnect      Code = "ads.symbol.gone_after_reconnect"
	CodeSymbolCacheStranded           Code = "ads.symbol.cache_stranded"
	CodeSymbolVersionReadFailed       Code = "ads.symbol.version_read_failed"
	CodeSymbolStaleDetected           Code = "ads.symbol.stale_detected"
	CodeSymbolReloadCapExhausted      Code = "ads.symbol.reload_cap_exhausted"
	CodeSymbolReloadFailed            Code = "ads.symbol.reload_failed"
	CodeSymbolBaseTypeUnresolved      Code = "ads.symbol.base_type_unresolved"
	CodeSymbolTypeCycle               Code = "ads.symbol.type_cycle"
	CodeSymbolDatatypeDecodeFailed    Code = "ads.symbol.datatype_decode_failed"
	CodeSymbolArrayInvalid            Code = "ads.symbol.array_invalid"
	CodeSymbolHandleReleaseFailed     Code = "ads.symbol.handle_release_failed"
	CodeSymbolNotLoaded               Code = "ads.symbol.not_loaded"
	CodeValueUnparsable               Code = "ads.value.unparsable"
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
	CodeRouterMemoryUnreadable Code = "ams.router.memory_unreadable"

	// ads layer
	CodeNotifClientUnknown              Code = "ads.notif.client_unknown"
	CodeNotifHandleAmbiguous            Code = "ads.notif.handle_ambiguous"
	CodeNotifAliasCollision             Code = "ads.notif.alias_collision"
	CodeCallbackSlow                    Code = "ads.callback.slow"
	CodeReadChangedDuringRead           Code = "ads.read.changed_during_read"
	CodeNotifLoadRisk                   Code = "ads.notif.load_risk"
	CodeCapabilityNoOnlineChangeCounter Code = "ads.capability.no_online_change_counter"
)

// codeDef is a code's fixed properties.
type codeDef struct {
	category Category
	// byReturnCode: the category comes from the PLC's return code instead.
	byReturnCode bool
	sentinels    []error // older errors the code also matches
	doc          string
}

var catalog = map[Code]codeDef{
	CodeTCPDialFailed:                   {category: CategoryTransient, doc: "TCP connect to the PLC failed"},
	CodeTCPDroppedEstablished:           {category: CategoryTransient, sentinels: []error{ErrEstablishedDropped}, doc: "the PLC closed a connection that had carried frames"},
	CodeTCPReadFailed:                   {category: CategoryTransient, doc: "socket read failed for another reason"},
	CodeTCPWriteFailed:                  {category: CategoryTransient, doc: "socket write/deadline failed"},
	CodeTCPLinkSilent:                   {category: CategoryTransient, doc: "no frame arrived on either socket for N windows; reconnecting"},
	CodeTCPClosed:                       {category: CategoryTransient, sentinels: []error{ErrTransportClosed}, doc: "request on a closed transport"},
	CodeFrameMalformed:                  {category: CategoryBug, doc: "inbound frame fails AMS framing checks"},
	CodeFrameEncodeFailed:               {category: CategoryBug, doc: "request could not be encoded"},
	CodeQueueNotifOverflow:              {category: CategoryPLC, doc: "the inbound notification queue is full; frames dropped (PLC overrun or slow handler)"},
	CodeQueueRecvOverflow:               {category: CategoryPLC, doc: "the inbound reply queue is full; frames dropped (PLC overrun or slow handler)"},
	CodeRequestTimeout:                  {category: CategoryTransient, doc: "no reply within requestTimeout"},
	CodeRequestCancelled:                {category: CategoryTransient, doc: "request cancelled by caller or shutdown"},
	CodeRouterMailboxFull:               {category: CategoryPLC, doc: "the PLC's AMS router mailbox is full and refused a request; the PLC is not keeping up"},
	CodeRouterUnresponsive:              {category: CategoryTransient, sentinels: []error{ErrRouterUnresponsive}, doc: "the PLC answered neither router read; it is overloaded or unreachable"},
	CodeRouteNotServed:                  {category: CategoryConfig, sentinels: []error{ErrRouteNotServed}, doc: "reset before any frame (route/NetID/port/credentials/eviction)"},
	CodeRouteSilent:                     {category: CategoryConfig, doc: "the PLC accepted the connection but answered nothing; backing off before trying again"},
	CodeRouteActivationFailed:           {category: CategoryConfig, doc: "route registered but never served"},
	CodeRouteRegisterFailed:             {category: CategoryConfig, doc: "UDP route registration refused or unanswered"},
	CodeRoutePeerRoute:                  {category: CategoryConfig, doc: "PLC answers only on its own inbound connection"},
	CodeRoutePeerListenFailed:           {category: CategoryConfig, doc: "the inbound AMS port could not be bound; a device that needs it may time out every request"},
	CodeRouteSourceIPMismatch:           {category: CategoryConfig, doc: "TCP and UDP source IPs differ (NAT, Docker or VPN?)"},
	CodeTargetNetIDMismatch:             {category: CategoryConfig, doc: "the configured target NetID differs from the one the device reports"},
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
	CodeConfigOptionRejected:            {category: CategoryConfig, doc: "invalid option ignored; the previous value is kept"},
	CodeConfigOptionClamped:             {category: CategoryConfig, doc: "option value clamped to the ADS limit"},
	CodeConfigInvalidArgument:           {category: CategoryConfig, doc: "bad API argument"},
	CodeRuntimeNotRunning:               {category: CategoryPLC, sentinels: []error{ErrRuntimeNotRunning}, doc: "PLC runtime not in RUN (CONFIG/STOP); waiting for it"},
	CodeRuntimeStateUnavailable:         {category: CategoryPLC, doc: "system service gives no runtime state"},
	CodeRuntimeCPUNearLimit:             {category: CategoryPLC, doc: "PLC real-time CPU load is near its configured limit"},
	CodeRuntimeTaskOverrun:              {category: CategoryPLC, doc: "a PLC task overran its cycle"},
	CodeRuntimeTaskLoadHigh:             {category: CategoryPLC, doc: "a PLC task uses most of its cycle"},
	CodeRuntimeTaskStatsUnsupported:     {category: CategoryPLC, sentinels: []error{errTaskStatsUnsupported}, doc: "no task statistics exposed"},
	CodeNotifHeartbeatSilent:            {category: CategoryTransient, doc: "no notification heartbeat within the allowed window; re-subscribing"},
	CodeNotifHeartbeatObserveOnly:       {category: CategoryTransient, doc: "subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe))"},
	CodeNotifHeartbeatUnavailable:       {category: CategoryPLC, doc: "the notification heartbeat could not be created; retrying, and until then a silent subscription loss goes unnoticed"},
	CodeNotifHeartbeatHandleCollision:   {category: CategoryPLC, doc: "the PLC returned a heartbeat handle already used by a subscription; not using it"},
	CodeNotifSubscriptionsMissing:       {category: CategoryTransient, doc: "registered > active while beat arrives"},
	CodeNotifResubscribeFailed:          {category: CategoryTransient, doc: "re-subscribe attempt failed"},
	CodeNotifResubscribeEmpty:           {category: CategoryPLC, doc: "re-subscribe bound zero items"},
	CodeNotifResubscribePartial:         {category: CategoryTransient, doc: "subscriptions were restored only partly; the missing ones deliver nothing until a later pass"},
	CodeNotifResubscribeDropped:         {category: CategoryConfig, doc: "configs dropped after per-config retry cap"},
	CodeNotifRecoveryFlapping:           {category: CategoryPLC, doc: "the PLC drops the subscriptions soon after each re-subscribe; it cannot carry this notification load"},
	CodeNotifCyclicStalled:              {category: CategoryPLC, doc: "cyclic subscriptions stopped delivering while the heartbeat arrives; re-subscribing them"},
	CodeNotifOldDropped:                 {category: CategoryPLC, doc: "the first heartbeat stopped while the last one arrives: the PLC dropped its older registrations; re-subscribing them"},
	CodeNotifDeliverySlow:               {category: CategoryPLC, doc: "notifications arrive far slower than their cycle; the PLC is not keeping up"},
	CodeNotifCycleBelowFirstTask:        {category: CategoryConfig, doc: "notifications cannot arrive faster than the PLC's first task"},
	CodeNotifCycleOversampled:           {category: CategoryConfig, doc: "ServerCycle samples faster than the task that writes the variable; most samples repeat"},
	CodeNotifCycleIgnoredInContext:      {category: CategoryConfig, doc: "in-context notifications ignore CycleTime and arrive every cycle of the owning task"},
	CodeNotifInContextFallback:          {category: CategoryConfig, doc: "in-context mode unavailable; fell back"},
	CodeNotifOrphanHandle:               {category: CategoryTransient, doc: "samples arrive for a notification handle this session does not own"},
	CodeNotifOrphanDeleteFailed:         {category: CategoryTransient, doc: "deleting an orphan handle failed"},
	CodeNotifReleaseFailed:              {category: CategoryTransient, doc: "notification handle delete failed"},
	CodeNotifHandlesReleased:            {category: CategoryTransient, doc: "released PLC notification handles"},
	CodeNotifAddRefused:                 {category: CategoryPLC, byReturnCode: true, doc: "the PLC refused a notification add"},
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
	CodeSymbolNotFound:                  {category: CategoryConfig, sentinels: []error{ErrBatchSymbolUnresolved}, doc: "symbol name unknown to PLC"},
	CodeSymbolGoneAfterReconnect:        {category: CategoryConfig, doc: "a subscribed symbol is missing after reconnect; skipped"},
	CodeSymbolCacheStranded:             {category: CategoryTransient, sentinels: []error{ErrBatchSymbolVanished}, doc: "answer for a symbol the cache dropped"},
	CodeSymbolVersionReadFailed:         {category: CategoryTransient, doc: "symbol version read failed; continuing"},
	CodeSymbolStaleDetected:             {category: CategoryTransient, doc: "the PLC reports the cached symbols as stale"},
	CodeSymbolReloadCapExhausted:        {category: CategoryPLC, doc: "too many reloads in the window; falling back to Ignore"},
	CodeSymbolReloadFailed:              {category: CategoryTransient, doc: "the online-change check and the full reload both failed; symbols stay as they were"},
	CodeSymbolBaseTypeUnresolved:        {category: CategoryConfig, doc: "no datatype table loaded; the base type is inferred from size (LoadSymbols recommended)"},
	CodeSymbolTypeCycle:                 {category: CategoryBug, doc: "type/children depth cap hit"},
	CodeSymbolDatatypeDecodeFailed:      {category: CategoryBug, doc: "a datatype or symbol table entry could not be decoded"},
	CodeSymbolArrayInvalid:              {category: CategoryBug, doc: "array dimensions invalid or inconsistent"},
	CodeSymbolHandleReleaseFailed:       {category: CategoryTransient, doc: "symbol handle release failed"},
	CodeSymbolNotLoaded:                 {category: CategoryConfig, doc: "call needs LoadSymbols first"},
	CodeValueUnparsable:                 {category: CategoryBug, sentinels: []error{ErrBatchValueUnparsable}, doc: "bytes don't decode against cached type"},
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
	CodeRouterMemoryLow:                 {category: CategoryPLC, sentinels: []error{ErrRouterMemoryLow}, doc: "the PLC router's free memory is low"},
	CodeRouterMemoryUnreadable:          {category: CategoryPLC, doc: "the PLC router's memory could not be read; subscriptions are not checked against it"},
	CodeNotifClientUnknown:              {category: CategoryPLC, doc: "the PLC dropped this client and every registration of it (0x715)"},
	CodeNotifHandleAmbiguous:            {category: CategoryConfig, doc: "a delete names a handle number that two subscriptions were given"},
	CodeNotifAliasCollision:             {category: CategoryTransient, doc: "the PLC handed out a handle number the caller holds for another subscription; adding again"},
	CodeCallbackSlow:                    {category: CategoryConfig, doc: "an event callback runs long; later events wait for it"},
	CodeReadChangedDuringRead:           {category: CategoryTransient, doc: "the online-change counter moved again during a batched read"},
	CodeNotifLoadRisk:                   {category: CategoryConfig, doc: "this mix of subscriptions can overload the PLC"},
	CodeCapabilityNoOnlineChangeCounter: {category: CategoryPLC, doc: "the PLC has no online-change counter: a change of a variable's type can deliver wrong values until the symbols are checked again"},
}
