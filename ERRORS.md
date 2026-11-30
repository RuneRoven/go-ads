# Error and warning codes

Generated from `errcodes.go`; do not edit. Every error the library returns is an `*ads.Error` with one of these codes; match it with `errors.Is(err, ads.CodeX)`. Every Warn and Error log record carries the attributes `code` and `category`.

| Category | Who acts |
|---|---|
| transient | nobody: a retry or reconnect fixes it, unless it persists |
| config | the user: wrong configuration, such as a NetID, port or symbol name |
| plc | the PLC owner: overloaded, not in RUN, or misconfigured on its side |
| bug | the library authors |

| Code | Category | Meaning | Also matches |
|---|---|---|---|
| `ads.callback.slow` | config | an event callback runs long; later events wait for it |  |
| `ads.capability.chunked_unsupported` | plc | chunked download unsupported; fallback |  |
| `ads.capability.no_online_change_counter` | plc | the PLC has no online-change counter: a change of a variable's type can deliver wrong values until the symbols are checked again |  |
| `ads.capability.sum_unsupported` | plc | sum command unsupported; falling back |  |
| `ads.config.invalid_argument` | config | bad API argument |  |
| `ads.config.option_clamped` | config | option value clamped to the ADS limit |  |
| `ads.config.option_rejected` | config | invalid option ignored; the previous value is kept |  |
| `ads.internal.invariant` | bug | internal invariant violated |  |
| `ads.internal.panic_recovered` | bug | panic recovered in library goroutine |  |
| `ads.notif.add_refused` | by return code | the PLC refused a notification add |  |
| `ads.notif.add_transport_failed` | transient | notification adds could not be sent; the transport failed | `ErrNotificationTransportFailure` |
| `ads.notif.alias_collision` | transient | the PLC handed out a handle number the caller holds for another subscription; adding again |  |
| `ads.notif.channel_closed` | config | the caller closed its update channel while still subscribed |  |
| `ads.notif.channel_mismatch` | config | different update channel on same session | `ErrNotificationChannelMismatch` |
| `ads.notif.chunk_timeout` | plc | subscribe chunk timed out; halving |  |
| `ads.notif.client_unknown` | plc | the PLC dropped this client and every registration of it (0x715) |  |
| `ads.notif.consumer_slow` | config | the caller's update channel is full; samples dropped |  |
| `ads.notif.cycle_below_first_task` | config | notifications cannot arrive faster than the PLC's first task |  |
| `ads.notif.cycle_ignored_incontext` | config | in-context notifications ignore CycleTime and arrive every cycle of the owning task |  |
| `ads.notif.cycle_oversampled` | config | ServerCycle samples faster than the task that writes the variable; most samples repeat |  |
| `ads.notif.cyclic_stalled` | plc | cyclic subscriptions stopped delivering while the heartbeat arrives; re-subscribing them |  |
| `ads.notif.decode_failed` | bug | notification frame/response not decodable |  |
| `ads.notif.delivery_slow` | plc | notifications arrive far slower than their cycle; the PLC is not keeping up |  |
| `ads.notif.duplicate` | config | symbol already subscribed | `ErrNotificationDuplicate` |
| `ads.notif.early_buffer_full` | plc | samples that arrived before their subscription was registered were dropped (buffer full) |  |
| `ads.notif.handle_ambiguous` | config | a delete names a handle number that two subscriptions were given |  |
| `ads.notif.handles_released` | transient | released PLC notification handles |  |
| `ads.notif.heartbeat_handle_collision` | plc | the PLC returned a heartbeat handle already used by a subscription; not using it |  |
| `ads.notif.heartbeat_observe_only` | transient | subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe)) |  |
| `ads.notif.heartbeat_silent` | transient | no notification heartbeat within the allowed window; re-subscribing |  |
| `ads.notif.heartbeat_unavailable` | plc | the notification heartbeat could not be created; retrying, and until then a silent subscription loss goes unnoticed |  |
| `ads.notif.incontext_fallback` | config | in-context mode unavailable; fell back |  |
| `ads.notif.load_risk` | config | this mix of subscriptions can overload the PLC |  |
| `ads.notif.old_dropped` | plc | the first heartbeat stopped while the last one arrives: the PLC dropped its older registrations; re-subscribing them |  |
| `ads.notif.orphan_delete_failed` | transient | deleting an orphan handle failed |  |
| `ads.notif.orphan_handle` | transient | samples arrive for a notification handle this session does not own |  |
| `ads.notif.recovery_flapping` | plc | the PLC drops the subscriptions soon after each re-subscribe; it cannot carry this notification load |  |
| `ads.notif.release_failed` | transient | notification handle delete failed |  |
| `ads.notif.resubscribe_dropped` | config | configs dropped after per-config retry cap |  |
| `ads.notif.resubscribe_empty` | plc | re-subscribe bound zero items |  |
| `ads.notif.resubscribe_failed` | transient | re-subscribe attempt failed |  |
| `ads.notif.resubscribe_partial` | transient | subscriptions were restored only partly; the missing ones deliver nothing until a later pass |  |
| `ads.notif.subscriptions_missing` | transient | registered > active while beat arrives |  |
| `ads.notif.symbol_vanished` | transient | cache reload during subscribe | `ErrNotificationSymbolVanished`, `ErrNotificationStrandedByReload` |
| `ads.notif.zero_handle` | plc | the PLC answered success with notification handle 0 |  |
| `ads.read.changed_during_read` | transient | the online-change counter moved again during a batched read |  |
| `ads.read.item_failed` | by return code | the PLC refused a read item |  |
| `ads.read.no_result` | plc | the PLC answered fewer items than requested | `ErrBatchNoResult` |
| `ads.read.sum_response_invalid` | bug | sum response lengths inconsistent |  |
| `ads.runtime.cpu_near_limit` | plc | PLC real-time CPU load is near its configured limit |  |
| `ads.runtime.not_running` | plc | PLC runtime not in RUN (CONFIG/STOP); waiting for it | `ErrRuntimeNotRunning` |
| `ads.runtime.state_unavailable` | plc | system service gives no runtime state |  |
| `ads.runtime.task_load_high` | plc | a PLC task uses most of its cycle |  |
| `ads.runtime.task_overrun` | plc | a PLC task overran its cycle |  |
| `ads.runtime.task_stats_unsupported` | plc | no task statistics exposed | `(task statistics unsupported)` |
| `ads.session.close_failed` | bug | Close returned an error in the stale-detection path |  |
| `ads.session.close_timeout` | transient | Close went on before the PLC resources were released |  |
| `ads.session.closed` | transient | session closed while an operation ran | `ErrDisconnected`, `ErrTransportClosed` |
| `ads.session.disconnected` | transient | the session lost its connection; no data is read until it reconnects | `ErrDisconnected` |
| `ads.session.flapping` | plc | the connection keeps dropping soon after each reconnect; cooling down before the next |  |
| `ads.session.handshake_unbalanced` | bug | handshake counter imbalance |  |
| `ads.session.not_connected` | config | call before Connect | `ErrDisconnected` |
| `ads.session.reconnect_exhausted` | transient | reconnect attempts exhausted; the session is closed |  |
| `ads.session.reconnect_failed` | transient | a reconnect attempt failed; retrying |  |
| `ads.session.reconnect_takeover` | bug | leftover Reconnecting state adopted |  |
| `ads.session.restore_slow` | plc | the session is ready before all subscriptions were restored |  |
| `ads.symbol.array_invalid` | bug | array dimensions invalid or inconsistent |  |
| `ads.symbol.base_type_unresolved` | config | no datatype table loaded; the base type is inferred from size (LoadSymbols recommended) |  |
| `ads.symbol.cache_stranded` | transient | answer for a symbol the cache dropped | `ErrBatchSymbolVanished` |
| `ads.symbol.datatype_decode_failed` | bug | a datatype or symbol table entry could not be decoded |  |
| `ads.symbol.gone_after_reconnect` | config | a subscribed symbol is missing after reconnect; skipped |  |
| `ads.symbol.handle_release_failed` | transient | symbol handle release failed |  |
| `ads.symbol.not_found` | config | symbol name unknown to PLC | `ErrBatchSymbolUnresolved` |
| `ads.symbol.not_loaded` | config | call needs LoadSymbols first |  |
| `ads.symbol.reload_cap_exhausted` | plc | too many reloads in the window; falling back to Ignore |  |
| `ads.symbol.reload_failed` | transient | the online-change check and the full reload both failed; symbols stay as they were |  |
| `ads.symbol.stale_detected` | transient | the PLC reports the cached symbols as stale |  |
| `ads.symbol.type_cycle` | bug | type/children depth cap hit |  |
| `ads.symbol.version_read_failed` | transient | symbol version read failed; continuing |  |
| `ads.value.invalid_text` | bug | cached value text not parseable for type |  |
| `ads.value.marshal_failed` | bug | JSON marshal of value failed |  |
| `ads.value.unparsable` | bug | bytes don't decode against cached type | `ErrBatchValueUnparsable` |
| `ads.value.unserializable` | config | value can't be encoded for type | `ErrBatchValueUnserializable` |
| `ads.write.item_failed` | by return code | the PLC refused a write item |  |
| `ads.write.no_result` | plc | the PLC answered fewer write results than requests | `ErrBatchNoResult` |
| `ams.frame.encode_failed` | bug | request could not be encoded |  |
| `ams.frame.malformed` | bug | inbound frame fails AMS framing checks |  |
| `ams.queue.notif_overflow` | plc | the inbound notification queue is full; frames dropped (PLC overrun or slow handler) |  |
| `ams.queue.recv_overflow` | plc | the inbound reply queue is full; frames dropped (PLC overrun or slow handler) |  |
| `ams.request.cancelled` | transient | request cancelled by caller or shutdown |  |
| `ams.request.timeout` | transient | no reply within requestTimeout |  |
| `ams.route.activation_failed` | config | route registered but never served |  |
| `ams.route.not_served` | config | reset before any frame (route/NetID/port/credentials/eviction) | `ErrRouteNotServed` |
| `ams.route.peer_listen_failed` | config | the inbound AMS port could not be bound; a device that needs it may time out every request |  |
| `ams.route.peer_route` | config | PLC answers only on its own inbound connection |  |
| `ams.route.register_failed` | config | UDP route registration refused or unanswered |  |
| `ams.route.silent` | config | the PLC accepted the connection but answered nothing; backing off before trying again |  |
| `ams.route.source_ip_mismatch` | config | TCP and UDP source IPs differ (NAT, Docker or VPN?) |  |
| `ams.router.mailbox_full` | plc | the PLC's AMS router mailbox is full and refused a request; the PLC is not keeping up |  |
| `ams.router.memory_low` | plc | the PLC router's free memory is low | `ErrRouterMemoryLow` |
| `ams.router.memory_unreadable` | plc | the PLC router's memory could not be read; subscriptions are not checked against it |  |
| `ams.router.unresponsive` | transient | the PLC answered neither router read; it is overloaded or unreachable | `ErrRouterUnresponsive` |
| `ams.target.discovery_failed` | config | target address could not be discovered |  |
| `ams.target.netid_mismatch` | config | the configured target NetID differs from the one the device reports |  |
| `ams.target.port_not_found` | config | AMS port not served. In CONFIG this is plc: see ads.runtime.not_running |  |
| `ams.target.unreachable` | config | router does not know the target NetID |  |
| `ams.tcp.closed` | transient | request on a closed transport | `ErrTransportClosed` |
| `ams.tcp.dial_failed` | transient | TCP connect to the PLC failed |  |
| `ams.tcp.dropped_established` | transient | the PLC closed a connection that had carried frames | `ErrEstablishedDropped` |
| `ams.tcp.link_silent` | transient | no frame arrived on either socket for N windows; reconnecting |  |
| `ams.tcp.read_failed` | transient | socket read failed for another reason |  |
| `ams.tcp.write_failed` | transient | socket write/deadline failed |  |
