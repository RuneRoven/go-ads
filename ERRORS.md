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
| `ads.capability.no_online_change_counter` | plc | the PLC has no online-change counter; a type change is caught late |  |
| `ads.capability.sum_unsupported` | plc | sum command unsupported; fallback |  |
| `ads.config.invalid_argument` | config | bad API argument |  |
| `ads.config.option_clamped` | config | option value clamped to ADS limit |  |
| `ads.config.option_rejected` | config | invalid option ignored; default kept |  |
| `ads.internal.invariant` | bug | internal invariant violated |  |
| `ads.internal.panic_recovered` | bug | panic recovered in library goroutine |  |
| `ads.notif.add_refused` | by return code | PLC refused AddDeviceNotification |  |
| `ads.notif.add_transport_failed` | transient | batch subscribe could not be sent | `ErrNotificationTransportFailure` |
| `ads.notif.alias_collision` | transient | the PLC handed out a handle number the caller already holds for another subscription |  |
| `ads.notif.channel_closed` | config | caller closed update channel while subscribed |  |
| `ads.notif.channel_mismatch` | config | different update channel on same session | `ErrNotificationChannelMismatch` |
| `ads.notif.chunk_timeout` | plc | subscribe chunk timed out; halving |  |
| `ads.notif.client_unknown` | plc | the PLC dropped this client and every registration of it (0x715) |  |
| `ads.notif.consumer_slow` | config | caller's update channel full; sample dropped |  |
| `ads.notif.cycle_below_first_task` | config | requested cycle < first task cycle |  |
| `ads.notif.cycle_ignored_incontext` | config | in-context mode ignores CycleTime |  |
| `ads.notif.cycle_oversampled` | config | ServerCycle faster than writing task |  |
| `ads.notif.cyclic_stalled` | plc | cyclic subscription silent while beat continues |  |
| `ads.notif.decode_failed` | bug | notification frame/response not decodable |  |
| `ads.notif.delivery_slow` | plc | samples arrive far slower than cycle |  |
| `ads.notif.duplicate` | config | symbol already subscribed | `ErrNotificationDuplicate` |
| `ads.notif.early_buffer_full` | plc | pre-registration buffer full; sample dropped |  |
| `ads.notif.handle_ambiguous` | config | a delete names a handle number that two subscriptions were given |  |
| `ads.notif.handles_released` | transient | cleanup released handles |  |
| `ads.notif.heartbeat_handle_collision` | plc | PLC reused a live handle for heartbeat |  |
| `ads.notif.heartbeat_observe_only` | transient | heartbeat silent; Observe mode, no action |  |
| `ads.notif.heartbeat_silent` | transient | heartbeat missed; subscriptions considered dead |  |
| `ads.notif.heartbeat_unavailable` | plc | heartbeat subscription could not be created |  |
| `ads.notif.incontext_fallback` | config | in-context mode unavailable; fell back |  |
| `ads.notif.load_risk` | config | this mix of subscriptions can overload the PLC |  |
| `ads.notif.old_dropped` | plc | first beat silent, last beat alive: PLC dropped older registrations |  |
| `ads.notif.orphan_delete_failed` | transient | deleting an orphan handle failed |  |
| `ads.notif.orphan_handle` | transient | samples for a handle this session doesn't own |  |
| `ads.notif.recovery_flapping` | plc | subscriptions drop again after each recovery |  |
| `ads.notif.release_failed` | transient | notification handle delete failed |  |
| `ads.notif.resubscribe_dropped` | config | configs dropped after per-config retry cap |  |
| `ads.notif.resubscribe_empty` | plc | re-subscribe bound zero items |  |
| `ads.notif.resubscribe_failed` | transient | re-subscribe attempt failed |  |
| `ads.notif.resubscribe_partial` | transient | re-subscribe restored only some symbols |  |
| `ads.notif.subscriptions_missing` | transient | registered > active while beat arrives |  |
| `ads.notif.symbol_vanished` | transient | cache reload during subscribe | `ErrNotificationSymbolVanished`, `ErrNotificationStrandedByReload` |
| `ads.notif.zero_handle` | plc | PLC returned success with handle 0 |  |
| `ads.read.changed_during_read` | transient | the online-change counter moved again during a batched read |  |
| `ads.read.item_failed` | by return code | per-item read refused |  |
| `ads.read.no_result` | plc | PLC returned fewer items than requested | `ErrBatchNoResult` |
| `ads.read.sum_response_invalid` | bug | sum response lengths inconsistent |  |
| `ads.runtime.cpu_near_limit` | plc | RT CPU near configured limit |  |
| `ads.runtime.not_running` | plc | runtime not in RUN (CONFIG/STOP) | `ErrRuntimeNotRunning` |
| `ads.runtime.state_unavailable` | plc | system service gives no runtime state |  |
| `ads.runtime.task_load_high` | plc | PLC task uses most of its cycle |  |
| `ads.runtime.task_overrun` | plc | PLC task exceeded its cycle |  |
| `ads.runtime.task_stats_unsupported` | plc | no task statistics exposed | `(task statistics unsupported)` |
| `ads.session.close_failed` | bug | Close returned an error in stale-detection path |  |
| `ads.session.close_timeout` | transient | Close didn't wait for in-flight reconnect |  |
| `ads.session.closed` | transient | session closed while an operation ran | `ErrDisconnected`, `ErrTransportClosed` |
| `ads.session.disconnected` | transient | session lost transport; reconnect starts |  |
| `ads.session.flapping` | plc | reconnects keep failing soon after success |  |
| `ads.session.handshake_unbalanced` | bug | handshake counter imbalance |  |
| `ads.session.not_connected` | config | call before Connect | `ErrDisconnected` |
| `ads.session.reconnect_exhausted` | transient | max attempts reached; session closed |  |
| `ads.session.reconnect_failed` | transient | one reconnect attempt failed |  |
| `ads.session.reconnect_takeover` | bug | leftover Reconnecting state adopted |  |
| `ads.session.restore_slow` | plc | the session is ready before all subscriptions were restored |  |
| `ads.symbol.array_invalid` | bug | array dimensions invalid or inconsistent |  |
| `ads.symbol.base_type_unresolved` | config | no datatype table; type inferred or unconverted |  |
| `ads.symbol.cache_stranded` | transient | answer for a symbol the cache dropped | `ErrBatchSymbolVanished` |
| `ads.symbol.datatype_decode_failed` | bug | datatype/symbol entry not decodable |  |
| `ads.symbol.gone_after_reconnect` | config | subscribed symbol missing after reconnect |  |
| `ads.symbol.handle_release_failed` | transient | symbol handle release failed |  |
| `ads.symbol.not_found` | config | symbol name unknown to PLC | `ErrBatchSymbolUnresolved` |
| `ads.symbol.not_loaded` | config | call needs LoadSymbols first |  |
| `ads.symbol.reload_cap_exhausted` | plc | too many reloads in window |  |
| `ads.symbol.reload_failed` | transient | auto-reload after stale detection failed |  |
| `ads.symbol.stale_detected` | transient | stale-cache code seen |  |
| `ads.symbol.type_cycle` | bug | type/children depth cap hit |  |
| `ads.symbol.version_read_failed` | transient | symbol version read failed; continuing |  |
| `ads.value.invalid_text` | bug | cached value text not parseable for type |  |
| `ads.value.marshal_failed` | bug | JSON marshal of value failed |  |
| `ads.value.unparsable` | bug | bytes don't decode against cached type | `ErrBatchValueUnparsable` |
| `ads.value.unserializable` | config | value can't be encoded for type | `ErrBatchValueUnserializable` |
| `ads.write.item_failed` | by return code | per-item write refused |  |
| `ads.write.no_result` | plc | fewer write results than requests | `ErrBatchNoResult` |
| `ams.frame.encode_failed` | bug | request could not be encoded |  |
| `ams.frame.malformed` | bug | inbound frame fails AMS framing checks |  |
| `ams.queue.notif_overflow` | plc | inbound notification queue full; frame dropped |  |
| `ams.queue.recv_overflow` | plc | inbound reply queue full; frame dropped |  |
| `ams.request.cancelled` | transient | request cancelled by caller or shutdown |  |
| `ams.request.timeout` | transient | no reply within requestTimeout |  |
| `ams.route.activation_failed` | config | route registered but never served |  |
| `ams.route.not_served` | config | reset before any frame (route/NetID/port/credentials/eviction) | `ErrRouteNotServed` |
| `ams.route.peer_listen_failed` | config | inbound AMS port could not be bound |  |
| `ams.route.peer_route` | config | PLC answers only on its own inbound connection |  |
| `ams.route.register_failed` | config | UDP route registration refused or unanswered |  |
| `ams.route.silent` | config | TCP accepted but no AMS answer |  |
| `ams.route.source_ip_mismatch` | config | TCP and UDP source IPs differ |  |
| `ams.router.mailbox_full` | plc | PLC router refused: mailbox full |  |
| `ams.router.memory_low` | plc | subscribing would leave the PLC router below its reserve | `ErrRouterMemoryLow` |
| `ams.router.memory_unreadable` | plc | the PLC router's memory could not be read; subscriptions are not checked against it |  |
| `ams.router.unresponsive` | transient | router answered nothing within grace | `ErrRouterUnresponsive` |
| `ams.target.discovery_failed` | config | target address could not be discovered |  |
| `ams.target.netid_mismatch` | config | configured NetID ≠ device's own |  |
| `ams.target.port_not_found` | config | AMS port not served. In CONFIG this is plc: see ads.runtime.not_running |  |
| `ams.target.unreachable` | config | router does not know the target NetID |  |
| `ams.tcp.closed` | transient | request on a closed transport | `ErrTransportClosed` |
| `ams.tcp.dial_failed` | transient | TCP connect to the PLC failed |  |
| `ams.tcp.dropped_established` | transient | connection that had carried frames was closed | `ErrEstablishedDropped` |
| `ams.tcp.link_silent` | transient | no frame on either socket for N windows; forced reconnect |  |
| `ams.tcp.read_failed` | transient | socket read failed for another reason |  |
| `ams.tcp.write_failed` | transient | socket write/deadline failed |  |
