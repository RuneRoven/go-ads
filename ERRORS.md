# Error and warning codes

Generated from `errcodes.go`; do not edit. Every error the library returns is an `*ads.Error` with one of these codes; match it with `errors.Is(err, ads.CodeX)`. Every Info, Warn and Error log record carries the attributes `code` and `category`.

| Category | Who acts |
|---|---|
| transient | nobody: a retry or reconnect fixes it, unless it persists |
| config | the user: wrong configuration, such as a NetID, port or symbol name |
| plc | the PLC owner: overloaded, not in RUN, or misconfigured on its side |
| bug | the library authors |
| event | nobody: normal operation, logged at Info |

| Code | Category | Meaning | Hint | Also matches |
|---|---|---|---|---|
| `ads.callback.slow` | config | an event callback runs long; later events wait for it |  |  |
| `ads.capability.chunked_unsupported` | plc | chunked download unsupported; fallback |  |  |
| `ads.capability.no_online_change_counter` | plc | the PLC has no online-change counter: a change of a variable's type can deliver wrong values until the symbols are checked again | TwinCAT 3 has TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt; on TwinCAT 2 link TcSystem.lib and export SYSTEMINFO, or load changes with a full download |  |
| `ads.capability.sum_chosen` | event | SumRead command chosen |  |  |
| `ads.capability.sum_unsupported` | plc | sum command unsupported; falling back |  |  |
| `ads.capability.transmode_downgraded` | event | downgraded the notification transmission mode for an older PLC |  |  |
| `ads.config.invalid_argument` | config | bad API argument |  |  |
| `ads.config.option_clamped` | config | option value clamped to the ADS limit |  |  |
| `ads.config.option_rejected` | config | invalid option ignored; the previous value is kept |  |  |
| `ads.internal.invariant` | bug | internal invariant violated |  |  |
| `ads.internal.panic_recovered` | bug | panic recovered in library goroutine |  |  |
| `ads.notif.add_refused` | by return code | the PLC refused a notification add |  |  |
| `ads.notif.add_reply_malformed` | bug | the PLC's reply to a notification add could not be decoded |  |  |
| `ads.notif.add_single_retry` | plc | the PLC refused items of a batched notification add with 0x704; each was asked once more as a single add | acceptedSingly says how many it took that way; if none, the PLC refuses notifications for these symbols or this client (route or TwinCAT security settings) |  |
| `ads.notif.add_transport_failed` | transient | notification adds could not be sent; the transport failed |  | `ErrNotificationTransportFailure` |
| `ads.notif.add_unbound` | transient | the PLC accepted a subscription the session could not bind; it stays requested and is retried until Close |  |  |
| `ads.notif.alias_collision` | transient | the PLC handed out a handle number the caller holds for another subscription; adding again |  |  |
| `ads.notif.channel_closed` | config | the caller closed its update channel while still subscribed |  |  |
| `ads.notif.channel_mismatch` | config | different update channel on same session |  | `ErrNotificationChannelMismatch` |
| `ads.notif.chunk_timeout` | plc | subscribe chunk timed out; halving |  |  |
| `ads.notif.client_unknown` | plc | the PLC dropped this client and every registration of it (0x715) |  |  |
| `ads.notif.consumer_slow` | config | the caller's update channel is full; samples dropped |  |  |
| `ads.notif.cycle_below_first_task` | config | notifications cannot arrive faster than the PLC's first task | ServerCycle and ServerOnChange are checked in the first task's cycle; make the fast task the first task, or use ServerCycle2/ServerOnChange2 for a variable owned by a faster task |  |
| `ads.notif.cycle_ignored_incontext` | config | in-context notifications ignore CycleTime and arrive every cycle of the owning task | ServerCycle2/ServerOnChange2 send the task context in place of the cycle time; use ServerCycle/ServerOnChange to get a slower rate |  |
| `ads.notif.cycle_oversampled` | config | ServerCycle samples faster than the task that writes the variable; most samples repeat | use ServerOnChange, a CycleTime of at least the writing task's cycle, or ServerCycle2 to sample at the end of that task's cycle |  |
| `ads.notif.cyclic_stalled` | plc | cyclic subscriptions stopped delivering while the heartbeat arrives; re-subscribing them |  |  |
| `ads.notif.decode_failed` | bug | notification frame/response not decodable |  |  |
| `ads.notif.delivery_slow` | plc | notifications arrive far slower than their cycle; the PLC is not keeping up | too many notifications or too short cycle times for this PLC; raise the cycle times, subscribe to structs or arrays instead of single members, or use fewer subscriptions |  |
| `ads.notif.dropped_after_restore` | plc | the PLC dropped the subscriptions again soon after they were restored |  |  |
| `ads.notif.duplicate` | config | symbol already subscribed |  | `ErrNotificationDuplicate` |
| `ads.notif.early_buffer_full` | plc | samples that arrived before their subscription was registered were dropped (buffer full) |  |  |
| `ads.notif.handle_ambiguous` | config | a delete names a handle number that two subscriptions were given |  |  |
| `ads.notif.handles_released` | transient | released PLC notification handles |  |  |
| `ads.notif.heartbeat_handle_collision` | plc | the PLC returned a heartbeat handle already used by a subscription; not using it |  |  |
| `ads.notif.heartbeat_observe_only` | transient | subscriptions stopped delivering; not re-subscribing (WithHeartbeatRecovery(Observe)) |  |  |
| `ads.notif.heartbeat_silent` | transient | no notification heartbeat within the allowed window; re-subscribing |  |  |
| `ads.notif.heartbeat_unavailable` | plc | the notification heartbeat could not be created; retrying, and until then a silent subscription loss goes unnoticed |  |  |
| `ads.notif.incontext_by_cycle` | config | an in-context subscription without a task context of its own is checked in the task whose cycle equals its CycleTime |  |  |
| `ads.notif.incontext_fallback` | config | in-context mode unavailable; fell back |  |  |
| `ads.notif.old_dropped` | plc | the first heartbeat stopped while the last one arrives: the PLC dropped its older registrations; re-subscribing them |  |  |
| `ads.notif.orphan_delete_failed` | transient | deleting an orphan handle failed |  |  |
| `ads.notif.orphan_handle` | transient | samples arrive for a notification handle this session does not own | a previous session's subscriptions are still registered on the PLC; deleting them |  |
| `ads.notif.owed_given_up` | transient | gave up deleting handles of an earlier connection; the orphan path deletes them if they stream |  |  |
| `ads.notif.owed_offline` | transient | closed without a connection; handles of an earlier connection were not deleted |  |  |
| `ads.notif.owed_released` | transient | released the notification handles of an earlier connection |  |  |
| `ads.notif.paused_not_running` | plc | subscriptions wait for the PLC runtime to return to RUN |  |  |
| `ads.notif.recovery_flapping` | plc | the PLC drops the subscriptions soon after each re-subscribe; it cannot carry this notification load | subscribe to fewer symbols, to structs or arrays instead of their members, use a longer CycleTime, or poll with ReadMultipleSymbols |  |
| `ads.notif.release_aborted` | transient | releasing notification handles stopped: the transport failed |  |  |
| `ads.notif.release_failed` | transient | notification handle delete failed |  |  |
| `ads.notif.release_partial` | plc | the PLC did not release some notification handles |  |  |
| `ads.notif.resubscribe_dropped` | config | configs dropped after per-config retry cap |  |  |
| `ads.notif.resubscribe_empty` | plc | re-subscribe bound zero items |  |  |
| `ads.notif.resubscribe_failed` | transient | re-subscribe attempt failed |  |  |
| `ads.notif.resubscribe_partial` | transient | subscriptions were restored only partly; the missing ones deliver nothing until a later pass |  |  |
| `ads.notif.risk_fast_first_task` | config | subscriptions with maxDelay 0 on a PLC whose first task runs faster than 1 ms may stop | in tests the PLC delivered for about a second and then deleted such subscriptions itself; a maxDelay of 10 ms or more kept every sample |  |
| `ads.notif.risk_onchange_load` | config | on-change subscriptions are checked every first-task cycle; this many can overload the PLC | with a 1 ms first task a CX8190 carried about 660 and a CX7000 about 200 on-change subscriptions at 100 ms in tests; make a slower task the first task, subscribe fewer symbols, or poll |  |
| `ads.notif.risk_router_fill` | config | subscriptions that sample faster than the first task with a long MaxDelay can fill the PLC's router | in tests 200 such subscriptions at CycleTime 0 with MaxDelay 100 ms filled a CX7000's router until a power cycle; use a CycleTime of at least the first task's, a MaxDelay of 20 ms or less, or fewer subscriptions |  |
| `ads.notif.risk_unbatched` | config | MaxDelay 0 at fast cycles sends one message per sample; smaller PLCs drop such subscriptions | in tests a CX7000 dropped 50 subscriptions at 10 ms with MaxDelay 0 and carried 400 with MaxDelay 20 ms; set a MaxDelay |  |
| `ads.notif.subscription_dormant` | config | a subscription stopped being retried after its attempts were refused; it stays requested |  |  |
| `ads.notif.subscriptions_missing` | transient | registered > active while beat arrives |  |  |
| `ads.notif.symbol_vanished` | transient | cache reload during subscribe |  | `ErrNotificationSymbolVanished`, `ErrNotificationStrandedByReload` |
| `ads.notif.zero_handle` | plc | the PLC answered success with notification handle 0 |  |  |
| `ads.read.changed_during_read` | transient | the online-change counter moved again during a batched read |  |  |
| `ads.read.item_failed` | by return code | the PLC refused a read item |  |  |
| `ads.read.no_result` | plc | the PLC answered fewer items than requested |  | `ErrBatchNoResult` |
| `ads.read.sum_response_invalid` | bug | sum response lengths inconsistent |  |  |
| `ads.runtime.cpu_near_limit` | plc | PLC real-time CPU load is near its configured limit |  |  |
| `ads.runtime.not_running` | plc | PLC runtime not in RUN (CONFIG/STOP); waiting for it | in CONFIG the runtime port does not exist, so those calls cannot succeed | `ErrRuntimeNotRunning` |
| `ads.runtime.restart_unseen` | plc | the PLC runtime restarted between two state polls: the first task's cycle counter went back; symbol handles are resolved again | a restart hands out handle numbers again, so an old handle can read another variable |  |
| `ads.runtime.state_changed` | event | the PLC runtime state changed |  |  |
| `ads.runtime.state_unavailable` | plc | system service gives no runtime state |  |  |
| `ads.runtime.task_load_high` | plc | a PLC task uses most of its cycle |  |  |
| `ads.runtime.task_overrun` | plc | a PLC task overran its cycle | the task did not finish within its cycle; on the PLC's first task this also delays notifications |  |
| `ads.runtime.task_stats_failed` | transient | task statistics could not be read |  |  |
| `ads.runtime.task_stats_unsupported` | plc | no task statistics exposed |  | `(task statistics unsupported)` |
| `ads.session.addressing` | event | the session's ADS source and target addresses |  |  |
| `ads.session.close_done` | event | Close finished |  |  |
| `ads.session.close_failed` | bug | Close returned an error in the stale-detection path |  |  |
| `ads.session.close_release_cut` | transient | Close stopped releasing notification handles before all were released |  |  |
| `ads.session.close_started` | event | Close called; shutting down |  |  |
| `ads.session.close_timeout` | transient | Close went on before the PLC resources were released |  |  |
| `ads.session.closed` | transient | session closed while an operation ran |  | `ErrDisconnected`, `ErrTransportClosed` |
| `ads.session.disconnected` | transient | the session lost its connection; no data is read until it reconnects |  | `ErrDisconnected` |
| `ads.session.flapping` | plc | the connection keeps dropping soon after each reconnect; cooling down before the next |  |  |
| `ads.session.handshake_unbalanced` | bug | handshake counter imbalance |  |  |
| `ads.session.local_handshake` | event | the handshake with the local AMS router finished |  |  |
| `ads.session.local_handshake_failed` | config | the handshake with the local AMS router failed |  |  |
| `ads.session.not_connected` | config | call before Connect |  | `ErrDisconnected` |
| `ads.session.reconnect_exhausted` | transient | reconnect attempts exhausted; the session is closed |  |  |
| `ads.session.reconnect_failed` | transient | a reconnect attempt failed; retrying |  |  |
| `ads.session.reconnect_takeover` | bug | leftover Reconnecting state adopted |  |  |
| `ads.session.reconnected` | event | reconnected to the PLC |  |  |
| `ads.session.restore_slow` | plc | the session is ready before all subscriptions were restored |  |  |
| `ads.symbol.array_invalid` | bug | array dimensions invalid or inconsistent |  |  |
| `ads.symbol.array_uneven` | bug | the array size is not a whole number of elements; member offsets may be wrong |  |  |
| `ads.symbol.base_type_inferred` | config | no datatype table loaded; the base type is inferred from size (LoadSymbols recommended) |  |  |
| `ads.symbol.base_type_unresolved` | config | no datatype table loaded; a user-defined type's value is delivered unconverted (LoadSymbols recommended) | 4- and 8-byte widths are ambiguous (DINT/REAL, LINT/LREAL share them), so they cannot be inferred from size; call LoadSymbols (or LoadDataTypes) to load the datatype table; without it this symbol's value is delivered as an unconverted string |  |
| `ads.symbol.cache_stranded` | transient | answer for a symbol the cache dropped |  | `ErrBatchSymbolVanished` |
| `ads.symbol.changed_unsignalled` | transient | symbols changed on the PLC without an online-change signal; re-subscribed them, and values read before may have been wrong |  |  |
| `ads.symbol.check_failed_reload` | transient | checking the symbols after an online change kept failing; reloading all symbols and re-subscribing |  |  |
| `ads.symbol.datatype_decode_failed` | bug | a datatype or symbol table entry could not be decoded |  |  |
| `ads.symbol.datatypes_loaded` | event | datatypes loaded |  |  |
| `ads.symbol.gone_after_reconnect` | config | a subscribed symbol is missing after reconnect; skipped |  |  |
| `ads.symbol.handle_release_failed` | transient | symbol handle release failed |  |  |
| `ads.symbol.load_failed` | transient | symbols or datatypes could not be loaded from the PLC |  |  |
| `ads.symbol.loaded` | event | symbol list loaded |  |  |
| `ads.symbol.lookup_failed` | by return code | the PLC refused a symbol lookup by name |  |  |
| `ads.symbol.not_found` | config | symbol name unknown to PLC |  | `ErrBatchSymbolUnresolved` |
| `ads.symbol.not_loaded` | config | call needs LoadSymbols first |  |  |
| `ads.symbol.online_change` | event | PLC online change detected; samples are flagged and reads wait until the symbols in use are checked |  |  |
| `ads.symbol.online_change_checked` | event | symbols checked after the online change |  |  |
| `ads.symbol.refreshed` | event | symbols refreshed |  |  |
| `ads.symbol.reload_cap_exhausted` | plc | too many reloads in the window; falling back to Ignore |  |  |
| `ads.symbol.reload_done` | event | symbols reloaded |  |  |
| `ads.symbol.reload_failed` | transient | the online-change check and the full reload both failed; symbols stay as they were |  |  |
| `ads.symbol.reload_started` | event | reloading symbols |  |  |
| `ads.symbol.reload_waiting_run` | event | the symbol reload waits for the PLC to return to RUN |  |  |
| `ads.symbol.removed_by_online_change` | plc | an online change removed a subscribed symbol; it stays requested and returns if the symbol does |  |  |
| `ads.symbol.stale_close` | event | stale symbols detected; the Close strategy closes the session |  |  |
| `ads.symbol.stale_detected` | transient | the PLC reports the cached symbols as stale |  |  |
| `ads.symbol.type_cycle` | bug | type/children depth cap hit |  |  |
| `ads.symbol.version_changed` | event | the PLC's symbol version changed |  |  |
| `ads.symbol.version_read_failed` | transient | symbol version read failed; continuing |  |  |
| `ads.value.invalid_text` | bug | cached value text not parseable for type |  |  |
| `ads.value.json_default` | bug | a cached value could not be converted to JSON; a zero value is used instead |  |  |
| `ads.value.marshal_failed` | bug | JSON marshal of value failed |  |  |
| `ads.value.unparsable` | bug | bytes don't decode against cached type |  | `ErrBatchValueUnparsable` |
| `ads.value.unserializable` | config | value can't be encoded for type |  | `ErrBatchValueUnserializable` |
| `ads.write.item_failed` | by return code | the PLC refused a write item |  |  |
| `ads.write.no_result` | plc | the PLC answered fewer write results than requests |  | `ErrBatchNoResult` |
| `ams.frame.encode_failed` | bug | request could not be encoded |  |  |
| `ams.frame.malformed` | bug | inbound frame fails AMS framing checks |  |  |
| `ams.frame.stream_corrupt` | bug | the byte stream from the PLC cannot be framed; the connection is closed |  |  |
| `ams.queue.notif_overflow` | plc | the inbound notification queue is full; frames dropped (PLC overrun or slow handler) |  |  |
| `ams.queue.recv_overflow` | plc | the inbound reply queue is full; frames dropped (PLC overrun or slow handler) |  |  |
| `ams.request.cancelled` | transient | request cancelled by caller or shutdown |  |  |
| `ams.request.refused` | by return code | the PLC refused the request |  |  |
| `ams.request.timeout` | transient | no reply within requestTimeout |  |  |
| `ams.route.activation_failed` | config | route registered but never served |  |  |
| `ams.route.active` | event | the route is served after registration |  |  |
| `ams.route.exists` | event | the route already exists on the PLC; not registering |  |  |
| `ams.route.not_served` | config | reset before any frame (route/NetID/port/credentials/eviction) | a reset right after TCP connect means one of: no route on the PLC for sourceNetID, targetNetID does not exist on this PLC, rejected route credentials, targetPort addresses no running runtime (851 on TwinCAT 3, 801 on TwinCAT 2), or another client on this host IP took the router's single per-host TCP slot | `ErrRouteNotServed` |
| `ams.route.peer_adopted` | event | adopted an inbound connection from the PLC |  |  |
| `ams.route.peer_listen_failed` | config | the inbound AMS port could not be bound; a device that needs it may time out every request | pass WithAmsPeerListen(port) to use a different port, or WithoutAmsPeerFallback() to opt out |  |
| `ams.route.peer_listen_first` | event | the device answers on its own connection; listening before probing |  |  |
| `ams.route.peer_listening` | event | listening for inbound PLC connections |  |  |
| `ams.route.peer_route` | config | PLC answers only on its own inbound connection | the device treats its route to this host as a peer route. Its route table most likely holds more than one entry for this source NetID; a client that cannot accept the inbound connection sees every request time out |  |
| `ams.route.peer_wait` | event | the PLC answered nothing on our connection; listening for one it may open to us |  |  |
| `ams.route.register_failed` | config | UDP route registration refused or unanswered |  |  |
| `ams.route.registered` | event | the PLC registered the route |  |  |
| `ams.route.registering` | event | registering a route on the PLC |  |  |
| `ams.route.silent` | config | the PLC accepted the connection but answered neither GetSymbolVersion nor ReadState; backing off before trying again | a stale or duplicate route entry for this source NetID, or another client using this IP, can hold a TwinCAT router in this state |  |
| `ams.route.source_ip_mismatch` | config | TCP and UDP source IPs differ (NAT, Docker or VPN?) | set WithHostIP() to the IP the PLC can reach |  |
| `ams.router.answering_again` | event | the PLC's AMS router is answering again |  |  |
| `ams.router.mailbox_full` | plc | the PLC's AMS router mailbox is full and refused a request; the PLC is not keeping up | usually too many notifications or too short cycle times for this CPU; on small PLCs the router may stay full until the runtime restarts |  |
| `ams.router.memory_falling` | plc | the PLC router's free memory is falling fast while subscriptions run | a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll |  |
| `ams.router.memory_low` | plc | subscribing would leave the PLC router below its reserve; not subscribing all | on TwinCAT 2 a full router stopped the whole runtime in tests and only a power cycle recovered it; subscribe fewer symbols, or structs and arrays instead of their members, or poll |  |
| `ams.router.memory_nearly_full` | plc | the PLC router is nearly full while subscriptions run | a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll |  |
| `ams.router.memory_quarter` | plc | the PLC router has less than a quarter of its memory free | a notification load the PLC cannot send piles up in its router; on TwinCAT 2 a full router stopped the whole runtime in tests. Subscribe fewer symbols, set a MaxDelay, avoid CycleTime 0, or poll |  |
| `ams.router.memory_unreadable` | plc | the PLC router's memory could not be read; subscriptions are not checked against it |  |  |
| `ams.router.unresponsive` | transient | the PLC answered neither router read; it is overloaded or unreachable | an overloaded PLC stops answering requests shortly before it drops every subscription; subscribe again once it answers | `ErrRouterUnresponsive` |
| `ams.router.waiting` | event | the PLC's AMS router is not answering; waiting for it rather than assuming the route is missing |  |  |
| `ams.source.container_netid` | event | running in a container; the derived NetID is used for route registration |  |  |
| `ams.source.netid_derived` | event | derived the source AMS NetID from the local IP |  |  |
| `ams.target.discovered` | event | discovered the target's AMS address |  |  |
| `ams.target.discovery_failed` | config | target address could not be discovered |  |  |
| `ams.target.netid_mismatch` | config | the configured target NetID differs from the one the device reports | usually a wrong or stale target NetID; legitimate when this host is a router and the target sits behind it |  |
| `ams.target.port_not_found` | config | AMS port not served. In CONFIG this is plc: see ads.runtime.not_running |  |  |
| `ams.target.unreachable` | config | router does not know the target NetID |  |  |
| `ams.target.unverified` | event | the target NetID was not verified: the device did not answer the identify service; continuing |  |  |
| `ams.tcp.closed` | transient | request on a closed transport |  | `ErrTransportClosed` |
| `ams.tcp.connected` | event | the TCP connection to the PLC is open; the ADS route is not yet verified |  |  |
| `ams.tcp.dial_failed` | transient | TCP connect to the PLC failed |  |  |
| `ams.tcp.dropped_established` | transient | the PLC closed a connection that had carried frames | the connection had carried AMS frames, so the route was served: suspect another client on this host IP taking the router's single per-host TCP slot, a runtime restart or CONFIG toggle, or the network path (VPN or subnet router) | `ErrEstablishedDropped` |
| `ams.tcp.link_silent` | transient | no frame arrived on either socket for N windows; reconnecting | re-subscribing cannot fix a link that is gone, and retrying on it keeps TCP from noticing |  |
| `ams.tcp.read_failed` | transient | socket read failed for another reason |  |  |
| `ams.tcp.write_failed` | transient | socket write/deadline failed |  |  |
