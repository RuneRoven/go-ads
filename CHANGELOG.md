# Changelog

All notable changes to this project will be documented in this file.

This project uses [Conventional Commits](https://www.conventionalcommits.org/) and
[go-semantic-release](https://github.com/go-semantic-release/semantic-release) for
automated versioning and changelog generation.

## v2.4.0: on-demand datatypes, batched access, and notifications that survive overload

A **minor** release. New API: `WithTaskMonitor`, `WithOnEvent` with its `EventKind` values,
`ADSState.String` and the states `ADSStateStopping`, `ADSStateIncompatible`, `ADSStateException`,
`ReasonOnlineChange`, `StaleInfo.Code`, `Session.Health`, `Session.RouterStatus`, and the
error codes (`Code*`, `ERRORS.md`).
Everything else is behaviour. Each item was tested on four lab PLCs: two TwinCAT 3 (CX8190,
CX7000) and two TwinCAT 2.

### Behaviour that changes for existing callers

- **Breaking for raw `Client` callers:** `SumRead`, `SumWrite`, `SumAddDeviceNotification`,
  `SumDeleteDeviceNotification` and `DownloadInChunks` send the one request they name and return
  the PLC's answer or refusal as it is. They used to fall back to single requests, try other
  SumRead commands, remember refusals per connection, and turn in-context notification modes into
  standard ones. A PLC without sum commands now returns `0x701` (service not supported) from them;
  a caller that wants the fallback uses a `Session`, which keeps all of it. `SumAddDeviceNotification`
  sends in-context modes as given: TwinCAT 2 accepts them and never delivers a sample.
  The raw `AddDeviceNotification` and `DeleteDeviceNotification` no longer log a refusal at Warn,
  since they return it; Session paths log their own.
- The library logs nothing unless given a logger. A `Session` without `WithLogger`, a `Client`
  without `WithClientLogger`, and the standalone functions used to write to `slog.Default()`.
  For the old output, pass `WithLogger(slog.Default())`, or call
  `SetDefaultLogger(slog.Default())` once; `SetDefaultLogger` now also applies to sessions
  and clients created without a logger.
- `WriteToSymbol` and `WriteMultipleSymbols` send a write once. They used to repeat it once
  after a reconnect, and a write whose answer was lost on the dropped connection could then
  reach the PLC twice. A failed write now returns its error; repeating it is the caller's
  decision. Reads still retry once across a reconnect.
- The check after an online change no longer reloads on a dropped connection. A drop during
  the check used to start a full reload on the dead link, report `EventSymbolsReloaded` with
  no error and `EventOnlineChangeApplied` although nothing was checked; now the check ends
  and the reconnect reloads. A check that fails on a live connection is retried after 1, 2
  and 4 s before everything is reloaded; it used to reload at once. Reads and writes wait
  for the check meanwhile, bounded by their context. An auto-reload (`SymbolVersionAutoReload`)
  interrupted by a drop also ends there: it used to retry on the new connection next to the
  reconnect's own reload and fire `onReconnect` a second time. A reload whose PLC leaves RUN
  while it retries now waits for RUN instead of holding reads through its retries.
- `ReadFromSymbol` always reads from the PLC. It used to return the value decoded in the
  last 50 ms from cache, so a caller polling faster got the old value again with nothing to
  say it was old. `ReadMultipleSymbols` never cached.
- `ServerCycle2` and `ServerOnChange2` on a global variable now run in the task whose cycle
  equals the CycleTime. Before, they fell back to the standard modes, which run in the first
  task. With no task at that cycle, or a CycleTime of 0, they still fall back, with a warning
  that lists the task cycles that would work. On a CX8190 with a 1 ms first task, 1000
  on-change subscriptions in its 10 ms task delivered 100,000 samples/s, where the standard
  mode dropped them all within seconds.
- A subscribe stops before it would leave the PLC router below its reserve (subscriptions
  skipped with `CodeRouterMemoryLow`). It also stops when the PLC answers neither of two
  router reads (`ErrRouterUnresponsive`). On TwinCAT 2 a full router stopped the whole
  runtime, and only a power cycle recovered it.
- Large subscribes go out in chunks of up to 100, largest symbols first, each chunk committed
  before the next. A chunk the PLC stops answering partway is sent again at half size in the
  same call, so a slow TwinCAT 2 does not leave the caller with skipped entries.
- Calls after `Close` fail with an error that matches both `ErrDisconnected` and
  `ErrTransportClosed`.
- Cancelling the context passed to `Reconnect` ends that call only. It used to close the
  session. Without auto-reconnect the session now stops retrying and stays Disconnected,
  so `Reconnect` can be called again; with auto-reconnect it keeps trying. `Close` ends a
  session, and running out of `WithMaxReconnectAttempts` still closes it.
- `WithOnDisconnect`, `WithOnReconnect` and the symbol-version callback run one at a time on
  the session's callbacks goroutine, in the order things happened, together with
  `WithOnEvent`. Each used to run on its own goroutine, so a reconnect callback could run
  before the disconnect callback of the same drop. A callback that blocks now delays the
  later ones, never the connection; one running over 5 s logs a Warn. While one blocks,
  queued calls keep the latest connection state and one version call per reason.
- A dropped connection, a failed socket write and a request timeout log at Warn, not Error:
  the reconnect handles them. During a route handshake they stay at Debug. A full inbound
  queue warns once a minute instead of once per dropped frame.
- Errors from the AMS layer (dial, closed transport, timeout, cancel, router rejection,
  route registration, identify) are `*ads.Error` values with a code. Their text changes;
  `errors.Is` against the context errors, `ErrTransportClosed` and the `ReturnCode`
  constants still matches, and `errors.As` still reaches `AMSError`.
- Session errors carry codes too: a closed session (`ads.session.closed`), a call before
  `Connect` (`ads.session.not_connected`), a reconnect that gave up
  (`ads.session.reconnect_exhausted`), an unknown symbol (`ads.symbol.not_found`), a value
  that cannot be encoded or decoded, an invalid argument, and a PLC that refused a read or
  write. `AddSymbolNotification` now returns errors that match
  `ErrNotificationDuplicate`, `ErrNotificationChannelMismatch` and
  `ErrNotificationSymbolVanished`, as the batch call did; before, only their text said so.
- Every Info, Warn and Error log record carries `code` and `category` (see `ERRORS.md`), and
  `ads_code` when the PLC or router answered with a return code. The message is the code's
  catalog text, so most log and error texts changed: match the `code` attribute, or
  `errors.Is` with a `Code`, never the text. Debug messages are fixed strings; wire-level
  trace lines are gone. Some levels change:
  - A failed reconnect attempt logs Warn, then Error once a minute while the outage lasts,
    and Error when the session gives up. It used to log Error on every attempt. A log-based
    health check that treated any Error as down now sees a short outage as Warn only.
  - "session disconnected" and the flapping cooldown log Warn instead of Error.
  - Released handles after a cleanup and sum-command fallbacks log Info instead of Warn.
  - A datatype cycle and a broken array size log Error instead of Warn.
  - Dropped samples for a full update channel or early buffer, and stale-cache detections,
    warn at most once per 30 s with a count, instead of once per sample.
  - Messages no longer carry counts; "restored only N/M" became `restored` and `wanted`
    attributes.
- Log records that carried the PLC's return code under the attribute `code` now carry it
  under `ads_code`. The attribute `code` holds the library's own error code (see
  `ERRORS.md`).
- A subscription stays requested until `DeleteDeviceNotification` or `Close`, also when the
  first add fails. The library retries it; before, a subscription the PLC refused at the first
  add was forgotten. `AddSymbolNotifications` returns an error only when it accepted nothing
  (closed, disconnected, other channel); a refusal or a transport failure shows per item, and
  the item stays requested.
- The update channel is bound by the first accepted add, also when the PLC refuses it, and is
  freed when no subscription is left.
- The handle `AddSymbolNotification` returned deletes its subscription after any number of
  recoveries; the PLC's current number for it changes, the caller's does not.
- A caller whose context ends while its add is in flight gets `ctx.Err()`; the subscription
  stays requested.
- `AddSymbolNotification` takes the batch path. On a PLC without sum commands, `ServerCycle2`
  and `ServerOnChange2` fall back to the standard modes, as batches always did.
- With the runtime out of RUN, an add is accepted and returns `ErrRuntimeNotRunning` (naming
  the ADS state) for the item; it is added when RUN returns. `DeleteDeviceNotification` of a
  number that is not one of the session's while disconnected returns `ErrDisconnected`.

- An item of a batched notification add that the PLC refuses with 0x704 is asked once more as a
  single add in the standard mode, and one Warn (`ads.notif.add_single_retry`) says how many the
  PLC took that way. Seen in the field: a PLC answered 0x704 per item to every batched add. A
  refusal that stands counts against the symbol like any other: after three attempts the
  subscription goes dormant instead of being retried every minute.

- After a reconnect, a symbol lookup the PLC does not answer no longer reports the symbol as
  missing (`ads.symbol.gone_after_reconnect`, a config Warn), and no longer waits out a timeout
  for every remaining symbol: the rest resolve on demand. Only a PLC answer of "not found"
  counts as gone.

- The runtime-state poll also reads the first task's cycle counter while the PLC is in RUN (one
  small read per poll). A counter that went back means the runtime restarted between two polls;
  the session then resolves every symbol handle again (`ads.runtime.restart_unseen`), since a
  restart hands out the old handle numbers to other variables.

### Deprecated

- The v2.3 `Err*` error values (`ErrDisconnected`, `ErrRuntimeNotRunning`,
  `ErrTransportClosed` and the rest): each names the codes that replace it. `errors.Is` with
  them keeps working until v3. They are now constants, so code that assigns to one or takes
  its address no longer compiles; `errors.Is` and `==` are unaffected.
- `Client.AcceptPeerConn`, `NotificationStream`, `StampHeader` and `NotificationSample`. A
  Session adopts peer connections and decodes notifications itself. They go unexported in v3.
- `WithStrictReconnect` is deprecated and goes in the next major version. Its `maxAttempts`
  never closed the session as documented: since v2.1.0 each reconnect with a missing symbol
  fails and is retried with backoff, and `maxAttempts` only changes the error text. The
  behaviour is unchanged; the doc now says so. Bound retries with `WithMaxReconnectAttempts`.

### Symbols and datatypes

- Datatypes are fetched on demand, so whole structs decode without `LoadSymbols`.
- Symbols and handles resolve in batches (SumReadWrite 0xF082), 100-140x faster on large lists.
  A refusal falls back for that request only.
- Multi-dimensional arrays decode, named the way the PLC names them.
- Struct and array writes are refused when they leave members out or name a member that
  does not exist. Writes use the base type the PLC reported.

### Notifications

- A heartbeat subscription detects subscriptions that die silently. Recovery always restores
  every wanted subscription, in the chunks of a first subscribe; it never holds part of the
  set back. If the PLC drops the set again, each collapse is logged at Error and the retries
  back off.
- Cyclic subscriptions that stop while the heartbeat continues are restored individually.
  When the heartbeat stops as well, the whole client is gone and the loss is handled as a
  silence: the heartbeat is registered again too. Before, it could be left dead and then
  tear down subscriptions that were delivering.
- The heartbeat is registered once per pass, after the caller's adds and before their
  callers get an answer, and is released with
  the subscriptions on a silence or when the runtime leaves RUN. A PLC that drops the
  client now raises one `EventClientDropped` whose `Count` includes the heartbeat, instead
  of a second event for it. No link verdict is made while a subscribe request is in
  flight; that request's own timeout covers a dead link.
- At subscribe, the library warns about settings that overloaded PLCs in tests: a cycle faster
  than the first task, MaxDelay 0 at fast cycles, a long MaxDelay with fast sampling, and many
  on-change subscriptions on a fast first task. While subscriptions run, it warns when the
  router fills or delivery falls far behind.
- Samples are delivered in order per handle. A re-subscribe keeps its first samples.
- `Close` releases a subscribe that was still waiting for the PLC's answer. Before, its
  registration could stay on the PLC and stream to the next session from the same NetID.
- A subscribe chunk the PLC refuses item by item logs one line for the chunk, with the
  count, the count per code (`by_code`) and the first symbol and its code; each symbol is
  logged at Debug. Before, every refused symbol logged its own Error.
- A re-subscribe that fails because the link is down, the connection drops, or the router
  does not answer no longer counts toward the three attempts per subscription. Before, a
  60 s outage followed by a flapping reconnect dropped all 550 subscriptions for good.
- When the PLC answers the delete of a dead subscription with `0x715` (client not
  registered), recovery logs that the PLC dropped this client. A TwinCAT CE 2.10 PLC does that
  after a short link stall. The release log counts deleted, already gone (`0x714`) and client
  unknown (`0x715`) separately.
- While the runtime is out of RUN, recovery waits and logs one Info; nothing is attempted and
  nothing counts as a failure. Once the runtime is in RUN again (not in the STOP it passes on
  the way) every subscription is added again. Before, each
  deferral counted, the session backed off, and after RUN the subscriptions took up to
  2 minutes to come back.
- Restores, recoveries and online changes run as one pass on one goroutine, so they no longer
  race each other or a caller's add. A pass that ends with subscriptions missing logs Error
  once. Callbacks get `EventSubscriptionsLost` and `EventSubscriptionsRestored`.
- A delete by the handle a caller got, while the subscription runs under a newer one after a
  re-subscribe, reports a failure when the delete reached no PLC; it used to report success.
  Two such deletes in one batch, one by each number, are both answered. A late add answer
  that carries a handle and an error no longer leaves that registration on the PLC.
- Owed deletes from a reconnect that finish during a retry backoff no longer start the
  retry at once.
- When the PLC drops only its oldest registrations, the session re-adds only the
  subscriptions that stopped. It used to re-add every subscription once the first heartbeat
  went quiet; the ones still delivering then streamed under handles it had let go, were
  deleted as orphans, and each round added load to a PLC that was already overloaded
  (seen on a CX7000 after a link cut). A cyclic subscription is judged by its own samples;
  an on-change one, which can be silent, is still re-added.

### Online changes

- The online-change counter is watched (TwinCAT 3, and TwinCAT 2 with TcSystem.lib) and
  carried in every batched read. A change re-checks the symbols in use and re-subscribes only
  the ones that changed. `ReasonOnlineChange` reports it.
- A subscribed symbol that an online change removes stays requested and is added again by the
  change that brings it back. An online change starts the re-add at once, also while recovery
  is backing off. Each check run reports `EventOnlineChangeApplied` with the changed and
  removed counts; each full reload reports `EventSymbolsReloaded`, with `Err` when it failed.
- Symbol handles replaced by a reload or an online change are released only after a
  subscribe in flight has finished, since it may still subscribe with one of them.

### Handles

- Handles go back to the PLC in sum writes: closing a session that had polled 5000 symbols
  took 30-50 s and now takes under a second. A TwinCAT 2.10 system refuses handle releases in
  a sum command (Beckhoff requires TwinCAT 2.11 build 1550). There they are released one by
  one.
- A freshly started PLC hands out handles from a small pool and refuses a large batch past it
  while the pool grows: about 2000 handles on TwinCAT 3, 8343 on TwinCAT 2. The refused names
  are asked for again in one batch.
- Replaced handles are given back, never one a subscription still uses.

### Diagnostics

- Errors are `*ads.Error` values with a stable code and a category (transient, config, plc,
  bug) that says who acts. Match them with `errors.Is(err, ads.CodeSymbolNotFound)`;
  `ERRORS.md` lists every code with its meaning and a hint. Info records use the category
  event. One code names one situation; facts such as the symbol or command are attributes.
- Log records carry the caller's context where one exists, so a context-aware `slog.Handler`
  (trace IDs) sees the call that caused them.
- A rejected or clamped session option logs once `NewSession` has applied them all, so the
  Warn reaches the `WithLogger` logger whatever the option order, with `NewSession`'s context.
- `ADSState` prints Beckhoff's name (`Run`, `Config`, `Exception`) wherever it is formatted,
  so the `ads.runtime.state_changed` record reads `from=Run to=Exception`; its new attribute
  `toCode` keeps the number for log parsers.
- `Health()` reports the link, the runtime state, whether subscriptions deliver, and the router's
  last memory reading (Ok, Low below a quarter free, Critical below the subscribe reserve). It never
  blocks on the PLC. `RouterStatus(ctx)` reads the router's size and free memory on demand.
- `WithOnEvent` registers a callback for session events (`EventKind`): reconnects,
  lost and restored subscriptions, runtime state, reloads. `StaleInfo` gains a `Code` next to
  its `Reason`.
- `WithTaskMonitor` reads the PLC's real-time CPU load, task load and overruns, and warns
  near the limits. It works on TwinCAT 2 and 3.
- Documentation: the README is an overview; the usage guide is the package documentation
  on pkg.go.dev; `docs/PERFORMANCE.md` compares polling with notifications on four PLCs;
  session behaviour and development moved to `docs/IMPLEMENTATION.md`.
- The library no longer leaves errors in the PLC's event log on every connection. It used to
  look up a task-table entry past the end, and on TwinCAT 2 the TwinCAT 3 name of the
  online-change counter.

## v2.3.6: no panic before Connect, and gentler recovery

A **patch** release. No API changes.

- A call before `Connect` returns `ErrDisconnected` instead of panicking.
- Writing JSON accepts the array keys the reader emits.
- A slow subscribe is judged by its progress, not by its age.
- Recovery backs off on a PLC that keeps dropping its notifications.
- Symbol handles are no longer released once the PLC stops answering.

## v2.3.5: notification order, in-context modes and multi-dimensional arrays

A **patch** release. No API changes.

- Samples are delivered in order per handle; a replayed first sample no longer overtakes a
  newer live one, and a re-subscribe's first samples are kept instead of dropped as stale.
- The in-context notification modes send the task context.
- Multi-dimensional arrays decode, named the way the PLC names them; arrays are capped by
  their total element count, with a warning on an uneven element size; an array's lower bound
  is read as signed.
- Every decoded value is stored, not only those outside `MinUpdateInterval`.
- A caller-supplied target NetID is kept in local mode.

## v2.3.4: symbol names cut at the first NUL

A **patch** release. Symbol names are cut at the first NUL byte, which TwinCAT 2.11 leaves in
some struct-member names.

## v2.3.3: subscriptions that die while the heartbeat keeps beating

A **patch** release. No API changes.

- Subscriptions that die or vanish while the heartbeat keeps beating are recovered.
- A transport that stops answering is treated as dead instead of re-subscribed into; the
  session escalates only when the PLC stops answering.
- A route probe is retried instead of registering a route the PLC already holds.
- A dead subscription set and every failed reconnect attempt are logged at Error.
- Orphan-handle logs are rate-limited; the subscribe and re-subscribe messages match and keep
  the symbol counts.
- An aggregate without a datatype table is named by itself, not by its element type.

## v2.3.2: correct base types for struct members, and an outage that logs as one

A **patch** release. No API changes; two behaviours differ.

### A struct member's base type is now the member's own

`SymbolView.BaseTypeName()` answered for a program or GVL variable and guessed for anything
inside a struct or array. `addOffsetDepth` built each child without `BaseType`, so the ADST_
code the PLC puts on the member's datatype entry — already decoded off the wire — was never
copied, and the authoritative first step of resolution never ran for a member. The two
fallbacks below it then answered, differently per firmware. Measured on the lab PLCs with the
datatype table loaded:

| symbol | device | reported | declared |
|---|---|---|---|
| `.stMotor1.bError` | TC3 | `BYTE` | `BOOL` |
| `.stMotor1.bError` | TC2 | `SINT` | `BOOL` |
| `.stMotor1.fSpeed` | both | *(empty)* | `LREAL` |
| `.sMachineName` | both | *(empty)* | `STRING(80)` |

Size inference maps one byte to `SINT` unconditionally, so on a device whose table does not
answer, a `BYTE` member holding 200 was described as a type that cannot hold it, and a consumer
shipped `number` as the tag type for a value of `true`.

`BaseTypeName()` also answers with the declared type name whenever `parse()` knows it, ahead of
the ADST_ code, because `parse()` switches on that name first: TwinCAT 2 sends neither a code
nor a table entry for `DT`, and TwinCAT 3 stamps `DT` with the code for its storage type,
`UDINT`, while both parse it as a timestamp.

Both changes also silence the unresolved-base-type warning in the case where it was worst: with
the datatype table loaded, hinting that the caller should load the datatype table. Composite
members still report `ADST_BIGTYPE` and resolve through the table exactly as before, so enums
and nested structs are unaffected and no parse path changes.

Verified on 192.168.3.70 (TC2 2.10), .118 (TC3.1.4024/CE) and .224 (TC3.1.4026/RTOS): every
leaf of the deep test struct resolves its declared type, with the table loaded and again
resolving each member on demand.

### A session that is not serving data logs at Error

Every step of the reconnect path was Warn, and only exhaustion was Error — which never happens
when `WithMaxReconnectAttempts` is unset, as it is by default. A device down for an hour, or
flapping every 30s for days, produced no error from this library at any point, while nothing
was read and every notification sample in the gap was lost.

Now at Error: the transition into reconnecting, each failed attempt, the flap cooldown, the
"accepted the connection but answered nothing" backoff, a route activation that gives up, and
`resubscribe: dropping configs after max retries` — those subscriptions are gone for good,
which is data loss on a live session. Recovery stays Info.

There is no rate limiting, deliberately: the attempt rate is already governed by the backoff,
capped by `BackoffConfig.MaxInterval` (30s by default), so the log follows the ramp. Lines that
describe a session that is up and serving stay at Warn — handle-release bookkeeping during a
reconnect, one symbol going missing, the peer-route notices, and `Close` proceeding without
waiting.

If you alert on log level, expect a session that loses its PLC to raise errors now where it
previously raised warnings. That is the point of the change, and it is what makes an outage
visible to a supervisor that reads levels rather than messages.

## v2.3.1: reconnect-storm hardening and log hygiene

A **patch** release: no API is removed or changed in shape, and every new option is additive.
Two runtime behaviours differ, so they are listed first.

### Upgrade notes

1. **The runtime-state poll no longer runs at the heartbeat interval.** It has its
   own fixed 5s default and its own options. Previously
   `WithNotificationHeartbeat(30*time.Second, ...)` silently made the state poll 30s
   too, so the gate that reports "the runtime is in CONFIG" went stale for half a
   minute because an unrelated knob moved. If you were relying on the coupling to
   make that poll fast, say so directly:

   ```go
   ads.WithRuntimeStateWatch(500 * time.Millisecond) // or WithoutRuntimeStateWatch()
   ```
2. **A transport drop is now reported as one of two different events.** A connection
   that had been carrying AMS frames reports "PLC dropped an established
   connection"; one that never carried a frame keeps the route-suspect diagnosis.
   Both messages still contain `transport down`. `Connect` additionally wraps
   `ErrEstablishedDropped` or `ErrRouteNotServed` in the error it returns, so code
   matching on the old single message can branch on those instead — note the
   sentinels are on `Connect`'s error only; a drop on a running session is handled
   by the reconnect machinery and surfaces no error to the caller.

### Log volume and logger routing (reported by benthos-umh)

The plugin had to filter this library's output to keep a healthy session readable, and for two
of the three causes it could not filter at all. Fixed at source, so the downstream filter
becomes a no-op:

- **Per-item bookkeeping is Debug, not Info.** Five sites that emit one record per symbol or per
  handle — `symbol resolved on-demand`, `notification created`, `batch notification created`,
  `handle deleted` (the read-handle path; 6fc9b14 fixed only the notification-delete path) and
  `notification deleted`. Measured downstream: 40 of 57 Info lines in a whole healthy session.
  Per-connection events (dial, teardown, reconnect, route registration, drop) stay at Info, and
  the aggregate lines that carry counts stay at Info too.
- **Symbol and datatype records now reach `WithLogger`.** They went to
  `getDefaultLogger()` — stderr, Go's default text format, no `@service`/`path` from the host,
  and unmutable by a consumer, since `slog.SetDefault` is not available to a process hosting
  several ADS sessions. 18 sites: the base-type inference warnings in `symbol_codec.go`, and
  `symbols.go`'s `parseTree` per-value warnings, depth caps, sanity caps, binary-read errors and
  marshal warnings. Symbols now carry the session's logger (stamped as the cache takes
  ownership), and the discovery-path free functions take one as a parameter.
- **An unresolvable base type is no longer silent.** `SymbolView.BaseTypeName()` returned `""`
  for a 4- or 8-byte user-defined type (a DINT-backed enum, typically) when no datatype table
  was loaded — no log, and nothing in the return to separate it from a symbol that genuinely
  has no base type, so downstream it shipped as an unconverted string and was never repaired.
  It now warns once per symbol, naming the symbol, its width, why the width is ambiguous
  (DINT/REAL and LINT/LREAL share 4 and 8) and the remedy (`LoadSymbols` / `LoadDataTypes`).
  It still returns `""`, and it deliberately does **not** fetch the datatype table: a caller
  running with symbol loading off has declined that upload, and a getter with no context has no
  business doing I/O. The parse path already failed loudly (`unknown format cannot parse`); this
  closes the metadata path.
- **The base-type inference warning is once per symbol, not once per poll.** It reports a static
  property — the symbol's width plus the absence of a datatype table — so repeating it every
  read added nothing. Measured on TC2 with `loadSymbols: false`: 44 of 61 lines in a 25 s run
  came from this one condition. The first occurrence still tells the operator to call
  `LoadSymbols`.

### Reconnect-storm hardening (field investigation 2026-08-27/28)

Two days against `10.13.37.52` / `.107` / `192.168.3.118` over a tailscale subnet
router. The drops themselves were **not** this library: `jisotalo/ads-client` (pure
JS, no shared code) was reset at 5.099s under identical conditions, and a packet
capture showed the PLC originating the FIN. What the investigation did expose was
how badly this library reacted to one.

- **`awaitRouteActive` no longer redials on every poll.** It redialled on each 250ms
  iteration for the whole activation budget — about 40 TCP connections per 10s
  window, measured in the field as 76 ephemeral ports in 11s. Because a Beckhoff AMS
  router serves one TCP per host and closes the older
  ([Beckhoff/ADS#49](https://github.com/Beckhoff/ADS/issues/49)), every redial
  evicted its own predecessor: the storm was ~40 self-inflicted evictions, and on
  Windows CE each socket then held a TIME_WAIT slot on a device with a small socket
  table. That is the most likely source of the recurring "route registered but the
  PLC did not serve it" state, and of one device's unrecoverable deadloop. Now at
  most 3 redials with 250ms/500ms/1s backoff, and the wait happens **before** the
  redial so the device gets time to release the slot. A window that runs out of
  redials on a dead transport now reports an honest failure instead of spinning.
- **The publish window in `publishWiredClient` is closed.** The new Client's workers
  were started before `sess.client` pointed at it, so a drop in that window made the
  teardown release the *previous* Client — waiting the wrong WaitGroup and leaving
  two transmit workers competing for one send channel.
- **One teardown+dial pair can no longer interleave with another** (`dialMu`), which
  is the overlap that gets a session evicted.
- **The local port is at INFO** on every dial, teardown and drop. Every drop
  investigated needed it to line the event up against a packet capture, and at Debug
  it was rotated away every ~9 seconds by the consumer's own log settings.
- **A connection that resets on a timer now escalates its backoff.** Flap detection had a dead
  zone: a drop after 5-60s neither incremented the flap counter nor reset it, so a device
  resetting us every ~35s kept the cheapest 1s cooldown for ever. Measured on hardware
  2026-08-28: 21 consecutive resets at a metronomic ~35s, ~5 accepted-then-reset sockets each
  time. Now anything under the reset window counts as a flap (under 5s counts double), so the
  cooldown climbs through the configured tiers. `BackoffConfig.MaxInterval` caps it — the 30s
  default favours the device's socket table over stream continuity, and a consumer that prefers
  the samples can lower it via `WithBackoff`.
- **The reconnect loop recognises "accepted, then reset without serving".** Those drops now feed
  the existing unserved counter, so three of them trip the 30s quiet period instead of redialing
  at 1s. `isUnservedError` is unchanged — it stays narrow on purpose — the drop verdict is used
  alongside it.
- **`Close` no longer waits an unbounded time** for an in-flight reconnect.
- **New knobs, all additive:** `WithNotificationSilenceTimeout` (state the tolerated
  silence as a duration instead of a tick count), `WithHeartbeatRecovery`
  (`Immediate` — the unchanged default — `Confirm`, which needs two consecutive
  silent windows before churning every handle, or `Observe`, which reports and lets
  the consumer rebuild), `WithRuntimeStateWatch` / `WithoutRuntimeStateWatch`.


This branch started as target-NetID discovery and became a hardening pass. Two
review rounds plus a spec-and-verify round found fifteen candidate defects; five
were refuted or materially corrected by measurement rather than implemented, and
two of the worst were found while checking something else. Every fix here has a
test that was watched failing first, and every test was mutation-verified.


## v2.3.0: target NetID discovery, and a pre-release correctness pass

### Upgrade notes — read before bumping

This is a **minor** release: it connects, reads, writes and subscribes the way it
always did, and nothing here is a compile break. But five behaviours changed in ways
a caller can notice at runtime, and none of them will fail to build, so they are
listed first rather than buried.

1. **A partial batch is now an error.** `ReadMultipleSymbols` and
   `WriteMultipleSymbols` return a `*BatchError` when any item fails, with the map
   still holding everything that succeeded. **Callers that do
   `if err != nil { return err }` will treat a partial batch as fatal** where they
   previously carried on with a short map — which, before this release, is also how a
   caller silently lost data after a runtime restart. Branch on the error to keep the
   old shape:

   ```go
   values, err := sess.ReadMultipleSymbols(ctx, names)
   var batchErr *ads.BatchError
   if errors.As(err, &batchErr) {
       // values holds every symbol that succeeded; batchErr.Items says what did not
       // and whether the library skipped it or the PLC refused it.
   } else if err != nil {
       // transport failure: no item's outcome is known
   }
   ```

2. **"Duplicate subscription" now means "has a live handle"**, not "is on file". A
   symbol sitting in the resubscribe retry queue can be subscribed again; previously
   it was refused with no way for the caller to clear it.
3. **A transport abort mid-batch reports `ReturnCodeDeviceError`** in the per-item
   code, not `0x06`. Router-level failures are now `AMSError` and no longer satisfy
   `errors.As(err, &ReturnCode{})` — if you type-switch on `ReturnCode` to detect
   transport problems, match `AMSError` instead.
4. **`Connect` no longer self-heals from a reset during its probe phase.** It returns
   an error, fires `onDisconnect`, and the session is retryable — and the retry now
   actually works, which it did not before.
5. **`WithForceRouteRegistration` now registers on every reconnect**, as its
   documentation always claimed. Sessions that do not set it are unaffected.
No dependency or toolchain changes: this module still has zero dependencies.

### Breaking / consumer-visible

- **Batch reads and writes now report per-item failures.** `ReadMultipleSymbols`
  dropped any item it could not produce a value for and returned the short map
  with a nil error; after a TwinCAT 3 runtime restart every cached handle is
  refused, so the caller got an **empty map and no error**. `WriteMultipleSymbols`
  had the same hole from the other side, because `ReturnCodeNoErrors` is zero and a
  never-sent item read as success.
  Signatures are unchanged. The detail rides in a new `*BatchError` that
  `errors.As` unwraps, returned only when at least one item failed, and the map
  still holds everything that succeeded. Per item, in the same three-state shape
  `SumNotificationResult` already used: `Skipped != nil` means the library is why
  there is no value; `Skipped == nil` with a non-zero `Error` is a PLC verdict on
  that entry, where a genuinely absent symbol lands.
  Deliberately not all-or-nothing: reading 40 symbols of which one is misspelled
  still yields 39 values plus an error naming the one that failed, and batch size
  does not change the shape. **Callers that do `if err != nil { return err }` will
  treat a partial batch as fatal until they branch on `*BatchError`.**
- **New `AMSError`, and AMS router codes are no longer ADS device verdicts.** The
  AMS header's ErrorCode was wrapped as a bare `ReturnCode`, so a transport
  failure was indistinguishable from a per-item answer about a symbol. With a PLC
  dropping into CONFIG at item 3 of a 40-symbol subscribe, 37 items came back
  shaped as PLC verdicts and the call returned `nil` — `ErrNotificationTransportFailure`,
  documented as the retry signal, was never set. `AMSError` has `Is` and
  deliberately no `Unwrap`, which is what stops `errors.As(&ReturnCode{})`
  matching while `errors.Is` keeps working.
- **Per-item code for a transport abort** in `sumReadFallback`/`sumWriteFallback`
  is now `ReturnCodeDeviceError` rather than `0x06`.
- **"Duplicate subscription" now means "has a live handle"**, not "is on file". A
  symbol sitting in the resubscribe retry queue is re-subscribable; a symbol with
  a live handle is still refused.
- **`WithForceRouteRegistration` now forces on reconnect too**, which is what its
  godoc always claimed. Cost: one route registration per reconnect for sessions
  that opt in. Sessions that do not set it are unaffected.
- **`Connect` no longer self-heals from a reset during its probe phase.** It
  returns an error, fires `onDisconnect`, and is retryable — and the retry now
  actually works, which it previously did not.
- **`SymbolVersionClose` now closes the session on a failed single subscribe**, and
  **`SymbolVersionIgnore` now fires `OnSymbolVersionChanged`** where it was
  previously silent.
- **`consecutiveFailures` resets per connection**, so a PLC flapping faster than
  the heartbeat recovery window regains the un-backed-off retry rate on each
  reconnect, bounded by `reconnectSleep`.

### Silent-failure fixes

- **A drop during the reconnect tail was erased on the way out.** `Reconnect`
  stored `disconnected = false` just before announcing Connected — a no-op on the
  happy path, since `dialAndStart` had already cleared it, so its only effect was
  to forget a drop that landed in between. `tx.disconnected` is the sole record of
  such a drop (the FSM has no `Reconnecting → Disconnected` edge), so the session
  sat Connected on a dead socket with `IsClosed()` false: no data, and no signal.
- **A reset during `Connect`'s probe spawned a rival reconnect** that ran
  `tearDownAndReset` concurrently with `Connect` on the shared transport, leaving a
  session that reported Connected after `Connect` returned an error, with a live
  client, two accepted connections and an unbounded reconnect loop — unrecoverable
  in place, because a retry was refused with "Connect already in progress".
- **A reconnect inherited the silence that preceded it.** `quietTicks`, `lastBeats`
  and `consecutiveFailures` survived a disconnect, so a session that dropped one
  tick short of its window tore down its subscriptions on the first tick after a
  completely successful reconnect — worst case leaving a Connected session with no
  subscriptions and no data.
- **A stale handle on subscribe left the symbol dead forever.** Single-symbol
  `AddSymbolNotification` returned the PLC's refusal without the stale-cache
  detection the read and write paths do. On TC3 a runtime restart answers 0x710
  and does not bump the symbol version, so nothing else ever triggered a reload.
- **A symbol awaiting resubscribe could not be subscribed again**, and the
  destructive intent reset that masked it also destroyed declared intent ahead of a
  success return.
- **`giveUpReconnecting` closed the FSM without tearing anything down**, and
  `Close()` then found the session already Closed and returned nil having done
  nothing — leaking the socket, the 48898 listener and every worker for the life of
  the process. Reachable from any `WithMaxReconnectAttempts` session whose PLC does
  not come back.
- **A failed `Connect` leaked the inbound listener** it had bound, once per attempt,
  for callers that respond to an error by discarding the session.
- **A repaired device stayed remembered for the life of the process.** The
  peer-route cache was only invalidated from `Connect`'s route-registration branch,
  so a session without `WithRoute` never forgot a host and every later session
  pre-bound wildcard `:48898` for it.
- **Heartbeat recovery backoff ran backwards**, and above a 30s cycle not at all:
  converting an absolute cap to ticks could yield fewer ticks than the base window,
  so the first failure *shrank* the tolerated silence (50s → 30s at a 10s cycle),
  and once the cycle reached the cap the division truncated to zero and the window
  grew to hours.

### Races

- `Client.source`, written under `connMu` and read bare in the transport-fault log
  line on the Client's own listen goroutine.
- `getSymbol` logged a `*symbol` **by reflection after dropping `cache.lock`**, so
  slog read the exact fields `dispatchSample` writes under that lock. `-race` was
  green only because slog skips its args at a disabled level and no test had ever
  enabled trace logging while notifications flowed — it fires in production, not in
  CI.
- `AddRoute`'s detached goroutine read the source NetID without its lock; a torn
  NetID there registers the junk route entry this repo already blames for muting
  two TC3 devices.

A sweep of all fifteen mutexes in the package established these three were the
complete set of bare accesses to a mutated guarded field.

### Tooling and tests

- CI and Makefile test timeouts 120s → 600s (both jobs were failing on time, not on
  a test), and `go vet -tags integration ./...` now runs in CI and `make vet` —
  over 20 integration files were compiled by nothing.
- `make hardware-parallel` runs one test run per PLC concurrently across all three
  devices. Two concurrent runs against a *single* PLC break its AMS router, so a
  repeated argument is refused rather than launched.
- `-race` suite 67s → 54s: the wire stub now closes accepted connections and its
  injected delays are interruptible, so tests stopped paying a 2s teardown cap each.
- Four tests that could not fail were fixed or deleted, each confirmed by mutation;
  one test that sent a real route-registration datagram to `127.0.0.1:48899` (6s in
  any environment where ICMP is suppressed) now uses the in-process responder.
- The integration suite understands the new batch contract, names the failing symbol
  and whether the library or the PLC is responsible, and restore steps that
  previously discarded their error now say which symbols were left holding test
  values.

## v2.2.0: context propagation, type safety, ergonomic constructor (breaking)

v2.2 bundles the v2.1 self-review findings into a single break: every RPC
method takes a `context.Context`, the constructor drops 7 positional
arguments for a typed `AMSEndpoint` plus options, several wire-protocol
values are now distinct types, and the public API surface shrinks (`Symbol`
is unexported, internal retry counters split out of `NotificationConfig`).

### Critical fixes (also worth backporting if you stay on v2.1.x)

- `Session.client` is now `atomic.Pointer[Client]`. `Connect` and
  `dialAndStart` publish the new Client after handlers + workers are wired,
  so concurrent RPC paths cannot observe a half-initialized Client.
- `makeArrayChildren` now passes `size / level.Elements` to the recursive
  inner-dimension call. Multi-dimensional fixed-width arrays
  (e.g. `ARRAY[0..3, 0..3] OF REAL`) compute per-element byte size
  correctly; previously the inner-most elements got the outer row size.
- `sumWriteFallback`, `sumAddNotificationFallback`,
  `sumDeleteNotificationFallback` now use `errors.As` to extract the
  underlying `ReturnCode` (matching `sumReadFallback`). On TC2 (always-
  fallback) under online change, `detectStaleCache` now sees the real
  0x711/0x705 codes and `SymbolVersionAutoReload` fires for writes and
  notifications, not just reads.
- `symbolSumAddress` callers (`ReadMultipleSymbols`, `WriteMultipleSymbols`)
  take `cache.lock` around the handle snapshot to close the read-vs-
  `zeroOldSymbolHandles` race surfaced by `-race`.

### Breaking changes

- **`context.Context` is now the first argument** on every RPC method.
  This includes the raw `Client` surface (`Read`, `Write`, `WriteRead`,
  `ReadState`, `ReadDeviceInfo`, `AddDeviceNotification`,
  `DeleteDeviceNotification`, `SumRead`, `SumWrite`,
  `SumAddDeviceNotification`, `SumDeleteDeviceNotification`,
  `GetHandleByName`, `GetSymbolInfoByName`, `GetSymbolVersion`,
  `GetSymbolUploadInfo`, `DownloadInChunks`, `DownloadDataTypes`,
  `DownloadSymbolList`, `ReleaseHandle`, all `ReadProcess*`,
  `WriteProcess*`, `ClearProcess*`) and the cache-aware `Session` surface
  (`ReadFromSymbol`, `WriteToSymbol`, `ReadMultipleSymbols`,
  `WriteMultipleSymbols`, `AddSymbolNotification`, `AddSymbolNotifications`,
  `DeleteDeviceNotification`, `SumDeleteDeviceNotification`, `LoadSymbols`,
  `LoadSymbolsSlow`, `LoadSymbolList`, `LoadDataTypes`, `GetSymbol`,
  `RefreshSymbols`, `CheckSymbolVersion`, `Reconnect`, `AddRoute`).
  The caller-supplied ctx is merged with the per-request timeout via
  `context.WithTimeout`; pass `context.Background()` to preserve the v2.1
  timeout-only semantic.
- **`NewSession` ergonomic refactor.** Old:
  `NewSession(ip, port, netid, amsPort, localNetID, localPort, requestTimeout, opts...)`.
  New: `NewSession(ctx, AMSEndpoint{IP, Port, AMS: AMSAddress{NetID, Port}}, opts...)`.
  Local NetID/port moved to `WithLocalAMS(AMSAddress{...})`. Request
  timeout moved to `WithRequestTimeout(...)`. Local-mode flag moved from
  `Connect(bool)` to `WithLocalMode()` option. `Connect` now takes a
  `context.Context` instead of the local-mode bool.
- **`Session.Close() error`** (was `Close()`). Implements `io.Closer`.
  Returns nil today; reserved for future failure modes (TCP close failure,
  PLC handle release failure).
- **`Symbol` is unexported.** Use `SymbolView` (already the recommended
  read-only handle returned by `GetSymbol` / `ListSymbols`). The internal
  `(*Symbol).GetJSON` and `parseSymbol` methods are unexported; the new
  `(SymbolView).GetJSON()` is the public entry point.
- **`Update.Stale bool` + `Update.Reason string`** collapse into a single
  `Update.Stale *StaleInfo`. Stale samples have `u.Stale != nil` and carry
  `u.Stale.Reason`; normal samples have `u.Stale == nil`. The boolean is
  no longer separately addressable.
- **`NotificationConfig`** no longer carries the internal `resubscribeAttempts`
  counter. Internal resubscribe bookkeeping moved to the unexported
  `pendingNotification` wrapper.
- **`ADSDataType`** is a distinct type (was `uint32`). The `ADST*`
  constants (`ADSTBool`, `ADSTInt16`, ..., `ADSTBigType`) are typed
  `ADSDataType`. `Symbol.BaseType` / `SymbolView.BaseType` / `inferBaseType`
  signatures retyped.
- **`Reason`** is a distinct type (was `string`). The `Reason*` constants
  (`ReasonSymbolVersionInvalid`, ..., `ReasonReloadInProgress`) are typed
  `Reason`. `Update.Reason` / `WithOnSymbolVersionChanged` callback /
  `detectStaleCache` / `consumeStaleFlag` / `markAllHandlesStale` /
  `staleHandles` map signatures retyped.
- **`AMSAddress` constructor + methods.** `NewAMSAddress(netID, port)`,
  `(AMSAddress).String() / NetIDString() / Equal()` are now public.
  `stringToNetID` exported as `ParseNetID`.
- **`BackoffConfig.Validate() error`** added. `WithBackoff` rejects invalid
  configs (zero or negative intervals, negative attempts, non-monotonic
  tiers) with a Warn log and keeps the default.
- **Route-registration error propagation.** `Connect` now returns an error
  if route registration fails, rather than logging Warn and continuing
  with a half-working session.
- **`parseRouteResponse`** returns an error when the PLC response has no
  error tag (was treated as success, masking malformed/truncated
  responses).

### Migration sketch (top use cases)

```go
// v2.1
sess, err := ads.NewSession("192.168.1.10", 48898, "5.154.236.19.1.1", 851,
    "auto", 10500, 5*time.Second)
if err != nil { return err }
defer sess.Close()
if err := sess.Connect(false); err != nil { return err }
v, err := sess.ReadFromSymbol("MAIN.x")

// v2.2
target, _ := ads.NewAMSAddress("5.154.236.19.1.1", 851)
sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.10", Port: 48898, AMS: target},
    ads.WithRequestTimeout(5*time.Second),
    ads.WithLocalAMS(ads.AMSAddress{Port: 10500}),
)
if err != nil { return err }
defer sess.Close()
if err := sess.Connect(ctx); err != nil { return err }
v, err := sess.ReadFromSymbol(ctx, "MAIN.x")
```

```go
// v2.1 Update consumer
for u := range ch {
    if u.Stale { handleStale(u.Reason) }
    process(u.Value)
}

// v2.2
for u := range ch {
    if u.Stale != nil { handleStale(u.Stale.Reason) }
    process(u.Value)
}
```

### Non-breaking improvements (concurrency hardening)

- `DeleteDeviceNotification`: snapshot symbol name BEFORE the PLC RPC so a
  concurrent `Reconnect` clearing `activeNotifications` mid-flight cannot
  strand the entry in `notificationConfigs` (which would cause
  `resubscribeNotifications` to re-subscribe a symbol the user deleted).
- `handleStaleDetection`: `versionCallback` now fires inside the
  `reloadInProgress` CAS-success branch for `AutoReload`. N concurrent
  triggers produce 1 callback (R-SES-011 once-per-detection); previously
  N triggers fired N callbacks.
- `notification_api.go`: `lastSubscribeNs` is stored BEFORE the
  `AddDeviceNotification` / `SumAddDeviceNotification` RPC so a
  first-sample arriving in the race window between PLC return and our map
  insert sees a fresh timestamp in the unknown-handle log-level decision.
- `Connect`: uses `transitionToOnce(Connecting)` to reject concurrent
  callers instead of letting both race on socket + client publish.
- `dialAndStart`: captures `ctx` and `cancel` under a single `RLock` (no
  split-window); `disconnected.Store(false)` happens AFTER `startWorkers`
  so a user RPC observing `disconnected=false` is guaranteed to find
  `transmitWorker` running.
- `Close` + `tearDownAndReset`: capture the shutdown cancel under RLock,
  release, then invoke. Holding RLock across the cancel was blocking the
  ctx-replacement path's `Lock`.
- `closedCh` close is now `sync.Once`-gated. The `Reconnect`-exhaustion
  path runs the full `releasePLCResources` cleanup so a subsequent
  `Close` is not a no-op that strands PLC subscriptions per source NetID.
- FSM gains `Connecting → Disconnected` and `Disconnected → Connecting`
  edges. `Connect` rolls back to `Disconnected` on error so the caller
  can retry via `Connect` (was stranded in `Connecting`, recoverable
  only via `Reconnect` auto-path).
- `notificationManager` gains a `configsByKey map[string]struct{}` mirror.
  Duplicate-subscribe probes are O(1) instead of O(N) per call; bulk
  subscribe is O(N) total instead of O(N²).
- `cmd_sum.go executeSumCommand`: overflow guard on `n*itemReadSize` /
  `n*itemWriteSize` (mirrors `SumRead`).
- On-demand reconnect (`reloadSymbols`) keeps the requested set in
  `cache.onDemandSymbols` across retries; previously partial-success on
  retry N silently dropped failed names from retry N+1.

### Documentation + style cleanup

- Many `defs.go` exported types and constants gained godoc (was
  fragments or missing): `AMSAddress`, `TransMode`, `ADSState`, `Port`,
  `CommandID`, `Group`, `Offset`, `ReturnCode`, `Write`, `DeviceInfo`,
  `NotificationStream`, `StampHeader`, `NotificationSample`.
- `NewConnection` doc fragment fixed to `NewSession`.
- `process_image.go` exported functions gained `EXPERIMENTAL:` per-symbol
  prefix so pkg.go.dev surfaces the marker per method.
- `session_options.go` `WithSymbolVersion*` docs replaced internal R-IDs
  with prose users on pkg.go.dev can read.
- Stale file references purged (`connection.go:575`, `commandRead.go`,
  `four previously-duplicated reset paths`).
- Phase tags (`Phase 1:`, `Phase 5.c relocated...`) stripped from
  comments per the v2.1 cleanup sweep.
- `capabilities.go` self-contradiction removed (`reset() clears all
  fields` vs `Reset is implicit`).
- `0xf010` → `0xF010` for consistency with surrounding hex constants.
- CHANGELOG em-dashes replaced with ASCII punctuation.

### Notification handle hygiene (PLC handle-table accumulation fix)

Three complementary strategies prevent the PLC notification-handle
table from growing without bound across reconnects, crashes, and
online-change events. Beckhoff/ADS #268 root-cause: handles persist
on the PLC for `routeIdleTimeout` (default 5 minutes) after the
client's TCP slot evicts. Old clients hit the per-AMS-port soft cap
(~550 handles) and `AddDeviceNotification` returns 0x716 `NoMoreHandles`.

- **Orphan-Delete (`tryOrphanDelete`).** When the recvWorker decodes a
  `DeviceNotification` packet whose handle is not in
  `activeNotifications`, schedule a best-effort Delete RPC. Bounded
  by `orphanSem` (max 10 concurrent), throttled per-handle
  (`orphanSeen` map, 60s TTL), GC every 5 min. Re-checks
  `activeNotifications` under lock before firing to guard against
  handle-reuse races. Lifecycle-aware: skip if closed/reconnecting,
  honor `lifecycle.ctx` cancellation.
- **Reconnect pre-delete (Fix 3).** On Reconnect, snapshot
  `activeNotifications` handle list under `notifications.lock`
  before wiping. After the new transport is fully validated (dial +
  handshake + ensureRoute + reloadSymbols) and BEFORE
  resubscribeNotifications, fire `bestEffortDeleteNotifications` on
  the new transport. Old handles freed before new ones replace them.
- **Auto-reload pre-delete.** `reloadSymbolsAndResubscribe` snapshots
  handles → bumps `lastSubscribeNs` → wipes map (single lock) →
  best-effort-Delete on alive transport → LoadSymbols → re-subscribe.
  Eliminates online-change-induced handle flood.

Success-equivalent return codes (treated as cleanup wins by
`isBestEffortDeleteSuccess`): `0x000`, `0x714 NotifyHandleInvalid`,
`0x715 DeviceClientUnknown`. The 0x715 classification deliberately
diverges from official Beckhoff AdsLib — confirmed against
jisotalo/ads-client; documented in godoc.

### Source AMS port randomisation

`WithLocalAMS` default port no longer hard-coded to 10500. Each new
session draws a random port in the IANA dynamic range 32768-49151
(`randomAMSPort`). Prevents stale-slot collisions on the PLC when
the same client reconnects after an ungraceful exit and the PLC has
not yet aged out the old AMS port entry. AMS port is a logical
identifier inside the AMS header — distinct from TCP source port
(OS-assigned ephemeral) and TCP destination port (always 48898).

### Smart route registration (probe-first)

`Connect()` and `Reconnect()` no longer blindly register routes. A
single cheap `GetSymbolVersion` probe on a fresh TCP connection
classifies state:

- Probe succeeds → route exists, skip credential-bearing UDP
  `AddRoute` entirely.
- Probe fails with transport-level error (`ErrTransportClosed`,
  `io.EOF`, `syscall.ECONNRESET`) → redial + retry probe once.
  Catches transient PLC RST due to slot conflict (previous TCP from
  same source IP not yet released) rather than missing route.
- Probe fails with non-transport error → register immediately
  (re-dial would not help an ADS-level rejection).
- After `probeFailures >= 3` cumulative probe failures, fall back
  to always-register.

`ondrop` callback on `*Client` is disarmed via `defer` for the
entire `ensureRouteOnConnect` call, preventing a probe RST from
spawning a competing Reconnect goroutine. Re-armed automatically
in `dialAndStart`; retry block manually re-disarms after.

New options:

- **`WithSkipRouteRegistration()`** — bypass BOTH probe and
  `AddRoute` entirely. Use when route is pre-registered via TC3 UI /
  TC2 properties / AdsTool, or when fronted by a local AMS router
  daemon. Equivalent to omitting `WithRoute` but explicit; both can
  coexist (skip wins).
- **`WithLocalBindIP(ip)`** — pin outbound TCP source IP via
  `net.Dialer{LocalAddr: ...}`. Required for multi-Session
  deployments on a host with IP aliases, since TwinCAT enforces 1
  TCP slot per source IP regardless of source AMS NetID / port /
  route name (Beckhoff/ADS #49, #72). Option-time validation: invalid
  IPs log Warn and clear the binding (caller does not crash).

Route-naming convention update: callers that change source IP
across runs (DHCP, wifi↔ethernet, container vs bare metal) should
use a route name unique per source IP (e.g., `go-ads-{source-ip}`).
The integration test helper does this automatically when
`ADS_HOST_IP` is set.

### Router-subpackage preparation (additive exports)

Internal types/functions promoted to package surface so a future
in-process AMS router subpackage (planned for the next minor) can
front multiple `Session`s without forking the lib:

- `AMSHeader` struct + `AMSHeaderSize` (32) + `MaxAMSPayloadSize`
  (32 MiB) constants.
- `ParseAMSHeader(data []byte) (AMSHeader, error)` — bounds-checks
  `Length` against `MaxAMSPayloadSize`.
- `EncodeAMSHeader(h AMSHeader) []byte` — stdlib `binary.Write`
  on `bytes.Buffer`, error swallow documented as safe.
- `NotificationHandler` callback type (was unexported).

These exports are additive; they do not change any existing
signature.

### Test coverage additions

- `TestFSM_AllowedTransitions`: table test pinning every legal and
  illegal (from, to) transition in the FSM.
- `TestFSM_TransitionToOnce_FirstWinnerOnly`: N=50 concurrent
  `transitionToOnce(Closed)` produces exactly one winner.
- `TestReconnectExhaustConcurrentClose_NoPanic`: 20-iter race between
  exhaustion path and `markClosed`; no double-close panic.
- `TestReconnect_FlapDetection_AccumulatesAcrossCycles`: flap counter
  increments across reconnect cycles within `flapWindow`.
- `TestReleasePLCResources_NotificationCleanup` +
  `TestReleasePLCResources_SymbolHandleRelease_{Skipped,Fired}`:
  `Close()` cleanup helper.
- `TestResubscribeNotifications_RollbackOnError`: rollback restores
  saved configs after `AddSymbolNotifications` outer error.
- `TestParseSumReadResponse_ErroredItemAdvancesOffset` +
  `TestParseSumReadResponse_ErroredItemOverflowsRemaining`: per-item
  alignment after an errored item.
- `TestBaseTypeName_LayeredResolution`: 7 sub-cases pinning the layered
  resolution priority (ADST_ primitive, datatype table, size inference).
- `TestHandleStaleDetection_Ignore_FiresCallbackPerTrigger`: companion
  to `TestSession_AutoReload_SingleFlight` for the Ignore strategy.

## v2.1.0: Layered architecture (breaking)

The single `Connection` god-type is split into two distinct public types:

- **`Client`** - thin Beckhoff-equivalent RPC layer. One TCP socket, raw AMS
  framing, request multiplexing, no cache, no notification persistence, no
  reconnect. Constructed via `Dial`. Suitable for one-shot consumers (CLI
  tools, web ADS browsers).
- **`Session`** - managed wrapper. Owns a `*Client` and adds the symbol
  cache, name-based read/write, persistent notifications with auto-resubscribe,
  auto-reconnect with backoff, FSM-based lifecycle, and lifecycle callbacks.
  Constructed via `NewSession`.

`Session` does NOT embed `Client` - there is no method promotion. Callers
choose a layer at construction. This keeps the boundary explicit.

### Breaking changes

- `Connection` type renamed to `Session`.
- `NewConnection(...)` renamed to `NewSession(...)`. The leading `ctx
  context.Context` parameter is removed; Session manages its own internal
  context.
- `ConnectionOption` renamed to `SessionOption`.
- The raw RPC methods (`Read`, `Write`, `WriteRead`, `ReadDeviceInfo`,
  `ReadState`, `Sum*`, `AddDeviceNotification`, `DeleteDeviceNotification`,
  `GetSymbolUploadInfo`, `GetSymbolVersion`, `GetHandleByName`,
  `ReadProcess*`, `WriteProcess*`, `ClearProcess*`, etc.) are no longer on
  `Session`. Reach them via `Dial(...) *Client` for raw use, or via the
  cache-aware Session methods (`ReadFromSymbol`, `WriteToSymbol`,
  `ReadMultipleSymbols`, `WriteMultipleSymbols`, `AddSymbolNotification(s)`)
  for managed use.
- `WithLogger` is a `SessionOption`; the new `WithClientLogger` configures
  a raw `Client`.
- `ConnectionOption` legacy alias is intentionally NOT provided; v2.0.x is
  deprecated and consumers migrate explicitly.
- Wire-RPC discovery helpers gained Beckhoff-equivalent exported names on
  `Client`: `DownloadInChunks`, `DownloadSymbolList`, `DownloadDataTypes`,
  `GetSymbolInfoByName`. The unexported equivalents on `Session` are
  removed.

### Internal cleanup (non-breaking from a user perspective)

- Lifecycle FSM promoted to first-class `SessionState` enum
  (`SessionStateConstructed` … `SessionStateClosed`). Replaces the previous
  three-flag soup (`closed` / `disconnected` / `reconnecting`).
- Generation counter unified: the previous `cache.generation` and
  `lifecycle.reconnectGeneration` collapse into a single `epoch
  atomic.Uint64` on the FSM, bumped on every Connected entry plus on
  user-driven cache swaps.
- Transport-down flag (`disconnected`) moved from the lifecycle struct onto
  the transport, where it semantically belongs.
- `ReleaseHandle` added on `Client` as the symmetric counterpart to
  `GetHandleByName`.

### Migration sketch

```go
// Before (v2.0.x):
ctx := context.Background()
conn, _ := ads.NewConnection(ctx, ip, 48898, netid, 851, "auto", 10500, 5*time.Second,
    ads.WithRoute("my-route", "Administrator", "password"))
conn.Connect(false)

// After (v2.1.0):
sess, _ := ads.NewSession(ip, 48898, netid, 851, "auto", 10500, 5*time.Second,
    ads.WithRoute("my-route", "Administrator", "password"))
sess.Connect(false)
```

For raw RPC use cases (no cache, no auto-reconnect):

```go
client, _ := ads.Dial(ip, 48898, target, source, 5*time.Second,
    ads.WithClientLogger(slog.Default()))
defer client.Close()
info, _ := client.ReadDeviceInfo()
```

### Online-change handling (DP-1)

- Detection of PLC online-change via the six R-CACHE-009 return codes
  (`0x711` `DeviceSymbolVersionInvalid`, `0x710` `DeviceSymbolNoFound`,
  `0x703` `DeviceInvalidOffset`, `0x722` `DeviceSymbolNotActive`, `0x714`
  `DeviceNotifyHandleInvalid`, `0x705` `DeviceInvalidSize`).
- Three strategies via `WithSymbolVersionStrategy`:
  - `SymbolVersionAutoReload` (default) - re-discover symbols + resubscribe
    notifications on detection.
  - `SymbolVersionClose` - terminate the session on detection (fires
    `OnDisconnect`, then `Close()`).
  - `SymbolVersionIgnore` - surface the PLC error to the calling op and
    flag surviving notification handles' next sample with `Update.Stale=true`
    (one-shot, consumed on first delivery).
- New `Update` fields `Stale bool` + `Reason string` (R-NOT-016). Reason
  values are stable strings exported as `Reason*` constants.
- Optional callback via `WithOnSymbolVersionChanged(fn func(reason string))`
  fires once per detection. Required signal under `SymbolVersionIgnore` to
  observe symbol-removal events (the dead handle's user channel goes silent
  - no terminal Update is delivered).
- Reload cap: `WithMaxSymbolVersionReloadAttempts` (default 3) within
  `WithSymbolVersionReloadWindow` (default 60s) prevents runaway reload
  loops under recurring online-change conditions (R-CACHE-013). On cap
  exhaustion the strategy degrades to Ignore for that detection and the
  callback fires with `ReasonReloadCapExhausted`.
- Hardware-validated against TwinCAT 3 v3.1.4024.
- Migration: the `Update` struct gained two trailing fields. Field-named
  struct literals are unaffected; positional literals (rare) require an
  update.
