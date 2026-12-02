# go-ads Implementation Details

How go-ads is built, how the session behaves on real PLCs and why, and how to develop
and test it. For using the library, see the package documentation on pkg.go.dev; for the
wire protocol, [PROTOCOL.md](PROTOCOL.md); for polling and notification load,
[PERFORMANCE.md](PERFORMANCE.md). Specs of the v2.0 to v2.2 redesign are in
[`docs/archive/specs/`](archive/specs/) and are not kept current.

## Table of Contents

- [Architecture](#architecture)
- [Concurrency Model](#concurrency-model)
  - [State tables](#state-tables)
- [Sum Command Fallback Strategy](#sum-command-fallback-strategy)
- [Transmission Mode Downgrade](#transmission-mode-downgrade)
- [Symbol Discovery](#symbol-discovery)
- [Online-Change Handling](#online-change-handling)
- [Reconnection](#reconnection)
- [Notification handle hygiene](#notification-handle-hygiene)
- [Session behaviour](#session-behaviour)
- [Option notes](#option-notes)
- [Development](#development)

---

## Architecture

`Session` is the managed API. `Client` is the raw RPC layer, exported as an escape hatch.
One goroutine per session, the **shell**, owns the session state and runs three state
tables. Slow work runs in workers that the shell starts and that report back to it.

```text
            user API (Connect, Close, Add/Delete, Reconnect)
                 │ messages (with reply chan)       Read/Write bypass the shell:
                 ▼                                   they use the current *Client
   ┌──────────────────────── shell goroutine ────────────────┐
   │ one message queue · named timers · worker launcher       │
   │                                                          │
   │   conn table ──commands──▶ subs table                    │
   │      │ link table (dial, route, load, wait for RUN)      │
   │      └── reads the subs state, never the reverse         │
   │ runs actions: spawn worker, set/stop timer, publish      │
   │ state, close client, enqueue callback, reply            │
   └───────▲───────────────▲──────────────▲──────────────────┘
           │ results(gen)  │ reports       │ timer fires
   workers: dial, route, load, reconcile pass, delete, state poll, check
   reports: Client drop, dispatch (orphan), stale detection, counter
           │
   Client: listen, transmit, notifWorker → 8 shards → caller channels
   diagnostics (rate, router watch, task monitor): logs only
   callbacks goroutine: user callbacks, in order
```

Rules:

- **Tables are data.** Each machine is a `ctlTable`: per state, Entry/Exit actions, input
  actions and transitions, each guarded by named control values. The engine is
  `internal/ctl`; it never does I/O and never takes a lock.
- **Only the shell starts goroutines** (`sh.spawn`). They are counted in `sess.wg`, so Close
  waits for all of them with one `Wait`. Off-shell callers use `sess.goViaShell`.
- **Never `postWait` from the shell goroutine.** It waits on the shell and deadlocks.
- **Workers carry a generation.** A result whose generation is not current is dropped
  by the table (`Step_Late`, `Drop_Late`).
- **The conn table is the master.** It sends commands to subs (`Restore`,
  `Suspend`, `Cmd_Release`, ...) and hears only the subs reports (`Settled`, `Paused`).
- **Requests are not queued across a reconnect.** Outside Ready and Checking a request
  fails with `ErrTransportClosed`. Only subscriptions are replayed.

### File layout

Files are grouped by prefix.

| Prefix | Area |
|---|---|
| `wire_` | AMS/TCP framing, the raw `Client` and its capabilities, simple and sum commands, transport |
| `conn_` | conn and link tables, their shell glue, route registration and redial, identify |
| `session_` | `Session`, options, shell loop, steps, public state, events, callbacks |
| `subs_` | subscriptions: API, table, ledger, shell glue |
| `notif.go` | notification dispatch, the notification manager and the heartbeat watchdog |
| `sym_` | symbol cache, discovery, codec, access, browse, online change |
| `health_` | diagnostics, delivery rate, router memory, runtime state, task table and cycles |
| `defs.go` | ADS constants, return codes, `Reason` values |
| `doc.go` | the package guide shown on pkg.go.dev |
| `error.go` | sentinels and the error catalog ([ERRORS.md](../ERRORS.md)) |
| `limits.go` | tunables: router reserve, delivery check, heartbeat and backoff limits |
| `log.go` | `logCode`, the default logger and the log gate |
| `internal/ctl` | the table engine; its types are aliased in `session_shell.go` |

### Composition

`Session` holds:
- `client atomic.Pointer[Client]`: the current connection; swapped on each dial
- `cache *symbolCache`: symbols, datatypes, symbol version
- `notifications *notificationManager`: live subscriptions and the dispatch map
- `lifecycle *sessionLifecycle`: root ctx, closed signal, published state and epoch
- `sh atomic.Pointer[shell]`: the tables, timers and shell-owned state (reconnect waiters, reload cap, stale snapshot)

Receiver naming: `sess *Session`, `c *Client`, `sh *shell`.

---

## Concurrency Model

This section lists the session's locks, the order they may be taken in, and the goroutines the library starts with what ends each one. Read it before you add a lock, a channel or a `go` statement.

Most session state has no lock: the shell goroutine owns it (see [Architecture](#architecture)). The locks below guard what other goroutines must read without asking the shell: the dispatch path, public reads and the transport. `TestSyncBudget_NeverGrows` pins their number; it may only go down.

### Rules

- **Only the shell starts session goroutines**, through `sh.spawn`. Each one is counted in `sess.wg` before it starts, and Close waits for `sess.wg` once. Code off the shell uses `sess.goViaShell`, which refuses after Close.
- **Never `postWait` from the shell goroutine.** It waits for the shell and deadlocks. Shell code calls the shell-side variant (for example `sh.requestedNames`, not `sess.requestedNames`).
- **Never hold `notifications.lock` and `cache.lock` together.** Release one before taking the other; the dispatch path in `notif.go` takes `notifications.lock` for the lookup, releases it, then takes `cache.lock`.
- **No lock across a network request**, except `plcTasksMu` (see the table).

### Lock order

The arrows show which lock may be taken while another is held. The left one comes first.

```
handleOrder.mu → cache.lock
handleOrder.mu → notifications.lock    (consumeStaleFlag, handleStaleDetection)
handleOrder.mu → onlineChange.mu       (onlineChangeChecking)
```

All other locks are leaves: nothing else is taken while one is held. Single values replaced whole
(the session's source address, the Client's notification handler and drop callback) are
`atomic.Pointer`s, not locks.

| Lock | Guards | Rule |
|---|---|---|
| `notifications.lock` | `activeNotifications` (the dispatch map), `rates`, `notificationChannel` | Every sample takes it to look up its handle; hold it briefly. The shell writes the dispatch map; Close's fallback is the one other writer. |
| `handleOrder.mu` | one handle's `lastStamp` | Held while a sample is checked, parsed and sent. The send never blocks: `deliverNotification` uses `select` with `default`. |
| `cache.lock` | `symbols`, `datatypes`, `missingTypes`, symbol fields, `symbolVersion` | Never across a network request. See the maps rule below. |
| `earlyMu` | open subscribe windows and samples buffered while a subscribe is in flight | Leaf. |
| `orphanMu` | `orphanSeen`, the last report time per orphan handle | Leaf. |
| `onlineChange.mu` | the last counter value and the running check | Leaf except under `handleOrder.mu`. |
| `plcTasksMu` | the cached task table and the warnings already given per connection | Held across task-table reads on purpose. Never take it while holding `notifications.lock`. |
| `peerMu` (Session) | the peer listener | Close stops the listener without the shell. |
| `callbacks.mu` | the user-callback queue | Leaf. |
| `gate.mu` (`logGate`) | the log gate's state | Leaf. |
| `Client.peerMu` | adopted peer sockets | Adds to the Client's WaitGroup happen under it. |
| `tx.connMu` | the socket and the Client's source address | Leaf. |
| `tx.activeRequestLock` | `activeRequests`, keyed by invoke ID | Leaf. |

#### Shared maps read after unlocking

`writeToNode`, `writeMultipleSymbols` and `SymbolView.BaseTypeName` copy `cache.datatypes` under `cache.lock` and read the copy after unlocking. **Therefore `cache.datatypes` is replaced, never edited in place.** `ensureTypes` builds a new map holding the old entries plus the new ones and swaps it in.

A symbol's `Children` is read without a lock. **Therefore a symbol is linked before it enters `cache.symbols`**: `getSymbol` and `prefetchUnknown` call `ensureTypes` before they insert it. If the epoch changed during resolution, the symbol is not inserted.

### Goroutines

| Goroutine | Started by | Ends when | Waited by |
|---|---|---|---|
| shell | first use (`startShell`, under `shellOnce`) | Close | `sess.wg` |
| workers: dial, route, load, reconcile pass, delete, state poll, stale check, diagnostics, periodic symbol recheck (`recheckSymbolsPeriodically`, PLCs without an online-change counter) | `sh.spawn` | their ctx (set by the shell) ends or the step returns | `sess.wg` |
| `listen`, `transmitWorker`, `notifWorker`, `recvWorker` ×N | `Client.startWorkers` | the client's context is cancelled or its socket fails | `Client.waitGroup`, in `closeClient` and in Close |
| notification shards ×8 | `notifWorker` | `notifWorker` closes their channels when it returns | `notifWorker`'s own WaitGroup, so the client's covers it |
| peer accept loop | `startPeerListener` | the listener closes | `peerWG` |
| reply after a teardown | conn shell, when a reply must wait for a socket close | the teardown ends | `lateReplies` |
| AddRoute UDP | `AddRoute` | its own 5 s deadline | none; it uses a buffered result channel, so it never blocks |
| single Adds and Deletes, 4 at most (`inFlight`) | the sum-command fallbacks on a PLC without sum commands | the request returns | `inFlight` waits for every one it started |
| user callbacks | the callbacks goroutine (`callbacks.run`) | Close | Close stops it |
| close on stale detection | `SymbolVersionClose` | Close returns | none, by design |

These goroutines never block on a send:
- Delivery to the caller's channel is non-blocking. A full channel drops the sample and logs it.
- The shards are fed only by `notifWorker`, which closes them, so nothing sends after the close.
- Reports to the shell from dispatch use `trySend` or a one-slot kick channel (`staleKick`, `countKick`), so a busy shell never stalls the reader.

### Tests that guard this

| Test | Checks |
|---|---|
| `TestSyncBudget_NeverGrows` | The number of mutexes, atomics and WaitGroups does not grow. |
| `TestGoViaShell_NothingStartsAfterClose` | No goroutine starts after Close's Wait. |
| `TestGoroutines_SessionLifecycleUnderLoadLeavesNone` | No library goroutine survives Close after subscribe, a notification flood over the socket and 5 reconnects, both with the consumer reading and with its channel full. |
| `TestHeartbeat_WatcherSurvivesTransportEscalation` | Heartbeat checks go on after the reconnect they triggered. |
| `TestOnDemandTypes_NewTypeLeavesSnapshotsUntouched` | `cache.datatypes` is replaced, not edited. |
| `TestOnDemandTypes_ConcurrentCallerGetsLinkedSymbol` | A symbol is published only after it is linked. |
| `TestOnDemandTypes_ReloadDuringLookupKeepsUnlinkedOut` | A reload during resolution keeps the symbol out of the new cache. |

Run them with `-race`.

### Request flow

1. Allocate invoke ID (atomic counter shared by the session's clients).
2. Register a response channel in `activeRequests`.
3. Push the encoded packet to the send channel; `transmitWorker` writes it.
4. Wait for the response, the request timeout or the ctx.
5. Remove the map entry on return.

When `tx.disconnected` is set, `sendRequest` returns `ErrTransportClosed` at once without
touching the socket.

### State tables

The tables below are generated from `connTable`, `linkTable` and `subsTable`; edit the
code, then run `go test -run TestFSMTablesMatchDoc -update-fsm`. Rows run top to bottom;
in a state the first transition that holds wins. `ignore` lists one-shot values the
state drops silently.

<!-- fsm tables: generated by TestFSMTablesMatchDoc -update-fsm -->

#### conn

**Disconnected**

| Kind | When | Then |
|---|---|---|
| entry | | tell disconnected |
| input | Cmd_Connect | wait for ready |
| input | Cmd_Reconnect | wait for ready, reconnecting |
| input | Request | refuse: not connected |
| input | Cmd_Close | record close |
| input | Cancel | drop waiter |
| next | Close_Asked | → Closed |
| next | Go | → Connecting |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Restoring**

| Kind | When | Then |
|---|---|---|
| entry | | restore subscriptions |
| exit | | stop step timer |
| input | Cmd_Connect | reply: in progress |
| input | Cmd_Reconnect | reply: already reconnecting |
| input | Request | refuse: not connected |
| input | Cmd_Close | record close |
| input | Cancel & Ev_Last_Waiter | drop last waiter, stop |
| input | Cancel & Ev_Not_Last_Waiter | drop waiter |
| input | Drop | record failure |
| input | Ti_Step | restore slow: go on |
| input | Stale | remember stale |
| input | Counter & Ev_Signaled | remember online change |
| input | Subs_Report & Ev_Subs_Paused & Not_First | back to the link: wait for RUN |
| next | Close_Asked | → Closing |
| next | Abandoned | → Disconnected |
| next | Fail_First | → Disconnected |
| next | Fail_Unserved | → Cooldown |
| next | Fail_Retry | → Backoff |
| next | Ready_Now | → Ready |
| next | Subs_Report & Ev_Subs_Settled | → Ready |
| next | Subs_Report & Ev_Subs_Paused & First | → Ready |
| next | Back_To_Link | → Connecting |
| ignore | Step_Late, Drop_Late, Step_Ok, Step_Fail, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Ready**

| Kind | When | Then |
|---|---|---|
| entry | | tell connected |
| input | Cmd_Connect | reply: in progress |
| input | Cmd_Reconnect | reconnect now |
| input | Drop | record drop |
| input | Request | forward to subs |
| input | Stale | auto-reload |
| input | Counter | online change |
| input | Cmd_Close | record close |
| input | Cancel | drop waiter |
| next | Close_Asked | → Closing |
| next | Restart | → Backoff |
| next | Dropped & Auto_Reconnect | → Backoff |
| next | Dropped | → Disconnected |
| next | Recheck | → Checking |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Checking**

| Kind | When | Then |
|---|---|---|
| entry | | start check |
| exit | | end check |
| input | Cmd_Connect | reply: in progress |
| input | Cmd_Reconnect | reconnect now |
| input | Drop | record drop |
| input | Request | forward to subs |
| input | Stale | one more round |
| input | Counter & Ev_Signaled | one more round |
| input | Cmd_Close | record close |
| input | Cancel | drop waiter |
| input | Step_Ok & Again | re-check |
| input | Step_Ok & Not_Again | apply check |
| input | Step_Fail & Ev_NotRunning | check outside RUN: reload on RUN |
| input | Step_Fail & Ev_Running & Check_Tries_Left | retry check 1, 2, 4 s |
| input | Step_Fail & Ev_Running & Check_Tries_Spent | check and reload failed |
| input | Ti_Step | check again |
| next | Close_Asked | → Closing |
| next | Restart | → Backoff |
| next | Dropped & Auto_Reconnect | → Backoff |
| next | Dropped | → Disconnected |
| next | Ready_Now | → Ready |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up, Counter | |

**Backoff**

| Kind | When | Then |
|---|---|---|
| entry | | close socket, back off |
| exit | | stop backoff |
| input | Cmd_Connect | wait for ready |
| input | Cmd_Reconnect | wait for ready |
| input | Ti_Backoff & Attempts_Spent | give up |
| input | Request | refuse: not connected |
| input | Cmd_Close | record close |
| input | Cancel & Ev_Last_Waiter | drop last waiter, stop |
| input | Cancel & Ev_Not_Last_Waiter | drop waiter |
| next | Close_Asked | → Closing |
| next | Abandoned | → Disconnected |
| next | Gave_Up | → Closing |
| next | Go \| Ti_Backoff & Attempts_Left | → Connecting |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Cooldown**

| Kind | When | Then |
|---|---|---|
| entry | | close socket, cool down |
| exit | | stop cooldown |
| input | Cmd_Connect | wait for ready |
| input | Cmd_Reconnect | wait for ready |
| input | Request | refuse: not connected |
| input | Cmd_Close | record close |
| input | Cancel & Ev_Last_Waiter | drop last waiter, stop |
| input | Cancel & Ev_Not_Last_Waiter | drop waiter |
| next | Close_Asked | → Closing |
| next | Abandoned | → Disconnected |
| next | Go \| Ti_Cooldown | → Connecting |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Closing**

| Kind | When | Then |
|---|---|---|
| entry | | close subs |
| exit | | stop step timer |
| input | Cmd_Connect \| Cmd_Reconnect \| Request | refuse: closed |
| input | Cmd_Close | wait for closed |
| input | Ti_Step | close: release cut short |
| input | Cancel | drop waiter |
| next | Ready_Now | → Closed |
| next | Subs_Report & Ev_Subs_Closed | → Closed |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Closed**

| Kind | When | Then |
|---|---|---|
| entry | | answer everyone |
| input | Cmd_Connect \| Cmd_Reconnect \| Request | refuse: closed |
| input | Cmd_Close | reply: closed already |
| input | Cancel | drop waiter |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

**Connecting**

| Kind | When | Then |
|---|---|---|
| entry | | start the link |
| exit | | stop the link |
| input | Cmd_Connect | reply: in progress |
| input | Cmd_Reconnect | reply: already reconnecting |
| input | Request | refuse: not connected |
| input | Cmd_Close | record close |
| input | Cancel & Ev_Last_Waiter | drop last waiter, stop |
| input | Cancel & Ev_Not_Last_Waiter | drop waiter |
| next | Close_Asked | → Closing |
| next | Abandoned | → Disconnected |
| next | Fail_First | → Disconnected |
| next | Fail_Unserved | → Cooldown |
| next | Fail_Retry | → Backoff |
| next | Link_Up | → Restoring |
| ignore | Step_Ok, Step_Fail, Step_Late, Drop, Drop_Late, Ti_Step, Ti_Backoff, Ti_Cooldown, Runtime, Subs_Report, Stale, Counter, Close_Asked, Go, Fail_First, Fail_Unserved, Fail_Retry, Dropped, Restart, Redial_Taken, Abandoned, Ready_Now, Gave_Up, Recheck, Back_To_Link, Link_Up | |

#### link

**Idle**

| Kind | When | Then |
|---|---|---|
| next | Cmd_Start | → Dialing |
| ignore | Cmd_Stop, Cmd_WaitRun, Step_Ok, Step_Fail, Drop, Ti_Step, Ti_Redial, Runtime, Failed, Redial_Taken | |

**Dialing**

| Kind | When | Then |
|---|---|---|
| entry | | dial |
| exit | | stop step, cancel worker |
| input | Step_Fail | record failure |
| input | Ti_Step | record failure |
| input | Drop & Not_First | record failure |
| next | Cmd_Stop | → Idle |
| next | Failed | → Failed |
| next | Step_Ok | → Routing |
| ignore | Cmd_Start, Cmd_WaitRun, Drop, Ti_Redial, Runtime, Redial_Taken | |

**Routing**

| Kind | When | Then |
|---|---|---|
| entry | | ensure route |
| exit | | stop step, cancel worker |
| input | Step_Fail & Ev_Redial_Left | take a redial |
| input | Step_Fail & Ev_No_Redial | record failure |
| input | Ti_Step | record failure |
| input | Drop & Not_First | record failure |
| next | Cmd_Stop | → Idle |
| next | Failed | → Failed |
| next | Redial_Taken | → Redialing |
| next | Step_Ok | → Loading |
| ignore | Cmd_Start, Cmd_WaitRun, Drop, Ti_Redial, Runtime | |

**Redialing**

| Kind | When | Then |
|---|---|---|
| entry | | close socket, wait |
| exit | | stop backoff |
| next | Cmd_Stop | → Idle |
| next | Ti_Redial | → Dialing |
| ignore | Cmd_Start, Cmd_WaitRun, Step_Ok, Step_Fail, Drop, Ti_Step, Ti_Redial, Runtime, Failed, Redial_Taken | |

**Loading**

| Kind | When | Then |
|---|---|---|
| entry | | release owed, reload symbols |
| exit | | stop step, cancel worker |
| input | Step_Fail & Ev_Running | record failure |
| input | Ti_Step | record failure |
| input | Drop & Not_First | record failure |
| next | Cmd_Stop | → Idle |
| next | Failed | → Failed |
| next | Step_Ok & Rt_NotServing & Not_First | → WaitingRun |
| next | Step_Ok | → Up |
| next | Step_Fail & Ev_NotRunning | → WaitingRun |
| ignore | Cmd_Start, Cmd_WaitRun, Drop, Ti_Redial, Runtime, Redial_Taken | |

**WaitingRun**

| Kind | When | Then |
|---|---|---|
| entry | | poll the runtime |
| exit | | stop step timer |
| input | Drop | record failure, not an attempt |
| input | Ti_Step | poll the runtime again |
| next | Cmd_Stop | → Idle |
| next | Failed | → Failed |
| next | Runtime & Rt_Run | → Loading |
| ignore | Cmd_Start, Cmd_WaitRun, Step_Ok, Step_Fail, Ti_Redial, Runtime, Redial_Taken | |

**Up**

| Kind | When | Then |
|---|---|---|
| entry | | tell the session: up |
| next | Cmd_Start | → Dialing |
| next | Cmd_WaitRun | → WaitingRun |
| ignore | Cmd_Stop, Step_Ok, Step_Fail, Drop, Ti_Step, Ti_Redial, Runtime, Failed, Redial_Taken | |

**Failed**

| Kind | When | Then |
|---|---|---|
| next | Cmd_Start | → Dialing |
| ignore | Cmd_Stop, Cmd_WaitRun, Step_Ok, Step_Fail, Drop, Ti_Step, Ti_Redial, Runtime, Failed, Redial_Taken | |

#### subs

**Suspended**

| Kind | When | Then |
|---|---|---|
| entry | | owe live handles |
| input | Restore | take the connection, ask for a pass, restored |
| input | Add | refuse: disconnected |
| input | Delete | unwant, owed |
| input | Changed | wake |
| input | Close | record close offline |
| input | Released | settle owed |
| input | Cmd_Release | release owed |
| input | Item_Late | owe late handle |
| input | Beat_Done \| Beat_Late | release late beat |
| input | Cancel | drop waiter |
| next | Close_Asked | → Closed |
| next | Pass_Check & Work_Wanted | → Reconciling |
| next | Restore_Done | → Converged |
| ignore | Item, Item_Late, Chunk_Done, Chunk_Late, Delete_Done, Delete_Late, Suspend, Ti_Tick, Ti_Backoff_Over, Pause, Resume, Orphan, Pass_Check, Retry_Due, Notif_Stale | |

**Converged**

| Kind | When | Then |
|---|---|---|
| entry | | arm detector |
| input | Restore | take the connection, ask for a pass |
| input | Add | accept, ask for a pass |
| input | Delete | unwant, ask for a pass |
| input | Changed | wake, ask for a pass |
| input | Orphan | queue orphan, ask for a pass |
| input | Close | record close |
| input | Beat_Done \| Beat_Late | release late beat, ask for a pass |
| input | Cancel | drop waiter |
| input | Item_Late | delete late handle, ask for a pass |
| input | Released | settle owed, ask for a pass |
| input | Ti_Tick | detect |
| input | Notif_Stale & Beat_Recover | re-subscribe lost, ask for a pass |
| input | Notif_Stale & Mode_Observe | report lost |
| next | Suspend | → Suspended |
| next | Close_Asked & Holds_None | → Closed |
| next | Close_Asked | → Closing |
| next | Pause | → Paused |
| next | Pass_Check & Work_Wanted | → Reconciling |
| ignore | Item, Item_Late, Chunk_Done, Chunk_Late, Delete_Done, Delete_Late, Suspend, Resume, Ti_Backoff_Over, Cmd_Release, Pass_Check, Restore_Done, Retry_Due, Notif_Stale | |

**Reconciling**

| Kind | When | Then |
|---|---|---|
| entry | | plan pass |
| exit | | cancel worker |
| input | Add | accept |
| input | Delete | unwant |
| input | Item | bind |
| input | Item_Late | delete late handle |
| input | Chunk_Done | settle chunk |
| input | Delete_Done | settle deletes |
| input | Beat_Done | settle beat |
| input | Beat_Late | release late beat |
| input | Ti_Tick | detect, merge loss |
| input | Changed | wake, plan pass |
| input | Orphan | queue orphan |
| input | Released | settle owed |
| input | Close | record close |
| input | Cancel | drop waiter |
| next | Suspend | → Suspended |
| next | Close_Asked & Holds_None | → Closed |
| next | Close_Asked | → Closing |
| next | Pause | → Paused |
| next | Pass_Idle & Retry_None | → Converged |
| next | Pass_Idle | → BackingOff |
| ignore | Restore, Item_Late, Chunk_Late, Delete_Late, Ti_Backoff_Over, Resume, Cmd_Release, Pass_Check, Restore_Done, Retry_Due, Notif_Stale | |

**BackingOff**

| Kind | When | Then |
|---|---|---|
| entry | | arm backoff |
| exit | | stop backoff |
| input | Restore | take the connection, ask for a pass |
| input | Add | accept, ask for a pass |
| input | Delete | unwant, ask for a pass |
| input | Changed | wake, ask for a pass |
| input | Orphan | queue orphan |
| input | Close | record close |
| input | Beat_Done \| Beat_Late | release late beat |
| input | Cancel | drop waiter |
| input | Item_Late | delete late handle |
| input | Released | settle owed, ask for a pass |
| input | Ti_Tick | detect, merge loss |
| input | Ti_Backoff_Over | retry, ask for a pass |
| next | Suspend | → Suspended |
| next | Close_Asked & Holds_None | → Closed |
| next | Close_Asked | → Closing |
| next | Pause | → Paused |
| next | Pass_Check & Work_Wanted | → Reconciling |
| next | Retry_Due | → Converged |
| ignore | Item, Item_Late, Chunk_Done, Chunk_Late, Delete_Done, Delete_Late, Suspend, Resume, Ti_Backoff_Over, Cmd_Release, Pass_Check, Restore_Done, Retry_Due, Notif_Stale | |

**Paused**

| Kind | When | Then |
|---|---|---|
| entry | | drop beat |
| input | Add | accept, pending until RUN |
| input | Item_Late | delete late handle |
| input | Delete | unwant, owed |
| input | Ti_Tick | re-arm |
| input | Changed | wake |
| input | Resume | all suspect, beats after a settle delay, ask for a pass |
| input | Released | settle owed |
| input | Close | record close |
| input | Beat_Done \| Beat_Late | release late beat |
| input | Cancel | drop waiter |
| next | Suspend | → Suspended |
| next | Close_Asked & Holds_None | → Closed |
| next | Close_Asked | → Closing |
| next | Pass_Check | → Reconciling |
| ignore | Item, Item_Late, Chunk_Done, Chunk_Late, Delete_Done, Delete_Late, Restore, Ti_Backoff_Over, Pause, Orphan, Cmd_Release, Restore_Done, Retry_Due, Notif_Stale | |

**Closing**

| Kind | When | Then |
|---|---|---|
| entry | | release all |
| input | Add \| Delete | refuse: closed |
| input | Item | bind |
| input | Item_Late | delete late handle, release what is held |
| input | Chunk_Done | settle, release |
| input | Delete_Done | settle, release the rest |
| input | Beat_Done | settle beat, release |
| input | Beat_Late | release late beat |
| input | Released | settle owed |
| input | Close | wait |
| input | Cancel | drop waiter |
| next | Holds_None | → Closed |
| ignore | Restore, Suspend, Item_Late, Chunk_Late, Delete_Late, Ti_Tick, Ti_Backoff_Over, Changed, Pause, Resume, Orphan, Cmd_Release, Pass_Check, Restore_Done, Retry_Due, Notif_Stale, Close_Asked | |

**Closed**

| Kind | When | Then |
|---|---|---|
| entry | | fail waiters |
| input | Add \| Delete | refuse: closed |
| input | Close | closed already |
| input | Cancel | drop waiter |
| ignore | Restore, Suspend, Item, Item_Late, Chunk_Done, Chunk_Late, Delete_Done, Delete_Late, Beat_Done, Beat_Late, Ti_Tick, Ti_Backoff_Over, Changed, Pause, Resume, Orphan, Released, Cmd_Release, Pass_Check, Restore_Done, Retry_Due, Notif_Stale, Close_Asked | |
<!-- end fsm tables -->

---

## Sum Command Fallback Strategy

Per Beckhoff: try newest commands first, fall back on "not supported" errors. The library probes once per connection and caches the result in the `capabilities` struct (`wire_client.go`), reset on every dial.

### Capability state (3-state atomic)

Each sum command category has its own `atomic.Uint32`:

```text
0 = unchecked
1 = supported (use the modern command)
2 = unsupported (use the fallback path)
```

SumRead instead stores the index group that won in `sumReadCmd` (0 = unchecked, 1 = none). The other states move from 0 to 1 or 2 with CompareAndSwap, so concurrent first callers don't repeat the probe.

| Field (in `capabilities`) | Commands gated |
|---------------------------|----------------|
| `sumReadCmd` | 0xF080 → 0xF084 (Ex2, TC3) → 0xF083 (Ex) → individual Read |
| `sumReadWriteState` | 0xF082 (batch handle acquire) → one GetHandleByName per name |
| `sumWriteState` | 0xF081 → individual Write |
| `sumAddNotifState` | 0xF085 → individual AddDeviceNotification (with mode downgrade) |
| `sumDeleteNotifState` | 0xF086 → individual DeleteDeviceNotification |
| `chunkedDownloadSupported`, `chunkedDownloadChecked` | offset-based chunked uploads (for `LoadSymbolsSlow` / `LoadSymbolList`) |

Per-command separation is load-bearing: a TC2 PLC supports SumRead via 0xF083 but does NOT support SumAddDeviceNotification (0xF085). A single shared flag would block the fallback for notifications.

Capability state lives on the `Client`, so each new connection starts fresh. On Reload (online-change AutoReload path) the state is preserved — the PLC's command surface did not change, only its symbol table did.

### SumRead — four-tier fallback

```text
SumRead (0xF080)  →  SumReadEx2 (0xF084)  →  SumReadEx (0xF083)  →  Individual Read
```

0xF080 goes first: it is faster, and the online-change counter carried with every
`ReadMultipleSymbols` covers what Ex adds. Its reply is `[N × error(4)][data]`, parsed by
`parseSumReadPlainResponse`; 0xF084 and 0xF083 return `[N × (error(4), length(4))][data]`,
parsed by `parseSumReadResponse`.

### SumWrite — single fallback

```text
SumWrite (0xF081)  →  Individual Write
```

Writes are not idempotent. Fallback fires ONLY on "not supported" return codes — never on transient errors, since the PLC may have partially applied the batch.

### SumAddDeviceNotification — single fallback with mode downgrade

```text
SumAddDeviceNotification (0xF085)  →  Individual AddDeviceNotification
```

The fallback path automatically downgrades v2 transmission modes to v1 (see [Transmission Mode Downgrade](#transmission-mode-downgrade)) because TC2 silently ignores v2 modes.

### SumDeleteDeviceNotification — single fallback

```text
SumDeleteDeviceNotification (0xF086)  →  Individual DeleteDeviceNotification
```

### Unsupported-error detection

Fallback triggers when the PLC returns one of:
- `0x0701` — DeviceServiceNotSupported
- `0x0008` — UnknownCommandID
- `0x000B` — UnknownAdsCommand

All other return codes propagate to the caller.

---

## Transmission Mode Downgrade

When the notification fallback path is active (typically TC2), v2 modes are silently ignored by the PLC. The library detects this case and downgrades:

| Requested mode | Downgraded to |
|----------------|---------------|
| `ServerOnChange2` (6) | `ServerOnChange` (4) |
| `ServerCycle2` (5)    | `ServerCycle` (3)    |
| All others            | Unchanged            |

Downgrade only applies in the fallback path. When 0xF085 succeeds (TC3), the original mode is sent unchanged.

---

## Symbol Discovery

### Modes

| Mode | API | What's downloaded | Capabilities |
|------|-----|-------------------|--------------|
| None (default) | `Connect()` | Nothing | On-demand reads/writes only |
| Symbol list | `LoadSymbolList(cfg)` | Symbol table (0xF00B) | Browse top-level names |
| Datatypes | `LoadDataTypes(cfg)` | Datatype table (0xF00E) | Struct child expansion |
| Full | `LoadSymbols()` | Both tables | Everything |
| Full chunked | `LoadSymbolsSlow(cfg)` | Both tables, in chunks | Everything, PLC-friendly |

### Chunked downloads

`LoadSymbolsSlow` and `LoadSymbolList` download data in configurable chunks with delays between them, to minimize PLC real-time impact:

```go
sess.LoadSymbolsSlow(ads.SlowDiscoveryConfig{
    ChunkSize:  4096,                  // bytes per chunk (default: 4096)
    ChunkDelay: 100 * time.Millisecond, // delay between chunks (default: 100ms)
})
```

Falls back to a single-request download if the PLC doesn't support offset-based chunked reads (gated by `chunkedDownloadSupported` in the `capabilities` struct).

### On-demand resolution

When discovery mode is None, `GetSymbol(name)` and the `ReadFromSymbol`/`WriteToSymbol` path resolve symbols lazily via `GetSymbolInfoByName` + `GetHandleByName` and add them to `cache.onDemandSymbols`. On reconnect, only on-demand symbols are re-resolved (graceful skip on missing — see [Reconnection](#reconnection)).

### Symbol handles

Handles are acquired lazily via `GroupSymbolHandleByName` (0xF003), or in batches of up to 256 with 0xF082 (`prefetchHandles`), and cached on `Symbol.Handle`. Released on `Close()` or on online-change AutoReload.

### Symbol version

Read via `GroupSymbolVersion` (0xF008). Returns a `uint8` that changes on a full download (and on a TwinCAT 2 runtime restart), not on an online change; see [Online changes](#online-changes). Used for explicit version polling (`CheckSymbolVersion`, `RefreshSymbols`).

### Internal symbol-name normalisation

All internal cache keys are lowercased. PLC-supplied capitalisation is preserved in returned `Symbol`/`SymbolView` fields for readability, but lookups are case-insensitive. This avoids cache misses from capitalisation mismatch.

---

## Online-Change Handling

The internals behind [Online changes](#online-changes): what happens when a request or sample shows that the symbol table changed underneath the session.

### Strategies

Configured via `WithSymbolVersionStrategy(s)`:

| Strategy | Constant | Behaviour |
|----------|----------|-----------|
| AutoReload (default) | `SymbolVersionAutoReload` | flag samples stale, bump the epoch, drop every handle, compare the symbols in use and re-subscribe only those that changed; after three failed checks (1, 2, 4 s) reload everything; then `OnReconnect`. Capped by the reload window |
| Close | `SymbolVersionClose` | Fire `onDisconnect` then `Session.Close()`; Session enters terminal Closed state and cannot be reused |
| Ignore | `SymbolVersionIgnore` | Surface the PLC error verbatim; `markAllHandlesStale` flags affected handles so the next notification sample carries `Stale=&StaleInfo{Reason: ...}` (one-shot) |

### Detection set

Six return codes trigger the dispatcher:

| Code | Constant | Why |
|------|----------|-----|
| 0x711 | `ReturnCodeDeviceSymbolVersionInvalid` | Beckhoff: "online change. Create a new handle." |
| 0x710 | `ReturnCodeDeviceSymbolNoFound` | Symbol gone after online change |
| 0x703 | `ReturnCodeDeviceInvalidOffset` | TC3 surfaces this on cached handle post-delete |
| 0x722 | `ReturnCodeDeviceSymbolNotActive` | Beckhoff: "Release the handle and try again." |
| 0x714 | `ReturnCodeDeviceNotifyHandleInvalid` | Subscription handle invalidated |
| 0x705 | `ReturnCodeDeviceInvalidSize` | Cached `Symbol.Length` disagrees with PLC (e.g. INT↔LREAL toggle) |

### Dispatch points

`Session.handleStaleDetection(ctx, rc)` fires from:
- `ReadFromSymbol` / `WriteToSymbol` (and the `ReadMultipleSymbols` / `WriteMultipleSymbols` Sum paths)
- `AddSymbolNotifications`
- The notification listener, on receipt of a 0-byte terminal sample (PLC sends this when a subscribed handle is invalidated)
- `readFromSymbolRetry`, when the payload length differs from the cached `Symbol.Length`
- the heartbeat sample, when its symbol-version byte changes
- the version item every `ReadMultipleSymbols` carries

### Rate limit

The shell keeps a sliding window of reloads (`reloadCap`). Configured via `WithMaxSymbolVersionReloadAttempts(n)` (default 3) and `WithSymbolVersionReloadWindow(d)` (default 60s). When the cap is exceeded, AutoReload degrades to Ignore: handles are marked stale, the version callback gets `ReasonReloadCapExhausted`, and the session stays up.

### Update semantics for affected samples

On detection, `Update.Stale` is set to a non-nil `*StaleInfo{Reason: ...}` carrying the typed `Reason` enum value. This is one-shot (consumed via `consumeStaleFlag(handle)` on next read). Callers should treat the value as suspect and re-resolve.

### Callback hook

`WithOnSymbolVersionChanged(fn func(Reason))` registers a callback, queued on the session's callbacks goroutine in order. Under AutoReload it fires once per reload, and with `ReasonReloadCapExhausted` when the cap is hit.

---

## Reconnection

Triggered by:
- a transport failure: the Client's drop callback posts `Drop` to the shell
- a silent link found by the subscription heartbeat probe (`TCPLinkSilent`, also `Drop`)
- an explicit `Session.Reconnect()` (`Cmd_Reconnect`; on a working link, `Restart`)

With `WithAutoReconnect(false)`, a drop moves the conn table to Disconnected and the caller
must call `Reconnect()`.

TCP keepalive: idle=3s, interval=2s, count=5 → detection within ~13 seconds.

### Public state

The conn table publishes a `SessionState` (an atomic, read without the shell):

| conn state | `SessionState` |
|---|---|
| (before the first Connect) | Constructed |
| Disconnected | Disconnected |
| Connecting, Restoring (first connect) | Connecting |
| Backoff, Cooldown, Connecting, Restoring (after a drop) | Reconnecting |
| Ready, Checking | Connected (Checking runs a stale-symbol check or AutoReload) |
| Closed | Closed |

`SessionStateReloading` is kept for compatibility and never reported.

The epoch counter goes up on each entry to Connected and on each symbol cache swap
(`bumpEpoch`).

### Two "down" signals (intentional)

- **`tx.disconnected`** (atomic.Bool, per Client): set by `closeClient` and `Client.Close`; a
  socket error releases pending requests through `markDropped`. `sendRequest` checks it on
  every send to fail fast.
- **`SessionState`**: the lifecycle as the conn table publishes it.

They differ on purpose: while Reconnecting, the new Client's transport is up so the
link can route and load symbols, but the session is not Connected yet.

### Backoff strategy

Stepped backoff with configurable tiers (`WithBackoff`). The attempt count resets on each successful reconnect; a connection that lasted under 60 s counts as a flap, and the flap count carries across cycles and picks the first wait (see [Diagnosing a dropped connection](#diagnosing-a-dropped-connection)).

**Default tiers (used when `WithBackoff` not provided):**

| Attempt | Delay | Rationale |
|---------|-------|-----------|
| 1–3 | 1s | Fast retry for network blips |
| 4–6 | 5s | Medium backoff |
| 7–10 | 15s | Slow tier for extended outages |
| 11+ | 30s | Cap to avoid overwhelming PLC |

Custom example:
```go
ads.WithBackoff(ads.BackoffConfig{
    InitialInterval: 500 * time.Millisecond,
    InitialAttempts: 5,
    MidInterval:     3 * time.Second,
    MidAttempts:     5,
    SlowInterval:    10 * time.Second,
    SlowAttempts:    5,
    MaxInterval:     60 * time.Second,
})
```

Total attempts bounded by `WithMaxReconnectAttempts(n)`. Reaching the cap closes the session and emits `EventReconnectGaveUp` (`CodeSessionReconnectExhausted`); `OnDisconnect` is not fired again.

### Reconnect sequence

1. **Drop.** Ready (or Checking) gets `Drop`, sets `Dropped`; with auto-reconnect the
   table goes to Backoff. Backoff's Entry closes the Client (`closeClient`) and tells
   subs to `Suspend`. The subs table unbinds every handle from the dispatch map; the
   handles move to the owed ledger.
2. **Backoff** waits the stepped delay, then → Connecting. When the attempts are spent it
   gives up → Closing.
3. **Connecting** runs the link table: Dialing → Routing (probe first, register if
   needed, ⇄ Redialing) → Loading (reload symbols by the prior discovery mode; → WaitingRun →
   Loading while the runtime is out of RUN) → Up.
   Loading asks subs to `Cmd_Release`: owed handles from the old connection are deleted
   on the new one, each once.
4. **Restoring.** Subs re-adds every wanted subscription on the new Client and reports
   `Settled` (or `Paused` when the runtime is out of RUN).
5. **Ready.** Public state Connected, epoch +1, `OnReconnect` fires.

Symbols missing after the reload are skipped with a warning unless
`WithStrictReconnect` is set.

### Event callbacks

```go
ads.WithOnDisconnect(func() { /* must not block */ })
ads.WithOnReconnect(func() { /* must not block */ })
```

Both predate `WithOnEvent`, which carries the same moments and more. They run in order on the
session's one callbacks goroutine; a full queue keeps only the latest connection state.

- `OnDisconnect` fires once per drop (`EventReconnecting`). Not fired after `Close()`.
- `OnReconnect` fires at the end of a successful reconnect after the epoch bump, and after an
  automatic symbol reload. Not fired if `Close()` happened during the reconnect.

### Smart route registration

Both `Connect()` and `Reconnect()` use a probe-first approach for route registration:

1. TCP connect + start goroutines.
2. **Probe:** send `GetSymbolVersion()` — a cheap ADS command.
3. Probe OK → route exists, skip credential registration.
4. Probe fails with a transport-level error (`ErrTransportClosed`, `io.EOF`,
   `syscall.ECONNRESET`) → the route step first waits until the router answers identify
   (`awaitRouterAwake`, up to 20 s), then redials and re-probes every 0.5 s for up to 30 s
   (link Routing ⇄ Redialing) before registering. This catches a PLC that reset the
   connection over a transient slot conflict (the previous TCP from the same source IP not
   yet released) rather than a missing route.
5. Probe fails with a non-transport error → register immediately
   (re-dial wouldn't help an ADS-level rejection).
6. After repeated probe failures (`probeFailures >= 3`), the library skips
   probing entirely and always registers (fallback).

`WithSkipRouteRegistration()` bypasses BOTH probe and AddRoute entirely
when callers manage the route lifecycle externally (pre-registered via
TC3 UI, or fronted by a local AMS router daemon).

`WithForceRouteRegistration()` bypasses probing — always registers with
credentials. Requires `WithRoute(...)`.

#### `ondrop` suppression during route steps

While a route step runs, the drop callback on the active `*Client` is off. A probe RST
would otherwise report a drop while the step itself is redialing. `redialForRoute` keeps
it off on the new Client; the route step re-arms it when it ends.

#### Route naming convention

Route names on the PLC are unique by `routeName` string. Two
registrations with the same name but different (NetID, Address)
parameters can produce duplicate-name entries that confuse PLC
routing resolution (silent ADS RPC timeout). Callers that change
source IP across runs (DHCP, wifi↔ethernet, container vs bare metal)
SHOULD make the route name unique per source IP (e.g.,
`go-ads-{source-ip}`). The integration test helper does this
automatically when `ADS_HOST_IP` is set.

> Security note: route credentials passed via `WithRoute` / `AddRemoteRoute` are transmitted in plaintext over UDP. Avoid hardcoding; load from env or secret store.

### Stale-handle retry (epoch-based)

`lifecycle.state.epoch` increments on each entry to Connected and in `bumpEpoch` (LoadSymbols, LoadSymbolList, RefreshSymbols, AutoReload, on-demand reload). Symbol handles acquired before an epoch bump may be invalid (PLC reassigns handles after program reload).

`ReadFromSymbol` and `ReadMultipleSymbols` capture the epoch before performing I/O. If the read fails and the epoch has changed, they retry once with fresh handles. Writes are never retried: a failed write may already be applied. Bounded recursion: each retry captures a new epoch and only retries again if *another* bump happened during the retry.

### Strict reconnect mode

Deprecated; see the CHANGELOG for v2.4.

By default, missing on-demand symbols after reconnect are skipped with a warning (e.g., after online change removed a variable). `WithStrictReconnect(maxAttempts)` changes this:

- A missing symbol fails the Loading step with `CodeSymbolGoneAfterReconnect`, and the conn
  table backs off and tries again; `WithMaxReconnectAttempts` bounds it.
- `maxAttempts` changes only the error text today; it does not close the session.
- The failure counter resets on Connected.

## Notification handle hygiene

The library keeps the PLC's notification-handle table from filling (Beckhoff/ADS #268).
The subs table owns every handle the session holds or owes.

### 1. Orphans

A sample whose handle is not in the dispatch map is an orphan, for example a handle a
crashed process left behind. Dispatch reports it to the subs table (`reportOrphan`),
at most once per 5 s per handle (`orphanReportEvery`, `orphanSeenMax` bound the memory).
The subs table deletes it unless it holds that handle.

### 2. Owed handles

On a drop the live handles move to the owed ledger, not away. The next
connection deletes them before re-adding (`Cmd_Release`). While a delete is in flight its
handles sit in `releasing`, so a restore that races it cannot delete them twice.

### 3. Close

Close puts the subs table in Closing: it deletes everything it holds and owes within
`closeSubsGrace`. What it could not delete in that budget is released by
`releasePLCResources` before the socket closes.

### Best-effort cleanup success codes

`isBestEffortDeleteSuccess(code)` returns true for:

| Code | Name | Meaning |
|------|------|---------|
| `0x000` | `NoErrors` | Actually deleted |
| `0x714` | `NotifyHandleInvalid` | Handle already gone PLC-side (route-idle, PLC reboot, prior cleanup) |
| `0x715` | `DeviceClientUnknown` | PLC dropped our client identity entirely (typical after TCP reset / reconnect); handles went with it |

Treating `0x715` as cleanup-success is a deliberate divergence from
Beckhoff's official AdsLib (which does not). The library's reconnect
path hits `0x715` routinely when PLC clears the just-severed-TCP's
endpoint; treating it as failure produces misleading WARN spam during
normal recovery with no functional benefit (the handle is gone either
way).

Symbol handles, which reads, writes and subscriptions use, go back to the PLC in sum writes of
up to 256 when a session closes or the symbol table is replaced. A TwinCAT 2.10 system refuses
handle releases inside a sum command, so there they go one by one. Beckhoff requires TwinCAT 2.11
build 1550 for releasing handles in a sum command.

A PLC hands out handles from a pool that grows on demand. After a restart, the pool holds about
2000 handles on TwinCAT 3 and 8343 on TwinCAT 2. A batch that runs past it is partly refused while
the pool grows: 0x716, or 0x710 "symbol not found" on a CX7000. The library asks for the refused
names again in one batch. The PLC logs each refusal in its event log ("AdsParseSymbol no more
handles!"), once per growth step until the next restart. Beckhoff recommends at most 550
notifications per device, far below the pool.


---

## Session behaviour

What the session does in the situations below, and what was measured on PLCs to decide it.

### Target discovery — connecting without an AmsNetId

A wrong or absent NetID is the most common ADS misconfiguration, and the hardest
to recognise: the router accepts the TCP socket and then silently drops every
request, which looks nothing like an addressing mistake. So the address is
optional — omit `AMS` and the device is asked for it.

```go
// No AMS field at all: NetID and AMS port both come from the device.
sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"},
    ads.WithRoute("my-route", "Administrator", "1"),
)
```

The probe is the AMS router's identify service — UDP on the route-registration
port (48899), service id 1. It **registers nothing, needs no route and no
credentials**, and it answers before any route exists, which is what makes it
usable to bootstrap a connection rather than only to inspect one. Verified
against TwinCAT 2.10 (CX), TwinCAT 3.1.4024 (CX) and TwinCAT 3.1.4026 on TC/RTOS,
all three answering a request that carries a zero source NetID — so discovery
needs no local configuration either.

What you get, logged at Info so an operator learns the device's identity from one
line even when they supplied nothing:

```
INFO discovered the target's AMS address code=ams.target.discovered host=192.168.1.100
     netID=5.1.2.3.1.1 hostName=CX-123456 twinCAT=3.1.4024
```

A cold bootstrap against a PLC with an empty route table and a fresh boot took about
1 s end to end, and logs these codes in order: `ams.target.discovered`, then the failed
route probe, `ams.route.registering`, `ams.route.registered`, and the connection.

Two deliberate refusals:

- **The AMS port is inferred from the reported TwinCAT version, never guessed.**
  If a device reports no version, `NewSession` fails and tells you to set
  `AMS.Port` explicitly rather than planting 851 and addressing a runtime that may
  not exist. Multi-runtime projects (811, 852, …) must set it anyway — the
  inferred port is logged so that is visible.
- **The response is the identity of the router answering at that IP**, not "the
  NetID of the PLC behind it". On an embedded target (a CX, where router and
  runtime are the same device) those coincide. On an engineering PC or a gateway
  fronting other PLCs it is that machine's NetID and the PLC you want is an entry
  in its route table. Nothing in the response distinguishes the two, so nothing
  here pretends to.

Without credentials and without a route, `Connect` fails and says why in the error
itself:

the error matches `ErrRouteNotServed` (`ams.route.not_served`), and its hint lists the
causes: no route on the PLC for the source NetID, a target NetID that does not exist on
this PLC, rejected route credentials, an AMS port with no running runtime, or another
client on this host IP holding the router's single per-host TCP slot.

Use `WithTargetCheck` to verify a NetID you *did* supply against the device — see
the `WithTargetCheck` doc.

#### Routes are matched by NetID, not by name

A route entry on the PLC authorises a **source AmsNetId** (and the IP it comes
from). The name is a PLC-side label, so it is needed only to *create* a route —
never to use one that already exists:

```go
// Already-provisioned device: no NetID, no route name, no credentials.
sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"})
```

Consequences worth knowing, all measured on TwinCAT 2.10 and TwinCAT 3.1.4024:

- **Passing a different route name does not create a second entry.** With a route
  already present for your NetID the probe succeeds and registration is skipped —
  logged with `ams.route.exists`. Duplicate entries
  are one of the ways these devices go mute, so this matters more than it looks.
- **What must line up is your source NetID.** Without `WithLocalAMS` the library
  derives it from the host IP, so a pre-registered route has to have been created
  for *that* NetID. If it was not, the PLC resets the connection and the error names
  it: `no route is registered on the PLC for our NetID (…)`.
- **A single failed probe is not taken as proof a route is missing**: it is re-probed on
  fresh connections for up to 30 s before falling back to registration, because the first transport attempt
  after a PLC boot is unreliable (observed on TC2).

Cold bootstrap timings against an empty route table, for reference: ~1.0s on
TwinCAT 3.1.4024, ~1.2s on TwinCAT 2.10 (including the retry above).

#### If UDP 48899 is blocked

The identify service and route registration share that port, so a firewall in front
of it removes both — while ordinary ADS traffic, which is TCP 48898 only, keeps
working. Measured behaviour:

| capability | UDP 48899 blocked |
|---|---|
| NetID / port discovery | unavailable — pass `AMS` explicitly |
| route registration | unavailable — pre-register the route on the PLC, or pass `WithSkipRouteRegistration()` |
| `WithTargetCheck` verification | skipped, never fatal (see below) |
| reads, writes, notifications | unaffected |

Discovery fails fast rather than handing back a session that would silently drop
every request — three attempts inside a 3s budget, then `NewSession` returns:

an error with `CodeTargetDiscoveryFailed` that wraps "set remote.AMS if the device does
not answer the identify service: identify …: no answer after 3 attempts".

Verification is different on purpose: **an unanswered probe is never a failure, in
any `TargetCheck` mode.** A Windows TwinCAT host was observed serving ADS on TCP
with UDP 48899 firewalled off, and refusing those sessions over a check that could
not run would trade a real capability for a diagnostic. Only a definite mismatch is
reported. The skip is logged at Info, so silence never reads as "verified".

### Runtime state: CONFIG vs RUN

A TwinCAT system in configuration mode has no runtime port. Every request to it
comes back with AMS error `0x06` (target port not found) — measured on TC3.1.4024 —
while the **system service** on port 10000 stays up and answers `ADSState=15`
(CONFIG). So the state can be asked for, just not of the runtime.

The session polls it (every 5 s by default, `WithRuntimeStateWatch`; one small request
over the connection it already has) and behaves accordingly:

| | Behaviour |
|---|---|
| `Connect` | **Succeeds.** The session is usable and waits; there is simply no runtime to talk to yet |
| `LoadSymbols` | **Refuses**, with an error wrapping `ErrRuntimeNotRunning` that names the ADS state |
| `AddSymbolNotification(s)` | **Accepts and waits**: each item reports `ErrRuntimeNotRunning` with the ADS state, stays requested, and is added when RUN returns |
| `IsClosed()` | Stays `false` — nothing is wrong |
| Back in RUN | The poll notices and the same calls start working, with no reconnect and no rebuild |

```go
if _, err := sess.AddSymbolNotification(ctx, "MAIN.x", 0, 0, ads.TransModeServerOnChange, ch); errors.Is(err, ads.ErrRuntimeNotRunning) {
    // Not a failure: the PLC is in CONFIG. The subscription stays requested
    // and starts delivering when the runtime returns to RUN.
    log.Printf("PLC not running: %v", err)
}
```

Note the transition is usually CONFIG → STOP → RUN with a few seconds between, so
gate on "is it RUN", not "is it CONFIG": the runtime port exists during STOP but is
not executing.

The gate only ever fires on a positive reading. A device that does not serve the
system service port behaves exactly as before, and the poll gives up after five
refused reads in a row; a timeout does not count.

### Online changes

An online change keeps the connection up and, measured on TwinCAT 2 and 3, never moves the symbol version. A variable can change type or move in memory; its handle follows it, but a value decoded with the old type is wrong without any error. For example, a DINT that became an INT still answers with four bytes, two of them left over.

The session watches the PLC's online-change counter from the moment it connects, also when it only polls:

| PLC | Counter |
|---|---|
| TwinCAT 3 | `TwinCAT_SystemInfoVarList._AppInfo.OnlineChangeCnt` |
| TwinCAT 2 | `.SYSTEMINFO.ONLINECHANGECOUNT`, present when the project uses TcSystem.lib |

When the counter moves:

1. `WithOnSymbolVersionChanged` fires with `ReasonOnlineChange`.
2. Until the check below is done, every notification sample carries `Update.Stale` with `ReasonOnlineChange`, and `ReadFromSymbol`, `ReadMultipleSymbols`, `WriteToSymbol` and `WriteMultipleSymbols` wait.
3. The symbols in use (subscribed, or read before) are compared with what the PLC has now: type, size, address and the type definitions. Only the ones that differ are dropped from the cache and re-subscribed; the others keep running.
4. The check runs a second time one second later, because TwinCAT 2 moves the counter before it rewrites its symbol table.

The wait lasts about one second on each online change. Every `ReadMultipleSymbols` also carries the counter and the symbol version as two extra items, so a poll never returns values read before an online change was noticed, nor, under the default `SymbolVersionAutoReload`, before a full download was. On the lab PLCs this costs under half a millisecond per poll.

A symbol version change (a full download, and on TwinCAT 2 a runtime restart) runs the same comparison under the default `SymbolVersionAutoReload`. Every symbol handle is dropped at once and taken again on next use. Only subscriptions whose symbol changed are re-subscribed; the others keep delivering. A session that resolves symbols on demand uploads no symbol table for this. If the PLC is not in RUN, the check waits for RUN. A check the PLC does not answer is tried again after 1, 2 and 4 seconds. After that, all symbols are reloaded the way the session first loaded them, and everything is re-subscribed.

A PLC without either counter (TwinCAT 2 without TcSystem.lib) gets one Warn per session, and the symbols in use are checked every minute instead. Between two checks, a type change can deliver wrong values. Load such changes with a full download, or add TcSystem.lib to the project.

### Diagnosing a dropped connection

A TCP drop has two very different meanings, and they used to look identical — both surfaced as
`ErrTransportClosed` with a hint naming the route. The session now classifies them by whether the
connection ever carried an AMS frame, and reports the verdict in the log for every drop, and as a
sentinel on the error `Connect` returns:

| Verdict | Sentinel | What it means | Where to look |
|---|---|---|---|
| Never served | `ErrRouteNotServed` | The connection was dropped without carrying a single frame | Route for our NetID, target NetID, credentials, AMS port, or another client on this host IP holding the router's single per-host TCP slot |
| Established drop | `ErrEstablishedDropped` | The connection had been delivering frames and was then dropped | Not the route — it was demonstrably being served. Eviction by another client on this IP, a runtime restart, or the network path |

```go
if err := sess.Connect(ctx); err != nil {
    switch {
    case errors.Is(err, ads.ErrEstablishedDropped):
        // the route worked a frame ago; do not go hunting route tables
    case errors.Is(err, ads.ErrRouteNotServed):
        // addressing or route problem
    }
}
```

**Scope of the sentinels:** they are attached to the error `Connect` returns when the transport
drops during a connect. A drop on an already-running session is handled by the reconnect
machinery and does not surface an error to the caller — RPCs issued in that window still fail
with `ErrTransportClosed`, and the verdict for that drop is in the log line below.

Both log lines carry `localPort`, `framesPrimary`, `framesPeer` and `uptime` at INFO, so a drop
can be correlated against a packet capture after the fact. Note `framesPeer`: on a device that
answers only on the connection it opens to us (see [Peer-route devices](#peer-route-devices)), the primary socket
carries no frames at all, so the verdict counts frames on either socket.

A connection that keeps dropping is throttled across reconnect cycles, not just within one:
anything that fails to stay up for 60s counts as a flap and escalates through the
`WithBackoff` tiers, up to `MaxInterval` (30s by default). Lower `MaxInterval` if stream
continuity during a flapping episode matters more than sparing the PLC's socket table.

### Peer-route devices

Some devices treat their route to this host as a *peer* route: they accept our TCP
connection, process our requests, and then send every response over a connection
**they** open to us on 48898. Measured on TC3.1.4026 (TC/RTOS); TC2 2.10 and
TC3.1.4024 answer on our connection instead. A client that cannot accept the
inbound connection sees every request time out, and Beckhoff's own Linux AdsLib
never listens, so it cannot talk to such a device at all.

Nothing needs configuring: when a Connect proves the device is otherwise silent,
the session binds the AMS port, discovers the device is answering there, and
carries on — announced at `WARN`, because a device in this state is worth an
operator's attention. `WithAmsPeerListen(port)` picks a different port;
`WithoutAmsPeerFallback()` refuses to bind at all, for hosts where a local TwinCAT
router owns 48898.

The fact is remembered per process, keyed by host and port: learning it costs a
probe timeout plus the route-activation budget (~18s), and every later session to
the same device skips straight to listening (~1s) and registers no route it does
not need.

### Subscriptions that stop silently

Restarting a TwinCAT runtime, or toggling CONFIG and back, kills every notification
a client holds **without anything observable happening**: measured on TC3.1.4024
across CONFIG → RUN with no program change, three runs including a fully passive
listener, the TCP connection survives, the symbol version is unchanged, ADS state
reads back identical, no error and no terminal sample arrives — and the
subscriptions never deliver again. 210 samples, then silence.

Silence alone proves nothing either, because an on-change subscription on a
constant symbol is legitimately silent forever. So the session keeps one internal
CYCLIC subscription on the symbol-version group: TwinCAT pushes those on a timer
regardless of change, which makes *its* silence conclusive. On that same transition
the beat and the caller's samples stop in the same second.

Missing five intervals (default 2s each) means the subscriptions are treated as
dead and re-established from the stored configs — no polling, no caller
involvement, and the PLC does the sending. Cost: one notification handle and one
byte per interval. Silence is counted in ticks of a monotonic ticker, so a
wall-clock step (an RTC-less box syncing NTP, a resumed VM) cannot fake it.

Recovery backs off as it fails, and while the runtime is known to be out of RUN
it waits without attempting anything; the subscriptions stay requested
throughout. A re-subscribe the PLC accepts but drops again within two
windows counts as failed too. See
[PERFORMANCE.md](PERFORMANCE.md#what-the-session-detects)
for what else is detected and what is not.

A TwinCAT CE 2.10 PLC drops every subscription of a client when it cannot send to
it for a moment, for example during a short Wi-Fi drop: with 200 subscriptions at
100 ms a 2 s stall is enough. The connection stays up and reads keep working, but
no notification arrives again until the subscriptions are added anew. The PLC
answers the deletes of the old handles with `0x715` (client not registered), and
the session then re-adds every subscription, and logs that the PLC dropped the
client. The gap is the heartbeat's detection time plus about a
second. A TwinCAT 2.11 PLC and TwinCAT 3 PLCs held a 10 s stall and sent the
backlog afterwards. Use a wired link to such a PLC, or poll, if the gap matters.
See [PROTOCOL.md](PROTOCOL.md#send-stall-on-twincat-ce-210).

Delivery to the caller's channel never blocks (see [Goroutines](#goroutines)); size the buffer for the sample rate.

**Sizing your channel buffer:**

```go
// Small buffer — fine for low-frequency or on-change notifications
ch := make(chan *ads.Update, 64)

// Large buffer — recommended for high-frequency cyclic notifications
// (e.g. 100 symbols × 10ms cycle = 10,000 notifications/sec)
ch := make(chan *ads.Update, 4096)
```

If the log shows `CodeNotifConsumerSlow` ("the caller's update channel is full; samples dropped"), either:
1. Increase the channel buffer size
2. Consume notifications faster (dedicated drain goroutine)
3. Reduce the notification cycle time on the PLC side

### One Session per source IP per PLC

TwinCAT PLCs enforce a **single active TCP connection per source IP** on their ADS server (TCP/48898). This is a server-side constraint outside the library's control. Documented in [Beckhoff/ADS#49](https://github.com/Beckhoff/ADS/issues/49), [Beckhoff/ADS#72](https://github.com/Beckhoff/ADS/issues/72), [jisotalo/ads-client#47](https://github.com/jisotalo/ads-client/issues/47).

What this means concretely:

- ✅ **One process, one Session to one PLC** — supported, the normal case.
- ✅ **One process, multiple Sessions to *different* PLCs** — supported (each PLC sees one client).
- ❌ **Multiple Sessions to the *same* PLC from the same host IP** — second Session's TCP gets reset; if it sends `AddRoute` UDP, the first Session's existing TCP also gets closed by the PLC. This holds regardless of distinct AMS NetIDs, distinct AMS ports, distinct route names, or whether routes are pre-registered.
- ❌ **Multiple processes on the same host, each opening a Session to the same PLC** — same constraint; whichever process connects last wins.

Workarounds for multi-process / multi-Session-same-PLC:

1. **Distinct source IPs.** Deploy each process behind its own network namespace / container with bridge networking, so each has a unique IP from the PLC's perspective.
2. **`WithLocalBindIP(ip)`** if the host has multiple NICs or IP aliases — pin each Session to a distinct local IP. Requires admin-configured network setup.
3. **Local AMS router daemon** (Beckhoff's recommended pattern) — run [`Beckhoff.TwinCAT.Ads.TcpRouter`](https://www.nuget.org/packages/Beckhoff.TwinCAT.Ads.TcpRouter) or the open-source [AmsRouterDaemon](https://github.com/Beckhoff/ADS) on the host; client processes connect to `127.0.0.1:48898` and the daemon multiplexes a single connection to the PLC. The library does not bundle a router — it is a separate sidecar.


---

## Option notes


All options compose; none excludes another. Each option's godoc is the user reference.

- `WithBackoff(cfg)` shares its `BackoffConfig` validator with the
  caller-side `Validate()` method — invalid configs are rejected at
  option-application time with a Warn log; the default is kept.
- `WithStrictReconnect(maxAttempts)` only affects on-demand symbols
  (resolved via `GetSymbol` before reconnect). Symbols loaded via
  `LoadSymbols(Slow)` are not in scope.
- `WithSymbolVersionStrategy(SymbolVersionAutoReload)` gates the
  sliding-window cap (`WithMaxSymbolVersionReloadAttempts`,
  `WithSymbolVersionReloadWindow`) — these options are no-ops under
  `Close` or `Ignore` strategies.
- `WithLocalAMS(AMSAddress{Port:0})` keeps the default random AMS port
  (each Session = distinct AMS source identity per process). Pass a
  non-zero `Port` only when the deployment needs a stable AMS port
  (firewalled environments with port allow-lists, PLC-side route
  table pinning by exact port).
- `WithLocalBindIP(ip)` is parsed and validated at option time; invalid
  IPs log a Warn and keep the previous setting (OS default if none). The
  parsed `net.IP` is reused for every dial — no per-dial parse cost.
- `WithSkipRouteRegistration()` is an explicit alternative to omitting
  `WithRoute(...)`. Useful when an options chain is built uniformly
  for many Sessions and only one needs to opt out.

---

## Development

### Prerequisites

- Go 1.26+
- [golangci-lint](https://golangci-lint.run/docs/welcome/install/) v2.15.0, the version CI pins
- [gremlins](https://github.com/go-gremlins/gremlins), for `make mutation` only

### Before pushing

Run all checks locally — this mirrors what CI does on every PR:

```bash
make all        # format, lint, vet, test
```

Or run individual targets:

```bash
make fmt        # format code (gofumpt + gci, from .golangci.yml)
make lint       # run golangci-lint, including the integration-tagged files
make vet        # run go vet with no tags, integration and symbol_version_hardware
make test       # run tests
make test-race  # run tests with race detector
make test-cover # run tests with coverage report
make build      # build all packages
make mutation   # mutation-test the lines changed since main (BASE=<commit> to change)
```

### Lint policy

`.golangci.yml` is strict: govet with all analyzers, all staticcheck checks, gosec,
noctx, nilerr, revive rules and more. A pull request needs `0 issues`. A `//nolint`
must name the linter and say why (nolintlint checks this).

One linter is switched off, with the reason in the config: errname, which would rename
the exported `ReturnCode*` values and break every caller that names one.

### Rules the tests check

Some rules are tests, so `make test` fails when code breaks them:

| Test | Rule |
|------|------|
| `TestCommentBlocksAtMostTwoLines` | Comments are at most 2 lines; doc comments on exported API at most 4. Older files keep a per-file count in `testdata/comment_blocks.txt` that may only go down. Make the code say it before writing a longer comment. |
| `TestNoWallClockArithmetic` | Durations use the monotonic clock. |
| `TestRequirementsTrace` | Every requirement names tests that exist (skipped where the requirements list is not checked out). |
| `TestFSMTablesMatchDoc` | The state tables in this file match `connTable`, `linkTable` and `subsTable`. |
| `TestErrorCatalogueMatchesDoc` | `ERRORS.md` matches the error-code catalog. |

Generated files are rewritten with a flag, and the diff shows what changed:

```bash
go test -run TestFSMTablesMatchDoc -update-fsm .                        # state tables in this file
go test -run ErrorCatalogue -update-errors .                            # ERRORS.md
go test -run TestCommentBlocks -update-comment-baseline .               # lower the comment baseline
```

### Fuzz tests

`FuzzSubsMachine` and `FuzzConnMachine` drive the subs and conn tables with random legal
event sequences, then let a healthy PLC answer; the table must answer every caller and end
converged or ready. The seed corpus runs with `make test`; to search further:

```bash
go test -run '^$' -fuzz '^FuzzSubsMachine$' -fuzztime 5m .
go test -run '^$' -fuzz '^FuzzConnMachine$' -fuzztime 5m .
```

A failing input lands in `testdata/fuzz/<name>/` and runs with every `go test` after.

### Mutation tests

`make mutation` runs [gremlins](https://github.com/go-gremlins/gremlins) on the lines
changed since a base commit. Each mutant runs the whole test suite (about 100 s), so
a run over the whole package takes hours; the changed lines of a pull request take
minutes. The script works in a fresh clone, because gremlins copies the directory
once per worker. Results go to `mutation-<commit>.json`.

### Network requirements

| Port | Protocol | Direction | Purpose | Configurable |
|------|----------|-----------|---------|--------------|
| 48898 | TCP | Client → PLC | ADS data (commands, responses, notifications) | Yes (`AMSEndpoint.Port`) |
| 48899 | UDP | Client → PLC | AMS route registration (`WithRoute`) and identify | Yes (`AMSEndpoint.RouterPort`, for NAT) |

Both ports must be open in firewalls between the client and PLC. If only TCP 48898 is open,
ADS works with pre-existing routes but `WithRoute` cannot register new ones.

### Docker / Container deployment

Only route credentials are needed — `WithHostIP` and `ADS_LOCAL_AMS` are optional:

```go
target, _ := ads.NewAMSAddress(targetAMS, 851)
sess, _ := ads.NewSession(ctx, ads.AMSEndpoint{IP: plcIP, Port: 48898, AMS: target},
    ads.WithRoute("my-route", "Administrator", "password"),
)
sess.Connect(ctx)
```

The PLC stores the UDP source IP (post-NAT) for the route, not the `computerName` from the
packet. Auto-derived NetID from the container IP works because ADS uses the existing TCP
connection for all communication including notifications.

> **Note:** Tested with TwinCAT 3 via Colima on macOS. More extensive testing across
> TwinCAT versions and container runtimes is ongoing. See [PROTOCOL.md](PROTOCOL.md#routes-and-reply-delivery).

### Integration tests

Integration tests require a real Beckhoff PLC on the network. They are gated behind a build tag and skipped by default.

**Environment file format** (`.env.integration.XXX`):

```bash
## Required
ADS_PLC_IP=192.168.0.1          # PLC IP address
ADS_TARGET_AMS=5.0.0.1.1.1      # PLC AMS NetID
ADS_TARGET_PORT=851              # AMS port (851 for TC3, 801 for TC2)

## Optional — auto-derived if omitted
ADS_LOCAL_AMS=192.168.0.100.1.1 # Local AMS NetID (default: auto from local IP)
ADS_HOST_IP=192.168.0.100       # IP the PLC uses to reach us

## Optional — for auto-creating AMS route
ADS_ROUTE_USER=Administrator     # PLC admin username
ADS_ROUTE_PASS=1                 # PLC admin password

## Optional — test-specific symbol names
ADS_WRITE_BOOL=GVL_WriteTest.bWriteBool
ADS_READ_COUNTER=GVL_ProcessData.nMasterCycleCounter
```

**Running integration tests:**

```bash
# Source env and run all integration tests against a PLC
set -a && source .env.integration && set +a
go test -tags integration -v -timeout 60s

# Run a specific test
go test -tags integration -run TestIntegrationConnect -v -timeout 30s
```

**Symbol browse test** (`TestBrowseAllSymbols` in `sym_integration_test.go`) — connects to a PLC, loads all symbols slowly (chunked reads with delays to avoid disrupting real-time tasks), and writes a `.var` file documenting every symbol:

```bash
set -a && source .env.integration && set +a
go test -tags integration -run TestBrowseAllSymbols -v -timeout 60s
# → writes plc_192_168_0_1.var (filename derived from ADS_PLC_IP)
```

The `.var` files list all symbols with name, datatype, size, index group, offset, and comment.

### CI

CI runs on pull requests to `main` with 4 parallel jobs: lint, test (with coverage), test-race, and build (which also runs `go vet` with every build tag). All must pass before merging. Mutation tests and hardware tests do not run in CI.
