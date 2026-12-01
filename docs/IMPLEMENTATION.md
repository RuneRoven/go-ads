# go-ads Implementation Details

Library-specific implementation details, fallback strategies, and API reference for the go-ads library. For protocol-level documentation, see [PROTOCOL.md](PROTOCOL.md).

This document is the source-of-truth for architectural detail. godoc comments stay short and point here; this file holds the longer explanation. Historical behavioral specs for the v2.0 → v2.2 redesign live in [`docs/archive/specs/`](archive/specs/) — kept for design-rationale reference, not maintained for v2.2.1+.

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
- [Multi-Session on the same host (limitation)](#multi-session-on-the-same-host-limitation)
- [API Reference](#api-reference)
- [Connection Lifecycle](#connection-lifecycle)
- [Data Types](#data-types)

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
  `Suspend`, `Cmd_Release`, ...) and reads only the subs state.
- **Requests are not queued across a reconnect.** Outside Ready a request fails with
  `ErrDisconnected`. Only subscriptions are replayed.

### File layout

Files are grouped by prefix.

| Prefix | Area |
|---|---|
| `wire_` | AMS/TCP framing, the raw `Client` and its capabilities, simple and sum commands, transport |
| `conn_` | conn and link tables, their shell glue, route registration and redial, identify |
| `session_` | `Session`, options, shell loop, steps, public state, events, callbacks |
| `subs_` | subscriptions: API, table, ledger, shell glue, task cycles |
| `notif_` | notification dispatch and the notification manager |
| `sym_` | symbol cache, discovery, codec, access, browse, online change |
| `health_` | diagnostics, delivery rate, router memory, runtime state, task monitor, watchdog |
| `error.go`, `errcodes.go` | sentinels and the error catalog ([ERRORS.md](../ERRORS.md)) |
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
- **Never hold `notifications.lock` and `cache.lock` together.** Take `cache.lock`, release it, then take `notifications.lock`. The dispatch path in `notif_client.go` shows the pattern.
- **No lock across a network request**, except `plcTasksMu` (see the table).

### Lock order

The arrows show which lock may be taken while another is held. The left one comes first.

```
handleOrder.mu → cache.lock
handleOrder.mu → notifications.lock    (consumeStaleFlag, handleStaleDetection)
handleOrder.mu → onlineChange.mu       (onlineChangeChecking)
```

All other locks are leaves: nothing else is taken while one is held.

| Lock | Guards | Rule |
|---|---|---|
| `notifications.lock` | `activeNotifications` (the dispatch map), `rates`, `notificationChannel` | Every sample takes it to look up its handle; hold it briefly. The shell writes the dispatch map; Close's fallback is the one other writer. |
| `handleOrder.mu` | one handle's `lastStamp` | Held while a sample is checked, parsed and sent. The send never blocks: `deliverNotification` uses `select` with `default`. |
| `cache.lock` | `symbols`, `datatypes`, `missingTypes`, symbol fields, `symbolVersion` | Never across a network request. See the maps rule below. |
| `earlyMu` | open subscribe windows and samples buffered while a subscribe is in flight | Leaf. |
| `orphanMu` | `orphanSeen`, the last report time per orphan handle | Leaf. |
| `onlineChange.mu` | the last counter value and the running check | Leaf except under `handleOrder.mu`. |
| `plcTasksMu` | the cached task table and the warnings already given per connection | Held across task-table reads on purpose. Never take it while holding `notifications.lock`. |
| `sourceMu` | the session's source AMS address | Public `AddRoute` reads it from any goroutine. |
| `peerMu` (Session) | the peer listener | Close stops the listener without the shell. |
| `callbacks.mu` | the user-callback queue | Leaf. |
| `loggate.mu` | the log gate's state | Leaf. |
| `Client.notifyMu`, `Client.ondropMu` | the Client's notification handler and drop callback | Read-locked on the hot path. |
| `Client.peerMu` | adopted peer sockets | Adds to the Client's WaitGroup happen under it. |
| `tx.connMu` | the socket and the Client's source address | Leaf. |
| `tx.activeRequestLock` | `activeRequests`, keyed by invoke ID | Leaf. |

#### Shared maps read after unlocking

`writeToNode`, `writeMultipleSymbolsRetry` and `SymbolView.BaseTypeName` copy `cache.datatypes` under `cache.lock` and read the copy after unlocking. **Therefore `cache.datatypes` is replaced, never edited in place.** `ensureTypes` builds a new map holding the old entries plus the new ones and swaps it in.

A symbol's `Children` is read without a lock. **Therefore a symbol is linked before it enters `cache.symbols`**: `getSymbol` and `prefetchUnknown` call `ensureTypes` before they insert it. If the epoch changed during resolution, the symbol is not inserted.

### Goroutines

| Goroutine | Started by | Ends when | Waited by |
|---|---|---|---|
| shell | first use (`startShell`, under `shellOnce`) | Close | `sess.wg` |
| workers: dial, route, load, reconcile pass, delete, state poll, stale check, diagnostics | `sh.spawn` | their ctx (set by the shell) ends or the step returns | `sess.wg` |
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

When `tx.disconnected` is set, `sendRequest` returns `ErrDisconnected` at once without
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

Per Beckhoff: try newest commands first, fall back on "not supported" errors. The library probes once per Connect cycle and caches the result in per-command 3-state atomics defined in `capabilities.go`.

### Capability state (3-state atomic)

Each sum command category has its own `atomic.Uint32`:

```text
0 = unchecked
1 = supported (use the modern command)
2 = unsupported (use the fallback path)
```

For SumRead, the "supported" state additionally carries which command id won (`0xF084` vs `0xF083`); see code for the encoding. State transitions use CompareAndSwap so concurrent first-callers don't amplify the probe.

| Field (in `capabilities`) | Commands gated |
|---------------------------|----------------|
| `sumReadState` | 0xF084 (Ex2, TC3) → 0xF083 (Ex, TC2+TC3) → individual Read |
| `sumWriteState` | 0xF081 → individual Write |
| `sumAddNotifState` | 0xF085 → individual AddDeviceNotification (with mode downgrade) |
| `sumDeleteNotifState` | 0xF086 → individual DeleteDeviceNotification |
| `chunkedDownloadState` | offset-based chunked uploads (for `LoadSymbolsSlow` / `LoadSymbolList`) |

Per-command separation is load-bearing: a TC2 PLC supports SumRead via 0xF083 but does NOT support SumAddDeviceNotification (0xF085). A single shared flag would block the fallback for notifications.

Capability state lives on the `Client`, so each new connection starts fresh. On Reload (online-change AutoReload path) the state is preserved — the PLC's command surface did not change, only its symbol table did.

### SumRead — three-tier fallback

```text
SumReadEx2 (0xF084)  →  SumReadEx (0xF083)  →  Individual Read
     TC3 only               TC2 + TC3            Always works
```

Both 0xF084 and 0xF083 return the same response shape: `[N × (error(4), length(4))][data]`. `parseSumReadResponse` handles both.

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

Falls back to a single-request download if the PLC doesn't support offset-based chunked reads (gated by `chunkedDownloadState` in `capabilities.go`).

### On-demand resolution

When discovery mode is None, `GetSymbol(name)` and the `ReadFromSymbol`/`WriteToSymbol` path resolve symbols lazily via `GetSymbolInfoByName` + `GetHandleByName` and add them to `cache.onDemandSymbols`. On reconnect, only on-demand symbols are re-resolved (graceful skip on missing — see [Reconnection](#reconnection)).

### Symbol handles

Handles are acquired lazily via `GroupSymbolHandleByName` (0xF003) and cached on `Symbol.Handle`. Released on `Close()` or on online-change AutoReload.

### Symbol version

Read via `GroupSymbolVersion` (0xF008). Returns a `uint8` that changes on every PLC program download. Used both for explicit version polling (`CheckSymbolVersion`, `RefreshSymbols`) and as one of several signals for online-change detection (see next section).

### Internal symbol-name normalisation

All internal cache keys are lowercased. PLC-supplied capitalisation is preserved in returned `Symbol`/`SymbolView` fields for readability, but lookups are case-insensitive. This avoids cache misses from capitalisation mismatch.

---

## Online-Change Handling

Added in v2.1.0 (DP-1). Detects when the PLC's symbol table has changed underneath an established Session (e.g., after a TwinCAT online change) and applies a user-configurable strategy.

### Strategies

Configured via `WithSymbolVersionStrategy(s)`:

| Strategy | Constant | Behaviour |
|----------|----------|-----------|
| AutoReload (default) | `SymbolVersionAutoReload` | bump epoch → zero old symbol handles → `LoadSymbols` → `resubscribeNotifications` → fire `onReconnect`; rate-limited by reload window (R-CACHE-013) |
| Close | `SymbolVersionClose` | Fire `onDisconnect` then `Session.Close()`; Session enters terminal Closed state and cannot be reused |
| Ignore | `SymbolVersionIgnore` | Surface the PLC error verbatim; `markAllHandlesStale` flags affected handles so the next notification sample carries `Stale=&StaleInfo{Reason: ...}` (one-shot) |

### Detection set (R-CACHE-009)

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

`Session.handleStaleDetection(rc)` fires from:
- `ReadFromSymbol` / `WriteToSymbol` (and the `ReadMultipleSymbols` / `WriteMultipleSymbols` Sum paths)
- `AddSymbolNotifications`
- The notification listener, on receipt of a 0-byte terminal sample (PLC sends this when a subscribed handle is invalidated)
- `Symbol.parse`, on Length-vs-payload mismatch

### Rate limit (R-CACHE-013)

The shell keeps a sliding window of reloads (`reloadCap`). Configured via `WithMaxSymbolVersionReloadAttempts(n)` (default 3) and `WithSymbolVersionReloadWindow(d)` (default 60s). When the cap is exceeded, AutoReload degrades to Ignore: handles are marked stale, the version callback gets `ReasonReloadCapExhausted`, and the session stays up.

### Update semantics for affected samples

On detection, `Update.Stale` is set to a non-nil `*StaleInfo{Reason: ...}` carrying the typed `Reason` enum value. This is one-shot (consumed via `consumeStaleFlag(handle)` on next read). Callers should treat the value as suspect and re-resolve.

### Callback hook

`WithOnSymbolVersionChanged(fn func(reason string))` registers a callback fired on every detection, regardless of strategy. Runs in a goroutine; must not block.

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
| Disconnected | Disconnected |
| Connecting, Restoring (first connect) | Connecting |
| Backoff, Cooldown, Connecting, Restoring (after a drop) | Reconnecting |
| Ready, Checking | Connected (Checking runs a stale-symbol check or AutoReload) |
| Closed | Closed |

The epoch counter goes up on each entry to Connected and on each symbol cache swap
(`bumpEpoch`).

### Two "down" signals (intentional)

- **`tx.disconnected`** (atomic.Bool, per Client): set by `closeClient` and by the listen
  worker on a socket error. `sendRequest` checks it on every send to fail fast.
- **`SessionState`**: the lifecycle as the conn table publishes it.

They differ on purpose: while Reconnecting, the new Client's transport is up so the
link can route and load symbols, but the session is not Connected yet.

### Backoff strategy

Stepped backoff with configurable tiers (`WithBackoff`). Resets to initial interval on each successful reconnect.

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

Total attempts bounded by `WithMaxReconnectAttempts(n)` (R-RECON-005). Reaching the cap escalates to `Close()` and fires `OnDisconnect` one final time.

### Reconnect sequence

1. **Drop.** Ready (or Checking) gets `Drop`, sets `Dropped`; with auto-reconnect the
   table goes to Backoff. Backoff's Entry closes the Client (`closeClient`) and tells
   subs to `Suspend`. The subs table unbinds every handle from the dispatch map; the
   handles move to the owed ledger.
2. **Backoff** waits the stepped delay, then → Connecting. When the attempts are spent it
   gives up → Closing.
3. **Connecting** runs the link table: Dialing → Routing (probe first, register if
   needed) → Loading (reload symbols by the prior discovery mode) → WaitingRun → Up.
   Loading asks subs to `Cmd_Release`: owed handles from the old connection are deleted
   on the new one, each once.
4. **Restoring.** Subs re-adds every wanted subscription on the new Client and reports
   `Settled` (or `Paused` when the runtime is out of RUN).
5. **Ready.** Public state Connected, epoch +1, `OnReconnect` fires.

Symbols missing after the reload are skipped with a warning unless
`WithStrictReconnect` is set.

### Event callbacks

```go
ads.WithOnDisconnect(func() { /* runs in goroutine, must not block */ })
ads.WithOnReconnect(func() { /* runs in goroutine, must not block */ })
```

- `OnDisconnect` fires once per disconnect event, gated by `CompareAndSwap` (R-RECON-002). Not fired after `Close()`.
- `OnReconnect` fires at the end of a successful Reconnect after the epoch bump. Not fired if `Close()` happened during reconnect.

### Smart route registration

Both `Connect()` and `Reconnect()` use a probe-first approach for route registration:

1. TCP connect + start goroutines.
2. **Probe:** send `GetSymbolVersion()` — a cheap ADS command.
3. Probe OK → route exists, skip credential registration.
4. Probe fails with a transport-level error (`ErrTransportClosed`, `io.EOF`,
   `syscall.ECONNRESET`) → **redial + retry probe once** before registering.
   This catches the case where the PLC RST'd due to a transient slot
   conflict (previous TCP from same source IP not yet released) rather
   than a missing route. Retry-success → skip AddRoute entirely. Retry-fail
   → register via UDP, TCP-reconnect, continue. (v2.2.0.)
5. Probe fails with a non-transport error → register immediately
   (re-dial wouldn't help an ADS-level rejection).
6. After repeated probe failures (`probeFailures >= 3`), the library skips
   probing entirely and always registers (fallback).

`WithSkipRouteRegistration()` bypasses BOTH probe and AddRoute entirely
when callers manage the route lifecycle externally (pre-registered via
TC3 UI, or fronted by a local AMS router daemon). (v2.2.0.)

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

`Session.lifecycle.epoch` (atomic.Uint64) increments on each successful reconnect AND on each AutoReload. Symbol handles acquired before an epoch bump may be invalid (PLC reassigns handles after program reload).

`ReadFromSymbol`, `ReadMultipleSymbols`, `WriteToSymbol`, and `WriteMultipleSymbols` capture the epoch before performing I/O. If the op fails and the epoch has changed, they retry once with fresh handles. Bounded recursion: each retry captures a new epoch and only retries again if *another* bump happened during the retry.

### Strict reconnect mode

By default, missing on-demand symbols after reconnect are skipped with a warning (e.g., after online change removed a variable). `WithStrictReconnect(maxAttempts)` changes this:

- Missing symbol → reconnect considered failed.
- `maxAttempts = 0` → fail immediately on first missing symbol.
- `maxAttempts = N` → retry up to N times, then close the connection.
- Failure counter resets on a fully-successful reconnect (all symbols resolved).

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

## Multi-Session on the same host (limitation)

TwinCAT PLCs enforce one active TCP slot per source IP, regardless of
source AMS NetID, AMS port, or route name (see [README §Limitations](README.md#limitations)
and Beckhoff/ADS #49, #72, jisotalo/ads-client #47). Two `Session`s
opened from the same source IP to the same PLC will evict each other.

The library provides three escape hatches:

- `WithLocalBindIP(ip)` — pin Session's outbound TCP source IP. Each
  Session pins to a distinct local IP via IP aliases on the host; PLC
  sees them as separate hosts. Validated at option time; invalid IPs
  log a Warn and fall through to OS-default routing.
- `WithSkipRouteRegistration()` — explicit opt-out from AddRoute/probe.
  Required when callers manage routes externally (TC3 UI pre-registered
  routes, or a local AMS router daemon front-ends the connection).
- `WithLocalAMS(AMSAddress{NetID, Port})` — override the source AMS
  identity in outgoing ADS headers. NetID defaults to auto-derivation
  from local TCP source IP; Port defaults to a random value in IANA
  dynamic range 32768-49151 (each Session = distinct AMS source
  identity, no manual coordination required).

For multi-process scenarios on a single host needing the same target
PLC, deploy a local AMS router daemon (Beckhoff's
`Beckhoff.TwinCAT.Ads.TcpRouter` or open-source `AmsRouterDaemon`) and
point all Sessions at `127.0.0.1:48898`. The library connects to any
TCP endpoint; the router multiplexes a single PLC connection.

---

## API Reference

### Session lifecycle (7)

| Method | Description |
|--------|-------------|
| `NewSession(ctx, AMSEndpoint{IP, Port, AMS}, opts...)` | Construct Session with options (no I/O) |
| `Connect(ctx)` | TCP dial + start goroutines + probe/register route. Local-mode via `WithLocalMode()` option |
| `Close() error` | Delete notifications, release handles, close TCP, terminal Closed. Implements `io.Closer` |
| `Reconnect(ctx)` | Re-establish after failure (auto or manual) |
| `AddRoute(ctx, routeName, username, password)` | Register an AMS route over UDP after construction |
| `IsDisconnected()` | True while transport is down (auto-reconnect may resolve) |
| `IsClosed()` | True after `Close()` or a terminal FSM transition (e.g. `SymbolVersionClose`) — Session cannot be reused |

### Reading and writing (4)

| Method | Description |
|--------|-------------|
| `ReadFromSymbol(ctx, name)` | Resolve symbol + read + parse to string |
| `WriteToSymbol(ctx, name, value)` | Resolve + parse string + write |
| `ReadMultipleSymbols(ctx, names)` | Batch read via SumRead with fallback |
| `WriteMultipleSymbols(ctx, values)` | Batch write via SumWrite with fallback |

### Notifications (4)

| Method | Description |
|--------|-------------|
| `AddSymbolNotification(ctx, name, maxDelay, cycleTime, mode, ch)` | Subscribe single symbol |
| `AddSymbolNotifications(ctx, configs, ch)` | Subscribe many (uses SumAdd internally) |
| `DeleteDeviceNotification(ctx, handle)` | Unsubscribe one |
| `SumDeleteDeviceNotification(ctx, handles)` | Unsubscribe many |

### Symbol discovery (8)

| Method | Description |
|--------|-------------|
| `LoadSymbols(ctx)` | Full discovery — single request (locks PLC task) |
| `LoadSymbolsSlow(ctx, cfg)` | Full discovery in chunks (PLC-friendly) |
| `LoadSymbolList(ctx, cfg)` | Symbol names only |
| `LoadDataTypes(ctx, cfg)` | Datatype definitions only |
| `BrowseSymbols(path)` | Navigate symbol hierarchy |
| `ListSymbols()` | Get full symbol map (requires LoadSymbols) |
| `GetSymbol(ctx, name)` | Get symbol; resolve on-demand if needed |
| `RefreshSymbols(ctx)` | Reload if version changed |
| `CheckSymbolVersion(ctx)` | Check version without reload |

### SessionOption

All options compose — no mutual exclusions. See [README.md → Connection
options](README.md#connection-options) for the user-facing reference;
this section covers internal behavior that does not belong in the user
quick-start.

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
  IPs log a Warn and leave the field nil (OS-default routing). The
  parsed `net.IP` is reused for every dial — no per-dial parse cost.
- `WithSkipRouteRegistration()` is an explicit alternative to omitting
  `WithRoute(...)`. Useful when an options chain is built uniformly
  for many Sessions and only one needs to opt out.

### Client (raw RPC, escape hatch)

`Client` is exposed for power users who need direct protocol access. Typical apps use `Session` only.

Lifecycle:

| Method | Description |
|--------|-------------|
| `Dial(...)` | Connect a raw Client |
| `Close() error` | Tear down sockets + goroutines |
| `SetOnDrop(fn)` | Register unexpected-drop callback |
| `SetNotificationHandler(fn)` | Register notification dispatcher |
| `ReleaseHandle(ctx, handle)` | Release a symbol handle |

Raw RPC (every method takes `ctx context.Context` as first arg):

| Method | Description |
|--------|-------------|
| `Read(ctx, group, offset, length)` | ADS Read |
| `Write(ctx, group, offset, data)` | ADS Write |
| `WriteRead(ctx, group, offset, readLen, data)` | ADS ReadWrite |
| `ReadState(ctx)` | ADS / device state |
| `ReadDeviceInfo(ctx)` | Device name + version |

Sum-batch (with fallback):

| Method | Description |
|--------|-------------|
| `SumRead(ctx, requests)` | 0xF084 → 0xF083 → individual |
| `SumWrite(ctx, requests)` | 0xF081 → individual |
| `SumAddDeviceNotification(ctx, requests)` | 0xF085 → individual + mode downgrade |
| `SumDeleteDeviceNotification(ctx, handles)` | 0xF086 → individual |

Process I/O / discovery: `ReadProcessInput`, `ReadProcessOutput`, `WriteProcessOutput`, `DownloadInChunks`, `GetSymbolInfoByName`, `GetHandleByName`, `GetSymbolUploadInfo`, `GetSymbolVersion`.

### ClientOption (4)

| Option | Description |
|--------|-------------|
| `WithClientLogger(logger)` | Custom logger |
| `WithClientRequestTimeout(d)` | Per-request timeout |
| `WithNotificationHandler(fn)` | Construction-time notification dispatcher |
| `WithOnDrop(fn)` | Construction-time form of `Client.SetOnDrop()` |

---

## Connection Lifecycle

```text
1. NewSession(ctx, AMSEndpoint{...}, opts...)   configure target, source, timeouts, options
       │
       ▼
2. Connect(ctx)                     TCP dial → probe route → register if needed
       │                            → start listen + transmitWorker
       │                            FSM: Constructed → Connecting → Connected
       │
3. [optional] LoadSymbols(ctx) /    full discovery
   LoadSymbolsSlow(ctx, cfg) /      chunked discovery (PLC-friendly)
   LoadSymbolList(ctx, cfg) /       names only
   LoadDataTypes(ctx, cfg)          datatypes only
       │
       ▼
4. Use the Session:
   ReadFromSymbol / WriteToSymbol   on-demand resolution + epoch retry
   AddSymbolNotifications           batched subscribe via 0xF085 (or fallback)
   BrowseSymbols(path)              requires step 3
       │
   ┌───┴── (online change) ──────────────────────┐
   │  detection set hit (R-CACHE-009)            │
   │  strategy AutoReload:                       │
   │    FSM: Connected → Reloading → Connected   │
   │    bump epoch + LoadSymbols + resubscribe   │
   │  strategy Close:                            │
   │    fire OnDisconnect + Close()              │
   │  strategy Ignore:                           │
   │    mark stale; surface error to caller      │
   └─────────────────────────────────────────────┘
       │
   ┌───┴── (TCP drop) ───────────────────────────┐
   │  OnDisconnect fires (CAS-gated)             │
   │  FSM: Connected → Disconnected →            │
   │       Reconnecting → Connected              │
   │  if autoReconnect=true:                     │
   │    reconnect manager loops with backoff     │
   │    reset capability flags                   │
   │    re-probe / register route                │
   │    reload symbols (graceful skip)           │
   │    filter + resubscribe notifications       │
   │    bump epoch                               │
   │    OnReconnect fires                        │
   │  if autoReconnect=false:                    │
   │    caller must call Reconnect() manually    │
   └─────────────────────────────────────────────┘
       │
       ▼
5. Close()                          terminal: FSM → Closed; Session not reusable
```

---

## Data Types

Parsed PLC types serialized via `symbol_codec.go`:

| PLC Type       | Size    | Go representation          |
|----------------|---------|----------------------------|
| BOOL           | 1 byte  | `"true"` / `"false"`       |
| BYTE, USINT    | 1 byte  | Unsigned 0–255             |
| SINT           | 1 byte  | Signed −128 to 127         |
| UINT, WORD     | 2 bytes | Unsigned 0–65535           |
| INT            | 2 bytes | Signed −32768 to 32767     |
| UDINT, DWORD   | 4 bytes | Unsigned 32-bit            |
| DINT           | 4 bytes | Signed 32-bit              |
| ULINT, LWORD   | 8 bytes | Unsigned 64-bit            |
| LINT           | 8 bytes | Signed 64-bit              |
| REAL           | 4 bytes | 32-bit float               |
| LREAL          | 8 bytes | 64-bit float               |
| STRING         | varies  | Null-terminated string (write clamps to Length−1 for terminator) |
| WSTRING        | varies  | UTF-16 null-terminated     |
| TIME           | 4 bytes | `HH:MM:SS.sss`             |
| TOD            | 4 bytes | `HH:MM`                    |
| DATE           | 4 bytes | `YYYY-MM-DD`               |
| DT             | 4 bytes | `YYYY-MM-DD HH:MM:SS`      |

Structs, function blocks, and arrays are recursively expanded and serialized as JSON.

Enum types use their underlying base type. TC2 flattens enums to INT/DINT in the symbol table; TC3 preserves full enum metadata.

The codec accepts `ADST_` symbol prefixes returned by some PLC builds (e.g. `ADST_INT16`) as aliases for the canonical type names.
