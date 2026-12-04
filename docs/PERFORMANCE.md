# Polling and notifications

When to read values by polling with `ReadMultipleSymbols` and when to subscribe to
notifications, based on Beckhoff's limits and on measurements against four PLCs. The short
version: polling holds no state on the PLC and its cost grows slowly with the number of
symbols; notifications cost router memory and PLC time per subscription, and an overloaded
PLC stops sending them without an error. For how to call either, see the package
documentation; for the protocol facts, see [PROTOCOL.md](PROTOCOL.md).

## Test setup

| PLC | Runtime | AMS router |
|---|---|---|
| CX8190 | TwinCAT 3.1.4024 | 33.5 MB |
| CX7000 | TwinCAT 3.1.4026 (TC/RTOS) | 9.4 MB |
| CX1020 | TwinCAT 2.11 | 2 MB |
| TwinCAT 2.10 CE | TwinCAT 2.10 | 2 MB |

Each PLC runs a test project whose counters change every 1 ms. The client was go-ads on a
macOS host, on a cable link unless a table says Wi-Fi. Runs were 2 to 30 minutes; each table
names its duration. Numbers from one run on one PLC are a single observation, not a limit.

## How each works

**Polling.** `ReadMultipleSymbols` sends every name in one sum read (index group 0xF080) and
the PLC answers in one reply. The PLC keeps no state between polls: router free memory did
not change while polling up to 5000 symbols. A PLC answers requests on a fixed tick (2 ms on
the CX8190 and CX1020, 5 ms on the CX7000, 6 ms on TwinCAT 2.10), so a request costs at least
one tick whatever its size.

**Notifications.** Each subscription is a registration on the PLC. The PLC checks it every
cycle of the task that serves it, holds samples in its AMS router until it sends them, and
sends them without being asked. That costs router memory per registration and PLC time per
registration and cycle.

## Beckhoff's limits

| Limit | Source |
|---|---|
| At most 550 notifications per device recommended; "otherwise increase the payload by working with structures or use sum commands" | [ADS protocol](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/115880971.html) |
| 550 notifications per ADS port (TcAdsDll) | [AdsSyncAddDeviceNotificationReq](https://infosys.beckhoff.com/content/1033/tc3_adsdll2/117525899.html) |
| 1024 notification registrations, system-wide | [AdsTransMode](https://infosys.beckhoff.com/content/1033/tcadsnetref/7313078411.html) |
| At most 500 sub-commands per sum command | [ADS system services](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/117463563.html) |

Measured, a sum read is limited by bytes rather than by count: a reply of about 1 MB on
TwinCAT 2 (half the router) and about 4 MB on TwinCAT 3 (Wi-Fi). A CX7000 stopped answering
after a 2 MB write request and needed a power cycle.

After a restart a PLC hands out about 2000 notification handles on TwinCAT 3 and 8343 on
TwinCAT 2, then refuses with 0x716 (0x710 on the CX7000). The same sessions obtained 20,000
to 27,000 symbol handles for polling without a refusal.

## Router memory

Every notification takes memory in the PLC's AMS router. Measured per notification, small
symbols, freshly started PLC:

| | Cyclic | On-change |
|---|---|---|
| TwinCAT 2 | 118-128 bytes | about 1 KB |
| TwinCAT 3 | 130-420 bytes | 130-420 bytes |

Large symbols cost up to twice their size: an 18 KB array cost 14-31 KB cyclic and 19-38 KB
on-change. On TwinCAT 3 a MaxDelay longer than the CycleTime holds samples in the router: with
a 10 ms cycle and a 1 s MaxDelay, a 40-byte struct took 7.9 KB.

A full router gives no error first. On TwinCAT 2 with a 2 MB router, about 1,600 to 1,700
on-change notifications stopped the whole runtime ("TwinCAT STOPPED", page fault), and only a
power cycle brought it back. Beckhoff's AdsLib client crashed the same PLC at the same count.
A CX7000 subscribed at CycleTime 0 filled its 9.4 MB router (`0x0004 mailbox full`) and
answered no request until power-cycled.

The session reads the router's free memory before each subscribe chunk and skips what would
leave less than a tenth of the router (at least 128 KB) free, with `CodeRouterMemoryLow`.
On the TwinCAT 2 PLC above it stopped at 1,571 on-change notifications with 224 KB free, and
the PLC kept running. Other clients on the PLC, an HMI for example, use the same router.

## Which task serves a notification

On TwinCAT 3, ServerCycle and ServerOnChange are checked in the PLC's first task
(`TwinCAT_SystemInfoVarList._TaskInfo[1]`). Its cycle is the fastest possible delivery, and
every on-change registration costs a comparison on each of its cycles. If that task is
disabled, no notification arrives although subscribing succeeds.

ServerCycle2 and ServerOnChange2 are checked in the task that owns the variable and ignore
the CycleTime. For a global variable the session picks the task whose cycle equals the
CycleTime. On a CX8190 with a 1 ms first task, 1000 on-change subscriptions at 100 ms stopped
within seconds; the same 1000 with ServerOnChange2 in the 10 ms task delivered 100,000
samples/s for 5 minutes. TwinCAT 2 has no task contexts.

## Measured capacity

The highest rates delivered cleanly, 3-minute runs:

| PLC | Samples/s | Subscriptions |
|---|---|---|
| CX8190 | 274,000 | 550 counters, 1 ms first task |
| CX1020 | 98,000 | 1000 counters at 10 ms |
| TwinCAT 2.10 | 97,000 | 1000 counters at 10 ms |
| CX7000 | 49,000 | 100 counters, in-context |
| CX7000 | 25,000 | 250 on-change at 10 ms |

With MaxDelay 0 at a 10 ms cycle (Wi-Fi, 10 s steps), both TwinCAT 2 PLCs held 1000
subscriptions, the CX8190 held 200 and failed at 400, and the CX7000 failed at 50. A MaxDelay
of 10-20 ms raised the TwinCAT 3 counts four to eight times (CX7000 400, CX8190 800).

A PLC past its capacity does not refuse the subscription. Observed:

- It stops sending and keeps answering requests (CX7000 at 50, CX8190 at 400; silent for
  29 minutes with flat router memory).
- It drops its oldest registrations, then the restored ones (CX7000 after a power cycle,
  550 cyclic at 100 ms).
- It drops the whole notification client after a short send stall (TwinCAT 2.10 CE).
- Its runtime goes to EXCEPTION (CX7000, counters plus a whole array subscribed together).

AdsLib and PLC4X showed the same silent stops on the CX7000. The PLC pays per registration
more than per byte: one 22 KB struct array as a single notification ran at 10 ms where 550
struct notifications carrying the same 22 KB did not.

After a link stall of 20 s that closed the PLC's TCP send window, all four PLCs dropped the
client's notification registrations: data from the stall is lost, and the session adds them
again. When the PLC's data was discarded while its TCP stayed healthy (a test proxy), the
registrations kept sending on the next connection until deleted; in that case a CX7000 with
550 cyclic subscriptions went to EXCEPTION (ADS state 19) in two of seven runs. Cause not
established.

## Polling cost

One `ReadMultipleSymbols` of 550 counters, back to back for 30 minutes, cable:

| PLC | p50 | p99 | Max |
|---|---|---|---|
| CX1020 | 3.9 ms | 5.4 ms | 296 ms |
| CX8190 | 7.3 ms | 9.3 ms | 184 ms |
| TwinCAT 2.10 | 7.9 ms | 8.8 ms | 113 ms |
| CX7000 | 15.7 ms | 29 ms | 597 ms |

No read failed. With 751 items (550 counters, 200 structs, one array) the p50 was 12.5-33 ms,
and single reads took up to 2.0 s on the CX7000 and 320 ms (p99) on the CX8190.

By symbol count, p50 of one read, Wi-Fi:

| Symbols | CX8190 | CX7000 | CX1020 | TwinCAT 2.10 |
|---|---|---|---|---|
| 10 | 6.4 ms | 10 ms | 5.9 ms | 9.7 ms |
| 1000 | 16 ms | not run | 12 ms | 17 ms |
| 5000 | 47 ms | 166 ms | 24 ms | 70 ms |

Decoding the values added 0-20 % to the raw sum read. One `ReadFromSymbol` per symbol costs a
request each; one read of 139 symbols took the same time as one single read on three PLCs and
twice as long on the CX7000 (cable).

## Polling and notifications on the same lists

30-minute runs, counters changing every 1 ms, cable:

| Symbols | Read | Result |
|---|---|---|
| 550 | `ReadMultipleSymbols` in a loop | clean on all four |
| 550 | ServerCycle, 100 ms | clean on all four |
| 1000 (750 on the CX7000) | ServerCycle, 100 ms | clean on all four |
| 550 | ServerOnChange, 100 ms | CX7000 silent for up to 4 min 43 s |
| 751 (with structs) | ServerOnChange, 100 ms | CX8190 silent for up to 5 min; TwinCAT 2.10, CX1020 and CX7000 accepted every subscription and sent nothing in an earlier run |
| 751 (with structs) | `ReadMultipleSymbols` in a loop | no lost data; one 2.0 s read on the CX7000 |

## Choosing

- Many symbols that are read anyway: poll with `ReadMultipleSymbols`, at 100 ms or slower,
  or 500 ms or slower on a small CPU such as the CX7000. Split reads above about 1 MB.
- Few symbols, fast or rare changes: subscribe. A notification caught a one-cycle pulse 30
  times in 30; a single poller in flight caught 26.
- Subscribe to a struct or array rather than to each of its members; that helps polling too.
- Keep notifications under 550 per PLC, counting every client and the session's heartbeat.
- Prefer ServerCycle to ServerOnChange for large sets, and set a MaxDelay of 10-20 ms at
  fast cycles.
- On TwinCAT 2.10, use a CycleTime of 500 ms or more, and a wired link: the PLC drops the
  notification client after a short send stall.

Not measured: the PLC CPU cost of polling against an idle baseline, and polling and
notifications on the same list in one run with CPU recorded.

## What the session detects

| Situation | Detected by | Action |
|---|---|---|
| Runtime restart or CONFIG toggle: every notification stops, nothing else changes | heartbeat silence | re-subscribe everything |
| A cyclic subscription stops while the heartbeat continues | its silence for more than ten cycles | re-subscribe that subscription |
| Connection drop or outage | transport error or heartbeat silence | reconnect, then re-subscribe |
| The PLC drops the subscriptions again soon after each restore | heartbeat silence after a recovery | restore each time; retries back off up to 5 minutes; after three in a row one Error says the PLC cannot carry the load |
| An on-change subscription stops while the heartbeat continues | not detected: its silence can be legitimate | none |

The checks run on the heartbeat; a session with `WithoutNotificationHeartbeat()` has none of
them. Each warning the session logs about notification load has a code; [ERRORS.md](../ERRORS.md)
gives its meaning and what to change.
