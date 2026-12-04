# ADS/AMS Protocol Specification

Reference documentation for the Beckhoff ADS (Automation Device Specification) protocol, based on the official Beckhoff TwinCAT 3 documentation and empirical testing against TwinCAT 2 and TwinCAT 3 PLCs.

## Table of Contents

- [Overview](#overview)
- [Protocol Stack](#protocol-stack)
- [AMS/TCP Header (6 bytes)](#amstcp-header-6-bytes)
- [AMS Header (32 bytes)](#ams-header-32-bytes)
- [ADS Commands](#ads-commands)
- [Index Groups](#index-groups)
- [Symbol Entry Structure](#symbol-entry-structure)
- [Symbol Flags](#symbol-flags)
- [Sum Commands (Batch Operations)](#sum-commands-batch-operations)
- [Transmission Modes](#transmission-modes)
- [Task Diagnostics](#task-diagnostics)
- [ADS States](#ads-states)
- [AMS Ports](#ams-ports)
- [Return Codes](#return-codes)
- [TwinCAT 2 vs TwinCAT 3 Differences](#twincat-2-vs-twincat-3-differences)
- [Packet Walkthrough](#packet-walkthrough)
- [Secure ADS (ADS over TLS)](#secure-ads-ads-over-tls)
- [Routes and Reply Delivery](#routes-and-reply-delivery)
- [Limits and Recommendations](#limits-and-recommendations)
- [References](#references)

---

## Overview

ADS (Automation Device Specification) is a binary, little-endian protocol developed by Beckhoff for communicating with TwinCAT automation systems. It runs on top of AMS (Automation Message Specification), which handles device addressing and routing.

- **Transport:** TCP port 48898 (standard), port 8016 (Secure ADS over TLS)
- **Route management:** UDP port 48899
- **Byte order:** Little-endian throughout
- **Request/response model:** Each request has an invoke ID echoed in the response
- **Asynchronous notifications:** The PLC pushes data changes to subscribed clients

---

## Protocol Stack

```text
┌─────────────────────────────────────┐
│          Application Layer          │
│   (Symbol reads, writes, notifs)    │
├─────────────────────────────────────┤
│           ADS Commands              │
│  (Read, Write, Notification, etc.)  │
├─────────────────────────────────────┤
│          AMS Header (32 bytes)      │
│   (Source/Target addressing,        │
│    Command ID, Invoke ID)           │
├─────────────────────────────────────┤
│        AMS/TCP Header (6 bytes)     │
│   (Packet length, system flag)      │
├─────────────────────────────────────┤
│              TCP                    │
│         (Port 48898)                │
└─────────────────────────────────────┘
```

---

## AMS/TCP Header (6 bytes)

| Offset | Size | Field    | Description                                         |
|--------|------|----------|-----------------------------------------------------|
| 0      | 1    | Reserved | Always 0 for normal ADS packets                     |
| 1      | 1    | System   | 0 = normal ADS, non-zero = system/router message    |
| 2      | 4    | Length   | Length of AMS header + ADS data (excludes this header) |

System messages (System > 0) are used for router-level operations such as requesting the local AMS NetID.

---

## AMS Header (32 bytes)

| Offset | Size | Field      | Description                              |
|--------|------|------------|------------------------------------------|
| 0      | 8    | Target     | Target AMS address (6-byte NetID + 2-byte port) |
| 8      | 8    | Source     | Source AMS address (6-byte NetID + 2-byte port) |
| 16     | 2    | Command    | ADS command ID                           |
| 18     | 2    | State      | State flags (4 = request, 5 = response)  |
| 20     | 4    | Length     | Length of ADS data following this header  |
| 24     | 4    | Error Code | AMS error code (0 = no error)            |
| 28     | 4    | Invoke ID  | Unique ID to match responses to requests |

**State Flags (uint16):**

| Value | Meaning                 |
|-------|-------------------------|
| 0x0004 | ADS request (expects response) |
| 0x0005 | ADS response            |

### AMS Address (8 bytes)

```text
NetID (6 bytes) + Port (2 bytes)
```

The NetID is typically displayed as `x.x.x.x.x.x` (e.g., `192.168.1.100.1.1`). By convention, the first 4 bytes often match the device IP and the last 2 bytes are `1.1`.

---

## ADS Commands

| ID | Hex    | Command                      | Description                                       |
|----|--------|------------------------------|---------------------------------------------------|
| 0  | 0x0000 | Invalid                      | Not used                                          |
| 1  | 0x0001 | ReadDeviceInfo               | Read device name and version                      |
| 2  | 0x0002 | Read                         | Read data by index group and offset               |
| 3  | 0x0003 | Write                        | Write data by index group and offset              |
| 4  | 0x0004 | ReadState                    | Read ADS and device state                         |
| 5  | 0x0005 | WriteControl                 | Change ADS/device state                           |
| 6  | 0x0006 | AddDeviceNotification        | Subscribe to data change notifications            |
| 7  | 0x0007 | DeleteDeviceNotification     | Unsubscribe from notifications                    |
| 8  | 0x0008 | DeviceNotification           | Notification data pushed from PLC to client       |
| 9  | 0x0009 | ReadWrite                    | Combined read and write in a single round-trip    |

### ReadDeviceInfo (Command 1)

**Request:** No ADS payload.

**Response:**

| Size | Field | Description                  |
|------|-------|------------------------------|
| 4    | Error | ADS return code              |
| 1    | Major | Major version number         |
| 1    | Minor | Minor version number         |
| 2    | Build | Build number                 |
| 16   | Name  | Device name (null-terminated)|

### Read (Command 2)

**Request:**

| Size | Field  | Description              |
|------|--------|--------------------------|
| 4    | Group  | Index group              |
| 4    | Offset | Index offset             |
| 4    | Length | Number of bytes to read  |

**Response:**

| Size | Field  | Description              |
|------|--------|--------------------------|
| 4    | Error  | ADS return code          |
| 4    | Length | Actual bytes returned    |
| n    | Data   | The requested data       |

### Write (Command 3)

**Request:**

| Size | Field  | Description              |
|------|--------|--------------------------|
| 4    | Group  | Index group              |
| 4    | Offset | Index offset             |
| 4    | Length | Number of bytes to write |
| n    | Data   | The data to write        |

**Response:**

| Size | Field  | Description     |
|------|--------|-----------------|
| 4    | Result | ADS return code |

Only a 4-byte return code. No data payload.

### ReadState (Command 4)

**Request:** No ADS payload.

**Response:**

| Size | Field       | Description         |
|------|-------------|---------------------|
| 4    | Error       | ADS return code     |
| 2    | AdsState    | Current ADS state   |
| 2    | DeviceState | Current device state|

### WriteControl (Command 5)

**Request:**

| Size | Field       | Description                  |
|------|-------------|------------------------------|
| 2    | AdsState    | Requested ADS state          |
| 2    | DeviceState | Requested device state       |
| 4    | Length      | Length of additional data     |
| n    | Data        | Additional data (optional)   |

**Response:**

| Size | Field | Description     |
|------|-------|-----------------|
| 4    | Error | ADS return code |

### AddDeviceNotification (Command 6)

**Request (40 bytes):**

| Size | Field            | Description                              |
|------|------------------|------------------------------------------|
| 4    | Group            | Index group                              |
| 4    | Offset           | Index offset                             |
| 4    | Length            | Data length to monitor                   |
| 4    | TransmissionMode | When to send notifications               |
| 4    | MaxDelay         | Maximum delay before sending (100ns units) |
| 4    | CycleTime        | Check interval (100ns units)             |
| 16   | Reserved         | Must be zero                             |

**Response:**

| Size | Field  | Description         |
|------|--------|---------------------|
| 4    | Error  | ADS return code     |
| 4    | Handle | Notification handle |

### DeleteDeviceNotification (Command 7)

**Request:**

| Size | Field  | Description         |
|------|--------|---------------------|
| 4    | Handle | Notification handle |

**Response:**

| Size | Field | Description     |
|------|-------|-----------------|
| 4    | Error | ADS return code |

Two errors mean the handle is already gone, and they differ in scope:

- `0x0714` (notification handle invalid): this handle does not exist, while the client is still known. Seen after a runtime restart, and on two TwinCAT 3 PLCs after they dropped every subscription under a load they could not carry.
- `0x0715` (notification client not registered): the device holds no notifications for this client at all, so every other handle of the same client is gone too. Measured on TwinCAT 2.10: the device stopped sending notifications to a client with 551 registrations, and all 551 deletes of each of 5 such episodes answered `0x0715`. The cause is in [Send stall on TwinCAT CE 2.10](#send-stall-on-twincat-ce-210).

Neither code says why the handles went. In both cases the router's free memory returned to its level before the subscriptions, so the device released them itself.

### DeviceNotification (Command 8)

Pushed from PLC to client. Not a request/response — sent asynchronously.

```text
NotificationStream:
  Length    (4 bytes) — total data length
  Stamps   (4 bytes) — number of stamp headers

For each stamp:
  StampHeader:
    Timestamp (8 bytes) — Windows FILETIME (100ns since 1601-01-01)
    Samples   (4 bytes) — number of samples in this stamp

  For each sample:
    NotificationSample:
      Handle (4 bytes) — notification handle
      Size   (4 bytes) — data size
      Data   (n bytes) — the notification payload
```

Timestamp conversion to Unix: `unixSeconds = (filetime / 10000000) - 11644473600`

### ReadWrite (Command 9)

**Request:**

| Size | Field       | Description               |
|------|-------------|---------------------------|
| 4    | Group       | Index group               |
| 4    | Offset      | Index offset              |
| 4    | ReadLength  | Expected read bytes       |
| 4    | WriteLength | Number of bytes to write  |
| n    | Data        | The data to write         |

**Response:**

| Size | Field  | Description           |
|------|--------|-----------------------|
| 4    | Error  | ADS return code       |
| 4    | Length | Actual bytes returned |
| n    | Data   | The read data         |

---

## Index Groups

### Symbol System

| Group  | Name                    | Purpose                                       |
|--------|-------------------------|-----------------------------------------------|
| 0xF000 | SymbolTab               | Symbol table                                  |
| 0xF001 | SymbolName              | Symbol by name                                |
| 0xF002 | SymbolValue             | Symbol by value                               |
| 0xF003 | SymbolHandleByName      | Get a handle for a symbol name                |
| 0xF004 | SymbolValueByName       | Read symbol value by name (one-shot)          |
| 0xF005 | SymbolValueByHandle     | Read/write symbol value using handle          |
| 0xF006 | SymbolReleaseHandle     | Release a previously acquired handle          |
| 0xF007 | SymbolInfoByName        | Get symbol metadata by name                   |
| 0xF008 | SymbolVersion           | Read symbol version (changes on PLC download) |
| 0xF009 | SymbolInfoByNameEx      | Get extended symbol info by name              |
| 0xF00A | SymbolDownload          | Symbol download                               |
| 0xF00B | SymbolUpload            | Download full symbol table from PLC           |
| 0xF00C | SymbolUploadInfo        | Get symbol table size info                    |
| 0xF00D | SymbolDownload2         | Symbol download v2                            |
| 0xF00E | SymbolDataTypeUpload    | Download all datatype definitions             |
| 0xF00F | SymbolUploadInfo2       | Extended symbol upload info (TC3 only)        |
| 0xF010 | SymbolNotification      | Notification of named handle                  |

### Symbol Entry Structure

The symbol entry (returned by SymbolUpload 0xF00B and SymbolInfoByNameEx 0xF009) has a fixed 30-byte header followed by variable-length strings and optional extended data.

**Header (30 bytes):**

| Offset | Size | Field         | Description                          |
|--------|------|---------------|--------------------------------------|
| 0      | 4    | EntryLength   | Total entry length in bytes          |
| 4      | 4    | IndexGroup    | Index group for read/write           |
| 8      | 4    | IndexOffset   | Index offset for read/write          |
| 12     | 4    | Size          | Data size in bytes                   |
| 16     | 4    | DataType      | Data type ID                         |
| 20     | 4    | Flags         | Symbol flags (see [Symbol Flags](#symbol-flags)) |
| 24     | 2    | NameLength    | Length of symbol name (excl. null)   |
| 26     | 2    | TypeLength    | Length of type name (excl. null)     |
| 28     | 2    | CommentLength | Length of comment (excl. null)       |

**Strings (variable length):**

```text
Name (NameLength bytes) + \0
Type (TypeLength bytes) + \0
Comment (CommentLength bytes) + \0
```

**Extended data (TC3 only, conditional on flags):**

After the strings, additional data may follow based on which flags are set:

1. If `TypeGuid` flag (0x0008) is set: 16-byte type GUID
2. If `Attributes` flag (0x1000) is set: attribute key-value pairs
3. If `ExtendedFlags` flag (0x8000) is set: additional extended flags

TwinCAT 2 does not include extended data after the strings.

### ADST_ Data Type IDs

The `DataType` field (offset 16) in the symbol entry header contains a numeric type code from
Beckhoff's `ADSDATATYPEID` enum (PLC library Tc2_Utilities). Names and values below are
Beckhoff's; the IEC 61131-3 column maps each code to the PLC types that carry it.

| Code | Constant    | IEC 61131-3 Type    |
|------|-------------|---------------------|
| 0    | ADST_VOID   | (reserved)          |
| 2    | ADST_INT16  | INT                 |
| 3    | ADST_INT32  | DINT                |
| 4    | ADST_REAL32 | REAL                |
| 5    | ADST_REAL64 | LREAL               |
| 16   | ADST_INT8   | SINT                |
| 17   | ADST_UINT8  | USINT / BYTE        |
| 18   | ADST_UINT16 | UINT / WORD         |
| 19   | ADST_UINT32 | UDINT / DWORD       |
| 20   | ADST_INT64  | LINT                |
| 21   | ADST_UINT64 | ULINT / LWORD       |
| 30   | ADST_STRING | STRING              |
| 31   | ADST_WSTRING| WSTRING             |
| 32   | ADST_REAL80 | (reserved)          |
| 33   | ADST_BIT    | BOOL, BIT           |
| 65   | ADST_BIGTYPE| structured type     |

Beckhoff documents code 65 (ADST_BIGTYPE) as "structured type"; per Beckhoff, PLC structures and
arrays (user-defined types) report it and cannot be identified further by this code. That type aliases and enums carry
their base type's code (a `REAL` alias reporting 4) is not stated by Beckhoff and is unverified
here.

### Symbol Flags

The Flags field (offset 20) in the symbol entry is a bitfield:

| Bit(s) | Mask   | Name          | Description                                  |
|--------|--------|---------------|----------------------------------------------|
| 0      | 0x0001 | Persistent    | Value survives PLC restarts                  |
| 1      | 0x0002 | BitValue      | Symbol is a single bit within a byte         |
| 2      | 0x0004 | ReferenceTo   | Symbol is a reference/pointer                |
| 3      | 0x0008 | TypeGuid      | 16-byte type GUID follows after strings      |
| 4      | 0x0010 | TComObj       | Symbol is a TcCOM object                     |
| 5      | 0x0020 | ReadOnly      | Symbol is read-only                          |
| 8-11   | 0x0F00 | ContextMask   | PLC task context (0 = default, first task) |
| 12     | 0x1000 | Attributes    | Attribute pairs follow after type GUID       |
| 15     | 0x8000 | ExtendedFlags | Additional extended flags present            |

**ContextMask (bits 8-11):**

The ContextMask identifies which PLC task the variable belongs to. Beckhoff: "In case of the PLC target (e.g. Port 851) the ContextMask is the index of the global TASKINFOARRAY - 1." Context 0 is the default task, which for the PLC is the first configured task.

Observed on TwinCAT 3 with several tasks (TC3.1, CX8190 and CX7000):
- Variables local to a PROGRAM carry the context of the task that calls that PROGRAM.
- GVL variables are not always 0: a GVL written by a 1 ms task carried that task's context (1), not 0.
- The order of `_TaskInfo[]` is task priority as of the last PLC build, not the tasks' ADS ports (350, 351, ...) or object ids. A GVL takes context 0 when the task that writes it is `_TaskInfo[1]`.

TwinCAT 2 reports ContextMask 0 for every symbol.

**Observed flag distributions (empirical):**

| Flags  | Meaning                          | Typical count |
|--------|----------------------------------|---------------|
| 0x0008 | TypeGuid only                    | Most symbols  |
| 0x1008 | TypeGuid + Attributes            | Some symbols  |
| 0x8008 | TypeGuid + ExtendedFlags         | Few symbols   |
| 0x0000 | No extended info                 | TC2 symbols   |

### I/O Image

| Group  | Name           | Purpose                              |
|--------|----------------|--------------------------------------|
| 0xF020 | IoImageRwib    | Read/write input byte(s)            |
| 0xF021 | IoImageRwix    | Read/write input bit                |
| 0xF025 | IoImageRisize  | Read input size (in bytes)          |
| 0xF030 | IoImageRwob    | Read/write output byte(s)           |
| 0xF031 | IoImageRwox    | Read/write output bit               |
| 0xF040 | IoImageCleari  | Write inputs to null                |
| 0xF050 | IoImageClearo  | Write outputs to null               |
| 0xF060 | IoImageRwiob   | Read input and write output byte(s) |

### Sum Commands

| Group  | Name                          | Purpose                              |
|--------|-------------------------------|--------------------------------------|
| 0xF080 | SumupRead                     | Batch read (basic)                   |
| 0xF081 | SumupWrite                    | Batch write                          |
| 0xF082 | SumupReadWrite                | Batch read+write                     |
| 0xF083 | SumupReadEx                   | Batch read with per-item errors      |
| 0xF084 | SumupReadEx2                  | Batch read v2 (TC3 only)            |
| 0xF085 | SumupAddDeviceNotification    | Batch add notifications (TC3 only)  |
| 0xF086 | SumupDeleteDeviceNotification | Batch delete notifications (TC3 only)|

### Other

| Group  | Name       | Purpose                    |
|--------|------------|----------------------------|
| 0xF100 | DeviceData | State, name, etc.          |

---

## Sum Commands (Batch Operations)

Sum commands combine multiple operations into a single ADS ReadWrite (Command 9) call. The index group identifies the sum command type. The offset field carries the sub-command count `N`.

### 0xF080 — SumRead (Basic)

**ReadWrite parameters:**
- Group: `0xF080`, Offset: `N`
- ReadLength: `N × 4 + sum(requested lengths)`

**Write data:** `N × 12 bytes` — per item: IndexGroup(4) + IndexOffset(4) + ReadLength(4)

**Read data (response):**
```text
[N × Error(4)]  [Data(0) .. Data(N-1)]
```

No per-item read lengths in response. Client must use originally requested lengths to split data.

### 0xF081 — SumWrite

**ReadWrite parameters:**
- Group: `0xF081`, Offset: `N`
- ReadLength: `N × 4`

**Write data:** Headers `N × 12 bytes` [IndexGroup(4) + IndexOffset(4) + WriteLength(4)] followed by concatenated write data.

**Read data (response):**
```text
[N × Error(4)]
```

**Releasing handles in a batch:** each item is `IndexGroup 0xF006, IndexOffset 0, WriteLength 4`
with the handle as data. Beckhoff requires TwinCAT 2.11 build 1550 for this. A TwinCAT 2.10 system
with a 2.11 PLC runtime answers the sum command but every such item with `0x702`, and the handle
stays valid. The same items inside a 0xF082 answer `0x701` on TwinCAT 2. The PLC runtime's device
info (port 801) shows only the runtime's version; the system version is the device info of the
system service (port 10000).

### Symbol handle pool

A PLC hands out symbol handles (0xF003, also inside 0xF082) from a pool that grows on demand. After
a restart it holds about 2000 handles on TwinCAT 3 and 8343 on TwinCAT 2, measured on four PLCs. A
single 0xF003 past the pool grows it and succeeds. Items of one 0xF082 that run past it are refused,
`0x716` on most PLCs and `0x710` "symbol not found" on a CX7000, for every name from that point on.
The next request succeeds. Each refusal is logged in the PLC's event log as
`CAdsWatchServerR0::AdsParseSymbol no more handles!` / `no more unused handles!`, followed by
`AdsIncreaseDynSymPool`. The pool keeps its size until the next restart. No upper limit was
reached once it had grown: four PLCs (two TwinCAT 2, two TwinCAT 3) served 20,000-27,000 handles
in the pool test and 24,000-33,000 distinct handles in one session in a separate run (see
[Symbol handles](#symbol-handles)), without a refusal.

Every failed name lookup is logged there too (`AdsParseSymbol('<name>') symbol not found` /
`invalid array index`), so a client that probes names that may not exist fills the PLC's log.

### 0xF082 — SumReadWrite

**ReadWrite parameters:**
- Group: `0xF082`, Offset: `N`
- ReadLength: `N × 8 + sum(read lengths)`

**Write data:** Headers `N × 16 bytes` [IndexGroup(4) + IndexOffset(4) + ReadLength(4) + WriteLength(4)] followed by concatenated write data.

**Read data (response):**
```text
[N × (Error(4), ReadLength(4))]  [ReadData(0) .. ReadData(N-1)]
```

### 0xF083 — SumReadEx

Extended batch read with per-item error codes and actual read lengths.

**ReadWrite parameters:**
- Group: `0xF083`, Offset: `N`
- ReadLength: `N × 8 + sum(requested lengths)`

**Write data:** `N × 12 bytes` — per item: IndexGroup(4) + IndexOffset(4) + ReadLength(4)

**Read data (response):**
```text
[N × (Error(4), ReadLength(4))]  [Data(0) .. Data(N-1)]
```

> **Documentation note:** The official Beckhoff PDF (page 36) shows 0xF083 with the same response format as 0xF080 (separate error array, no per-item lengths). Empirical testing on both TwinCAT 2 and TwinCAT 3 confirms 0xF083 actually returns the interleaved `[N × (error, length)][data]` format, identical to 0xF084.

### 0xF084 — SumReadEx2

Same request and response format as 0xF083. The official documentation (page 39) explicitly shows the interleaved format for this command:

```text
Error(1), ReadLen(1), ..., Error(N), ReadLen(N), ReadData(1..N)
```

**TC3 only.** Returns `0x0701` (service not supported) on TwinCAT 2.

### 0xF085 — SumAddDeviceNotification

**ReadWrite parameters:**
- Group: `0xF085`, Offset: `N`
- ReadLength: `N × 8`

**Write data:** `N × 40 bytes` per item — matches the full AddDeviceNotification request structure:

| Size | Field            |
|------|------------------|
| 4    | IndexGroup       |
| 4    | IndexOffset      |
| 4    | Length           |
| 4    | TransmissionMode |
| 4    | MaxDelay (100ns) |
| 4    | CycleTime (100ns)|
| 16   | Reserved (zero)  |

**Read data (response):**
```text
[N × (Error(4), Handle(4))]
```

**TC3 only.** Not supported on TwinCAT 2.

### 0xF086 — SumDeleteDeviceNotification

**ReadWrite parameters:**
- Group: `0xF086`, Offset: `N`
- ReadLength: `N × 4`

**Write data:** `N × 4 bytes` — one Handle(4) per item.

**Read data (response):**
```text
[N × Error(4)]
```

**TC3 only.** Not supported on TwinCAT 2.

---

## Transmission Modes

Used in AddDeviceNotification (Command 6) and SumAddDeviceNotification (0xF085).

| Value | Name             | Beckhoff .NET Name   | Description                                       |
|-------|------------------|----------------------|---------------------------------------------------|
| 0     | NoTransmission   | —                    | No notifications                                  |
| 1     | ClientCycle      | —                    | Client-side cyclic check (deprecated)             |
| 2     | ClientOnChange   | —                    | Client-side on-change (deprecated)                |
| 3     | ServerCycle      | Cyclic               | Server sends at fixed intervals                   |
| 4     | ServerOnChange   | OnChange             | Server sends only when value changes              |
| 5     | ServerCycle2     | CyclicInContext      | Cyclic in the owning task; cycle field = ContextMask |
| 6     | ServerOnChange2  | OnChangeInContext    | OnChange in the owning task; cycle field = ContextMask |
| 10    | Client1Request   | —                    | Single notification then auto-delete              |

### Standard Modes (3, 4)

ServerCycle and ServerOnChange are supported on TwinCAT 2 and 3. Beckhoff (AdsTransMode): they are "bound to the 'default' task of the addressed target. In case of the PLC target (e.g. Port 851) the default task is the first configured task. Each time the 'default' task has finished its cycle the realtime system will check for the expired cycle time and sends the AdsNotification." AdsNotificationAttrib adds: "The smallest possible value for nCycleTime is the cycle time of the ADS server; for the PLC, this is the task cycle time."

Consequences, all measured on TwinCAT 3:
- **The first task's cycle is the floor.** With a 10 ms first task, a 1 ms CycleTime delivers every 10 ms, even when the variable is written by a 1 ms task. To get 1 ms, the 1 ms task has to be the first task, i.e. `TwinCAT_SystemInfoVarList._TaskInfo[1]` (read `_TaskInfo[1].TaskName` to check). Measured: once the 1 ms task was `_TaskInfo[1]`, ServerCycle at 1 ms delivered every 1.00 ms for 100 tags. The order is fixed when the PLC project is built, sorted by task priority at that time (priority 1 first); the task's ADS port does not matter. Changing a priority and activating the configuration is not enough: the PLC project has to be rebuilt and downloaded before `_TaskInfo[1]`, and with it the notification task, changes.
- **A disabled first task stops every mode 3/4 notification.** Subscribing still succeeds and returns handles, but no sample of any mode 3/4 subscription arrives; in-context subscriptions (modes 5/6) on other tasks keep delivering. Re-enabling the task, even with no program in it, restores delivery.
- CycleTime and MaxDelay apply as documented above the floor (100 ms in, 100 ms out).

TwinCAT 2 delivered 1 ms in modes 3/4 (measured up to about 100 tags).

### InContext Modes (5, 6)

ServerCycle2 (CyclicInContext) and ServerOnChange2 (OnChangeInContext) bind the check to a chosen task instead of the default one. Beckhoff: the cycle-time parameter "is interpreted as task context number ContextMask. This can be important, if the notifications have to be synchron with specific tasks, but should not be used in the default case."

- **The cycle-time field carries the ContextMask, not a time.** Sending a time there (for example 10 ms = 100000 ticks) names a context that does not exist, and TwinCAT 3 refuses the request with `0x070B`. Contexts that exist deliver, context 0 (the first task) included; on PLCs with three tasks, contexts 0-2 delivered and 3 and above were refused at subscribe.
- **No time is requested.** The check runs every cycle of the owning task: with a 1 ms task, ServerCycle2 delivers every 1 ms.
- **Load is per notification and per task cycle.** On a 1 ms task every registration is checked a thousand times a second, inside that task's real-time budget.
- **TwinCAT 2 accepts modes 5/6 and never sends a sample.** Measured on two TwinCAT 2 PLCs with four tasks each: cycle field 0-5 and 100000, on variables of three different tasks, all accepted, no sample ever delivered.

Measured behaviour per mode (TwinCAT 3 on a CX8190 with 3.1.4024 and a CX7000 with 3.1.4026):

| Mode                | TwinCAT 2                       | TwinCAT 3                                          |
|---------------------|---------------------------------|----------------------------------------------------|
| ServerCycle (3)     | Works                           | Works; first task's cycle is the floor             |
| ServerOnChange (4)  | Works                           | Works; first task's cycle is the floor             |
| ServerCycle2 (5)    | Accepted, never sends a sample  | Cycle field = ContextMask; runs at the owning task's cycle; unknown context refused with `0x070B` |
| ServerOnChange2 (6) | Accepted, never sends a sample  | Cycle field = ContextMask; runs at the owning task's cycle; unknown context refused with `0x070B` |

### Notification limits

Beckhoff gives three figures:
- "We recommend to announce not more than 550 notifications per device. Otherwise increase the payload by working with structures or use sum commands." (ADS protocol)
- "Per ADS-Port a limited number of 550 notifications are available."
- "A system limit for server side notification registrations is 1024." (AdsTransMode)

Beckhoff states the 550 figure once per device and once per ADS port.

### Send stall on TwinCAT CE 2.10

A TwinCAT CE 2.10 device (system 2.10 build 1320, router 2.10) unregisters a notification client when it cannot send to it for a moment. Measured with 200 cyclic notifications at 100 ms, about 48 KB/s in 191-byte frames, and a stall injected by not reading the socket:

- During a 1.3 s zero window the device sent nothing: no zero-window probe, no reset.
- When the window opened it sent about 34 KB, roughly 180 frames, and then no notification frame again. The data generated during the stall beyond that was not sent.
- Every delete of the client's handles then answered `0x0715`, and the router's free memory rose above its level before the subscriptions.
- The connection stayed up. Reads answered in about 10 ms, and a new AddDeviceNotification on the same connection delivered at once.

The tolerated stall shrinks with the data rate: 100 notifications at 100 ms survived 2 s and not 5 s; 550 did not survive 1 s. A MaxDelay of 1 s or 5 s did not change the rate on the wire or the result. Over Wi-Fi, ordinary drops were enough with 200 or more notifications at 100 ms; on cable, 550 ran 15 minutes without a stop. A TwinCAT 2.11 device and two TwinCAT 3 devices held a 10 s stall and sent the backlog afterwards. This device has no event logger port (110 answers `0x0006`), so nothing on it reports the event.

### Registrations per client

A registration belongs to the client's AMS address, not to its TCP connection. Measured with 550 cyclic registrations at 100 ms on four PLCs, the client reconnecting from the same AMS address:

| After | TwinCAT 3 (CX8190, CX7000), TwinCAT 2.11 | TwinCAT 2.10 CE |
|---|---|---|
| a connection closed while the PLC could still send | registrations keep sending on the new connection until deleted; nothing sent before arrives again | client dropped; deletes answer `0x0715` |
| a 20 s stall with the PLC's TCP send window closed | registrations gone: deletes answer `0x0714` (TwinCAT 3) or `0x0715` (TwinCAT 2.11) | client dropped; deletes answer `0x0715` |

Data the PLC produced while it could not send is not delivered later. Stalls shorter than 20 s were not measured.

Measured: 1000 registrations per client worked at 100 ms on four PLCs (two TwinCAT 2, two TwinCAT 3); past roughly 1600-1800 a TwinCAT 2 runtime stopped with a page fault instead of returning an error. The PLC cost is per notification rather than per byte: one 22 KB struct array as a single notification ran at 10 ms where 550 separate struct notifications carrying the same 22 KB did not.

---

## Task Diagnostics

Every real-time task has its own ADS port on the target, separate from the PLC runtime port, and answers there with the counters TwinCAT XAE shows on the task's **Online** tab (CPU, Total, Exceed counter). Beckhoff documents the Online tab ([Online Display of Task Load](https://infosys.beckhoff.com/content/1033/tcsystemmanager/1086732427.html)) and a PLC function block for the counter ([FB_ReadTaskExceedCounter](https://infosys.beckhoff.com/content/1031/tcplclib_tc2_system/11267603979.html), Tc2_System ≥ 3.4.25.0), but not the ADS addresses; those below were found by capturing XAE and by probing.

### Task ports

| Platform | Where the port comes from | Observed |
|---|---|---|
| TwinCAT 3 | `TwinCAT_SystemInfoVarList._TaskInfo[n].AdsPort` | 350, 351, 352 (one per task) |
| TwinCAT 2 | no task table over ADS; the PLC runtime's tasks, listed as Task 0-3 under the run-time in the System Manager's Priorities tab, answer on the runtime port + 1 ... + 4 (Task 0 on 802 for Run-Time 1 on 801; Run-Time 2 has its communication port on 811), in the order of the PLC's `SystemTaskInfoArr`. "Additional Tasks" start at port 301 ([System Manager](https://infosys.beckhoff.com/content/1033/tcsystemmanager/1086539147.html)); on the TwinCAT 2 PLCs measured those slots answered as `NO_NAME_DEVICE` with all counters 0 | 802-805 (four PLC tasks), 301-305 and 340 empty |

The order of `_TaskInfo[]` is the task priority as of the last PLC build (see [Transmission Modes](#transmission-modes)); `_TaskInfo[1]` is the task that services ServerCycle/ServerOnChange notifications.

### Index group 0xF200 on a task port

| Offset | Size | Content |
|---|---|---|
| `0x000` | 16 | four 32-bit words; on TwinCAT 3: cycles run, CPU time (100 ns ticks), total time from start to end of a cycle including preemption (100 ns ticks), and a fourth word that read 0 |
| `0x100` | 4 | **exceed counter**: cycles that overran the cycle time, the value XAE shows; read with ADS Read (cmd 2) exactly as XAE does |

- The words at offset `0x000` are free-running 32-bit counters. CPU time wraps after 2^32 × 100 ns ≈ 7 minutes of computing, so load is taken from two snapshots: CPU delta / (cycle delta × cycle time). Measured: a 1 ms task at 40% on a CX8190, the same figure the PLC program measures for itself.
- A read of `0xF200/0x000` with 4 bytes is refused with `0x0705` (invalid size); 16 bytes are accepted.
- Exceed counter values read over ADS matched XAE exactly on two TwinCAT 3 PLCs (61 and 41 on one, 476 on the other).
- On TwinCAT 2 the same layout holds for the first three words (cycles, CPU, total), matched against the PLC program's own `SystemTaskInfoArr` exec times; TwinCAT 2.10 leaves the CPU word at 0, and the fourth word is an unrelated large value. Task ports carry no name (`ReadDeviceInfo` answers `NO_NAME_DEVICE`) and there is no cycle time over ADS, so load is computed with the cycle time measured between two reads, and with the total time where CPU time is 0. Checked against a known load on TwinCAT 2.10: with a PLC program burning 70% of a 10 ms task (7.0 ms by its own `SystemTaskInfoArr` reading), the total-time load read 70.2% and the real-time CPU load 78%, as `TC_CpuUsage` reported. Overruns on TwinCAT 2.10 were forced by raising that load to 120% (12.1 ms in the 10 ms cycle): the exceed counter at `0xF200/0x100` on the task's port went from 1 to 536 in step with the PLC program's own count of `cycleTimeExceeded` cycles (also 536), and with the System Manager's exceed counter. The tasks that did not overrun stayed at 0.
- Other groups answering on task ports, contents unknown: `0xF013`, `0xF015`, `0xF078`, `0xF088`, `0xF091` (TwinCAT 3), `0xF064` (TwinCAT 2).

### Real-time CPU load (port 200)

The real-time system answers on AMS port 200 with the CPU load that the `TC_CpuUsage` function block and XAE's real-time Online tab show:

| Index group | Index offset | Size | Content | TwinCAT 2 | TwinCAT 3 |
|---|---|---|---|---|---|
| `1` | `6` | 4 | CPU load of the real-time system, % | yes | yes |
| `1` | `7` | 4 | configured CPU limit for the real-time system, % | yes | yes |
| `1` | `0xF` | 24 | six words, the block XAE reads: 0, two small values that fluctuate (meaning unknown), 0, CPU load %, CPU limit % | refused (`0x0703`) | yes |

Measured: the load at offset 6 equalled the PLC's own `TC_CpuUsage` within 2 percentage points on four PLCs (two TwinCAT 2, two TwinCAT 3), and the "Real Time Usage" of the TwinCAT 2 System Manager; the limit read 90 and 80 on the two TwinCAT 2 PLCs and 100 on the two TwinCAT 3 PLCs.

### Symbol handles

A symbol handle belongs to the symbol name, not to the connection. On four PLCs (two TwinCAT 2, two TwinCAT 3), 300 connections from 300 different AMS source ports that each requested the same 550 names, and closed without releasing them, received the same 550 handle numbers every time; the runtime only counts references, which an earlier probe pushed to 2 million without harm. Reconnects, process restarts and crashed clients therefore do not fill the handle table as long as they ask for the same variables. The table grows with distinct names: each of these PLCs handed out 24,000-33,000 distinct handles in one session without refusing.

Handles outlive the TCP connection: a handle taken on a connection that dropped still reads its variable from a new connection, also after 16-20 hours with no contact. Nothing releases it until the runtime restarts or the device is power-cycled, which clear every handle. A client that looks its names up again after a reconnect therefore leaves one reference per name behind on each reconnect.

- After a runtime restart that the client did not notice, TwinCAT 3 and TwinCAT 2.11 hand out the same numbers again, to other variables. On two TwinCAT 3 PLCs, 50 of 50 old numbers that overlapped read another variable's value with no error. TwinCAT 3 keeps its symbol version across such a restart, so the version cannot tell.
- Handles are global, not per client: a second client with another NetID could read and release the first client's handle, after which it was gone for both.

The leftover references are counters on handle numbers that already exist: they take no further handle slots, no router memory, and 2 million on one name changed nothing measurable.

`AdsParseSymbol no more unused handles!` in the PLC's event log is the pool growing (see
[Symbol handle pool](#symbol-handle-pool)): a batch of handle requests ran past the current pool
after a restart, not leaked handles.

### Router status (port 1)

Read `IndexGroup 1, IndexOffset 1`, 32 bytes on AMS port 1:
`maxMem, maxMemAvail, regPorts, regDrivers, regTransports, debugWindow, mailboxSize, mailboxUsedEntries`
(u32 each). Beckhoff's `ST_TcRouterStatusInfo` documents only the first four plus a debug flag. On
four PLCs (two TwinCAT 2, two TwinCAT 3) the mailbox fields read 0, idle and during overloads that dropped every
notification. `maxMemAvail` returns to its idle value about 2 s after a subscribe, while the PLC
still has the notifications registered. Router memory therefore reflects messages in flight, not
registered notifications. `IndexGroup 2, IndexOffset 1` lists the registered AMS ports, 48 bytes
each: u32, u16 port, u16, u32 type, u32 flags, name[32]. It is static.

No ADS-readable value on the PLC reports registered notifications, a client's notification queue,
or dropped samples. An overloaded runtime keeps the registrations (deleting them succeeds) and
stops sending. The router logs `MailboxFull` when its mailbox fills.

### Event logger (port 132)

TwinCAT 3's EventLogger publisher is AMS port 132. Logged events are a ReadWrite of
`IndexGroup 0xC8, IndexOffset 2` with the 16-byte header `u32 1, u16 200, u16 0, u32 4, u32 N` and a
read length of `N*1024+0x20`; the answer header carries command 201, the count at +0x10 and the data
offset at +0x14. Active alarms are a Read of `IndexGroup 0xC8, IndexOffset 1`. A subscription to new
events is an AddDeviceNotification on `IndexGroup 0x309, IndexOffset 0`, 8 KB. On a CX8190 that
subscription delivered only a constant 16-byte frame every 500 ms, and the logged-events read
returned 0 events, while TwinCAT XAE showed the PLC's `AdsParseSymbol` messages; XAE receives those
another way.

---

## ADS States

| Value | State        | Description               |
|-------|-------------|---------------------------|
| 0     | Invalid     | Invalid state             |
| 1     | Idle        | Idle                      |
| 2     | Reset       | Resetting                 |
| 3     | Init        | Initializing              |
| 4     | Start       | Starting                  |
| 5     | Run         | Running (normal operation)|
| 6     | Stop        | Stopped                   |
| 7     | SaveCfg     | Saving configuration      |
| 8     | LoadCfg     | Loading configuration     |
| 9     | PowerFailure| Power failure detected    |
| 10    | PowerGood   | Power restored            |
| 11    | Error       | Error state               |
| 12    | Shutdown    | Shutting down             |
| 13    | Suspend     | Suspended                 |
| 14    | Resume      | Resuming                  |
| 15    | Config      | Config mode               |
| 16    | Reconfig    | Restart in config mode    |
| 17    | Stopping    | Stopping                  |
| 18    | Incompatible| Incompatible              |
| 19    | Exception   | Exception                 |

Values 17 to 19 are defined by Beckhoff (`ADSSTATE_STOPPING`, `ADSSTATE_INCOMPATIBLE`,
`ADSSTATE_EXCEPTION`); Beckhoff documents no cause for them. Observed (2026-12-02): a CX7000
(TwinCAT 3.1.4026, TC/RTOS) reported 19 on the system service port (10000) a few minutes after
its AMS router ran nearly full under 550 cyclic notifications; it sent no notifications after.

---

## AMS Ports

| Port | Service                          |
|------|----------------------------------|
| 100  | Logger                           |
| 200  | Real-time system                 |
| 290  | Real-time trace                  |
| 300  | I/O                              |
| 400  | SPS (TwinCAT 2 legacy)          |
| 500  | NC                               |
| 550  | ISG (Interpolation)             |
| 600  | PCS                              |
| 801  | PLC Runtime 1 (TC2 & TC3)       |
| 811  | PLC Runtime 2                    |
| 821  | PLC Runtime 3                    |
| 831  | PLC Runtime 4                    |
| 851  | PLC Runtime 1 (TC3 preferred)   |

TwinCAT 2 uses ports 801-831. TwinCAT 3 introduced port 851+ but also supports the legacy range.

---

## Return Codes

Every ADS response includes a ReturnCode (UINT32). Value `0x0000` means success.

Errors can occur at two levels:
- **AMS level** — the Error Code field in the AMS header (routing failures, target not found)
- **ADS level** — the Result/Error field in the command response (invalid group, symbol not found)

### Global Errors (0x01 — 0x1E)

| Code   | Name                        | Description                                          |
|--------|-----------------------------|------------------------------------------------------|
| 0x0001 | InternalError               | Internal error                                       |
| 0x0002 | NoRtime                     | No real-time                                         |
| 0x0003 | AllocLockedMemError         | Allocation locked memory error                       |
| 0x0004 | InsertMailboxError          | Mailbox full, ADS message could not be sent          |
| 0x0005 | WrongReceiveHmsg           | Wrong receive HMSG                                   |
| 0x0006 | TargetPortNotFound          | Target port not found, ADS server not started        |
| 0x0007 | TargetNotFound              | Target machine not found, AMS route not found        |
| 0x0008 | UnknownCommandID            | Unknown command ID                                   |
| 0x0009 | BadTaskID                   | Invalid task ID                                      |
| 0x000A | NoIO                        | No IO                                                |
| 0x000B | UnknownAdsCommand           | Unknown ADS command                                  |
| 0x000C | Win32Error                  | Win32 error                                          |
| 0x000D | PortNotConnected            | Port not connected                                   |
| 0x000E | InvalidAdsLength            | Invalid ADS length                                   |
| 0x000F | InvalidAmsNetID             | Invalid AMS Net ID                                   |
| 0x0010 | LowInstallLevel             | Installation level too low (TC2 license error)       |
| 0x0011 | NoDebugAvailable            | No debugging available                               |
| 0x0012 | PortDisabled                | Port disabled, system service not started            |
| 0x0013 | PortAlreadyConnected        | Port already connected                               |
| 0x0014 | AdsSyncW32Error             | ADS Sync Win32 error                                 |
| 0x0015 | AdsSyncTimeout              | ADS Sync timeout                                     |
| 0x0016 | AdsSyncAmsError             | ADS Sync AMS error                                   |
| 0x0017 | AdsSyncNoIndexMap           | No index map for ADS Sync available                  |
| 0x0018 | InvalidAdsPort              | Invalid ADS port                                     |
| 0x0019 | NoMemory                    | No memory                                            |
| 0x001A | TcpSendError                | TCP send error                                       |
| 0x001B | HostUnreachable             | Host unreachable                                     |
| 0x001C | InvalidAmsFragment          | Invalid AMS fragment                                 |
| 0x001D | TlsSendError                | TLS send error, secure ADS connection failed         |
| 0x001E | AccessDenied                | Access denied, secure ADS access denied              |

### Router Errors (0x0500 — 0x050D)

| Code   | Name                  | Description                                    |
|--------|-----------------------|------------------------------------------------|
| 0x0500 | NoLockedMemory        | Locked memory cannot be allocated              |
| 0x0501 | ResizeMemory          | Router memory size could not be changed        |
| 0x0502 | MailboxFull           | Maximum number of messages reached             |
| 0x0503 | DebugBoxFull          | Debug mailbox full                             |
| 0x0504 | UnknownPortType       | Unknown port type                              |
| 0x0505 | NotInitialized        | Router is not initialized                      |
| 0x0506 | PortAlreadyInUse      | Port number is already assigned                |
| 0x0507 | NotRegistered         | Port not registered                            |
| 0x0508 | NoMoreQueues          | Maximum number of ports reached                |
| 0x0509 | InvalidPort           | Invalid port                                   |
| 0x050A | NotActivated          | TwinCAT router not active                      |
| 0x050B | FragmentBoxFull       | Fragment mailbox full                          |
| 0x050C | FragmentTimeout       | Fragment timeout                               |
| 0x050D | ToBeRemoved           | Port is being removed                          |

### Device/ADS Errors (0x0700 — 0x0739)

| Code   | Name                       | Description                                    |
|--------|----------------------------|------------------------------------------------|
| 0x0700 | Error                      | General device error                           |
| 0x0701 | ServiceNotSupported        | Service not supported by server                |
| 0x0702 | InvalidGroup               | Invalid index group                            |
| 0x0703 | InvalidOffset              | Invalid index offset                           |
| 0x0704 | InvalidAccess              | Reading/writing not permitted                  |
| 0x0705 | InvalidSize                | Parameter size not correct                     |
| 0x0706 | InvalidData                | Invalid parameter value(s)                     |
| 0x0707 | NotReady                   | Device is not in a ready state                 |
| 0x0708 | Busy                       | Device is busy                                 |
| 0x0709 | InvalidContext             | Invalid operating system context               |
| 0x070A | NoMemory                   | Out of memory                                  |
| 0x070B | InvalidParam               | Invalid parameter value(s)                     |
| 0x070C | NotFound                   | Not found (files, ...)                         |
| 0x070D | Syntax                     | Syntax error in command or file                |
| 0x070E | Incompatible               | Objects do not match                           |
| 0x070F | Exists                     | Object already exists                          |
| 0x0710 | SymbolNotFound             | Symbol not found                               |
| 0x0711 | SymbolVersionInvalid       | Symbol version invalid, reload symbols         |
| 0x0712 | InvalidState               | Server is in invalid state                     |
| 0x0713 | TransModeNotSupported      | ADS TransMode not supported                    |
| 0x0714 | NotifyHandleInvalid        | Notification handle is invalid                 |
| 0x0715 | ClientUnknown              | Notification client not registered             |
| 0x0716 | NoMoreHandles              | No more notification handles available         |
| 0x0717 | InvalidWatchSize           | Notification size too large                    |
| 0x0718 | NotInitialized             | Device not initialized                         |
| 0x0719 | Timeout                    | Device has a timeout                           |
| 0x071A | NoInterface                | Query interface failed                         |
| 0x071B | InvalidInterface           | Wrong interface required                       |
| 0x071C | InvalidClsID               | Class ID is invalid                            |
| 0x071D | InvalidObjID               | Object ID is invalid                           |
| 0x071E | Pending                    | Request is pending                             |
| 0x071F | Aborted                    | Request is aborted                             |
| 0x0720 | Warning                    | Signal warning                                 |
| 0x0721 | InvalidArrayIndex          | Invalid array index                            |
| 0x0722 | SymbolNotActive            | Symbol not active, release handle and retry    |
| 0x0723 | AccessDenied               | Access denied                                  |
| 0x0724 | LicenseNotFound            | Missing license                                |
| 0x0725 | LicenseExpired             | License expired                                |
| 0x0726 | LicenseExceeded            | License exceeded                               |
| 0x0727 | LicenseInvalid             | License invalid                                |
| 0x0728 | LicenseSystemID            | License invalid system ID                      |
| 0x0729 | LicenseNoTimeLimit         | License not limited in time                    |
| 0x072A | LicenseFutureIssue         | License issue time in the future               |
| 0x072B | LicenseTimeToLong          | License time period too long                   |
| 0x072C | Exception                  | Exception at system startup                    |
| 0x072D | LicenseDuplicated          | License file read twice                        |
| 0x072E | SignatureInvalid           | Invalid signature                              |
| 0x072F | CertificateInvalid         | Invalid public key certificate                 |
| 0x0730 | LicenseOemNotFound         | Public key not known from OEM                  |
| 0x0731 | LicenseRestricted          | License not valid for this system ID           |
| 0x0732 | LicenseDemoDenied          | Demo license prohibited                        |
| 0x0733 | InvalidFuncID              | Invalid function ID                            |
| 0x0734 | OutOfRange                 | Outside the valid range                        |
| 0x0735 | InvalidAlignment           | Invalid alignment                              |
| 0x0736 | LicensePlatform            | Invalid platform level                         |
| 0x0737 | ForwardPL                  | Context forward to passive level               |
| 0x0738 | ForwardDL                  | Context forward to dispatch level              |
| 0x0739 | ForwardRT                  | Context forward to real-time                   |

### Client Errors (0x0740 — 0x0756)

| Code   | Name                       | Description                                    |
|--------|----------------------------|------------------------------------------------|
| 0x0740 | Error                      | Client error                                   |
| 0x0741 | InvalidParameter           | Invalid parameter at service call              |
| 0x0742 | ListEmpty                  | Polling list is empty                          |
| 0x0743 | VarUsed                    | Var connection already in use                  |
| 0x0744 | DuplicateInvokeID          | Invoke ID already in use                       |
| 0x0745 | SyncTimeout                | Timeout elapsed, remote not responding         |
| 0x0746 | W32Error                   | Error in Win32 subsystem                       |
| 0x0747 | TimeoutInvalid             | Invalid client timeout value                   |
| 0x0748 | PortNotOpen                | ADS port not opened                            |
| 0x0749 | NoAmsAddress               | No AMS address                                 |
| 0x0750 | SyncInternal               | Internal error in ADS sync                     |
| 0x0751 | AddHash                    | Hash table overflow                            |
| 0x0752 | RemoveHash                 | Key not found in hash table                    |
| 0x0753 | NoMoreSymbols              | No more symbols in cache                       |
| 0x0754 | SyncResponseInvalid        | Invalid response received                      |
| 0x0755 | SyncPortLocked             | Sync port is locked                            |
| 0x0756 | RequestCancelled           | Request was cancelled                          |

### RTime Errors (0x1000 — 0x101A)

| Code   | Name                       | Description                                    |
|--------|----------------------------|------------------------------------------------|
| 0x1000 | Internal                   | Internal fatal error in real-time system       |
| 0x1001 | BadTimerPeriods            | Timer value not valid                          |
| 0x1002 | InvalidTaskPtr             | Task pointer has invalid value zero            |
| 0x1003 | InvalidStackPtr            | Stack pointer has invalid value zero           |
| 0x1004 | PrioExists                 | Requested task priority already assigned       |
| 0x1005 | NoMoreTcb                  | No free TCB available (max 64)                 |
| 0x1006 | NoMoreSemas                | No free semaphores available (max 64)          |
| 0x1007 | NoMoreQueues               | No free queue available (max 64)               |
| 0x100D | ExtIrqAlreadyDef           | External sync interrupt already applied        |
| 0x100E | ExtIrqNotDef               | No external sync interrupt applied             |
| 0x100F | ExtIrqInstallFailed        | External sync interrupt application failed     |
| 0x1010 | IrqlNotLessOrEqual         | Service called in wrong context                |
| 0x1017 | VmxNotSupported            | Intel VT-x extension not supported             |
| 0x1018 | VmxDisabled                | Intel VT-x extension not enabled in BIOS       |
| 0x1019 | VmxControlsMissing         | Missing feature in Intel VT-x extension        |
| 0x101A | VmxEnableFails             | Enabling Intel VT-x failed                     |

### TCP/Winsock Errors

| Code   | Name            | Description                                  |
|--------|-----------------|----------------------------------------------|
| 0x274C | TimedOut        | Connection timed out, host unreachable       |
| 0x274D | ConnRefused     | Connection refused, host not responding      |
| 0x2751 | HostDown        | Host is down, connection actively refused    |

---

## TwinCAT 2 vs TwinCAT 3 Differences

### Sum Command Support

| Command                    | Group  | TC2 | TC3 |
|----------------------------|--------|-----|-----|
| SumRead (basic)            | 0xF080 | Yes | Yes |
| SumWrite                   | 0xF081 | Yes | Yes |
| SumReadWrite               | 0xF082 | Yes | Yes |
| SumReadEx                  | 0xF083 | Yes | Yes |
| SumReadEx2                 | 0xF084 | No  | Yes |
| SumAddDeviceNotification   | 0xF085 | No  | Yes |
| SumDeleteDeviceNotification| 0xF086 | No  | Yes |

Unsupported commands return `0x0701` (service not supported).

### Transmission Modes

See the per-mode table in [InContext Modes (5, 6)](#incontext-modes-5-6). In short: TwinCAT 2
accepts modes 5/6 and never sends a sample; TwinCAT 3 runs them in the task named by the
ContextMask.

### Symbol System

| Feature                    | TC2               | TC3                  |
|----------------------------|-------------------|----------------------|
| SymbolUploadInfo2 (0xF00F) | Not available     | Available            |
| SymbolUploadInfo (0xF00C)  | Available         | Available            |
| Enum types                 | Flattened to base INT/DINT | Full enum metadata |
| Chunked symbol download    | Unverified        | Supported            |
| Extended symbol data       | Not present       | TypeGuid, Attributes, ExtendedFlags |
| ContextMask in flags       | Always 0          | Task index - 1 (0 = first task) |

### Ports

| Runtime   | TC2  | TC3           |
|-----------|------|---------------|
| PLC RT 1  | 801  | 851 (preferred), 801 also works |
| PLC RT 2  | 811  | 811           |
| PLC RT 3  | 821  | 821           |
| PLC RT 4  | 831  | 831           |

---

## Packet Walkthrough

This section shows a complete ADS Read request and response at the byte level, illustrating how a client reads 4 bytes from a PLC variable.

### Scenario

- Client IP: `192.168.1.10`, AMS NetID: `192.168.1.10.1.1`, AMS port: `10500`
- PLC IP: `192.168.1.100`, AMS NetID: `192.168.1.100.1.1`, AMS port: `851`
- Operation: Read 4 bytes from index group `0xF005` (SymbolValueByHandle), offset `0x0000002A` (handle 42)
- Invoke ID: `1`

### Step 1: TCP Connection

Client opens a TCP connection to `192.168.1.100:48898`.

> Before this, a route must exist on the PLC mapping the client's NetID to its IP. Routes can be pre-configured or added via UDP port 48899.

### Step 2: ADS Read Request

The client sends a single TCP packet containing the AMS/TCP header, AMS header, and ADS Read command data.

```text
Complete packet (50 bytes):

AMS/TCP Header (6 bytes):
  00 00             Reserved + System (normal ADS packet)
  2C 00 00 00       Length = 44 (32-byte AMS header + 12-byte ADS data)

AMS Header (32 bytes):
  C0 A8 01 64 01 01 Target NetID = 192.168.1.100.1.1
  53 03             Target Port = 851 (0x0353)
  C0 A8 01 0A 01 01 Source NetID = 192.168.1.10.1.1
  14 29             Source Port = 10500 (0x2914)
  02 00             Command = 2 (Read)
  04 00             State = 4 (request)
  0C 00 00 00       ADS Data Length = 12
  00 00 00 00       Error Code = 0
  01 00 00 00       Invoke ID = 1

ADS Data — Read Request (12 bytes):
  05 F0 00 00       Index Group = 0xF005 (SymbolValueByHandle)
  2A 00 00 00       Index Offset = 42 (handle)
  04 00 00 00       Read Length = 4
```

### Step 3: ADS Read Response

The PLC responds with the requested data. In this example, the variable holds the DINT value `1234` (0x000004D2).

```text
Complete packet (50 bytes):

AMS/TCP Header (6 bytes):
  00 00             Reserved + System
  2C 00 00 00       Length = 44 (32-byte AMS header + 12-byte ADS data)

AMS Header (32 bytes):
  C0 A8 01 0A 01 01 Target NetID = 192.168.1.10.1.1  (swapped — response goes back)
  14 29             Target Port = 10500
  C0 A8 01 64 01 01 Source NetID = 192.168.1.100.1.1
  53 03             Source Port = 851
  02 00             Command = 2 (Read)
  05 00             State = 5 (response)
  0C 00 00 00       ADS Data Length = 12
  00 00 00 00       Error Code = 0 (AMS-level OK)
  01 00 00 00       Invoke ID = 1 (matches request)

ADS Data — Read Response (12 bytes):
  00 00 00 00       Result = 0x0000 (ADS-level OK)
  04 00 00 00       Data Length = 4
  D2 04 00 00       Data = 1234 (DINT, little-endian)
```

### Step 4: Matching Request to Response

The client matches the response to the request using the **Invoke ID** (1). Multiple requests can be in flight simultaneously — each gets a unique Invoke ID. The response's State field changes from `0x0004` (request) to `0x0005` (response), and the Source/Target addresses are swapped.

### Error Levels

Errors can occur at two independent levels:

1. **AMS Error Code** (offset 24 in AMS header): Routing or transport failures. If non-zero, the ADS data may be absent or invalid.
2. **ADS Result** (first 4 bytes of response data): Command-level errors like "symbol not found" or "invalid group". The AMS Error Code is 0 in this case — the packet was delivered, but the command failed.

### Full Session: Connect → Read Symbol → Disconnect

A typical session to read a PLC variable by name:

```text
1. TCP connect to PLC:48898
        │
2. ReadWrite (cmd 9) to 0xF003 (SymbolHandleByName)
   Write: "MAIN.myVar\0" (symbol name, null-terminated)
   Read:  4 bytes → handle (e.g., 42)
        │
3. Read (cmd 2) to 0xF005 (SymbolValueByHandle)
   Group=0xF005, Offset=42 (handle), Length=4
   Read:  4 bytes → raw value (e.g., 1234)
        │
4. Write (cmd 3) to 0xF006 (SymbolReleaseHandle)
   Group=0xF006, Offset=0, Data=handle (42)
   Response: 4-byte return code
        │
5. TCP close
```

Each step is one ADS request/response pair. Step 2 uses ReadWrite because it sends data (the name) and receives data (the handle) in one round-trip. Step 3 is a pure Read. Step 4 is a pure Write.

---

## Secure ADS (ADS over TLS)

Introduced in TwinCAT 3.1 Build 4024.0. Uses **TLS 1.2 with mutual authentication (mTLS)** on TCP port **8016**.

### Key Differences from Standard ADS

- Uses port 8016 instead of 48898
- **Omits the 6-byte AMS/TCP framing header** inside the TLS tunnel (TLS record layer provides framing)
- Adds a TlsConnectInfo handshake after TLS establishment

### Authentication Methods

1. **Self-Signed Certificates (SSC)** — auto-generated, TOFU with SHA-256 fingerprint pinning
2. **Pre-Shared Keys (PSK)** — TLS-PSK, no certificates needed, no expiration
3. **Customer CA Certificates** — shared CA trust

### TLS Error Codes

- `0x001D` — TLS send error, secure ADS connection failed
- `0x001E` — Access denied, secure ADS access denied

---

## Routes and Reply Delivery

### Network Ports

| Port | Protocol | Purpose | Configurable |
|------|----------|---------|--------------|
| 48898 | TCP | ADS/AMS data channel — all ADS commands, responses, and notifications | Yes (TwinCAT System Manager) |
| 48899 | UDP | AMS route registration — Beckhoff proprietary protocol | No (fixed by Beckhoff convention) |

Both ports must be reachable from the client to the PLC. If UDP 48899 is blocked,
route registration fails but ADS communication works if a route already exists on the PLC.

### Route Registration

UDP port 48899 is used for route management. Packet format:
- Header: cookie `0x71146603` + invoke ID + service ID + AMS address + tag count
- Tags: NetID, password, computer name, route name, username

#### What a route stores (observed)

Measured on TwinCAT 3.1 build 4026 with the client in a container behind NAT (bridge network):

- The route stores the NetID from the packet's NetID tag and, as its address, the source IP of
  the UDP packet after NAT. A NetID built from the container's own, unreachable IP worked.
- A host IP or `computerName` tag in the packet did not change the stored address.
- With no route for the source NetID, the PLC closes the TCP connection on the first ADS
  command; the client sees `EOF` or `connection reset by peer`.
- TCP connections opened before the route existed may be reset by the PLC after registration.
- Credentials (user name, password) are needed only to create a route. With the route present,
  a client using that route's NetID connected on the first attempt without credentials and
  without registering again.

On TwinCAT 2 (one PLC, same NAT setup) replies arrived only when the advertised host IP was
reachable from the PLC; with an unreachable or fictional one, registration reported success and
every request then timed out (see [Reply delivery](#reply-delivery)). Unresolved: whether
TwinCAT 2 stores the advertised IP as the route address or the UDP source IP as TwinCAT 3 does.
Both TwinCAT 2 runs with a reachable IP reused a route that already existed, so creating a fresh
route with a reachable IP was not observed directly.

#### Route table

- `ListRoutes` on AMS port 10000 reads the runtime route table.
- Restarting TwinCAT clears runtime-only route entries and reloads `StaticRoutes.xml`.
- `DeleteRoute` (0x322) reports success without deleting on some firmware (firmware versions not
  recorded).
- The route dialog's `Unidirectional` checkbox controls whether the runtime accepts ADS calls
  from the peer ("TwinCAT will not accept any ADS command calls from the opposite target system
  via the associated route"), not which socket it answers on.

### Route resolution

- **Inbound connections are accepted by source IP.** A connection is accepted when its source
  IP is the address of a route. One IP may be the address of several routes, so it may allow
  several NetIDs.
- **The last two NetID octets are a sub-address.** `x.x.x.x.1.1` and `x.x.x.x.9.9` are the same
  target and share one route. Measured on TwinCAT 2: a never-registered NetID ending in `.9.9`
  was served through the existing route of the same host's `.1.1` NetID.

### Reply delivery

The router sends a reply over a live connection it holds for the target NetID. When it holds
none, it dials the address stored in the route on TCP 48898. Both branches were seen on the same
TwinCAT 3 device; which one is taken depends on the router's state, not on the TwinCAT version.

- **TwinCAT 2** (one PLC, client behind NAT): replies were delivered by dialing the address
  stored in the route. Behind NAT with an unreachable address, route registration reported
  success, the TCP connection was re-established, and every request timed out with no
  connection error.
- **TwinCAT 3** (CX7000, 3.1.4026): for weeks the device answered only on connections it opened
  to the client on 48898. Requests were accepted on the client's connection; the responses
  arrived on the device's own. A client that only dials out lost every reply and saw timeouts on
  a healthy TCP connection.
- **It stopped.** A retest of the same device, firmware unchanged and with a listener on the
  client to count dial-backs, saw 0 inbound connections: `ListRoutes` and a connect on port 851
  were answered on the client's connection. A CX8190 with 3.1.4024 behaved the same. Between
  the two runs, extra routes (several of them covering the same source IP as the real client)
  had been removed, leaving four. Suspected cause, unconfirmed: several routes for one source IP
  make it ambiguous which NetID an inbound connection registers under, so the router finds no
  live connection for the NetID it replies to. Not separated from a plainer cause: a restart
  alone clears runtime-only entries, and whether the device was restarted between the runs is
  unknown.

While replies came over the client's connection (TwinCAT 3.1.4026), notifications did too.
Whether notifications also follow the dial branch was not measured separately.

---

## Limits and Recommendations

| Limit | Value | Source |
|-------|-------|--------|
| Max sub-commands per sum request | 500 | Beckhoff documentation |
| Notifications | 550 recommended (per device, or per ADS port; Beckhoff states both) | Beckhoff, see [Notification limits](#notification-limits) |
| Server-side notification registrations | 1024 (system limit) | Beckhoff (AdsTransMode) |
| AddDeviceNotification request size | 40 bytes | Fixed by protocol |
| AMS/TCP header | 6 bytes | Fixed |
| AMS header | 32 bytes | Fixed |

---

## References

- [Beckhoff InfoSys: ADS/AMS Specification](https://infosys.beckhoff.com/content/1033/tc3_ads_intro/index.html)
- [Beckhoff InfoSys: TwinCAT 3 Basics](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/index.html)
- [Beckhoff TwinCAT 3 Basics PDF](https://download.beckhoff.com/download/document/automation/twincat3/TwinCAT_3_Basics_EN.pdf) — pages 34-39 cover sum commands
- [Beckhoff InfoSys: ADS Return Codes](https://infosys.beckhoff.com/content/1033/tc3_ads_intro/374277003.html)
- [Beckhoff InfoSys: Secure ADS](https://infosys.beckhoff.com/content/1033/tc3_grundlagen/6798095243.html)
- [Beckhoff Secure ADS Manual (PDF)](https://download.beckhoff.com/download/document/automation/twincat3/Secure_ADS_EN.pdf)
- [Beckhoff InfoSys: ADSDATATYPEID (Tc2_Utilities)](https://infosys.beckhoff.com/content/1033/tcplclib_tc2_utilities/35330059.html) — ADST_ data type codes
- [Beckhoff InfoSys: SYMINFOSTRUCT (Tc2_Utilities)](https://infosys.beckhoff.com/content/1033/tcplclib_tc2_utilities/35374603.html) — structures and arrays report ADST_BIGTYPE
- [Beckhoff InfoSys: AdsState Enumeration](https://infosys.beckhoff.com/content/1033/tc3_ads.net/9408236299.html) — ADS state values 0 to 19
- [Beckhoff InfoSys: ADSRDSTATE (Tc2_System)](https://infosys.beckhoff.com/content/1033/tcplclib_tc2_system/30935179.html) — the ADSSTATE_ constants
