# go-ads

A Beckhoff ADS client for TwinCAT 2 and TwinCAT 3 PLCs, in pure Go, with no cgo and no
TwinCAT installation on the client.

Tested against four PLCs: a CX8190 (TwinCAT 3.1.4024), a CX7000 (TwinCAT 3.1.4026 on
TC/RTOS), a CX1020 (TwinCAT 2.11) and a TwinCAT 2.10 CE device.

## Features

- Connect with only the PLC's IP: the AMS NetID and port are asked from the device.
- Registers the AMS route when none exists, after probing for one.
- Read and write symbols by name; structs and arrays as JSON, with their datatypes fetched
  on first use.
- Read many symbols in one request (sum read), and resolve symbol handles in batches.
- Subscriptions that survive reconnects, online changes and runtime restarts, and that are
  detected and restored when the PLC stops sending without an error.
- Online changes found through the PLC's online-change counter; only changed symbols are
  re-subscribed.
- Stops subscribing before the PLC's AMS router runs out of memory.
- Errors and log records carry a code and a category that say who acts; see
  [ERRORS.md](ERRORS.md).
- Optional monitor that warns when the PLC's CPU or tasks near their limits.

## Install

```bash
go get github.com/RuneRoven/go-ads/v2
```

Go 1.26 or later.

## Quick start

```go
package main

import (
	"context"
	"fmt"
	"log"

	ads "github.com/RuneRoven/go-ads/v2"
)

func main() {
	ctx := context.Background()

	// Only the IP: NetID and port are asked from the device.
	sess, err := ads.NewSession(ctx, ads.AMSEndpoint{IP: "192.168.1.100"},
		ads.WithRoute("my-route", "Administrator", "1"),
	)
	if err != nil {
		log.Fatal(err)
	}
	if err := sess.Connect(ctx); err != nil {
		log.Fatal(err)
	}
	defer sess.Close()

	v, err := sess.ReadFromSymbol(ctx, "MAIN.nCounter")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(v)
}
```

`Session` is for long-running consumers: it reconnects and keeps subscriptions alive.
`Client` is one TCP connection with one ADS request per method, for tools and scripts:

```go
client, err := ads.Dial("192.168.1.100", 48898, target, source, 5*time.Second)
info, err := client.ReadDeviceInfo(ctx)
```

The package documentation on [pkg.go.dev](https://pkg.go.dev/github.com/RuneRoven/go-ads/v2)
covers connecting, reading, subscribing, online changes, errors and health.

## Example CLI

```bash
cd examples/cli
ADS_PLC_IP=192.168.1.100 ADS_TARGET_AMS=5.1.2.3.1.1 \
ADS_SYMBOL_NAME=MAIN.nCounter ADS_DEMO=session go run .
```

`examples/cli/README.md` lists its environment variables.

## Limits

- A TwinCAT router accepts one TCP connection per source IP. A second Session from the same
  host IP to the same PLC takes the first one's connection over. Use distinct source IPs or
  a local AMS router.
- A PLC has limited capacity for notifications, and an overloaded PLC stops sending without
  an error. For hundreds of symbols, compare polling with
  [PERFORMANCE.md](docs/PERFORMANCE.md) before subscribing.
- Not supported yet: enum constant names (enums read as numbers), route registration over
  TCP instead of UDP 48899, and an in-process AMS router for several sessions to one PLC.

## Documentation

| Document | Contents |
|---|---|
| [pkg.go.dev](https://pkg.go.dev/github.com/RuneRoven/go-ads/v2) | Usage guide and API reference |
| [docs/PERFORMANCE.md](docs/PERFORMANCE.md) | Polling and notifications: Beckhoff's limits and measurements on four PLCs |
| [ERRORS.md](ERRORS.md) | Every error and warning code, with its meaning and what to change |
| [docs/PROTOCOL.md](docs/PROTOCOL.md) | The ADS/AMS protocol, with behaviour observed on PLCs |
| [docs/IMPLEMENTATION.md](docs/IMPLEMENTATION.md) | Architecture, session behaviour on PLCs, development and tests |
| [CHANGELOG.md](CHANGELOG.md) | Changes per release, with migration notes |

## License

MIT; see [LICENSE](LICENSE).

The ADS protocol implementation started from
[go-native-ads](https://gitlab.com/xilix-systems-llc/go-native-ads) by Bob Klosinski.
