package ads

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"fmt"
	"log/slog"
	"net"
	"time"
)

// Target discovery via the router's identify service: UDP 48899, route-registration framing
// with service id 1. Read-only, needs no route or credentials; a wrong NetID is silently dropped.
const (
	routeServiceIdentify = 1

	// Response tags: 5 is the computer name (see tagComputerName), 3 the TwinCAT version;
	// tag 4 is a per-platform system-info blob, surfaced raw in RemoteIdentity.Tags.
	tagSystemVersion uint16 = 3

	// identifyTimeout is the total budget for a probe, retransmits included.
	identifyTimeout = 3 * time.Second
	// identifyAttempts is the number of sends inside that budget; UDP can drop a datagram.
	identifyAttempts = 3
	// identifyReadBuf is a full UDP datagram: a response is never truncated into a malformed one.
	identifyReadBuf = 64 * 1024
)

// RemoteIdentity is what an AMS router reports about ITSELF. AMS names the router at that IP,
// not the PLC behind it (same device on a CX, a route-table entry on a PC or gateway); nothing
// in the response tells which, and NetIDs are not derived from the IP.
type RemoteIdentity struct {
	// AMS is the router's own address. The port is the router's (10000), NOT a
	// PLC runtime port — see RuntimePort.
	AMS AMSAddress
	// HostName is the device's computer name, e.g. "CX-4285CB". Empty if the
	// device did not report one.
	HostName string
	// Major, Minor and Build are the reported TwinCAT version, e.g. 3, 1, 4024.
	// Zero if the device did not report a version.
	Major uint8
	Minor uint8
	Build uint16
	// Tags is every tag as received, keyed by Beckhoff tag id, including uninterpreted ones
	// (tag 4 embeds "TC/RTOS" on that platform).
	Tags map[uint16][]byte
}

// Version renders the reported TwinCAT version, e.g. "3.1.4024".
func (id RemoteIdentity) Version() string {
	return fmt.Sprintf("%d.%d.%d", id.Major, id.Minor, id.Build)
}

// RuntimePort returns the conventional port of the FIRST PLC runtime: PortR0PlcRts1 (801)
// on TwinCAT 2, PortR0PlcTc3 (851) otherwise. A convention, not discovered: further runtimes
// are 811, 821, 831 (TC2) or 852, 853, ... (TC3) and must be named explicitly.
func (id RemoteIdentity) RuntimePort() uint16 {
	if id.Major == 2 {
		return uint16(PortR0PlcRts1)
	}
	return uint16(PortR0PlcTc3)
}

// IdentifyRemote asks the device at host for its own NetID and system details.
// host may carry a port for NAT forwarding; bare hosts use the protocol's UDP
// port. Read-only, honoring ctx's deadline if sooner than the default 3s. The
// answer describes the ROUTER, which is the PLC only when they are one device.
func IdentifyRemote(ctx context.Context, host string) (RemoteIdentity, error) {
	return IdentifyRemoteWithLogger(ctx, getDefaultLogger(), host)
}

// IdentifyRemoteWithLogger is IdentifyRemote with an explicit logger.
func IdentifyRemoteWithLogger(ctx context.Context, logger *slog.Logger, host string) (RemoteIdentity, error) {
	h, port, err := splitHostRouterPort(host)
	if err != nil {
		return RemoteIdentity{}, newError(CodeTargetDiscoveryFailed, "IdentifyRemote", err)
	}
	return identifyRemoteFrom(ctx, logger, nil, h, port)
}

// identifyRemoteFrom is IdentifyRemoteWithLogger with an explicit local source IP (nil = OS)
// and router UDP port (routePort unless NAT-forwarded; a parameter so tests can use a stub).
func identifyRemoteFrom(ctx context.Context, logger *slog.Logger, localIP net.IP, host string, port int) (RemoteIdentity, error) {
	id, err := identifyRemoteRaw(ctx, logger, localIP, host, port)
	if err != nil {
		return id, newError(CodeTargetDiscoveryFailed, "IdentifyRemote", err)
	}
	return id, nil
}

// identifyRemoteRaw is identifyRemoteFrom before its error gets a code.
func identifyRemoteRaw(ctx context.Context, logger *slog.Logger, localIP net.IP, host string, port int) (RemoteIdentity, error) {
	if logger == nil {
		logger = getDefaultLogger()
	}
	if host == "" {
		return RemoteIdentity{}, fmt.Errorf("host %q", host)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return RemoteIdentity{}, fmt.Errorf("identify %s: %w", host, ctxErr)
	}
	conn, err := dialIdentify(ctx, localIP, host, port)
	if err != nil {
		return RemoteIdentity{}, err
	}
	defer func() { _ = conn.Close() }()

	// Random invokeID so a stray or spoofed datagram cannot be mistaken for
	// our answer — same reasoning as AddRemoteRouteWithLogger.
	var invokeIDBuf [4]byte
	if _, err := cryptorand.Read(invokeIDBuf[:]); err != nil {
		return RemoteIdentity{}, fmt.Errorf("identify %s: generate invokeID: %w", host, err)
	}
	invokeID := binary.LittleEndian.Uint32(invokeIDBuf[:])

	deadline := time.Now().Add(identifyTimeout)
	if ctxDeadline, ok := ctx.Deadline(); ok && ctxDeadline.Before(deadline) {
		deadline = ctxDeadline
	}
	packet := buildIdentifyPacket(invokeID)
	respBuf := make([]byte, identifyReadBuf)

	// Retransmit with the same invokeID (a late reply still matches); within each attempt keep
	// reading, skipping foreign datagrams: port 48899 also carries route registration.
	var lastErr error
	for attempt := 1; attempt <= identifyAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return RemoteIdentity{}, fmt.Errorf("identify %s: %w", host, err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		// Split what is left over the attempts still to come.
		window := remaining / time.Duration(identifyAttempts-attempt+1)
		if attempt == identifyAttempts {
			window = remaining
		}
		if _, err := conn.Write(packet); err != nil {
			return RemoteIdentity{}, fmt.Errorf("identify %s: send: %w", host, err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(window)); err != nil {
			return RemoteIdentity{}, fmt.Errorf("identify %s: set read deadline: %w", host, err)
		}
		got, err := readIdentifyAnswer(conn, respBuf, invokeID, host, logger)
		if err != nil {
			return RemoteIdentity{}, err
		}
		if !got.ok {
			lastErr = got.readErr // window expired: retransmit
			continue
		}
		if attempt > 1 {
			logger.Debug("identify succeeded after a retransmit", "host", host, "attempt", attempt)
		}
		logger.Debug("identified remote",
			"host", host, "netID", got.id.AMS.NetIDString(),
			"hostName", got.id.HostName, "twinCAT", got.id.Version())
		return got.id, nil
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("no response within %v", identifyTimeout)
	}
	return RemoteIdentity{}, fmt.Errorf("identify %s: no answer after %d attempts: %w", host, identifyAttempts, lastErr)
}

// dialIdentify resolves host to IPv4 with ctx (net.ResolveUDPAddr ignores it)
// and opens the UDP socket, from localIP when given.
func dialIdentify(ctx context.Context, localIP net.IP, host string, port int) (*net.UDPConn, error) {
	ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
	if err != nil {
		return nil, fmt.Errorf("identify %s: resolve: %w", host, err)
	}
	var addr *net.UDPAddr
	for _, ip := range ips {
		if v4 := ip.IP.To4(); v4 != nil {
			addr = &net.UDPAddr{IP: v4, Port: port}
			break
		}
	}
	if addr == nil {
		return nil, fmt.Errorf("identify %s: no IPv4 address (the AMS router protocol is IPv4-only)", host)
	}
	var laddr *net.UDPAddr
	if localIP != nil {
		laddr = &net.UDPAddr{IP: localIP}
	}
	conn, err := net.DialUDP("udp4", laddr, addr)
	if err != nil {
		return nil, fmt.Errorf("identify %s: dial UDP: %w", host, err)
	}
	return conn, nil
}

// identifyRead is one read window's outcome: the answer, or the read error
// that ended the window.
type identifyRead struct {
	id      RemoteIdentity
	ok      bool
	readErr error
}

// readIdentifyAnswer reads until our answer or the read deadline, skipping
// datagrams that are someone else's.
func readIdentifyAnswer(conn net.Conn, buf []byte, invokeID uint32, host string, logger *slog.Logger) (identifyRead, error) {
	for {
		n, err := conn.Read(buf)
		if err != nil {
			return identifyRead{readErr: err}, nil //nolint:nilerr // a read error ends the window, not the identify
		}
		if n == len(buf) {
			return identifyRead{}, fmt.Errorf("identify %s: response of %d bytes filled the read buffer", host, n)
		}
		if !identifyResponseIsOurs(buf[:n], invokeID) {
			logger.Debug("identify: ignoring unrelated datagram on port 48899", "host", host, "bytes", n)
			continue
		}
		id, err := parseIdentifyResponse(buf[:n], invokeID)
		if err != nil {
			// Ours by cookie/invokeID/service but undecodable: a real fault, not a stray.
			return identifyRead{}, fmt.Errorf("identify %s: %w", host, err)
		}
		return identifyRead{id: id, ok: true}, nil
	}
}

// identifyResponseIsOurs checks only the identifying header fields; anything else on this
// port is someone else's and is skipped, not treated as malformed.
func identifyResponseIsOurs(data []byte, invokeID uint32) bool {
	if len(data) < 24 {
		return false
	}
	return binary.LittleEndian.Uint32(data[0:]) == routeCookie &&
		binary.LittleEndian.Uint32(data[4:]) == invokeID &&
		binary.LittleEndian.Uint32(data[8:]) == (0x80000000|routeServiceIdentify)
}

// buildIdentifyPacket builds the 24-byte, tag-less identify request. The source AmsAddr is
// zero: TwinCAT answers anyway, and the local NetID may not be known yet.
func buildIdentifyPacket(invokeID uint32) []byte {
	packet := make([]byte, 24)
	binary.LittleEndian.PutUint32(packet[0:], routeCookie)
	binary.LittleEndian.PutUint32(packet[4:], invokeID)
	binary.LittleEndian.PutUint32(packet[8:], routeServiceIdentify)
	// packet[12:20] source AmsAddr — zero NetID, zero port.
	// packet[20:24] tagCount — zero.
	return packet
}

// parseIdentifyResponse decodes: cookie(4) invokeID(4) serviceId(4) AmsAddr(8) tagCount(4)
// tags, each id(2) length(2) data. The AmsAddr is the REMOTE's own, not an echo of ours.
func parseIdentifyResponse(data []byte, expectedInvokeID uint32) (RemoteIdentity, error) {
	if len(data) < 24 {
		return RemoteIdentity{}, fmt.Errorf("identify response too short: %d bytes", len(data))
	}
	if cookie := binary.LittleEndian.Uint32(data[0:]); cookie != routeCookie {
		return RemoteIdentity{}, fmt.Errorf("unexpected identify response cookie: 0x%08X", cookie)
	}
	if got := binary.LittleEndian.Uint32(data[4:]); got != expectedInvokeID {
		return RemoteIdentity{}, fmt.Errorf("identify response invokeID mismatch: got 0x%08X, expected 0x%08X (possible spoof or stray datagram)", got, expectedInvokeID)
	}
	if svc := binary.LittleEndian.Uint32(data[8:]); svc != (0x80000000 | routeServiceIdentify) {
		return RemoteIdentity{}, fmt.Errorf("unexpected identify response serviceId: 0x%08X", svc)
	}

	id := RemoteIdentity{Tags: map[uint16][]byte{}}
	copy(id.AMS.NetID[:], data[12:18])
	id.AMS.Port = binary.LittleEndian.Uint16(data[18:20])
	if id.AMS.NetID == [6]byte{} {
		return RemoteIdentity{}, fmt.Errorf("identify answer NetID %v is zero", id.AMS.NetID)
	}

	tagCount := binary.LittleEndian.Uint32(data[20:24])
	offset := 24
	for i := uint32(0); i < tagCount; i++ {
		if offset+4 > len(data) {
			return RemoteIdentity{}, fmt.Errorf("identify response truncated: incomplete tag %d header", i)
		}
		tid := binary.LittleEndian.Uint16(data[offset:])
		tlen := int(binary.LittleEndian.Uint16(data[offset+2:]))
		offset += 4
		if offset+tlen > len(data) {
			return RemoteIdentity{}, fmt.Errorf("identify response truncated: tag %d data exceeds response", tid)
		}
		value := make([]byte, tlen)
		copy(value, data[offset:offset+tlen])
		offset += tlen
		id.Tags[tid] = value

		switch {
		case tid == tagComputerName:
			id.HostName = trimCString(value)
		case tid == tagSystemVersion && tlen >= 4:
			id.Major = value[0]
			id.Minor = value[1]
			id.Build = binary.LittleEndian.Uint16(value[2:4])
		}
	}
	return id, nil
}

// trimCString cuts a string at its first NUL; Beckhoff pads name tags with NULs.
func trimCString(b []byte) string {
	for i, c := range b {
		if c == 0 {
			return string(b[:i])
		}
	}
	return string(b)
}
