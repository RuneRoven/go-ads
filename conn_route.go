package ads

import (
	"context"
	cryptorand "crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"strconv"
	"sync/atomic"
	"time"
)

// UDP route registration constants
const (
	routePort       = 48899
	routeCookie     = 0x71146603
	routeServiceAdd = 6

	tagPassword      uint16 = 2
	tagComputerName  uint16 = 5
	tagNetID         uint16 = 7
	tagRouteName     uint16 = 12
	tagUsername      uint16 = 13
	tagResponseError uint16 = 1
)

// splitHostRouterPort splits host[:port] into host and router UDP port (NAT-forwarded).
// A present-but-unusable port is an error: defaulting to 48899 can reach another device.
func splitHostRouterPort(host string) (string, int, error) {
	h, portStr, err := net.SplitHostPort(host)
	if err != nil {
		// No port (bare host or IPv6 literal): use the protocol port.
		// A malformed host is diagnosed by the resolver.
		return host, routePort, nil //nolint:nilerr // no port is not an error here
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, invalidArg("host %q: router port %q is not a number", host, portStr)
	}
	if port <= 0 || port > 65535 {
		return "", 0, invalidArg("host %q: router port %d is out of range", host, port)
	}
	return h, port, nil
}

// AddRemoteRoute registers this client's NetID as a route on the PLC over UDP 48899.
// remoteHost may carry the router port ("host:6499") behind NAT; computerName is the dial-back.
//
// Security: credentials travel in cleartext, no encrypted alternative. Trusted networks only.
func AddRemoteRoute(remoteHost string, localNetID [6]byte, routeName string, computerName string, username string, password string) error {
	return AddRemoteRouteWithLogger(getDefaultLogger(), remoteHost, localNetID, routeName, computerName, username, password)
}

// AddRemoteRouteWithLogger is like AddRemoteRoute but accepts an explicit logger.
func AddRemoteRouteWithLogger(logger *slog.Logger, remoteHost string, localNetID [6]byte, routeName string, computerName string, username string, password string) error {
	host, port, err := splitHostRouterPort(remoteHost)
	if err != nil {
		return newError(CodeRouteRegisterFailed, "AddRemoteRoute", err)
	}
	return addRemoteRouteFrom(context.Background(), logger, nil, host, port, localNetID, routeName, computerName, username, password)
}

// addRemoteRouteFrom is AddRemoteRouteWithLogger with an explicit UDP source IP (nil = OS).
// TC3 records the route against the UDP source IP, not computerName: pick the right NIC.
func addRemoteRouteFrom(ctx context.Context, logger *slog.Logger, localIP net.IP, remoteHost string, port int, localNetID [6]byte, routeName string, computerName string, username string, password string) (err error) {
	defer func() {
		if err != nil {
			err = newError(CodeRouteRegisterFailed, "AddRemoteRoute", err)
		}
	}()
	if logger == nil {
		logger = getDefaultLogger()
	}
	logCode(ctx, logger, slog.LevelInfo, CodeRouteRegistering, nil, "remoteHost", remoteHost,
		"localNetID", AMSAddress{NetID: localNetID}.NetIDString(),
		"computerName", computerName,
		"routeName", routeName,
		"hasAuth", username != "")
	if port <= 0 {
		port = routePort
	}
	conn, err := dialRoute(localIP, remoteHost, port)
	if err != nil {
		return err
	}
	defer func() { _ = conn.Close() }()

	// Random invokeID, echo-checked in parseRouteResponse: a spoofer must guess it
	// to fake a success.
	var invokeIDBuf [4]byte
	if _, randErr := cryptorand.Read(invokeIDBuf[:]); randErr != nil {
		return fmt.Errorf("generate invokeID: %w", randErr)
	}
	invokeID := binary.LittleEndian.Uint32(invokeIDBuf[:])
	packet := buildRoutePacket(localNetID, routeName, computerName, username, password, invokeID)

	// Retransmit like identify: one dropped UDP datagram must not abort Connect.
	// Same invokeID each attempt, so a late answer counts; foreign datagrams on 48899 are skipped.
	respBuf := make([]byte, 2048)
	deadline := time.Now().Add(routeRegisterTotalBudget)
	var lastErr error
	for attempt := 1; attempt <= routeRegisterAttempts; attempt++ {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		window := remaining / time.Duration(routeRegisterAttempts-attempt+1)
		if attempt == routeRegisterAttempts {
			window = remaining
		}
		if _, err = conn.Write(packet); err != nil {
			return fmt.Errorf("failed to send route request: %w", err)
		}
		if err := conn.SetReadDeadline(time.Now().Add(window)); err != nil {
			return fmt.Errorf("failed to set read deadline: %w", err)
		}
		got, err := readRouteAnswer(ctx, conn, respBuf, invokeID, logger)
		if err != nil {
			// Ours and refused: no retransmit, it cannot change the verdict and
			// would resend the password.
			return err
		}
		if !got.answered {
			lastErr = got.readErr // window expired: retransmit
			continue
		}
		if attempt > 1 {
			logCode(ctx, logger, slog.LevelInfo, CodeRouteRegistered, nil, "attempts", attempt)
		}
		return nil
	}
	if lastErr == nil {
		return fmt.Errorf("no answer in %v over %d attempts", routeRegisterTotalBudget, routeRegisterAttempts)
	}
	return fmt.Errorf("no usable answer in %v over %d attempts: %w",
		routeRegisterTotalBudget, routeRegisterAttempts, lastErr)
}

// dialRoute opens the UDP socket to the PLC's router, from localIP when given.
func dialRoute(localIP net.IP, remoteHost string, port int) (*net.UDPConn, error) {
	addr, err := net.ResolveUDPAddr("udp4", fmt.Sprintf("%s:%d", remoteHost, port))
	if err != nil {
		return nil, fmt.Errorf("failed to resolve remote host: %w", err)
	}
	var laddr *net.UDPAddr
	if localIP != nil {
		laddr = &net.UDPAddr{IP: localIP}
	}
	conn, err := net.DialUDP("udp4", laddr, addr)
	if err != nil {
		return nil, fmt.Errorf("failed to dial UDP: %w", err)
	}
	return conn, nil
}

// routeRead is one read window's outcome: answered, or the read error that
// ended the window.
type routeRead struct {
	answered bool
	readErr  error
}

// readRouteAnswer reads until our answer or the read deadline, skipping
// datagrams that are not ours. The error is a refusal or a fault.
func readRouteAnswer(ctx context.Context, conn net.Conn, buf []byte, invokeID uint32, logger *slog.Logger) (routeRead, error) {
	for {
		n, err := conn.Read(buf)
		if err != nil {
			if !errors.Is(err, os.ErrDeadlineExceeded) {
				// Not a timeout: ICMP port-unreachable surfaces as an immediate error;
				// retransmitting would burn all attempts and misreport it as a timeout.
				return routeRead{}, fmt.Errorf("route registration: %w", err)
			}
			return routeRead{readErr: err}, nil
		}
		if n == len(buf) {
			return routeRead{}, fmt.Errorf("route response of %d bytes filled the read buffer", n)
		}
		if !routeResponseIsOurs(buf[:n], invokeID) {
			// Not our answer (e.g. a late duplicate): keep reading inside the window.
			logger.Debug("route registration: ignoring a datagram that is not our answer", "bytes", n)
			continue
		}
		if err := parseRouteResponse(ctx, logger, buf[:n], invokeID); err != nil {
			return routeRead{}, err
		}
		return routeRead{answered: true}, nil
	}
}

const (
	// routeRegisterAttempts / routeRegisterTotalBudget mirror identify's retransmit
	// policy; UDP on plant networks drops datagrams.
	routeRegisterAttempts    = 3
	routeRegisterTotalBudget = 6 * time.Second
)

// routeResponseIsOurs reports whether a datagram answers OUR request, success or refusal.
// Ownership is a header check (cookie, invokeID, service id); only then does content decide.
func routeResponseIsOurs(data []byte, invokeID uint32) bool {
	if len(data) < 12 {
		return false
	}
	if binary.LittleEndian.Uint32(data[0:4]) != routeCookie {
		return false
	}
	if binary.LittleEndian.Uint32(data[4:8]) != invokeID {
		return false
	}
	service := binary.LittleEndian.Uint32(data[8:12])
	// The RESPONSE flag, as parseRouteResponse below also checks.
	return service == (0x80000000 | routeServiceAdd)
}

// buildRoutePacket constructs a UDP route registration packet. invokeID should be
// random (crypto/rand): the response must echo it.
func buildRoutePacket(localNetID [6]byte, routeName string, computerName string, username string, password string, invokeID uint32) []byte {
	// Build tags
	tags := [][]byte{
		buildTag(tagNetID, localNetID[:]),
		buildTag(tagPassword, appendNull([]byte(password))),
		buildTag(tagComputerName, appendNull([]byte(computerName))),
		buildTag(tagRouteName, appendNull([]byte(routeName))),
		buildTag(tagUsername, appendNull([]byte(username))),
	}

	var tagsData []byte
	for _, tag := range tags {
		tagsData = append(tagsData, tag...)
	}

	// Header: cookie(4) + invokeID(4) + serviceId(4) + AmsAddr(8) + tagCount(4)
	header := make([]byte, 24+len(tagsData))
	binary.LittleEndian.PutUint32(header[0:], routeCookie)
	binary.LittleEndian.PutUint32(header[4:], invokeID) // caller-provided random invokeID for echo validation
	binary.LittleEndian.PutUint32(header[8:], routeServiceAdd)
	// AmsAddr: NetID(6) + Port(2) — port is 0 per Beckhoff spec
	copy(header[12:18], localNetID[:])
	binary.LittleEndian.PutUint16(header[18:], 0)
	binary.LittleEndian.PutUint32(header[20:], uint32(len(tags)))
	copy(header[24:], tagsData)
	return header
}

// buildTag creates a single tag: tagID(2) + length(2) + data.
func buildTag(tagID uint16, data []byte) []byte {
	tag := make([]byte, 4+len(data))
	binary.LittleEndian.PutUint16(tag[0:], tagID)
	binary.LittleEndian.PutUint16(tag[2:], uint16(len(data)))
	copy(tag[4:], data)
	return tag
}

// appendNull appends a null terminator to a byte slice.
func appendNull(data []byte) []byte {
	return append(data, 0)
}

// parseRouteResponse validates the response: cookie(4) invokeID(4) serviceId(4) AmsAddr(8)
// tagCount(4) tags...; an invokeID other than expectedInvokeID is rejected as a spoof.
func parseRouteResponse(ctx context.Context, logger *slog.Logger, data []byte, expectedInvokeID uint32) error {
	logger.Debug("route response raw bytes", hexAttr("response", data), slog.Int("length", len(data)))

	if len(data) < 24 {
		return fmt.Errorf("route response too short: %d bytes", len(data))
	}

	cookie := binary.LittleEndian.Uint32(data[0:])
	if cookie != routeCookie {
		return fmt.Errorf("unexpected route response cookie: 0x%08X", cookie)
	}

	// The echoed invokeID defeats UDP spoofing: a forger must guess the per-call value.
	gotInvokeID := binary.LittleEndian.Uint32(data[4:])
	if gotInvokeID != expectedInvokeID {
		return fmt.Errorf("route response invokeID mismatch: got 0x%08X, expected 0x%08X (possible spoof or PLC misbehavior)", gotInvokeID, expectedInvokeID)
	}

	serviceId := binary.LittleEndian.Uint32(data[8:])
	// Response serviceId has the RESPONSE flag (0x80000000) set
	if serviceId != (0x80000000 | routeServiceAdd) {
		return fmt.Errorf("unexpected route response serviceId: 0x%08X", serviceId)
	}

	// Skip AmsAddr (8 bytes at offset 12), tagCount is at offset 20
	tagCount := binary.LittleEndian.Uint32(data[20:])
	logger.Debug("route response tags", "tagCount", tagCount)
	offset := 24
	for i := uint32(0); i < tagCount; i++ {
		if offset+4 > len(data) {
			return fmt.Errorf("route response truncated: incomplete tag %d header", i)
		}
		tid := binary.LittleEndian.Uint16(data[offset:])
		tlen := binary.LittleEndian.Uint16(data[offset+2:])
		offset += 4
		if offset+int(tlen) > len(data) {
			return fmt.Errorf("route response truncated: tag %d data exceeds response", tid)
		}
		logger.Debug("route response tag", slog.Any("tagID", tid), slog.Any("tagLen", tlen), hexAttr("tagData", data[offset:offset+int(tlen)]))
		if tid == tagResponseError && tlen >= 4 {
			errCode := binary.LittleEndian.Uint32(data[offset:])
			if errCode != 0 {
				return fmt.Errorf("route registration failed with error code: %d", errCode)
			}
			logCode(ctx, logger, slog.LevelInfo, CodeRouteRegistered, nil)
			return nil
		}
		offset += int(tlen)
	}

	// The success path always carries the tag (errCode=0); absence means a malformed or
	// truncated reply, and treating it as success hides ReturnCodeGlobalTargetNotFound later.
	return fmt.Errorf("route answer of %d bytes has no error tag", len(data))
}

// routeManager holds AMS route registration credentials and policy (set by WithRoute).
// Fields are write-once, except routeProbeFailures: atomic, shared by Connect and Reconnect.
type routeManager struct {
	name                   string
	username               string
	password               secret
	forceRouteRegistration bool
	// activationTimeout caps the wait for the router to serve the new route;
	// 0 means defaultRouteActivationTimeout.
	activationTimeout  time.Duration
	skipRegistration   bool // set via WithSkipRouteRegistration — caller manages routes externally
	routeProbeFailures atomic.Int32

	// registered stops reconnects re-registering endlessly. Cleared when the PLC stops
	// answering: re-registering the right NetID rebinds TC3's address-keyed table (once per cooldown).
	registered atomic.Bool
}

// mayRegister reports whether this session may register its route. True exactly
// once; see routeManager.registered for why that is the rule.
func (r *routeManager) mayRegister() bool {
	return !r.registered.Load()
}

// markRegistered records that this session has registered its route.
func (r *routeManager) markRegistered() {
	r.registered.Store(true)
}

// allowHealingRegistration permits one further registration, for use when the PLC
// has stopped answering and re-registering the correct route is the way back.
func (r *routeManager) allowHealingRegistration() {
	r.registered.Store(false)
}

// shouldSkip reports whether registration is bypassed: no route name, or
// WithSkipRouteRegistration.
func (r *routeManager) shouldSkip() bool {
	return r.skipRegistration || r.name == ""
}

// routePhase is where a route step stands when it needs a fresh connection.
type routePhase int

const (
	routePhaseNone     routePhase = iota
	routePhaseProbe               // probing a route the PLC may already hold
	routePhaseActivate            // registered, waiting for the PLC to serve it
)

// routeRedial is a route step asking the conn table for a fresh connection: the step
// never dials itself. Since starts the window the table caps; Free is not counted.
type routeRedial struct {
	Phase routePhase
	Since time.Time
	Free  bool // the reconnect right after a registration
	Err   error
}

func (e *routeRedial) Error() string {
	return fmt.Sprintf("route step needs a fresh connection: %v", e.Err)
}

func (e *routeRedial) Unwrap() error { return e.Err }

// routeResume tells a route step where its window stands after a redial.
// The zero value is a fresh step.
type routeResume struct {
	Phase    routePhase
	Deadline time.Time
}

func asRouteRedial(err error) (*routeRedial, bool) {
	var r *routeRedial
	if errors.As(err, &r) {
		return r, true
	}
	return nil, false
}

// routeWindow is the conn table's account of one probe or activation window.
type routeWindow struct {
	phase    routePhase
	redials  int
	deadline time.Time
}

// routeWindowBudget is how long a window of phase p may redial.
func routeWindowBudget(p routePhase, activation time.Duration) time.Duration {
	if p == routePhaseProbe {
		return routeProbeGrace
	}
	return activation
}

// redialWait is the pause before redial n (0-based) of phase p: it lets the PLC
// release the previous connection's slot.
func redialWait(p routePhase, n int) time.Duration {
	if p == routePhaseProbe {
		return routeProbeRetryDelay
	}
	return redialBackoff(n)
}
