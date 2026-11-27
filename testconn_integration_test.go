//go:build integration

package ads

import (
	"context"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// connDefaults holds default values for integration test connections.
type connDefaults struct {
	ip        string // default PLC IP
	targetAMS string // default AMS NetID
	routeName string // route name registered on PLC
}

// setupConnectionWithDefaults connects to a PLC from env vars with fallbacks; extra
// SessionOptions go last, so a test can override env-derived settings.
func setupConnectionWithDefaults(t *testing.T, d connDefaults, extra ...SessionOption) *Session {
	t.Helper()

	ip := getEnvOrDefault("ADS_PLC_IP", d.ip)
	targetAMS := getEnvOrDefault("ADS_TARGET_AMS", d.targetAMS)
	targetPortStr := getEnvOrDefault("ADS_TARGET_PORT", "851")
	targetPort, err := strconv.Atoi(targetPortStr)
	if err != nil {
		t.Fatalf("invalid ADS_TARGET_PORT %q: %v", targetPortStr, err)
	}
	localAMS := getEnvOrDefault("ADS_LOCAL_AMS", "auto")

	var opts []SessionOption
	hostIP := os.Getenv("ADS_HOST_IP")
	if hostIP != "" {
		opts = append(opts, WithHostIP(hostIP))
	}
	// ADS_LOCAL_BIND_IP forces the outbound source IP, needed on a multi-homed host where the OS
	// picks a NIC by route metric. Unset keeps OS-default routing.
	if bindIP := os.Getenv("ADS_LOCAL_BIND_IP"); bindIP != "" {
		opts = append(opts, WithLocalBindIP(bindIP))
	}
	// ADS_TEST_DEBUG=1 turns on Debug logging for the session; the reconnect path logs its decisions
	// at Debug, so without it a stall inside a step is invisible.
	if os.Getenv("ADS_TEST_DEBUG") != "" {
		opts = append(opts, WithLogger(slog.New(slog.NewTextHandler(os.Stderr,
			&slog.HandlerOptions{Level: slog.LevelDebug}))))
	}
	routeUser := os.Getenv("ADS_ROUTE_USER")
	routePass := os.Getenv("ADS_ROUTE_PASS")
	// ADS_SKIP_ROUTE_REGISTER=true → no WithRoute (ensureRoute no-op); the route must be
	// pre-registered. For multi-session tests where AddRoute UDP would drop sibling TCP connections.
	skipRouteReg := strings.EqualFold(os.Getenv("ADS_SKIP_ROUTE_REGISTER"), "true")
	// Route name: ADS_ROUTE_NAME wins; else ADS_HOST_IP gives "go-ads-<ip>" (a distinct entry per
	// source IP, so a stale one cannot block registration); else connDefaults.routeName.
	routeName := d.routeName
	if envName := os.Getenv("ADS_ROUTE_NAME"); envName != "" {
		routeName = envName
	} else if hostIP != "" {
		routeName = "go-ads-" + strings.ReplaceAll(hostIP, ".", "-")
	}
	if !skipRouteReg && routeUser != "" && routePass != "" {
		opts = append(opts, WithRoute(routeName, routeUser, routePass))
	}

	target, err := NewAMSAddress(targetAMS, uint16(targetPort))
	if err != nil {
		t.Fatalf("invalid target AMS: %v", err)
	}
	opts = append(opts, WithRequestTimeout(5*time.Second), WithLocalAMS(AMSAddress{Port: 10500}))
	if localAMS != "auto" && localAMS != "" {
		local, err := NewAMSAddress(localAMS, 10500)
		if err != nil {
			t.Fatalf("invalid local AMS: %v", err)
		}
		opts = append(opts, WithLocalAMS(local))
	}
	opts = append(opts, extra...)
	conn, err := NewSession(context.Background(), AMSEndpoint{IP: ip, Port: 48898, AMS: target}, opts...)
	if err != nil {
		t.Fatalf("NewConnection failed: %v", err)
	}

	err = conn.Connect(context.Background())
	if err != nil {
		t.Fatalf("Connect failed: %v", err)
	}

	t.Cleanup(func() {
		conn.Close()
	})

	return conn
}
