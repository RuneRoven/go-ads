//go:build integration

package ads

import (
	"context"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
)

// TestMain refuses to touch a PLC when this host sends from another address than
// the one its routes are for: a test would otherwise register a route for it.
func TestMain(m *testing.M) {
	if err := checkOutboundIP(); err != nil {
		fmt.Fprintln(os.Stderr, "integration tests not run:", err)
		os.Exit(2)
	}
	os.Exit(runWithLogCheck(m))
}

// checkOutboundIP compares the source address the OS picks for ADS_PLC_IP with
// ADS_HOST_IP and ADS_LOCAL_AMS. Not every test binds, so the OS choice counts.
func checkOutboundIP() error {
	plc, host := os.Getenv("ADS_PLC_IP"), os.Getenv("ADS_HOST_IP")
	if plc == "" || host == "" {
		return nil
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(context.Background(), "udp", net.JoinHostPort(plc, "48899")) // sends nothing
	if err != nil {
		return fmt.Errorf("finding the outbound address to %s: %w", plc, err)
	}
	addr, ok := conn.LocalAddr().(*net.UDPAddr)
	_ = conn.Close()
	if !ok {
		return fmt.Errorf("finding the outbound address to %s: local address %v", plc, conn.LocalAddr())
	}
	got := addr.IP.String()
	if got != host {
		return fmt.Errorf("this host reaches %s from %s, but ADS_HOST_IP is %s; set ADS_HOST_IP and ADS_LOCAL_AMS to %s, or route the subnet through %s",
			plc, got, host, got, host)
	}
	if ams := os.Getenv("ADS_LOCAL_AMS"); ams != "" && !strings.HasPrefix(ams, got+".") {
		return fmt.Errorf("ADS_LOCAL_AMS %s does not match the outbound address %s", ams, got)
	}
	if bind := os.Getenv("ADS_LOCAL_BIND_IP"); bind != "" && bind != got {
		return fmt.Errorf("ADS_LOCAL_BIND_IP %s differs from the outbound address %s; tests that do not bind would send from %s",
			bind, got, got)
	}
	return nil
}
