package ads

import (
	"bytes"
	"context"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"
)

// Validates: R-SES-011.
func TestWithSymbolVersionStrategy(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle()}
	WithSymbolVersionStrategy(SymbolVersionClose)(s)
	if s.versionStrategy != SymbolVersionClose {
		t.Errorf("strategy = %v, want Close", s.versionStrategy)
	}
}

// Validates: R-SES-011 default-behavior.
func TestSymbolVersionStrategy_ZeroValueIsAutoReload(t *testing.T) {
	s := &Session{}
	if s.versionStrategy != SymbolVersionAutoReload {
		t.Errorf("zero-value strategy = %v, want AutoReload", s.versionStrategy)
	}
}

// Validates: R-CACHE-013.
func TestWithMaxSymbolVersionReloadAttempts(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle()}
	WithMaxSymbolVersionReloadAttempts(5)(s)
	if s.maxReloadAttempts != 5 {
		t.Errorf("max = %d, want 5", s.maxReloadAttempts)
	}
}

// Validates: R-CACHE-013 — n<1 silently rejected.
func TestWithMaxSymbolVersionReloadAttempts_RejectsZeroAndNeg(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle(), maxReloadAttempts: 7}
	WithMaxSymbolVersionReloadAttempts(0)(s)
	if s.maxReloadAttempts != 7 {
		t.Errorf("n=0 should be rejected, got max = %d", s.maxReloadAttempts)
	}
	WithMaxSymbolVersionReloadAttempts(-1)(s)
	if s.maxReloadAttempts != 7 {
		t.Errorf("n=-1 should be rejected, got max = %d", s.maxReloadAttempts)
	}
}

// Validates: R-CACHE-013.
func TestWithSymbolVersionReloadWindow(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle()}
	WithSymbolVersionReloadWindow(30 * time.Second)(s)
	if s.reloadWindow != 30*time.Second {
		t.Errorf("window = %v, want 30s", s.reloadWindow)
	}
}

// Validates: R-CACHE-013 — d≤0 silently rejected.
func TestWithSymbolVersionReloadWindow_RejectsZeroAndNeg(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle(), reloadWindow: 5 * time.Second}
	WithSymbolVersionReloadWindow(0)(s)
	if s.reloadWindow != 5*time.Second {
		t.Errorf("d=0 should be rejected, got window = %v", s.reloadWindow)
	}
	WithSymbolVersionReloadWindow(-time.Second)(s)
	if s.reloadWindow != 5*time.Second {
		t.Errorf("d<0 should be rejected, got window = %v", s.reloadWindow)
	}
}

// Validates: R-SES-011 — invalid strategy values fall back to AutoReload + log Warn.
func TestWithSymbolVersionStrategy_InvalidFallsBack(t *testing.T) {
	var buf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&buf, nil))
	s, err := NewSession(context.Background(), testEndpoint(),
		WithLogger(logger), WithSymbolVersionStrategy(SymbolVersionStrategy(99)))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer s.Close()
	if s.versionStrategy != SymbolVersionAutoReload {
		t.Errorf("strategy = %v, want fallback AutoReload", s.versionStrategy)
	}
	if !strings.Contains(buf.String(), "option=SymbolVersionStrategy") {
		t.Errorf("expected Warn log; got %q", buf.String())
	}
}

// A rejected option logs to the caller's logger even when WithLogger comes later in the list.
func TestNewSession_RejectedOptionLogsToTheLoggerGivenLater(t *testing.T) {
	var buf bytes.Buffer
	sess, err := NewSession(context.Background(), testEndpoint(),
		WithHeartbeatRecovery(HeartbeatRecovery(99)),
		WithLogger(slog.New(slog.NewTextHandler(&buf, nil))))
	if err != nil {
		t.Fatalf("NewSession: %v", err)
	}
	defer sess.Close()
	if !strings.Contains(buf.String(), "code=ads.config.option_rejected") {
		t.Errorf("want the rejection in the caller's logger; got %q", buf.String())
	}
}

// Validates: R-SES-011 — invalid strategy on bare Session{} (nil logger) is
// the unit-test-friendly path: fallback applies, no panic.
func TestWithSymbolVersionStrategy_InvalidNoLoggerNoPanic(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle()}
	WithSymbolVersionStrategy(SymbolVersionStrategy(42))(s)
	if s.versionStrategy != SymbolVersionAutoReload {
		t.Errorf("strategy = %v, want fallback AutoReload", s.versionStrategy)
	}
}

// Validates: R-SES-011 callback registration.
func TestWithOnSymbolVersionChanged(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle()}
	called := make(chan Reason, 1)
	WithOnSymbolVersionChanged(func(reason Reason) { called <- reason })(s)
	if s.versionCallback == nil {
		t.Fatal("callback not stored")
	}
	s.versionCallback(ReasonSymbolVersionInvalid)
	got := <-called
	if got != ReasonSymbolVersionInvalid {
		t.Errorf("callback received %q, want %q", got, ReasonSymbolVersionInvalid)
	}
}

func TestWithSkipRouteRegistration(t *testing.T) {
	s := &Session{lifecycle: newTestLifecycle(), route: &routeManager{}}

	// Without the option: shouldSkip is true only because name is empty.
	if !s.route.shouldSkip() {
		t.Fatal("zero-value routeManager should skip (empty name)")
	}

	// With WithRoute set, shouldSkip becomes false.
	WithRoute("name", "user", "pass")(s)
	if s.route.shouldSkip() {
		t.Errorf("after WithRoute, shouldSkip = true, want false")
	}

	// WithSkipRouteRegistration overrides — still skip even with WithRoute.
	WithSkipRouteRegistration()(s)
	if !s.route.skipRegistration {
		t.Errorf("skipRegistration = false, want true")
	}
	if !s.route.shouldSkip() {
		t.Errorf("shouldSkip = false after WithSkipRouteRegistration, want true")
	}
	if s.route.name != "name" {
		t.Errorf("WithSkipRouteRegistration should not clear name, got %q", s.route.name)
	}
}

func TestRouteManager_ShouldSkip(t *testing.T) {
	tests := []struct {
		name             string
		routeName        string
		skipRegistration bool
		want             bool
	}{
		{"empty name → skip", "", false, true},
		{"name set, no skip → register", "myroute", false, false},
		{"name set + explicit skip → skip", "myroute", true, true},
		{"empty name + explicit skip → skip", "", true, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := &routeManager{name: tc.routeName, skipRegistration: tc.skipRegistration}
			if got := r.shouldSkip(); got != tc.want {
				t.Errorf("shouldSkip() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestWithLocalBindIP(t *testing.T) {
	t.Run("valid IPv4", func(t *testing.T) {
		s := &Session{lifecycle: newTestLifecycle()}
		WithLocalBindIP("192.168.3.52")(s)
		if s.localBindIP == nil {
			t.Fatal("localBindIP nil after valid IP")
		}
		if got := s.localBindIP.String(); got != "192.168.3.52" {
			t.Errorf("localBindIP = %q, want 192.168.3.52", got)
		}
	})

	t.Run("valid IPv6", func(t *testing.T) {
		s := &Session{lifecycle: newTestLifecycle()}
		WithLocalBindIP("::1")(s)
		if s.localBindIP == nil || !s.localBindIP.IsLoopback() {
			t.Errorf("localBindIP = %v, want loopback", s.localBindIP)
		}
	})

	t.Run("empty string clears", func(t *testing.T) {
		s := &Session{lifecycle: newTestLifecycle(), localBindIP: net.ParseIP("192.168.1.1")}
		WithLocalBindIP("")(s)
		if s.localBindIP != nil {
			t.Errorf("localBindIP = %v after empty, want nil", s.localBindIP)
		}
	})

	t.Run("invalid IP ignored with Warn", func(t *testing.T) {
		handler := &testLogHandler{}
		s, err := NewSession(context.Background(), testEndpoint(),
			WithLogger(slog.New(handler)), WithLocalBindIP("not-an-ip-address"))
		if err != nil {
			t.Fatalf("NewSession: %v", err)
		}
		defer s.Close()
		if s.localBindIP != nil {
			t.Errorf("invalid IP should leave localBindIP nil, got %v", s.localBindIP)
		}
		if rec := handler.findByAttr("option", "WithLocalBindIP"); rec == nil {
			t.Error("expected Warn log for invalid IP, got none")
		}
	})

	t.Run("invalid IP with nil logger does not panic", func(t *testing.T) {
		s := &Session{lifecycle: newTestLifecycle(), logger: nil}
		// Must not panic.
		WithLocalBindIP("garbage")(s)
		if s.localBindIP != nil {
			t.Errorf("invalid IP should leave localBindIP nil, got %v", s.localBindIP)
		}
	})
}
