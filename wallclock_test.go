package ads

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Durations come from the monotonic clock: wall-clock nanoseconds jump when the
// host sleeps or the clock is set, and windows measured with them misfire.
func TestNoWallClockArithmetic(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			if strings.Contains(line, "time.Now().UnixNano()") {
				t.Errorf("%s:%d measures time with wall-clock nanoseconds: %s", f, i+1, strings.TrimSpace(line))
			}
		}
	}
}
