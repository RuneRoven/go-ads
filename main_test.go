//go:build !integration

package ads

import (
	"os"
	"testing"
)

func TestMain(m *testing.M) {
	os.Exit(runWithLogCheck(m))
}
