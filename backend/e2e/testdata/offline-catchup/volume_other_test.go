//go:build !linux && sidecarstress

package offline

import "testing"

func validateIsolatedVolume(t *testing.T, _ string) {
	t.Helper()
	t.Fatal("the isolated filesystem test requires Linux tmpfs")
}
