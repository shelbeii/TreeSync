//go:build sidecarstress

package offline

import (
	"os"
	"testing"
)

func TestLongOfflineCapacityCatchUp(t *testing.T) {
	testAgedOutboxCatchUp(t, true, 120100, "")
}

func TestIsolatedFilesystemFullCatchUp(t *testing.T) {
	path := os.Getenv("TREESYNC_SIDECAR_FULL_VOLUME")
	if path == "" {
		t.Skip("set TREESYNC_SIDECAR_FULL_VOLUME to a dedicated disposable Linux tmpfs")
	}
	validateIsolatedVolume(t, path)
	testAgedOutboxCatchUp(t, true, 10100, path)
}
