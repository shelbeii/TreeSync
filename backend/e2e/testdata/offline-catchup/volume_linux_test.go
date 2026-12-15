//go:build sidecarstress

package offline

import (
	"path/filepath"
	"testing"

	"golang.org/x/sys/unix"
)

func validateIsolatedVolume(t *testing.T, path string) {
	t.Helper()
	if !filepath.IsAbs(path) {
		t.Fatal("capacity fixture requires an absolute mount path")
	}
	var fs unix.Statfs_t
	var mount, parent unix.Stat_t
	if err := unix.Statfs(path, &fs); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(path, &mount); err != nil {
		t.Fatal(err)
	}
	if err := unix.Stat(filepath.Dir(filepath.Clean(path)), &parent); err != nil {
		t.Fatal(err)
	}
	if fs.Type != unix.TMPFS_MAGIC || fs.Blocks*uint64(fs.Bsize) > 512<<20 || mount.Dev == parent.Dev {
		t.Fatal("capacity fixture requires a dedicated Linux tmpfs mount of at most 512 MiB")
	}
}
