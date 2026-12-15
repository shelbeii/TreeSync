//go:build !linux && !darwin && !freebsd && !windows

package storage

import "errors"

func volumeFreeBytes(string) (uint64, error) {
	return 0, errors.New("filesystem capacity measurement is unavailable on this platform")
}
