//go:build !linux && !darwin && !freebsd && !windows

package server

import (
	"errors"
	"os"
)

func tryRepairFileLock(*os.File) (bool, error) {
	return false, errors.New("temporary repair workspace locking is unavailable on this platform")
}
