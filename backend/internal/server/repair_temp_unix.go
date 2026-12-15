//go:build linux || darwin || freebsd

package server

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func tryRepairFileLock(file *os.File) (bool, error) {
	err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if errors.Is(err, unix.EWOULDBLOCK) {
		return false, nil
	}
	return err == nil, err
}
