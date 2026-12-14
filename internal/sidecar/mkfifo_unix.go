//go:build unix

package sidecar

import "syscall"

func mkfifo(path string) error {
	return syscall.Mkfifo(path, 0o666)
}
