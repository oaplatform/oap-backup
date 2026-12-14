//go:build !unix

package sidecar

import "errors"

// mkfifo exists so that the binary builds for a developer's machine; the
// upload container always runs on Linux.
func mkfifo(string) error {
	return errors.ErrUnsupported
}
