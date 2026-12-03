//go:build unix

package helper

import "syscall"

// Operating system errors whose values differ by platform. Use them with
// errors.Is or require.ErrorIs instead of matching error text, which also
// differs by platform.
const (
	// ErrConnReset is the error a TCP reset from the peer produces.
	ErrConnReset = syscall.ECONNRESET
)
