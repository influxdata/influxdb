//go:build windows

package helper

import "syscall"

// Operating system errors whose values differ by platform. Use them with
// errors.Is or require.ErrorIs instead of matching error text, which also
// differs by platform.
//
// Windows reports socket errors as WSA* values. The matching syscall.E*
// constants exist on Windows, but Go invented their values, so the OS never
// returns them and they never match.
const (
	// ErrConnReset is the error a TCP reset from the peer produces.
	ErrConnReset = syscall.WSAECONNRESET
)
