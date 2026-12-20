//go:build unix

package main

import (
	"os"
	"syscall"
)

func extraSignals() []os.Signal {
	return []os.Signal{syscall.SIGHUP}
}

func isSIGHUP(sig os.Signal) bool {
	return sig == syscall.SIGHUP
}
