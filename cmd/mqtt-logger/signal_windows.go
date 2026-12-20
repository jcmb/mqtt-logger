//go:build windows

package main

import "os"

func extraSignals() []os.Signal {
	return nil
}

func isSIGHUP(sig os.Signal) bool {
	return false
}
