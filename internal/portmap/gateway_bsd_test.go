//go:build darwin || dragonfly || freebsd || netbsd || openbsd

package portmap

import (
	"syscall"
	"testing"
)

func TestIsDefaultRoute(t *testing.T) {
	zero := &syscall.SockaddrInet4{}
	half := &syscall.SockaddrInet4{Addr: [4]byte{128}} // 0.0.0.0/1: a VPN's redirect
	if !isDefault(zero, nil) || !isDefault(zero, zero) {
		t.Fatal("0.0.0.0/0 not taken as the default route")
	}
	if isDefault(zero, half) || isDefault(&syscall.SockaddrInet4{Addr: [4]byte{10}}, nil) {
		t.Fatal("a narrower route taken as the default route")
	}
}
