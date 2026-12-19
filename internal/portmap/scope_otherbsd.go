//go:build dragonfly || freebsd || netbsd || openbsd

package portmap

const ifScope = 0 // only macOS scopes default routes to an interface
