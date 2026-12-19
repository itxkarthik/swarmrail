// Package portmap opens the listen port on the home router, so peers on
// the internet can reach us: with PCP (RFC 6887), NAT-PMP (RFC 6886) or
// UPnP IGD. IPv4 only: IPv6 needs no address translation.
package portmap

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/netip"
	"sync/atomic"
	"time"
)

const (
	lease       = 2 * time.Hour    // asked for; RFC 6886 §3.3 recommends it
	maxRenew    = 20 * time.Minute // re-add at least this often, in case the router restarted and lost it
	retryAfter  = 5 * time.Minute  // after every method failed
	releaseTime = 2 * time.Second  // to delete the mappings at shutdown
)

// State is where mapping stands.
type State int

const (
	StateOff State = iota
	StateSearching
	StateMapped
	StateFailed
)

// Status says how the listen port is reachable from the internet.
type Status struct {
	State  State
	Method string // "PCP", "NAT-PMP" or "UPnP" when mapped
	// External is the mapped TCP port on the router; its address is
	// invalid when the router did not tell us its public address.
	External netip.AddrPort
	UDPPort  uint16 // the mapped UDP port; 0 when UDP is not mapped
}

func (s Status) String() string {
	switch s.State {
	case StateSearching:
		return "searching"
	case StateMapped:
		if !s.External.Addr().IsValid() {
			return fmt.Sprintf("%s port %d", s.Method, s.External.Port())
		}
		return s.Method + " " + s.External.String()
	case StateFailed:
		return "no router answered"
	}
	return "off"
}

// Config sets up a Mapper.
type Config struct {
	Port uint16 // the local listen port, mapped for TCP
	UDP  bool   // map Port for UDP too
	// KeyPath keeps the PCP secret across restarts, so a restarted process
	// can renew the mapping it left; "" makes a new one each run.
	KeyPath string
	Logger  *slog.Logger
}

// method is one way of asking the router for a mapping.
type method interface {
	name() string
	// add maps the internal port, asking for the external one.
	add(ctx context.Context, proto string, internal, external uint16, lease time.Duration) (mapped netip.AddrPort, granted time.Duration, err error)
	remove(ctx context.Context, proto string, internal, external uint16) error
}

// Mapper keeps the listen port mapped while Run runs.
type Mapper struct {
	cfg    Config
	status atomic.Pointer[Status]
	pcp    *pmp   // used by Run only
	key    []byte // PCP secret, loaded by Run

	gateway func() (netip.Addr, error) // the default route's next hop
	pmpPort uint16
	ssdp    netip.AddrPort // invalid: no UPnP
}

func New(cfg Config) *Mapper {
	if cfg.Logger == nil {
		cfg.Logger = slog.New(slog.DiscardHandler)
	}
	m := &Mapper{cfg: cfg, gateway: defaultGateway, pmpPort: pmpPort, ssdp: ssdpAddr}
	m.status.Store(&Status{State: StateSearching})
	return m
}

// Status is the current mapping. Safe for concurrent use.
func (m *Mapper) Status() Status { return *m.status.Load() }

// Run maps the port, keeps it mapped, and removes the mapping when ctx
// ends. When no method works it tries again every few minutes.
func (m *Mapper) Run(ctx context.Context) {
	for {
		m.status.Store(&Status{State: StateSearching})
		err := m.attempt(ctx)
		if ctx.Err() != nil {
			return
		}
		m.cfg.Logger.Info("port mapping failed; peers behind other NATs cannot reach us", "err", err)
		m.status.Store(&Status{State: StateFailed})
		select {
		case <-ctx.Done():
			return
		case <-time.After(retryAfter):
		}
	}
}

// attempt holds a mapping with the first method that makes one, until ctx
// ends or the method stops working.
func (m *Mapper) attempt(ctx context.Context) error {
	var errs []error
	if gw, err := m.gateway(); err != nil {
		errs = append(errs, fmt.Errorf("PCP/NAT-PMP: %w", err))
	} else if err := m.hold(ctx, m.pmpFor(netip.AddrPortFrom(gw, m.pmpPort))); err != nil {
		errs = append(errs, err)
	}
	if ctx.Err() != nil {
		return nil
	}
	if u, err := findUPnP(ctx, m.ssdp, ssdpWait); err != nil {
		errs = append(errs, fmt.Errorf("UPnP: %w", err))
	} else if err := m.hold(ctx, u); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// hold maps the port with meth and renews it until ctx ends (nil), then
// deletes it, or until a renewal fails (the error).
func (m *Mapper) hold(ctx context.Context, meth method) error {
	protos := []string{"TCP"}
	if m.cfg.UDP {
		protos = append(protos, "UDP")
	}
	held := map[string]uint16{} // protocol -> external port
	defer func() {
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), releaseTime)
		defer cancel()
		for proto, external := range held {
			if err := meth.remove(rctx, proto, m.cfg.Port, external); err != nil {
				m.cfg.Logger.Debug("could not remove port mapping", "method", meth.name(), "proto", proto, "err", err)
			}
		}
	}()
	for {
		renew := maxRenew
		var status Status
		var udp uint16
		for _, proto := range protos {
			old, renewing := held[proto]
			ext, granted, err := meth.add(ctx, proto, m.cfg.Port, cmp.Or(old, m.cfg.Port), lease)
			if err != nil && proto == "UDP" { // best effort: TCP is what peers dial
				m.cfg.Logger.Debug("could not map the DHT port", "method", meth.name(), "err", err)
				continue
			}
			if err != nil {
				return fmt.Errorf("%s %s: %w", meth.name(), proto, err)
			}
			// Moved: UPnP keeps the old mapping open until deleted. PCP and
			// NAT-PMP key mappings by internal port, so the renewal replaced
			// it, and a delete would remove the new one.
			if renewing && old != ext.Port() && meth.name() == "UPnP" {
				if err := meth.remove(ctx, proto, m.cfg.Port, old); err != nil {
					m.cfg.Logger.Debug("could not remove port mapping", "method", meth.name(), "proto", proto, "err", err)
				}
			}
			held[proto] = ext.Port()
			if proto == "TCP" {
				status = Status{State: StateMapped, Method: meth.name(), External: ext}
			} else {
				udp = ext.Port()
			}
			if granted > 0 {
				renew = min(renew, granted/2)
			}
		}
		status.UDPPort = udp
		if m.Status() != status {
			m.cfg.Logger.Info("listen port mapped", "method", status.Method, "external", status.External, "udp", udp)
		}
		m.status.Store(&status)
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(renew):
		}
	}
}

// pmpFor keeps one PCP client per gateway across attempts.
func (m *Mapper) pmpFor(gw netip.AddrPort) *pmp {
	if m.key == nil {
		m.key = loadKey(m.cfg.KeyPath, m.cfg.Logger)
	}
	if m.pcp == nil || m.pcp.gw != gw {
		m.pcp = newPMP(gw, m.key)
	}
	return m.pcp
}
