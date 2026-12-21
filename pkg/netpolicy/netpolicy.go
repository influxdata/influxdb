// Package netpolicy holds the network rules influxd's listeners and dialers
// follow: which IP family they use, and whether UDP is allowed.
//
// A nil *Policy means "no restrictions", so tests and tools can pass nil.
package netpolicy

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/netip"
	"strings"
	"syscall"
)

var (
	// ErrIPFamilyNotAllowed means a network or address of an IP family that
	// ip-family excludes was used.
	ErrIPFamilyNotAllowed = errors.New("IP family not allowed")

	// ErrUDPDenied means a UDP socket was requested while udp-policy refuses UDP.
	ErrUDPDenied = errors.New("UDP is refused: udp-policy is deny")

	// ErrUnknownIPFamily means an ip-family value is not one of the names
	// IPFamily accepts.
	ErrUnknownIPFamily = errors.New("unknown ip-family")

	// ErrUnknownUDPPolicy means a udp-policy value is not one of the names
	// UDPPolicy accepts.
	ErrUnknownUDPPolicy = errors.New("unknown udp-policy")
)

// enumString returns names[v], or "typ(v)" for a value with no name.
func enumString[T ~int](names []string, v T, typ string) string {
	if v >= 0 && int(v) < len(names) {
		return names[v]
	}
	return fmt.Sprintf("%s(%d)", typ, int(v))
}

// enumParse returns the value whose name matches text, ignoring case. Empty
// text is the zero value. An unknown name returns errUnknown, listing names.
func enumParse[T ~int](names []string, text []byte, errUnknown error) (T, error) {
	name := string(text)
	if name == "" {
		return 0, nil
	}
	for i, n := range names {
		if strings.EqualFold(name, n) {
			return T(i), nil
		}
	}
	return 0, fmt.Errorf("%w: %q. available values: %s", errUnknown, name, strings.Join(names, ", "))
}

// IPFamily determines which IP family sockets use. In TOML it is a
// case-insensitive name. The zero value is IPAny, which is the behavior before
// ip-family existed.
type IPFamily int

const (
	// IPAny allows IPv4 and IPv6 ("any"). Note that Go listens dual-stack on
	// "0.0.0.0" and "[::]" as well as on an empty host.
	IPAny IPFamily = iota

	// IPv4Only restricts every TCP and UDP socket to IPv4 ("ipv4").
	IPv4Only

	// IPv6Only restricts every TCP and UDP socket to IPv6 ("ipv6").
	IPv6Only
)

var ipFamilyNames = []string{
	IPAny:    "any",
	IPv4Only: "ipv4",
	IPv6Only: "ipv6",
}

// String returns the family's name, or "IPFamily(n)" for an unknown value.
func (f IPFamily) String() string { return enumString(ipFamilyNames, f, "IPFamily") }

// MarshalText returns the family's name. An unknown value prints as
// "IPFamily(n)" instead of failing, so it can still be shown for debugging.
func (f IPFamily) MarshalText() ([]byte, error) { return []byte(f.String()), nil }

// UnmarshalText sets f from a case-insensitive family name. An empty name sets
// the zero value, IPAny.
func (f *IPFamily) UnmarshalText(text []byte) error {
	v, err := enumParse[IPFamily](ipFamilyNames, text, ErrUnknownIPFamily)
	if err != nil {
		return err
	}
	*f = v
	return nil
}

// suffix returns the network suffix that should be used for dial and listen
// type functions. No suffix is returned for IPAny or an unknown value.
func (f IPFamily) suffix() string {
	switch f {
	case IPv4Only:
		return "4"
	case IPv6Only:
		return "6"
	}
	return ""
}

// UDPPolicy determines the UDP policy. In TOML it is a case-insensitive name.
// The zero value is UDPAllow, which is the behavior before udp-policy existed.
type UDPPolicy int

const (
	// UDPAllow allows UDP listeners and destinations ("allow").
	UDPAllow UDPPolicy = iota

	// UDPDeny refuses every UDP listener and destination ("deny").
	UDPDeny
)

var udpPolicyNames = []string{
	UDPAllow: "allow",
	UDPDeny:  "deny",
}

// String returns the policy's name, or "UDPPolicy(n)" for an unknown value.
func (u UDPPolicy) String() string { return enumString(udpPolicyNames, u, "UDPPolicy") }

// MarshalText returns the policy's name. An unknown value prints as
// "UDPPolicy(n)" instead of failing, so it can still be shown for debugging.
func (u UDPPolicy) MarshalText() ([]byte, error) { return []byte(u.String()), nil }

// UnmarshalText sets u from a case-insensitive policy name. An empty name sets
// the zero value, UDPAllow.
func (u *UDPPolicy) UnmarshalText(text []byte) error {
	v, err := enumParse[UDPPolicy](udpPolicyNames, text, ErrUnknownUDPPolicy)
	if err != nil {
		return err
	}
	*u = v
	return nil
}

// Options are the network rules. They are set at startup.
type Options struct {
	// IPFamily is which IP family TCP and UDP sockets use.
	IPFamily IPFamily

	// UDP is what UDP is allowed.
	UDP UDPPolicy
}

// Policy holds the rules every listener and dialer must follow. It is set at
// startup and never changes.
type Policy struct {
	opts Options
}

// New returns a Policy with opts.
func New(opts Options) *Policy {
	return &Policy{opts: opts}
}

// IPFamily returns the IP family rule. It is IPAny for a nil Policy.
func (p *Policy) IPFamily() IPFamily {
	if p == nil {
		return IPAny
	}
	return p.opts.IPFamily
}

// UDP returns the UDP policy. It is UDPAllow for a nil Policy.
func (p *Policy) UDP() UDPPolicy {
	if p == nil {
		return UDPAllow
	}
	return p.opts.UDP
}

// isUDP reports whether network is a UDP network.
func isUDP(network string) bool {
	return network == "udp" || network == "udp4" || network == "udp6"
}

// isUnix reports whether network is a unix socket network, which no rule
// affects.
func isUnix(network string) bool {
	return network == "unix" || network == "unixgram" || network == "unixpacket"
}

// checkUDP returns ErrUDPDenied if network is a UDP network and p refuses UDP.
// A UDPPolicy value it doesn't know is treated as deny, so it fails closed.
func (p *Policy) checkUDP(network string) error {
	if !isUDP(network) || p.UDP() == UDPAllow {
		return nil
	}
	return fmt.Errorf("%w: network %q", ErrUDPDenied, network)
}

// Network returns the network to use in place of network, or an error if p
// refuses it. UDP networks are refused when the UDP policy is deny. Under an
// IP family restriction, "tcp" and "udp" get the family's suffix ("tcp6",
// "udp4", ...), a network already naming that family is kept, and one naming
// the other family is refused. Go opens "tcp6" and "udp6" sockets with
// IPV6_V6ONLY set, so the kernel refuses IPv4 and IPv4-mapped peers; "tcp4"
// and "udp4" sockets are AF_INET and never see IPv6. A host name resolves
// only to addresses of the network's family. Unix sockets, including
// unixgram, are never affected. An unknown IPFamily value refuses every IP
// network, so it fails closed.
func (p *Policy) Network(network string) (string, error) {
	if err := p.checkUDP(network); err != nil {
		return "", err
	}
	fam := p.IPFamily()
	if fam == IPAny || isUnix(network) {
		return network, nil
	}
	switch network {
	case "tcp", "tcp4", "tcp6", "udp", "udp4", "udp6":
		proto, suffix := network[:3], network[3:]
		if want := fam.suffix(); want != "" && (suffix == "" || suffix == want) {
			return proto + want, nil
		}
	}
	return "", fmt.Errorf("%w: network %q under ip-family %s", ErrIPFamilyNotAllowed, network, fam)
}

// CheckAddress returns an error if address, a "host:port", has an IP literal
// host of a family p doesn't allow. IPv4-mapped IPv6 literals
// ("::ffff:a.b.c.d") count as IPv4. Host names, an empty host and an empty
// address are allowed; the network decides which addresses they resolve to.
// Under an IP family restriction it also returns the error for any other
// address that isn't a "host:port"; under IPAny it doesn't parse address at
// all. Config validation uses it to report a bad bind address before anything
// listens.
func (p *Policy) CheckAddress(address string) error {
	// The net package treats "" as an empty host and port, though Go doesn't
	// document it.
	if p.IPFamily() == IPAny || address == "" {
		return nil
	}
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	if host == "" {
		return nil
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return nil // a host name
	}
	return p.checkIP(addr)
}

// Listen is net.Listen under p.
func (p *Policy) Listen(network, address string) (net.Listener, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, err
	}
	// A unix socket address is a path, not a host:port.
	if !isUnix(n) {
		if err := p.CheckAddress(address); err != nil {
			return nil, err
		}
	}
	return net.Listen(n, address)
}

// ResolveUDPAddr is net.ResolveUDPAddr under p. It refuses to resolve when p
// refuses UDP, since the only use of the result is a UDP socket.
func (p *Policy) ResolveUDPAddr(network, address string) (*net.UDPAddr, error) {
	// net.ResolveUDPAddr takes "" to mean "udp".
	if network == "" {
		network = "udp"
	}
	n, err := p.Network(network)
	if err != nil {
		return nil, err
	}
	if err := p.CheckAddress(address); err != nil {
		return nil, err
	}
	return net.ResolveUDPAddr(n, address)
}

// ListenUDP is net.ListenUDP under p.
func (p *Policy) ListenUDP(network string, laddr *net.UDPAddr) (*net.UDPConn, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, err
	}
	if err := p.checkUDPAddr(laddr); err != nil {
		return nil, err
	}
	return net.ListenUDP(n, laddr)
}

// DialUDP is net.DialUDP under p.
func (p *Policy) DialUDP(network string, laddr, raddr *net.UDPAddr) (*net.UDPConn, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, err
	}
	if err := p.checkUDPAddr(laddr); err != nil {
		return nil, err
	}
	if err := p.checkUDPAddr(raddr); err != nil {
		return nil, err
	}
	return net.DialUDP(n, laddr, raddr)
}

// Dialer returns a copy of base, or of a zero Dialer when base is nil, that
// refuses connections p doesn't allow: UDP when the UDP policy is deny, and
// addresses of an IP family p excludes. The checks run just before
// connecting, on the resolved address, so they cover host names too. Unix
// sockets are not checked. Any Control or ControlContext already on base
// still runs after the checks. Callers should also pass the network through
// Network, which picks the family before resolving and reports a refused
// network early.
func (p *Policy) Dialer(base *net.Dialer) *net.Dialer {
	d := new(net.Dialer)
	if base != nil {
		*d = *base
	}
	if p.IPFamily() == IPAny && p.UDP() == UDPAllow {
		return d
	}

	prevCtx, prev := d.ControlContext, d.Control
	d.Control = nil
	d.ControlContext = func(ctx context.Context, network, address string, c syscall.RawConn) error {
		if err := p.checkDial(network, address); err != nil {
			return err
		}
		switch {
		case prevCtx != nil:
			return prevCtx(ctx, network, address, c)
		case prev != nil:
			return prev(network, address, c)
		}
		return nil
	}
	return d
}

// checkDial is the Dialer's check of a socket about to connect. Go passes the
// socket's family-specific network ("tcp4", "udp6", ...) and the resolved
// address, whose host is empty when dialing the local system (":8086").
func (p *Policy) checkDial(network, address string) error {
	if isUnix(network) {
		return nil
	}
	if _, err := p.Network(network); err != nil {
		return err
	}
	return p.CheckAddress(address)
}

// checkUDPAddr is checkIP for a UDP address, which may be nil.
func (p *Policy) checkUDPAddr(a *net.UDPAddr) error {
	if a == nil {
		return nil
	}
	return p.checkIP(a.AddrPort().Addr())
}

// checkIP returns ErrIPFamilyNotAllowed if addr is of a family p excludes.
// IPv4-mapped IPv6 addresses count as IPv4. An invalid addr, which is what a
// UDPAddr with no IP (a wildcard bind such as ":8089") yields, is allowed:
// the network already decides its family. The unspecified addresses
// "0.0.0.0" and "::" are checked like any other literal.
func (p *Policy) checkIP(addr netip.Addr) error {
	if !addr.IsValid() {
		return nil
	}
	is4 := addr.Unmap().Is4()
	switch fam := p.IPFamily(); {
	case fam == IPAny,
		fam == IPv4Only && is4,
		fam == IPv6Only && !is4:
		return nil
	default:
		return fmt.Errorf("%w: address %s under ip-family %s", ErrIPFamilyNotAllowed, addr, fam)
	}
}
