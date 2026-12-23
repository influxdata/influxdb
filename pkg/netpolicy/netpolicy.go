// Package netpolicy holds the network rules influxd's listeners and dialers
// follow: which IP family they use, and whether UDP is allowed.
//
// The IP family is enforced through the network: "tcp" becomes "tcp4" or
// "tcp6", and so on. The socket's family then decides what it can reach, so
// addresses are left to the net package, which handles them as it always does.
//
// A nil *Policy means "no restrictions". New code should pass Unrestricted
// instead, so that a forgotten policy stands out.
package netpolicy

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"strings"
)

// The networks the net package accepts. It has no constants for them. An IP
// network needs a protocol to dial or listen, such as NetworkIP4 + ":icmp".
const (
	NetworkTCP  = "tcp"
	NetworkTCP4 = "tcp4"
	NetworkTCP6 = "tcp6"

	NetworkUDP  = "udp"
	NetworkUDP4 = "udp4"
	NetworkUDP6 = "udp6"

	NetworkIP  = "ip"
	NetworkIP4 = "ip4"
	NetworkIP6 = "ip6"

	NetworkUnix       = "unix"
	NetworkUnixgram   = "unixgram"
	NetworkUnixpacket = "unixpacket"
)

var (
	// ErrIPFamilyNotAllowed means a network of an IP family that ip-family
	// excludes was used.
	ErrIPFamilyNotAllowed = errors.New("IP family not allowed")

	// ErrUDPDenied means a UDP socket was requested while udp-policy refuses UDP.
	ErrUDPDenied = errors.New("UDP is refused: udp-policy is deny")

	// ErrUnknownIPFamily means an ip-family value is not one of the names
	// IPFamily accepts.
	ErrUnknownIPFamily = errors.New("unknown ip-family")

	// ErrUnknownUDPPolicy means a udp-policy value is not one of the names
	// UDPPolicy accepts.
	ErrUnknownUDPPolicy = errors.New("unknown udp-policy")

	// ErrUnmarshalNil means UnmarshalText was called on a nil pointer.
	ErrUnmarshalNil = errors.New("can't unmarshal into a nil pointer")
)

// enumString returns names[v], or "typ(v)" for a value with no name.
func enumString[T ~int](names []string, v T, typ string) string {
	if v >= 0 && int(v) < len(names) {
		return names[v]
	}
	return fmt.Sprintf("%s(%d)", typ, int(v))
}

// enumUnmarshal sets v to the value whose name matches text, ignoring case.
// Empty text is the zero value. An unknown name leaves v alone and returns
// errUnknown, listing names. A nil v returns ErrUnmarshalNil.
func enumUnmarshal[T ~int](v *T, names []string, text []byte, errUnknown error) error {
	if v == nil {
		return fmt.Errorf("%w: %T", ErrUnmarshalNil, v)
	}
	name := string(text)
	if name == "" {
		*v = 0
		return nil
	}
	for i, n := range names {
		if strings.EqualFold(name, n) {
			*v = T(i)
			return nil
		}
	}
	return fmt.Errorf("%w: %q. available values: %s", errUnknown, name, strings.Join(names, ", "))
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
	return enumUnmarshal(f, ipFamilyNames, text, ErrUnknownIPFamily)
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

	// UDPDeny refuses every UDP listener and destination ("deny"). It doesn't
	// cover raw IP networks ("ip4:udp"), which influxd never opens.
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
	return enumUnmarshal(u, udpPolicyNames, text, ErrUnknownUDPPolicy)
}

// Options are the network rules. They are set at startup.
type Options struct {
	// IPFamily is which IP family TCP and UDP sockets use.
	IPFamily IPFamily

	// UDP determines whether UDP is allowed.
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

// Unrestricted returns a Policy that allows everything. Prefer it to a nil
// Policy, which looks the same as a forgotten one.
func Unrestricted() *Policy { return New(Options{}) }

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

// isTCP reports whether network is a TCP network.
func isTCP(network string) bool {
	return network == NetworkTCP || network == NetworkTCP4 || network == NetworkTCP6
}

// isUDP reports whether network is a UDP network.
func isUDP(network string) bool {
	return network == NetworkUDP || network == NetworkUDP4 || network == NetworkUDP6
}

// isUnix reports whether network is a unix socket network, which no rule
// affects.
func isUnix(network string) bool {
	return network == NetworkUnix || network == NetworkUnixgram || network == NetworkUnixpacket
}

// isRawIP reports whether network is a raw IP network ("ip4:icmp", "ip6", ...).
func isRawIP(network string) bool {
	name, _, _ := strings.Cut(network, ":")
	return name == NetworkIP || name == NetworkIP4 || name == NetworkIP6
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
// unixgram, are never affected. Under an IP family restriction, raw IP
// networks are refused, and a network the net package doesn't know returns
// net.UnknownNetworkError, as net would. An unknown IPFamily value refuses
// every IP network, so it fails closed.
func (p *Policy) Network(network string) (string, error) {
	if err := p.checkUDP(network); err != nil {
		return "", err
	}
	fam := p.IPFamily()
	if fam == IPAny || isUnix(network) {
		return network, nil
	}
	switch {
	case isTCP(network), isUDP(network):
		proto, suffix := network[:3], network[3:]
		if want := fam.suffix(); want != "" && (suffix == "" || suffix == want) {
			return proto + want, nil
		}
		return "", fmt.Errorf("%w: network %q under ip-family %s", ErrIPFamilyNotAllowed, network, fam)
	case isRawIP(network):
		return "", fmt.Errorf("%w: raw IP network %q under ip-family %s", ErrIPFamilyNotAllowed, network, fam)
	}
	return "", net.UnknownNetworkError(network)
}

// Listen is net.Listen under p.
func (p *Policy) Listen(network, address string) (net.Listener, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Err: err}
	}
	return net.Listen(n, address)
}

// ResolveUDPAddr is net.ResolveUDPAddr under p. It refuses to resolve when p
// refuses UDP, since the only use of the result is a UDP socket.
func (p *Policy) ResolveUDPAddr(network, address string) (*net.UDPAddr, error) {
	// net.ResolveUDPAddr takes "" to mean "udp".
	if network == "" {
		network = NetworkUDP
	}
	n, err := p.Network(network)
	if err != nil {
		return nil, err
	}
	return net.ResolveUDPAddr(n, address)
}

// ListenUDP is net.ListenUDP under p.
func (p *Policy) ListenUDP(network string, laddr *net.UDPAddr) (*net.UDPConn, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "listen", Net: network, Addr: opAddr(laddr), Err: err}
	}
	return net.ListenUDP(n, laddr)
}

// DialUDP is net.DialUDP under p.
func (p *Policy) DialUDP(network string, laddr, raddr *net.UDPAddr) (*net.UDPConn, error) {
	n, err := p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Source: opAddr(laddr), Addr: opAddr(raddr), Err: err}
	}
	return net.DialUDP(n, laddr, raddr)
}

// opAddr returns a as a net.Addr for a net.OpError, keeping a nil *UDPAddr
// out of the interface, as the net package does.
func opAddr(a *net.UDPAddr) net.Addr {
	if a == nil {
		return nil
	}
	return a
}

// Dialer dials under a Policy. Every method passes the network through
// Policy.Network, so a "tcp" dial uses only the allowed IP family. It never
// hands out its net.Dialer, so a dial can't skip that step.
type Dialer struct {
	p *Policy
	d net.Dialer
}

// Dialer returns a Dialer with base's settings, or a zero net.Dialer's when
// base is nil. It copies base, so later changes to base don't affect it.
func (p *Policy) Dialer(base *net.Dialer) *Dialer {
	d := &Dialer{p: p}
	if base != nil {
		d.d = *base
	}
	return d
}

// Dial is net.Dialer.Dial under the Dialer's Policy.
func (d *Dialer) Dial(network, address string) (net.Conn, error) {
	return d.DialContext(context.Background(), network, address)
}

// DialContext is net.Dialer.DialContext under the Dialer's Policy.
func (d *Dialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	n, err := d.p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	return d.d.DialContext(ctx, n, address)
}

// DialTLS is tls.DialWithDialer under the Dialer's Policy.
func (d *Dialer) DialTLS(network, address string, config *tls.Config) (*tls.Conn, error) {
	n, err := d.p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	return tls.DialWithDialer(&d.d, n, address, config)
}

// DialTLSContext is tls.Dialer.DialContext under the Dialer's Policy. As
// there, a config without a ServerName gets the host from address. The
// returned net.Conn is a *tls.Conn.
func (d *Dialer) DialTLSContext(ctx context.Context, network, address string, config *tls.Config) (net.Conn, error) {
	n, err := d.p.Network(network)
	if err != nil {
		return nil, &net.OpError{Op: "dial", Net: network, Err: err}
	}
	td := tls.Dialer{NetDialer: &d.d, Config: config}
	return td.DialContext(ctx, n, address)
}
