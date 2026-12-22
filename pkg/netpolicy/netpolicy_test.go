package netpolicy_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/influxdata/influxdb/pkg/netpolicy"
	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/stretchr/testify/require"
)

var (
	ipv4 = netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv4Only})
	ipv6 = netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only})
	deny = netpolicy.New(netpolicy.Options{UDP: netpolicy.UDPDeny})
)

// skipWithoutLoopback skips the test unless host, "127.0.0.1" or "::1", can
// be bound.
func skipWithoutLoopback(t *testing.T, host string) {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if err != nil {
		t.Skipf("can't bind %s: %v", host, err)
	}
	require.NoError(t, ln.Close())
}

// listenAll listens on every IP family the host has, so only the dialer picks
// one. Without 127.0.0.1, Go opens a "tcp" wildcard as an IPv4-only socket, so
// "tcp6" is used there.
func listenAll(t *testing.T) net.Listener {
	t.Helper()
	network := "tcp"
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err != nil {
		network = "tcp6"
	} else {
		require.NoError(t, ln.Close())
	}
	ln, err := net.Listen(network, ":0")
	require.NoError(t, err)
	return ln
}

// port returns ln's port as a string.
func port(t *testing.T, ln net.Listener) string {
	t.Helper()
	ap, err := netip.ParseAddrPort(ln.Addr().String())
	require.NoError(t, err)
	return strconv.Itoa(int(ap.Port()))
}

// requireOnlyAccepts requires that ln accepts connections to own but not to
// other. Another process may hold ln's port on other, so that dial's result
// says nothing about ln.
func requireOnlyAccepts(t *testing.T, ln net.Listener, own, other string) {
	t.Helper()
	p := port(t, ln)
	if c, err := net.Dial("tcp", net.JoinHostPort(other, p)); err == nil {
		defer th.CheckedClose(t, c)()
	}
	want, err := net.Dial("tcp", net.JoinHostPort(own, p))
	require.NoError(t, err)
	defer th.CheckedClose(t, want)()
	got, err := ln.Accept()
	require.NoError(t, err)
	defer th.CheckedClose(t, got)()
	require.Equal(t, want.LocalAddr().String(), got.RemoteAddr().String())
}

// requireRemoteHost requires that c is connected to host, then closes c.
func requireRemoteHost(t *testing.T, c net.Conn, host string) {
	t.Helper()
	got, _, err := net.SplitHostPort(c.RemoteAddr().String())
	require.NoError(t, err)
	require.Equal(t, host, got)
	require.NoError(t, c.Close())
}

// listenResult returns ln's type and the host it listens on, or err's message
// when err isn't nil, and closes ln. It lets a Listen result be compared with
// net.Listen's.
func listenResult(t *testing.T, ln net.Listener, err error) string {
	t.Helper()
	if err != nil {
		require.Nil(t, ln)
		return err.Error()
	}
	defer th.CheckedClose(t, ln)()
	host, _, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	return fmt.Sprintf("%T %s", ln, host)
}

// dialResult is listenResult for a dial. It keeps the types on an error too,
// so a typed nil or a wrapped error shows up.
func dialResult(t *testing.T, c net.Conn, err error) string {
	t.Helper()
	if err != nil {
		return fmt.Sprintf("%T %T %v", c, err, err)
	}
	defer th.CheckedClose(t, c)()
	host, _, err := net.SplitHostPort(c.RemoteAddr().String())
	require.NoError(t, err)
	return fmt.Sprintf("%T %s", c, host)
}

// tlsServer starts an HTTPS server on a listenAll listener. It
// returns the server's port and a config that trusts its certificate, which
// covers 127.0.0.1 and ::1.
func tlsServer(t *testing.T) (string, *tls.Config) {
	t.Helper()
	srv := httptest.NewUnstartedServer(http.NotFoundHandler())
	require.NoError(t, srv.Listener.Close())
	ln := listenAll(t)
	srv.Listener = ln
	srv.StartTLS()
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	return port(t, ln), &tls.Config{RootCAs: pool}
}

// udpLocalHost returns the host c is bound to, or err's message when err isn't
// nil, and closes c.
func udpLocalHost(t *testing.T, c *net.UDPConn, err error) string {
	t.Helper()
	if err != nil {
		require.Nil(t, c)
		return err.Error()
	}
	defer th.CheckedClose(t, c)()
	host, _, err := net.SplitHostPort(c.LocalAddr().String())
	require.NoError(t, err)
	return host
}

// shortTempDir returns a temporary directory with a path short enough for a
// unix socket.
func shortTempDir(t *testing.T) string {
	t.Helper()
	dir, err := os.MkdirTemp("", "np")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(dir)) })
	return dir
}

func TestIPFamily_Text(t *testing.T) {
	for _, tc := range []struct {
		text string
		want netpolicy.IPFamily
	}{
		{"any", netpolicy.IPAny},
		{"ANY", netpolicy.IPAny},
		{"", netpolicy.IPAny},
		{"ipv4", netpolicy.IPv4Only},
		{"IPv4", netpolicy.IPv4Only},
		{"ipv6", netpolicy.IPv6Only},
		{"IPV6", netpolicy.IPv6Only},
	} {
		t.Run(tc.text, func(t *testing.T) {
			// Start from a non-zero value so "" visibly resets it.
			f := netpolicy.IPFamily(42)
			require.NoError(t, f.UnmarshalText([]byte(tc.text)))
			require.Equal(t, tc.want, f)
		})
	}

	for _, f := range []netpolicy.IPFamily{netpolicy.IPAny, netpolicy.IPv4Only, netpolicy.IPv6Only} {
		text, err := f.MarshalText()
		require.NoError(t, err)
		var got netpolicy.IPFamily
		require.NoError(t, got.UnmarshalText(text))
		require.Equal(t, f, got)
	}

	f := netpolicy.IPv6Only
	err := f.UnmarshalText([]byte("dual"))
	require.ErrorIs(t, err, netpolicy.ErrUnknownIPFamily)
	require.EqualError(t, err, `unknown ip-family: "dual". available values: any, ipv4, ipv6`)
	require.Equal(t, netpolicy.IPv6Only, f, "a failed UnmarshalText must not change the value")

	require.Equal(t, "IPFamily(3)", netpolicy.IPFamily(3).String())
	require.Equal(t, "IPFamily(-1)", netpolicy.IPFamily(-1).String())
	text, err := netpolicy.IPFamily(3).MarshalText()
	require.NoError(t, err)
	require.Equal(t, "IPFamily(3)", string(text))
}

func TestUDPPolicy_Text(t *testing.T) {
	for _, tc := range []struct {
		text string
		want netpolicy.UDPPolicy
	}{
		{"allow", netpolicy.UDPAllow},
		{"Allow", netpolicy.UDPAllow},
		{"", netpolicy.UDPAllow},
		{"deny", netpolicy.UDPDeny},
		{"DENY", netpolicy.UDPDeny},
	} {
		t.Run(tc.text, func(t *testing.T) {
			u := netpolicy.UDPPolicy(42)
			require.NoError(t, u.UnmarshalText([]byte(tc.text)))
			require.Equal(t, tc.want, u)
		})
	}

	for _, u := range []netpolicy.UDPPolicy{netpolicy.UDPAllow, netpolicy.UDPDeny} {
		text, err := u.MarshalText()
		require.NoError(t, err)
		var got netpolicy.UDPPolicy
		require.NoError(t, got.UnmarshalText(text))
		require.Equal(t, u, got)
	}

	u := netpolicy.UDPDeny
	err := u.UnmarshalText([]byte("encrypted-only"))
	require.ErrorIs(t, err, netpolicy.ErrUnknownUDPPolicy)
	require.EqualError(t, err, `unknown udp-policy: "encrypted-only". available values: allow, deny`)
	require.Equal(t, netpolicy.UDPDeny, u, "a failed UnmarshalText must not change the value")

	require.Equal(t, "UDPPolicy(2)", netpolicy.UDPPolicy(2).String())
	require.Equal(t, "UDPPolicy(-1)", netpolicy.UDPPolicy(-1).String())
	text, err := netpolicy.UDPPolicy(2).MarshalText()
	require.NoError(t, err)
	require.Equal(t, "UDPPolicy(2)", string(text))
}

func TestTOML(t *testing.T) {
	type config struct {
		IPFamily netpolicy.IPFamily  `toml:"ip-family"`
		UDP      netpolicy.UDPPolicy `toml:"udp-policy"`
	}

	var c config
	md, err := toml.Decode("ip-family = \"IPv6\"\nudp-policy = \"Deny\"\n", &c)
	require.NoError(t, err)
	require.Empty(t, md.Undecoded())
	require.Equal(t, config{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny}, c)

	var sb strings.Builder
	require.NoError(t, toml.NewEncoder(&sb).Encode(c))
	require.Equal(t, "ip-family = \"ipv6\"\nudp-policy = \"deny\"\n", sb.String())

	// toml.ParseError doesn't wrap, so only the message is left to check.
	_, err = toml.Decode(`ip-family = "dual"`, &c)
	require.EqualError(t, err, `toml: line 1 (last key "ip-family"): unknown ip-family: "dual". available values: any, ipv4, ipv6`)
	_, err = toml.Decode(`udp-policy = "maybe"`, &c)
	require.EqualError(t, err, `toml: line 1 (last key "udp-policy"): unknown udp-policy: "maybe". available values: allow, deny`)
}

func TestPolicy_Accessors(t *testing.T) {
	var p *netpolicy.Policy
	require.Equal(t, netpolicy.IPAny, p.IPFamily())
	require.Equal(t, netpolicy.UDPAllow, p.UDP())

	p = netpolicy.Unrestricted()
	require.NotNil(t, p)
	require.Equal(t, netpolicy.IPAny, p.IPFamily())
	require.Equal(t, netpolicy.UDPAllow, p.UDP())

	p = netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny})
	require.Equal(t, netpolicy.IPv6Only, p.IPFamily())
	require.Equal(t, netpolicy.UDPDeny, p.UDP())
}

func TestPolicy_Network(t *testing.T) {
	networks := []string{
		"tcp", "tcp4", "tcp6", "udp", "udp4", "udp6",
		"unix", "unixgram", "unixpacket",
		"ip", "ip4:icmp", "ip6:ipv6-icmp",
	}

	// want maps each network to its result; a missing network is refused.
	for _, tc := range []struct {
		family netpolicy.IPFamily
		want   map[string]string
	}{
		{netpolicy.IPAny, map[string]string{
			"tcp": "tcp", "tcp4": "tcp4", "tcp6": "tcp6",
			"udp": "udp", "udp4": "udp4", "udp6": "udp6",
			"unix": "unix", "unixgram": "unixgram", "unixpacket": "unixpacket",
			"ip": "ip", "ip4:icmp": "ip4:icmp", "ip6:ipv6-icmp": "ip6:ipv6-icmp",
		}},
		{netpolicy.IPv4Only, map[string]string{
			"tcp": "tcp4", "tcp4": "tcp4",
			"udp": "udp4", "udp4": "udp4",
			"unix": "unix", "unixgram": "unixgram", "unixpacket": "unixpacket",
		}},
		{netpolicy.IPv6Only, map[string]string{
			"tcp": "tcp6", "tcp6": "tcp6",
			"udp": "udp6", "udp6": "udp6",
			"unix": "unix", "unixgram": "unixgram", "unixpacket": "unixpacket",
		}},
		// An unknown family fails closed.
		{netpolicy.IPFamily(9), map[string]string{
			"unix": "unix", "unixgram": "unixgram", "unixpacket": "unixpacket",
		}},
	} {
		p := netpolicy.New(netpolicy.Options{IPFamily: tc.family})
		for _, network := range networks {
			t.Run(tc.family.String()+"/"+network, func(t *testing.T) {
				got, err := p.Network(network)
				want, ok := tc.want[network]
				if !ok {
					require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
					require.Empty(t, got)
					return
				}
				require.NoError(t, err)
				require.Equal(t, want, got)
			})
		}
	}

	var p *netpolicy.Policy
	got, err := p.Network("udp")
	require.NoError(t, err)
	require.Equal(t, "udp", got)

	got, err = ipv4.Network("tcp6")
	require.EqualError(t, err, `IP family not allowed: network "tcp6" under ip-family ipv4`)
	require.Empty(t, got)
	got, err = netpolicy.New(netpolicy.Options{IPFamily: 9}).Network("tcp")
	require.EqualError(t, err, `IP family not allowed: network "tcp" under ip-family IPFamily(9)`)
	require.Empty(t, got)
	got, err = ipv6.Network("ip4:icmp")
	require.EqualError(t, err, `IP family not allowed: raw IP network "ip4:icmp" under ip-family ipv6`)
	require.Empty(t, got)

	// A network the net package doesn't know is left to it without a
	// restriction, and refused with its error under one.
	got, err = netpolicy.New(netpolicy.Options{}).Network("TCP")
	require.NoError(t, err)
	require.Equal(t, "TCP", got)
	for _, p := range []*netpolicy.Policy{ipv4, ipv6, netpolicy.New(netpolicy.Options{IPFamily: 9})} {
		got, err := p.Network("TCP")
		require.Equal(t, net.UnknownNetworkError("TCP"), err, p.IPFamily())
		require.Empty(t, got)
	}
}

func TestPolicy_Network_UDPDeny(t *testing.T) {
	for _, tc := range []struct {
		family netpolicy.IPFamily
		tcp    string // what "tcp" maps to
	}{
		{netpolicy.IPAny, "tcp"},
		{netpolicy.IPv4Only, "tcp4"},
		{netpolicy.IPv6Only, "tcp6"},
	} {
		// An unknown UDP policy fails closed.
		for _, udp := range []netpolicy.UDPPolicy{netpolicy.UDPDeny, netpolicy.UDPPolicy(7)} {
			p := netpolicy.New(netpolicy.Options{IPFamily: tc.family, UDP: udp})
			t.Run(tc.family.String()+"/"+udp.String(), func(t *testing.T) {
				for _, network := range []string{"udp", "udp4", "udp6"} {
					got, err := p.Network(network)
					require.ErrorIs(t, err, netpolicy.ErrUDPDenied, network)
					require.Empty(t, got)
				}
				got, err := p.Network("tcp")
				require.NoError(t, err)
				require.Equal(t, tc.tcp, got)
				got, err = p.Network("unixgram")
				require.NoError(t, err)
				require.Equal(t, "unixgram", got)
			})
		}
	}

	got, err := deny.Network("udp4")
	require.EqualError(t, err, `UDP is refused: udp-policy is deny: network "udp4"`)
	require.Empty(t, got)
}

func TestPolicy_Listen(t *testing.T) {
	t.Run("nil policy", func(t *testing.T) {
		var p *netpolicy.Policy
		ln, err := p.Listen("tcp", ":0")
		require.NoError(t, err)
		require.NoError(t, ln.Close())
	})

	t.Run("ipv6 localhost binds ::1", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		addrs, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip6", "localhost")
		if err != nil || len(addrs) == 0 {
			t.Skipf("localhost has no IPv6 address: %v", err)
		}
		ln, err := ipv6.Listen("tcp", "localhost:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, ln)()
		ap, err := netip.ParseAddrPort(ln.Addr().String())
		require.NoError(t, err)
		require.Equal(t, netip.IPv6Loopback(), ap.Addr())
	})

	t.Run("ipv4 localhost binds 127.0.0.1", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		ln, err := ipv4.Listen("tcp", "localhost:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, ln)()
		ap, err := netip.ParseAddrPort(ln.Addr().String())
		require.NoError(t, err)
		require.Equal(t, netip.MustParseAddr("127.0.0.1"), ap.Addr())
	})

	// A plain "tcp" wildcard listener is dual-stack; under a family it isn't.
	t.Run("ipv6 wildcard refuses IPv4 clients", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		ln, err := ipv6.Listen("tcp", ":0")
		require.NoError(t, err)
		defer th.CheckedClose(t, ln)()
		requireOnlyAccepts(t, ln, "::1", "127.0.0.1")
	})

	t.Run("ipv4 wildcard refuses IPv6 clients", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		ln, err := ipv4.Listen("tcp", ":0")
		require.NoError(t, err)
		defer th.CheckedClose(t, ln)()
		requireOnlyAccepts(t, ln, "127.0.0.1", "::1")
	})

	// The family's network decides every address as the net package does,
	// including what Go doesn't document: "" is the unspecified address, and
	// "[::]" under "tcp4" is 0.0.0.0.
	t.Run("addresses match net with the family's network", func(t *testing.T) {
		addresses := []string{
			"", ":0", "0.0.0.0:0", "[::]:0", "127.0.0.1:0", "[::1]:0",
			"[::ffff:127.0.0.1]:0", "localhost:0",
		}
		for _, tc := range []struct {
			p       *netpolicy.Policy
			network string
		}{{netpolicy.Unrestricted(), "tcp"}, {ipv4, "tcp4"}, {ipv6, "tcp6"}} {
			for _, address := range addresses {
				t.Run(tc.network+"/"+address, func(t *testing.T) {
					ln, err := tc.p.Listen("tcp", address)
					got := listenResult(t, ln, err)
					ln, err = net.Listen(tc.network, address)
					require.Equal(t, listenResult(t, ln, err), got)
				})
			}
		}
	})

	t.Run("excluded family", func(t *testing.T) {
		ln, err := ipv6.Listen("tcp", "127.0.0.1:0")
		require.EqualError(t, err, "listen tcp6: address 127.0.0.1: no suitable address found")
		require.Nil(t, ln)
		ln, err = ipv6.Listen("tcp", "[::ffff:127.0.0.1]:0")
		require.EqualError(t, err, "listen tcp6: address ::ffff:127.0.0.1: no suitable address found")
		require.Nil(t, ln)
		ln, err = ipv4.Listen("tcp", "[::1]:0")
		require.EqualError(t, err, "listen tcp4: address ::1: no suitable address found")
		require.Nil(t, ln)

		ln, err = ipv4.Listen("tcp6", "localhost:0")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		var opErr *net.OpError
		require.ErrorAs(t, err, &opErr)
		require.EqualError(t, err, `listen tcp6: IP family not allowed: network "tcp6" under ip-family ipv4`)
		require.Nil(t, ln)
	})

	t.Run("unknown network", func(t *testing.T) {
		ln, err := ipv6.Listen("TCP", ":0")
		require.EqualError(t, err, "listen TCP: unknown network TCP")
		require.Nil(t, ln)
		ln, err = net.Listen("TCP", ":0")
		require.EqualError(t, err, "listen TCP: unknown network TCP", "the net package's error changed")
		require.Nil(t, ln)
	})

	t.Run("unix socket under ipv6", func(t *testing.T) {
		ln, err := ipv6.Listen("unix", filepath.Join(shortTempDir(t), "s"))
		require.NoError(t, err)
		require.NoError(t, ln.Close())
	})
}

// The Dialer and DialTLS tests need only the allowed family's loopback, so
// they also run on a single-family host. An excluded literal fails before a
// socket is opened.

func TestPolicy_Dialer(t *testing.T) {
	t.Run("dials only the allowed family", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			network  string
			allowed  string
			excluded []string
		}{
			{ipv6, "tcp6", "::1", []string{"127.0.0.1", "::ffff:127.0.0.1"}},
			{ipv4, "tcp4", "127.0.0.1", []string{"::1"}},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.allowed)
				ln := listenAll(t)
				defer th.CheckedClose(t, ln)()
				p := port(t, ln)
				d := tc.p.Dialer(nil)

				// An empty host is the local system, over the allowed family.
				for _, host := range []string{"", tc.allowed} {
					c, err := d.Dial("tcp", net.JoinHostPort(host, p))
					require.NoError(t, err, host)
					requireRemoteHost(t, c, tc.allowed)
				}

				for _, host := range tc.excluded {
					c, err := d.Dial("tcp", net.JoinHostPort(host, p))
					require.EqualError(t, err, "dial "+tc.network+": address "+host+": no suitable address found")
					require.Nil(t, c)
				}
			})
		}
	})

	// Plain "tcp" or "udp" with a LocalAddr of "::" would get a dual-stack
	// IPv6 socket, which can reach IPv4; the rewritten network gets an
	// IPv6-only one.
	t.Run("LocalAddr of ::", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		ln := listenAll(t)
		defer th.CheckedClose(t, ln)()
		p := port(t, ln)

		for _, tc := range []struct {
			network string
			laddr   net.Addr
		}{
			{"tcp", &net.TCPAddr{IP: net.IPv6unspecified}},
			{"udp", &net.UDPAddr{IP: net.IPv6unspecified}},
		} {
			t.Run(tc.network, func(t *testing.T) {
				d := ipv6.Dialer(&net.Dialer{LocalAddr: tc.laddr})
				for _, host := range []string{"127.0.0.1", "::ffff:127.0.0.1"} {
					c, err := d.Dial(tc.network, net.JoinHostPort(host, p))
					require.EqualError(t, err, "dial "+tc.network+"6: address "+host+": no suitable address found")
					require.Nil(t, c)
				}
				c, err := d.Dial(tc.network, net.JoinHostPort("::1", p))
				require.NoError(t, err)
				requireRemoteHost(t, c, "::1")
			})
		}
	})

	// Whichever address Go tries first, only the allowed family connects.
	t.Run("host name", func(t *testing.T) {
		for _, tc := range []struct {
			p       *netpolicy.Policy
			allowed string
		}{
			{ipv6, "::1"},
			{ipv4, "127.0.0.1"},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.allowed)
				addrs, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip", "localhost")
				require.NoError(t, err)
				if len(addrs) < 2 {
					t.Skipf("localhost doesn't resolve to both families: %v", addrs)
				}

				ln := listenAll(t)
				defer th.CheckedClose(t, ln)()
				c, err := tc.p.Dialer(nil).Dial("tcp", net.JoinHostPort("localhost", port(t, ln)))
				require.NoError(t, err)
				requireRemoteHost(t, c, tc.allowed)
			})
		}
	})

	t.Run("UDP deny", func(t *testing.T) {
		d := deny.Dialer(nil)
		c, err := d.Dial("udp", "127.0.0.1:9")
		require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
		require.EqualError(t, err, `dial udp: UDP is refused: udp-policy is deny: network "udp"`)
		require.Nil(t, c)
		tlsConn, err := d.DialTLS("udp", "127.0.0.1:9", &tls.Config{})
		require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
		require.Nil(t, tlsConn)

		ln := listenAll(t)
		defer th.CheckedClose(t, ln)()
		c, err = d.Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("unknown network", func(t *testing.T) {
		c, err := ipv6.Dialer(nil).Dial("TCP", "localhost:9")
		require.EqualError(t, err, "dial TCP: unknown network TCP")
		require.Nil(t, c)
		c, err = net.Dial("TCP", "localhost:9")
		require.EqualError(t, err, "dial TCP: unknown network TCP", "the net package's error changed")
		require.Nil(t, c)
	})

	t.Run("unix socket under ipv6 and deny", func(t *testing.T) {
		path := filepath.Join(shortTempDir(t), "s")
		ln, err := net.Listen("unix", path)
		require.NoError(t, err)
		defer th.CheckedClose(t, ln)()

		p := netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny})
		c, err := p.Dialer(nil).Dial("unix", path)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("honors the context", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		d := ipv6.Dialer(nil)
		c, err := d.DialContext(ctx, "tcp", "[::1]:9")
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, c)
		c, err = d.DialTLSContext(ctx, "tcp", "[::1]:9", &tls.Config{})
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, c)
	})

	// The base Control sees each socket, with the socket's network.
	t.Run("uses base settings", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			network  string
			allowed  string
			excluded string // empty if p excludes nothing
		}{
			{netpolicy.Unrestricted(), "tcp4", "127.0.0.1", ""},
			{netpolicy.Unrestricted(), "tcp6", "::1", ""},
			{ipv4, "tcp4", "127.0.0.1", "::1"},
			{ipv6, "tcp6", "::1", "127.0.0.1"},
		} {
			t.Run(tc.p.IPFamily().String()+"/"+tc.network, func(t *testing.T) {
				skipWithoutLoopback(t, tc.allowed)
				errBase := errors.New("base control ran")
				var got []string
				base := &net.Dialer{Control: func(network, address string, _ syscall.RawConn) error {
					got = append(got, network+" "+address)
					return errBase
				}}
				d := tc.p.Dialer(base)
				base.Control = nil // d has its own copy

				address := net.JoinHostPort(tc.allowed, "9")
				c, err := d.Dial("tcp", address)
				require.ErrorIs(t, err, errBase)
				require.Nil(t, c)
				tlsConn, err := d.DialTLS("tcp", address, &tls.Config{})
				require.ErrorIs(t, err, errBase)
				require.Nil(t, tlsConn)
				c, err = d.DialTLSContext(context.Background(), "tcp", address, &tls.Config{})
				require.ErrorIs(t, err, errBase)
				require.Nil(t, c)
				want := tc.network + " " + address
				require.Equal(t, []string{want, want, want}, got)
				require.Nil(t, base.ControlContext, "base must not be changed")

				if tc.excluded == "" {
					return
				}
				// An address of the excluded family never reaches it.
				c, err = d.Dial("tcp", net.JoinHostPort(tc.excluded, "9"))
				require.EqualError(t, err, "dial "+tc.network+": address "+tc.excluded+": no suitable address found")
				require.Nil(t, c)
				require.Len(t, got, 3)
			})
		}
	})
}

func TestPolicy_DialTLS(t *testing.T) {
	p, config := tlsServer(t)

	t.Run("dials only the allowed family", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			network  string
			allowed  string
			excluded string
		}{
			{ipv6, "tcp6", "::1", "127.0.0.1"},
			{ipv4, "tcp4", "127.0.0.1", "::1"},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.allowed)
				d := tc.p.Dialer(nil)
				tlsConn, err := d.DialTLS("tcp", net.JoinHostPort(tc.allowed, p), config)
				require.NoError(t, err)
				require.True(t, tlsConn.ConnectionState().HandshakeComplete)
				requireRemoteHost(t, tlsConn, tc.allowed)

				c, err := d.DialTLSContext(context.Background(), "tcp", net.JoinHostPort(tc.allowed, p), config)
				require.NoError(t, err)
				tlsConn, ok := c.(*tls.Conn)
				require.True(t, ok, "%T isn't a *tls.Conn", c)
				require.True(t, tlsConn.ConnectionState().HandshakeComplete)
				requireRemoteHost(t, c, tc.allowed)

				c, err = d.DialTLSContext(context.Background(), "tcp", net.JoinHostPort(tc.excluded, p), config)
				require.EqualError(t, err, "dial "+tc.network+": address "+tc.excluded+": no suitable address found")
				require.Nil(t, c)
			})
		}
	})

	t.Run("LocalAddr of ::", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		d := ipv6.Dialer(&net.Dialer{LocalAddr: &net.TCPAddr{IP: net.IPv6unspecified}})
		c, err := d.DialTLS("tcp", net.JoinHostPort("127.0.0.1", p), config)
		require.EqualError(t, err, "dial tcp6: address 127.0.0.1: no suitable address found")
		require.Nil(t, c)
		c, err = d.DialTLS("tcp", net.JoinHostPort("::1", p), config)
		require.NoError(t, err)
		requireRemoteHost(t, c, "::1")
	})

	// As with tls.Dialer, a config without a ServerName verifies the host in
	// the address, so a wrong ServerName shows verification is on.
	t.Run("verifies the server name", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		wrong := config.Clone()
		wrong.ServerName = "wrong.example"
		c, err := ipv6.Dialer(nil).DialTLS("tcp", net.JoinHostPort("::1", p), wrong)
		var hostErr x509.HostnameError
		require.ErrorAs(t, err, &hostErr)
		require.Nil(t, c)
	})

	t.Run("refused network", func(t *testing.T) {
		const want = `dial tcp6: IP family not allowed: network "tcp6" under ip-family ipv4`
		d := ipv4.Dialer(nil)
		tlsConn, err := d.DialTLS("tcp6", net.JoinHostPort("::1", p), config)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, want)
		require.Nil(t, tlsConn)
		c, err := d.DialTLSContext(context.Background(), "tcp6", net.JoinHostPort("::1", p), config)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, want)
		require.Nil(t, c)
	})

	t.Run("nil policy", func(t *testing.T) {
		var np *netpolicy.Policy
		for _, host := range []string{"127.0.0.1", "::1"} {
			t.Run(host, func(t *testing.T) {
				skipWithoutLoopback(t, host)
				c, err := np.Dialer(nil).DialTLS("tcp", net.JoinHostPort(host, p), config)
				require.NoError(t, err)
				requireRemoteHost(t, c, host)
			})
		}
	})
}

// Every dial method gives the result net or tls gives with the policy's
// network, including the error on a host without the family.
func TestPolicy_DialsMatchNet(t *testing.T) {
	ctx := context.Background()
	p, config := tlsServer(t)
	for _, tc := range []struct {
		p       *netpolicy.Policy
		network string
	}{{netpolicy.Unrestricted(), "tcp"}, {ipv4, "tcp4"}, {ipv6, "tcp6"}} {
		for _, address := range []string{
			":" + p, "127.0.0.1:" + p, "[::1]:" + p, "[::ffff:127.0.0.1]:" + p,
			"0.0.0.0:" + p, "[::]:" + p, "localhost:" + p, "missing-port",
		} {
			t.Run(tc.network+"/"+strings.TrimSuffix(address, p), func(t *testing.T) {
				d := tc.p.Dialer(nil)

				c, err := d.Dial("tcp", address)
				got := dialResult(t, c, err)
				c, err = net.Dial(tc.network, address)
				require.Equal(t, dialResult(t, c, err), got)

				c, err = d.DialContext(ctx, "tcp", address)
				got = dialResult(t, c, err)
				c, err = new(net.Dialer).DialContext(ctx, tc.network, address)
				require.Equal(t, dialResult(t, c, err), got)

				tlsConn, err := d.DialTLS("tcp", address, config)
				got = dialResult(t, tlsConn, err)
				tlsConn, err = tls.Dial(tc.network, address, config)
				require.Equal(t, dialResult(t, tlsConn, err), got)

				c, err = d.DialTLSContext(ctx, "tcp", address, config)
				got = dialResult(t, c, err)
				c, err = (&tls.Dialer{Config: config}).DialContext(ctx, tc.network, address)
				require.Equal(t, dialResult(t, c, err), got)
			})
		}
	}
}

func TestPolicy_UDP(t *testing.T) {
	t.Run("wildcard allowed under both families", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			loopback string
			is4      bool
		}{{ipv4, "127.0.0.1", true}, {ipv6, "::1", false}} {
			for _, address := range []string{":0", ""} {
				t.Run(tc.p.IPFamily().String()+"/"+address, func(t *testing.T) {
					skipWithoutLoopback(t, tc.loopback)
					laddr, err := tc.p.ResolveUDPAddr("udp", address)
					require.NoError(t, err)
					c, err := tc.p.ListenUDP("udp", laddr)
					require.NoError(t, err)
					defer th.CheckedClose(t, c)()
					got := c.LocalAddr().(*net.UDPAddr).AddrPort().Addr()
					require.Equal(t, tc.is4, got.Is4(), "unexpected IP family")
				})
			}
		}
	})

	// As with Listen, the net package decides addresses, including Go's
	// workarounds: "[::]" under "udp4" is 0.0.0.0, and 0.0.0.0 under "udp6"
	// is "::".
	t.Run("addresses match net with the family's network", func(t *testing.T) {
		for _, tc := range []struct {
			p       *netpolicy.Policy
			network string
		}{{netpolicy.Unrestricted(), "udp"}, {ipv4, "udp4"}, {ipv6, "udp6"}} {
			t.Run(tc.network, func(t *testing.T) {
				for _, address := range []string{"", ":0", "0.0.0.0:0", "[::]:0", "127.0.0.1:0", "[::1]:0"} {
					got, gotErr := tc.p.ResolveUDPAddr("udp", address)
					want, wantErr := net.ResolveUDPAddr(tc.network, address)
					require.Equal(t, want, got, address)
					require.Equal(t, wantErr, gotErr, address)
				}
				for _, ip := range []net.IP{nil, net.IPv4zero, net.IPv6zero} {
					c, err := tc.p.ListenUDP("udp", &net.UDPAddr{IP: ip})
					got := udpLocalHost(t, c, err)
					c, err = net.ListenUDP(tc.network, &net.UDPAddr{IP: ip})
					require.Equal(t, udpLocalHost(t, c, err), got, ip)
				}
				loopbacks := []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
				for _, rip := range loopbacks {
					raddr := &net.UDPAddr{IP: rip, Port: 9}
					for _, lip := range append(loopbacks, nil) {
						c, err := tc.p.DialUDP("udp", &net.UDPAddr{IP: lip}, raddr)
						got := udpLocalHost(t, c, err)
						c, err = net.DialUDP(tc.network, &net.UDPAddr{IP: lip}, raddr)
						require.Equal(t, udpLocalHost(t, c, err), got, "%s -> %s", lip, rip)
					}
				}
			})
		}
	})

	t.Run("excluded family", func(t *testing.T) {
		v6 := &net.UDPAddr{IP: net.IPv6loopback, Port: 9}

		a, err := ipv6.ResolveUDPAddr("udp", "127.0.0.1:9")
		require.EqualError(t, err, "address 127.0.0.1: no suitable address found")
		require.Nil(t, a)
		a, err = ipv4.ResolveUDPAddr("udp", "[::1]:9")
		require.EqualError(t, err, "address ::1: no suitable address found")
		require.Nil(t, a)

		// A host that forbids IPv4 sockets gives a different error, so the
		// expected one comes from net.
		c, err := ipv4.ListenUDP("udp", v6)
		require.Nil(t, c)
		c, wantErr := net.ListenUDP("udp4", v6)
		require.Nil(t, c)
		require.Equal(t, wantErr, err)
		c, err = ipv4.DialUDP("udp", nil, v6)
		require.Nil(t, c)
		c, wantErr = net.DialUDP("udp4", nil, v6)
		require.Nil(t, c)
		require.Equal(t, wantErr, err)

		c, err = ipv4.ListenUDP("udp6", nil)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, `listen udp6: IP family not allowed: network "udp6" under ip-family ipv4`)
		require.Nil(t, c)
		c, err = ipv4.ListenUDP("udp6", &net.UDPAddr{IP: net.IPv6loopback})
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, `listen udp6 [::1]:0: IP family not allowed: network "udp6" under ip-family ipv4`)
		require.Nil(t, c)
		c, err = ipv4.DialUDP("udp6", nil, v6)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, `dial udp6 [::1]:9: IP family not allowed: network "udp6" under ip-family ipv4`)
		require.Nil(t, c)
	})

	// A refused network gets an OpError with the same addresses as net's.
	t.Run("refusal errors match net", func(t *testing.T) {
		laddr := &net.UDPAddr{IP: net.IPv6loopback}
		raddr := &net.UDPAddr{IP: net.IPv6loopback, Port: 9}
		for _, a := range []*net.UDPAddr{nil, laddr} {
			c, gotErr := ipv4.ListenUDP("TCP", a)
			require.Nil(t, c)
			c, wantErr := net.ListenUDP("TCP", a)
			require.Nil(t, c)
			require.Equal(t, wantErr, gotErr, a)
		}
		for _, addrs := range [][2]*net.UDPAddr{{nil, nil}, {nil, raddr}, {laddr, raddr}} {
			c, gotErr := ipv4.DialUDP("TCP", addrs[0], addrs[1])
			require.Nil(t, c)
			c, wantErr := net.DialUDP("TCP", addrs[0], addrs[1])
			require.Nil(t, c)
			require.Equal(t, wantErr, gotErr, addrs)
		}
	})

	// Go sets IPV6_V6ONLY on every "udp6" socket, so the kernel refuses IPv4.
	t.Run("IPv6 socket refuses IPv4", func(t *testing.T) {
		if runtime.GOOS != "linux" {
			t.Skip("checks Linux's errors")
		}
		skipWithoutLoopback(t, "::1")
		v4 := &net.UDPAddr{IP: net.ParseIP("127.0.0.1")}
		v4Dest := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9}

		c, err := ipv6.ListenUDP("udp", v4)
		require.ErrorIs(t, err, syscall.EINVAL)
		require.Nil(t, c)
		c, err = ipv6.DialUDP("udp", nil, v4Dest)
		require.ErrorIs(t, err, syscall.ENETUNREACH)
		require.Nil(t, c)
		c, err = ipv6.DialUDP("udp", v4, &net.UDPAddr{IP: net.IPv6loopback, Port: 9})
		require.ErrorIs(t, err, syscall.EINVAL)
		require.Nil(t, c)
	})

	t.Run("dial allowed family", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		srv, err := ipv6.ListenUDP("udp", &net.UDPAddr{IP: net.IPv6loopback})
		require.NoError(t, err)
		defer th.CheckedClose(t, srv)()
		c, err := ipv6.DialUDP("udp", nil, srv.LocalAddr().(*net.UDPAddr))
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("deny", func(t *testing.T) {
		for _, p := range []*netpolicy.Policy{deny, netpolicy.New(netpolicy.Options{UDP: netpolicy.UDPPolicy(7)})} {
			t.Run(p.UDP().String(), func(t *testing.T) {
				a, err := p.ResolveUDPAddr("udp", "127.0.0.1:9")
				require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
				require.Nil(t, a)

				c, err := p.ListenUDP("udp", nil)
				require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
				require.EqualError(t, err, `listen udp: UDP is refused: udp-policy is deny: network "udp"`)
				require.Nil(t, c)

				c, err = p.DialUDP("udp", nil, &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9})
				require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
				require.Nil(t, c)
			})
		}
	})

	// net.ResolveUDPAddr takes "" to mean "udp".
	t.Run("empty network", func(t *testing.T) {
		for _, p := range []*netpolicy.Policy{deny, netpolicy.New(netpolicy.Options{UDP: netpolicy.UDPPolicy(7)})} {
			a, err := p.ResolveUDPAddr("", "127.0.0.1:9")
			require.ErrorIs(t, err, netpolicy.ErrUDPDenied, p.UDP())
			require.Nil(t, a)
		}

		a, err := ipv6.ResolveUDPAddr("", "[::1]:9")
		require.NoError(t, err)
		require.Equal(t, "[::1]:9", a.String())
		a, err = ipv4.ResolveUDPAddr("", "127.0.0.1:9")
		require.NoError(t, err)
		require.Equal(t, "127.0.0.1:9", a.String())
		a, err = ipv4.ResolveUDPAddr("", "[::1]:9")
		require.EqualError(t, err, "address ::1: no suitable address found")
		require.Nil(t, a)
	})

	t.Run("nil policy allows UDP", func(t *testing.T) {
		var p *netpolicy.Policy
		laddr, err := p.ResolveUDPAddr("udp", ":0")
		require.NoError(t, err)
		c, err := p.ListenUDP("udp", laddr)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})
}
