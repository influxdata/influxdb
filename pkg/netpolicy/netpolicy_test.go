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
	"os"
	"path/filepath"
	"runtime"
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

// tcpCases are the policies compared with net. Using p with network must give
// what net gives with netNetwork.
var tcpCases = []struct {
	name       string
	p          *netpolicy.Policy
	network    string
	netNetwork string
}{
	{"nil", nil, "tcp", "tcp"},
	{"unrestricted", netpolicy.Unrestricted(), "tcp", "tcp"},
	{"ipv4", ipv4, "tcp", "tcp4"},
	{"ipv6", ipv6, "tcp", "tcp6"},
	{"unknown network", ipv6, "TCP", "TCP"},
}

// skipWithoutLoopback skips the test if this machine doesn't have host,
// "127.0.0.1" or "::1", or doesn't support its IP family.
func skipWithoutLoopback(t *testing.T, host string) {
	t.Helper()
	ln, err := net.Listen("tcp", net.JoinHostPort(host, "0"))
	if errors.Is(err, syscall.EADDRNOTAVAIL) || errors.Is(err, syscall.EAFNOSUPPORT) {
		t.Skipf("can't bind %s: %v", host, err)
	}
	require.NoError(t, err)
	require.NoError(t, ln.Close())
}

// listenAll listens on every IP family the host has, so only the dialer picks
// one. Without 127.0.0.1, Go opens a "tcp" wildcard as an IPv4-only socket, so
// "tcp6" is used there.
func listenAll(t *testing.T) net.Listener {
	t.Helper()
	network := "tcp"
	if ln, err := net.Listen("tcp", "127.0.0.1:0"); err != nil {
		require.ErrorIs(t, err, syscall.EADDRNOTAVAIL, "not the error for a host without 127.0.0.1")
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
	_, p, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	return p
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

// listenResult returns ln's type and the host it listens on, or err's type and
// message when err isn't nil, and closes ln. It lets a Listen result be
// compared with net.Listen's.
func listenResult(t *testing.T, ln net.Listener, err error) string {
	t.Helper()
	if err != nil {
		require.Nil(t, ln)
		return fmt.Sprintf("%T %v", err, err)
	}
	defer th.CheckedClose(t, ln)()
	host, _, err := net.SplitHostPort(ln.Addr().String())
	require.NoError(t, err)
	return fmt.Sprintf("%T %s", ln, host)
}

// dialResult is listenResult for a dial. It includes c's type on an error too,
// so a typed nil shows up.
func dialResult(t *testing.T, c net.Conn, err error) string {
	t.Helper()
	if err != nil {
		return fmt.Sprintf("%T %T %v", c, err, err)
	}
	defer th.CheckedClose(t, c)()
	if tlsConn, ok := c.(*tls.Conn); ok {
		require.True(t, tlsConn.ConnectionState().HandshakeComplete)
	}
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

	err = (*netpolicy.IPFamily)(nil).UnmarshalText([]byte("ipv6"))
	require.ErrorIs(t, err, netpolicy.ErrUnmarshalNil)
	require.EqualError(t, err, "can't unmarshal into a nil pointer: *netpolicy.IPFamily")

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

	err = (*netpolicy.UDPPolicy)(nil).UnmarshalText([]byte("deny"))
	require.ErrorIs(t, err, netpolicy.ErrUnmarshalNil)
	require.EqualError(t, err, "can't unmarshal into a nil pointer: *netpolicy.UDPPolicy")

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
	// The family's network decides every address as the net package does,
	// including what Go doesn't document: "" is the unspecified address, and
	// "[::]" under "tcp4" is 0.0.0.0.
	t.Run("addresses match net", func(t *testing.T) {
		addresses := []string{
			"", ":0", "0.0.0.0:0", "[::]:0", "127.0.0.1:0", "[::1]:0",
			"[::ffff:127.0.0.1]:0", "localhost:0",
		}
		for _, tc := range tcpCases {
			for _, address := range addresses {
				t.Run(tc.name+"/"+address, func(t *testing.T) {
					ln, err := tc.p.Listen(tc.network, address)
					got := listenResult(t, ln, err)
					ln, err = net.Listen(tc.netNetwork, address)
					require.Equal(t, listenResult(t, ln, err), got)
				})
			}
		}
	})

	// A plain "tcp" wildcard listener is dual-stack; under a family it isn't.
	t.Run("wildcard refuses the other family", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			allowed  string
			excluded string
		}{
			{ipv6, "::1", "127.0.0.1"},
			{ipv4, "127.0.0.1", "::1"},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.allowed)
				ln, err := tc.p.Listen("tcp", ":0")
				require.NoError(t, err)
				defer th.CheckedClose(t, ln)()
				requireOnlyAccepts(t, ln, tc.allowed, tc.excluded)
			})
		}
	})

	t.Run("refused network", func(t *testing.T) {
		ln, err := ipv4.Listen("tcp6", "localhost:0")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, `listen tcp6: IP family not allowed: network "tcp6" under ip-family ipv4`)
		require.Nil(t, ln)
	})
}

func TestPolicy_UnixSocket(t *testing.T) {
	p := netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny})
	path := filepath.Join(shortTempDir(t), "s")
	ln, err := p.Listen("unix", path)
	require.NoError(t, err)
	defer th.CheckedClose(t, ln)()
	c, err := p.Dialer(nil).Dial("unix", path)
	require.NoError(t, err)
	require.NoError(t, c.Close())
}

func TestPolicy_Dialer(t *testing.T) {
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
			want    string // dialResult for ::1
		}{
			{"tcp", &net.TCPAddr{IP: net.IPv6unspecified}, "*net.TCPConn ::1"},
			{"udp", &net.UDPAddr{IP: net.IPv6unspecified}, "*net.UDPConn ::1"},
		} {
			t.Run(tc.network, func(t *testing.T) {
				d := ipv6.Dialer(&net.Dialer{LocalAddr: tc.laddr})
				for _, host := range []string{"127.0.0.1", "::ffff:127.0.0.1"} {
					c, err := d.Dial(tc.network, net.JoinHostPort(host, p))
					require.EqualError(t, err, "dial "+tc.network+"6: address "+host+": no suitable address found")
					require.Nil(t, c)
				}
				c, err := d.Dial(tc.network, net.JoinHostPort("::1", p))
				require.Equal(t, tc.want, dialResult(t, c, err))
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

	t.Run("refused network", func(t *testing.T) {
		const want = `dial tcp6: IP family not allowed: network "tcp6" under ip-family ipv4`
		d := ipv4.Dialer(nil)
		tlsConn, err := d.DialTLS("tcp6", "[::1]:9", &tls.Config{})
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, want)
		require.Nil(t, tlsConn)
		c, err := d.DialTLSContext(context.Background(), "tcp6", "[::1]:9", &tls.Config{})
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, want)
		require.Nil(t, c)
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
			p       *netpolicy.Policy
			network string
			allowed string
		}{
			{netpolicy.Unrestricted(), "tcp4", "127.0.0.1"},
			{netpolicy.Unrestricted(), "tcp6", "::1"},
			{ipv4, "tcp4", "127.0.0.1"},
			{ipv6, "tcp6", "::1"},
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
			})
		}
	})
}

// Every dial method gives the result net or tls gives with the policy's
// network, including the error on a host without the family. The server's
// certificate doesn't cover localhost, so those TLS dials show that the server
// is verified.
func TestPolicy_DialsMatchNet(t *testing.T) {
	ctx := context.Background()
	p, config := tlsServer(t)
	for _, tc := range tcpCases {
		for _, address := range []string{
			":" + p, "127.0.0.1:" + p, "[::1]:" + p, "[::ffff:127.0.0.1]:" + p,
			"0.0.0.0:" + p, "[::]:" + p, "localhost:" + p, "missing-port",
		} {
			t.Run(tc.name+"/"+strings.TrimSuffix(address, p), func(t *testing.T) {
				d := tc.p.Dialer(nil)

				c, err := d.Dial(tc.network, address)
				got := dialResult(t, c, err)
				c, err = net.Dial(tc.netNetwork, address)
				require.Equal(t, dialResult(t, c, err), got)

				c, err = d.DialContext(ctx, tc.network, address)
				got = dialResult(t, c, err)
				c, err = new(net.Dialer).DialContext(ctx, tc.netNetwork, address)
				require.Equal(t, dialResult(t, c, err), got)

				tlsConn, err := d.DialTLS(tc.network, address, config)
				got = dialResult(t, tlsConn, err)
				tlsConn, err = tls.Dial(tc.netNetwork, address, config)
				require.Equal(t, dialResult(t, tlsConn, err), got)

				c, err = d.DialTLSContext(ctx, tc.network, address, config)
				got = dialResult(t, c, err)
				c, err = (&tls.Dialer{Config: config}).DialContext(ctx, tc.netNetwork, address)
				require.Equal(t, dialResult(t, c, err), got)
			})
		}
	}
}

func TestPolicy_UDP(t *testing.T) {
	// As with Listen, the net package decides addresses, including Go's
	// workarounds: "[::]" under "udp4" is 0.0.0.0, and 0.0.0.0 under "udp6"
	// is "::".
	t.Run("addresses match net", func(t *testing.T) {
		for _, tc := range []struct {
			name       string
			p          *netpolicy.Policy
			netNetwork string // what "udp" becomes
		}{
			{"nil", nil, "udp"},
			{"unrestricted", netpolicy.Unrestricted(), "udp"},
			{"ipv4", ipv4, "udp4"},
			{"ipv6", ipv6, "udp6"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				for _, address := range []string{"", ":0", "0.0.0.0:0", "[::]:0", "127.0.0.1:0", "[::1]:0"} {
					want, wantErr := net.ResolveUDPAddr(tc.netNetwork, address)
					// net.ResolveUDPAddr takes "" to mean "udp".
					for _, network := range []string{"udp", ""} {
						got, gotErr := tc.p.ResolveUDPAddr(network, address)
						require.Equal(t, want, got, "%q %s", network, address)
						require.Equal(t, wantErr, gotErr, "%q %s", network, address)
					}
				}
				loopbacks := []net.IP{net.IPv4(127, 0, 0, 1), net.IPv6loopback}
				for _, ip := range append(loopbacks, nil, net.IPv4zero, net.IPv6zero) {
					c, err := tc.p.ListenUDP("udp", &net.UDPAddr{IP: ip})
					got := udpLocalHost(t, c, err)
					c, err = net.ListenUDP(tc.netNetwork, &net.UDPAddr{IP: ip})
					require.Equal(t, udpLocalHost(t, c, err), got, ip)
				}
				for _, rip := range loopbacks {
					raddr := &net.UDPAddr{IP: rip, Port: 9}
					for _, lip := range append(loopbacks, nil) {
						c, err := tc.p.DialUDP("udp", &net.UDPAddr{IP: lip}, raddr)
						got := udpLocalHost(t, c, err)
						c, err = net.DialUDP(tc.netNetwork, &net.UDPAddr{IP: lip}, raddr)
						require.Equal(t, udpLocalHost(t, c, err), got, "%s -> %s", lip, rip)
					}
				}
			})
		}
	})

	t.Run("refused network", func(t *testing.T) {
		c, err := ipv4.ListenUDP("udp6", nil)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.EqualError(t, err, `listen udp6: IP family not allowed: network "udp6" under ip-family ipv4`)
		require.Nil(t, c)
		c, err = ipv4.DialUDP("udp6", nil, &net.UDPAddr{IP: net.IPv6loopback, Port: 9})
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

	t.Run("deny", func(t *testing.T) {
		for _, p := range []*netpolicy.Policy{deny, netpolicy.New(netpolicy.Options{UDP: netpolicy.UDPPolicy(7)})} {
			t.Run(p.UDP().String(), func(t *testing.T) {
				for _, network := range []string{"udp", ""} {
					a, err := p.ResolveUDPAddr(network, "127.0.0.1:9")
					require.ErrorIs(t, err, netpolicy.ErrUDPDenied, "%q", network)
					require.Nil(t, a)
				}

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
}
