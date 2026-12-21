package netpolicy_test

import (
	"context"
	"errors"
	"net"
	"net/netip"
	"os"
	"path/filepath"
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

// port returns ln's port as a string.
func port(t *testing.T, ln net.Listener) string {
	t.Helper()
	ap, err := netip.ParseAddrPort(ln.Addr().String())
	require.NoError(t, err)
	return strconv.Itoa(int(ap.Port()))
}

// requireDial requires that a plain dial to host:port succeeds.
func requireDial(t *testing.T, host, port string) {
	t.Helper()
	c, err := net.Dial("tcp", net.JoinHostPort(host, port))
	require.NoError(t, err)
	require.NoError(t, c.Close())
}

// requireConnRefused requires that a plain dial to host:port is refused.
func requireConnRefused(t *testing.T, host, port string) {
	t.Helper()
	c, err := net.Dial("tcp", net.JoinHostPort(host, port))
	if err == nil {
		require.NoError(t, c.Close())
	}
	require.ErrorIs(t, err, syscall.ECONNREFUSED)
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

	p = netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny})
	require.Equal(t, netpolicy.IPv6Only, p.IPFamily())
	require.Equal(t, netpolicy.UDPDeny, p.UDP())
}

func TestPolicy_Network(t *testing.T) {
	networks := []string{"tcp", "tcp4", "tcp6", "udp", "udp4", "udp6", "unix", "unixgram", "unixpacket", "bogus"}

	// want maps each network to its result; a missing network is refused.
	for _, tc := range []struct {
		family netpolicy.IPFamily
		want   map[string]string
	}{
		{netpolicy.IPAny, map[string]string{
			"tcp": "tcp", "tcp4": "tcp4", "tcp6": "tcp6",
			"udp": "udp", "udp4": "udp4", "udp6": "udp6",
			"unix": "unix", "unixgram": "unixgram", "unixpacket": "unixpacket",
			"bogus": "bogus",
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

func TestPolicy_CheckAddress(t *testing.T) {
	for _, tc := range []struct {
		address string
		v4, v6  bool // allowed under ipv4, ipv6
	}{
		{"127.0.0.1:8086", true, false},
		{"[::ffff:127.0.0.1]:8086", true, false},
		{"[::1]:8086", false, true},
		{"[fe80::1%lo]:8086", false, true},
		{"0.0.0.0:8086", true, false},
		{"[::]:8086", false, true},
		{"localhost:8086", true, true},
		{"influxdb.example.com:8086", true, true},
		{":8086", true, true},
		{"", true, true},
	} {
		t.Run(tc.address, func(t *testing.T) {
			var p *netpolicy.Policy
			require.NoError(t, p.CheckAddress(tc.address))
			require.NoError(t, netpolicy.New(netpolicy.Options{}).CheckAddress(tc.address))

			for _, c := range []struct {
				p       *netpolicy.Policy
				allowed bool
			}{{ipv4, tc.v4}, {ipv6, tc.v6}} {
				err := c.p.CheckAddress(tc.address)
				if c.allowed {
					require.NoError(t, err, c.p.IPFamily())
				} else {
					require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed, c.p.IPFamily())
				}
			}
		})
	}

	require.EqualError(t, ipv6.CheckAddress("127.0.0.1:8086"),
		`IP family not allowed: address 127.0.0.1 under ip-family ipv6`)
	require.EqualError(t, ipv4.CheckAddress("localhost"), "address localhost: missing port in address")

	// Under "any" the address isn't parsed at all.
	require.NoError(t, netpolicy.New(netpolicy.Options{}).CheckAddress("localhost"))
}

func TestPolicy_Listen(t *testing.T) {
	t.Run("nil policy", func(t *testing.T) {
		var p *netpolicy.Policy
		ln, err := p.Listen("tcp", "localhost:0")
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
		defer func() { require.NoError(t, ln.Close()) }()
		ap, err := netip.ParseAddrPort(ln.Addr().String())
		require.NoError(t, err)
		require.Equal(t, netip.IPv6Loopback(), ap.Addr())
	})

	t.Run("ipv4 localhost binds 127.0.0.1", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		ln, err := ipv4.Listen("tcp", "localhost:0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()
		ap, err := netip.ParseAddrPort(ln.Addr().String())
		require.NoError(t, err)
		require.Equal(t, netip.MustParseAddr("127.0.0.1"), ap.Addr())
	})

	// A plain "tcp" wildcard listener is dual-stack; under a family it isn't.
	t.Run("ipv6 wildcard refuses IPv4 clients", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		ln, err := ipv6.Listen("tcp", ":0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()
		p := port(t, ln)
		requireDial(t, "::1", p)
		skipWithoutLoopback(t, "127.0.0.1")
		requireConnRefused(t, "127.0.0.1", p)
	})

	t.Run("ipv4 wildcard refuses IPv6 clients", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		ln, err := ipv4.Listen("tcp", ":0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()
		p := port(t, ln)
		requireDial(t, "127.0.0.1", p)
		skipWithoutLoopback(t, "::1")
		requireConnRefused(t, "::1", p)
	})

	// An empty address listens on the family's unspecified address.
	t.Run("empty address", func(t *testing.T) {
		for _, tc := range []struct {
			p        *netpolicy.Policy
			loopback string
			want     netip.Addr
		}{
			{ipv4, "127.0.0.1", netip.IPv4Unspecified()},
			{ipv6, "::1", netip.IPv6Unspecified()},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.loopback)
				ln, err := tc.p.Listen("tcp", "")
				require.NoError(t, err)
				defer th.CheckedClose(t, ln)()
				ap, err := netip.ParseAddrPort(ln.Addr().String())
				require.NoError(t, err)
				require.Equal(t, tc.want, ap.Addr())
				require.NotZero(t, ap.Port())
			})
		}
	})

	t.Run("refused before listening", func(t *testing.T) {
		ln, err := ipv6.Listen("tcp", "127.0.0.1:0")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, ln)
		ln, err = ipv4.Listen("tcp6", "localhost:0")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, ln)
	})

	t.Run("unix socket under ipv6", func(t *testing.T) {
		ln, err := ipv6.Listen("unix", filepath.Join(shortTempDir(t), "s"))
		require.NoError(t, err)
		require.NoError(t, ln.Close())
	})
}

func TestPolicy_Dialer(t *testing.T) {
	t.Run("refuses the excluded family", func(t *testing.T) {
		for _, tc := range []struct {
			p       *netpolicy.Policy
			host    string // the excluded family's loopback
			allowed string
		}{
			{ipv6, "127.0.0.1", "::1"},
			{ipv4, "::1", "127.0.0.1"},
		} {
			t.Run(tc.p.IPFamily().String(), func(t *testing.T) {
				skipWithoutLoopback(t, tc.host)
				skipWithoutLoopback(t, tc.allowed)
				ln, err := net.Listen("tcp", net.JoinHostPort(tc.host, "0"))
				require.NoError(t, err)
				defer func() { require.NoError(t, ln.Close()) }()

				c, err := tc.p.Dialer(nil).Dial("tcp", ln.Addr().String())
				require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
				require.Nil(t, c)

				ok, err := net.Listen("tcp", net.JoinHostPort(tc.allowed, "0"))
				require.NoError(t, err)
				defer func() { require.NoError(t, ok.Close()) }()
				c, err = tc.p.Dialer(nil).Dial("tcp", ok.Addr().String())
				require.NoError(t, err)
				require.NoError(t, c.Close())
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
				skipWithoutLoopback(t, "127.0.0.1")
				skipWithoutLoopback(t, "::1")
				addrs, err := net.DefaultResolver.LookupNetIP(context.Background(), "ip", "localhost")
				require.NoError(t, err)
				if len(addrs) < 2 {
					t.Skipf("localhost doesn't resolve to both families: %v", addrs)
				}

				ln, err := net.Listen("tcp", net.JoinHostPort(tc.allowed, "0"))
				require.NoError(t, err)
				defer func() { require.NoError(t, ln.Close()) }()
				c, err := tc.p.Dialer(nil).Dial("tcp", net.JoinHostPort("localhost", port(t, ln)))
				require.NoError(t, err)
				require.Equal(t, ln.Addr().String(), c.RemoteAddr().String())
				require.NoError(t, c.Close())
			})
		}
	})

	// Go dials an empty host as the local system and checks it with no IP.
	t.Run("empty host", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()
		addr := ":" + port(t, ln)

		for _, p := range []*netpolicy.Policy{deny, ipv4} {
			c, err := p.Dialer(nil).Dial("tcp", addr)
			require.NoError(t, err, p.IPFamily())
			require.NoError(t, c.Close())
		}

		// Plain "tcp" with an empty host opens an IPv4 socket.
		c, err := ipv6.Dialer(nil).Dial("tcp", addr)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)

		skipWithoutLoopback(t, "::1")
		ln6, err := net.Listen("tcp", "[::1]:0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln6.Close()) }()
		c, err = ipv6.Dialer(nil).Dial("tcp6", ":"+port(t, ln6))
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("UDP deny", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		c, err := deny.Dialer(nil).Dial("udp", "127.0.0.1:9")
		require.ErrorIs(t, err, netpolicy.ErrUDPDenied)
		require.Nil(t, c)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()
		c, err = deny.Dialer(nil).Dial("tcp", ln.Addr().String())
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("unix socket under ipv6 and deny", func(t *testing.T) {
		path := filepath.Join(shortTempDir(t), "s")
		ln, err := net.Listen("unix", path)
		require.NoError(t, err)
		defer func() { require.NoError(t, ln.Close()) }()

		p := netpolicy.New(netpolicy.Options{IPFamily: netpolicy.IPv6Only, UDP: netpolicy.UDPDeny})
		c, err := p.Dialer(nil).Dial("unix", path)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})

	t.Run("keeps base settings", func(t *testing.T) {
		base := &net.Dialer{Timeout: 7, KeepAlive: -1}
		d := ipv6.Dialer(base)
		require.NotSame(t, base, d)
		require.Equal(t, base.Timeout, d.Timeout)
		require.Equal(t, base.KeepAlive, d.KeepAlive)
		require.NotNil(t, d.ControlContext)
		require.Nil(t, base.ControlContext, "base must not be changed")

		// Nothing to check: no hook is added.
		d = netpolicy.New(netpolicy.Options{}).Dialer(base)
		require.NotSame(t, base, d)
		require.Nil(t, d.ControlContext)
		require.Nil(t, d.Control)
	})

	errBase := errors.New("base control ran")
	t.Run("runs base Control", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		var got []string
		base := &net.Dialer{Control: func(network, address string, _ syscall.RawConn) error {
			got = append(got, network)
			return errBase
		}}
		d := ipv6.Dialer(base)
		require.Nil(t, d.Control)

		c, err := d.Dial("tcp", "[::1]:9")
		require.ErrorIs(t, err, errBase)
		require.Nil(t, c)
		require.Equal(t, []string{"tcp6"}, got)

		// A refused address never reaches it.
		c, err = d.Dial("tcp", "127.0.0.1:9")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
		require.Equal(t, []string{"tcp6"}, got)
	})

	t.Run("runs base ControlContext", func(t *testing.T) {
		skipWithoutLoopback(t, "127.0.0.1")
		base := &net.Dialer{
			ControlContext: func(context.Context, string, string, syscall.RawConn) error { return errBase },
			Control: func(string, string, syscall.RawConn) error {
				return errors.New("unexpected call to base Control")
			},
		}
		c, err := ipv4.Dialer(base).Dial("tcp", "127.0.0.1:9")
		require.ErrorIs(t, err, errBase)
		require.Nil(t, c)
	})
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

	t.Run("excluded family", func(t *testing.T) {
		v4 := &net.UDPAddr{IP: net.ParseIP("127.0.0.1"), Port: 9}
		v6 := &net.UDPAddr{IP: net.IPv6loopback, Port: 9}

		a, err := ipv6.ResolveUDPAddr("udp", "127.0.0.1:9")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, a)
		a, err = ipv4.ResolveUDPAddr("udp", "[::1]:9")
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, a)

		c, err := ipv6.ListenUDP("udp", v4)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
		c, err = ipv4.ListenUDP("udp", v6)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
		c, err = ipv4.ListenUDP("udp6", nil)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)

		c, err = ipv6.DialUDP("udp", nil, v4)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
		c, err = ipv6.DialUDP("udp", v4, v6)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
		c, err = ipv4.DialUDP("udp", nil, v6)
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, c)
	})

	t.Run("dial allowed family", func(t *testing.T) {
		skipWithoutLoopback(t, "::1")
		srv, err := ipv6.ListenUDP("udp", &net.UDPAddr{IP: net.IPv6loopback})
		require.NoError(t, err)
		defer func() { require.NoError(t, srv.Close()) }()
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
		require.ErrorIs(t, err, netpolicy.ErrIPFamilyNotAllowed)
		require.Nil(t, a)
	})

	t.Run("nil policy allows UDP", func(t *testing.T) {
		var p *netpolicy.Policy
		laddr, err := p.ResolveUDPAddr("udp", "localhost:0")
		require.NoError(t, err)
		c, err := p.ListenUDP("udp", laddr)
		require.NoError(t, err)
		require.NoError(t, c.Close())
	})
}
