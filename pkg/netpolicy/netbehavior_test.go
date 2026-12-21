package netpolicy_test

import (
	"net"
	"net/netip"
	"testing"

	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/stretchr/testify/require"
)

// These tests call the net package directly. They pin behavior Go doesn't
// document but netpolicy matches, so a Go release that changes it is caught.

const emptyAddressChanged = "Go changed the net package's undocumented handling of an empty address (\"\"); " +
	"update netpolicy's empty address handling to match (see TestNetEmptyAddress)"

const emptyNetworkChanged = "Go changed the net package's undocumented handling of an empty UDP network (\"\"); " +
	"update netpolicy.ResolveUDPAddr to match (see TestNetResolveUDPAddrEmptyNetwork)"

// TestNetEmptyAddress pins what the net package does with a completely empty
// TCP or UDP address (""). Go doesn't document it; netpolicy matches it.
//
// A failure means a Go release changed it. Change how netpolicy handles an
// empty address (CheckAddress, Listen, ResolveUDPAddr) to match Go, then
// update this test.
func TestNetEmptyAddress(t *testing.T) {
	t.Run("Listen binds the unspecified address", func(t *testing.T) {
		for _, tc := range []struct {
			network  string
			loopback string
			want     netip.Addr
		}{
			{"tcp4", "127.0.0.1", netip.IPv4Unspecified()},
			{"tcp6", "::1", netip.IPv6Unspecified()},
		} {
			t.Run(tc.network, func(t *testing.T) {
				skipWithoutLoopback(t, tc.loopback)
				ln, err := net.Listen(tc.network, "")
				require.NoError(t, err, emptyAddressChanged)
				defer th.CheckedClose(t, ln)()
				ap, err := netip.ParseAddrPort(ln.Addr().String())
				require.NoError(t, err)
				require.Equal(t, tc.want, ap.Addr(), emptyAddressChanged)
				require.NotZero(t, ap.Port(), emptyAddressChanged)
			})
		}
	})

	t.Run("ResolveUDPAddr has no IP and port 0", func(t *testing.T) {
		for _, network := range []string{"udp", "udp4", "udp6"} {
			a, err := net.ResolveUDPAddr(network, "")
			require.NoError(t, err, emptyAddressChanged)
			require.Equal(t, &net.UDPAddr{}, a, emptyAddressChanged)
		}
	})

	t.Run("Dial refuses it", func(t *testing.T) {
		for _, network := range []string{"tcp", "udp"} {
			c, err := net.Dial(network, "")
			require.EqualError(t, err, "dial "+network+": missing address", emptyAddressChanged)
			require.Nil(t, c, emptyAddressChanged)
		}
	})
}

// TestNetResolveUDPAddrEmptyNetwork pins that net.ResolveUDPAddr takes an empty
// network to mean "udp", and that ListenUDP and DialUDP refuse it. Go doesn't
// document either; netpolicy.ResolveUDPAddr matches them.
//
// A failure means a Go release changed it. Change how netpolicy handles an
// empty network to match Go, then update this test.
func TestNetResolveUDPAddrEmptyNetwork(t *testing.T) {
	t.Run("ResolveUDPAddr treats it as udp", func(t *testing.T) {
		// Both families resolve, as with "udp".
		for _, address := range []string{"127.0.0.1:9", "[::1]:9"} {
			a, err := net.ResolveUDPAddr("", address)
			require.NoError(t, err, emptyNetworkChanged)
			require.Equal(t, address, a.String(), emptyNetworkChanged)
		}
	})

	t.Run("ListenUDP and DialUDP refuse it", func(t *testing.T) {
		raddr := &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 9}
		c, err := net.ListenUDP("", nil)
		requireUnknownNetwork(t, c, err)
		c, err = net.DialUDP("", nil, raddr)
		requireUnknownNetwork(t, c, err)
	})
}

// requireUnknownNetwork requires that err is net.UnknownNetworkError("") and
// c is nil.
func requireUnknownNetwork(t *testing.T, c *net.UDPConn, err error) {
	t.Helper()
	var une net.UnknownNetworkError
	require.ErrorAs(t, err, &une, emptyNetworkChanged)
	require.Equal(t, net.UnknownNetworkError(""), une, emptyNetworkChanged)
	require.Nil(t, c, emptyNetworkChanged)
}
