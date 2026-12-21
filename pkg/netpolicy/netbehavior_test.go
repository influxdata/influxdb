package netpolicy_test

import (
	"net"
	"testing"

	"github.com/stretchr/testify/require"
)

// These tests call the net package directly. They pin behavior Go doesn't
// document but netpolicy matches, so a Go release that changes it is caught.

const emptyNetworkChanged = "Go changed the net package's undocumented handling of an empty UDP network (\"\"); " +
	"update netpolicy.ResolveUDPAddr to match (see TestNetResolveUDPAddrEmptyNetwork)"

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
