package tlsconfig

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestDefaultMinVersion fails if crypto/tls changes the oldest version it
// accepts when MinVersion is zero, which Warnings assumes is defaultMinVersion.
func TestDefaultMinVersion(t *testing.T) {
	cert := newTestCertificate(t)
	below := uint16(defaultMinVersion) - 1
	pinned := func(v uint16) *tls.Config {
		return peerConfig(cert, &tls.Config{MinVersion: v, MaxVersion: v})
	}

	// The version below the default must still be implemented, or the
	// failures below would not show that the default is unchanged.
	got, err := handshake(pinned(below), pinned(below))
	require.NoError(t, err)
	require.Equal(t, below, got)

	for _, role := range []string{"server", "client"} {
		t.Run(role, func(t *testing.T) {
			for _, tt := range []struct {
				peer     uint16
				succeeds bool
			}{
				{peer: below, succeeds: false},
				{peer: uint16(defaultMinVersion), succeeds: true},
			} {
				client, server := pinned(tt.peer), peerConfig(cert, &tls.Config{})
				if role == "client" {
					client, server = server, client
				}
				got, err := handshake(client, server)
				if tt.succeeds {
					require.NoError(t, err, "peer pinned to %s", Version(tt.peer))
					require.Equal(t, tt.peer, got)
				} else {
					require.ErrorContains(t, err, "tls: ", "peer pinned to %s", Version(tt.peer))
					require.Zero(t, got)
				}
			}
		})
	}
}

// newTestCertificate returns a self-signed ECDSA P-256 certificate.
func newTestCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	require.NoError(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}

// peerConfig returns base with cert added and verification turned off, ready
// for either role.
func peerConfig(cert tls.Certificate, base *tls.Config) *tls.Config {
	cfg := base.Clone()
	cfg.Certificates = []tls.Certificate{cert}
	cfg.InsecureSkipVerify = true
	return cfg
}

// handshake runs a TLS handshake over an in-memory pipe and returns the
// negotiated version and both sides' errors.
func handshake(client, server *tls.Config) (uint16, error) {
	cc, sc := net.Pipe()
	deadline := time.Now().Add(10 * time.Second)
	srv := tls.Server(sc, server)
	errc := make(chan error, 1)
	go func() {
		err := errors.Join(sc.SetDeadline(deadline), srv.Handshake())
		errc <- errors.Join(err, sc.Close())
	}()
	cli := tls.Client(cc, client)
	err := errors.Join(cc.SetDeadline(deadline), cli.Handshake())
	err = errors.Join(err, cc.Close(), <-errc)
	return cli.ConnectionState().Version, err
}
