package tlsconfig

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/influxdata/influxdb/pkg/testing/selfsigned"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

const (
	networkTimeout = 5 * time.Second
)

func TestTLSConfigManager_ConsistentClonedConfigs(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// Create an initial baseConfig for manager.
	baseTLSConfig := ss.ClientTLSConfig(t, false, false)
	require.NotNil(t, baseTLSConfig.RootCAs, "ClientTLSConfig should have set RootCAs")

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(baseTLSConfig),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer th.CheckedClose(t, manager)()

	// Get TLS config
	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)

	// The manager's TLS config and baseTLSConfig should not be the same and and should not be shared,
	// but we should be able to set that the config was cloned from baseTLSConfig by looking at RootCAs.
	require.NotSame(t, tlsConfig, baseTLSConfig)
	require.NotEqual(t, tlsConfig, baseTLSConfig)
	require.NotNil(t, tlsConfig.RootCAs)
	require.Equal(t, baseTLSConfig.RootCAs, tlsConfig.RootCAs)

	// Subsequent calls should return different instances that are equal.
	tlsConfig2 := manager.TLSConfig()
	require.NotSame(t, tlsConfig, tlsConfig2)
	// We can't compare the function pointers directly, just that they are non-nil.
	// Clear out the function pointers before calling require.Equal.
	require.NotNil(t, tlsConfig.GetCertificate)
	require.NotNil(t, tlsConfig2.GetCertificate)
	require.Nil(t, tlsConfig.GetClientCertificate)
	require.Nil(t, tlsConfig2.GetClientCertificate)
	tlsConfig.GetCertificate = nil
	tlsConfig.GetClientCertificate = nil
	tlsConfig2.GetCertificate = nil
	tlsConfig2.GetClientCertificate = nil
	require.Equal(t, tlsConfig, tlsConfig2)
}

func TestTLSConfigManager_BaseConfigCloned(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	baseConfig := &tls.Config{
		MinVersion: tls.VersionTLS12,
		MaxVersion: tls.VersionTLS13,
		ServerName: "test.example.com",
	}

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(baseConfig),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer th.CheckedClose(t, manager)()

	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)

	// Verify base config values are preserved
	require.Equal(t, tls.VersionTLS12, int(tlsConfig.MinVersion))
	require.Equal(t, tls.VersionTLS13, int(tlsConfig.MaxVersion))
	require.Equal(t, "test.example.com", tlsConfig.ServerName)

	// Verify that modifying the original base config doesn't affect the loaded config
	baseConfig.ServerName = "modified.example.com"
	require.Equal(t, "test.example.com", tlsConfig.ServerName)

	// Verify that loaded config is a different instance
	require.NotSame(t, baseConfig, tlsConfig)
}

func TestTLSConfigManager_NilBaseConfig(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(nil),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer th.CheckedClose(t, manager)()

	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)

	// Should have default zero values for a new tls.Config
	require.Equal(t, uint16(0), tlsConfig.MinVersion)
	require.Equal(t, uint16(0), tlsConfig.MaxVersion)
}

// TestTLSConfigManager_ServerOnlyCertificateCallbacks checks that a server-only
// manager installs a callback for the certificate it presents as a server, and
// none for a client certificate.
func TestTLSConfigManager_ServerOnlyCertificateCallbacks(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(nil),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer th.CheckedClose(t, manager)()

	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)

	// Verify that the server certificate was installed by checking callbacks are set
	require.NotNil(t, tlsConfig.GetCertificate, "GetCertificate callback should be set")
	require.Nil(t, tlsConfig.GetClientCertificate, "GetClientCertificate callback should not be set")
}

func TestMakeGetCertificate(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	loaded, err := LoadCertificate(ss.CertPath, ss.KeyPath)
	require.NoError(t, err)
	serverCert := loaded.Certificate
	require.NotNil(t, serverCert)

	getCertificate := makeGetCertificate(serverCert)

	// The server has one certificate to offer, whatever the client asks for.
	for _, hello := range []*tls.ClientHelloInfo{nil, {}, {ServerName: "other.influxdata.edge"}} {
		cert, err := getCertificate(hello)
		require.NoError(t, err)
		require.Same(t, serverCert, cert)
	}
}

func TestMakeGetClientCertificate(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("client.influxdata.edge"))

	loaded, err := LoadCertificate(ss.CertPath, ss.KeyPath)
	require.NoError(t, err)
	clientCert := loaded.Certificate
	require.NotNil(t, clientCert)

	// Test happy path: certificate supports the request.
	// The selfsigned package creates RSA certificates, so we use RSA signature schemes.
	t.Run("supported certificate", func(t *testing.T) {
		cri := &tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{
				tls.PKCS1WithSHA256,
				tls.PKCS1WithSHA384,
				tls.PKCS1WithSHA512,
			},
		}

		cert, err := makeGetClientCertificate(clientCert)(cri)
		require.NoError(t, err)
		require.NotNil(t, cert)
		require.Same(t, clientCert, cert)
	})

	t.Run("nil CertificateRequestInfo", func(t *testing.T) {
		cert, err := makeGetClientCertificate(clientCert)(nil)
		require.ErrorIs(t, err, ErrCertificateRequestInfoNil)
		require.NotNil(t, cert)
		require.Empty(t, cert.Certificate)
	})

	// The tls.Config.GetClientCertificate contract requires a non-nil,
	// empty certificate alongside the error.
	t.Run("nil certificate", func(t *testing.T) {
		cert, err := makeGetClientCertificate(nil)(&tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{tls.PKCS1WithSHA256},
		})
		require.ErrorIs(t, err, ErrCertificateNil)
		require.NotNil(t, cert)
		require.Empty(t, cert.Certificate)
	})

	// Test unsupported certificate: CertificateRequestInfo only accepts Ed25519,
	// but our certificate uses RSA.
	t.Run("unsupported certificate", func(t *testing.T) {
		cri := &tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{
				tls.Ed25519, // Our RSA cert doesn't support this
			},
		}

		// We should get an empty certificate with no error. This replicates Go's behavior when
		// tls.Config.Certificates is used and none of the certificates are accepted by the server.
		cert, err := makeGetClientCertificate(clientCert)(cri)
		require.NoError(t, err)
		// The callback must return a non-nil certificate even on error
		// (per the tls.Config.GetClientCertificate contract).
		require.NotNil(t, cert)
		// The returned certificate should be an empty certificate, not the loaded one.
		require.NotSame(t, clientCert, cert)
		require.Empty(t, cert.Certificate)
	})

	// Test with AcceptableCAs that include our CA.
	t.Run("acceptable CA", func(t *testing.T) {
		// Verify that if we change cri to ss's CA subject then we do get cert.
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)

		// Parse the CA cert to get its RawSubject for AcceptableCAs.
		block, rest := pem.Decode(caCert)
		require.NotNil(t, block)
		require.Empty(t, rest, "the CA file should hold a single PEM block")
		parsedCA, err := x509.ParseCertificate(block.Bytes)
		require.NoError(t, err)

		cri := &tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{
				tls.PKCS1WithSHA256,
			},
			AcceptableCAs: [][]byte{parsedCA.RawSubject},
		}

		cert, err := makeGetClientCertificate(clientCert)(cri)
		require.NoError(t, err)
		require.NotNil(t, cert)
		require.Same(t, clientCert, cert)
	})

	// Test with AcceptableCAs that don't include our CA.
	t.Run("unacceptable CA", func(t *testing.T) {
		// Create a certificate with a different CA subject.
		ss2 := selfsigned.NewSelfSignedCert(t,
			selfsigned.WithCASubject("different_org", "Different CA"),
		)
		caCert2, err := os.ReadFile(ss2.CACertPath)
		require.NoError(t, err)

		// Parse the CA cert to get its RawSubject for AcceptableCAs.
		block2, rest2 := pem.Decode(caCert2)
		require.NotNil(t, block2)
		require.Empty(t, rest2, "the CA file should hold a single PEM block")
		parsedCA2, err := x509.ParseCertificate(block2.Bytes)
		require.NoError(t, err)

		cri := &tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{
				tls.PKCS1WithSHA256,
			},
			AcceptableCAs: [][]byte{parsedCA2.RawSubject},
		}

		// This should return an empty certificate with no error to replicate
		// Go's behavior when tls.Config.Certificates is used.
		cert, err := makeGetClientCertificate(clientCert)(cri)
		require.NoError(t, err)
		require.NotNil(t, cert)
		require.Empty(t, cert.Certificate)
	})
}

func TestTLSConfigManager_ConstructorError(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// Use non-existent paths to verify NewTLSConfigLoader returns error
	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(nil),
		WithServerCertificate("/nonexistent/cert.pem", "/nonexistent/key.pem"))
	require.ErrorIs(t, err, os.ErrNotExist)
	require.ErrorContains(t, err, "LoadCertificate: error opening \"/nonexistent/cert.pem\" for reading:")
	require.Nil(t, manager)
}

func TestTLSConfigManager_InsecureSkipVerify(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("allowInsecure true", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.True(t, tlsConfig.InsecureSkipVerify)
	})

	t.Run("allowInsecure false", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithAllowInsecure(false))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.False(t, tlsConfig.InsecureSkipVerify)
	})

	t.Run("allowInsecure implied false", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.False(t, tlsConfig.InsecureSkipVerify)
	})

	t.Run("overrides base config", func(t *testing.T) {
		baseConfig := &tls.Config{
			InsecureSkipVerify: true,
		}

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.False(t, tlsConfig.InsecureSkipVerify, "allowInsecure should override base config")
	})
}

func TestTLSConfigManager_MultipleLoadersIndependent(t *testing.T) {
	ss1 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("server1.example.com"))
	ss2 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("server2.example.com"))

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	loader1, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(nil),
		WithServerCertificate(ss1.CertPath, ss1.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, loader1)()

	loader2, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(nil),
		WithServerCertificate(ss2.CertPath, ss2.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, loader2)()

	tlsConfig1 := loader1.TLSConfig()
	tlsConfig2 := loader2.TLSConfig()

	// Configs should be different instances
	require.NotSame(t, tlsConfig1, tlsConfig2)
}

func TestTLSConfigManager_UseTLSFalse(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("returns nil config and no error", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithBaseConfig(nil),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.Nil(t, tlsConfig)
		require.False(t, manager.UseTLS())
	})

	t.Run("no error on bad cert when disabled", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithBaseConfig(nil),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
	})

	t.Run("ignores invalid paths when disabled", func(t *testing.T) {
		// Even with nonexistent paths, useTLS=false should not error
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithBaseConfig(nil),
			WithServerCertificate("/nonexistent/cert.pem", "/nonexistent/key.pem"))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.Nil(t, tlsConfig)
	})

	t.Run("ignores base config when disabled", func(t *testing.T) {
		baseConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: "test.example.com",
		}

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithBaseConfig(baseConfig),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.Nil(t, tlsConfig, "should return nil config even with base config provided")
	})

	t.Run("close works when disabled", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithBaseConfig(nil),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)

		// Close should succeed
		require.NoError(t, manager.Close())
		require.NoError(t, manager.Close()) // idempotent
	})
}

func TestTLSConfigManager_UseTLSWithoutCert(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("constructor succeeds with empty paths", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil),
			WithServerCertificate("", ""))
		require.NoError(t, err)
		require.NotNil(t, manager)
		require.NoError(t, manager.Close())
	})

	t.Run("constructor succeeds with implied empty paths", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil))
		defer th.CheckedClose(t, manager)()
		require.NoError(t, err)
		require.NotNil(t, manager)
	})

	t.Run("returns non-nil TLSConfig", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(nil),
			WithServerCertificate("", ""),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.True(t, manager.UseTLS())
	})

	t.Run("server constructor fails without certificate", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true))
		require.ErrorIs(t, err, ErrCertificateEmpty)
		require.Nil(t, manager)
	})
}

func TestTLSConfigManager_Close(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("close after construction", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)

		require.NoError(t, manager.Close())
	})

	t.Run("close is idempotent", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)

		require.NoError(t, manager.Close())
		require.NoError(t, manager.Close())
	})
}

func TestTLSConfigManager_PrepareCertificateLoad(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("useTLS false returns NOP callback", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Should return a NOP callback even with invalid paths
		callback, err := manager.PrepareReconfigure(
			WithServerCertificate("/nonexistent/cert.pem", "/nonexistent/key.pem"))
		require.NoError(t, err)
		require.NotNil(t, callback)

		// Executing the NOP callback should succeed
		require.NoError(t, callback())
	})

	t.Run("useTLS true with valid paths returns callback", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Prepare loading the same cert (valid paths)
		callback, err := manager.PrepareReconfigure(
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, callback)

		// Executing the callback should succeed
		require.NoError(t, callback())
	})

	t.Run("useTLS true with invalid paths returns error", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Prepare loading with nonexistent paths should fail
		callback, err := manager.PrepareReconfigure(
			WithServerCertificate("/nonexistent/cert.pem", "/nonexistent/key.pem"))
		require.ErrorIs(t, err, os.ErrNotExist)
		require.ErrorContains(t, err, "LoadCertificate: error opening \"/nonexistent/cert.pem\" for reading:")
		require.Nil(t, callback)
	})

	t.Run("callback applies new certificate", func(t *testing.T) {
		ss1 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("server1.example.com"))
		ss2 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("server2.example.com"))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss1.CertPath, ss1.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Prepare and execute loading a different certificate
		callback, err := manager.PrepareReconfigure(
			WithServerCertificate(ss2.CertPath, ss2.KeyPath))
		require.NoError(t, err)
		require.NoError(t, callback())
	})
}

func TestTLSConfigManager_Listen(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("useTLS false listener accepts plaintext connections", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		listener, err := manager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, net.Dial)
	})

	t.Run("useTLS true accepts TLS connections", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		listener, err := manager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return tls.Dial(network, addr, &tls.Config{InsecureSkipVerify: true})
		})
	})

	t.Run("invalid address returns error", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		conn, err := manager.Listen("tcp", "invalid:address:format")
		require.ErrorContains(t, err, "address invalid:address:format: too many colons in address")
		require.Nil(t, conn)
	})
}

// requireHandshakeComplete checks that conn is a TLS connection whose
// handshake has finished.
func requireHandshakeComplete(t *testing.T, conn net.Conn) {
	t.Helper()
	tlsConn, ok := conn.(*tls.Conn)
	require.True(t, ok, "expected a *tls.Conn, got %T", conn)
	require.True(t, tlsConn.ConnectionState().HandshakeComplete, "TLS handshake should be complete")
}

func TestTLSConfigManager_Dial(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("useTLS false dials plain TCP", func(t *testing.T) {
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Create plain TCP server
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, manager.Dial)
	})

	t.Run("useTLS true dials TLS", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Create TLS server
		cert, err := tls.LoadX509KeyPair(ss.CertPath, ss.KeyPath)
		require.NoError(t, err)
		listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			Certificates: []tls.Certificate{cert},
		})
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, manager.Dial)
	})

	t.Run("useTLS true without cert dials TLS", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Create manager without client cert (client-only mode)
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Create TLS server
		cert, err := tls.LoadX509KeyPair(ss.CertPath, ss.KeyPath)
		require.NoError(t, err)
		listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			Certificates: []tls.Certificate{cert},
		})
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, manager.Dial)
	})

	t.Run("invalid address returns error", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		dialer, err := manager.Dial("tcp", "invalid:address:format")
		require.ErrorContains(t, err, "address invalid:address:format: too many colons in address")
		require.Nil(t, dialer)
	})
}

func TestNewDisabledTLSConfigManager(t *testing.T) {
	// A disabled manager takes no certificate monitor and owns nothing that has
	// to be closed, which is the whole point of it for tests that do not want
	// TLS.
	disabled := NewDisabledTLSConfigManager()
	require.NotNil(t, disabled)

	t.Run("TLS is off", func(t *testing.T) {
		require.False(t, disabled.UseTLS())
		require.Nil(t, disabled.TLSConfig())
	})

	t.Run("has a usable logger like any other manager", func(t *testing.T) {
		// Nothing logs through a disabled manager today, so this guards the
		// invariant rather than any current behavior: the next thing that does
		// must not have to nil check first.
		require.NotNil(t, disabled.logger)
		require.NotPanics(t, func() { disabled.logger.Info("disabled manager logger is usable") })
	})

	t.Run("listens in plaintext", func(t *testing.T) {
		// This tests the behavior of a disabled listener, since all net.Listener objects returned
		// are managedListener objects.
		listener, err := disabled.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		mustEchoRoundtrip(t, listener, net.Dial)
	})

	t.Run("serves a plaintext connection end to end", func(t *testing.T) {
		listener, err := disabled.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		mustEchoRoundtrip(t, listener, disabled.Dial)
	})

	t.Run("DialContext dials in plaintext", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return disabled.DialContext(context.Background(), network, addr)
		})
	})

	t.Run("DialWithDialer dials in plaintext", func(t *testing.T) {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return disabled.DialWithDialer(&net.Dialer{}, network, addr)
		})
	})

	t.Run("Close is a harmless no-op", func(t *testing.T) {
		// There are no cert loaders to close, but Close must stay safe to call
		// so a disabled manager can stand in for a real one.
		require.NoError(t, disabled.Close())
		require.NoError(t, disabled.Close())
	})
}

func TestNewClientTLSConfigManager(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	t.Run("TLS disabled", func(t *testing.T) {
		client, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(false))
		require.NoError(t, err)
		require.NotNil(t, client)
		defer th.CheckedClose(t, client)()

		server, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(false))
		require.NoError(t, err)
		require.NotNil(t, server)
		defer th.CheckedClose(t, server)()

		require.Equal(t, server.TLSConfig(), client.TLSConfig())
		require.False(t, client.UseTLS())

		require.NoError(t, client.Close())
		require.NoError(t, server.Close())
	})

	t.Run("TLS enabled allowInsecure false", func(t *testing.T) {
		client, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true))
		require.NoError(t, err)
		require.NotNil(t, client)
		defer th.CheckedClose(t, client)()

		server, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
		)
		require.NoError(t, err)
		require.NotNil(t, server)
		defer th.CheckedClose(t, server)()

		require.Equal(t, server.TLSConfig().InsecureSkipVerify, client.TLSConfig().InsecureSkipVerify)
		require.True(t, client.UseTLS())

		require.NoError(t, client.Close())
		require.NoError(t, server.Close())
	})

	t.Run("TLS enabled allowInsecure true", func(t *testing.T) {
		client, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true))
		require.NoError(t, err)
		require.NotNil(t, client)
		defer th.CheckedClose(t, client)()

		server, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, server)
		defer th.CheckedClose(t, server)()

		require.Equal(t, server.TLSConfig().InsecureSkipVerify, client.TLSConfig().InsecureSkipVerify)
	})

	t.Run("with base config", func(t *testing.T) {
		baseConfig := &tls.Config{
			MinVersion: tls.VersionTLS12,
			MaxVersion: tls.VersionTLS13,
			ServerName: "test.example.com",
		}

		client, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig))
		require.NoError(t, err)
		require.NotNil(t, client)
		defer th.CheckedClose(t, client)()

		server, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, server)
		defer th.CheckedClose(t, server)()

		// Verify base config values are preserved in both
		require.Equal(t, server.TLSConfig().MinVersion, client.TLSConfig().MinVersion)
		require.Equal(t, server.TLSConfig().MaxVersion, client.TLSConfig().MaxVersion)
		require.Equal(t, server.TLSConfig().ServerName, client.TLSConfig().ServerName)
		require.Equal(t, server.TLSConfig().InsecureSkipVerify, client.TLSConfig().InsecureSkipVerify)
	})

	t.Run("base config is cloned", func(t *testing.T) {
		baseConfig := &tls.Config{
			ServerName: "original.example.com",
		}

		client, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig))
		require.NoError(t, err)
		require.NotNil(t, client)
		defer th.CheckedClose(t, client)()

		// Verify config is cloned (not same instance)
		require.NotSame(t, baseConfig, client.TLSConfig())

		// Verify modifying base config doesn't affect client config
		baseConfig.ServerName = "modified.example.com"
		require.Equal(t, "original.example.com", client.TLSConfig().ServerName)

		require.NoError(t, client.Close())
	})
}

func simpleEchoServerCore(listener net.Listener, bufSize int) error {
	conn, err := listener.Accept()
	if err != nil {
		return fmt.Errorf("error in Accept: %w", err)
	}
	return echoAndClose(conn, bufSize)
}

func echoAndClose(conn net.Conn, bufSize int) error {
	err := simpleEcho(conn, bufSize)
	if closeErr := conn.Close(); closeErr != nil {
		err = errors.Join(err, fmt.Errorf("error in Close: %w", closeErr))
	}
	return err
}

func simpleEcho(conn net.Conn, bufSize int) error {
	buf := make([]byte, bufSize)
	n, err := conn.Read(buf)
	if err != nil {
		return fmt.Errorf("error in Read: %w", err)
	}
	if _, err = conn.Write(buf[:n]); err != nil {
		return fmt.Errorf("error in Write: %w", err)
	}
	return nil
}

func mustEchoClient(t *testing.T, conn net.Conn, data []byte) {
	t.Helper()

	defer th.CheckedClose(t, conn)()

	n, err := conn.Write(data)
	require.NoError(t, err, "unexpected error in echo client writing data")
	require.Len(t, data, n, "unexpected bytes written in echo client writing data")

	require.NoError(t, conn.SetReadDeadline(time.Now().Add(networkTimeout)))
	readData, err := io.ReadAll(conn)
	require.NoError(t, err, "unexpected error in echo client reading data")
	require.Equal(t, data, readData, "echo client got unexpected echo data")
}

func mustEchoRoundtrip(t *testing.T, listener net.Listener, dial func(network string, address string) (net.Conn, error)) {
	t.Helper()

	testData := []byte("Testing 123")
	serverDone := make(chan error, 1)
	go simpleEchoServer(serverDone, listener, len(testData))

	network := listener.Addr().Network()
	addr := listener.Addr().String()
	conn, err := dial(network, addr)
	require.NoErrorf(t, err, "error dialing echo server (%q, %q)", network, addr)
	require.NotNil(t, conn, "dial function returned nil net.Conn on success")
	// mustEchoClient will handle closing conn.
	mustEchoClient(t, conn, testData)
	mustWaitForErrorChannel(t, serverDone, networkTimeout)
}

func simpleEchoServer(serverDone chan error, listener net.Listener, bufSize int) {
	serverDone <- simpleEchoServerCore(listener, bufSize)
}

// simpleEchoServerLoop accepts connections on listener one at a time, echoes
// each with echoAndClose, and sends each result to serverDone. Close listener
// to exit.
func simpleEchoServerLoop(serverDone chan error, listener net.Listener, bufSize int) {
	for {
		conn, err := listener.Accept()
		if err == nil {
			serverDone <- echoAndClose(conn, bufSize)
		} else {
			if errors.Is(err, net.ErrClosed) {
				return
			}
			serverDone <- fmt.Errorf("error in Accept: %w", err)
		}
	}
}

func TestTLSConfigManager_WithRootCAFiles(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("sets RootCAs from file", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Build expected CertPool
		expectedPool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.RootCAs)
		require.True(t, tlsConfig.RootCAs.Equal(expectedPool), "RootCAs should match expected pool")
	})

	t.Run("client trusts server with CA", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Server manager with certificate
		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		// Client manager trusting the CA that signed the server certificate
		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		// Start server, have client connect with CA-trusted connection.
		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		require.NotNil(t, listener)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, clientManager.Dial)
	})

	t.Run("client rejects server without CA", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		// A different, unrelated self-signed CA. It makes for a valid (non-empty)
		// root CA config that nonetheless does not trust the server's certificate.
		otherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("other", "Other CA"))

		// Server manager
		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		// Client manager trusting only an unrelated CA, so it will not trust the server.
		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{otherSS.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		// Start server
		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		// Server accepts and waits for handshake to complete (will fail due to client rejecting cert)
		testData := []byte("test")
		serverDone := make(chan error, 1)
		go simpleEchoServer(serverDone, listener, len(testData))

		// Client connection should fail certificate verification
		conn, err := clientManager.Dial("tcp", listener.Addr().String())
		require.ErrorContains(t, err, "tls: failed to verify certificate: x509: certificate signed by unknown authority")
		require.Nil(t, conn)

		// Server will see a handshake failure error (client sent bad_certificate alert)
		serverErr := <-serverDone
		require.ErrorContains(t, serverErr, "tls: bad certificate")
	})

	t.Run("multiple CA files", func(t *testing.T) {
		ss1 := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("org1", "CA1"))
		ss2 := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("org2", "CA2"))

		// Build expected CertPool with both CAs
		expectedPool := x509.NewCertPool()
		caCert1, err := os.ReadFile(ss1.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert1))
		caCert2, err := os.ReadFile(ss2.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert2))

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{ss1.CACertPath, ss2.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.RootCAs)
		require.True(t, tlsConfig.RootCAs.Equal(expectedPool), "RootCAs should contain both CAs")
	})

	t.Run("error on nonexistent file", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{"/nonexistent/ca.pem"}}))
		require.ErrorIs(t, err, os.ErrNotExist)
		require.ErrorContains(t, err, "error creating root CA pool: error reading file \"/nonexistent/ca.pem\" for CA store:")
		require.Nil(t, manager)
	})

	t.Run("error on invalid PEM file", func(t *testing.T) {
		// Create a temporary file with invalid PEM content
		tmpDir := t.TempDir()
		tmpFile := path.Join(tmpDir, "invalid.pem")
		require.NoError(t, os.WriteFile(tmpFile, []byte("not a valid PEM file"), 0644))

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{tmpFile}}))
		require.ErrorContains(t, err, "error creating root CA pool: error adding certificates from \""+tmpFile+"\" to CA store: no valid certificates found")
		require.Nil(t, manager)
	})
}

func TestTLSConfigManager_WithRootCAIncludeSystem(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("includes system CA pool", func(t *testing.T) {
		// Get expected system pool
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.RootCAs)
		require.True(t, tlsConfig.RootCAs.Equal(expectedPool), "RootCAs should equal system pool")
	})

	t.Run("trusts no certificates is an error", func(t *testing.T) {
		// A non-nil root CA config that neither lists paths nor includes the
		// system pool trusts nothing and is rejected at construction.
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{IncludeSystem: false}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("trusts no certificates is an error even when insecure", func(t *testing.T) {
		// A non-nil config is validated regardless of allowInsecure, so a
		// no-trust-anchors config is still rejected at construction.
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true),
			WithRootCA(&CAConfig{IncludeSystem: false}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("combined with CA files", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Build expected pool: system + custom CA
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}, IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.RootCAs)
		require.True(t, tlsConfig.RootCAs.Equal(expectedPool), "RootCAs should contain system + custom CA")
	})
}

func TestTLSConfigManager_WithClientCAFiles(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("sets ClientCAs from file", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Build expected CertPool
		expectedPool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should match expected pool")
	})

	t.Run("server verifies client certificate", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Server manager that requires client certificates.
		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		// Start server listener.
		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		require.NotNil(t, listener)
		defer th.CheckedClose(t, listener)()

		// Client config with client certificate. Ignore certificate validity from server, we're testing
		// client certificate functionality here.
		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		mustEchoRoundtrip(t, listener, clientManager.Dial)
	})

	t.Run("server rejects client without valid certificate", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		otherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("other", "Other CA"))

		// Server manager that requires client certificates
		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		serverTLSConfig := serverManager.TLSConfig()
		require.NotNil(t, serverTLSConfig)
		require.Equal(t, tls.RequireAndVerifyClientCert, serverTLSConfig.ClientAuth)

		// Client with certificate signed by different CA. Ignore server certificate validity. We're
		// checking client certificate functionality here.
		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(otherSS.CertPath, otherSS.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		// Start server
		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		require.NotNil(t, listener)
		defer th.CheckedClose(t, listener)()

		// Server accepts and waits for handshake (will fail due to untrusted client cert)
		testData := []byte("hello")
		serverDone := make(chan error, 1)
		go simpleEchoServer(serverDone, listener, len(testData))

		// Client connects - Dial may succeed but handshake fails during Read
		conn, dialErr := clientManager.Dial("tcp", listener.Addr().String())
		if dialErr == nil {
			defer th.CheckedClose(t, conn)()

			// Read to wait for server response - this will fail when server rejects our cert
			buf := make([]byte, 1)
			var n int
			n, dialErr = conn.Read(buf)
			// dialErr gets checked below.
			require.Zero(t, n, "unexpected data from read")
		}
		// Client sees remote error when server requires cert but client sends untrusted cert.
		// (TLS client doesn't send cert if it's not signed by a CA the server trusts)
		require.ErrorContains(t, dialErr, "remote error: tls: certificate required", "unexpected error from Dial or Read")

		// Server sees that client didn't provide a certificate (because client's cert
		// wasn't signed by a CA in server's ClientCAs, so TLS stack didn't send it)
		serverErr := <-serverDone
		require.ErrorContains(t, serverErr, "tls: client didn't provide a certificate", "unexpected error from server")
	})

	t.Run("multiple CA files", func(t *testing.T) {
		ss1 := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("org1", "CA1"))
		ss2 := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("org2", "CA2"))

		// Build expected CertPool with both CAs
		expectedPool := x509.NewCertPool()
		caCert1, err := os.ReadFile(ss1.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert1))
		caCert2, err := os.ReadFile(ss2.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert2))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss1.CertPath, ss1.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss1.CACertPath, ss2.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should contain both CAs")
	})

	t.Run("error on nonexistent file", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{"/nonexistent/ca.pem"}}))
		require.ErrorIs(t, err, os.ErrNotExist)
		require.ErrorContains(t, err, "error creating client CA pool: error reading file \"/nonexistent/ca.pem\" for CA store:")
		require.Nil(t, manager)
	})

	t.Run("error on invalid PEM file", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Create a temporary file with invalid PEM content
		tmpDir := t.TempDir()
		tmpFile := path.Join(tmpDir, "invalid.pem")
		require.NoError(t, os.WriteFile(tmpFile, []byte("not a valid PEM file"), 0644))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{tmpFile}}))
		require.ErrorContains(t, err, "error creating client CA pool: error adding certificates from \""+tmpFile+"\" to CA store: no valid certificates found")
		require.Nil(t, manager)
	})
}

func TestTLSConfigManager_WithClientCAIncludeSystem(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("includes system CA pool", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Get expected system pool
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should equal system pool")
	})

	t.Run("trusts no certificates is an error", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// A client CA config that neither lists paths nor includes the system pool
		// trusts nothing and is rejected at construction.
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{IncludeSystem: false}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("combined with CA files", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Build expected pool: system + custom CA
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}, IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should contain system + custom CA")
	})

	t.Run("built without client auth: include-system", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// A non-nil client CA config is validated and built even without client
		// auth (the pool is simply unused until auth is enabled).
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientCA(&CAConfig{IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should be built even without client auth")
	})

	t.Run("built without client auth: paths and include-system", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Build expected pool: system + custom CA.
		expectedPool, err := x509.SystemCertPool()
		require.NoError(t, err)
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}, IncludeSystem: true}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should be built even without client auth")
	})
}

func TestTLSConfigManager_CAOptionsNotSetByDefault(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// When no CA options are specified, the TLS config should not have
	// custom CA pools set (allowing Go's default behavior)
	ss := selfsigned.NewSelfSignedCert(t)

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)
	require.Nil(t, tlsConfig.RootCAs, "RootCAs should be nil when no CA options specified")
	require.Nil(t, tlsConfig.ClientCAs, "ClientCAs should be nil when no CA options specified")
}

func TestTLSConfigManager_CAOptionsWithBaseConfig(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)
	anotherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("another", "Another CA"))

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// Create a base config with existing RootCAs
	basePool := x509.NewCertPool()
	baseCACert, err := os.ReadFile(ss.CACertPath)
	require.NoError(t, err)
	require.True(t, basePool.AppendCertsFromPEM(baseCACert))

	baseConfig := &tls.Config{
		RootCAs: basePool,
	}

	// Build expected pool from anotherSS CA only
	expectedPool := x509.NewCertPool()
	anotherCACert, err := os.ReadFile(anotherSS.CACertPath)
	require.NoError(t, err)
	require.True(t, expectedPool.AppendCertsFromPEM(anotherCACert))

	// Create manager with different CA file - should override base config
	manager, err := NewClientTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithBaseConfig(baseConfig),
		WithRootCA(&CAConfig{Paths: []string{anotherSS.CACertPath}}))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	tlsConfig := manager.TLSConfig()
	require.NotNil(t, tlsConfig)
	require.NotNil(t, tlsConfig.RootCAs)
	// The RootCAs should match the new CA, not the base config
	require.True(t, tlsConfig.RootCAs.Equal(expectedPool), "RootCAs should be overridden by WithRootCA")
	require.False(t, tlsConfig.RootCAs.Equal(basePool), "RootCAs should not equal base pool")
}

func TestTLSConfigManager_CAResolution(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("root nil defers to base config RootCAs", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Base config supplies a RootCAs pool. With no WithRootCA, the base pool
		// should be left in place unchanged.
		basePool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, basePool.AppendCertsFromPEM(caCert))
		baseConfig := &tls.Config{RootCAs: basePool}

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.RootCAs)
		require.True(t, tlsConfig.RootCAs.Equal(basePool), "RootCAs should equal the base config's pool")
	})

	t.Run("root no-trust-anchors is an error", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("root no-trust-anchors is an error even when insecure", func(t *testing.T) {
		// A non-nil config is validated regardless of allowInsecure, so a
		// no-trust-anchors config is still rejected at construction.
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true),
			WithRootCA(&CAConfig{}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("client nil under client auth defers to base config ClientCAs", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// Base config supplies a ClientCAs pool. With client auth enabled but no
		// WithClientCA, the base pool should be left in place unchanged.
		basePool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, basePool.AppendCertsFromPEM(caCert))
		baseConfig := &tls.Config{ClientCAs: basePool}

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(basePool), "ClientCAs should equal the base config's pool")
	})

	t.Run("client no-trust-anchors is an error even without client auth", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// A non-nil client CA config is validated regardless of whether client
		// auth is enabled, so a config that trusts nothing is rejected here even
		// with the default NoClientCert.
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientCA(&CAConfig{}))
		require.ErrorIs(t, err, ErrCATrustsNothing)
		require.Nil(t, manager)
	})

	t.Run("client config built even without client auth", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// A non-nil client CA config is built even with the default NoClientCert;
		// the pool is simply unused until client auth is enabled.
		expectedPool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should be built even without client auth")
	})

	t.Run("client paths without include-system trusts only those paths", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		// A non-nil config with Paths but IncludeSystem false (zero value) should
		// build a pool of only those paths, not the system pool.
		expectedPool := x509.NewCertPool()
		caCert, err := os.ReadFile(ss.CACertPath)
		require.NoError(t, err)
		require.True(t, expectedPool.AppendCertsFromPEM(caCert))

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.NotNil(t, tlsConfig.ClientCAs)
		require.True(t, tlsConfig.ClientCAs.Equal(expectedPool), "ClientCAs should contain only the configured path")
	})
}

func TestTLSConfigManager_ClientAuthOverride(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// Base config with a non-zero ClientAuth, so we can tell whether an option
	// overrode it (including overriding it back to the zero value).
	base := func() *tls.Config {
		return &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert}
	}

	t.Run("no option leaves base ClientAuth", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(base()))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.RequireAndVerifyClientCert, manager.TLSConfig().ClientAuth)
	})

	t.Run("WithClientAuth overrides base", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true), WithBaseConfig(base()),
			WithClientAuth(tls.VerifyClientCertIfGiven))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.VerifyClientCertIfGiven, manager.TLSConfig().ClientAuth)
	})

	t.Run("WithClientAuth overrides base with zero value", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(base()),
			WithClientAuth(tls.NoClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.NoClientCert, manager.TLSConfig().ClientAuth)
	})

	t.Run("WithClientAuthPtr nil leaves base ClientAuth", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(base()),
			WithClientAuthPtr(nil))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.RequireAndVerifyClientCert, manager.TLSConfig().ClientAuth)
	})

	t.Run("WithClientAuthPtr non-nil overrides base with zero value", func(t *testing.T) {
		auth := tls.NoClientCert
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(base()),
			WithClientAuthPtr(&auth))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.NoClientCert, manager.TLSConfig().ClientAuth)
	})

	t.Run("WithClientAuthPtr non-nil overrides base with non-zero value", func(t *testing.T) {
		auth := tls.VerifyClientCertIfGiven
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(base()),
			WithClientAuthPtr(&auth))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, tls.VerifyClientCertIfGiven, manager.TLSConfig().ClientAuth)
	})
}

// testManagerCheckCapture time is how long to capture logs during logging tests. To prevent flaky tests,
// it should be more than testCheckTime, but less than 2 * testCheckTime.
const testManagerCheckCapture = 500 * time.Millisecond

// TestTLSConfigManager_MonitorWarnsAboutLoadedCertificate checks that a
// certificate the manager loads is registered with its monitor, which warns
// that it expires soon both when it is loaded and at later checks.
func TestTLSConfigManager_MonitorWarnsAboutLoadedCertificate(t *testing.T) {
	// Create a certificate that expires in 24 hours
	notBefore := time.Now().UTC().Truncate(time.Minute).Add(-7 * 24 * time.Hour)
	notAfter := time.Now().UTC().Truncate(time.Hour).Add(24 * time.Hour)

	ss := selfsigned.NewSelfSignedCert(t, selfsigned.WithNotBefore(notBefore), selfsigned.WithNotAfter(notAfter))

	core, logs := observer.New(zapcore.InfoLevel)
	logger := zap.New(core)

	// The monitor logs the warnings. Its expiration warning window of 2 days
	// covers the 24 hours the certificate has left.
	monitor := newTestCertMonitor(t, WithMonitorExpirationAdvanced(2*24*time.Hour), WithMonitorLogger(logger), WithMonitorTriggerDelay(0))
	defer th.CheckedClose(t, monitor)()

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithServerCertificate(ss.CertPath, ss.KeyPath),
		WithLogger(logger))
	require.NoError(t, err)
	require.NotNil(t, manager)
	defer th.CheckedClose(t, manager)()

	// Verify the "Certificate will expire soon" warning is logged
	checkWarning := func(t *testing.T) {
		t.Helper()
		warning := logs.FilterMessage("Certificate will expire soon").TakeAll()
		require.Len(t, warning, 1)
		require.Equal(t, zap.WarnLevel, warning[0].Level)
		require.Equal(t, ss.CertPath, warning[0].ContextMap()["cert"])
		require.Equal(t, ss.KeyPath, warning[0].ContextMap()["key"])
		require.Equal(t, notAfter, warning[0].ContextMap()["NotAfter"])
		untilExpires, ok := warning[0].ContextMap()["untilExpires"].(time.Duration)
		require.True(t, ok, "untilExpires should be a time.Duration")
		timeExpires := time.Now().Add(untilExpires)
		require.WithinDuration(t, notAfter, timeExpires, 2*time.Minute, "untilExpires varies more than expected")
		logs.TakeAll() // dump all logs
	}
	time.Sleep(testWarnWaitTime)
	checkWarning(t)

	// Check for warning during monitor (after another check interval)
	require.Zero(t, logs.Len(), "init logs not dumped properly")
	time.Sleep(testManagerCheckCapture)
	checkWarning(t)
}

func TestTLSConfigManager_WithIgnoreFilePermissions(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("fails without ignore when cert permissions too open", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		require.NoError(t, os.Chmod(ss.CertPath, 0660))
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.ErrorContains(t, err, fmt.Sprintf("LoadCertificate: file permissions are too open: for %q, maximum is 0644 (-rw-r--r--) but found 0660 (-rw-rw----); extra permissions: 0020 (-----w----)", ss.CertPath))
		require.Nil(t, manager)
	})

	t.Run("succeeds with ignore when cert permissions too open", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		require.NoError(t, os.Chmod(ss.CertPath, 0660))
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithIgnoreFilePermissions(true))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		// Verify the manager works correctly
		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
	})

	t.Run("fails without ignore when key permissions too open", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		require.NoError(t, os.Chmod(ss.KeyPath, 0644))
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.ErrorContains(t, err, fmt.Sprintf("LoadCertificate: file permissions are too open: for %q, maximum is 0600 (-rw-------) but found 0644 (-rw-r--r--); extra permissions: 0044 (----r--r--)", ss.KeyPath))
		require.Nil(t, manager)
	})

	t.Run("succeeds with ignore when key permissions too open", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		require.NoError(t, os.Chmod(ss.KeyPath, 0644))
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithIgnoreFilePermissions(true))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		// Verify the manager works correctly
		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
	})
}

func TestTLSConfigManager_DialWithDialer(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	testDialWithDialerConnection := func(t *testing.T, listener net.Listener, dial func(dialer *net.Dialer, addr string) (net.Conn, error)) {
		t.Helper()

		testData := []byte("hello from client")

		// Server: accept connection and read data
		serverResult := make(chan error, 1)
		serverData := make(chan []byte, 1)
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				serverResult <- err
				return
			}

			buf := make([]byte, len(testData))
			var n int
			n, err = conn.Read(buf)
			err = errors.Join(err, conn.Close())
			serverData <- buf[:n]
			serverResult <- err
		}()

		// Bind to a specific local address to verify the dialer is used
		localAddr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		dialer := &net.Dialer{LocalAddr: localAddr}

		// Client: connect and send data
		conn, err := dial(dialer, listener.Addr().String())
		require.NoError(t, err)

		// Verify the connection's local address is from 127.0.0.1 (dialer's LocalAddr)
		localTCPAddr, ok := conn.LocalAddr().(*net.TCPAddr)
		require.True(t, ok)
		require.Equal(t, "127.0.0.1", localTCPAddr.IP.String())

		_, err = conn.Write(testData)
		require.NoError(t, err)
		defer th.CheckedClose(t, conn)()

		require.NoError(t, <-serverResult)
		require.Equal(t, testData, <-serverData)
	}

	t.Run("dialer LocalAddr is used for plain TCP", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(false),
			WithServerCertificate("/any/cert.pem", "/any/key.pem"))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Create plain TCP server
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		testDialWithDialerConnection(t, listener, func(dialer *net.Dialer, addr string) (net.Conn, error) {
			return manager.DialWithDialer(dialer, "tcp", addr)
		})
	})

	t.Run("dialer LocalAddr is used for TLS", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// Create TLS server
		cert, err := tls.LoadX509KeyPair(ss.CertPath, ss.KeyPath)
		require.NoError(t, err)
		listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
			Certificates: []tls.Certificate{cert},
		})
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		testDialWithDialerConnection(t, listener, func(dialer *net.Dialer, addr string) (net.Conn, error) {
			conn, err := manager.DialWithDialer(dialer, "tcp", addr)
			require.NoError(t, err)
			// DialWithDialer completes the handshake before returning.
			requireHandshakeComplete(t, conn)
			return conn, nil
		})
	})
}

func TestTLSConfigManager_WithUsage(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	t.Run("usage names the cert loaders by role", func(t *testing.T) {
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("subscriber"),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, "subscriber.server", manager.serverCertLoader.Usage())
		require.Equal(t, "subscriber.client", manager.clientCertLoader.Usage())
	})

	t.Run("usage prefixes manager errors", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("httpd"),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// A server manager cannot dial; the message should say which manager.
		conn, err := manager.Dial("tcp", "127.0.0.1:0")
		require.ErrorContains(t, err, "httpd: ")
		require.Nil(t, conn)
	})

	t.Run("unset usage still names the loaders", func(t *testing.T) {
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, ".server", manager.serverCertLoader.Usage())
		require.Equal(t, ".client", manager.clientCertLoader.Usage())
	})
}

func TestTLSConfigManager_RoleRestrictions(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	t.Run("client manager cannot Listen", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		listener, err := manager.Listen("tcp", "127.0.0.1:0")
		require.ErrorIs(t, err, ErrClientListen)
		require.Nil(t, listener)
	})

	t.Run("server manager cannot Dial", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		conn, err := manager.Dial("tcp", "127.0.0.1:0")
		require.ErrorIs(t, err, ErrServerDial)
		require.Nil(t, conn)

		conn, err = manager.DialWithDialer(&net.Dialer{}, "tcp", "127.0.0.1:0")
		require.ErrorIs(t, err, ErrServerDial)
		require.Nil(t, conn)
	})

	t.Run("client and server manager can do both", func(t *testing.T) {
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		listener, err := manager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		mustEchoRoundtrip(t, listener, manager.Dial)
	})
}

func TestTLSConfigManager_ConstructorValidation(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("missing monitor", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(nil, WithUseTLS(false))
		require.ErrorIs(t, err, ErrNoCertificateMonitor)
		require.Nil(t, manager)
	})

	t.Run("missing role", func(t *testing.T) {
		// The exported constructors always supply a role, so this guards
		// against misuse of the internal constructor.
		manager, err := newTLSConfigManager(withMonitor(monitor), WithUseTLS(false))
		require.ErrorIs(t, err, ErrNoRole)
		require.Nil(t, manager)
	})
}

func TestTLSConfigManager_PrepareReconfigureDisabled(t *testing.T) {
	disabled := NewDisabledTLSConfigManager()
	defer th.CheckedClose(t, disabled)()

	// A disabled manager has no configuration to copy. Reconfiguring it must
	// report that clearly instead of panicking.
	require.NotPanics(t, func() {
		apply, err := disabled.PrepareReconfigure(WithUseTLS(true))
		require.ErrorIs(t, err, ErrConfigureDisabledManager)
		require.Nil(t, apply)
	})

	require.False(t, disabled.UseTLS(), "a disabled manager stays disabled")
}

func TestTLSConfigManager_PrepareReconfigureUseTLS(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	t.Run("server can turn off TLS", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.True(t, manager.UseTLS())
		certPath, keyPath := loadedPaths(manager.serverCertLoader)
		require.Equal(t, ss.CertPath, certPath)
		require.Equal(t, ss.KeyPath, keyPath)

		apply, err := manager.PrepareReconfigure(WithUseTLS(false))
		require.NoError(t, err)
		require.NoError(t, apply())

		require.False(t, manager.UseTLS())
		certPath, keyPath = loadedPaths(manager.serverCertLoader)
		require.Empty(t, certPath)
		require.Empty(t, keyPath)
	})

	t.Run("client can turn TLS off", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.True(t, manager.UseTLS())

		apply, err := manager.PrepareReconfigure(WithUseTLS(false))
		require.NoError(t, err)
		require.NoError(t, apply())

		require.False(t, manager.UseTLS())
		require.Nil(t, manager.TLSConfig())

		// Disabling TLS clears the loaded certificate.
		certPath, keyPath := loadedPaths(manager.clientCertLoader)
		require.Empty(t, certPath)
		require.Empty(t, keyPath)
	})
}

// resyncOnFailure keeps the result of a failed subtest's connection from being
// read by the next subtest that shares a persistent echo server. Call it with
// defer before the subtest creates its connection, so it runs after that
// connection is closed. A non-blocking drain is not enough: the server may not
// have reported yet when the failed subtest returns. If the subtest failed
// after its result was already read, or before the server accepted a
// connection, this waits out d and returns.
func resyncOnFailure(t *testing.T, ch <-chan error, d time.Duration) {
	if !t.Failed() {
		return
	}

	timeout := time.NewTimer(d)
	defer timeout.Stop()
	select {
	case <-ch:
	case <-timeout.C:
	}
}

// mustReceiveError waits up to d for a result on ch and returns it. It fails
// the test if nothing arrives in time.
func mustReceiveError(t *testing.T, ch <-chan error, d time.Duration) error {
	t.Helper()

	timeout := time.NewTimer(d)
	defer timeout.Stop()
	select {
	case err := <-ch:
		return err
	case <-timeout.C:
		require.FailNow(t, "unexpected timeout waiting on channel")
		return nil
	}
}

func mustWaitForErrorChannel(t *testing.T, ch <-chan error, d time.Duration) {
	t.Helper()
	require.NoError(t, mustReceiveError(t, ch, d), "unexpected error in channel")
}

func TestTLSConfigManager_ToggleUseTLS(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	manager, err := NewClientServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithServerCertificate(ss.CertPath, ss.KeyPath),
		WithAllowInsecure(true))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()
	listener, err := manager.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	require.NotNil(t, listener)
	laddr := listener.Addr()
	defer th.CheckedClose(t, listener)()

	// The same listener must serve every cycle, to show that reconfiguring turns
	// TLS on and off without the listener being rebound.
	testData := []byte("Testing 123")
	serverDone := make(chan error, 1)
	go simpleEchoServerLoop(serverDone, listener, len(testData))

	clientTLSConfig := ss.ClientTLSConfig(t, true, false)

	const cycleCount = 6
	for cycle := range cycleCount {
		// Configure TLS for this cycle.
		useTLS := cycle%2 == 0
		t.Run(fmt.Sprintf("cycle %d, useTLS %t", cycle, useTLS), func(t *testing.T) {
			apply, err := manager.PrepareReconfigure(WithUseTLS(useTLS))
			require.NoError(t, err, "toggling TLS usage should succeed")
			require.NotNil(t, apply, "apply should not be nil on success")
			require.NoError(t, apply(), "unexpected error applying TLS configuration")

			// We can't use mustEchoRoundtrip for these tests because of the persistent echo server.
			t.Run("direct dial", func(t *testing.T) {
				defer resyncOnFailure(t, serverDone, networkTimeout)
				conn := func() net.Conn {
					if useTLS {
						c, err := tls.Dial(laddr.Network(), laddr.String(), clientTLSConfig)
						require.NoError(t, err, "unexpected error in TLS dial")
						return c
					}
					c, err := net.Dial(laddr.Network(), laddr.String())
					require.NoError(t, err, "unexpected error in plaintext dial")
					return c
				}()
				require.NotNil(t, conn, "conn should not be nil")
				mustEchoClient(t, conn, testData)
				mustWaitForErrorChannel(t, serverDone, networkTimeout)
			})

			t.Run("incorrect direct dial fails", func(t *testing.T) {
				defer resyncOnFailure(t, serverDone, networkTimeout)
				if useTLS {
					// Server is using TLS, do a plaintext dial and write / read cycle.
					conn, err := net.Dial(laddr.Network(), laddr.String())
					require.NoError(t, err, "unexpected error in plaintext dial")
					require.NotNil(t, conn)
					defer th.CheckedClose(t, conn)()

					data := []byte("Hello world!")
					n, err := conn.Write(data)
					require.NoError(t, err, "a plaintext client should happily write to a TLS server")
					require.Len(t, data, n, "unexpected write count with plaintext connection")

					readData := make([]byte, 1)
					n, err = io.ReadFull(conn, readData)
					require.ErrorIs(t, err, io.EOF, "TLS server should reject plaintext client")
					require.Zero(t, n, "unexpected read count on plaintext connection")

					serverErr := mustReceiveError(t, serverDone, networkTimeout)
					require.ErrorContains(t, serverErr, "does not look like a TLS handshake", "server should reject plaintext client")
				} else {
					// The echo server reads only part of the ClientHello, echoes it, and
					// closes. Closing with unread data makes the server's TCP stack send a
					// reset, which the client sees while waiting for the rest of the record
					// it was echoed.
					conn, err := tls.Dial(laddr.Network(), laddr.String(), clientTLSConfig)
					require.ErrorIs(t, err, th.ErrConnReset, "unexpected error on TLS dial")
					require.Nil(t, conn)

					// The plaintext echo server does not care that it echoed the start of a TLS handshake.
					mustWaitForErrorChannel(t, serverDone, networkTimeout)
				}
			})

			t.Run("manager dial", func(t *testing.T) {
				defer resyncOnFailure(t, serverDone, networkTimeout)
				conn, err := manager.Dial(laddr.Network(), laddr.String())
				require.NoError(t, err)
				require.NotNil(t, conn)
				mustEchoClient(t, conn, testData)
				mustWaitForErrorChannel(t, serverDone, networkTimeout)
			})
		})
	}
}

// TestTLSConfigManager_LogsTLSToggle checks that a reconfigure turning TLS on or
// off is logged, and that construction and reconfigures leaving TLS as it was
// are not.
func TestTLSConfigManager_LogsTLSToggle(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)
	core, logs := observer.New(zapcore.InfoLevel)

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithUsage("httpd"),
		WithLogger(zap.New(core)),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	type toggleLog struct {
		level   zapcore.Level
		message string
	}
	enabledLog := toggleLog{zapcore.InfoLevel, "TLS enabled"}
	disabledLog := toggleLog{zapcore.WarnLevel,
		"TLS disabled, new connections will not use TLS. This can be ignored if disabling TLS was intended."}

	// toggleMessages returns the TLS toggle messages logged since it was last called.
	toggleMessages := func() []toggleLog {
		t.Helper()
		var msgs []toggleLog
		for _, e := range logs.TakeAll() {
			if strings.HasPrefix(e.Message, "TLS enabled") || strings.HasPrefix(e.Message, "TLS disabled") {
				require.Equal(t, "httpd", e.ContextMap()[logUsageContext], "toggle message should name the usage")
				msgs = append(msgs, toggleLog{e.Level, e.Message})
			}
		}
		return msgs
	}

	reconfigure := func(opts ...TLSConfigManagerOpt) {
		t.Helper()
		apply, err := manager.PrepareReconfigure(opts...)
		require.NoError(t, err)
		require.NotNil(t, apply)
		require.NoError(t, apply())
	}

	require.Empty(t, toggleMessages(), "construction is not a change")

	reconfigure(WithUseTLS(false))
	require.Equal(t, []toggleLog{disabledLog}, toggleMessages())

	reconfigure(WithUseTLS(false))
	require.Empty(t, toggleMessages(), "TLS was already off")

	reconfigure(WithUseTLS(true))
	require.Equal(t, []toggleLog{enabledLog}, toggleMessages())

	reconfigure(WithUseTLS(true))
	require.Empty(t, toggleMessages(), "TLS was already on")
}

// TestTLSConfigManager_ListenerPinsConfigAtAccept checks that an accepted
// connection keeps the TLS mode and configuration that were active when it was
// accepted, even when the manager is reconfigured before the TLS handshake runs.
// The next connection accepted gets the new configuration.
func TestTLSConfigManager_ListenerPinsConfigAtAccept(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ssA := selfsigned.NewSelfSignedCert(t)
	ssB := selfsigned.NewSelfSignedCert(t)
	serialA := mustLoadSerial(t, ssA)
	serialB := mustLoadSerial(t, ssB)
	require.NotEqual(t, serialA, serialB, "test setup: certificates should have different serials")

	testData := []byte("Testing 123")

	newListener := func(t *testing.T, opts ...TLSConfigManagerOpt) (*TLSConfigManager, net.Listener) {
		t.Helper()
		manager, err := NewServerTLSConfigManager(monitor, opts...)
		require.NoError(t, err)
		t.Cleanup(th.CheckedClose(t, manager))

		listener, err := manager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(th.CheckedClose(t, listener))
		return manager, listener
	}

	reconfigure := func(t *testing.T, manager *TLSConfigManager, opts ...TLSConfigManagerOpt) {
		t.Helper()
		apply, err := manager.PrepareReconfigure(opts...)
		require.NoError(t, err)
		require.NotNil(t, apply)
		require.NoError(t, apply())
	}

	// tcpConnectPair dials listener and accepts the connection, returning both
	// ends. Only the TCP connection is established: no TLS handshake has run,
	// since tls.Conn handshakes on first use.
	tcpConnectPair := func(t *testing.T, listener net.Listener) (client net.Conn, server net.Conn) {
		t.Helper()
		addr := listener.Addr()
		client, err := net.Dial(addr.Network(), addr.String())
		require.NoError(t, err)
		require.NoError(t, client.SetDeadline(time.Now().Add(networkTimeout)))

		// The TCP connection is already established, so Accept returns at once.
		server, err = listener.Accept()
		require.NoError(t, err)
		require.NoError(t, server.SetDeadline(time.Now().Add(networkTimeout)))
		return client, server
	}

	// roundTrip runs an echo exchange between client and server. When wantTLS
	// is set it requires server to be a TLS connection, runs the handshake from
	// the client, and returns the serial of the certificate the server
	// presented. Otherwise it requires server to be plaintext and returns "".
	roundTrip := func(t *testing.T, client, server net.Conn, wantTLS bool) string {
		t.Helper()
		if wantTLS {
			require.IsType(t, &tls.Conn{}, server, "connection should use TLS")
		} else {
			require.IsType(t, &net.TCPConn{}, server, "connection should be plaintext")
		}

		serverDone := make(chan error, 1)
		go func() { serverDone <- echoAndClose(server, len(testData)) }()

		var tlsClient *tls.Conn
		if wantTLS {
			tlsClient = tls.Client(client, &tls.Config{InsecureSkipVerify: true})
			client = tlsClient
		}
		// mustEchoClient closes client.
		mustEchoClient(t, client, testData)
		mustWaitForErrorChannel(t, serverDone, networkTimeout)

		if tlsClient == nil {
			return ""
		}
		state := tlsClient.ConnectionState()
		require.True(t, state.HandshakeComplete, "TLS handshake should be complete")
		require.NotEmpty(t, state.PeerCertificates, "server should present a certificate")
		return state.PeerCertificates[0].SerialNumber.String()
	}

	t.Run("TLS turned off after Accept", func(t *testing.T) {
		manager, listener := newListener(t,
			WithUseTLS(true),
			WithServerCertificate(ssA.CertPath, ssA.KeyPath))

		client, server := tcpConnectPair(t, listener)
		reconfigure(t, manager, WithUseTLS(false))
		require.False(t, manager.UseTLS())

		// The handshake runs after TLS was turned off, with the configuration
		// captured at Accept.
		require.Equal(t, serialA, roundTrip(t, client, server, true))

		client, server = tcpConnectPair(t, listener)
		require.Empty(t, roundTrip(t, client, server, false))
	})

	t.Run("TLS turned on after Accept", func(t *testing.T) {
		manager, listener := newListener(t,
			WithUseTLS(false),
			WithServerCertificate(ssA.CertPath, ssA.KeyPath))

		client, server := tcpConnectPair(t, listener)
		reconfigure(t, manager, WithUseTLS(true))
		require.True(t, manager.UseTLS())

		require.Empty(t, roundTrip(t, client, server, false))

		client, server = tcpConnectPair(t, listener)
		require.Equal(t, serialA, roundTrip(t, client, server, true))
	})

	t.Run("certificate changed after Accept", func(t *testing.T) {
		manager, listener := newListener(t,
			WithUseTLS(true),
			WithServerCertificate(ssA.CertPath, ssA.KeyPath))

		client, server := tcpConnectPair(t, listener)
		reconfigure(t, manager, WithServerCertificate(ssB.CertPath, ssB.KeyPath))

		require.Equal(t, serialA, roundTrip(t, client, server, true),
			"handshake should use the certificate active at Accept")

		client, server = tcpConnectPair(t, listener)
		require.Equal(t, serialB, roundTrip(t, client, server, true),
			"next connection should use the reconfigured certificate")
	})
}

// mustLoadSerial returns the serial number of ss's certificate as a string.
func mustLoadSerial(t *testing.T, ss *selfsigned.Cert) string {
	t.Helper()
	cert, err := LoadCertificate(ss.CertPath, ss.KeyPath)
	require.NoError(t, err)
	// Serial returns a placeholder rather than failing when there is no leaf.
	require.NotNil(t, cert.Leaf)
	return cert.Serial()
}

func TestTLSConfigManager_DialContext(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("useTLS false dials plain TCP", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(false))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()
		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return manager.DialContext(context.Background(), network, addr)
		})
	})

	t.Run("useTLS true dials TLS", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return clientManager.DialContext(context.Background(), network, addr)
		})
	})

	t.Run("server manager cannot DialContext", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		conn, err := manager.DialContext(context.Background(), "tcp", "127.0.0.1:0")
		require.ErrorIs(t, err, ErrServerDial)
		require.Nil(t, conn)
	})

	t.Run("cancellation aborts the handshake", func(t *testing.T) {
		// A peer that accepts the connection but never speaks TLS: without
		// honoring ctx the handshake would hang here.
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		accepted := make(chan net.Conn, 1)
		go func() {
			conn, err := listener.Accept()
			if err != nil {
				close(accepted)
				return
			}
			accepted <- conn
		}()
		t.Cleanup(func() {
			if conn, ok := <-accepted; ok && conn != nil {
				conn.Close()
			}
		})

		manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(true), WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		// An http.Client.Timeout reaches a dialer as a cancellation with no
		// deadline attached, so that is what is reproduced here.
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		_, hasDeadline := ctx.Deadline()
		require.False(t, hasDeadline, "the timeout arrives as a cancellation, not a deadline")
		time.AfterFunc(50*time.Millisecond, cancel)

		start := time.Now()
		conn, err := manager.DialContext(ctx, "tcp", listener.Addr().String())
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, conn)
		require.Less(t, time.Since(start), 10*time.Second, "the handshake should be abandoned when ctx is cancelled")
	})

	t.Run("resolves the configuration per connection", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		otherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("other", "Other CA"))

		cert, err := tls.LoadX509KeyPair(ss.CertPath, ss.KeyPath)
		require.NoError(t, err)
		listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		// Trust the wrong CA to begin with.
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{otherSS.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		serverDone := make(chan error, 1)
		// buffer size for this server doesn't matter since handshake will fail.
		go simpleEchoServer(serverDone, listener, 1)

		conn, err := manager.DialContext(context.Background(), "tcp", listener.Addr().String())
		require.ErrorContains(t, err, "certificate signed by unknown authority")
		require.Nil(t, conn)
		serverErr := <-serverDone
		require.ErrorContains(t, serverErr, "tls: bad certificate")

		// Reconfiguring is enough: the next dial resolves the new roots without
		// the caller rebuilding anything.
		apply, err := manager.PrepareReconfigure(WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		require.NoError(t, apply())

		mustEchoRoundtrip(t, listener, func(network, addr string) (net.Conn, error) {
			return manager.DialContext(context.Background(), network, addr)
		})
	})
}

// TestTLSConfigManager_ListenResolvesConfigPerConnection covers the listener
// resolving its configuration on each connection rather than freezing it when
// the socket is bound.
func TestTLSConfigManager_ListenResolvesConfigPerConnection(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)
	clientSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("c", "Client CA"))

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	listener, err := manager.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer th.CheckedClose(t, listener)()

	// Report the server's view of each handshake: that is what enforces the
	// client auth policy.
	serverErr := make(chan error, 8)
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				serverErr <- conn.(*tls.Conn).Handshake()
				conn.Close()
			}()
		}
	}()

	dial := func(t *testing.T, cfg *tls.Config) {
		t.Helper()
		cfg.InsecureSkipVerify = true
		conn, err := tls.Dial("tcp", listener.Addr().String(), cfg)
		if err == nil {
			conn.Handshake()
			conn.Close()
		}
	}

	dial(t, &tls.Config{})
	require.NoError(t, <-serverErr, "no client certificate is required initially")

	// Require client certificates. The listener is not rebound.
	apply, err := manager.PrepareReconfigure(
		WithClientAuth(tls.RequireAndVerifyClientCert),
		WithClientCA(&CAConfig{Paths: []string{clientSS.CACertPath}}))
	require.NoError(t, err)

	dial(t, &tls.Config{})
	require.NoError(t, <-serverErr, "PrepareReconfigure must not change the listener")

	require.NoError(t, apply())

	dial(t, &tls.Config{})
	require.Error(t, <-serverErr, "the reconfigured client auth policy should be enforced")

	clientCert, err := tls.LoadX509KeyPair(clientSS.CertPath, clientSS.KeyPath)
	require.NoError(t, err)
	dial(t, &tls.Config{Certificates: []tls.Certificate{clientCert}})
	require.NoError(t, <-serverErr, "the reconfigured client CA should verify the client")
}

// TestTLSConfigManager_ListenSessionResumption guards the session ticket keys.
// The listener resolves a fresh *tls.Config per connection; ticket keys are
// taken from the listener's own config, so they stay stable and resumption
// keeps working. Fresh per-connection keys would silently break it.
func TestTLSConfigManager_ListenSessionResumption(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)

	manager, err := NewServerTLSConfigManager(
		monitor,
		WithUseTLS(true),
		WithServerCertificate(ss.CertPath, ss.KeyPath))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	listener, err := manager.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer th.CheckedClose(t, listener)()

	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			go func() {
				defer conn.Close()
				if err := conn.(*tls.Conn).Handshake(); err != nil {
					return
				}
				conn.Write([]byte("x"))
				buf := make([]byte, 1)
				conn.Read(buf)
			}()
		}
	}()

	// One cache across dials, as a real client would have.
	clientConfig := &tls.Config{
		InsecureSkipVerify: true,
		ClientSessionCache: tls.NewLRUClientSessionCache(8),
	}

	var resumed []bool
	for range 3 {
		conn, err := tls.Dial("tcp", listener.Addr().String(), clientConfig)
		require.NoError(t, err)
		resumed = append(resumed, conn.ConnectionState().DidResume)

		// Reading processes the session ticket, caching it for the next dial.
		buf := make([]byte, 1)
		_, err = conn.Read(buf)
		require.NoError(t, err)
		require.NoError(t, conn.Close())
	}

	require.Contains(t, resumed, true, "per-connection configs must not break session resumption")
}

// serverOnlyCert is a certificate that permits server authentication but not
// client authentication, so a client presenting it fails the client checks.
func serverOnlyCert(t *testing.T) *selfsigned.Cert {
	t.Helper()
	return selfsigned.NewSelfSignedCert(t, selfsigned.WithExtKeyUsage(x509.ExtKeyUsageServerAuth))
}

func TestTLSConfigManager_ClientCertificateSanityChecks(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("client-only rejects a certificate without client auth", func(t *testing.T) {
		ss := serverOnlyCert(t)

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithClientCertificate(ss.CertPath, ss.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth)
		require.Nil(t, manager)
	})

	t.Run("client-only with no certificate is fine", func(t *testing.T) {
		// The client simply presents nothing. A client-only manager has no
		// client auth setting of its own to contradict that.
		manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(true))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
	})

	t.Run("client-only accepts a proper client certificate", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithClientCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
	})

	t.Run("client/server rejects an explicit certificate without client auth", func(t *testing.T) {
		serverSS := selfsigned.NewSelfSignedCert(t)
		clientSS := serverOnlyCert(t)

		// The certificate was configured to be the client's, so it is held to
		// the client checks regardless of client authentication.
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth)
		require.Nil(t, manager)
	})

	t.Run("client/server warns when a borrowed certificate is never verified", func(t *testing.T) {
		serverSS := serverOnlyCert(t)

		core, logs := observer.New(zapcore.InfoLevel)

		// This is the shape of every deployment that predates these checks: a
		// server certificate reused by the client, with no client auth. It must
		// keep working even though sanity checks are enforced.
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithLogger(zap.New(core)),
			WithIgnoreSanityChecks(false),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath))
		require.NoError(t, err, "a borrowed certificate no peer verifies must not fail the load")
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		warnings := logs.FilterMessage("Server TLS certificate is also being used as the client certificate and failed client sanity checks; " +
			"this is only a problem against a peer that verifies client certificates").TakeAll()
		require.Len(t, warnings, 1, "the load should still say what is wrong")
		require.Equal(t, zap.WarnLevel, warnings[0].Level)
		require.Contains(t, warnings[0].ContextMap()["error"], ErrCertificateNotClientAuth.Error())
	})

	t.Run("client/server rejects a borrowed certificate once clients are verified", func(t *testing.T) {
		serverSS := serverOnlyCert(t)
		clientCASS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("c", "Client CA"))

		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{clientCASS.CACertPath}}),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth)
		require.Nil(t, manager)
	})

	t.Run("verification is what matters, not demanding a certificate", func(t *testing.T) {
		serverSS := serverOnlyCert(t)

		// RequireAnyClientCert demands a certificate but never verifies it, so
		// the extended key usage is never examined and the load succeeds.
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientAuth(tls.RequireAnyClientCert))
		require.NoError(t, err, "RequireAnyClientCert does not verify, so the usage is moot")
		defer th.CheckedClose(t, manager)()

		// VerifyClientCertIfGiven does not demand one but does verify it.
		manager, err = NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientAuth(tls.VerifyClientCertIfGiven))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth,
			"VerifyClientCertIfGiven verifies, so the usage matters")
		require.Nil(t, manager)
	})

	t.Run("ignoring sanity checks downgrades the error", func(t *testing.T) {
		serverSS := serverOnlyCert(t)
		clientCASS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("c", "Client CA"))

		core, logs := observer.New(zapcore.InfoLevel)

		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithLogger(zap.New(core)),
			WithIgnoreSanityChecks(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{clientCASS.CACertPath}}),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		require.Len(t, logs.FilterMessage("TLS certificate failed sanity checks, loading it anyway because sanity checks are being ignored").TakeAll(), 1)
	})
}

// TestTLSConfigManager_CheckClientCertificateUsesPreparedCertificate checks
// that checkClientCertificate judges the certificate it is given rather than
// reading the configured files again. The files are removed after loading, so
// a second read would fail. A check that read them again would then have
// nothing to judge, and would let a certificate without client authentication
// through.
func TestTLSConfigManager_CheckClientCertificateUsesPreparedCertificate(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(true))
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	ss := serverOnlyCert(t)
	loaded, err := LoadCertificate(ss.CertPath, ss.KeyPath)
	require.NoError(t, err)
	require.False(t, loaded.IsEmpty())

	require.NoError(t, os.Remove(ss.CertPath))
	require.NoError(t, os.Remove(ss.KeyPath))
	require.NoFileExists(t, ss.CertPath)
	require.NoFileExists(t, ss.KeyPath)

	// Configure the removed files as the client's own certificate, so the
	// check holds it to client authentication instead of excusing it as a
	// borrowed server certificate.
	c := manager.copyCurrentConfig()
	c.clientCertPath = ss.CertPath
	c.clientKeyPath = ss.KeyPath

	err = manager.checkClientCertificate(c, loaded)
	require.ErrorIs(t, err, ErrCertificateNotClientAuth)
}

// TestTLSConfigManager_CertificateLoadLogging covers the logs a certificate
// load writes. Success is logged only once the certificate is in use. A
// certificate rejected for any reason, whether it would not load, failed a
// check, or was abandoned along with another certificate that was rejected, is
// never logged as loaded, so an operator cannot mistake a rejected certificate
// for one in use.
func TestTLSConfigManager_CertificateLoadLogging(t *testing.T) {
	const (
		startMsg   = "Preparing to load TLS certificate (start)"
		endMsg     = "Preparing to load TLS certificate (end)"
		successMsg = "Successfully loaded TLS certificate"
		keptMsg    = "Error loading TLS certificate, continuing to use previously loaded certificate"
		noneMsg    = "Error loading TLS certificate, no previously loaded TLS certificate is available"
	)

	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	// loadEntries returns the entries logged by certificate loads for usage, in
	// the order logged. It checks that each carries usage exactly once, as
	// released versions log it, and that they all belong to one load.
	loadEntries := func(t *testing.T, logs *observer.ObservedLogs, usage string) []observer.LoggedEntry {
		t.Helper()
		var entries []observer.LoggedEntry
		for _, e := range logs.All() {
			ctx := e.ContextMap()
			if ctx["op_name"] == "tls_load_cert" && ctx["usage"] == usage {
				entries = append(entries, e)
			}
		}
		for _, e := range entries {
			var usages []string
			for _, f := range e.Context {
				if f.Key == "usage" {
					usages = append(usages, f.String)
				}
			}
			require.Equal(t, []string{usage}, usages, "%q should carry the usage exactly once", e.Message)
			require.Equal(t, entries[0].ContextMap()["trace_id"], e.ContextMap()["trace_id"],
				"%q should belong to the same load", e.Message)
		}
		return entries
	}

	messages := func(entries []observer.LoggedEntry) []string {
		msgs := make([]string, 0, len(entries))
		for _, e := range entries {
			msgs = append(msgs, e.Message)
		}
		return msgs
	}

	// requireRejected checks that entry logs, as an error, the rejection of the
	// certificate at failedCert and failedKey for reason, and that err, the
	// error the load returned, includes the logged error. Comparing text rather
	// than unwrapping err keeps this independent of how many times err was
	// wrapped on the way out.
	requireRejected := func(t *testing.T, entry observer.LoggedEntry, failedCert, failedKey string, err error, reason string) {
		t.Helper()
		require.Equal(t, zapcore.ErrorLevel, entry.Level)
		ctx := entry.ContextMap()
		require.Equal(t, failedCert, ctx["failedCert"])
		require.Equal(t, failedKey, ctx["failedKey"])
		logged, ok := ctx["error"].(string)
		require.True(t, ok, "the rejection should log its error")
		require.Contains(t, logged, reason, "the logged error should give the reason")
		require.ErrorContains(t, err, logged, "the returned error should include the logged one")
	}

	// requireKept checks that entry names active as the certificate that
	// remains in use.
	requireKept := func(t *testing.T, entry observer.LoggedEntry, active LoadedCertificate) {
		t.Helper()
		ctx := entry.ContextMap()
		require.Equal(t, active.CertificatePath, ctx["activeCert"])
		require.Equal(t, active.KeyPath, ctx["activeKey"])
		require.NotEqual(t, "N/A", active.Serial())
		require.Equal(t, active.Serial(), ctx["activeCertSerial"])
	}

	t.Run("success is logged once the certificate is in use", func(t *testing.T) {
		ss1 := selfsigned.NewSelfSignedCert(t)
		ss2 := selfsigned.NewSelfSignedCert(t)

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("httpd"),
			WithLogger(zap.New(core)),
			WithServerCertificate(ss1.CertPath, ss1.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()

		entries := loadEntries(t, logs, "httpd.server")
		require.Equal(t, []string{startMsg, endMsg, successMsg}, messages(entries))
		for _, e := range entries {
			require.Equal(t, ss1.CertPath, e.ContextMap()["cert"])
			require.Equal(t, ss1.KeyPath, e.ContextMap()["key"])
		}
		logs.TakeAll()

		apply, err := manager.PrepareReconfigure(WithServerCertificate(ss2.CertPath, ss2.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, apply)
		require.Equal(t, []string{startMsg, endMsg}, messages(loadEntries(t, logs, "httpd.server")),
			"a certificate not yet in use should not be logged as loaded")

		require.NoError(t, apply())
		entries = loadEntries(t, logs, "httpd.server")
		require.Equal(t, []string{startMsg, endMsg, successMsg}, messages(entries))
		for _, e := range entries {
			require.Equal(t, ss2.CertPath, e.ContextMap()["cert"])
			require.Equal(t, ss2.KeyPath, e.ContextMap()["key"])
		}
	})

	t.Run("a certificate that will not load is rejected", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)

		emptyFile, err := os.CreateTemp(t.TempDir(), "badcert-*.pem")
		require.NoError(t, err)
		require.NoError(t, emptyFile.Close())
		emptyPath := emptyFile.Name()

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("httpd"),
			WithLogger(zap.New(core)),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
		logs.TakeAll()

		active := manager.serverCertLoader.LoadedCertificate()
		apply, err := manager.PrepareReconfigure(WithServerCertificate(emptyPath, emptyPath))
		require.ErrorContains(t, err, "failed to find any PEM data")
		require.Nil(t, apply)

		entries := loadEntries(t, logs, "httpd.server")
		require.Equal(t, []string{startMsg, keptMsg, endMsg}, messages(entries))
		requireRejected(t, entries[1], emptyPath, emptyPath, err, "failed to find any PEM data")
		requireKept(t, entries[1], active)
	})

	t.Run("a server certificate that fails a check is rejected", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		clientOnlySS := selfsigned.NewSelfSignedCert(t, selfsigned.WithExtKeyUsage(x509.ExtKeyUsageClientAuth))

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("httpd"),
			WithLogger(zap.New(core)),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
		logs.TakeAll()

		active := manager.serverCertLoader.LoadedCertificate()
		apply, err := manager.PrepareReconfigure(WithServerCertificate(clientOnlySS.CertPath, clientOnlySS.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotServerAuth)
		require.Nil(t, apply)

		entries := loadEntries(t, logs, "httpd.server")
		require.Equal(t, []string{startMsg, keptMsg, endMsg}, messages(entries))
		requireRejected(t, entries[1], clientOnlySS.CertPath, clientOnlySS.KeyPath, err, ErrCertificateNotServerAuth.Error())
		requireKept(t, entries[1], active)
	})

	t.Run("a client certificate that fails a check is rejected", func(t *testing.T) {
		clientSS := selfsigned.NewSelfSignedCert(t)
		serverOnlySS := serverOnlyCert(t)

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("subscriber"),
			WithLogger(zap.New(core)),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
		logs.TakeAll()

		active := manager.clientCertLoader.LoadedCertificate()
		apply, err := manager.PrepareReconfigure(WithClientCertificate(serverOnlySS.CertPath, serverOnlySS.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth)
		require.Nil(t, apply)

		entries := loadEntries(t, logs, "subscriber.client")
		require.Equal(t, []string{startMsg, keptMsg, endMsg}, messages(entries))
		requireRejected(t, entries[1], serverOnlySS.CertPath, serverOnlySS.KeyPath, err, ErrCertificateNotClientAuth.Error())
		requireKept(t, entries[1], active)
	})

	t.Run("a rejected first certificate has none to keep", func(t *testing.T) {
		clientOnlySS := selfsigned.NewSelfSignedCert(t, selfsigned.WithExtKeyUsage(x509.ExtKeyUsageClientAuth))

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("httpd"),
			WithLogger(zap.New(core)),
			WithServerCertificate(clientOnlySS.CertPath, clientOnlySS.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotServerAuth)
		require.Nil(t, manager)

		entries := loadEntries(t, logs, "httpd.server")
		require.Equal(t, []string{startMsg, noneMsg, endMsg}, messages(entries))
		requireRejected(t, entries[1], clientOnlySS.CertPath, clientOnlySS.KeyPath, err, ErrCertificateNotServerAuth.Error())
	})

	t.Run("a certificate abandoned with a rejected one is not logged as loaded", func(t *testing.T) {
		serverSS1 := selfsigned.NewSelfSignedCert(t)
		serverSS2 := selfsigned.NewSelfSignedCert(t)
		clientSS := selfsigned.NewSelfSignedCert(t)
		serverOnlySS := serverOnlyCert(t)

		core, logs := observer.New(zapcore.InfoLevel)
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("meta"),
			WithLogger(zap.New(core)),
			WithServerCertificate(serverSS1.CertPath, serverSS1.KeyPath),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath))
		require.NoError(t, err)
		require.NotNil(t, manager)
		defer th.CheckedClose(t, manager)()
		logs.TakeAll()

		// The new server certificate is acceptable, but the client certificate
		// is not, so neither is used.
		activeServer := manager.serverCertLoader.LoadedCertificate()
		activeClient := manager.clientCertLoader.LoadedCertificate()
		apply, err := manager.PrepareReconfigure(
			WithServerCertificate(serverSS2.CertPath, serverSS2.KeyPath),
			WithClientCertificate(serverOnlySS.CertPath, serverOnlySS.KeyPath))
		require.ErrorIs(t, err, ErrCertificateNotClientAuth)
		require.Nil(t, apply)

		serverEntries := loadEntries(t, logs, "meta.server")
		require.Equal(t, []string{startMsg, endMsg}, messages(serverEntries),
			"a server certificate that was never used should not be logged as loaded")
		require.Equal(t, serverSS2.CertPath, serverEntries[0].ContextMap()["cert"])

		clientEntries := loadEntries(t, logs, "meta.client")
		require.Equal(t, []string{startMsg, keptMsg, endMsg}, messages(clientEntries))
		requireRejected(t, clientEntries[1], serverOnlySS.CertPath, serverOnlySS.KeyPath, err, ErrCertificateNotClientAuth.Error())
		requireKept(t, clientEntries[1], activeClient)

		require.Equal(t, activeServer, manager.serverCertLoader.LoadedCertificate())
		require.Equal(t, activeClient, manager.clientCertLoader.LoadedCertificate())
	})
}

// TestTLSConfigManager_LoggerCarriesUsage covers the manager's logger being
// usable and already carrying the usage, so that code logging through it does
// not have to add the context itself.
func TestTLSConfigManager_LoggerCarriesUsage(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("usage is added once at construction", func(t *testing.T) {
		serverSS := serverOnlyCert(t)

		core, logs := observer.New(zapcore.InfoLevel)

		// A borrowed server certificate without client auth warns, which is a
		// convenient way to see what the manager's logger carries.
		manager, err := NewClientServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithUsage("meta"),
			WithLogger(zap.New(core)),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		entries := logs.FilterMessageSnippet("also being used as the client certificate").TakeAll()
		require.Len(t, entries, 1)

		ctx := entries[0].ContextMap()
		require.Equal(t, "meta", ctx["usage"], "the manager's logger should carry its usage")
		require.Equal(t, serverSS.CertPath, ctx["cert"])
		require.Equal(t, serverSS.KeyPath, ctx["key"])
	})

	t.Run("no logger configured is still usable", func(t *testing.T) {
		serverSS := serverOnlyCert(t)

		// Without WithLogger the manager must still log somewhere rather than
		// panic on a nil logger.
		require.NotPanics(t, func() {
			manager, err := NewClientServerTLSConfigManager(
				monitor,
				WithUseTLS(true),
				WithServerCertificate(serverSS.CertPath, serverSS.KeyPath))
			require.NoError(t, err)
			require.NotNil(t, manager.logger)
			require.NoError(t, manager.Close())
		})
	})
}

// TestTLSConfigManager_TLSConfigFreezesCertificates checks that TLSConfig
// returns a snapshot whose certificates later reconfigurations do not reach,
// while new calls to TLSConfig keep following them.
func TestTLSConfigManager_TLSConfigFreezesCertificates(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	t.Run("server certificate survives reconfigure", func(t *testing.T) {
		ss1 := selfsigned.NewSelfSignedCert(t)
		ss2 := selfsigned.NewSelfSignedCert(t)

		manager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(ss1.CertPath, ss1.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		frozenCert := manager.serverCertLoader.LoadedCertificate().Certificate
		frozen := manager.TLSConfig()
		require.NotNil(t, frozen)

		apply, err := manager.PrepareReconfigure(WithServerCertificate(ss2.CertPath, ss2.KeyPath))
		require.NoError(t, err)
		require.NoError(t, apply())

		cert, err := frozen.GetCertificate(&tls.ClientHelloInfo{})
		require.NoError(t, err)
		require.Same(t, frozenCert, cert)

		cert, err = manager.TLSConfig().GetCertificate(&tls.ClientHelloInfo{})
		require.NoError(t, err)
		require.Same(t, manager.serverCertLoader.LoadedCertificate().Certificate, cert)
		require.NotSame(t, frozenCert, cert, "a new TLSConfig should use the reconfigured certificate")
	})

	t.Run("client certificate survives disabling TLS", func(t *testing.T) {
		clientSS := selfsigned.NewSelfSignedCert(t)

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		frozenCert := manager.clientCertLoader.LoadedCertificate().Certificate
		frozen := manager.TLSConfig()
		require.NotNil(t, frozen)

		apply, err := manager.PrepareReconfigure(WithUseTLS(false))
		require.NoError(t, err)
		require.NoError(t, apply())
		require.Nil(t, manager.TLSConfig())
		require.Nil(t, manager.clientCertLoader.LoadedCertificate().Certificate, "disabling TLS should clear the loader")

		cert, err := frozen.GetClientCertificate(certRequestFrom(t, clientSS))
		require.NoError(t, err)
		require.Same(t, frozenCert, cert)
	})

	t.Run("no client certificate leaves the base config's callback", func(t *testing.T) {
		baseCert := new(tls.Certificate)
		baseConfig := &tls.Config{
			GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
				return baseCert, nil
			},
		}

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithBaseConfig(baseConfig))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		tlsConfig := manager.TLSConfig()
		require.NotNil(t, tlsConfig)
		require.Nil(t, tlsConfig.GetCertificate)
		require.NotNil(t, tlsConfig.GetClientCertificate)
		cert, err := tlsConfig.GetClientCertificate(&tls.CertificateRequestInfo{})
		require.NoError(t, err)
		require.Same(t, baseCert, cert)
	})

	t.Run("frozen client certificate is withheld when the server won't accept it", func(t *testing.T) {
		clientSS := selfsigned.NewSelfSignedCert(t)
		otherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("other", "Other CA"))

		manager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		cert, err := manager.TLSConfig().GetClientCertificate(certRequestFrom(t, otherSS))
		require.NoError(t, err)
		require.NotNil(t, cert)
		require.Empty(t, cert.Certificate)
	})

	// A connection opened before TLS was disabled must still complete its
	// handshake afterwards. A tls.Client connection does not handshake until
	// its first read or write. Before certificates were frozen, that handshake
	// read the client certificate from the loader that disabling TLS had
	// cleared, and failed with ErrCertificateNil. The manager's own dial
	// methods handshake before returning, so this is reached by a caller that
	// wraps its own connection using TLSConfig.
	t.Run("deferred mTLS handshake completes after TLS is disabled", func(t *testing.T) {
		serverSS := selfsigned.NewSelfSignedCert(t)
		clientSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("client_org", "Client CA"))

		serverManager, err := NewServerTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithServerCertificate(serverSS.CertPath, serverSS.KeyPath),
			WithClientCA(&CAConfig{Paths: []string{clientSS.CACertPath}}),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, serverManager)()

		listener, err := serverManager.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer th.CheckedClose(t, listener)()

		testData := []byte("hello")
		serverDone := make(chan error, 1)
		go simpleEchoServer(serverDone, listener, len(testData))

		clientManager, err := NewClientTLSConfigManager(
			monitor,
			WithUseTLS(true),
			WithClientCertificate(clientSS.CertPath, clientSS.KeyPath),
			WithAllowInsecure(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, clientManager)()

		frozen := clientManager.TLSConfig()
		require.NotNil(t, frozen)

		rawConn, err := net.Dial("tcp", listener.Addr().String())
		require.NoError(t, err)
		conn := tls.Client(rawConn, frozen)
		defer th.CheckedClose(t, conn)()
		require.False(t, conn.ConnectionState().HandshakeComplete, "the handshake should wait for the first write")

		apply, err := clientManager.PrepareReconfigure(WithUseTLS(false))
		require.NoError(t, err)
		require.NoError(t, apply())
		require.Nil(t, clientManager.TLSConfig())
		require.Nil(t, clientManager.clientCertLoader.LoadedCertificate().Certificate, "disabling TLS should clear the loader")

		// The write triggers the handshake. The server requires and verifies a
		// client certificate, so the echo below only arrives if the frozen
		// client certificate was presented.
		n, err := conn.Write(testData)
		require.NoError(t, err)
		require.Equal(t, len(testData), n)
		requireHandshakeComplete(t, conn)
		buf := make([]byte, len(testData))
		n, err = io.ReadFull(conn, buf)
		require.NoError(t, err)
		require.Equal(t, len(buf), n)
		require.Equal(t, testData, buf)

		require.NoError(t, <-serverDone)
	})
}

// TestTLSConfigManager_TLSConfigConsistentDuringReload checks that TLSConfig
// never returns a configuration mixing two reloads, while reconfigurations
// alternate between two generations of certificates and CAs.
//
// Each generation pairs a server certificate with the root CA that signed it and
// a client certificate with the client CA that signed it. A configuration from
// one generation holding a certificate from the other fails to verify: a server
// certificate that does not chain to RootCAs means a certificate was swapped
// without its tls.Config, and a client certificate that does not chain to
// ClientCAs means a partial reload, where one loader had been reloaded and the
// other had not.
func TestTLSConfigManager_TLSConfigConsistentDuringReload(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	type generation struct {
		server, client *selfsigned.Cert
	}
	newGeneration := func(name string) generation {
		return generation{
			server: selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject(name+"_server", name+" Server CA")),
			client: selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject(name+"_client", name+" Client CA")),
		}
	}
	generations := []generation{newGeneration("gen0"), newGeneration("gen1")}

	opts := func(g generation) []TLSConfigManagerOpt {
		return []TLSConfigManagerOpt{
			WithUseTLS(true),
			WithServerCertificate(g.server.CertPath, g.server.KeyPath),
			WithClientCertificate(g.client.CertPath, g.client.KeyPath),
			WithRootCA(&CAConfig{Paths: []string{g.server.CACertPath}}),
			WithClientCA(&CAConfig{Paths: []string{g.client.CACertPath}}),
		}
	}

	manager, err := NewClientServerTLSConfigManager(monitor, opts(generations[0])...)
	require.NoError(t, err)
	defer th.CheckedClose(t, manager)()

	verifies := func(cert *tls.Certificate, roots *x509.CertPool) error {
		if cert == nil || len(cert.Certificate) == 0 {
			return errors.New("no certificate")
		}
		leaf, err := x509.ParseCertificate(cert.Certificate[0])
		if err != nil {
			return err
		}
		chains, err := leaf.Verify(x509.VerifyOptions{Roots: roots, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageAny}})
		if err != nil {
			return err
		}
		// Each leaf is signed directly by its generation's CA, so there is
		// exactly one chain: the leaf and that CA.
		if len(chains) != 1 || len(chains[0]) != 2 {
			return fmt.Errorf("expected one chain of two certificates, got %d chains", len(chains))
		}
		return nil
	}

	// checkConsistent reports the first inconsistent configuration TLSConfig
	// returns. It runs off the test goroutine, so it returns an error rather
	// than failing the test itself.
	checkConsistent := func() error {
		tlsConfig := manager.TLSConfig()
		if tlsConfig == nil {
			return errors.New("TLSConfig returned nil")
		}
		serverCert, err := tlsConfig.GetCertificate(&tls.ClientHelloInfo{})
		if err != nil {
			return fmt.Errorf("GetCertificate: %w", err)
		}
		if err := verifies(serverCert, tlsConfig.RootCAs); err != nil {
			return fmt.Errorf("server certificate does not match RootCAs: %w", err)
		}
		// No AcceptableCAs, so the server accepts any certificate and the
		// client always offers its own.
		clientCert, err := tlsConfig.GetClientCertificate(&tls.CertificateRequestInfo{
			SignatureSchemes: []tls.SignatureScheme{tls.PKCS1WithSHA256},
		})
		if err != nil {
			return fmt.Errorf("GetClientCertificate: %w", err)
		}
		if err := verifies(clientCert, tlsConfig.ClientCAs); err != nil {
			return fmt.Errorf("client certificate does not match ClientCAs: %w", err)
		}
		return nil
	}

	stop := make(chan struct{})
	stopReader := sync.OnceFunc(func() { close(stop) })
	readerDone := make(chan error, 1)
	readerExited := make(chan struct{})
	// Stop the reader and wait for it even when a require below fails, so it
	// does not keep running against a closed manager.
	defer func() {
		stopReader()
		<-readerExited
	}()
	go func() {
		defer close(readerExited)
		for {
			select {
			case <-stop:
				readerDone <- nil
				return
			default:
			}
			if err := checkConsistent(); err != nil {
				readerDone <- err
				return
			}
		}
	}()

	const reloads = 100
	for i := 1; i <= reloads; i++ {
		apply, err := manager.PrepareReconfigure(opts(generations[i%len(generations)])...)
		require.NoError(t, err)
		require.NoError(t, apply())
	}
	stopReader()
	require.NoError(t, <-readerDone)

	// The reader may have been starved; check the settled state as well.
	require.NoError(t, checkConsistent())
}
