package httpd_test

import (
	"crypto/tls"
	"fmt"
	"io"
	"io/fs"
	"math/big"
	"net"
	"net/http"
	"os"
	"testing"

	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/influxdata/influxdb/pkg/testing/selfsigned"
	"github.com/influxdata/influxdb/pkg/tlsconfig"
	"github.com/influxdata/influxdb/services/httpd"
	"github.com/influxdata/influxdb/toml"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

func TestService_VerifyReloadedConfig(t *testing.T) {
	certMonitor := tlsconfig.NewTLSCertMonitor()
	require.NoError(t, certMonitor.Open())
	defer th.CheckedClose(t, certMonitor)()

	t.Run("reload before Open returns error", func(t *testing.T) {
		// Without Open there is no TLS manager to reconfigure.
		s := httpd.NewService(httpd.Config{HTTPSEnabled: false}, certMonitor)
		s.WithLogger(zap.NewNop())

		applyFunc, err := s.PrepareReloadConfig(httpd.Config{HTTPSEnabled: false})
		require.EqualError(t, err, "httpd: no TLS manager available")
		require.Nil(t, applyFunc)
	})

	t.Run("HTTPS disabled, no change", func(t *testing.T) {
		s := openService(t, httpd.Config{
			BindAddress:  "localhost:",
			HTTPSEnabled: false,
		})
		requirePlaintextPing(t, s.Addr())

		applyFunc, err := s.PrepareReloadConfig(httpd.Config{HTTPSEnabled: false})
		require.NoError(t, err)
		require.NotNil(t, applyFunc, "apply function should be returned for successful verification")
		require.NoError(t, applyFunc())

		requirePlaintextPing(t, s.Addr())
	})

	t.Run("HTTPS enabled to disabled", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		s := openService(t, httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
		})
		requireServingCertSerial(t, s, loadCertSerial(t, ss.CertPath, ss.KeyPath))
		requirePlaintextRejected(t, s.Addr())

		applyFunc, err := s.PrepareReloadConfig(httpd.Config{HTTPSEnabled: false})
		require.NoError(t, err)
		require.NotNil(t, applyFunc, "apply function should be returned for successful verification")

		// Preparing only validates.
		requireServingCertSerial(t, s, loadCertSerial(t, ss.CertPath, ss.KeyPath))

		require.NoError(t, applyFunc())

		// The listener was not rebound, but new connections are now plaintext.
		requirePlaintextPing(t, s.Addr())
	})

	t.Run("HTTPS disabled to enabled", func(t *testing.T) {
		s := openService(t, httpd.Config{
			BindAddress:  "localhost:",
			HTTPSEnabled: false,
		})
		requirePlaintextPing(t, s.Addr())

		ss := selfsigned.NewSelfSignedCert(t)
		applyFunc, err := s.PrepareReloadConfig(httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
		})
		require.NoError(t, err)
		require.NotNil(t, applyFunc, "apply function should be returned for successful verification")

		// Preparing only validates.
		requirePlaintextPing(t, s.Addr())

		require.NoError(t, applyFunc())

		// The listener was not rebound, but new connections now require TLS.
		requireServingCertSerial(t, s, loadCertSerial(t, ss.CertPath, ss.KeyPath))
		requirePlaintextRejected(t, s.Addr())
	})

	t.Run("HTTPS disabled to enabled without certificate returns error", func(t *testing.T) {
		s := openService(t, httpd.Config{
			BindAddress:  "localhost:",
			HTTPSEnabled: false,
		})

		applyFunc, err := s.PrepareReloadConfig(httpd.Config{HTTPSEnabled: true})
		require.ErrorIs(t, err, tlsconfig.ErrCertificateEmpty)
		require.Nil(t, applyFunc)

		// A failed reload leaves the listener serving plaintext.
		requirePlaintextPing(t, s.Addr())
	})

	t.Run("HTTPS enabled, valid certificate reload", func(t *testing.T) {
		// Create initial certificates
		ss1 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("initial.example.com"))

		// Create service with HTTPS enabled
		config := httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: ss1.CertPath,
			HTTPSPrivateKey:  ss1.KeyPath,
			TLS:              new(tls.Config),
		}
		s := httpd.NewService(config, certMonitor)
		s.WithLogger(zap.NewNop())

		// Open service to initialize certLoader
		require.NoError(t, s.Open())
		defer th.CheckedClose(t, s)()

		// Get the initial certificate serial number for comparison
		initialCert, err := tlsconfig.LoadCertificate(ss1.CertPath, ss1.KeyPath)
		require.NoError(t, err)
		initialSerial := initialCert.Leaf.SerialNumber

		// Verify the certificate is in use.
		{
			transport := &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			}
			client := http.Client{Transport: transport}
			pingURI := fmt.Sprintf("https://%s/ping", s.Addr())
			resp, err := client.Get(pingURI)
			require.NoError(t, err)
			require.NotNil(t, resp.TLS)
			require.NotEmpty(t, resp.TLS.PeerCertificates)
			require.Equal(t, initialSerial, resp.TLS.PeerCertificates[0].SerialNumber)
		}

		// Create new certificates for reload
		ss2 := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("reloaded.example.com"))

		// Get the new certificate serial number
		newCert, err := tlsconfig.LoadCertificate(ss2.CertPath, ss2.KeyPath)
		require.NoError(t, err)
		newSerial := newCert.Leaf.SerialNumber
		require.NotEqual(t, initialSerial, newSerial, "test setup: certificates should have different serials")

		// Verify reload with new certificate paths
		newConfig := httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: ss2.CertPath,
			HTTPSPrivateKey:  ss2.KeyPath,
		}
		applyFunc, err := s.PrepareReloadConfig(newConfig)
		require.NoError(t, err)
		require.NotNil(t, applyFunc, "apply function should be returned for successful verification")

		// Apply the certificate reload
		require.NoError(t, applyFunc())

		// Verify the new certificate is in use.
		{
			transport := &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			}
			client := http.Client{Transport: transport}
			pingURI := fmt.Sprintf("https://%s/ping", s.Addr())
			resp, err := client.Get(pingURI)
			require.NoError(t, err)
			require.NotNil(t, resp.TLS)
			require.NotEmpty(t, resp.TLS.PeerCertificates)
			require.Equal(t, newSerial, resp.TLS.PeerCertificates[0].SerialNumber)
		}
	})

	t.Run("HTTPS enabled, VerifyLoad fails", func(t *testing.T) {
		// Create initial certificates
		ss := selfsigned.NewSelfSignedCert(t)

		// Create service with HTTPS enabled
		config := httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
		}
		s := httpd.NewService(config, certMonitor)
		s.WithLogger(zap.NewNop())

		// Open service to initialize certLoader
		require.NoError(t, s.Open())
		defer th.CheckedClose(t, s)()

		// Try to verify reload with non-existent certificate (one example of VerifyLoad failure)
		newConfig := httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: "/nonexistent/path/cert.pem",
			HTTPSPrivateKey:  "/nonexistent/path/key.pem",
		}
		applyFunc, err := s.PrepareReloadConfig(newConfig)
		require.ErrorContains(t, err, "error reloading TLS configuration")
		require.ErrorContains(t, err, "/nonexistent/path/cert.pem", "the error should name the path that failed")
		require.Nil(t, applyFunc)
	})

	t.Run("HTTPS enabled, no certificate change (same paths)", func(t *testing.T) {
		// Create initial certificates
		ss := selfsigned.NewSelfSignedCert(t)

		// Create service with HTTPS enabled
		config := httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
			TLS:              new(tls.Config),
		}
		s := httpd.NewService(config, certMonitor)
		s.WithLogger(zap.NewNop())

		// Open service to initialize certLoader
		require.NoError(t, s.Open())
		defer th.CheckedClose(t, s)()

		// Get the certificate serial number
		cert, err := tlsconfig.LoadCertificate(ss.CertPath, ss.KeyPath)
		require.NoError(t, err)
		expectedSerial := cert.Leaf.SerialNumber

		// Verify the certificate is in use.
		{
			transport := &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			}
			client := http.Client{Transport: transport}
			pingURI := fmt.Sprintf("https://%s/ping", s.Addr())
			resp, err := client.Get(pingURI)
			require.NoError(t, err)
			require.NotNil(t, resp.TLS)
			require.NotEmpty(t, resp.TLS.PeerCertificates)
			require.Equal(t, expectedSerial, resp.TLS.PeerCertificates[0].SerialNumber)
		}

		// Verify reload with same certificate paths (common case for reloading updated files)
		newConfig := httpd.Config{
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
		}
		applyFunc, err := s.PrepareReloadConfig(newConfig)
		require.NoError(t, err)
		require.NotNil(t, applyFunc, "apply function should be returned even for same paths")

		// Apply should succeed
		require.NoError(t, applyFunc())

		// Verify the certificate is loaded correctly
		{
			transport := &http.Transport{
				TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
			}
			client := http.Client{Transport: transport}
			pingURI := fmt.Sprintf("https://%s/ping", s.Addr())
			resp, err := client.Get(pingURI)
			require.NoError(t, err)
			require.NotNil(t, resp.TLS)
			require.NotEmpty(t, resp.TLS.PeerCertificates)
			require.Equal(t, expectedSerial, resp.TLS.PeerCertificates[0].SerialNumber)
		}
	})
}

// TestService_Diagnostics_Reload checks that the service's diagnostics report
// the configuration it is running with: TLS settings changed by a successful
// reload, and the original value of everything else.
func TestService_Diagnostics_Reload(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)
	httpsOff := httpd.Config{
		Enabled:      true,
		BindAddress:  "localhost:",
		HTTPSEnabled: false,
	}
	httpsOn := httpsOff
	httpsOn.HTTPSEnabled = true
	httpsOn.HTTPSCertificate = ss.CertPath
	httpsOn.HTTPSPrivateKey = ss.KeyPath

	// diagnostics returns the service's diagnostics row keyed by column.
	diagnostics := func(t *testing.T, s *httpd.Service) map[string]any {
		t.Helper()
		d, err := s.Diagnostics()
		require.NoError(t, err)
		require.NotNil(t, d)
		require.Len(t, d.Rows, 1)
		require.Len(t, d.Rows[0], len(d.Columns))
		row := make(map[string]any, len(d.Columns))
		for i, col := range d.Columns {
			row[col] = d.Rows[0][i]
		}
		return row
	}

	reload := func(t *testing.T, s *httpd.Service, c httpd.Config) {
		t.Helper()
		apply, err := s.PrepareReloadConfig(c)
		require.NoError(t, err)
		require.NotNil(t, apply)
		require.NoError(t, apply())
	}

	t.Run("before Open reports the config", func(t *testing.T) {
		certMonitor := tlsconfig.NewTLSCertMonitor()
		require.NoError(t, certMonitor.Open())
		defer th.CheckedClose(t, certMonitor)()

		s := httpd.NewService(httpsOn, certMonitor)
		row := diagnostics(t, s)
		require.Equal(t, true, row["https-enabled"])
		// Only the TLS manager knows these, and Open creates it.
		require.NotContains(t, row, "https-certificate")
		require.NotContains(t, row, "https-certificate-serial")
	})

	t.Run("reload updates TLS settings", func(t *testing.T) {
		s := openService(t, httpsOff)
		before := diagnostics(t, s)
		require.Equal(t, false, before["https-enabled"])
		require.Equal(t, false, before["https-insecure-certificate"])
		require.Equal(t, false, before["https-ignore-sanity-checks"])
		// Settings that describe TLS in use are empty while TLS is off.
		require.Equal(t, "", before["https-client-auth-type"])
		require.Equal(t, "", before["https-client-ca-paths"])
		require.Equal(t, false, before["https-client-ca-include-system"])
		require.Equal(t, "", before["https-certificate"])
		require.Equal(t, "", before["https-certificate-serial"])

		reloaded := httpsOn
		reloaded.HTTPSInsecureCertificate = true
		reloaded.HTTPSIgnoreSanityChecks = true
		reload(t, s, reloaded)

		after := diagnostics(t, s)
		require.Equal(t, true, after["https-enabled"])
		require.Equal(t, true, after["https-insecure-certificate"])
		require.Equal(t, true, after["https-ignore-sanity-checks"])
		require.Equal(t, tls.NoClientCert.String(), after["https-client-auth-type"])
		// Clients are not verified, so no client CA is in effect.
		require.Equal(t, "", after["https-client-ca-paths"])
		require.Equal(t, false, after["https-client-ca-include-system"])
		require.Equal(t, ss.CertPath, after["https-certificate"])
		require.Equal(t, loadCertSerial(t, ss.CertPath, ss.KeyPath).String(), after["https-certificate-serial"])

		reload(t, s, httpsOff)
		require.Equal(t, before, diagnostics(t, s))
	})

	t.Run("client authentication and certificate", func(t *testing.T) {
		auth := toml.TlsClientAuthType(tls.RequireAndVerifyClientCert)
		mtls := httpsOn
		mtls.HTTPSClientAuthType = &auth
		mtls.HTTPSClientCA = &tlsconfig.CAConfig{Paths: []string{ss.CACertPath}}

		s := openService(t, mtls)
		row := diagnostics(t, s)
		require.Equal(t, tls.RequireAndVerifyClientCert.String(), row["https-client-auth-type"])
		require.Equal(t, ss.CACertPath, row["https-client-ca-paths"])
		require.Equal(t, false, row["https-client-ca-include-system"])
		require.Equal(t, ss.CertPath, row["https-certificate"])
		require.Equal(t, loadCertSerial(t, ss.CertPath, ss.KeyPath).String(), row["https-certificate-serial"])

		// A reload to another certificate reports it.
		ssB := selfsigned.NewSelfSignedCert(t)
		reloaded := mtls
		reloaded.HTTPSCertificate = ssB.CertPath
		reloaded.HTTPSPrivateKey = ssB.KeyPath
		reload(t, s, reloaded)

		row = diagnostics(t, s)
		require.Equal(t, ssB.CertPath, row["https-certificate"])
		require.Equal(t, loadCertSerial(t, ssB.CertPath, ssB.KeyPath).String(), row["https-certificate-serial"])
		require.Equal(t, tls.RequireAndVerifyClientCert.String(), row["https-client-auth-type"])
	})

	t.Run("reload keeps settings that do not reload", func(t *testing.T) {
		s := openService(t, httpsOff)
		before := diagnostics(t, s)

		// Only TLS settings reload. The rest keep the values the service was
		// created with, which are the ones actually in effect.
		reloaded := httpsOff
		reloaded.BindAddress = "localhost:9999"
		reloaded.MaxRowLimit = 42
		reloaded.MaxConnectionLimit = 7
		reloaded.AccessLogPath = "/tmp/access.log"
		reloaded.FluxEnabled = true
		reload(t, s, reloaded)

		require.Equal(t, before, diagnostics(t, s))
	})

	t.Run("failed reload leaves settings unchanged", func(t *testing.T) {
		s := openService(t, httpsOff)
		before := diagnostics(t, s)

		bad := httpsOn
		bad.HTTPSCertificate = "/nonexistent/cert.pem"
		bad.HTTPSPrivateKey = "/nonexistent/key.pem"
		apply, err := s.PrepareReloadConfig(bad)
		require.ErrorIs(t, err, fs.ErrNotExist)
		require.Nil(t, apply)

		require.Equal(t, before, diagnostics(t, s))
	})

	t.Run("disabled service reports only enabled", func(t *testing.T) {
		certMonitor := tlsconfig.NewTLSCertMonitor()
		require.NoError(t, certMonitor.Open())
		defer th.CheckedClose(t, certMonitor)()

		disabled := httpsOn
		disabled.Enabled = false
		d, err := httpd.NewService(disabled, certMonitor).Diagnostics()
		require.NoError(t, err)
		require.Equal(t, []string{"enabled"}, d.Columns)
		require.Equal(t, [][]any{{false}}, d.Rows)
	})
}

// TestService_Open_ClientCertAuth verifies that, when configured with a client
// auth type and a client CA, the httpd service enforces mutual TLS: a client
// presenting a certificate signed by the configured CA is authenticated, while
// a client that presents no certificate or an untrusted one is rejected during
// the TLS handshake.
func TestService_Open_ClientCertAuth(t *testing.T) {
	// serverSS is the server's HTTPS certificate; clientSS provides the client
	// certificate and the CA (clientSS.CACertPath) the server is told to trust
	// for client authentication.
	serverSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithDNSName("localhost"))
	clientSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("client", "Client CA"))

	certMonitor := tlsconfig.NewTLSCertMonitor()
	require.NoError(t, certMonitor.Open())
	defer th.CheckedClose(t, certMonitor)()

	authType := toml.TlsClientAuthType(tls.RequireAndVerifyClientCert)
	s := httpd.NewService(httpd.Config{
		BindAddress:         "localhost:",
		HTTPSEnabled:        true,
		HTTPSCertificate:    serverSS.CertPath,
		HTTPSPrivateKey:     serverSS.KeyPath,
		HTTPSClientAuthType: &authType,
		HTTPSClientCA:       &tlsconfig.CAConfig{Paths: []string{clientSS.CACertPath}},
		TLS:                 new(tls.Config),
	}, certMonitor)
	s.WithLogger(zap.NewNop())
	require.NoError(t, s.Open())
	defer th.CheckedClose(t, s)()

	pingURI := fmt.Sprintf("https://%s/ping", s.Addr())

	t.Run("client with trusted certificate is authenticated", func(t *testing.T) {
		// Present the client certificate; skip server-cert verification so the
		// test isolates client authentication.
		client := http.Client{Transport: &http.Transport{
			TLSClientConfig: clientSS.ClientTLSConfig(t, true, true),
		}}
		resp, err := client.Get(pingURI)
		require.NoError(t, err)
		defer th.CheckedClose(t, resp.Body)()
		require.NotNil(t, resp.TLS)
		require.NotEmpty(t, resp.TLS.PeerCertificates, "handshake should have completed with the server cert")
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
	})

	t.Run("client without certificate is rejected", func(t *testing.T) {
		// No client certificate presented.
		client := http.Client{Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
		}}
		resp, err := client.Get(pingURI)
		if resp != nil {
			// Defer close so we get the important assertions before this.
			defer th.CheckedClose(t, resp.Body)()
		}
		require.Error(t, err, "server should reject a client without a certificate")
		require.ErrorContains(t, err, "certificate required")
	})

	t.Run("client with untrusted certificate is rejected", func(t *testing.T) {
		// Certificate signed by a CA the server does not trust for clients.
		otherSS := selfsigned.NewSelfSignedCert(t, selfsigned.WithCASubject("other", "Other CA"))
		client := http.Client{Transport: &http.Transport{
			TLSClientConfig: otherSS.ClientTLSConfig(t, true, true),
		}}
		resp, err := client.Get(pingURI)
		if resp != nil {
			// Defer close so we get the important assertions before this.
			defer th.CheckedClose(t, resp.Body)()
		}
		require.Error(t, err, "server should reject a client with an untrusted certificate")
	})
}

// openService creates, opens, and registers cleanup for an httpd.Service.
func openService(t *testing.T, config httpd.Config) *httpd.Service {
	t.Helper()

	certMonitor := tlsconfig.NewTLSCertMonitor()
	require.NoError(t, certMonitor.Open())
	t.Cleanup(th.CheckedClose(t, certMonitor))

	s := httpd.NewService(config, certMonitor)
	s.WithLogger(zap.NewNop())
	require.NoError(t, s.Open())
	t.Cleanup(th.CheckedClose(t, s))
	return s
}

// insecureHTTPSClient returns an *http.Client that skips TLS certificate verification.
func insecureHTTPSClient() *http.Client {
	return &http.Client{Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true},
	}}
}

// pingHTTPS performs a GET /ping over HTTPS using the given client and returns the response.
func pingHTTPS(t *testing.T, addr net.Addr, client *http.Client) *http.Response {
	t.Helper()
	resp, err := client.Get(fmt.Sprintf("https://%s/ping", addr))
	require.NoError(t, err)
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// plaintextClient returns an *http.Client that opens a new connection for every
// request, so each request sees the listener's current TLS setting.
func plaintextClient() *http.Client {
	return &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
}

// requirePlaintextPing verifies the service answers GET /ping over plaintext HTTP.
func requirePlaintextPing(t *testing.T, addr net.Addr) {
	t.Helper()
	resp, err := plaintextClient().Get(fmt.Sprintf("http://%s/ping", addr))
	require.NoError(t, err)
	require.NotNil(t, resp)
	defer th.CheckedClose(t, resp.Body)()
	require.Equal(t, http.StatusNoContent, resp.StatusCode)
	require.Nil(t, resp.TLS)
}

// requirePlaintextRejected verifies the service refuses a plaintext HTTP request
// because it is serving TLS.
func requirePlaintextRejected(t *testing.T, addr net.Addr) {
	t.Helper()
	resp, err := plaintextClient().Get(fmt.Sprintf("http://%s/ping", addr))
	require.NoError(t, err, "a TLS server answers a plaintext request with a 400")
	require.NotNil(t, resp)
	defer th.CheckedClose(t, resp.Body)()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "Client sent an HTTP request to an HTTPS server.\n", string(body))
}

// requireServingCertSerial verifies the service is serving TLS with the expected certificate serial.
func requireServingCertSerial(t *testing.T, s *httpd.Service, expectedSerial *big.Int) {
	t.Helper()
	resp := pingHTTPS(t, s.Addr(), insecureHTTPSClient())
	require.NotNil(t, resp.TLS)
	require.NotEmpty(t, resp.TLS.PeerCertificates)
	require.Equal(t, expectedSerial, resp.TLS.PeerCertificates[0].SerialNumber)
}

// loadCertSerial loads a certificate and returns its serial number.
func loadCertSerial(t *testing.T, certPath, keyPath string) *big.Int {
	t.Helper()
	cert, err := tlsconfig.LoadCertificate(certPath, keyPath)
	require.NoError(t, err)
	return cert.Leaf.SerialNumber
}

// TestService_Open_TLSConfigManager verifies that the TLSConfigManager created
// in Service.Open is configured properly based on the Service's configuration.
func TestService_Open_TLSConfigManager(t *testing.T) {
	certMonitor := tlsconfig.NewTLSCertMonitor()
	require.NoError(t, certMonitor.Open())
	defer th.CheckedClose(t, certMonitor)()

	t.Run("HTTPS disabled creates non-TLS listener", func(t *testing.T) {
		s := openService(t, httpd.Config{
			BindAddress:  "localhost:",
			HTTPSEnabled: false,
		})

		resp, err := http.Get(fmt.Sprintf("http://%s/ping", s.Addr()))
		require.NoError(t, err)
		// Defer close so it doesn't mask the more important assertions,
		defer th.CheckedClose(t, resp.Body)()
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.Nil(t, resp.TLS)
	})

	t.Run("HTTPS enabled creates TLS listener with correct certificate", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		s := openService(t, httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
		})

		requireServingCertSerial(t, s, loadCertSerial(t, ss.CertPath, ss.KeyPath))
	})

	t.Run("HTTPS enabled with missing certificate fails Open", func(t *testing.T) {
		s := httpd.NewService(httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: "/nonexistent/cert.pem",
			HTTPSPrivateKey:  "/nonexistent/key.pem",
		}, certMonitor)
		s.WithLogger(zap.NewNop())

		err := s.Open()
		require.Error(t, err)
		require.ErrorContains(t, err, "error creating TLS manager")
	})

	t.Run("HTTPS enabled applies base TLS config MinVersion", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		s := openService(t, httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  ss.KeyPath,
			TLS:              &tls.Config{MinVersion: tls.VersionTLS13},
		})

		pingURI := fmt.Sprintf("https://%s/ping", s.Addr())

		// A client restricted to TLS 1.2 should fail the handshake.
		tls12Client := &http.Client{Transport: &http.Transport{
			TLSClientConfig: &tls.Config{
				InsecureSkipVerify: true,
				MinVersion:         tls.VersionTLS12,
				MaxVersion:         tls.VersionTLS12,
			},
		}}
		_, err := tls12Client.Get(pingURI)
		require.Error(t, err, "TLS 1.2 client should be rejected when server requires TLS 1.3")

		// A client using TLS 1.3 should succeed.
		resp := pingHTTPS(t, s.Addr(), insecureHTTPSClient())
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.Equal(t, uint16(tls.VersionTLS13), resp.TLS.Version)
	})

	t.Run("insecureCert=false rejects permissive key file permissions", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		require.NoError(t, os.Chmod(ss.KeyPath, 0644))

		s := httpd.NewService(httpd.Config{
			BindAddress:              "localhost:",
			HTTPSEnabled:             true,
			HTTPSCertificate:         ss.CertPath,
			HTTPSPrivateKey:          ss.KeyPath,
			HTTPSInsecureCertificate: false,
		}, certMonitor)
		s.WithLogger(zap.NewNop())

		err := s.Open()
		require.Error(t, err, "Open should fail when key file permissions are too permissive")
		require.ErrorContains(t, err, "error creating TLS manager")
	})

	t.Run("insecureCert=true allows permissive key file permissions", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t)
		require.NoError(t, os.Chmod(ss.KeyPath, 0644))

		s := openService(t, httpd.Config{
			BindAddress:              "localhost:",
			HTTPSEnabled:             true,
			HTTPSCertificate:         ss.CertPath,
			HTTPSPrivateKey:          ss.KeyPath,
			HTTPSInsecureCertificate: true,
		})

		resp := pingHTTPS(t, s.Addr(), insecureHTTPSClient())
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.NotNil(t, resp.TLS)
	})

	t.Run("HTTPS enabled with combined cert and key file", func(t *testing.T) {
		ss := selfsigned.NewSelfSignedCert(t, selfsigned.WithCombinedFile())
		s := openService(t, httpd.Config{
			BindAddress:      "localhost:",
			HTTPSEnabled:     true,
			HTTPSCertificate: ss.CertPath,
			HTTPSPrivateKey:  "",
		})

		resp := pingHTTPS(t, s.Addr(), insecureHTTPSClient())
		require.Equal(t, http.StatusNoContent, resp.StatusCode)
		require.NotNil(t, resp.TLS)
		require.NotEmpty(t, resp.TLS.PeerCertificates)
	})
}
