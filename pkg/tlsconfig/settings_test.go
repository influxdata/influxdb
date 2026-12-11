package tlsconfig

import (
	"crypto/tls"
	"crypto/x509"
	"testing"

	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/influxdata/influxdb/pkg/testing/selfsigned"
	"github.com/stretchr/testify/require"
)

func TestTLSConfigManager_Settings(t *testing.T) {
	monitor := newTestCertMonitor(t)
	defer th.CheckedClose(t, monitor)()

	ss := selfsigned.NewSelfSignedCert(t)
	ssID := CertificateID{Path: ss.CertPath, Serial: mustLoadSerial(t, ss)}

	t.Run("disabled manager", func(t *testing.T) {
		require.Equal(t, Settings{}, NewDisabledTLSConfigManager().Settings())
	})

	t.Run("server", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}),
			WithIgnoreSanityChecks(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{
			UseTLS:             true,
			IgnoreSanityChecks: true,
			ClientAuth:         tls.RequireAndVerifyClientCert,
			ClientCA:           &CAConfig{Paths: []string{ss.CACertPath}},
			ServerCertificate:  ssID,
		}, manager.Settings())
	})

	t.Run("server without client CA verifies against system roots", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{
			UseTLS:            true,
			ClientAuth:        tls.RequireAndVerifyClientCert,
			ClientCA:          &CAConfig{IncludeSystem: true},
			ServerCertificate: ssID,
		}, manager.Settings())
	})

	t.Run("server with client CA pool from base config", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithBaseConfig(&tls.Config{ClientCAs: x509.NewCertPool()}),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Nil(t, manager.Settings().ClientCA)
	})

	t.Run("server reports client CA only when it verifies clients", func(t *testing.T) {
		clientCA := &CAConfig{Paths: []string{ss.CACertPath}}
		for _, tc := range []struct {
			auth     tls.ClientAuthType
			expected *CAConfig
		}{
			{auth: tls.NoClientCert, expected: nil},
			{auth: tls.RequestClientCert, expected: nil},
			{auth: tls.RequireAnyClientCert, expected: nil},
			{auth: tls.VerifyClientCertIfGiven, expected: clientCA},
			{auth: tls.RequireAndVerifyClientCert, expected: clientCA},
		} {
			t.Run(tc.auth.String(), func(t *testing.T) {
				manager, err := NewServerTLSConfigManager(monitor,
					WithUseTLS(true),
					WithServerCertificate(ss.CertPath, ss.KeyPath),
					WithClientAuth(tc.auth),
					WithClientCA(clientCA))
				require.NoError(t, err)
				defer th.CheckedClose(t, manager)()

				s := manager.Settings()
				require.Equal(t, tc.auth, s.ClientAuth)
				require.Equal(t, tc.expected, s.ClientCA)
			})
		}
	})

	t.Run("client", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(monitor,
			WithUseTLS(true),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}, IncludeSystem: true}),
			WithClientCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{
			UseTLS:            true,
			RootCA:            &CAConfig{Paths: []string{ss.CACertPath}, IncludeSystem: true},
			ClientCertificate: ssID,
		}, manager.Settings())
	})

	t.Run("client that allows insecure reports no root CA", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(monitor,
			WithUseTLS(true),
			WithAllowInsecure(true),
			WithRootCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{UseTLS: true, AllowInsecure: true}, manager.Settings())
	})

	t.Run("client without certificate", func(t *testing.T) {
		manager, err := NewClientTLSConfigManager(monitor, WithUseTLS(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{
			UseTLS: true,
			RootCA: &CAConfig{IncludeSystem: true},
		}, manager.Settings())
	})

	t.Run("client and server reports the server certificate for both", func(t *testing.T) {
		// With no client certificate configured, the server's is presented as
		// the client certificate too.
		manager, err := NewClientServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		s := manager.Settings()
		require.Equal(t, ssID, s.ServerCertificate)
		require.Equal(t, ssID, s.ClientCertificate)
	})

	t.Run("TLS off reports only the first three fields", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(false),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithIgnoreFilePermissions(true))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		require.Equal(t, Settings{IgnoreFilePermissions: true}, manager.Settings())
	})

	t.Run("reconfigure", func(t *testing.T) {
		ssB := selfsigned.NewSelfSignedCert(t)
		ssBID := CertificateID{Path: ssB.CertPath, Serial: mustLoadSerial(t, ssB)}
		require.NotEqual(t, ssID, ssBID, "test setup: certificates should differ")

		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()
		require.Equal(t, ssID, manager.Settings().ServerCertificate)

		mustReconfigure(t, manager, WithServerCertificate(ssB.CertPath, ssB.KeyPath))
		require.Equal(t, ssBID, manager.Settings().ServerCertificate)

		mustReconfigure(t, manager, WithUseTLS(false))
		require.Equal(t, Settings{}, manager.Settings())

		mustReconfigure(t, manager, WithUseTLS(true), WithClientAuth(tls.VerifyClientCertIfGiven))
		s := manager.Settings()
		require.True(t, s.UseTLS)
		require.Equal(t, tls.VerifyClientCertIfGiven, s.ClientAuth)
		require.Equal(t, ssBID, s.ServerCertificate)
	})

	t.Run("returns a copy of the CA configuration", func(t *testing.T) {
		manager, err := NewServerTLSConfigManager(monitor,
			WithUseTLS(true),
			WithServerCertificate(ss.CertPath, ss.KeyPath),
			WithClientAuth(tls.RequireAndVerifyClientCert),
			WithClientCA(&CAConfig{Paths: []string{ss.CACertPath}}))
		require.NoError(t, err)
		defer th.CheckedClose(t, manager)()

		s := manager.Settings()
		require.NotNil(t, s.ClientCA)
		require.Len(t, s.ClientCA.Paths, 1)
		s.ClientCA.Paths[0] = "modified"
		s.ClientCA.IncludeSystem = true

		require.Equal(t, &CAConfig{Paths: []string{ss.CACertPath}}, manager.Settings().ClientCA)
	})
}
