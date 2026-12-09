package run_test

import (
	"io"
	"io/fs"
	"path/filepath"
	"testing"

	"github.com/influxdata/influxdb/cmd/influxd/run"
	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/influxdata/influxdb/pkg/testing/selfsigned"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestServer_ApplyReloadedConfig_HTTPDDiagnostics checks that the server's
// config-httpd diagnostics report the TLS settings httpd is running with, not
// the ones it started with.
func TestServer_ApplyReloadedConfig_HTTPDDiagnostics(t *testing.T) {
	ss := selfsigned.NewSelfSignedCert(t)
	dir := t.TempDir()

	// newConfig returns a new config, as a reload reads one from disk.
	newConfig := func(https bool) *run.Config {
		c := run.NewConfig()
		c.BindAddress = "127.0.0.1:0"
		c.ReportingDisabled = true
		c.Meta.Dir = filepath.Join(dir, "meta")
		c.Data.Dir = filepath.Join(dir, "data")
		c.Data.WALDir = filepath.Join(dir, "wal")
		c.Monitor.StoreEnabled = false
		c.HTTPD.BindAddress = "127.0.0.1:0"
		if https {
			c.HTTPD.HTTPSEnabled = true
			c.HTTPD.HTTPSCertificate = ss.CertPath
			c.HTTPD.HTTPSPrivateKey = ss.KeyPath
		}
		return c
	}

	s, err := run.NewServer(newConfig(false), &run.BuildInfo{})
	require.NoError(t, err)
	s.SetLogOutput(io.Discard)
	require.NoError(t, s.Open())
	defer th.CheckedClose(t, s)()

	// httpdDiagnostics returns the config-httpd row keyed by column.
	httpdDiagnostics := func() map[string]any {
		t.Helper()
		diags, err := s.Monitor.Diagnostics()
		require.NoError(t, err)
		d := diags["config-httpd"]
		require.NotNil(t, d)
		require.Len(t, d.Rows, 1)
		require.Len(t, d.Rows[0], len(d.Columns))
		row := make(map[string]any, len(d.Columns))
		for i, col := range d.Columns {
			row[col] = d.Rows[0][i]
		}
		return row
	}

	httpsOff := httpdDiagnostics()
	require.Equal(t, false, httpsOff["https-enabled"])
	require.Equal(t, "", httpsOff["https-certificate"])

	// A reload that any service rejects changes nothing, even when httpd's part
	// of it is valid.
	rejected := newConfig(true)
	rejected.Subscriber.Certificate = filepath.Join(dir, "nonexistent.pem")
	require.ErrorIs(t, s.ApplyReloadedConfig(rejected, zap.NewNop()), fs.ErrNotExist)
	require.Equal(t, httpsOff, httpdDiagnostics())

	require.NoError(t, s.ApplyReloadedConfig(newConfig(true), zap.NewNop()))
	httpsOn := httpdDiagnostics()
	require.Equal(t, true, httpsOn["https-enabled"])
	require.Equal(t, ss.CertPath, httpsOn["https-certificate"])

	require.NoError(t, s.ApplyReloadedConfig(newConfig(false), zap.NewNop()))
	require.Equal(t, httpsOff, httpdDiagnostics())
}
