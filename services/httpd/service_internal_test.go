package httpd

import (
	"testing"
	"time"

	th "github.com/influxdata/influxdb/pkg/testing/helper"
	"github.com/influxdata/influxdb/pkg/tlsconfig"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// TestService_Diagnostics_LockFree verifies that Diagnostics does not wait on
// the service's mutex, so it still works when the service is deadlocked.
func TestService_Diagnostics_LockFree(t *testing.T) {
	certMonitor := tlsconfig.NewTLSCertMonitor()
	require.NoError(t, certMonitor.Open())
	defer th.CheckedClose(t, certMonitor)()

	s := NewService(Config{Enabled: true, BindAddress: "localhost:"}, certMonitor)
	s.WithLogger(zap.NewNop())
	require.NoError(t, s.Open())
	defer th.CheckedClose(t, s)()

	// Unlocked before the deferred Close, which takes mu.
	s.mu.Lock()
	defer s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		d, err := s.Diagnostics()
		assert.NoError(t, err)
		assert.NotNil(t, d)
	}()

	select {
	case <-done:
	case <-time.After(10 * time.Second):
		require.Fail(t, "Diagnostics blocked on the service's mutex")
	}
}
