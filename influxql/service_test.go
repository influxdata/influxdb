package influxql_test

import (
	"testing"

	"github.com/influxdata/influxdb/v2/influxql"
)

func TestProxyModeString(t *testing.T) {
	for _, tt := range []struct {
		mode influxql.ProxyMode
		want string
	}{
		{mode: influxql.ProxyModeHTTP, want: "http"},
		{mode: influxql.ProxyModeQueue, want: "queue"},
		{mode: influxql.ProxyMode(2), want: "invalid"},
	} {
		if got := tt.mode.String(); got != tt.want {
			t.Errorf("ProxyMode(%d).String() = %q, want %q", tt.mode, got, tt.want)
		}
	}
}

func TestRequestModeString(t *testing.T) {
	for _, tt := range []struct {
		mode influxql.RequestMode
		want string
	}{
		{mode: influxql.RequestModeHTTP, want: "http"},
		{mode: influxql.RequestModeQueue, want: "queue"},
		{mode: influxql.RequestModeAll, want: "all"},
		{mode: influxql.RequestMode(3), want: "invalid"},
	} {
		if got := tt.mode.String(); got != tt.want {
			t.Errorf("RequestMode(%d).String() = %q, want %q", tt.mode, got, tt.want)
		}
	}
}
