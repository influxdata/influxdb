package tenant_test

import (
	"context"
	nethttp "net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-chi/chi"
	"github.com/influxdata/influxdb/v2"
	"github.com/influxdata/influxdb/v2/http"
	"github.com/influxdata/influxdb/v2/kv"
	"github.com/influxdata/influxdb/v2/mock"
	"github.com/influxdata/influxdb/v2/tenant"
	itesting "github.com/influxdata/influxdb/v2/testing"
	"go.uber.org/zap/zaptest"
)

func initHttpOrgService(f itesting.OrganizationFields, t *testing.T) (influxdb.OrganizationService, string, func()) {
	t.Helper()

	s := itesting.NewTestInmemStore(t)
	storage := tenant.NewStore(s)

	if f.OrgBucketIDs != nil {
		storage.OrgIDGen = f.OrgBucketIDs
		storage.BucketIDGen = f.OrgBucketIDs
	}

	// go direct to storage for test data
	if err := s.Update(context.Background(), func(tx kv.Tx) error {
		for _, o := range f.Organizations {
			if err := storage.CreateOrg(tx.Context(), tx, o); err != nil {
				return err
			}
		}

		return nil
	}); err != nil {
		t.Fatalf("failed to populate organizations: %s", err)
	}

	svc := tenant.NewService(storage)
	svc.Apply(tenant.WithTaskService(mock.NewTaskService()))
	handler := tenant.NewHTTPOrgHandler(zaptest.NewLogger(t), svc, nil, nil)
	r := chi.NewRouter()
	r.Mount(handler.Prefix(), handler)
	server := httptest.NewServer(r)
	httpClient, err := http.NewHTTPClient(server.URL, "", false)
	if err != nil {
		t.Fatal(err)
	}

	orgClient := tenant.OrgClientService{
		Client: httpClient,
	}

	return &orgClient, "http_tenant", server.Close
}

func TestHTTPOrgService(t *testing.T) {
	itesting.OrganizationService(initHttpOrgService, true, t)
}

func TestHTTPOrgHandlerGetOrgsInvalidFilterID(t *testing.T) {
	for _, query := range []string{"orgID=invalid", "userID=invalid"} {
		handler := tenant.NewHTTPOrgHandler(zaptest.NewLogger(t), mock.NewOrganizationService(), nil, nil)
		r := chi.NewRouter()
		r.Mount(handler.Prefix(), handler)

		w := httptest.NewRecorder()
		r.ServeHTTP(w, httptest.NewRequest("GET", "/api/v2/orgs?"+query, nil))

		if w.Code != nethttp.StatusBadRequest {
			t.Fatalf("%s: expected status %d, got %d", query, nethttp.StatusBadRequest, w.Code)
		}
	}
}
