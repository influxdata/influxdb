package dbrp_test

import (
	"context"
	"testing"

	"github.com/influxdata/influxdb/v2"
	"github.com/influxdata/influxdb/v2/dbrp"
	"github.com/influxdata/influxdb/v2/kit/platform"
	"github.com/influxdata/influxdb/v2/kit/platform/errors"
	"github.com/influxdata/influxdb/v2/kv"
	"github.com/influxdata/influxdb/v2/mock"
	itesting "github.com/influxdata/influxdb/v2/testing"
)

func initDBRPMappingService(f itesting.DBRPMappingFields, t *testing.T) (influxdb.DBRPMappingService, func()) {
	s, closeStore := itesting.NewTestBoltStore(t)
	if f.BucketSvc == nil {
		f.BucketSvc = &mock.BucketService{
			FindBucketByIDFn: itesting.FindDBRPMappingTestBucketByID,
			FindBucketsFn: func(ctx context.Context, bf influxdb.BucketFilter, fo ...influxdb.FindOptions) ([]*influxdb.Bucket, int, error) {
				return []*influxdb.Bucket{}, 0, nil
			},
		}
	}

	svc := dbrp.NewService(context.Background(), f.BucketSvc, s)

	if err := f.Populate(context.Background(), svc); err != nil {
		t.Fatal(err)
	}
	return svc, func() {
		if err := itesting.CleanupDBRPMappingsV2(context.Background(), svc); err != nil {
			t.Error(err)
		}
		closeStore()
	}
}

func TestBoltDBRPMappingService(t *testing.T) {
	t.Parallel()
	itesting.DBRPMappingService(initDBRPMappingService, t)
}

type beforeUpdateStore struct {
	kv.Store
	before func()
}

func (s beforeUpdateStore) Update(ctx context.Context, fn func(kv.Tx) error) error {
	s.before()
	return s.Store.Update(ctx, fn)
}

func TestCreateChecksUniquenessInsideWriteTransaction(t *testing.T) {
	for _, sameID := range []bool{false, true} {
		store, closeStore := itesting.NewTestBoltStore(t)
		t.Cleanup(closeStore)
		ctx := context.Background()
		buckets := &mock.BucketService{FindBucketByIDFn: func(_ context.Context, id platform.ID) (*influxdb.Bucket, error) {
			return &influxdb.Bucket{ID: id, OrgID: 1, Name: "bucket"}, nil
		}}
		mapping := influxdb.DBRPMapping{ID: 10, OrganizationID: 1, BucketID: 2, Database: "db", RetentionPolicy: "rp"}
		other := mapping
		if sameID {
			other.RetentionPolicy = "other"
		} else {
			other.ID = 11
		}
		svc := dbrp.NewService(ctx, buckets, beforeUpdateStore{Store: store, before: func() {
			if err := dbrp.NewService(ctx, buckets, store).Create(ctx, &other); err != nil {
				t.Fatal(err)
			}
		}})
		if err := svc.Create(ctx, &mapping); errors.ErrorCode(err) != errors.EConflict {
			t.Fatalf("sameID=%t: expected a conflict, got %v", sameID, err)
		}
	}
}
