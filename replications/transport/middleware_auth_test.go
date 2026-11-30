package transport

import (
	"context"
	"fmt"
	"testing"

	"github.com/golang/mock/gomock"
	"github.com/influxdata/influxdb/v2"
	influxdbcontext "github.com/influxdata/influxdb/v2/context"
	"github.com/influxdata/influxdb/v2/kit/platform/errors"
	influxdbmock "github.com/influxdata/influxdb/v2/mock"
	"github.com/influxdata/influxdb/v2/replications/mock"
	"github.com/stretchr/testify/require"
)

func TestAuthUpdateReplicationRequiresReadWrite(t *testing.T) {
	// The read permission a write-only caller lacks; its denial is the expected error.
	missing := influxdb.Permission{Action: influxdb.ReadAction, Resource: influxdb.Resource{Type: influxdb.ReplicationsResourceType, OrgID: orgID, ID: id}}
	wantErr := &errors.Error{Code: errors.EUnauthorized, Msg: fmt.Sprintf("%s is unauthorized", missing)}

	perm := func(a influxdb.Action) influxdb.Permission {
		return influxdb.Permission{Action: a, Resource: influxdb.Resource{Type: influxdb.ReplicationsResourceType, OrgID: orgID}}
	}

	for _, tt := range []struct {
		name    string
		perms   []influxdb.Permission
		wantErr bool
	}{
		{"write only", []influxdb.Permission{perm(influxdb.WriteAction)}, true},
		{"read and write", []influxdb.Permission{perm(influxdb.WriteAction), perm(influxdb.ReadAction)}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			svc := mock.NewMockReplicationService(gomock.NewController(t))
			svc.EXPECT().GetReplication(gomock.Any(), *id).Return(&testReplication, nil).Times(2)
			if !tt.wantErr {
				svc.EXPECT().UpdateReplication(gomock.Any(), *id, gomock.Any()).Return(&testReplication, nil)
				svc.EXPECT().ValidateUpdatedReplication(gomock.Any(), *id, gomock.Any()).Return(nil)
			}

			ctx := influxdbcontext.SetAuthorizer(context.Background(), influxdbmock.NewMockAuthorizer(false, tt.perms))
			s := newAuthCheckingService(svc)
			_, err := s.UpdateReplication(ctx, *id, influxdb.UpdateReplicationRequest{})
			validateErr := s.ValidateUpdatedReplication(ctx, *id, influxdb.UpdateReplicationRequest{})
			if tt.wantErr {
				require.ErrorIs(t, err, wantErr)
				require.ErrorIs(t, validateErr, wantErr)
			} else {
				require.NoError(t, err)
				require.NoError(t, validateErr)
			}
		})
	}
}
