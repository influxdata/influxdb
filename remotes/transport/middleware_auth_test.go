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
	"github.com/influxdata/influxdb/v2/remotes/mock"
	"github.com/stretchr/testify/require"
)

func TestAuthUpdateRemoteConnectionRequiresReadWrite(t *testing.T) {
	// The read permission a write-only caller lacks; its denial is the expected error.
	missing := influxdb.Permission{Action: influxdb.ReadAction, Resource: influxdb.Resource{Type: influxdb.RemotesResourceType, OrgID: orgID, ID: id}}
	wantErr := &errors.Error{Code: errors.EUnauthorized, Msg: fmt.Sprintf("%s is unauthorized", missing)}

	perm := func(a influxdb.Action) influxdb.Permission {
		return influxdb.Permission{Action: a, Resource: influxdb.Resource{Type: influxdb.RemotesResourceType, OrgID: orgID}}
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
			svc := mock.NewMockRemoteConnectionService(gomock.NewController(t))
			svc.EXPECT().GetRemoteConnection(gomock.Any(), *id).Return(&testConn, nil)
			if !tt.wantErr {
				svc.EXPECT().UpdateRemoteConnection(gomock.Any(), *id, gomock.Any()).Return(&testConn, nil)
			}

			ctx := influxdbcontext.SetAuthorizer(context.Background(), influxdbmock.NewMockAuthorizer(false, tt.perms))
			_, err := newAuthCheckingService(svc).UpdateRemoteConnection(ctx, *id, influxdb.UpdateRemoteConnectionRequest{})
			if tt.wantErr {
				require.ErrorIs(t, err, wantErr)
			} else {
				require.NoError(t, err)
			}
		})
	}
}
