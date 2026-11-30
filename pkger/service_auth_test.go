package pkger_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/influxdata/influxdb/v2"
	"github.com/influxdata/influxdb/v2/authorizer"
	influxdbcontext "github.com/influxdata/influxdb/v2/context"
	"github.com/influxdata/influxdb/v2/kit/platform"
	"github.com/influxdata/influxdb/v2/kit/platform/errors"
	"github.com/influxdata/influxdb/v2/mock"
	"github.com/influxdata/influxdb/v2/pkger"
	"github.com/stretchr/testify/require"
)

func TestAuthUpdateStackRequiresReadWrite(t *testing.T) {
	orgID := platform.ID(10)
	org := func(a influxdb.Action) influxdb.Permission {
		return influxdb.Permission{Action: a, Resource: influxdb.Resource{Type: influxdb.OrgsResourceType, ID: &orgID}}
	}

	// The read permission a write-only caller lacks; its denial is the expected error.
	wantErr := &errors.Error{Code: errors.EUnauthorized, Msg: fmt.Sprintf("%s is unauthorized", org(influxdb.ReadAction))}

	for _, tt := range []struct {
		name    string
		perms   []influxdb.Permission
		wantErr bool
	}{
		{"write only", []influxdb.Permission{org(influxdb.WriteAction)}, true},
		{"read and write", []influxdb.Permission{org(influxdb.WriteAction), org(influxdb.ReadAction)}, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var updated bool
			svc := pkger.MWAuth(new(authorizer.AuthAgent))(&fakeSVC{
				readStackFn: func(ctx context.Context, id platform.ID) (pkger.Stack, error) {
					return pkger.Stack{ID: id, OrgID: orgID}, nil
				},
				updateStackFn: func(ctx context.Context, upd pkger.StackUpdate) (pkger.Stack, error) {
					updated = true
					return pkger.Stack{ID: upd.ID, OrgID: orgID}, nil
				},
			})

			ctx := influxdbcontext.SetAuthorizer(context.Background(), mock.NewMockAuthorizer(false, tt.perms))
			_, err := svc.UpdateStack(ctx, pkger.StackUpdate{ID: 1})
			if tt.wantErr {
				require.ErrorIs(t, err, wantErr)
				require.False(t, updated)
			} else {
				require.NoError(t, err)
				require.True(t, updated)
			}
		})
	}
}
