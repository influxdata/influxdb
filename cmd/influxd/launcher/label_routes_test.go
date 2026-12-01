package launcher_test

import (
	"encoding/json"
	"fmt"
	"io"
	nethttp "net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/influxdata/influxdb/v2"
	"github.com/influxdata/influxdb/v2/cmd/influxd/launcher"
	"github.com/influxdata/influxdb/v2/kit/platform"
	"github.com/influxdata/influxdb/v2/kit/platform/errors"
	"github.com/influxdata/influxdb/v2/label"
	"github.com/influxdata/influxdb/v2/notification"
	"github.com/influxdata/influxdb/v2/notification/check"
	"github.com/influxdata/influxdb/v2/notification/endpoint"
	"github.com/influxdata/influxdb/v2/notification/rule"
	th "github.com/influxdata/influxdb/v2/pkg/testing/helper"
	"github.com/influxdata/influxdb/v2/pkger"
	"github.com/influxdata/influxdb/v2/tenant"
)

// labelRouteKind is a resource type with its own label routes under prefix.
type labelRouteKind struct {
	name   string
	prefix string
	rt     influxdb.ResourceType
	// create makes a new resource of this type in org and returns its ID.
	create func(t *testing.T, org *influxdb.Organization) platform.ID
	// showsLabels reports whether getting the resource includes its labels, with
	// accept as the request's Accept header when it isn't empty.
	showsLabels bool
	accept      string
	// patches reports whether the resource has a PATCH route.
	patches bool
}

// labelRouteKinds returns the resource types whose label routes are served by
// the http package, with a way to create a resource of each.
func labelRouteKinds(t *testing.T, l *launcher.TestLauncher) []labelRouteKind {
	t.Helper()

	every, err := notification.FromTimeDuration(time.Hour)
	require.NoError(t, err)
	since, err := notification.FromTimeDuration(90 * time.Second)
	require.NoError(t, err)
	stale, err := notification.FromTimeDuration(10 * time.Minute)
	require.NoError(t, err)

	seq := 0
	nextName := func(kind string) string {
		seq++
		return fmt.Sprintf("%s-%d", kind, seq)
	}

	newEndpoint := func(t *testing.T, org *influxdb.Organization) platform.ID {
		t.Helper()
		e := &endpoint.HTTP{
			Base:       endpoint.Base{Name: nextName("endpoint"), OrgID: &org.ID, Status: influxdb.Inactive},
			AuthMethod: "none",
			URL:        "http://example.com",
			Method:     "GET",
		}
		require.NoError(t, l.NotificationEndpointService(t).CreateNotificationEndpoint(ctx, e, l.User.ID))
		require.True(t, e.GetID().Valid(), "setup: the endpoint must get an ID")
		return e.GetID()
	}

	return []labelRouteKind{
		{
			name: "checks", prefix: "/api/v2/checks/", rt: influxdb.ChecksResourceType, showsLabels: true, patches: true,
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				c := &check.Deadman{
					Base: check.Base{
						Name:                  nextName("check"),
						OrgID:                 org.ID,
						OwnerID:               l.User.ID,
						Every:                 &every,
						Query:                 influxdb.DashboardQuery{Text: `from(bucket: "b") |> range(start: -1h)`},
						StatusMessageTemplate: "check",
					},
					TimeSince: &since,
					StaleTime: &stale,
					Level:     notification.Critical,
				}
				require.NoError(t, l.Launcher.CheckService().CreateCheck(ctx, influxdb.CheckCreate{Check: c, Status: influxdb.Active}, l.User.ID))
				return c.GetID()
			},
		},
		{
			name: "notification endpoints", prefix: "/api/v2/notificationEndpoints/", rt: influxdb.NotificationEndpointResourceType, showsLabels: true, patches: true,
			create: newEndpoint,
		},
		{
			name: "notification rules", prefix: "/api/v2/notificationRules/", rt: influxdb.NotificationRuleResourceType, showsLabels: true, patches: true,
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				r := &rule.HTTP{Base: rule.Base{
					Name:        nextName("rule"),
					OrgID:       org.ID,
					EndpointID:  newEndpoint(t, org),
					Every:       &every,
					StatusRules: []notification.StatusRule{{CurrentLevel: notification.Critical}},
				}}
				require.NoError(t, l.NotificationRuleService(t).CreateNotificationRule(ctx,
					influxdb.NotificationRuleCreate{NotificationRule: r, Status: influxdb.Active}, l.User.ID))
				return r.GetID()
			},
		},
		{
			// A scraper's response doesn't include its labels.
			name: "scrapers", prefix: "/api/v2/scrapers/", rt: influxdb.ScraperResourceType,
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				b := &influxdb.Bucket{OrgID: org.ID, Name: nextName("scraper-bucket")}
				require.NoError(t, l.BucketService(t).CreateBucket(ctx, b))
				body := fmt.Sprintf(`{"name":%q,"type":"prometheus","url":"http://localhost:9999/metrics","orgID":%q,"bucketID":%q}`,
					nextName("scraper"), org.ID.String(), b.ID.String())
				resp, err := nethttp.DefaultClient.Do(l.NewHTTPRequestOrFail(t, "POST", "/api/v2/scrapers", l.Auth.Token, body))
				require.NoError(t, err)
				defer th.CheckedClose(t, resp.Body)()
				raw, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.Equalf(t, nethttp.StatusCreated, resp.StatusCode, "setup: creating a scraper; body: %s", raw)
				var out struct {
					ID platform.ID `json:"id"`
				}
				require.NoErrorf(t, json.Unmarshal(raw, &out), "body: %s", raw)
				return out.ID
			},
		},
		{
			name: "tasks", prefix: "/api/v2/tasks/", rt: influxdb.TasksResourceType, showsLabels: true, patches: true,
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				flux := fmt.Sprintf("option task = {name: %q, every: 1h}\nfrom(bucket: \"b\") |> range(start: -1h)", nextName("task"))
				return createTask(t, l, org.ID, flux).ID
			},
		},
		{
			// A telegraf is returned as TOML unless JSON is asked for.
			name: "telegrafs", prefix: "/api/v2/telegrafs/", rt: influxdb.TelegrafsResourceType, showsLabels: true, accept: "application/json",
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				tc := &influxdb.TelegrafConfig{OrgID: org.ID, Name: nextName("telegraf"), Config: "[agent]\n  interval = \"10s\"\n"}
				require.NoError(t, l.TelegrafService(t).CreateTelegrafConfig(ctx, tc, l.User.ID))
				return tc.ID
			},
		},
		{
			name: "variables", prefix: "/api/v2/variables/", rt: influxdb.VariablesResourceType, showsLabels: true, patches: true,
			create: func(t *testing.T, org *influxdb.Organization) platform.ID {
				v := &influxdb.Variable{
					OrganizationID: org.ID,
					Name:           nextName("variable"),
					Arguments:      &influxdb.VariableArguments{Type: "constant", Values: influxdb.VariableConstantValues{"a"}},
				}
				require.NoError(t, l.VariableService(t).CreateVariable(ctx, v))
				return v.ID
			},
		},
	}
}

// TestLauncher_LabelRoutes checks permissions on the label routes of checks,
// notification endpoints, notification rules, scrapers, tasks, telegrafs and
// variables, within one organization. A token that can only read a resource and
// its labels can list them, but can't attach or remove a label. The org's owner
// can do all three, and the resource itself shows its labels.
func TestLauncher_LabelRoutes(t *testing.T) {
	l := launcher.RunAndSetupNewLauncherOrFail(ctx, t)
	defer l.ShutdownOrFail(t, ctx)

	org := l.Org
	users := &tenant.UserClientService{Client: l.HTTPClient(t)}
	urms := &tenant.UserResourceMappingClient{Client: l.HTTPClient(t)}

	// send sends req and returns the status code and response body.
	send := func(t *testing.T, req *nethttp.Request) (int, string) {
		t.Helper()
		resp, err := nethttp.DefaultClient.Do(req)
		require.NoError(t, err)
		defer th.CheckedClose(t, resp.Body)()
		b, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		return resp.StatusCode, string(b)
	}
	// do sends a request with token and returns the status code and response body.
	do := func(t *testing.T, method, path, token, body string) (int, string) {
		t.Helper()
		return send(t, l.NewHTTPRequestOrFail(t, method, path, token, body))
	}

	// newToken creates a user with role in org and a token with perms for it.
	newToken := func(t *testing.T, name string, role influxdb.UserType, perms func(userID platform.ID) []influxdb.Permission) string {
		t.Helper()
		u := &influxdb.User{Name: name, Status: influxdb.Active}
		require.NoError(t, users.CreateUser(ctx, u))
		require.NoError(t, urms.CreateUserResourceMapping(ctx, &influxdb.UserResourceMapping{
			UserID:       u.ID,
			UserType:     role,
			ResourceType: influxdb.OrgsResourceType,
			ResourceID:   org.ID,
		}))
		a := &influxdb.Authorization{Status: influxdb.Active, OrgID: org.ID, UserID: u.ID, Permissions: perms(u.ID)}
		require.NoError(t, l.Launcher.AuthorizationService().CreateAuthorization(ctx, a))
		require.NotEmpty(t, a.Token)
		return a.Token
	}
	owner := newToken(t, "label-owner", influxdb.Owner, func(id platform.ID) []influxdb.Permission {
		return append(influxdb.OwnerPermissions(org.ID), influxdb.MePermissions(id)...)
	})

	lbl := &influxdb.Label{OrgID: org.ID, Name: "first-label"}
	require.NoError(t, l.LabelService(t).CreateLabel(ctx, lbl))
	other := &influxdb.Label{OrgID: org.ID, Name: "second-label"}
	require.NoError(t, l.LabelService(t).CreateLabel(ctx, other))

	// raw is the label service without any permission checks, used to inspect
	// mappings directly.
	store, err := label.NewStore(l.Launcher.KVStore())
	require.NoError(t, err)
	raw := label.NewService(store)
	labelsOn := func(t *testing.T, rt influxdb.ResourceType, id platform.ID) []platform.ID {
		t.Helper()
		got, err := raw.FindResourceLabels(ctx, influxdb.LabelMappingFilter{ResourceID: id, ResourceType: rt})
		require.NoError(t, err)
		ids := make([]platform.ID, 0, len(got))
		for _, g := range got {
			ids = append(ids, g.ID)
		}
		return ids
	}
	attachBody := func(lb *influxdb.Label) string { return fmt.Sprintf(`{"labelID":%q}`, lb.ID.String()) }

	for _, k := range labelRouteKinds(t, l) {
		readOnly := newToken(t, "label-reader-"+string(k.rt), influxdb.Member, func(id platform.ID) []influxdb.Permission {
			return append([]influxdb.Permission{
				{Action: influxdb.ReadAction, Resource: influxdb.Resource{Type: k.rt, OrgID: &org.ID}},
				{Action: influxdb.ReadAction, Resource: influxdb.Resource{Type: influxdb.LabelsResourceType, OrgID: &org.ID}},
			}, influxdb.MePermissions(id)...)
		})

		t.Run(k.name+": a read-only token lists labels but can't attach or remove one", func(t *testing.T) {
			id := k.create(t, org)
			labelsPath := k.prefix + id.String() + "/labels"

			code, body := do(t, "POST", labelsPath, owner, attachBody(lbl))
			require.Equalf(t, nethttp.StatusCreated, code, "setup: the owner attaches a label; body: %s", body)

			code, body = do(t, "GET", labelsPath, readOnly, "")
			require.Equalf(t, nethttp.StatusOK, code, "body: %s", body)
			require.Contains(t, body, lbl.Name)

			code, body = do(t, "POST", labelsPath, readOnly, attachBody(other))
			require.Equalf(t, nethttp.StatusUnauthorized, code, "body: %s", body)
			require.JSONEq(t, fmt.Sprintf(`{"code":"unauthorized","message":"write:orgs/%s/labels/%s is unauthorized"}`, org.ID, other.ID), body)

			code, body = do(t, "DELETE", labelsPath+"/"+lbl.ID.String(), readOnly, "")
			require.Equalf(t, nethttp.StatusUnauthorized, code, "body: %s", body)
			require.JSONEq(t, fmt.Sprintf(`{"code":"unauthorized","message":"write:orgs/%s/labels/%s is unauthorized"}`, org.ID, lbl.ID), body)

			require.Equal(t, []platform.ID{lbl.ID}, labelsOn(t, k.rt, id), "the labels must be unchanged")
		})

		t.Run(k.name+": the owner lists, attaches and removes labels", func(t *testing.T) {
			id := k.create(t, org)
			labelsPath := k.prefix + id.String() + "/labels"

			code, body := do(t, "POST", labelsPath, owner, attachBody(lbl))
			require.Equalf(t, nethttp.StatusCreated, code, "body: %s", body)
			require.Contains(t, body, lbl.Name)

			code, body = do(t, "GET", labelsPath, owner, "")
			require.Equalf(t, nethttp.StatusOK, code, "body: %s", body)
			require.Contains(t, body, lbl.Name)

			if k.showsLabels {
				req := l.NewHTTPRequestOrFail(t, "GET", k.prefix+id.String(), owner, "")
				if k.accept != "" {
					req.Header.Set("Accept", k.accept)
				}
				code, body = send(t, req)
				require.Equalf(t, nethttp.StatusOK, code, "body: %s", body)
				require.Containsf(t, body, lbl.Name, "the %s response must include its labels", k.name)
			}

			code, body = do(t, "DELETE", labelsPath+"/"+lbl.ID.String(), owner, "")
			require.Equalf(t, nethttp.StatusNoContent, code, "body: %s", body)
			require.Empty(t, labelsOn(t, k.rt, id))
		})

		if k.patches {
			// A PATCH returns the updated resource, so it needs read as well as write.
			writeOnly := newToken(t, "writer-"+string(k.rt), influxdb.Member, func(id platform.ID) []influxdb.Permission {
				return append([]influxdb.Permission{
					{Action: influxdb.WriteAction, Resource: influxdb.Resource{Type: k.rt, OrgID: &org.ID}},
				}, influxdb.MePermissions(id)...)
			})

			t.Run(k.name+": a write-only token can't patch the resource", func(t *testing.T) {
				id := k.create(t, org)
				path := k.prefix + id.String()

				code, body := do(t, "PATCH", path, writeOnly, `{"description":"patched-by-writer","status":"active"}`)
				// The tasks route reports any authorization failure as a 500.
				require.GreaterOrEqualf(t, code, nethttp.StatusBadRequest, "body: %s", body)
				require.Containsf(t, body, "unauthorized", "body: %s", body)

				code, body = do(t, "GET", path, owner, "")
				require.Equalf(t, nethttp.StatusOK, code, "body: %s", body)
				require.NotContains(t, body, "patched-by-writer", "a refused PATCH must not change the resource")
			})
		}
	}
}

// TestLauncher_PkgerRemovesLabelledResources applies a stack whose bucket and
// variable carry a label, then applies it again without them. pkger deletes the
// resources before it removes their label mappings, so removing the mapping of a
// resource that no longer exists must not fail the apply.
func TestLauncher_PkgerRemovesLabelledResources(t *testing.T) {
	l := launcher.RunAndSetupNewLauncherOrFail(ctx, t)
	defer l.ShutdownOrFail(t, ctx)

	svc := l.PkgerService(t)
	stack, err := svc.InitStack(ctx, l.User.ID, pkger.StackCreate{OrgID: l.Org.ID})
	require.NoError(t, err)

	const labelOnly = `
apiVersion: influxdata.com/v2alpha1
kind: Label
metadata:
  name: label-1
`
	const labelled = labelOnly + `---
apiVersion: influxdata.com/v2alpha1
kind: Bucket
metadata:
  name: bucket-1
spec:
  associations:
    - kind: Label
      name: label-1
---
apiVersion: influxdata.com/v2alpha1
kind: Variable
metadata:
  name: var-1
spec:
  type: constant
  values: [a]
  associations:
    - kind: Label
      name: label-1
`
	apply := func(t *testing.T, tmpl string) pkger.Summary {
		t.Helper()
		parsed, err := pkger.Parse(pkger.EncodingYAML, pkger.FromString(tmpl))
		require.NoError(t, err)
		impact, err := svc.Apply(ctx, l.Org.ID, l.User.ID, pkger.ApplyWithTemplate(parsed), pkger.ApplyWithStackID(stack.ID))
		require.NoError(t, err)
		return impact.Summary
	}

	sum := apply(t, labelled)
	require.Len(t, sum.Buckets, 1)
	require.Len(t, sum.Variables, 1)
	require.Len(t, sum.LabelMappings, 2)
	bucketID := platform.ID(sum.Buckets[0].ID)
	variableID := platform.ID(sum.Variables[0].ID)

	// setup: both resources exist under these IDs, so the not-found errors below
	// mean they were removed, not that the IDs were wrong.
	b, err := l.BucketService(t).FindBucketByID(ctx, bucketID)
	require.NoError(t, err)
	require.Equal(t, "bucket-1", b.Name)
	v, err := l.VariableService(t).FindVariableByID(ctx, variableID)
	require.NoError(t, err)
	require.Equal(t, "var-1", v.Name)

	store, err := label.NewStore(l.Launcher.KVStore())
	require.NoError(t, err)
	raw := label.NewService(store)
	mappings := func(t *testing.T, rt influxdb.ResourceType, id platform.ID) []*influxdb.Label {
		t.Helper()
		got, err := raw.FindResourceLabels(ctx, influxdb.LabelMappingFilter{ResourceID: id, ResourceType: rt})
		require.NoError(t, err)
		return got
	}
	require.Len(t, mappings(t, influxdb.BucketsResourceType, bucketID), 1)
	require.Len(t, mappings(t, influxdb.VariablesResourceType, variableID), 1)

	sum = apply(t, labelOnly)
	require.Empty(t, sum.Buckets)
	require.Empty(t, sum.Variables)
	require.Empty(t, sum.LabelMappings)
	require.Len(t, sum.Labels, 1)

	// The resources are gone: each lookup fails with its own not-found error.
	_, err = l.BucketService(t).FindBucketByID(ctx, bucketID)
	require.EqualError(t, err, "bucket not found")
	require.Equal(t, errors.ENotFound, errors.ErrorCode(err))
	_, err = l.VariableService(t).FindVariableByID(ctx, variableID)
	require.EqualError(t, err, fmt.Sprintf("variable not found for key %q", variableID.String()))
	require.Equal(t, errors.ENotFound, errors.ErrorCode(err))

	require.Empty(t, mappings(t, influxdb.BucketsResourceType, bucketID))
	require.Empty(t, mappings(t, influxdb.VariablesResourceType, variableID))
}
