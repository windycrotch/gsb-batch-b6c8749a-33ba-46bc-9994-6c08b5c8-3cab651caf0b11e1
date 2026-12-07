package handler_test

// Single-configuration-snapshot convergence for the OIDC -> STS issuance chain.
//
// These tests pin the contract the task requires:
//
//   - one request decides subject matching, conditions, session policy and tag
//     resolution against ONE config generation and issues under that same one;
//   - a reload landing mid-request leaves the in-flight request entirely on its
//     settled snapshot (deterministic gates at the STS and tag-read seams),
//     while later requests move to the new generation;
//   - a hot reload revokes the old role and grants the new one, and every audit
//     record names the generation that actually decided it;
//   - a bad object or a fetch failure is rejected and the last-good snapshot
//     keeps serving;
//   - a retryable role-tag read failure surfaces as a retryable signal (HTTP
//     503 / role_tags_unavailable), never as a plain 403 and never as an
//     issuance; definitive IAM errors stay ordinary denials;
//   - a concurrent reload storm never produces a cross-version stitched grant.
//
// Reloads in this file are driven by explicit Provider.Refresh after swapping
// the payload cell: the Provider's request-triggered throttle keys off
// time.Now().UnixNano(), whose wall-clock granularity on some Windows hosts is
// coarser than a one-nanosecond test interval, so request-driven refresh
// timing would make these scenarios flaky there. Explicit Refresh is the same
// swap path production polls invoke.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-lambda-go/events"
	"github.com/aws/aws-sdk-go-v2/aws"
	iamtypes "github.com/aws/aws-sdk-go-v2/service/iam/types"
	ststypes "github.com/aws/aws-sdk-go-v2/service/sts/types"
	"github.com/aws/smithy-go"
	"github.com/boogy/aws-oidc-warden/internal/config"
	"github.com/boogy/aws-oidc-warden/internal/handler"
	"github.com/boogy/aws-oidc-warden/internal/types"
	"github.com/boogy/aws-oidc-warden/internal/validator"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	convRoleA     = "arn:aws:iam::111111111111:role/ConvA"
	convRoleB     = "arn:aws:iam::111111111111:role/ConvB"
	convTagRole   = "arn:aws:iam::111111111111:role/ConvTag"
	convPolicyV1  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::conv-v1/*"}]}`
	convPolicyV2  = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::conv-v2/*"}]}`
	convSessionV1 = "conv-session-v1"
	convSessionV2 = "conv-session-v2"
)

// convMappingOverlay is one remote config object version: a single mapping for
// org/repo -> role with its own session name and inline policy, so the
// generation is observable in exactly what reaches STS.
func convMappingOverlay(role, sessionName, policy string) string {
	return fmt.Sprintf(
		`{"role_mappings":[{"subject":"org/repo","issuer":%q,"roles":[%q],"role_session_name":%q,"session_policy":%q}]}`,
		testIssuer, role, sessionName, policy)
}

// convTagOverlay enables the supplemental tag-auth path with no mappings, so
// every role is tag-grantable until an overlay adds one.
const convTagOverlay = `{"tag_auth":{"enabled":true,"tag_prefix":"aow/"},"cross_account":{"enabled":true}}`

// convBaseCfg is the pristine boot config every overlay merges onto. It carries
// an issuer but no mappings and no tag-auth; all grant rules come from the
// reloadable object under test.
func convBaseCfg(t *testing.T) *config.Config {
	t.Helper()
	cfg := &config.Config{
		Issuers: []config.IssuerConfig{{
			Issuer:    testIssuer,
			Provider:  "github",
			Audiences: []string{"sts.amazonaws.com"},
		}},
		RoleSessionName: "conv-global-name",
		Cache:           &config.Cache{TTL: 0},
	}
	require.NoError(t, cfg.Validate())
	return cfg
}

// convReloadable builds a Provider over a switchable payload, performs the
// initial refresh and returns the provider plus the payload cell. The one-hour
// interval makes request-triggered refresh a no-op; tests swap and Refresh
// explicitly.
func convReloadable(t *testing.T, base *config.Config, first string) (*config.Provider, *atomic.Pointer[string]) {
	t.Helper()
	var payload atomic.Pointer[string]
	payload.Store(&first)
	p := config.NewProvider(base, time.Hour, "json", func(context.Context) ([]byte, error) {
		return []byte(*payload.Load()), nil
	})
	require.NoError(t, p.Refresh(context.Background()))
	return p, &payload
}

// convIssue is one STS call as observed by the test consumer, paired with the
// config generation the request context carried at the call seam.
type convIssue struct {
	role        string
	sessionName string
	policy      string
	gen         uint64
}

// convConsumer wraps the shared fakeConsumer so STS/tag reads can be gated and
// every issuance can be recorded with the snapshot generation the handler
// pinned into the context. All recorded state is mutex-guarded for the
// concurrent test; the embedded fake's mutable counters are touched under the
// same lock.
type convConsumer struct {
	*fakeConsumer
	mu      sync.Mutex
	issues  []convIssue
	entered chan struct{} // signalled once when the gated seam is entered (buffered 1)
	gate    chan struct{} // non-nil: block inside the seam until closed
	once    sync.Once
}

func newConvConsumer(t *testing.T) *convConsumer {
	t.Helper()
	return &convConsumer{fakeConsumer: mockConsumer(t)}
}

func (c *convConsumer) issuesSnapshot() []convIssue {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]convIssue(nil), c.issues...)
}

func (c *convConsumer) signalEntered() {
	c.once.Do(func() {
		if c.entered != nil {
			c.entered <- struct{}{}
		}
	})
}

func (c *convConsumer) AssumeRole(ctx context.Context, roleARN, sessionName string, policy *string, duration *int32, tags []ststypes.Tag) (*ststypes.Credentials, error) {
	if c.gate != nil {
		c.signalEntered()
		<-c.gate
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	creds, err := c.fakeConsumer.AssumeRole(ctx, roleARN, sessionName, policy, duration, tags)
	if err != nil {
		return nil, err
	}
	rec := convIssue{role: roleARN, sessionName: sessionName}
	if policy != nil {
		rec.policy = *policy
	}
	if snap := config.SnapshotFrom(ctx); snap != nil {
		rec.gen = snap.Generation()
	}
	c.issues = append(c.issues, rec)
	return creds, nil
}

func (c *convConsumer) GetRoleTags(ctx context.Context, roleARN string) (map[string]string, error) {
	if c.gate != nil {
		c.signalEntered()
		<-c.gate
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.fakeConsumer.GetRoleTags(ctx, roleARN)
}

func convProcessor(p *config.Provider, cons *convConsumer, sink *fakeAuditSink) *handler.RequestProcessor {
	return handler.NewRequestProcessor(p, cons, &fixedExtractor{claims: allowClaims("org/repo")}, sink, "test")
}

func convCall(t *testing.T, proc *handler.RequestProcessor, role string) (*handler.IssuedCredentials, error) {
	t.Helper()
	return proc.ProcessRequest(context.Background(),
		&handler.RequestData{Role: role},
		validator.ExtractionInput{Token: "t"}, "conv-req", noopLogger())
}

// convRecords decodes every audit record the sink captured, in write order.
func convRecords(t *testing.T, sink *fakeAuditSink) []map[string]any {
	t.Helper()
	sink.mu.Lock()
	raw := append([][]byte(nil), sink.records...)
	sink.mu.Unlock()
	out := make([]map[string]any, 0, len(raw))
	for _, b := range raw {
		var rec map[string]any
		require.NoError(t, json.Unmarshal(b, &rec))
		out = append(out, rec)
	}
	return out
}

func convTagClaims() *types.Claims {
	return &types.Claims{
		Issuer:     testIssuer,
		Subject:    "org/repo",
		Repository: "org/repo",
		Ref:        "refs/heads/main",
		Actor:      "octocat",
		Raw:        map[string]any{"repository": "org/repo", "ref": "refs/heads/main"},
	}
}

// ---------- scenario 1: explicit mapping allow, fully attributed ----------

func TestSnapshotConvergence_01_ExplicitMappingAllowRecordsVersionSourceAndSession(t *testing.T) {
	t.Parallel()
	p, _ := convReloadable(t, convBaseCfg(t), convMappingOverlay(convRoleA, convSessionV1, convPolicyV1))
	genV1 := p.Get().Generation()
	require.NotZero(t, genV1, "a refreshed provider must stamp an applied generation")

	cons := newConvConsumer(t)
	sink := &fakeAuditSink{}
	proc := convProcessor(p, cons, sink)

	creds, err := convCall(t, proc, convRoleA)
	require.NoError(t, err)
	require.NotNil(t, creds)

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 1)
	assert.Equal(t, convRoleA, issues[0].role)
	assert.Equal(t, convSessionV1, issues[0].sessionName, "session name must come from the authorizing snapshot")
	assert.Equal(t, convPolicyV1, issues[0].policy, "session policy must come from the same snapshot")
	assert.Equal(t, genV1, issues[0].gen, "the STS seam must observe the pinned generation")
	assert.Zero(t, cons.tagCalls, "an explicit match never consults role tags")

	rec := sink.last(t)
	assert.Equal(t, "allow", rec["decision"])
	assert.Equal(t, "explicit", rec["matchedVia"], "the authorization source must be explicit mapping")
	assert.Equal(t, float64(genV1), rec["configVersion"], "audit must name the snapshot actually used")
	assert.Equal(t, convSessionV1, rec["sessionName"], "audit must record the final session name")
	assert.Equal(t, convRoleA, rec["grantedRole"])
	assert.Equal(t, "assume_role", rec["action"])
}

// ---------- scenario 2: tag-auth supplemental allow ----------

func TestSnapshotConvergence_02_TagSupplementAllowRecordsTagAuthSource(t *testing.T) {
	t.Parallel()
	p, _ := convReloadable(t, convBaseCfg(t), convTagOverlay)
	genV1 := p.Get().Generation()

	cons := newConvConsumer(t)
	cons.tags = map[string]string{"aow/subject": "org/repo"} // matches the verified subject
	sink := &fakeAuditSink{}
	proc := handler.NewRequestProcessor(p, cons, &tagModeExtractor{claims: convTagClaims()}, sink, "test")

	creds, err := proc.ProcessRequest(context.Background(),
		&handler.RequestData{Token: "t", Role: convTagRole},
		validator.ExtractionInput{Token: "t"}, "conv-tag", noopLogger())
	require.NoError(t, err)
	require.NotNil(t, creds)
	assert.Equal(t, 1, cons.tagCalls, "the supplemental path must read the role tags once")

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 1)
	assert.Equal(t, convTagRole, issues[0].role)
	assert.Equal(t, genV1, issues[0].gen)
	assert.Equal(t, "conv-global-name", issues[0].sessionName, "the fallback global name comes from the pinned snapshot")

	rec := sink.last(t)
	assert.Equal(t, "allow", rec["decision"])
	assert.Equal(t, "tag-auth", rec["matchedVia"], "a tag grant must be attributable to role tags")
	assert.Equal(t, float64(genV1), rec["configVersion"])
	assert.Equal(t, convTagRole, rec["grantedRole"])
	assert.Equal(t, "conv-global-name", rec["sessionName"])
}

// ---------- scenario 3: tag-read failures: retryable signal vs definitive deny ----------

func TestSnapshotConvergence_03_TagReadFailureSignalAndNoIssuance(t *testing.T) {
	p, _ := convReloadable(t, convBaseCfg(t), convTagOverlay)
	genV1 := p.Get().Generation()

	tests := []struct {
		name       string
		tagsErr    error
		want       error
		reason     string
		retryable  bool
		wantStatus int
		wantCode   string
	}{
		{
			name:       "throttling is a retryable refusal",
			tagsErr:    &smithy.GenericAPIError{Code: "Throttling"},
			want:       handler.ErrRoleTagsUnavailable,
			reason:     "tag-auth role tag lookup failed transiently",
			retryable:  true,
			wantStatus: 503,
			wantCode:   "role_tags_unavailable",
		},
		{
			name:       "server fault is a retryable refusal",
			tagsErr:    &smithy.GenericAPIError{Code: "ServiceUnavailable", Fault: smithy.FaultServer},
			want:       handler.ErrRoleTagsUnavailable,
			reason:     "tag-auth role tag lookup failed transiently",
			retryable:  true,
			wantStatus: 503,
			wantCode:   "role_tags_unavailable",
		},
		{
			name:       "access denied is a definitive refusal",
			tagsErr:    &smithy.GenericAPIError{Code: "AccessDenied", Message: "iam:GetRole", Fault: smithy.FaultClient},
			want:       handler.ErrRoleNotPermitted,
			reason:     "tag-auth role tag lookup failed",
			retryable:  false,
			wantStatus: 403,
			wantCode:   "permission_denied",
		},
		{
			name:       "missing role is a definitive refusal",
			tagsErr:    &iamtypes.NoSuchEntityException{Message: aws.String("role gone")},
			want:       handler.ErrRoleNotPermitted,
			reason:     "tag-auth role tag lookup failed",
			retryable:  false,
			wantStatus: 403,
			wantCode:   "permission_denied",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			// Processor level: the Go error contract callers branch on.
			cons := newConvConsumer(t)
			cons.tags = map[string]string{"aow/subject": "org/repo"} // would authorize if read succeeded
			cons.tagsErr = tt.tagsErr
			sink := &fakeAuditSink{}
			proc := handler.NewRequestProcessor(p, cons, &tagModeExtractor{claims: convTagClaims()}, sink, "test")

			creds, err := proc.ProcessRequest(context.Background(),
				&handler.RequestData{Token: "t", Role: convTagRole},
				validator.ExtractionInput{Token: "t"}, "conv-tag-fail", noopLogger())

			require.ErrorIs(t, err, tt.want)
			assert.Nil(t, creds)
			assert.Empty(t, cons.issuesSnapshot(), "no STS call when the tag path does not allow")
			assert.Zero(t, cons.assumeCalls)

			recs := convRecords(t, sink)
			require.Len(t, recs, 1, "exactly one terminal audit record per request")
			assert.Equal(t, "deny", recs[0]["decision"])
			assert.Equal(t, "tag-auth", recs[0]["matchedVia"])
			assert.Equal(t, tt.reason, recs[0]["reason"])
			assert.Equal(t, float64(genV1), recs[0]["configVersion"])
			_, granted := recs[0]["grantedRole"]
			assert.False(t, granted, "a failure record must not carry a granted role")
		})

		// Frontend level: the signal an HTTP caller actually receives.
		t.Run(tt.name+"/http", func(t *testing.T) {
			cons := newConvConsumer(t)
			cons.tagsErr = tt.tagsErr
			sink := &fakeAuditSink{}
			h := handler.NewAwsApiGatewayV2(config.NewStaticProvider(baseTagCfg(t)), cons,
				&tagModeExtractor{claims: convTagClaims()}, sink)

			event := events.APIGatewayV2HTTPRequest{
				RawPath: "/",
				Body:    `{"role":"` + convTagRole + `"}`,
			}
			event.RequestContext.HTTP.Method = "POST"
			resp, err := h.Handler(context.Background(), event)
			require.NoError(t, err)
			assert.Equal(t, tt.wantStatus, resp.StatusCode, "retryable read failure must map to %d", tt.wantStatus)

			var env handler.Response
			require.NoError(t, json.Unmarshal([]byte(resp.Body), &env))
			assert.Equal(t, tt.wantCode, env.ErrorCode)
			if tt.retryable {
				assert.Equal(t, "Role tags could not be read; try again later", env.Message)
			}
			assert.Empty(t, cons.issuesSnapshot())
			recs := convRecords(t, sink)
			require.Len(t, recs, 1)
			assert.Equal(t, "deny", recs[0]["decision"])
		})
	}
}

// ---------- scenario 4: hot reload revokes the old role and grants the new ----------

func TestSnapshotConvergence_04_HotReloadRevokesOldAndGrantsNewWithVersions(t *testing.T) {
	t.Parallel()
	p, payload := convReloadable(t, convBaseCfg(t), convMappingOverlay(convRoleA, convSessionV1, convPolicyV1))
	genV1 := p.Get().Generation()

	cons := newConvConsumer(t)
	sink := &fakeAuditSink{}
	proc := convProcessor(p, cons, sink)

	// v1: ConvA granted; ConvB unknown.
	_, err := convCall(t, proc, convRoleA)
	require.NoError(t, err)
	_, err = convCall(t, proc, convRoleB)
	require.ErrorIs(t, err, handler.ErrRoleNotPermitted)

	// Operator rewrites the S3 object: ConvA withdrawn, ConvB granted with its
	// own session name and policy.
	v2 := convMappingOverlay(convRoleB, convSessionV2, convPolicyV2)
	payload.Store(&v2)
	require.NoError(t, p.Refresh(context.Background()))
	genV2 := p.Get().Generation()
	require.Greater(t, genV2, genV1)

	_, err = convCall(t, proc, convRoleA)
	require.ErrorIs(t, err, handler.ErrRoleNotPermitted, "withdrawing the old role must take effect without a redeploy")
	_, err = convCall(t, proc, convRoleB)
	require.NoError(t, err, "the newly granted role must take effect on the next request")

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 2) // the two denials never reach STS
	assert.Equal(t, convRoleA, issues[0].role)
	assert.Equal(t, convSessionV1, issues[0].sessionName)
	assert.Equal(t, convPolicyV1, issues[0].policy)
	assert.Equal(t, genV1, issues[0].gen)
	assert.Equal(t, convRoleB, issues[1].role)
	assert.Equal(t, convSessionV2, issues[1].sessionName)
	assert.Equal(t, convPolicyV2, issues[1].policy)
	assert.Equal(t, genV2, issues[1].gen, "the new grant must be issued entirely under the new snapshot")

	recs := convRecords(t, sink)
	require.Len(t, recs, 4) // allow A@v1, deny B@v1, deny A@v2, allow B@v2
	wantVersions := []float64{float64(genV1), float64(genV1), float64(genV2), float64(genV2)}
	for i, want := range wantVersions {
		assert.Equal(t, want, recs[i]["configVersion"], "record %d must name the generation that decided it", i)
	}
	assert.Equal(t, "allow", recs[0]["decision"])
	assert.Equal(t, "deny", recs[1]["decision"])
	assert.Equal(t, "deny", recs[2]["decision"])
	assert.Equal(t, "allow", recs[3]["decision"])
	assert.Equal(t, convSessionV2, recs[3]["sessionName"])
	assert.Equal(t, "explicit", recs[3]["matchedVia"])
}

// ---------- scenario 5: a bad object is rejected; last-good keeps serving ----------

func TestSnapshotConvergence_05_BadObjectRejectedKeepsLastGoodSnapshot(t *testing.T) {
	t.Parallel()
	good := convMappingOverlay(convRoleA, convSessionV1, convPolicyV1)
	p, payload := convReloadable(t, convBaseCfg(t), good)
	genGood := p.Get().Generation()

	cons := newConvConsumer(t)
	sink := &fakeAuditSink{}
	proc := convProcessor(p, cons, sink)

	_, err := convCall(t, proc, convRoleA)
	require.NoError(t, err)

	// Two bad objects: malformed JSON and a config Validate() rejects (universal
	// bare-wildcard subject that would otherwise open ConvB).
	for _, broken := range []string{
		`{not json`,
		fmt.Sprintf(`{"role_mappings":[{"subject":".*","issuer":%q,"roles":[%q]}]}`, testIssuer, convRoleB),
	} {
		bad := broken
		payload.Store(&bad)
		require.Error(t, p.Refresh(context.Background()), "the broken object must be rejected, not applied")
		assert.Equal(t, genGood, p.Get().Generation(), "the active generation must not move on a failed reload")

		_, err = convCall(t, proc, convRoleB)
		require.ErrorIs(t, err, handler.ErrRoleNotPermitted, "a rejected object must not open the newly named role")
		_, err = convCall(t, proc, convRoleA)
		require.NoError(t, err, "the last-good snapshot keeps serving through the bad object")
	}

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 3) // one initial good allow + one good allow per bad variant
	for _, is := range issues {
		assert.Equal(t, genGood, is.gen, "every issuance stayed on the last-good generation")
		assert.Equal(t, convRoleA, is.role)
		assert.Equal(t, convSessionV1, is.sessionName)
	}
	for _, rec := range convRecords(t, sink) {
		if rec["decision"] == "allow" {
			assert.Equal(t, float64(genGood), rec["configVersion"])
		}
	}
}

// A fetch/transport failure during refresh is the other half of fail-safe
// reload: the previous good snapshot keeps serving and issuing.
func TestSnapshotConvergence_05b_FetchFailureKeepsLastGoodSnapshot(t *testing.T) {
	t.Parallel()
	good := convMappingOverlay(convRoleA, convSessionV1, convPolicyV1)
	var fail atomic.Bool
	var payload atomic.Pointer[string]
	payload.Store(&good)
	p := config.NewProvider(convBaseCfg(t), time.Hour, "json", func(context.Context) ([]byte, error) {
		if fail.Load() {
			return nil, errors.New("s3 GetObject throttled")
		}
		return []byte(*payload.Load()), nil
	})
	require.NoError(t, p.Refresh(context.Background()))
	genGood := p.Get().Generation()

	cons := newConvConsumer(t)
	proc := convProcessor(p, cons, &fakeAuditSink{})

	_, err := convCall(t, proc, convRoleA)
	require.NoError(t, err)

	fail.Store(true)
	require.Error(t, p.Refresh(context.Background()))
	assert.Equal(t, genGood, p.Get().Generation())

	_, err = convCall(t, proc, convRoleA)
	require.NoError(t, err, "a failed fetch must not interrupt issuance on the last-good snapshot")
	for _, is := range cons.issuesSnapshot() {
		assert.Equal(t, genGood, is.gen)
		assert.Equal(t, convRoleA, is.role)
	}
}

// ---------- scenario 6: no cross-version stitching during a switch ----------

// The request is held inside the STS call while the Provider swaps to a new
// generation; everything the issuance observed must remain the settled v1
// tuple. The new generation may only serve later requests.
func TestSnapshotConvergence_06a_ReloadDuringSTSKeepsOneSnapshot(t *testing.T) {
	t.Parallel()
	p, payload := convReloadable(t, convBaseCfg(t), convMappingOverlay(convRoleA, convSessionV1, convPolicyV1))
	genV1 := p.Get().Generation()

	cons := newConvConsumer(t)
	cons.entered = make(chan struct{}, 1)
	cons.gate = make(chan struct{})
	proc := convProcessor(p, cons, &fakeAuditSink{})

	done := make(chan struct{})
	var creds *handler.IssuedCredentials
	var reqErr error
	go func() {
		defer close(done)
		creds, reqErr = convCall(t, proc, convRoleA)
	}()

	select {
	case <-cons.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("request never reached the STS seam")
	}

	v2 := convMappingOverlay(convRoleB, convSessionV2, convPolicyV2)
	payload.Store(&v2)
	require.NoError(t, p.Refresh(context.Background()))
	genV2 := p.Get().Generation()
	require.Greater(t, genV2, genV1)

	close(cons.gate)
	<-done
	require.NoError(t, reqErr)
	require.NotNil(t, creds)

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 1)
	assert.Equal(t, convRoleA, issues[0].role, "the in-flight request must not be redirected to the new role")
	assert.Equal(t, convSessionV1, issues[0].sessionName, "no old-subject/new-session-name stitch")
	assert.Equal(t, convPolicyV1, issues[0].policy, "no old-subject/new-policy stitch")
	assert.Equal(t, genV1, issues[0].gen, "the STS seam observed the settled snapshot after the swap")

	// The next requests are fully on the new generation.
	_, err := convCall(t, proc, convRoleA)
	require.ErrorIs(t, err, handler.ErrRoleNotPermitted, "v2 revoked ConvA")
	_, err = convCall(t, proc, convRoleB)
	require.NoError(t, err, "v2 grants ConvB")
	issues = cons.issuesSnapshot()
	require.Len(t, issues, 2)
	assert.Equal(t, convRoleB, issues[1].role)
	assert.Equal(t, convSessionV2, issues[1].sessionName)
	assert.Equal(t, convPolicyV2, issues[1].policy)
	assert.Equal(t, genV2, issues[1].gen)
}

// Same guarantee at the tag-read seam: a request held reading role tags while a
// reload turns the same role into an explicit-only mapping must finish on the
// snapshot it settled on.
func TestSnapshotConvergence_06b_ReloadDuringTagReadKeepsOneSnapshot(t *testing.T) {
	t.Parallel()
	p, payload := convReloadable(t, convBaseCfg(t), convTagOverlay)
	genV1 := p.Get().Generation()

	cons := newConvConsumer(t)
	cons.tags = map[string]string{"aow/subject": "org/repo"}
	cons.entered = make(chan struct{}, 1)
	cons.gate = make(chan struct{})
	proc := handler.NewRequestProcessor(p, cons, &tagModeExtractor{claims: convTagClaims()}, &fakeAuditSink{}, "test")

	done := make(chan struct{})
	var reqErr error
	go func() {
		defer close(done)
		_, reqErr = proc.ProcessRequest(context.Background(),
			&handler.RequestData{Token: "t", Role: convRoleA},
			validator.ExtractionInput{Token: "t"}, "conv-tag-gate", noopLogger())
	}()

	select {
	case <-cons.entered:
	case <-time.After(10 * time.Second):
		t.Fatal("request never reached the role-tag read seam")
	}

	// v2 explicitly maps ConvA: under the new snapshot it is no longer
	// tag-grantable through the supplemental path.
	v2 := convMappingOverlay(convRoleA, convSessionV2, convPolicyV2)
	payload.Store(&v2)
	require.NoError(t, p.Refresh(context.Background()))
	require.Greater(t, p.Get().Generation(), genV1)

	close(cons.gate)
	<-done
	require.NoError(t, reqErr, "the request settled on v1 must complete on v1 where tags grant the role")

	issues := cons.issuesSnapshot()
	require.Len(t, issues, 1)
	assert.Equal(t, genV1, issues[0].gen, "tag resolution and issuance stayed on the pinned v1 snapshot")
}

// Concurrent hammer: a refresher oscillates the payload between two
// generations while many workers request both roles. Every recorded STS call
// must pair one generation with exactly that generation's role/name/policy —
// the cross-version stitch is the illegal combination the snapshot pin forbids.
func TestSnapshotConvergence_06c_ConcurrentSwitchNeverStitches(t *testing.T) {
	silenceDefaultLogger(t)

	base := convBaseCfg(t)
	v1 := convMappingOverlay(convRoleA, convSessionV1, convPolicyV1)
	v2 := convMappingOverlay(convRoleB, convSessionV2, convPolicyV2)
	var fetchCalls atomic.Int64
	p := config.NewProvider(base, time.Hour, "json", func(context.Context) ([]byte, error) {
		if fetchCalls.Add(1)%2 == 0 {
			return []byte(v2), nil
		}
		return []byte(v1), nil
	})
	require.NoError(t, p.Refresh(context.Background())) // fetch call 1 -> v1 -> generation 1

	cons := newConvConsumer(t)
	proc := convProcessor(p, cons, &fakeAuditSink{})

	stop := make(chan struct{})
	var refWG sync.WaitGroup
	refWG.Add(1)
	go func() {
		defer refWG.Done()
		for {
			select {
			case <-stop:
				return
			default:
				if err := p.Refresh(context.Background()); err != nil {
					t.Errorf("concurrent refresh failed: %v", err)
					return
				}
			}
		}
	}()

	const workers, iters = 12, 20
	var wg sync.WaitGroup
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range iters {
				for _, role := range []string{convRoleA, convRoleB} {
					_, _ = proc.ProcessRequest(context.Background(),
						&handler.RequestData{Role: role},
						validator.ExtractionInput{Token: "t"}, "conv-concurrent", noopLogger())
				}
			}
		}()
	}
	wg.Wait()
	close(stop)
	refWG.Wait()

	issues := cons.issuesSnapshot()
	require.NotEmpty(t, issues, "the hammer must produce issuances on both paths")

	seenGenerations := make(map[uint64]bool)
	sawOdd, sawEven := false, false
	for _, is := range issues {
		seenGenerations[is.gen] = true
		// Generation numbering is aligned with fetch-call parity: the initial
		// refresh is call 1 (odd -> v1, gen 1); each swap increments the counter.
		if is.gen%2 == 1 {
			sawOdd = true
			assert.Equal(t, convRoleA, is.role, "cross-version stitch: role disagrees with generation %d", is.gen)
			assert.Equal(t, convSessionV1, is.sessionName)
			assert.Equal(t, convPolicyV1, is.policy)
		} else {
			sawEven = true
			assert.Equal(t, convRoleB, is.role, "cross-version stitch: role disagrees with generation %d", is.gen)
			assert.Equal(t, convSessionV2, is.sessionName)
			assert.Equal(t, convPolicyV2, is.policy)
		}
	}
	assert.True(t, sawOdd, "expected issuances pinned to an odd (ConvA/v1) generation")
	assert.True(t, sawEven, "expected issuances pinned to an even (ConvB/v2) generation")
	t.Logf("convergence hammer: %d STS issuances across %d generations; no cross-version stitch",
		len(issues), len(seenGenerations))
}
