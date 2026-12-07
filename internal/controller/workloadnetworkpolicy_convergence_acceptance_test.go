package controller

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	istiosecurityv1 "istio.io/client-go/pkg/apis/security/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	securityv1alpha1 "github.com/kubewarden/network-enforcer/api/v1alpha1"
)

// TestAcceptanceReadyConditionConflictRetry covers A7: when the Ready
// condition status patch hits an optimistic-lock conflict, Reconcile retries
// against a freshly fetched WNP and converges. The overlap counter increments
// exactly once (on the successful transition), and conditions unrelated to
// Ready survive the retry patch.
func TestAcceptanceReadyConditionConflictRetry(t *testing.T) {
	t.Parallel()

	wnp := scopePolicy(securityv1alpha1.PolicyBackendKubernetes)
	target := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
		map[string]string{"app": "web"})
	sibling := scopeWorkload(securityv1alpha1.WorkloadKindDeployment, "canary", wnp.Namespace,
		map[string]string{"app": "web"})
	r := newTestWNPreconciler(t, wnp, target, sibling)

	// A pre-existing unrelated condition must survive the conflict retry.
	wnp.Status.Conditions = []metav1.Condition{
		{Type: "Other", Status: metav1.ConditionTrue, Reason: "Unchanged"},
	}
	require.NoError(t, r.Status().Update(t.Context(), wnp))

	baseClient, ok := r.Client.(client.WithWatch)
	require.True(t, ok)

	var conflictPatches atomic.Int32
	r.Client = interceptor.NewClient(baseClient, interceptor.Funcs{
		SubResourcePatch: func(
			ctx context.Context,
			c client.Client,
			subresource string,
			obj client.Object,
			patch client.Patch,
			opts ...client.SubResourcePatchOption,
		) error {
			if subresource == "status" && conflictPatches.CompareAndSwap(0, 1) {
				return apierrors.NewConflict(
					schema.GroupResource{Group: securityv1alpha1.GroupVersion.Group, Resource: "workloadnetworkpolicies"},
					wnp.Name,
					errors.New("the object has been modified; please apply your changes to the latest version"),
				)
			}
			return c.SubResource(subresource).Patch(ctx, obj, patch, opts...)
		},
	})

	_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: wnp.NamespacedName()})
	require.NoError(t, err, "Reconcile should retry the conflicting status write to consistency")
	require.Equal(t, int32(1), conflictPatches.Load())

	require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), wnp))
	condition := apiMeta.FindStatusCondition(wnp.Status.Conditions, conditionReady)
	require.NotNil(t, condition)
	require.Equal(t, metav1.ConditionFalse, condition.Status)
	require.Equal(t, reasonSelectorOverlapsWorkload, condition.Reason)
	require.Contains(t, condition.Message, "Deployment default/canary")
	require.Equal(t, wnp.Generation, condition.ObservedGeneration)
	require.Equal(t, "Unchanged", apiMeta.FindStatusCondition(wnp.Status.Conditions, "Other").Reason)
	require.InDelta(t, 1, testutil.ToFloat64(r.selectorOverlaps), 0)

	// A second reconciliation of the same state is a no-op for the status
	// write and must not count the transition again.
	version := wnp.ResourceVersion
	_, err = r.Reconcile(t.Context(), ctrl.Request{NamespacedName: wnp.NamespacedName()})
	require.NoError(t, err)
	require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), wnp))
	require.Equal(t, version, wnp.ResourceVersion)
	require.InDelta(t, 1, testutil.ToFloat64(r.selectorOverlaps), 0)
}

// TestAcceptanceModeRoundTripConverges covers A5 through the Reconcile entry
// for both backends: protect renders enforcement, monitor removes the K8s
// NetworkPolicy / adds the Istio dry-run annotation, and returning to protect
// restores the enforcing form with the current WNP spec.
func TestAcceptanceModeRoundTripConverges(t *testing.T) {
	t.Parallel()
	for _, backend := range []securityv1alpha1.PolicyBackend{
		securityv1alpha1.PolicyBackendKubernetes, securityv1alpha1.PolicyBackendIstio,
	} {
		t.Run(string(backend), func(t *testing.T) {
			t.Parallel()
			wnp := scopePolicy(backend)
			target := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
				map[string]string{"app": "web"})
			r := newTestWNPreconciler(t, wnp, target)
			key := wnp.NamespacedName()

			// Initial protect: real enforcement rendered.
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			requirePolicyMode(t, r, wnp)
			requireRenderedScopePolicy(t, r, wnp)

			// protect -> monitor: no blocking form remains.
			wnp.Spec.Mode = securityv1alpha1.WorkloadNetworkPolicyModeMonitor
			wnp.Generation++
			require.NoError(t, r.Update(t.Context(), wnp))
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			requirePolicyMode(t, r, wnp)
			if backend == securityv1alpha1.PolicyBackendIstio {
				var ap istiosecurityv1.AuthorizationPolicy
				require.NoError(t, r.Get(t.Context(), key, &ap))
				require.Equal(t, "true", ap.Annotations[istioDryRunAnnotationKey])
			} else {
				err := r.Get(t.Context(), key, &networkingv1.NetworkPolicy{})
				require.True(t, apierrors.IsNotFound(err))
			}

			// monitor -> protect: enforcement restored and spec-consistent.
			wnp.Spec.Mode = securityv1alpha1.WorkloadNetworkPolicyModeProtect
			wnp.Generation++
			require.NoError(t, r.Update(t.Context(), wnp))
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			requirePolicyMode(t, r, wnp)
			requireRenderedScopePolicy(t, r, wnp)
			if backend == securityv1alpha1.PolicyBackendIstio {
				var ap istiosecurityv1.AuthorizationPolicy
				require.NoError(t, r.Get(t.Context(), key, &ap))
				require.NotContains(t, ap.Annotations, istioDryRunAnnotationKey)
			}
		})
	}
}
