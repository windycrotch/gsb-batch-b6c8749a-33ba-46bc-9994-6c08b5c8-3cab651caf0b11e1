package controller

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
	istiosecurityv1 "istio.io/client-go/pkg/apis/security/v1"
	appsv1 "k8s.io/api/apps/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	securityv1alpha1 "github.com/kubewarden/network-enforcer/api/v1alpha1"
)

// setPolicyAppSelector changes the rendered selector carried by the WNP
// spec (the selector the controller copies into the data-plane policy).
func setPolicyAppSelector(wnp *securityv1alpha1.WorkloadNetworkPolicy, app string) {
	if wnp.Spec.IsKubernetesBackend() {
		wnp.Spec.Kubernetes.PodSelector.MatchLabels["app"] = app
	} else {
		wnp.Spec.Istio.Selector.MatchLabels["app"] = app
	}
}

// requirePolicyWithdrawn asserts that no data-plane policy remains for the
// WNP name.
func requirePolicyWithdrawn(
	t *testing.T,
	r *WorkloadNetworkPolicyReconciler,
	wnp *securityv1alpha1.WorkloadNetworkPolicy,
) {
	t.Helper()
	err := r.Get(t.Context(), wnp.NamespacedName(), renderedPolicyObject(wnp.Spec.Backend))
	require.True(t, apierrors.IsNotFound(err), "expected %s policy to be withdrawn, got %v",
		wnp.Spec.Backend, err)
}

// TestDriftWithdrawsProtectPolicy covers A2: when the target workload's pod
// template labels (or equivalently the WNP selector) stop matching, protect
// mode must remove the stale enforcing policy and report the mismatch reason.
func TestDriftWithdrawsProtectPolicy(t *testing.T) {
	t.Parallel()
	for _, backend := range []securityv1alpha1.PolicyBackend{
		securityv1alpha1.PolicyBackendKubernetes, securityv1alpha1.PolicyBackendIstio,
	} {
		for _, driftKind := range []string{"workload-labels", "wnp-selector"} {
			t.Run(string(backend)+"/"+driftKind, func(t *testing.T) {
				t.Parallel()
				wnp := scopePolicy(backend)
				target := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
					map[string]string{"app": "web"})
				r := newTestWNPreconciler(t, wnp, target)
				require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
				requireRenderedScopePolicy(t, r, wnp)

				switch driftKind {
				case "workload-labels":
					require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(target), target))
					deployment, ok := target.(*appsv1.Deployment)
					require.True(t, ok)
					deployment.Spec.Template.Labels["app"] = "drifted"
					require.NoError(t, r.Update(t.Context(), deployment))
				case "wnp-selector":
					setPolicyAppSelector(wnp, "drifted")
					wnp.Generation++
					require.NoError(t, r.Update(t.Context(), wnp))
				}

				condition := reconcileScopePolicy(t, r, wnp)
				require.Equal(t, metav1.ConditionFalse, condition.Status)
				require.Equal(t, reasonSelectorDoesNotMatchTarget, condition.Reason)
				require.Contains(t, condition.Message, "Deployment default/web")
				require.Equal(t, wnp.Generation, condition.ObservedGeneration)
				requirePolicyWithdrawn(t, r, wnp)
				require.InDelta(t, 0, testutil.ToFloat64(r.selectorOverlaps), 0)

				// Repeated reconciliation of the same drifted state must not
				// rewrite the WNP status or touch the (absent) policy again.
				wnpRV := wnp.ResourceVersion
				condition = reconcileScopePolicy(t, r, wnp)
				require.Equal(t, reasonSelectorDoesNotMatchTarget, condition.Reason)
				require.Equal(t, wnpRV, wnp.ResourceVersion)
				requirePolicyWithdrawn(t, r, wnp)
				require.InDelta(t, 0, testutil.ToFloat64(r.selectorOverlaps), 0)
			})
		}
	}
}

// TestDriftMonitorKeepsDryRunForm covers A3: in monitor mode a drifted scope
// keeps the observable dry-run form — Istio AuthorizationPolicy with the
// dry-run annotation, Kubernetes no NetworkPolicy.
func TestDriftMonitorKeepsDryRunForm(t *testing.T) {
	t.Parallel()
	for _, backend := range []securityv1alpha1.PolicyBackend{
		securityv1alpha1.PolicyBackendKubernetes, securityv1alpha1.PolicyBackendIstio,
	} {
		t.Run(string(backend), func(t *testing.T) {
			t.Parallel()
			wnp := scopePolicy(backend)
			wnp.Spec.Mode = securityv1alpha1.WorkloadNetworkPolicyModeMonitor
			target := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
				map[string]string{"app": "web"})
			r := newTestWNPreconciler(t, wnp, target)
			// Monitor starts without an enforcing Kubernetes policy and with
			// the dry-run Istio policy.
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			requirePolicyMode(t, r, wnp)

			// Drift the target labels so the selector no longer matches.
			require.NoError(t, r.Get(t.Context(), client.ObjectKeyFromObject(target), target))
			deployment, ok := target.(*appsv1.Deployment)
			require.True(t, ok)
			deployment.Spec.Template.Labels["app"] = "drifted"
			require.NoError(t, r.Update(t.Context(), deployment))

			condition := reconcileScopePolicy(t, r, wnp)
			require.Equal(t, metav1.ConditionFalse, condition.Status)
			require.Equal(t, reasonSelectorDoesNotMatchTarget, condition.Reason)
			requirePolicyMode(t, r, wnp)

			if backend == securityv1alpha1.PolicyBackendIstio {
				var ap istiosecurityv1.AuthorizationPolicy
				require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), &ap))
				require.Equal(t, "true", ap.Annotations[istioDryRunAnnotationKey])
				require.Equal(t, wnp.Spec.Istio.Selector.MatchLabels["app"],
					ap.Spec.GetSelector().GetMatchLabels()["app"])
			} else {
				err := r.Get(t.Context(), wnp.NamespacedName(), &networkingv1.NetworkPolicy{})
				require.True(t, apierrors.IsNotFound(err))
			}
		})
	}
}

// TestDriftForeignPolicyRejected covers A6 together with the drift path: a
// same-name policy that is not controlled by the WNP must block the
// withdrawal, remain byte-for-byte at its resource version, and surface
// PolicyOwnershipConflict on Ready.
func TestDriftForeignPolicyRejected(t *testing.T) {
	t.Parallel()
	for _, backend := range []securityv1alpha1.PolicyBackend{
		securityv1alpha1.PolicyBackendKubernetes, securityv1alpha1.PolicyBackendIstio,
	} {
		for _, mode := range []securityv1alpha1.WorkloadNetworkPolicyMode{
			securityv1alpha1.WorkloadNetworkPolicyModeProtect,
			securityv1alpha1.WorkloadNetworkPolicyModeMonitor,
		} {
			t.Run(string(backend)+"/"+string(mode), func(t *testing.T) {
				t.Parallel()
				// Start from a matching protect reconciliation so the
				// same-name data-plane object exists and is owned by the WNP.
				wnp := scopePolicy(backend)
				target := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
					map[string]string{"app": "web"})
				r := newTestWNPreconciler(t, wnp, target)
				require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)

				// Turn the rendered object into a foreign occupant by dropping
				// its controller owner reference.
				policy := renderedPolicyObject(backend)
				require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), policy))
				policy.SetOwnerReferences(nil)
				require.NoError(t, r.Update(t.Context(), policy))
				originalVersion := policy.GetResourceVersion()

				// Switch to the tested mode and drift the selector so the next
				// reconciliation wants to withdraw / re-render the object.
				wnp.Spec.Mode = mode
				setPolicyAppSelector(wnp, "drifted")
				wnp.Generation++
				require.NoError(t, r.Update(t.Context(), wnp))

				_, err := r.Reconcile(t.Context(), ctrl.Request{NamespacedName: wnp.NamespacedName()})
				require.ErrorContains(t, err, "not controlled by this WorkloadNetworkPolicy")

				require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), wnp))
				condition := apiMeta.FindStatusCondition(wnp.Status.Conditions, conditionReady)
				require.NotNil(t, condition)
				require.Equal(t, metav1.ConditionFalse, condition.Status)
				require.Equal(t, reasonPolicyOwnershipConflict, condition.Reason)
				require.Equal(t, wnp.Generation, condition.ObservedGeneration)
				require.Contains(t, condition.Message, wnp.NamespacedName().String())

				foreign := renderedPolicyObject(backend)
				require.NoError(t, r.Get(t.Context(), wnp.NamespacedName(), foreign))
				require.Equal(t, originalVersion, foreign.GetResourceVersion())
				require.InDelta(t, 0, testutil.ToFloat64(r.selectorOverlaps), 0)
			})
		}
	}
}

// TestDriftRecoveryRestoresRendering covers A8: after drift withdraws the
// policy, restoring the labels (selector match) makes the controller render
// the spec-consistent policy again without deleting the WNP.
func TestDriftRecoveryRestoresRendering(t *testing.T) {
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
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)

			setPolicyAppSelector(wnp, "drifted")
			wnp.Generation++
			require.NoError(t, r.Update(t.Context(), wnp))
			require.Equal(t, reasonSelectorDoesNotMatchTarget, reconcileScopePolicy(t, r, wnp).Reason)
			requirePolicyWithdrawn(t, r, wnp)

			setPolicyAppSelector(wnp, "web")
			wnp.Generation++
			require.NoError(t, r.Update(t.Context(), wnp))
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			require.Equal(t, reasonSelectorScopeValid,
				apiMeta.FindStatusCondition(wnp.Status.Conditions, conditionReady).Reason)
			requireRenderedScopePolicy(t, r, wnp)
			requirePolicyMode(t, r, wnp)
		})
	}
}

// TestTargetDeleteRecreateRecovers covers A8's delete-and-recreate path:
// while the target is absent the WNP reports TargetNotFound and keeps its
// (scope-empty) rendered policy; recreating the matching workload restores
// Ready=True and the rendered policy.
func TestTargetDeleteRecreateRecovers(t *testing.T) {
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
			require.Equal(t, metav1.ConditionTrue, reconcileScopePolicy(t, r, wnp).Status)
			requireRenderedScopePolicy(t, r, wnp)

			require.NoError(t, r.Delete(t.Context(), target))
			condition := reconcileScopePolicy(t, r, wnp)
			require.Equal(t, metav1.ConditionFalse, condition.Status)
			require.Equal(t, reasonTargetNotFound, condition.Reason)
			// With no selectable workload the rendered policy stays in place
			// (its selector matches nothing); reconciliation does not fail.
			requireRenderedScopePolicy(t, r, wnp)

			recreated := scopeWorkload(wnp.Spec.TargetRef.Kind, "web", wnp.Namespace,
				map[string]string{"app": "web"})
			require.NoError(t, r.Create(t.Context(), recreated))
			condition = reconcileScopePolicy(t, r, wnp)
			require.Equal(t, metav1.ConditionTrue, condition.Status)
			require.Equal(t, reasonSelectorScopeValid, condition.Reason)
			require.Equal(t, wnp.Generation, condition.ObservedGeneration)
			requireRenderedScopePolicy(t, r, wnp)
		})
	}
}
