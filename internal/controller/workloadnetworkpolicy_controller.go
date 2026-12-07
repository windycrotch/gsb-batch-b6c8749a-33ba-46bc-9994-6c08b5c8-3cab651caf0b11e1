package controller

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-logr/logr"
	"github.com/prometheus/client_golang/prometheus"
	istiosecurityv1 "istio.io/client-go/pkg/apis/security/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	apiMeta "k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	securityv1alpha1 "github.com/kubewarden/network-enforcer/api/v1alpha1"
)

const (
	reasonPolicyOwnershipConflict    = "PolicyOwnershipConflict"
	reasonPolicyReconciliationFailed = "PolicyReconciliationFailed"
)

type policyOwnershipConflictError struct {
	kind string
	key  client.ObjectKey
}

func (e *policyOwnershipConflictError) Error() string {
	return fmt.Sprintf("%s %s is not controlled by this WorkloadNetworkPolicy", e.kind, e.key)
}

// WorkloadNetworkPolicyReconciler reconciles WorkloadNetworkPolicy resources.
type WorkloadNetworkPolicyReconciler struct {
	client.Client

	Scheme *runtime.Scheme

	selectorOverlaps prometheus.Counter
	duplicateTargets prometheus.Counter
}

// +kubebuilder:rbac:groups=networkenforcer.kubewarden.io,resources=workloadnetworkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=pods,verbs=get;list;watch
// +kubebuilder:rbac:groups=apps,resources=deployments;statefulsets;daemonsets;replicasets,verbs=get;list;watch
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=security.istio.io,resources=authorizationpolicies,verbs=get;list;watch;create;update;patch;delete

// Reconcile handles WorkloadNetworkPolicy create / update / delete.
func (r *WorkloadNetworkPolicyReconciler) Reconcile(
	ctx context.Context,
	req ctrl.Request,
) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	var wnp securityv1alpha1.WorkloadNetworkPolicy
	if err := r.Get(ctx, req.NamespacedName, &wnp); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}

	conflict, conflicting, err := r.checkDuplicateTarget(ctx, &wnp)
	if err != nil {
		return ctrl.Result{}, err
	}
	if conflicting && !conflict.winner {
		return ctrl.Result{}, r.persistReadyCondition(ctx, req.NamespacedName, conflict.condition)
	}

	condition, err := r.reconcilePolicy(ctx, log, &wnp)
	if condition.Type == "" && !conflicting {
		return ctrl.Result{}, err
	}
	if conflicting {
		condition = conflict.condition
	}
	return ctrl.Result{}, errors.Join(err, r.persistReadyCondition(ctx, req.NamespacedName, condition))
}

// persistReadyCondition writes the Ready condition and retries optimistic-lock
// conflicts against a freshly fetched WNP. Each retry re-evaluates the
// condition transition against the latest persisted status, so a stale
// reconciliation result can never overwrite a newer status and the overlap /
// duplicate counters advance at most once per genuine transition.
func (r *WorkloadNetworkPolicyReconciler) persistReadyCondition(
	ctx context.Context,
	key types.NamespacedName,
	condition metav1.Condition,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest securityv1alpha1.WorkloadNetworkPolicy
		if err := r.Get(ctx, key, &latest); err != nil {
			return err
		}
		return r.updateReadyCondition(ctx, &latest, condition)
	})
}

// reconcilePolicy checks the policy scope and renders the data-plane object.
// It returns a zero condition when the policy state could not be evaluated.
func (r *WorkloadNetworkPolicyReconciler) reconcilePolicy(
	ctx context.Context,
	log logr.Logger,
	wnp *securityv1alpha1.WorkloadNetworkPolicy,
) (metav1.Condition, error) {
	condition, err := r.checkSelectorScope(ctx, wnp)
	if err != nil {
		return metav1.Condition{}, err
	}

	// The target workload's pod template labels no longer match the policy
	// selector. A policy rendered from the previous selector would keep
	// enforcing a scope the WNP no longer describes, so in protect mode the
	// stale rendered policy is withdrawn. In monitor mode the backend render
	// path keeps the observable dry-run form (Istio dry-run annotation; no
	// Kubernetes NetworkPolicy).
	withdrawStalePolicy := condition.Reason == reasonSelectorDoesNotMatchTarget &&
		wnp.Spec.Mode == securityv1alpha1.WorkloadNetworkPolicyModeProtect

	if wnp.Spec.IsKubernetesBackend() {
		err = r.reconcileK8sPolicy(ctx, log, wnp, withdrawStalePolicy)
	} else {
		err = r.reconcileIstioPolicy(ctx, wnp, withdrawStalePolicy)
	}
	if err != nil {
		reason := reasonPolicyReconciliationFailed
		if _, ok := errors.AsType[*policyOwnershipConflictError](err); ok {
			reason = reasonPolicyOwnershipConflict
		}
		condition = metav1.Condition{
			Type:               conditionReady,
			Status:             metav1.ConditionFalse,
			ObservedGeneration: wnp.Generation,
			Reason:             reason,
			Message:            err.Error(),
		}
	}

	return condition, err
}

// SetupWithManager sets up the controller with the Manager.
func (r *WorkloadNetworkPolicyReconciler) SetupWithManager(mgr ctrl.Manager) error {
	r.selectorOverlaps = newSelectorOverlapsCounter()
	if err := metrics.Registry.Register(r.selectorOverlaps); err != nil {
		return fmt.Errorf("failed to register selector overlap metric: %w", err)
	}
	r.duplicateTargets = newDuplicateTargetsCounter()
	if err := metrics.Registry.Register(r.duplicateTargets); err != nil {
		return fmt.Errorf("failed to register duplicate target metric: %w", err)
	}

	workloadHandler := handler.EnqueueRequestsFromMapFunc(r.policiesForWorkload)
	workloadChanges := builder.WithPredicates(selectorScopeWorkloadChanges())
	metadataChanges := builder.WithPredicates(selectorScopeMetadataChanges())
	builder := ctrl.NewControllerManagedBy(mgr).
		For(&securityv1alpha1.WorkloadNetworkPolicy{}).
		Watches(&securityv1alpha1.WorkloadNetworkPolicy{},
			r.duplicateTargetHandler(), workloadChanges).
		Owns(&networkingv1.NetworkPolicy{}).
		Watches(&appsv1.Deployment{}, workloadHandler, workloadChanges).
		Watches(&appsv1.StatefulSet{}, workloadHandler, workloadChanges).
		Watches(&appsv1.DaemonSet{}, workloadHandler, workloadChanges).
		Watches(&appsv1.ReplicaSet{}, workloadHandler, metadataChanges).
		Watches(&corev1.Pod{}, workloadHandler, metadataChanges)

	// we need to disable the watch on the resource if Istio is not installed in the cluster
	_, err := mgr.GetRESTMapper().RESTMapping(schema.GroupKind{
		Group: "security.istio.io",
		Kind:  "AuthorizationPolicy",
	}, "v1")
	switch {
	case err == nil:
		builder = builder.Owns(&istiosecurityv1.AuthorizationPolicy{})
	case apiMeta.IsNoMatchError(err):
		log.Log.WithName("workloadnetworkpolicy").Info(
			"Istio AuthorizationPolicy CRD not found, disabling AuthorizationPolicy watch",
		)
	default:
		return fmt.Errorf("unable to discover Istio AuthorizationPolicy CRD: %w", err)
	}

	return builder.Named("workloadnetworkpolicy").Complete(r)
}
