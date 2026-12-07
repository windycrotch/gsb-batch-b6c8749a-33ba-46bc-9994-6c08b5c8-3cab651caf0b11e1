package controller

import (
	"context"
	"fmt"

	"github.com/go-logr/logr"
	networkingv1 "k8s.io/api/networking/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	securityv1alpha1 "github.com/kubewarden/network-enforcer/api/v1alpha1"
)

func (r *WorkloadNetworkPolicyReconciler) reconcileK8sPolicy(
	ctx context.Context,
	log logr.Logger,
	wnp *securityv1alpha1.WorkloadNetworkPolicy,
	withdraw bool,
) error {
	np := &networkingv1.NetworkPolicy{
		Name:      wnp.Name,
		Namespace: wnp.Namespace,
	}
	err := r.Get(ctx, wnp.NamespacedName(), np)
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to get NetworkPolicy: %w", err)
	}
	if err == nil && !metav1.IsControlledBy(np, wnp) {
		// The same-name NetworkPolicy exists but is owned by something else:
		// never take it over, delete it, or rewrite it.
		return &policyOwnershipConflictError{kind: "NetworkPolicy", key: wnp.NamespacedName()}
	}

	// Monitor mode never retains a Kubernetes NetworkPolicy. A selector
	// mismatch in protect mode withdraws the stale enforcing policy. Both
	// paths remove only a policy this WNP controls; the ownership check
	// above rejects foreign objects before any delete.
	if wnp.Spec.Mode == securityv1alpha1.WorkloadNetworkPolicyModeMonitor || withdraw {
		if apierrors.IsNotFound(err) {
			return nil
		}
		log.Info("Deleting NetworkPolicy", "name", np.Name, "namespace", np.Namespace)
		if err := r.Delete(ctx, np); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete NetworkPolicy: %w", err)
		}
		return nil
	}
	return r.reconcileProtect(ctx, log, wnp, np)
}

func (r *WorkloadNetworkPolicyReconciler) reconcileProtect(
	ctx context.Context,
	log logr.Logger,
	wnp *securityv1alpha1.WorkloadNetworkPolicy,
	np *networkingv1.NetworkPolicy,
) error {
	if _, err := controllerutil.CreateOrUpdate(ctx, r.Client, np, func() error {
		wnp.Spec.Kubernetes.DeepCopyInto(&np.Spec)
		setManagedByLabel(np)

		return controllerutil.SetControllerReference(wnp, np, r.Scheme)
	}); err != nil {
		return fmt.Errorf("failed to reconcile NetworkPolicy: %w", err)
	}

	log.Info("Reconciled NetworkPolicy", "name", np.Name, "namespace", np.Namespace)
	return nil
}
