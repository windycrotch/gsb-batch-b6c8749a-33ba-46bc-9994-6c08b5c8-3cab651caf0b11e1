/*
Copyright 2024 chideat.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package clientset

import (
	"context"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Secret the client that knows how to interact with kubernetes to manage them
type Secret interface {
	// GetSecret get Secret from kubernetes with namespace and name
	GetSecret(ctx context.Context, namespace string, name string) (*corev1.Secret, error)
	// CreateSecret create the given Secret
	CreateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error
	// UpdateSecret update the given Secret
	UpdateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error
	// CreateOrUpdateSecret if the Secret already exists, update it, otherwise create it
	CreateOrUpdateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error
	// DeleteSecret delete Secret from kubernetes with namespace and name
	DeleteSecret(ctx context.Context, namespace string, name string) error
	// ListSecret get set of Secrets on a given namespace
	ListSecret(ctx context.Context, namespace string) (*corev1.SecretList, error)
	CreateIfNotExistsSecret(ctx context.Context, namespace string, secret *corev1.Secret) error
}

// SecretOption is the secret client interface implementation that using API calls to kubernetes.
type SecretOption struct {
	client client.Client
	logger logr.Logger
}

// NewSecret returns a new Secret client.
func NewSecret(kubeClient client.Client, logger logr.Logger) Secret {
	logger = logger.WithValues("service", "k8s.secret")
	return &SecretOption{
		client: kubeClient,
		logger: logger,
	}
}

func isRetryableSecretError(err error) bool {
	return errors.IsInternalError(err) ||
		errors.IsServerTimeout(err) ||
		errors.IsTimeout(err) ||
		errors.IsUnexpectedServerError(err) ||
		errors.IsServiceUnavailable(err)
}

// GetSecret implement the Secret.Interface
func (s *SecretOption) GetSecret(ctx context.Context, namespace string, name string) (*corev1.Secret, error) {
	secret := &corev1.Secret{}
	if err := s.client.Get(ctx, types.NamespacedName{
		Name:      name,
		Namespace: namespace,
	}, secret); err != nil {
		return nil, err
	}
	return secret, nil
}

// CreateSecret implement the Secret.Interface
func (s *SecretOption) CreateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error {
	return retry.OnError(retry.DefaultRetry, isRetryableSecretError, func() error {
		return s.client.Create(ctx, secret)
	})
}

// UpdateSecret implement the Secret.Interface
func (s *SecretOption) UpdateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error {
	return retry.OnError(retry.DefaultRetry, isRetryableSecretError, func() error {
		return s.client.Update(ctx, secret)
	})
}

// CreateIfNotExistsSecret implement the Secret.Interface
func (s *SecretOption) CreateIfNotExistsSecret(ctx context.Context, namespace string, secret *corev1.Secret) error {
	if _, err := s.GetSecret(ctx, namespace, secret.Name); err != nil {
		if errors.IsNotFound(err) {
			return s.CreateSecret(ctx, namespace, secret)
		}
		return err
	}
	return nil
}

// CreateOrUpdateSecret implement the Secret.Interface
func (s *SecretOption) CreateOrUpdateSecret(ctx context.Context, namespace string, secret *corev1.Secret) error {
	storedSecret, err := s.GetSecret(ctx, namespace, secret.Name)
	if err != nil {
		if errors.IsNotFound(err) {
			return s.CreateSecret(ctx, namespace, secret)
		}
		return err
	}
	// Adopt the stored version only for an object the caller built from scratch; an object
	// the caller read keeps its own version so a concurrent write surfaces as a conflict.
	if secret.ResourceVersion == "" {
		secret.ResourceVersion = storedSecret.ResourceVersion
	}
	return s.UpdateSecret(ctx, namespace, secret)
}

// DeleteSecret implement the Secret.Interface
func (s *SecretOption) DeleteSecret(ctx context.Context, namespace string, name string) error {
	secret := &corev1.Secret{}
	if err := s.client.Get(ctx, types.NamespacedName{
		Name:      name,
		Namespace: namespace,
	}, secret); err != nil {
		return err
	}
	return s.client.Delete(ctx, secret)
}

// ListSecret implement the Secret.Interface
func (s *SecretOption) ListSecret(ctx context.Context, namespace string) (*corev1.SecretList, error) {
	secrets := &corev1.SecretList{}
	err := s.client.List(ctx, secrets, &client.ListOptions{Namespace: namespace})
	return secrets, err
}
