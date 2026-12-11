// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controllers

import (
	"context"
	"encoding/pem"
	"fmt"
	"log/slog"
	"strings"

	"go.ate.dev/substrate/internal/clustertrustbundle"
	"go.ate.dev/substrate/internal/localca"
	certsv1 "k8s.io/api/certificates/v1"
	certsv1beta1 "k8s.io/api/certificates/v1beta1"
	corev1 "k8s.io/api/core/v1"
	k8errors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	certsv1ac "k8s.io/client-go/applyconfigurations/certificates/v1"
	certsv1beta1ac "k8s.io/client-go/applyconfigurations/certificates/v1beta1"
	"k8s.io/client-go/discovery"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// EgressMITMTrustReconciler derives a ClusterTrustBundle from the egress MITM
// CA pool.
type EgressMITMTrustReconciler struct {
	client.Client

	// SystemNamespace is the namespace holding the egress MITM CA pool Secret.
	SystemNamespace string
	bundleV1        bool
}

// EgressMITMCAPoolRef names the Secret holding the CA pool the egress gateway
// signs per-SNI leaves with.
func EgressMITMCAPoolRef(systemNamespace string) types.NamespacedName {
	const egressMITMCAPoolSecret = "egress-mitm-ca-pool"
	return types.NamespacedName{Namespace: systemNamespace, Name: egressMITMCAPoolSecret}
}

// resourceNames covers list and watch because the manager's cache selects the
// Secret by metadata.name (managerOptions in main.go), which the apiserver
// authorizes as a request for that one name. Without the selector the grant
// would deny them.
//
//+kubebuilder:rbac:groups=core,resources=secrets,resourceNames=egress-mitm-ca-pool,verbs=get;list;watch,namespace=ate-system
//+kubebuilder:rbac:groups=certificates.k8s.io,resources=clustertrustbundles,verbs=get;list;watch;create;update;patch;delete
//+kubebuilder:rbac:groups=certificates.k8s.io,resources=signers,resourceNames=egress-mitm.ate.dev/*,verbs=attest

func (r *EgressMITMTrustReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	log := log.FromContext(ctx)

	secret := &corev1.Secret{}
	if err := r.Get(ctx, req.NamespacedName, secret); err != nil {
		if k8errors.IsNotFound(err) {
			// The pool is gone, so the anchor goes with it. A ClusterTrustBundle
			// cannot take an OwnerReference on a namespaced Secret -- cluster-scoped
			// objects may not be owned by namespaced ones -- so nothing collects it
			// for us, and a bundle left behind keeps every consumer trusting a CA
			// that no longer has an owner but whose key may still exist somewhere.
			return ctrl.Result{}, r.deleteTrustBundle(ctx)
		}
		return ctrl.Result{}, fmt.Errorf("failed to get egress MITM CA pool %q: %w", req.NamespacedName, err)
	}
	if !secret.GetDeletionTimestamp().IsZero() {
		return ctrl.Result{}, r.deleteTrustBundle(ctx)
	}

	trustBundle, err := egressMITMTrustBundlePEM(ctx, secret)
	if err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to derive the egress MITM trust bundle from %q: %w", req.NamespacedName, err)
	}

	ctbAC := buildEgressMITMTrustBundleApplyConfig(trustBundle)
	var applyConfig runtime.ApplyConfiguration = ctbAC
	if !r.bundleV1 {
		applyConfig = certsv1beta1ac.ClusterTrustBundle(egressMITMTrustBundleName).
			WithLabels(ctbAC.Labels).
			WithSpec(certsv1beta1ac.ClusterTrustBundleSpec().WithSignerName(egressMITMSignerName).WithTrustBundle(trustBundle))
	}

	// Server-side apply rather than get-then-update: it creates and updates
	// through one call, and it reverts hand edits to the fields owned here
	// without clobbering anything a different manager legitimately set.
	const egressMITMTrustFieldOwner = "ate-egress-mitm-trust"
	if err := r.Apply(ctx, applyConfig, client.FieldOwner(egressMITMTrustFieldOwner), client.ForceOwnership); err != nil {
		return ctrl.Result{}, fmt.Errorf("failed to apply ClusterTrustBundle %q: %w", *ctbAC.Name, err)
	}
	log.Info("reconciled the egress MITM trust bundle",
		"name", *ctbAC.Name,
		"secret", req.NamespacedName.String())

	return ctrl.Result{}, nil
}

// egressMITMSignerName identifies the MITM CA's trust domain.
const egressMITMSignerName = "egress-mitm.ate.dev/mitm"

const egressMITMTrustBundleName = "egress-mitm.ate.dev:mitm:primary-bundle"

func buildEgressMITMTrustBundleApplyConfig(trustBundle string) *certsv1ac.ClusterTrustBundleApplyConfiguration {
	return certsv1ac.ClusterTrustBundle(egressMITMTrustBundleName).
		WithLabels(map[string]string{
			"podcert.ate.dev/canarying": "live",
		}).
		WithSpec(certsv1ac.ClusterTrustBundleSpec().
			WithSignerName(egressMITMSignerName).
			WithTrustBundle(trustBundle))
}

// egressMITMTrustBundlePEM renders the pool's root certificates, and nothing
// else, as the PEM blob a ClusterTrustBundle carries.
func egressMITMTrustBundlePEM(ctx context.Context, secret *corev1.Secret) (string, error) {
	// The key `kubectl-ate admin make-ca-pool` writes the marshaled pool under.
	const egressMITMCAPoolKey = "pool"

	wire, ok := secret.Data[egressMITMCAPoolKey]
	if !ok {
		return "", fmt.Errorf("secret has no %q key", egressMITMCAPoolKey)
	}
	pool, err := localca.Unmarshal(wire)
	if err != nil {
		return "", fmt.Errorf("parsing the CA pool: %w", err)
	}
	if len(pool.CAs) == 0 {
		return "", fmt.Errorf("the CA pool contains no CAs")
	}

	var b strings.Builder
	for _, ca := range pool.CAs {
		if ca.RootCertificate == nil {
			return "", fmt.Errorf("CA %q has no root certificate", ca.ID)
		}
		if localca.IsLegacyKey(ca.RootCertificate.PublicKey) {
			slog.WarnContext(ctx, "Egress MITM CA uses an insecure key type", slog.String("ca", ca.ID), slog.String("key", localca.KeyName(ca.RootCertificate.PublicKey)))
		}
		if err := pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: ca.RootCertificate.Raw}); err != nil {
			return "", fmt.Errorf("encoding the root certificate of CA %q: %w", ca.ID, err)
		}
	}
	return b.String(), nil
}

func (r *EgressMITMTrustReconciler) deleteTrustBundle(ctx context.Context) error {
	log := log.FromContext(ctx)

	obj := r.bundleObject()
	if err := r.Get(ctx, types.NamespacedName{Name: egressMITMTrustBundleName}, obj); err != nil {
		if k8errors.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("failed to get ClusterTrustBundle %q: %w", egressMITMTrustBundleName, err)
	}

	var ctb *certsv1.ClusterTrustBundle
	switch bundle := obj.(type) {
	case *certsv1.ClusterTrustBundle:
		ctb = bundle
	case *certsv1beta1.ClusterTrustBundle:
		ctb = clustertrustbundle.ToV1(bundle)
	}
	if ctb.Spec.SignerName != egressMITMSignerName {
		return fmt.Errorf("refusing to delete ClusterTrustBundle %q: signer is %q, not %q",
			egressMITMTrustBundleName, ctb.Spec.SignerName, egressMITMSignerName)
	}

	if err := r.Delete(ctx, obj, client.Preconditions{UID: &ctb.UID}); err != nil && !k8errors.IsNotFound(err) {
		return fmt.Errorf("failed to delete ClusterTrustBundle %q: %w", egressMITMTrustBundleName, err)
	}
	log.Info("deleted the egress MITM trust bundle; its CA pool is gone", "name", egressMITMTrustBundleName)
	return nil
}

func (r *EgressMITMTrustReconciler) bundleObject() client.Object {
	if r.bundleV1 {
		return &certsv1.ClusterTrustBundle{}
	}
	return &certsv1beta1.ClusterTrustBundle{}
}

func (r *EgressMITMTrustReconciler) SetupWithManager(mgr ctrl.Manager) error {
	disco, err := discovery.NewDiscoveryClientForConfig(mgr.GetConfig())
	if err != nil {
		return err
	}
	gv, err := clustertrustbundle.Discover(disco)
	if err != nil {
		return err
	}
	r.bundleV1 = gv == certsv1.SchemeGroupVersion

	poolRef := EgressMITMCAPoolRef(r.SystemNamespace)

	// The pool Secret is the only object reconciled from. The bundle is watched
	// as well so that deleting or hand-editing the derived object is reverted
	// rather than silently accepted.
	return ctrl.NewControllerManagedBy(mgr).
		Named("egressmitmtrust").
		For(&corev1.Secret{}, builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
			return obj.GetNamespace() == poolRef.Namespace && obj.GetName() == poolRef.Name
		}))).
		Watches(r.bundleObject(),
			handler.EnqueueRequestsFromMapFunc(func(context.Context, client.Object) []reconcile.Request {
				return []reconcile.Request{{NamespacedName: poolRef}}
			}),
			builder.WithPredicates(predicate.NewPredicateFuncs(func(obj client.Object) bool {
				return obj.GetName() == egressMITMTrustBundleName
			}))).
		Complete(r)
}
