// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package main

import (
	"context"
	"log/slog"
	"math"
	"math/rand/v2"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

const (
	// substrateEnabledNodeLabel marks a node where atelet is installed.
	substrateEnabledNodeLabel = "ate.dev/substrate-enabled"

	// substrateEnabledNodeLabelValue is the value written to substrateEnabledNodeLabel.
	substrateEnabledNodeLabelValue = "true"

	// nodeLabelFieldManager identifies atelet's Node label patches in managedFields.
	nodeLabelFieldManager = "atelet"

	// nodeLabelMaxStartupJitter bounds the random startup delay to spread
	// Node API requests after a fleet restart.
	nodeLabelMaxStartupJitter = 30 * time.Second

	// nodeLabelRequestTimeout bounds each Get or Patch request while applying
	// the startup label.
	nodeLabelRequestTimeout = 10 * time.Second

	// nodeLabelCleanupTimeout bounds label removal during graceful shutdown.
	nodeLabelCleanupTimeout = 10 * time.Second
)

var (
	// addNodeLabelPatch sets substrateEnabledNodeLabel on a Node via RFC 7396 merge patch.
	addNodeLabelPatch = []byte(`{"metadata":{"labels":{"` + substrateEnabledNodeLabel + `":"` + substrateEnabledNodeLabelValue + `"}}}`)

	// removeNodeLabelPatch deletes substrateEnabledNodeLabel from a Node via RFC 7396 merge patch.
	removeNodeLabelPatch = []byte(`{"metadata":{"labels":{"` + substrateEnabledNodeLabel + `":null}}}`)

	// nodeLabelBackoff configures capped exponential backoff for Node label
	// requests. Steps is unbounded so Cap governs the ceiling while
	// DelayFunc().Until retries until the context expires.
	nodeLabelBackoff = wait.Backoff{
		Duration: time.Second,
		Factor:   2,
		Jitter:   0.2,
		Steps:    math.MaxInt,
		Cap:      2 * time.Minute,
	}
)

// nodeLabeler maintains substrateEnabledNodeLabel for a single Kubernetes Node.
type nodeLabeler struct {
	nodes    corev1.NodeInterface
	nodeName string
}

// newNodeLabeler returns a nodeLabeler for nodeName.
func newNodeLabeler(nodes corev1.NodeInterface, nodeName string) *nodeLabeler {
	return &nodeLabeler{
		nodes:    nodes,
		nodeName: nodeName,
	}
}

// startNodeLabeler marks nodeName as Substrate-enabled in the background and
// removes the label when ctx is canceled. The returned channel closes once
// cleanup returns.
func startNodeLabeler(ctx context.Context, nodes corev1.NodeInterface, nodeName string) <-chan struct{} {
	done := make(chan struct{})
	labeler := newNodeLabeler(nodes, nodeName)
	go func() {
		defer close(done)
		labeler.run(ctx)
	}()

	return done
}

// run applies the node label after startup jitter, waits for shutdown, and
// removes the label before returning.
func (l *nodeLabeler) run(ctx context.Context) {
	if waitStartupJitter(ctx, nodeLabelMaxStartupJitter) {
		l.ensure(ctx)
		<-ctx.Done()
	}
	l.remove(ctx)
}

// ensure patches substrateEnabledNodeLabel onto the node, retrying with
// backoff until the label is present or ctx is canceled.
func (l *nodeLabeler) ensure(ctx context.Context) {
	// Until returns only once the label is present or ctx is canceled.
	_ = nodeLabelBackoff.DelayFunc().Until(ctx, true, true, func(ctx context.Context) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		requestCtx, cancel := context.WithTimeout(ctx, nodeLabelRequestTimeout)
		defer cancel()

		node, err := l.nodes.Get(requestCtx, l.nodeName, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			slog.WarnContext(ctx, "Failed to get node for labeling",
				slog.String("node", l.nodeName),
				slog.Any("err", err))
			return false, nil
		}

		if node.Labels[substrateEnabledNodeLabel] == substrateEnabledNodeLabelValue {
			return true, nil
		}

		_, err = l.nodes.Patch(
			requestCtx,
			l.nodeName,
			types.MergePatchType,
			addNodeLabelPatch,
			metav1.PatchOptions{FieldManager: nodeLabelFieldManager},
		)
		if err != nil {
			if ctx.Err() != nil {
				return false, ctx.Err()
			}
			slog.WarnContext(ctx, "Failed to label Substrate node",
				slog.String("node", l.nodeName),
				slog.Any("err", err))
			return false, nil
		}

		slog.InfoContext(ctx, "Labeled node as Substrate-enabled",
			slog.String("node", l.nodeName),
			slog.String("label", substrateEnabledNodeLabel))
		return true, nil
	})
}

// remove deletes substrateEnabledNodeLabel from the node during shutdown,
// retrying within nodeLabelCleanupTimeout on a context detached from shutdown
// cancellation.
func (l *nodeLabeler) remove(ctx context.Context) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), nodeLabelCleanupTimeout)
	defer cancel()

	err := nodeLabelBackoff.DelayFunc().Until(cleanupCtx, true, true, func(ctx context.Context) (bool, error) {
		_, err := l.nodes.Patch(
			ctx,
			l.nodeName,
			types.MergePatchType,
			removeNodeLabelPatch,
			metav1.PatchOptions{FieldManager: nodeLabelFieldManager},
		)
		if err == nil {
			slog.InfoContext(ctx, "Removed Substrate node label",
				slog.String("node", l.nodeName),
				slog.String("label", substrateEnabledNodeLabel))
			return true, nil
		}
		if apierrors.IsNotFound(err) {
			return true, nil
		}

		slog.WarnContext(ctx, "Failed to remove Substrate node label",
			slog.String("node", l.nodeName),
			slog.Any("err", err))
		return false, nil
	})
	if err != nil {
		slog.ErrorContext(cleanupCtx, "Substrate node label removal timed out",
			slog.String("node", l.nodeName),
			slog.Any("err", err))
	}
}

// waitStartupJitter sleeps for a random duration in (0, maxDelay] and reports
// whether the delay elapsed before ctx was canceled.
func waitStartupJitter(ctx context.Context, maxDelay time.Duration) bool {
	if ctx.Err() != nil {
		return false
	}

	timer := time.NewTimer(time.Nanosecond + rand.N(maxDelay))
	defer timer.Stop()

	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
