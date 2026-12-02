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
	"encoding/json"
	"log/slog"
	"math/rand/v2"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	corev1 "k8s.io/client-go/kubernetes/typed/core/v1"
)

// substrateEnabledNodeLabel marks Substrate capability, not node health.
const substrateEnabledNodeLabel = "ate.dev/substrate-enabled"

// labelNode marks this node as Substrate-enabled and removes the label on shutdown.
func labelNode(
	ctx context.Context,
	nodes corev1.NodeInterface,
	nodeName string,
) {
	// Spread API requests after a fleet restart.
	timer := time.NewTimer(time.Nanosecond + rand.N(30*time.Second))
	defer timer.Stop()

	select {
	case <-ctx.Done():
	case <-timer.C:
	}

	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{
			"labels": map[string]string{
				substrateEnabledNodeLabel: "true",
			},
		},
	})
	if err != nil {
		slog.ErrorContext(ctx, "Failed to encode Substrate node label patch", slog.Any("err", err))
		return
	}

	backoff := wait.Backoff{
		Duration: time.Second,
		Factor:   2,
		Jitter:   0.2,
		Steps:    8,
		Cap:      2 * time.Minute,
	}
	err = backoff.DelayFunc().Until(ctx, true, true, func(ctx context.Context) (bool, error) {
		if err := ctx.Err(); err != nil {
			return false, err
		}

		requestCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()

		node, err := nodes.Get(requestCtx, nodeName, metav1.GetOptions{})
		if err != nil {
			if ctx.Err() == nil {
				slog.WarnContext(ctx, "Failed to get node for labeling",
					slog.String("node", nodeName),
					slog.Any("err", err))
			}
			return false, nil
		}

		if node.Labels[substrateEnabledNodeLabel] == "true" {
			return true, nil
		}

		_, err = nodes.Patch(
			requestCtx,
			nodeName,
			types.MergePatchType,
			patch,
			metav1.PatchOptions{},
		)
		if err != nil {
			if ctx.Err() == nil {
				slog.WarnContext(ctx, "Failed to label Substrate node",
					slog.String("node", nodeName),
					slog.Any("err", err))
			}
			return false, nil
		}

		return true, nil
	})
	if err != nil && !wait.Interrupted(err) {
		slog.ErrorContext(ctx, "Substrate node labeling stopped", slog.Any("err", err))
	}

	<-ctx.Done()

	patch, err = json.Marshal(map[string]any{
		"metadata": map[string]any{
			"labels": map[string]any{
				substrateEnabledNodeLabel: nil,
			},
		},
	})
	if err != nil {
		slog.ErrorContext(ctx, "Failed to encode Substrate node label removal", slog.Any("err", err))
		return
	}

	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()

	err = backoff.DelayFunc().Until(cleanupCtx, true, true, func(ctx context.Context) (bool, error) {
		_, err := nodes.Patch(
			ctx,
			nodeName,
			types.MergePatchType,
			patch,
			metav1.PatchOptions{},
		)
		if err == nil || apierrors.IsNotFound(err) {
			return true, nil
		}

		slog.WarnContext(ctx, "Failed to remove Substrate node label",
			slog.String("node", nodeName),
			slog.Any("err", err))
		return false, nil
	})
	if err != nil {
		slog.ErrorContext(cleanupCtx, "Substrate node label removal timed out",
			slog.String("node", nodeName),
			slog.Any("err", err))
	}
}
