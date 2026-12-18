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
	"errors"
	"fmt"
	"os"
	"strings"
	"time"
)

const (
	// defaultNydusGenerationFile holds the ID that nydus-snapshotter.sh writes
	// each time it starts containerd-nydus-grpc. FUSE mounts from an earlier
	// nydusd do not survive a restart.
	defaultNydusGenerationFile = "/run/containerd-nydus/generation"

	// generationPollInterval is how often the plugin checks the generation file.
	generationPollInterval = 2 * time.Second

	// startupPollInterval is how often the plugin checks the generation file
	// while waiting for it at startup.
	startupPollInterval = 100 * time.Millisecond
)

// readGeneration returns the nydus-snapshotter generation ID in path, or "" if
// path does not exist or is empty.
func readGeneration(path string) (string, error) {
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("reading nydus generation file: %w", err)
	}
	return strings.TrimSpace(string(b)), nil
}

// waitGeneration reads the generation ID in path on each tick until the file
// has one or ctx ends.
func waitGeneration(ctx context.Context, path string, tick <-chan time.Time) (string, error) {
	for {
		gen, err := readGeneration(path)
		if err != nil || gen != "" {
			return gen, err
		}
		select {
		case <-tick:
		case <-ctx.Done():
			return "", fmt.Errorf("waiting for nydus generation file %s: %w", path, ctx.Err())
		}
	}
}

// watchGeneration reads the generation ID in path on each tick. It returns nil
// when ctx ends, and an error once the ID is no longer gen.
func watchGeneration(ctx context.Context, path, gen string, tick <-chan time.Time) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-tick:
		}
		got, err := readGeneration(path)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		if got != gen {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("nydus generation changed from %q to %q", gen, got)
		}
	}
}

// startGeneration waits up to timeout for the generation file and returns its ID.
func startGeneration(ctx context.Context, path string, timeout time.Duration) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(startupPollInterval)
	defer ticker.Stop()
	return waitGeneration(ctx, path, ticker.C)
}
