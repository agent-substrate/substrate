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

package e2e

import (
	"context"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/ateclient"
)

// EnsureExternalVolumeClassAtespaceAccess grants atespace permission to
// reference className via its ExternalVolumeClassAccessPolicy. It does not
// revoke the grant on cleanup, making it safe for suite-shared atespaces used
// by parallel tests.
func EnsureExternalVolumeClassAtespaceAccess(ctx context.Context, t *testing.T, clients *Clients, className, atespace string) {
	t.Helper()
	if _, err := ateclient.AllowAtespaceOnExternalVolumeClass(ctx, clients.SubstrateAPI, className, atespace); err != nil {
		t.Fatalf("granting atespace %q access to ExternalVolumeClass %q: %v", atespace, className, err)
	}
}

// AllowAtespaceOnExternalVolumeClass grants atespace permission to reference
// className and, if the grant was newly added, registers a t.Cleanup to revoke
// it when t ends. Use this for per-test atespaces.
func AllowAtespaceOnExternalVolumeClass(ctx context.Context, t *testing.T, clients *Clients, className, atespace string) {
	t.Helper()
	added, err := ateclient.AllowAtespaceOnExternalVolumeClass(ctx, clients.SubstrateAPI, className, atespace)
	if err != nil {
		t.Fatalf("granting atespace %q access to ExternalVolumeClass %q: %v", atespace, className, err)
	}
	if !added {
		return
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		if err := ateclient.RevokeAtespaceOnExternalVolumeClass(cleanupCtx, clients.SubstrateAPI, className, atespace); err != nil {
			t.Logf("cleanup: revoking atespace %q access from ExternalVolumeClass %q: %v", atespace, className, err)
		}
	})
}
