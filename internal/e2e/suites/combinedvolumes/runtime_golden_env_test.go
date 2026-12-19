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

package combinedvolumes

import (
	"testing"

	"go.ate.dev/substrate/internal/e2e/runtimegoldenenv"
)

func requireRuntimeGolden(t *testing.T) {
	t.Helper()
	if err := runtimegoldenenv.Check(); err != nil {
		t.Fatal(err)
	}
	if !runtimegoldenenv.Enabled() {
		t.Skip("requires E2E_RUNTIME_GOLDEN_REQUIRED=true in CI or E2E_RUNTIME_GOLDEN=true")
	}
}
