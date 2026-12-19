//go:build linux && e2e_runtime_identity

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

import "crypto/rand"

// runtimeBootMarker appends a unique boot token to the guest kernel cmdline so
// e2e tests can distinguish a clone restored from a pre-application runtime
// golden snapshot from a fresh cold boot.
func runtimeBootMarker() string {
	return " ate.boot_id=" + rand.Text()
}
