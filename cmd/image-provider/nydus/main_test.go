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
	"path/filepath"
	"strings"
	"testing"
)

func TestRunValidation(t *testing.T) {
	for _, tc := range []struct {
		name          string
		cfg           mainConfig
		wantErrSubstr string
	}{
		{
			name:          "missing_mount_root",
			cfg:           mainConfig{},
			wantErrSubstr: "--mount-root",
		},
		{
			name: "invalid_credential_renewal",
			cfg: mainConfig{
				mountRoots:        []string{"/var/lib/ate/image-provider"},
				credentialRenewal: "bogus",
			},
			wantErrSubstr: "--credential-renewal",
		},
		{
			name: "probe_missing_socket",
			cfg: mainConfig{
				mountRoots:   []string{"/var/lib/ate/image-provider"},
				listenSocket: filepath.Join(t.TempDir(), "missing.sock"),
				probe:        true,
			},
			wantErrSubstr: "not ready",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := run(t.Context(), tc.cfg)
			if err == nil || !strings.Contains(err.Error(), tc.wantErrSubstr) {
				t.Fatalf("run() = %v, want error containing %q", err, tc.wantErrSubstr)
			}
		})
	}
}
