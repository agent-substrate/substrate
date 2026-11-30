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

package server

import (
	"context"
	"errors"
	"strings"
	"testing"

	"go.ate.dev/substrate/cmd/ateapi/internal/apiauthn"
)

func TestNew_RequiresPreviewGates(t *testing.T) {
	cfg := Config{
		Authn: apiauthn.ServerConfig{JWTProviders: []apiauthn.JWTProvider{{
			Name:   "test",
			Issuer: "https://issuer.test",
			Verify: func(context.Context, string) (string, error) {
				return "", errors.New("unused")
			},
		}}},
	}
	_, err := New(t.Context(), t.Context(), cfg)
	if err == nil || !strings.Contains(err.Error(), "PreviewGates") {
		t.Fatalf("New() error = %v, want error naming PreviewGates", err)
	}
}
