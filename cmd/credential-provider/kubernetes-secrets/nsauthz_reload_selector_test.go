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
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNamespaceSelectorsReload(t *testing.T) {
	client, _ := watchedClient(namespace("org-a", map[string]string{tenantLabel: "a"}))
	authorizer := loadPolicy(t, "policies:\n- atespace: platform\n  allowedNamespaces: [platform]\n")
	require.NoError(t, authorizer.WatchNamespaces(t.Context(), client))
	require.Empty(t, client.Actions())
	require.True(t, authorizer.Allowed("platform", "platform"))

	for _, test := range []struct {
		name      string
		policy    string
		allowed   bool
		loadError bool
	}{
		{name: "first selector starts the cache", policy: tenantPolicy, allowed: true},
		{name: "selector change revokes access", policy: "policies:\n- ownNamespaceSelector:\n    matchLabels: {example.com/tenant: b}\n"},
		{name: "invalid selector keeps the last policy", policy: "policies:\n- ownNamespaceSelector: {}\n", loadError: true},
		{name: "restored selector grants access", policy: tenantPolicy, allowed: true},
		{name: "empty policy revokes selectors", policy: "policies: []\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			replacement := filepath.Join(filepath.Dir(authorizer.path), "replacement.yaml")
			require.NoError(t, os.WriteFile(replacement, []byte(test.policy), 0o600))
			require.NoError(t, os.Rename(replacement, authorizer.path))
			require.Equal(t, test.allowed, authorizer.Allowed("org-a", "org-a"))
			require.Equal(t, test.allowed, authorizer.AllowedSecret("org-a", "org-a", nil))
			require.False(t, authorizer.Allowed("org-b", "org-a"))
			require.Equal(t, test.loadError, authorizer.LoadError() != nil)
			require.Equal(t, test.allowed, len(authorizer.Grants()["org-a"]) > 0)
			require.Equal(t, test.allowed, len(authorizer.GrantDetails()["org-a"]) > 0)
		})
	}
}

func TestNamespaceSelectorReloadKeepsPolicyWhenCacheCannotStart(t *testing.T) {
	client, _ := watchedClient(namespace("org-a", map[string]string{tenantLabel: "a"}))
	authorizer := loadPolicy(t, "policies:\n- atespace: platform\n  allowedNamespaces: [platform]\n")
	watchContext, stopWatch := context.WithCancel(t.Context())
	stopWatch()
	require.NoError(t, authorizer.WatchNamespaces(watchContext, client))
	replacement := filepath.Join(filepath.Dir(authorizer.path), "replacement.yaml")
	require.NoError(t, os.WriteFile(replacement, []byte(tenantPolicy), 0o600))
	require.NoError(t, os.Rename(replacement, authorizer.path))
	require.False(t, authorizer.Allowed("org-a", "org-a"))
	require.True(t, authorizer.Allowed("platform", "platform"))
	require.Error(t, authorizer.LoadError())
}
