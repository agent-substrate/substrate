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

package kata

import (
	"strings"
	"testing"
)

func TestBaseKernelParamsNoDebugConsole(t *testing.T) {
	for _, forbidden := range []string{"agent.debug_console", "agent.debug_console_vport", "1026"} {
		if strings.Contains(BaseKernelParams, forbidden) {
			t.Errorf("expected BaseKernelParams %q not to contain %q", BaseKernelParams, forbidden)
		}
	}
}

func TestWithAgentWarnLog(t *testing.T) {
	got := WithAgentWarnLog(BaseKernelParams)
	if !strings.Contains(got, "agent.log=warn") {
		t.Errorf("expected WithAgentWarnLog(%q) to contain agent.log=warn, but got %q", BaseKernelParams, got)
	}
	if again := WithAgentWarnLog(got); again != got {
		t.Errorf("expected WithAgentWarnLog to be idempotent, but got %q then %q", got, again)
	}
	// A level that the parameters already have must not stay.
	got = WithAgentWarnLog(WithAgentDebug(BaseKernelParams))
	if !strings.Contains(got, "agent.log=warn") || strings.Contains(got, "agent.log=debug") {
		t.Errorf("expected WithAgentWarnLog to replace agent.log=debug, but got %q", got)
	}
}

func TestWithAgentDebug(t *testing.T) {
	got := WithAgentDebug(BaseKernelParams)
	for _, want := range []string{
		"agent.log=debug",
		"agent.debug_console",
		"agent.debug_console_vport=1026",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("expected WithAgentDebug(%q) to contain %q, but got %q", BaseKernelParams, want, got)
		}
	}
	if again := WithAgentDebug(got); again != got {
		t.Errorf("expected WithAgentDebug to be idempotent, but got %q then %q", got, again)
	}
	got = WithAgentDebug(WithAgentWarnLog(BaseKernelParams))
	if !strings.Contains(got, "agent.log=debug") || strings.Contains(got, "agent.log=warn") {
		t.Errorf("expected WithAgentDebug to replace agent.log=warn, but got %q", got)
	}
}

func TestSetKernelParam(t *testing.T) {
	for _, tc := range []struct {
		name, params, want string
	}{
		{name: "no parameters", params: "", want: "agent.log=warn"},
		{name: "key not set", params: "a=1 b", want: "a=1 b agent.log=warn"},
		{name: "key set", params: "a=1 agent.log=info b", want: "a=1 agent.log=warn b"},
		{name: "key set more than one time", params: "agent.log=info a=1 agent.log=debug", want: "agent.log=warn a=1"},
		{name: "longer key with the same start", params: "agent.log_vport=1025", want: "agent.log_vport=1025 agent.log=warn"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := setKernelParam(tc.params, "agent.log", "warn"); got != tc.want {
				t.Errorf("setKernelParam(%q) = %q, want %q", tc.params, got, tc.want)
			}
		})
	}
}
