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

package apiconfig

import (
	"os"
	"path/filepath"
	"testing"
)

func TestParseTextProto(t *testing.T) {
	testCases := []struct {
		name                 string
		content              string
		wantErr              bool
		wantIncludeDebugInfo bool
	}{
		{name: "debug", content: `logging { level: "debug" }`},
		{name: "info", content: `logging { level: "info" }`},
		{name: "warn", content: `logging { level: "warn" }`},
		{name: "error", content: `logging { level: "error" }`},
		{name: "include_error_debug_info true", content: "logging { level: \"info\" }\ninclude_error_debug_info: true", wantIncludeDebugInfo: true},
		{name: "include_error_debug_info false", content: "logging { level: \"info\" }\ninclude_error_debug_info: false", wantIncludeDebugInfo: false},
		{name: "invalid level", content: `logging { level: "verbose" }`, wantErr: true},
		{name: "missing level", content: ``, wantErr: true},
		{name: "unknown field", content: "logging { level: \"info\" }\nfuture_field: true", wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg, err := ParseTextProto([]byte(tc.content))
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("ParseTextProto() error = %v, wantErr %v", err, tc.wantErr)
			}
			if !tc.wantErr && cfg.GetIncludeErrorDebugInfo() != tc.wantIncludeDebugInfo {
				t.Errorf("GetIncludeErrorDebugInfo() = %v, want %v", cfg.GetIncludeErrorDebugInfo(), tc.wantIncludeDebugInfo)
			}
		})
	}
}

func TestLoadConfigValidatesLogLevel(t *testing.T) {
	testCases := []struct {
		name    string
		content string
		wantErr bool
	}{
		{name: "debug", content: `logging { level: "debug" }`},
		{name: "info", content: `logging { level: "info" }`},
		{name: "warn", content: `logging { level: "warn" }`},
		{name: "error", content: `logging { level: "error" }`},
		{name: "invalid level", content: `logging { level: "verbose" }`, wantErr: true},
		{name: "missing level", content: ``, wantErr: true},
		{name: "unknown field", content: "logging { level: \"info\" }\nfuture_field: true", wantErr: true},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			configFile := filepath.Join(t.TempDir(), "config.textproto")
			if err := os.WriteFile(configFile, []byte(tc.content), 0o600); err != nil {
				t.Fatalf("Failed to write config file: %v", err)
			}

			_, err := LoadConfig(configFile)
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("LoadConfig() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestParseTextProtoAPIActorHooks(t *testing.T) {
	testCases := []struct {
		name    string
		content string
		wantErr bool
	}{
		{
			name:    "empty api_actor_hooks",
			content: `logging { level: "info" } api_actor_hooks {}`,
		},
		{
			name: "valid dns endpoint",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "egress-pep"
    endpoint: "dns:///hook.example.svc:8443"
    timeout { nanos: 100000000 }
    tls { server_name: "hook.example.svc" }
  }
}`,
		},
		{
			name: "valid passthrough endpoint and spiffe server_name",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "identity-hook"
    endpoint: "passthrough:///hook.example.svc:8443"
    tls {
      ca_bundle_file: "/etc/certs/ca.pem"
      client_cred_bundle_file: "/etc/certs/client.pem"
      server_name: "spiffe://cluster.local/ns/hooks/sa/hook"
    }
  }
}`,
		},
		{
			name: "valid tcp endpoint",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "local-hook"
    endpoint: "tcp://127.0.0.1:8443"
    tls { server_name: "hook.local" }
  }
}`,
		},
		{
			name: "rejects missing name",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    endpoint: "dns:///hook.example.svc:8443"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects invalid name",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "Invalid Name"
    endpoint: "dns:///hook.example.svc:8443"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects multiple hooks in preview",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook1.example.svc:8443"
    tls { server_name: "hook1.example.svc" }
  }
  hooks {
    name: "hook-2"
    endpoint: "dns:///hook2.example.svc:8443"
    tls { server_name: "hook2.example.svc" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects unix socket endpoint",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "unix:///run/hook.sock"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects missing endpoint",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects empty authority target endpoints",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects empty passthrough target",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "passthrough:///"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects triple-slash tcp endpoint",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "tcp:///127.0.0.1:8443"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects tcp endpoint without port",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "tcp://127.0.0.1"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects dns endpoint without port",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook.example.svc"
    tls { server_name: "hook.local" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects timeout above 250ms",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook.example.svc:8443"
    timeout { nanos: 250000001 }
    tls { server_name: "hook.example.svc" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects non-positive timeout",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook.example.svc:8443"
    timeout { nanos: 0 }
    tls { server_name: "hook.example.svc" }
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects missing tls",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook.example.svc:8443"
  }
}`,
			wantErr: true,
		},
		{
			name: "rejects invalid spiffe server_name",
			content: `logging { level: "info" }
api_actor_hooks {
  hooks {
    name: "hook-1"
    endpoint: "dns:///hook.example.svc:8443"
    tls { server_name: "spiffe://" }
  }
}`,
			wantErr: true,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseTextProto([]byte(tc.content))
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("ParseTextProto() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
