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
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"go.ate.dev/substrate/pkg/proto/ateconfigpb"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

const (
	// DefaultAPIActorHookTimeout is the RPC deadline when timeout is unset.
	DefaultAPIActorHookTimeout = 100 * time.Millisecond
	// MaxAPIActorHookTimeout is the upper bound for api_actor_hooks target timeouts.
	MaxAPIActorHookTimeout = 250 * time.Millisecond
	// MaxAPIActorHooks is the maximum number of hook targets permitted in preview.
	MaxAPIActorHooks = 1

	maxAPIActorHookNameLen     = 63
	maxAPIActorHookEndpointLen = 512
)

var (
	apiActorHookNameRe     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9._]{0,61}[a-z0-9])?$`)
	apiActorHookEndpointRe = regexp.MustCompile(`^((dns|passthrough)://[^/\s]*/[^\s/]+|tcp://[^/\s]+)$`)
)

// ParseTextProto strictly parses prototext bytes into an APIConfig and validates its settings.
func ParseTextProto(configBytes []byte) (*ateconfigpb.APIConfig, error) {
	config := &ateconfigpb.APIConfig{}
	if err := prototext.Unmarshal(configBytes, config); err != nil {
		return nil, fmt.Errorf("while unmarshaling prototext: %w", err)
	}
	if err := validateConfig(config); err != nil {
		return nil, err
	}
	return config, nil
}

// LoadConfig reads and strictly parses an APIConfig from a file (.pb, .textproto, or .textpb).
func LoadConfig(configFile string) (*ateconfigpb.APIConfig, error) {
	configBytes, err := os.ReadFile(configFile)
	if err != nil {
		return nil, fmt.Errorf("while reading config file: %w", err)
	}

	config := &ateconfigpb.APIConfig{}
	switch ext := filepath.Ext(configFile); ext {
	case ".pb":
		if err := proto.Unmarshal(configBytes, config); err != nil {
			return nil, fmt.Errorf("while unmarshaling protobuf: %w", err)
		}
	case ".textproto", ".textpb":
		return ParseTextProto(configBytes)
	default:
		return nil, fmt.Errorf("unrecognized config extension %q", ext)
	}

	if err := validateConfig(config); err != nil {
		return nil, err
	}

	return config, nil
}

func validateConfig(config *ateconfigpb.APIConfig) error {
	switch config.GetLogging().GetLevel() {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("logging.level: invalid value %q", config.GetLogging().GetLevel())
	}
	if config.ApiActorHooks != nil {
		if err := ValidateAPIActorHooksConfig(config.ApiActorHooks); err != nil {
			return err
		}
	}
	return nil
}

// ValidateAPIActorHooksConfig validates api_actor_hooks configuration invariants.
func ValidateAPIActorHooksConfig(cfg *ateconfigpb.APIActorHooksConfig) error {
	if cfg == nil {
		return fmt.Errorf("api_actor_hooks: config is nil")
	}
	if len(cfg.Hooks) > MaxAPIActorHooks {
		return fmt.Errorf("api_actor_hooks.hooks: at most %d hook is allowed in preview", MaxAPIActorHooks)
	}
	seenNames := make(map[string]struct{}, len(cfg.Hooks))
	for i, target := range cfg.Hooks {
		if err := validateAPIActorHookTarget(i, target, seenNames); err != nil {
			return err
		}
	}
	return nil
}

func validateAPIActorHookTarget(idx int, target *ateconfigpb.APIActorHookTarget, seenNames map[string]struct{}) error {
	prefix := fmt.Sprintf("api_actor_hooks.hooks[%d]", idx)
	if target == nil {
		return fmt.Errorf("%s: target is nil", prefix)
	}
	if target.Name == "" || len(target.Name) > maxAPIActorHookNameLen || !apiActorHookNameRe.MatchString(target.Name) {
		return fmt.Errorf("%s.name %q must match %s", prefix, target.Name, apiActorHookNameRe.String())
	}
	if _, dup := seenNames[target.Name]; dup {
		return fmt.Errorf("%s.name %q is duplicated", prefix, target.Name)
	}
	seenNames[target.Name] = struct{}{}

	endpoint := strings.TrimSpace(target.Endpoint)
	if endpoint == "" || len(endpoint) > maxAPIActorHookEndpointLen || !apiActorHookEndpointRe.MatchString(endpoint) {
		return fmt.Errorf("%s.endpoint %q must use a (dns|passthrough|tcp):// scheme", prefix, target.Endpoint)
	}
	if target.Timeout != nil {
		if err := target.Timeout.CheckValid(); err != nil {
			return fmt.Errorf("%s.timeout: %w", prefix, err)
		}
		d := target.Timeout.AsDuration()
		if d <= 0 || d > MaxAPIActorHookTimeout {
			return fmt.Errorf("%s.timeout %v must be in (0s, %v]", prefix, d, MaxAPIActorHookTimeout)
		}
	}
	if target.Tls == nil {
		return fmt.Errorf("%s.tls is required", prefix)
	}
	serverName := strings.TrimSpace(target.Tls.ServerName)
	if serverName == "" {
		return fmt.Errorf("%s.tls.server_name is required", prefix)
	}
	if strings.HasPrefix(serverName, "spiffe://") {
		if _, err := spiffeid.FromString(serverName); err != nil {
			return fmt.Errorf("%s.tls.server_name %q: %w", prefix, serverName, err)
		}
	}
	return nil
}
