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

package cmd

import (
	"encoding/json"
	"fmt"
	"io"

	"go.ate.dev/substrate/api/ateapi/v1"
)

type manifestMetadataEnvelope struct {
	Metadata struct {
		Atespace string `json:"atespace"`
		Name     string `json:"name"`
	} `json:"metadata"`
}

// loadObjectRefFromManifest reads a single YAML or JSON manifest from filename
// (or from in when filename is "-") and extracts metadata.atespace and
// metadata.name.
func loadObjectRefFromManifest(in io.Reader, filename string) (*ateapi.ObjectRef, error) {
	data, err := readFileOrStdin(in, filename)
	if err != nil {
		return nil, err
	}
	jsonData, err := manifestToJSON(data)
	if err != nil {
		return nil, fmt.Errorf("failed to parse manifest %q: %w", filename, err)
	}
	var env manifestMetadataEnvelope
	if err := json.Unmarshal(jsonData, &env); err != nil {
		return nil, fmt.Errorf("failed to parse manifest %q: %w", filename, err)
	}
	if env.Metadata.Name == "" {
		return nil, fmt.Errorf("manifest %q: metadata.name is required", filename)
	}
	return &ateapi.ObjectRef{
		Atespace: env.Metadata.Atespace,
		Name:     env.Metadata.Name,
	}, nil
}

// resolveAtespaceScopedGetTarget validates scope flags for an atespace-scoped
// "get" subcommand, optionally resolving the target resource name and atespace
// from a manifest passed to -f/--filename.
func resolveAtespaceScopedGetTarget(in io.Reader, resourcePlural string, args []string, atespace string, allAtespaces bool, filename string) (string, []string, error) {
	if filename == "" {
		if err := validateAtespaceFlags(resourcePlural, args, atespace, allAtespaces); err != nil {
			return "", nil, err
		}
		return atespace, args, nil
	}
	if len(args) > 0 {
		return "", nil, usageErrorf("-f/--filename cannot be used with positional resource names")
	}
	if allAtespaces {
		return "", nil, usageErrorf("-A/--all-atespaces cannot be used with -f/--filename")
	}
	ref, err := loadObjectRefFromManifest(in, filename)
	if err != nil {
		return "", nil, err
	}
	resolvedAtespace := ref.GetAtespace()
	switch {
	case resolvedAtespace == "" && atespace == "":
		return "", nil, usageErrorf("-a/--atespace is required when manifest omits metadata.atespace")
	case resolvedAtespace == "":
		resolvedAtespace = atespace
	case atespace != "" && resolvedAtespace != atespace:
		return "", nil, fmt.Errorf("manifest metadata.atespace %q does not match --atespace %q", resolvedAtespace, atespace)
	}
	return resolvedAtespace, []string{ref.GetName()}, nil
}

// resolveGlobalGetTarget resolves positional names or a manifest passed to
// -f/--filename for a global-scoped "get" subcommand.
func resolveGlobalGetTarget(in io.Reader, resourceSingular string, args []string, filename string) ([]string, error) {
	if filename == "" {
		return args, nil
	}
	if len(args) > 0 {
		return nil, usageErrorf("-f/--filename cannot be used with positional resource names")
	}
	ref, err := loadObjectRefFromManifest(in, filename)
	if err != nil {
		return nil, err
	}
	if ref.GetAtespace() != "" {
		return nil, fmt.Errorf("%s is global-scoped: manifest metadata.atespace must be empty (got %q)", resourceSingular, ref.GetAtespace())
	}
	return []string{ref.GetName()}, nil
}
