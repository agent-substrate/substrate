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

package principal

import (
	"encoding/csv"
	"errors"
	"io"
	"strings"
)

// ParseBootstrapOwners reads one CSV record of nonblank principals.
func ParseBootstrapOwners(list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	reader := csv.NewReader(strings.NewReader(list))
	reader.TrimLeadingSpace = true
	owners, err := reader.Read()
	if err == io.EOF {
		return nil, errors.New("expected a CSV list of bootstrap owners")
	}
	if err != nil {
		return nil, err
	}
	for i, owner := range owners {
		owners[i] = strings.TrimSpace(owner)
		if owners[i] == "" {
			return nil, errors.New("bootstrap owners must be nonblank")
		}
	}
	if _, err := reader.Read(); err != io.EOF {
		return nil, errors.New("expected a single CSV list of bootstrap owners")
	}
	return owners, nil
}

// FormatBootstrapOwners writes a CSV record suitable for the API server flag.
func FormatBootstrapOwners(owners []string) string {
	var list strings.Builder
	for i, owner := range owners {
		if i > 0 {
			list.WriteByte(',')
		}
		if strings.ContainsAny(owner, ",\"\r\n") || strings.TrimSpace(owner) != owner {
			list.WriteByte('"')
			list.WriteString(strings.ReplaceAll(owner, "\"", "\"\""))
			list.WriteByte('"')
		} else {
			list.WriteString(owner)
		}
	}
	return list.String()
}
