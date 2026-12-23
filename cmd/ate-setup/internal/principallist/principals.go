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

package principallist

import (
	"encoding/csv"
	"errors"
	"io"
	"strings"
	"unicode"
)

// Parse reads one CSV record of nonblank principals.
func Parse(list string) ([]string, error) {
	if list == "" {
		return nil, nil
	}
	reader := csv.NewReader(strings.NewReader(list))
	reader.TrimLeadingSpace = true
	principals, err := reader.Read()
	if err == io.EOF {
		return nil, errors.New("expected a CSV list of principals")
	}
	if err != nil {
		return nil, err
	}
	for i, principal := range principals {
		if strings.ContainsFunc(principal, unicode.IsControl) {
			return nil, errors.New("principals must not contain control characters")
		}
		principals[i] = strings.TrimSpace(principal)
		if principals[i] == "" {
			return nil, errors.New("principals must be nonblank")
		}
	}
	if _, err := reader.Read(); err != io.EOF {
		return nil, errors.New("expected a single CSV list of principals")
	}
	return principals, nil
}

// Format writes a CSV record suitable for a StringSlice flag.
func Format(principals []string) string {
	var list strings.Builder
	for i, principal := range principals {
		if i > 0 {
			list.WriteByte(',')
		}
		if strings.ContainsAny(principal, ",\"\r\n") || strings.TrimSpace(principal) != principal {
			list.WriteByte('"')
			list.WriteString(strings.ReplaceAll(principal, "\"", "\"\""))
			list.WriteByte('"')
		} else {
			list.WriteString(principal)
		}
	}
	return list.String()
}
