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
	"reflect"
	"testing"
)

func TestParse(t *testing.T) {
	for _, tc := range []struct {
		name    string
		list    string
		want    []string
		wantErr bool
	}{
		{name: "empty input"},
		{name: "whitespace only", list: "   ", wantErr: true},
		{name: "trim surrounding whitespace", list: ` alice, " Doe, Jane "`, want: []string{"alice", "Doe, Jane"}},
		{name: "quoted control character", list: "\"alice\nbob\"", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := Parse(tc.list)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("Parse(%q) = %q, want error", tc.list, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("Parse(%q): %v", tc.list, err)
			}
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("Parse(%q) = %q, want %q", tc.list, got, tc.want)
			}
		})
	}
}

func TestFormat(t *testing.T) {
	for _, tc := range []struct {
		name       string
		principals []string
		want       string
	}{
		{name: "empty input"},
		{name: "surrounding whitespace", principals: []string{" alice", "bob "}, want: `" alice","bob "`},
		{name: "commas and quotes", principals: []string{"Doe, Jane", `say "hi"`}, want: `"Doe, Jane","say ""hi"""`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := Format(tc.principals); got != tc.want {
				t.Errorf("Format(%q) = %q, want %q", tc.principals, got, tc.want)
			}
		})
	}
}
