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

package upgradecheck

import (
	"slices"
	"strings"
	"testing"
)

func TestCheck(t *testing.T) {
	valid := Input{
		Source:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.2.3"},
		Target:                      Endpoint{Context: "prod", Outcome: "succeeded", Release: "v1.3.0"},
		TargetRecordedSourceRelease: "v1.2.3",
		SelectedContext:             "prod",
	}
	tests := []struct {
		name        string
		change      func(*Input)
		want        Decision
		wantReason  string
		wantMissing []string
	}{
		{name: "ready", want: Ready},
		{name: "same release", change: func(in *Input) { in.Target.Release = in.Source.Release }, want: Ready},
		{name: "unsupported transition", change: func(in *Input) { in.Target.Release = "v1.4.0" }, want: Blocked, wantReason: "skips a minor release"},
		{name: "invalid target release", change: func(in *Input) { in.Target.Release = "dev" }, want: Blocked, wantReason: "vMAJOR.MINOR.PATCH"},
		{name: "different record context", change: func(in *Input) { in.Target.Context = "staging" }, want: Blocked, wantReason: "does not match source record context"},
		{name: "different selected context", change: func(in *Input) { in.SelectedContext = "staging" }, want: Blocked, wantReason: "does not match target record context"},
		{name: "different recorded source", change: func(in *Input) { in.TargetRecordedSourceRelease = "v1.2.2" }, want: Blocked, wantReason: "does not match source release"},
		{name: "failed source record", change: func(in *Input) { in.Source.Outcome = "failed" }, want: Unknown, wantMissing: []string{"successful source record"}},
		{name: "failed target record", change: func(in *Input) { in.Target.Outcome = "failed" }, want: Unknown, wantMissing: []string{"successful target record"}},
		{name: "missing outcomes", change: func(in *Input) {
			in.Source.Outcome = ""
			in.Target.Outcome = ""
		}, want: Unknown, wantMissing: []string{"source record outcome", "target record outcome"}},
		{name: "missing evidence", change: func(in *Input) {
			in.Source.Context = ""
			in.Target.Release = ""
		}, want: Unknown, wantMissing: []string{"source record context", "target release"}},
		{name: "conflict outranks missing evidence", change: func(in *Input) {
			in.Target.Release = ""
			in.SelectedContext = "staging"
		}, want: Blocked, wantReason: "does not match target record context", wantMissing: []string{"target release"}},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			in := valid
			if test.change != nil {
				test.change(&in)
			}
			got := Check(in)
			if got.Decision != test.want {
				t.Errorf("Decision = %q, want %q", got.Decision, test.want)
			}
			if test.wantReason != "" && !strings.Contains(strings.Join(got.Reasons, "\n"), test.wantReason) {
				t.Errorf("Reasons = %q, want text %q", got.Reasons, test.wantReason)
			}
			if !slices.Equal(got.MissingEvidence, test.wantMissing) {
				t.Errorf("MissingEvidence = %q, want %q", got.MissingEvidence, test.wantMissing)
			}
		})
	}
}
