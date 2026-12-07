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

// Package upgradecheck evaluates the evidence available before an upgrade.
package upgradecheck

import (
	"fmt"

	"go.ate.dev/substrate/cmd/ate-setup/internal/upgradepolicy"
)

// Decision is whether the available evidence permits an upgrade.
type Decision string

const (
	Ready   Decision = "ready"
	Blocked Decision = "blocked"
	Unknown Decision = "unknown"
)

// Endpoint identifies one side of the proposed transition.
type Endpoint struct {
	Context string `json:"context"`
	Outcome string `json:"outcome"`
	Release string `json:"release"`
}

// Input is the evidence available from the two configuration records and the
// context selected for the check.
type Input struct {
	Source                      Endpoint
	Target                      Endpoint
	TargetRecordedSourceRelease string
	SelectedContext             string
}

// Result reports the decision and the evidence that produced it.
type Result struct {
	Decision                    Decision `json:"decision"`
	Source                      Endpoint `json:"source"`
	Target                      Endpoint `json:"target"`
	TargetRecordedSourceRelease string   `json:"targetRecordedSourceRelease"`
	SelectedContext             string   `json:"selectedContext"`
	Cluster                     *Cluster `json:"cluster,omitempty"`
	NextStep                    Step     `json:"nextStep,omitempty"`
	Reasons                     []string `json:"reasons,omitempty"`
	MissingEvidence             []string `json:"missingEvidence,omitempty"`
}

// CheckCluster adds live prerequisite evidence to a record check.
func CheckCluster(result Result, cluster Cluster) Result {
	result.Cluster = &cluster
	result.Reasons = append(result.Reasons, cluster.Blockers...)
	result.MissingEvidence = append(result.MissingEvidence, cluster.MissingEvidence...)
	if cluster.RequestedStep == StepAteSystem {
		result.MissingEvidence = append(result.MissingEvidence, "completed sandboxconfig step")
	}
	for _, workload := range cluster.Prerequisites {
		name := fmt.Sprintf("%s %s/%s", workload.Kind, workload.Namespace, workload.Name)
		if workload.Namespace == "" {
			name = workload.Kind + " " + workload.Name
		}
		switch workload.Version {
		case stateSource:
			result.Reasons = append(result.Reasons, name+" still runs the source release")
		case stateUnknown:
			result.MissingEvidence = append(result.MissingEvidence, name+" target release")
		}
		if workload.Paused {
			result.Reasons = append(result.Reasons, name+" rollout is paused")
		}
		switch workload.Rollout {
		case statePending:
			reason := name + " rollout is incomplete"
			if workload.Detail != "" {
				reason += ": " + workload.Detail
			}
			result.Reasons = append(result.Reasons, reason)
		case stateUnknown:
			result.MissingEvidence = append(result.MissingEvidence, name+" rollout status")
		}
	}

	switch {
	case len(result.Reasons) > 0:
		result.Decision = Blocked
	case len(result.MissingEvidence) > 0:
		result.Decision = Unknown
	default:
		result.Decision = Ready
		result.NextStep = cluster.RequestedStep
	}
	return result
}

// Check compares the two records, the selected context, and the release
// transition. A definite conflict blocks the upgrade even when other evidence
// is missing.
func Check(in Input) Result {
	result := Result{
		Decision:                    Ready,
		Source:                      in.Source,
		Target:                      in.Target,
		TargetRecordedSourceRelease: in.TargetRecordedSourceRelease,
		SelectedContext:             in.SelectedContext,
	}

	missing(&result, in.Source.Context, "source record context")
	missing(&result, in.Target.Context, "target record context")
	missing(&result, in.SelectedContext, "selected context")
	requireSuccessfulRecord(&result, in.Source.Outcome, "source")
	requireSuccessfulRecord(&result, in.Target.Outcome, "target")
	missing(&result, in.Source.Release, "source release")
	missing(&result, in.TargetRecordedSourceRelease, "target record source release")
	missing(&result, in.Target.Release, "target release")

	if in.Source.Context != "" && in.Target.Context != "" && in.Source.Context != in.Target.Context {
		result.Reasons = append(result.Reasons, fmt.Sprintf(
			"target record context %q does not match source record context %q",
			in.Target.Context, in.Source.Context))
	}
	if in.Target.Context != "" && in.SelectedContext != "" && in.Target.Context != in.SelectedContext {
		result.Reasons = append(result.Reasons, fmt.Sprintf(
			"selected context %q does not match target record context %q",
			in.SelectedContext, in.Target.Context))
	}
	if in.Source.Release != "" && in.TargetRecordedSourceRelease != "" && in.Source.Release != in.TargetRecordedSourceRelease {
		result.Reasons = append(result.Reasons, fmt.Sprintf(
			"target record source release %s does not match source release %s",
			in.TargetRecordedSourceRelease, in.Source.Release))
	}
	if in.Source.Release != "" && in.Target.Release != "" {
		if err := upgradepolicy.CheckUpgrade(in.Source.Release, in.Target.Release); err != nil {
			result.Reasons = append(result.Reasons, err.Error())
		}
	}

	switch {
	case len(result.Reasons) > 0:
		result.Decision = Blocked
	case len(result.MissingEvidence) > 0:
		result.Decision = Unknown
	}
	return result
}

func missing(result *Result, value, name string) {
	if value == "" {
		result.MissingEvidence = append(result.MissingEvidence, name)
	}
}

func requireSuccessfulRecord(result *Result, outcome, name string) {
	switch outcome {
	case "":
		result.MissingEvidence = append(result.MissingEvidence, name+" record outcome")
	case "succeeded":
	default:
		result.MissingEvidence = append(result.MissingEvidence, "successful "+name+" record")
	}
}
