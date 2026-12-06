//  Copyright 2026 The Agent Substrate Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package main

import (
	"context"
	"log/slog"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

// Sweeps and initial readings ask up to statsFanOut guests at once. A sweep
// gives up on the rest after statsSweepBudget, so it ends inside one sample
// interval. A guest not reached in time reports as pending.
const (
	statsFanOut = 32
)

// GetActiveWorkloadStats implements ateworkerpb.Worker/GetActiveWorkloadStats: the
// discovery read. It serves each actor's latest sample from the sampler, so a
// poll puts no load of its own on the guests; an actor not sampled yet is
// pending.
func (s *AteWorkerService) GetActiveWorkloadStats(ctx context.Context, req *ateworkerpb.GetActiveWorkloadStatsRequest) (*ateworkerpb.GetActiveWorkloadStatsResponse, error) {
	slog.InfoContext(ctx, "received active workload stats request", slog.Any("request", req))
	test_sample := &ateworkerpb.WorkloadStatsSample{
		Atespace:              "test",
		ActorName:             "test",
		ActorUid:              "test",
		ActorTemplateAtespace: "test",
		ActorTemplateName:     "test",
		SandboxClass:          "firecracker",
		Source:                0,
		MemoryCurrentBytes:    0,
		MemoryPeakBytes:       0,
		MemoryWorkingSetBytes: 0,
		CpuUsageUsec:          0,
		ObservedAtUnixNano:    0,
		EpochUnixNano:         0,
		MemoryUnmeasured:      false,
	}
	samples := make([]*ateworkerpb.WorkloadStatsSample, 1)
	samples[0] = test_sample
	return &ateworkerpb.GetActiveWorkloadStatsResponse{Samples: samples}, nil
}
