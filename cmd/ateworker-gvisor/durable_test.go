//go:build linux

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

package main

import (
	"maps"
	"testing"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
)

func TestDurableVolumes(t *testing.T) {
	tests := []struct {
		name    string
		spec    *ateworkerpb.WorkloadSpec
		want    map[string]int64
		wantErr string
	}{
		{name: "no containers", spec: &ateworkerpb.WorkloadSpec{}, want: map[string]int64{}},
		{
			name: "one volume mounted twice",
			spec: &ateworkerpb.WorkloadSpec{Containers: []*ateworkerpb.Container{
				{Name: "app", DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/data", CapacityBytes: 1 << 30},
				}},
				{Name: "sidecar", DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/mnt/data", CapacityBytes: 1 << 30},
					{Name: "cache", MountPath: "/cache"},
				}},
			}},
			want: map[string]int64{"data": 1 << 30, "cache": 0},
		},
		{
			name: "inconsistent limits for one volume",
			spec: &ateworkerpb.WorkloadSpec{Containers: []*ateworkerpb.Container{
				{Name: "app", DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/data", CapacityBytes: 1 << 30},
				}},
				{Name: "sidecar", DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/mnt/data", CapacityBytes: 2 << 30},
				}},
			}},
			wantErr: `durable-dir volume "data" has inconsistent capacity limits 1073741824 and 2147483648`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := durableVolumes(tc.spec)
			if tc.wantErr != "" {
				if err == nil || err.Error() != tc.wantErr {
					t.Fatalf("durableVolumes() error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("durableVolumes() = %v", err)
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("durableVolumes() = %v, want %v", got, tc.want)
			}
		})
	}
}
