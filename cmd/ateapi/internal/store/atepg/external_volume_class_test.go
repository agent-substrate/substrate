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

package atepg

import (
	"context"
	"errors"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

func TestExternalVolumeClass_CorruptAndColumnTamper(t *testing.T) {
	cases := []struct {
		name, tamperSQL string
		tamperArg       any
	}{
		{"corrupt proto", `UPDATE external_volume_classes SET proto = $1 WHERE name = 'gold'`, []byte{0xff}},
		{"uid mismatch", `UPDATE external_volume_classes SET uid = $1 WHERE name = 'gold'`, "tampered-uid"},
		{"version mismatch", `UPDATE external_volume_classes SET version = $1 WHERE name = 'gold'`, int64(99)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := setupPostgresPersistence(t)
			ctx := context.Background()
			if _, err := s.CreateExternalVolumeClass(ctx, &ateapi.ExternalVolumeClass{
				Metadata: &ateapi.ResourceMetadata{Name: "gold"},
				Csi: &ateapi.CsiExternalVolumeClass{
					CsiDriver: &ateapi.ObjectRef{Name: "csi-nfs"},
				},
			}); err != nil {
				t.Fatalf("CreateExternalVolumeClass failed: %v", err)
			}
			if _, err := s.pool.Exec(ctx, tc.tamperSQL, tc.tamperArg); err != nil {
				t.Fatalf("tampering external_volume_classes row: %v", err)
			}
			ops := []struct {
				name string
				fn   func() error
			}{
				// Run Delete first to verify a failed delete rolls back and leaves the row intact for subsequent reads.
				{"DeleteExternalVolumeClass", func() error { _, err := s.DeleteExternalVolumeClass(ctx, "gold", store.Precondition{}); return err }},
				{"GetExternalVolumeClass", func() error { _, err := s.GetExternalVolumeClass(ctx, "gold"); return err }},
				{"ListExternalVolumeClasses", func() error { _, err := s.ListExternalVolumeClasses(ctx, store.ListOptions{PageSize: 10}); return err }},
			}
			for _, op := range ops {
				err := op.fn()
				if err == nil {
					t.Errorf("%s succeeded on tampered row, want error", op.name)
				} else if errors.Is(err, store.ErrNotFound) {
					t.Errorf("%s returned ErrNotFound, want tamper/corrupt error", op.name)
				}
			}
		})
	}
}
