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
	"fmt"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
)

func TestCreateCSIDriver_UniqueConstraintMessages(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	if _, err := s.CreateCSIDriver(ctx, &ateapi.CsiDriver{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"}, DriverName: "nfs.csi.k8s.io", ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "10.0.0.1", Port: 12345},
	}); err != nil {
		t.Fatalf("CreateCSIDriver failed: %v", err)
	}

	_, err := s.CreateCSIDriver(ctx, &ateapi.CsiDriver{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"}, DriverName: "other.csi.k8s.io", ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "10.0.0.1", Port: 12345},
	})
	if !errors.Is(err, store.ErrAlreadyExists) || errors.Is(err, store.ErrDriverNameAlreadyExists) {
		t.Errorf("duplicate name error = %v, want ErrAlreadyExists (not ErrDriverNameAlreadyExists)", err)
	}

	_, err = s.CreateCSIDriver(ctx, &ateapi.CsiDriver{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs-2"}, DriverName: "nfs.csi.k8s.io", ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "10.0.0.1", Port: 12345},
	})
	if !errors.Is(err, store.ErrFailedPrecondition) || !errors.Is(err, store.ErrDriverNameAlreadyExists) {
		t.Errorf("duplicate driver_name error = %v, want ErrDriverNameAlreadyExists (wrapping ErrFailedPrecondition)", err)
	}
}

func TestUpdateCSIDriver_ConcurrentWriteReturnsConflict(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := context.Background()
	created, err := s.CreateCSIDriver(ctx, &ateapi.CsiDriver{
		Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"}, DriverName: "nfs.csi.k8s.io", ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "10.0.0.1", Port: 12345},
	})
	if err != nil {
		t.Fatalf("CreateCSIDriver failed: %v", err)
	}
	_, err = s.UpdateCSIDriver(ctx, "csi-nfs", store.PreconditionFrom(created), func(toUpdate *ateapi.CsiDriver) error {
		if _, err := s.UpdateCSIDriver(ctx, "csi-nfs", store.PreconditionFrom(created), func(d *ateapi.CsiDriver) error {
			d.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.2", Port: 12345}
			return nil
		}); err != nil {
			return fmt.Errorf("concurrent update: %w", err)
		}
		toUpdate.ControllerEndpoint = &ateapi.CsiDriverEndpoint{Host: "10.0.0.3", Port: 12345}
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Fatalf("UpdateCSIDriver error = %v, want ErrVersionConflict", err)
	}
	if stored, err := s.GetCSIDriver(ctx, "csi-nfs"); err != nil || stored.GetControllerEndpoint().GetHost() != "10.0.0.2" || stored.GetControllerEndpoint().GetPort() != 12345 {
		t.Errorf("GetCSIDriver = (%v, %v), want winning endpoint", stored, err)
	}
}

func TestCSIDriver_CorruptAndColumnTamper(t *testing.T) {
	cases := []struct {
		name, tamperSQL string
		tamperArg       any
	}{
		{"corrupt proto", `UPDATE csi_drivers SET proto = $1 WHERE name = 'csi-nfs'`, []byte{0xff}},
		{"uid mismatch", `UPDATE csi_drivers SET uid = $1 WHERE name = 'csi-nfs'`, "tampered-uid"},
		{"version mismatch", `UPDATE csi_drivers SET version = $1 WHERE name = 'csi-nfs'`, int64(99)},
		{"driver_name mismatch", `UPDATE csi_drivers SET driver_name = $1 WHERE name = 'csi-nfs'`, "tampered.csi.k8s.io"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := setupPostgresPersistence(t)
			ctx := context.Background()
			created, err := s.CreateCSIDriver(ctx, &ateapi.CsiDriver{
				Metadata: &ateapi.ResourceMetadata{Name: "csi-nfs"}, DriverName: "nfs.csi.k8s.io", ControllerEndpoint: &ateapi.CsiDriverEndpoint{Host: "10.0.0.1", Port: 12345},
			})
			if err != nil {
				t.Fatalf("CreateCSIDriver failed: %v", err)
			}
			if _, err := s.pool.Exec(ctx, tc.tamperSQL, tc.tamperArg); err != nil {
				t.Fatalf("tampering csi_drivers row: %v", err)
			}
			for op, fn := range map[string]func() error{
				"GetCSIDriver":   func() error { _, err := s.GetCSIDriver(ctx, "csi-nfs"); return err },
				"ListCSIDrivers": func() error { _, err := s.ListCSIDrivers(ctx, store.ListOptions{PageSize: 10}); return err },
				"UpdateCSIDriver": func() error {
					_, err := s.UpdateCSIDriver(ctx, "csi-nfs", store.PreconditionFrom(created), func(*ateapi.CsiDriver) error { return nil })
					return err
				},
				"DeleteCSIDriver": func() error {
					_, err := s.DeleteCSIDriver(ctx, "csi-nfs", store.Precondition{})
					return err
				},
			} {
				if err := fn(); err == nil {
					t.Errorf("%s succeeded on tampered row, want error", op)
				}
			}
		})
	}
}
