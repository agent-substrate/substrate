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

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func newTestExternalVolumeSnapshot(tag *ateapi.Tag) *ateapi.ExternalVolumeSnapshot {
	md := tag.GetMetadata()
	return &ateapi.ExternalVolumeSnapshot{
		Metadata:             &ateapi.ResourceMetadata{Atespace: md.GetAtespace(), Name: "substrate-snap-" + md.GetUid() + "-data"},
		SourceExternalVolume: &ateapi.ObjectRef{Atespace: md.GetAtespace(), Name: "substrate-vol-data"},
		Status: &ateapi.ExternalVolumeSnapshotStatus{
			ManagementMode: ateapi.ExternalVolumeManagementMode_EXTERNAL_VOLUME_MANAGEMENT_MODE_MANAGED,
			Owner: &ateapi.TagOwnerRef{
				Tag:              &ateapi.ObjectRef{Atespace: md.GetAtespace(), Name: md.GetName()},
				TagUid:           md.GetUid(),
				SourceVolumeName: "data",
			},
			Csi: &ateapi.CsiVolumeSnapshotStatus{
				DriverName: "pd.csi.storage.gke.io",
			},
			SourceExternalVolumeUid: "22222222-2222-4222-8222-222222222222",
		},
	}
}

// pendingTag leaves a test tag still being created, the only state in which a
// tag takes new snapshots.
func pendingTag(tag *ateapi.Tag) {
	tag.Status.Snapshot.DurableSnapshot.State = ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING
}

// waitBlockedBy waits until another backend waits on a lock tx holds. It fails
// the test if done reports first.
func waitBlockedBy(t *testing.T, s *Persistence, tx pgx.Tx, done <-chan error) {
	t.Helper()
	for blocked := false; !blocked; {
		select {
		case err := <-done:
			t.Fatalf("returned %v before waiting on the lock", err)
		default:
		}
		if err := s.pool.QueryRow(t.Context(), `
			SELECT EXISTS (SELECT 1 FROM pg_stat_activity
			WHERE $1::int = ANY(pg_blocking_pids(pid)))`, int32(tx.Conn().PgConn().PID())).Scan(&blocked); err != nil {
			t.Fatal(err)
		}
	}
}

// TestCreateExternalVolumeSnapshot_TagChangedConcurrently changes the tag in a
// transaction that commits only once the create waits on the tag's row lock.
// The create must then see the change, rather than record a snapshot for a
// tag that is being deleted or is gone.
func TestCreateExternalVolumeSnapshot_TagChangedConcurrently(t *testing.T) {
	tests := []struct {
		name   string
		change func(ctx context.Context, tx pgx.Tx, tag *ateapi.Tag) error
	}{
		{
			name: "marked for deletion",
			change: func(ctx context.Context, tx pgx.Tx, tag *ateapi.Tag) error {
				marked := proto.CloneOf(tag)
				marked.Metadata.DeleteTime = timestamppb.Now()
				b, err := proto.Marshal(marked)
				if err != nil {
					return err
				}
				_, err = tx.Exec(ctx, `UPDATE tags SET version = version + 1, proto = $1 WHERE atespace = $2 AND name = $3`, b, "team-a", "v1")
				return err
			},
		},
		{
			name: "deleted",
			change: func(ctx context.Context, tx pgx.Tx, _ *ateapi.Tag) error {
				_, err := tx.Exec(ctx, `DELETE FROM tags WHERE atespace = $1 AND name = $2`, "team-a", "v1")
				return err
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			s := setupPostgresPersistence(t)
			ctx := t.Context()
			createTestAtespace(t, s, "team-a")
			tag := createTestTag(t, s, "team-a", "v1", pendingTag)

			tx, err := s.pool.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback(context.Background()) //nolint:errcheck // no-op once committed
			if err := tt.change(ctx, tx, tag); err != nil {
				t.Fatalf("changing the tag: %v", err)
			}

			created := make(chan error, 1)
			go func() {
				_, err := s.CreateExternalVolumeSnapshot(ctx, newTestExternalVolumeSnapshot(tag))
				created <- err
			}()
			waitBlockedBy(t, s, tx, created)
			if err := tx.Commit(ctx); err != nil {
				t.Fatalf("committing the tag change: %v", err)
			}
			if err := <-created; !errors.Is(err, store.ErrFailedPrecondition) {
				t.Errorf("CreateExternalVolumeSnapshot = %v, want ErrFailedPrecondition", err)
			}
			if _, err := s.GetExternalVolumeSnapshot(ctx, resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(newTestExternalVolumeSnapshot(tag))); !errors.Is(err, store.ErrNotFound) {
				t.Errorf("GetExternalVolumeSnapshot = %v, want ErrNotFound", err)
			}
		})
	}
}

// TestUpdateExternalVolumeSnapshot_DeletedDuringUpdate deletes the row from
// another connection after the update read it.
func TestUpdateExternalVolumeSnapshot_DeletedDuringUpdate(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, "team-a")
	tag := createTestTag(t, s, "team-a", "v1", pendingTag)
	created, err := s.CreateExternalVolumeSnapshot(ctx, newTestExternalVolumeSnapshot(tag))
	if err != nil {
		t.Fatalf("CreateExternalVolumeSnapshot failed: %v", err)
	}
	ref := resources.ExternalVolumeSnapshotRefFromExternalVolumeSnapshot(created)
	_, err = s.UpdateExternalVolumeSnapshot(ctx, ref, store.PreconditionFrom(created), func(toUpdate *ateapi.ExternalVolumeSnapshot) error {
		if _, err := s.pool.Exec(ctx, `DELETE FROM external_volume_snapshots WHERE atespace = $1 AND name = $2`, ref.Atespace, ref.Name); err != nil {
			return err
		}
		toUpdate.Status.Csi.SnapshotId = "snap-handle"
		return nil
	})
	if !errors.Is(err, store.ErrVersionConflict) {
		t.Errorf("UpdateExternalVolumeSnapshot = %v, want ErrVersionConflict", err)
	}
}

func TestRecordTagVolumeSnapshots(t *testing.T) {
	s := setupPostgresPersistence(t)
	ctx := t.Context()
	createTestAtespace(t, s, "team-a")
	tag := createTestTag(t, s, "team-a", "v1", pendingTag)
	tagRef := resources.TagRefFromTag(tag)

	// Empty snapshot slice is rejected.
	if _, _, err := s.RecordTagVolumeSnapshots(ctx, tagRef, store.PreconditionFrom(tag), nil); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Errorf("RecordTagVolumeSnapshots(nil) = %v, want ErrFailedPrecondition", err)
	}

	// Snapshot with mismatched owner tag UID is rejected.
	bad := newTestExternalVolumeSnapshot(tag)
	bad.Status.Owner.TagUid = "99999999-9999-4999-8999-999999999999"
	if _, _, err := s.RecordTagVolumeSnapshots(ctx, tagRef, store.PreconditionFrom(tag), []*ateapi.ExternalVolumeSnapshot{bad}); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Errorf("RecordTagVolumeSnapshots(mismatched owner) = %v, want ErrFailedPrecondition", err)
	}

	snap := newTestExternalVolumeSnapshot(tag)
	updatedTag, created, err := s.RecordTagVolumeSnapshots(ctx, tagRef, store.PreconditionFrom(tag), []*ateapi.ExternalVolumeSnapshot{snap})
	if err != nil {
		t.Fatalf("RecordTagVolumeSnapshots failed: %v", err)
	}
	if len(created) != 1 || len(updatedTag.GetStatus().GetExternalVolumeSnapshots()) != 1 {
		t.Fatalf("RecordTagVolumeSnapshots created %d snapshots and %d refs, want 1 each", len(created), len(updatedTag.GetStatus().GetExternalVolumeSnapshots()))
	}
	if gotRef := updatedTag.GetStatus().GetExternalVolumeSnapshots()[0]; gotRef.GetUid() != created[0].GetMetadata().GetUid() {
		t.Errorf("tag snapshot ref uid = %q, want %q", gotRef.GetUid(), created[0].GetMetadata().GetUid())
	}

	// Second call on a tag that already recorded snapshots is rejected.
	another := newTestExternalVolumeSnapshot(tag)
	another.Metadata.Name = "another-snap"
	if _, _, err := s.RecordTagVolumeSnapshots(ctx, tagRef, store.PreconditionFrom(updatedTag), []*ateapi.ExternalVolumeSnapshot{another}); !errors.Is(err, store.ErrFailedPrecondition) {
		t.Errorf("second RecordTagVolumeSnapshots = %v, want ErrFailedPrecondition", err)
	}

	byTag, err := s.ListExternalVolumeSnapshotsByTag(ctx, tagRef, tag.GetMetadata().GetUid())
	if err != nil || len(byTag) != 1 || byTag[0].GetMetadata().GetName() != created[0].GetMetadata().GetName() {
		t.Errorf("ListExternalVolumeSnapshotsByTag = %v, %v; want [%s]", byTag, err, created[0].GetMetadata().GetName())
	}
}
