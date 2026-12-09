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
	"slices"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// Every write to reference policies takes row locks in one order, so that no
// two of them can deadlock:
//
//  1. atespaces rows: FOR KEY SHARE on the consumers a write adds.
//  2. external_volume_reference_policies rows.
//  3. external_volume_reference_grants and external_volume_all_atespace_grants
//     rows, written by syncPolicyGrants or deleted by a cascade.
//
// Deleting a policy or its volume locks the policy, then its grants through
// the cascade, which fits the same order.

func (p *Persistence) CreateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error) {
	dbPolicy := proto.CloneOf(policy)
	setCreateMetadata(dbPolicy.Metadata)
	protoBytes, err := proto.Marshal(dbPolicy)
	if err != nil {
		return nil, fmt.Errorf("marshaling reference policy: %w", err)
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning reference policy create: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	if err := lockConsumerAtespaces(ctx, tx, referencePolicyAtespaceNames(dbPolicy)); err != nil {
		return nil, err
	}
	_, err = tx.Exec(ctx, `
		INSERT INTO external_volume_reference_policies (atespace, volume_name, uid, version, proto)
		VALUES ($1, $2, $3, $4, $5)`, volumeRef.Atespace, volumeRef.Name, dbPolicy.GetMetadata().GetUid(), dbPolicy.GetMetadata().GetVersion(), protoBytes)
	if err != nil {
		if isUniqueViolation(err) {
			return nil, store.ErrAlreadyExists
		}
		if isForeignKeyViolation(err) {
			return nil, fmt.Errorf("%w: external volume %s does not exist", store.ErrFailedPrecondition, volumeRef)
		}
		return nil, fmt.Errorf("inserting reference policy for %s: %w", volumeRef, err)
	}
	if err := syncPolicyGrants(ctx, tx, volumeRef, nil, dbPolicy); err != nil {
		return nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing reference policy create for %s: %w", volumeRef, err)
	}
	return dbPolicy, nil
}

func (p *Persistence) GetExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error) {
	return getReferencePolicyRow(ctx, p.pool, volumeRef)
}

func (p *Persistence) UpdateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition, mutate func(*ateapi.ReferencePolicy) error) (*ateapi.ReferencePolicy, error) {
	if err := precondition.ValidateRequired(); err != nil {
		return nil, err
	}
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning reference policy update: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	// Read without a lock: the consumers to lock come from mutate's result,
	// and they must be locked before the policy.
	dbPolicy, err := getReferencePolicyRow(ctx, tx, volumeRef)
	if err != nil {
		return nil, err
	}
	if err := precondition.Check(dbPolicy.GetMetadata()); err != nil {
		return nil, err
	}
	oldPolicy := proto.CloneOf(dbPolicy)
	if err := mutate(dbPolicy); err != nil {
		return nil, err
	}
	dbPolicy.Metadata = setUpdateMetadata(proto.CloneOf(oldPolicy.Metadata))
	protoBytes, err := proto.Marshal(dbPolicy)
	if err != nil {
		return nil, fmt.Errorf("marshaling updated reference policy: %w", err)
	}

	oldNames := referencePolicyAtespaceNames(oldPolicy)
	added := slices.DeleteFunc(referencePolicyAtespaceNames(dbPolicy), func(name string) bool { return slices.Contains(oldNames, name) })
	if err := lockConsumerAtespaces(ctx, tx, added); err != nil {
		return nil, err
	}
	// Lock the policy and check that it is still the one mutate saw.
	var uid string
	var version int64
	err = tx.QueryRow(ctx, `
		SELECT uid, version FROM external_volume_reference_policies
		WHERE atespace = $1 AND volume_name = $2 FOR NO KEY UPDATE`, volumeRef.Atespace, volumeRef.Name).Scan(&uid, &version)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, store.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("locking reference policy for %s: %w", volumeRef, err)
	}
	if err := (store.Precondition{UID: oldPolicy.GetMetadata().GetUid(), Version: oldPolicy.GetMetadata().GetVersion()}).Check(&ateapi.ResourceMetadata{Uid: uid, Version: version}); err != nil {
		return nil, err
	}
	if err := syncPolicyGrants(ctx, tx, volumeRef, oldPolicy, dbPolicy); err != nil {
		return nil, err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE external_volume_reference_policies SET version = $1, proto = $2
		WHERE atespace = $3 AND volume_name = $4`,
		dbPolicy.GetMetadata().GetVersion(), protoBytes, volumeRef.Atespace, volumeRef.Name); err != nil {
		return nil, fmt.Errorf("updating reference policy for %s: %w", volumeRef, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing reference policy update for %s: %w", volumeRef, err)
	}
	return dbPolicy, nil
}

// DeleteExternalVolumeReferencePolicy deletes the policy row. Its grant rows
// go with it through their foreign keys.
func (p *Persistence) DeleteExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, precondition store.Precondition) (*ateapi.ReferencePolicy, error) {
	var version int64
	var uid string
	var protoBytes []byte
	err := p.pool.QueryRow(ctx, `
		DELETE FROM external_volume_reference_policies
		WHERE atespace = $1 AND volume_name = $2
		  AND ($3::text = '' OR uid = $3::text)
		  AND ($4::bigint = 0 OR version = $4::bigint)
		RETURNING uid, version, proto`, volumeRef.Atespace, volumeRef.Name, precondition.UID, precondition.Version).Scan(&uid, &version, &protoBytes)
	if errors.Is(err, pgx.ErrNoRows) {
		err := p.pool.QueryRow(ctx, `SELECT uid, version FROM external_volume_reference_policies WHERE atespace = $1 AND volume_name = $2`, volumeRef.Atespace, volumeRef.Name).Scan(&uid, &version)
		return nil, mapDeleteError(err, uid, version, precondition)
	}
	if err != nil {
		return nil, fmt.Errorf("deleting reference policy for %s: %w", volumeRef, err)
	}
	deleted, err := unmarshalReferencePolicy(uid, version, protoBytes)
	if err != nil {
		return nil, err
	}
	deleted.Metadata.DeleteTime = timestamppb.Now()
	return deleted, nil
}

// lockConsumerAtespaces takes FOR KEY SHARE locks on the atespaces named, in
// name order, so none of them can be deleted before the caller commits. It
// returns ErrFailedPrecondition if one does not exist.
func lockConsumerAtespaces(ctx context.Context, tx pgx.Tx, names []string) error {
	if len(names) == 0 {
		return nil
	}
	rows, err := tx.Query(ctx, `
		SELECT name FROM atespaces WHERE name = ANY($1) ORDER BY name FOR KEY SHARE`, names)
	if err != nil {
		return fmt.Errorf("locking atespaces: %w", err)
	}
	found, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("locking atespaces: %w", err)
	}
	for _, name := range slices.Sorted(slices.Values(names)) {
		if !slices.Contains(found, name) {
			return fmt.Errorf("%w: atespace %q does not exist", store.ErrFailedPrecondition, name)
		}
	}
	return nil
}

// syncPolicyGrants makes the grant rows of volumeRef match newPolicy, given
// that they match oldPolicy, which is nil on create. The caller holds the
// policy row and a lock on every consumer newPolicy adds. Each statement on
// external_volume_reference_grants is keyed by one consumer, so it stays in
// one partition if the table is partitioned.
func syncPolicyGrants(ctx context.Context, tx pgx.Tx, volumeRef resources.ExternalVolumeRef, oldPolicy, newPolicy *ateapi.ReferencePolicy) error {
	oldNames := referencePolicyAtespaceNames(oldPolicy)
	newNames := referencePolicyAtespaceNames(newPolicy)
	batch := &pgx.Batch{}
	for _, name := range oldNames {
		if !slices.Contains(newNames, name) {
			batch.Queue(`
				DELETE FROM external_volume_reference_grants
				WHERE atespace = $1 AND volume_atespace = $2 AND volume_name = $3`, name, volumeRef.Atespace, volumeRef.Name)
		}
	}
	for _, name := range newNames {
		if !slices.Contains(oldNames, name) {
			batch.Queue(`
				INSERT INTO external_volume_reference_grants (atespace, volume_atespace, volume_name)
				VALUES ($1, $2, $3)`, name, volumeRef.Atespace, volumeRef.Name)
		}
	}
	switch oldAll, newAll := oldPolicy.GetAllAtespaces(), newPolicy.GetAllAtespaces(); {
	case newAll && !oldAll:
		batch.Queue(`
			INSERT INTO external_volume_all_atespace_grants (volume_atespace, volume_name)
			VALUES ($1, $2)`, volumeRef.Atespace, volumeRef.Name)
	case oldAll && !newAll:
		batch.Queue(`
			DELETE FROM external_volume_all_atespace_grants
			WHERE volume_atespace = $1 AND volume_name = $2`, volumeRef.Atespace, volumeRef.Name)
	}
	if batch.Len() == 0 {
		return nil
	}
	if err := tx.SendBatch(ctx, batch).Close(); err != nil {
		return fmt.Errorf("writing reference grants for %s: %w", volumeRef, err)
	}
	return nil
}

// referencePolicyAtespaceNames returns the names in policy.atespaces.
func referencePolicyAtespaceNames(policy *ateapi.ReferencePolicy) []string {
	var names []string
	for _, ref := range policy.GetAtespaces() {
		names = append(names, ref.GetName())
	}
	return names
}

func getReferencePolicyRow(ctx context.Context, q querier, volumeRef resources.ExternalVolumeRef) (*ateapi.ReferencePolicy, error) {
	var uid string
	var version int64
	var protoBytes []byte
	err := q.QueryRow(ctx, `
		SELECT uid, version, proto FROM external_volume_reference_policies
		WHERE atespace = $1 AND volume_name = $2`, volumeRef.Atespace, volumeRef.Name).Scan(&uid, &version, &protoBytes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting reference policy for %s: %w", volumeRef, err)
	}
	return unmarshalReferencePolicy(uid, version, protoBytes)
}

func unmarshalReferencePolicy(uid string, version int64, protoBytes []byte) (*ateapi.ReferencePolicy, error) {
	policy := &ateapi.ReferencePolicy{}
	if err := unmarshalStored(protoBytes, policy); err != nil {
		return nil, fmt.Errorf("unmarshaling reference policy: %w", err)
	}
	if err := validateProtoMetadataMatchesColumns("reference policy", policy.GetMetadata(), uid, version); err != nil {
		return nil, err
	}
	return policy, nil
}
