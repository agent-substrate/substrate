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

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func (p *Persistence) CreateExternalVolumeReferencePolicy(ctx context.Context, volumeRef resources.ExternalVolumeRef, policy *ateapi.ReferencePolicy) (*ateapi.ReferencePolicy, error) {
	dbPolicy := proto.CloneOf(policy)
	setCreateMetadata(dbPolicy.Metadata)
	protoBytes, err := proto.Marshal(dbPolicy)
	if err != nil {
		return nil, fmt.Errorf("marshaling reference policy: %w", err)
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO external_volume_reference_policies (atespace, volume_name, uid, version, proto, atespaces, all_atespaces)
		VALUES ($1, $2, $3, $4, $5, $6, $7)`, volumeRef.Atespace, volumeRef.Name, dbPolicy.GetMetadata().GetUid(), dbPolicy.GetMetadata().GetVersion(), protoBytes,
		referencePolicyAtespaceNames(dbPolicy), dbPolicy.GetAllAtespaces())
	if err != nil {
		if isUniqueViolation(err) {
			return nil, store.ErrAlreadyExists
		}
		if isForeignKeyViolation(err) {
			return nil, store.ErrFailedPrecondition
		}
		return nil, fmt.Errorf("inserting reference policy for %s: %w", volumeRef, err)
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
	dbPolicy, err := getReferencePolicyRow(ctx, p.pool, volumeRef)
	if err != nil {
		return nil, err
	}
	currentUID := dbPolicy.GetMetadata().GetUid()
	currentVersion := dbPolicy.GetMetadata().GetVersion()
	if err := precondition.Check(dbPolicy.GetMetadata()); err != nil {
		return nil, err
	}
	oldMeta := proto.CloneOf(dbPolicy.Metadata)
	if err := mutate(dbPolicy); err != nil {
		return nil, err
	}
	dbPolicy.Metadata = setUpdateMetadata(oldMeta)
	protoBytes, err := proto.Marshal(dbPolicy)
	if err != nil {
		return nil, fmt.Errorf("marshaling updated reference policy: %w", err)
	}
	commandTag, err := p.pool.Exec(ctx, `
		UPDATE external_volume_reference_policies SET version = $1, proto = $2, atespaces = $3, all_atespaces = $4
		WHERE atespace = $5 AND volume_name = $6 AND uid = $7 AND version = $8`,
		dbPolicy.GetMetadata().GetVersion(), protoBytes, referencePolicyAtespaceNames(dbPolicy), dbPolicy.GetAllAtespaces(),
		volumeRef.Atespace, volumeRef.Name, currentUID, currentVersion)
	if err != nil {
		return nil, fmt.Errorf("updating reference policy for %s: %w", volumeRef, err)
	}
	if commandTag.RowsAffected() == 0 {
		return nil, store.ErrVersionConflict
	}
	if commandTag.RowsAffected() != 1 {
		return nil, fmt.Errorf("updating reference policy for %s affected %d rows, want 1", volumeRef, commandTag.RowsAffected())
	}
	return dbPolicy, nil
}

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

// referencePolicyAtespaceNames returns the names in policy.atespaces for the
// atespaces column. It is never nil, since the column is NOT NULL.
func referencePolicyAtespaceNames(policy *ateapi.ReferencePolicy) []string {
	names := make([]string, 0, len(policy.GetAtespaces()))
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
