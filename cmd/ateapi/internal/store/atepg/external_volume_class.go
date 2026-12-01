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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func validateExternalVolumeClassColumns(name string, class *ateapi.ExternalVolumeClass, uid string, version int64) error {
	resource := fmt.Sprintf("external volume class %q", name)
	if err := validateProtoMetadataMatchesColumns(resource, class.GetMetadata(), uid, version); err != nil {
		return err
	}
	if class.GetMetadata().GetName() != name {
		return fmt.Errorf("%s name projection %q does not match proto metadata name %q", resource, name, class.GetMetadata().GetName())
	}
	return nil
}

func (p *Persistence) CreateExternalVolumeClass(ctx context.Context, class *ateapi.ExternalVolumeClass) (*ateapi.ExternalVolumeClass, error) {
	dbClass := proto.CloneOf(class)
	if dbClass.Metadata == nil {
		dbClass.Metadata = &ateapi.ResourceMetadata{}
	}
	name := dbClass.GetMetadata().GetName()
	setCreateMetadata(dbClass.Metadata)

	protoBytes, err := proto.Marshal(dbClass)
	if err != nil {
		return nil, fmt.Errorf("marshaling external volume class: %w", err)
	}

	_, err = p.pool.Exec(ctx, `
		INSERT INTO external_volume_classes (name, uid, version, proto)
		VALUES ($1, $2, $3, $4)`,
		name, dbClass.GetMetadata().GetUid(), dbClass.GetMetadata().GetVersion(), protoBytes)
	if err != nil {
		if isUniqueViolation(err) {
			return nil, store.ErrAlreadyExists
		}
		return nil, fmt.Errorf("inserting external volume class %q: %w", name, err)
	}
	return dbClass, nil
}

func (p *Persistence) GetExternalVolumeClass(ctx context.Context, name string) (*ateapi.ExternalVolumeClass, error) {
	var uid string
	var version int64
	var protoBytes []byte
	err := p.pool.QueryRow(ctx, `SELECT uid, version, proto FROM external_volume_classes WHERE name = $1`, name).Scan(&uid, &version, &protoBytes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting external volume class %q: %w", name, err)
	}
	out := &ateapi.ExternalVolumeClass{}
	if err := unmarshalStored(protoBytes, out); err != nil {
		return nil, fmt.Errorf("unmarshaling external volume class: %w", err)
	}
	if err := validateExternalVolumeClassColumns(name, out, uid, version); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *Persistence) ListExternalVolumeClasses(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.ExternalVolumeClass], error) {
	opts, err := store.NormalizeListOptions(opts)
	if err != nil {
		return store.ListResponse[*ateapi.ExternalVolumeClass]{}, err
	}
	pageSize, pageTokenStr := opts.PageSize, opts.PageToken
	token, err := decodePageToken(pageTokenStr, kindExternalVolumeClass, "", 1)
	if err != nil {
		return store.ListResponse[*ateapi.ExternalVolumeClass]{}, err
	}
	var last *string
	if len(token.Last) > 0 {
		last = &token.Last[0]
	}

	rows, err := p.pool.Query(ctx, `
		SELECT name, uid, version, proto FROM external_volume_classes
		WHERE $1::text IS NULL OR name > $1
		ORDER BY name
		LIMIT $2`, last, int64(pageSize)+1)
	if err != nil {
		return store.ListResponse[*ateapi.ExternalVolumeClass]{}, fmt.Errorf("listing external volume classes: %w", err)
	}
	defer rows.Close()

	var names []string
	var result []*ateapi.ExternalVolumeClass
	for rows.Next() {
		var name, uid string
		var version int64
		var protoBytes []byte
		if err := rows.Scan(&name, &uid, &version, &protoBytes); err != nil {
			return store.ListResponse[*ateapi.ExternalVolumeClass]{}, fmt.Errorf("scanning external volume class row: %w", err)
		}
		c := &ateapi.ExternalVolumeClass{}
		if err := unmarshalRow(protoBytes, c, "external volume class", name); err != nil {
			return store.ListResponse[*ateapi.ExternalVolumeClass]{}, err
		}
		if err := validateExternalVolumeClassColumns(name, c, uid, version); err != nil {
			return store.ListResponse[*ateapi.ExternalVolumeClass]{}, err
		}
		result = append(result, c)
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return store.ListResponse[*ateapi.ExternalVolumeClass]{}, fmt.Errorf("listing external volume classes: %w", err)
	}

	var nextToken string
	if len(result) > int(pageSize) {
		result = result[:pageSize]
		nextToken = encodePageToken(kindExternalVolumeClass, "", []string{names[pageSize-1]})
	}
	return store.ListResponse[*ateapi.ExternalVolumeClass]{Items: result, NextPageToken: nextToken}, nil
}

func (p *Persistence) DeleteExternalVolumeClass(ctx context.Context, name string, precondition store.Precondition) (*ateapi.ExternalVolumeClass, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning external volume class delete: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	var uid string
	var version int64
	var protoBytes []byte
	err = tx.QueryRow(ctx, `SELECT uid, version, proto FROM external_volume_classes WHERE name = $1 FOR UPDATE`, name).Scan(
		&uid, &version, &protoBytes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("locking external volume class %q for delete: %w", name, err)
	}
	deleted := &ateapi.ExternalVolumeClass{}
	if err := unmarshalStored(protoBytes, deleted); err != nil {
		return nil, fmt.Errorf("unmarshaling external volume class %q: %w", name, err)
	}
	if err := validateExternalVolumeClassColumns(name, deleted, uid, version); err != nil {
		return nil, err
	}
	if err := precondition.Check(deleted.GetMetadata()); err != nil {
		return nil, err
	}

	commandTag, err := tx.Exec(ctx, `DELETE FROM external_volume_classes WHERE name = $1`, name)
	if err != nil {
		return nil, fmt.Errorf("deleting external volume class %q: %w", name, err)
	}
	if commandTag.RowsAffected() != 1 {
		return nil, fmt.Errorf("deleting external volume class %q affected %d rows, want 1", name, commandTag.RowsAffected())
	}
	if err := p.policyManager.DeleteExternalVolumeClassPolicies(ctx, tx, name); err != nil {
		return nil, fmt.Errorf("deleting authorization tuples for external volume class %q: %w", name, err)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing external volume class delete %q: %w", name, err)
	}
	deleted.Metadata.DeleteTime = timestamppb.Now()
	return deleted, nil
}
