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

func validateCSIDriverColumns(name string, driver *ateapi.CsiDriver, uid string, version int64, driverName string) error {
	resource := fmt.Sprintf("csi driver %q", name)
	if err := validateProtoMetadataMatchesColumns(resource, driver.GetMetadata(), uid, version); err != nil {
		return err
	}
	if driver.GetMetadata().GetName() != name {
		return fmt.Errorf("%s name projection %q does not match proto metadata name %q", resource, name, driver.GetMetadata().GetName())
	}
	if driver.GetDriverName() != driverName {
		return fmt.Errorf("%s driver_name projection %q does not match proto driver_name %q", resource, driverName, driver.GetDriverName())
	}
	return nil
}

func (p *Persistence) CreateCSIDriver(ctx context.Context, driver *ateapi.CsiDriver) (*ateapi.CsiDriver, error) {
	dbDriver := proto.CloneOf(driver)
	if dbDriver.Metadata == nil {
		dbDriver.Metadata = &ateapi.ResourceMetadata{}
	}
	name := dbDriver.GetMetadata().GetName()
	setCreateMetadata(dbDriver.Metadata)
	protoBytes, err := proto.Marshal(dbDriver)
	if err != nil {
		return nil, fmt.Errorf("marshaling csi driver: %w", err)
	}
	_, err = p.pool.Exec(ctx, `
		INSERT INTO csi_drivers (name, uid, version, driver_name, proto)
		VALUES ($1, $2, $3, $4, $5)`,
		name, dbDriver.GetMetadata().GetUid(), dbDriver.GetMetadata().GetVersion(), dbDriver.GetDriverName(), protoBytes)
	if err != nil {
		if isUniqueViolation(err) {
			if pgErrConstraint(err) == "csi_drivers_driver_name_key" {
				return nil, fmt.Errorf("%w: %q", store.ErrDriverNameAlreadyExists, dbDriver.GetDriverName())
			}
			return nil, fmt.Errorf("%w: csi driver %q already exists", store.ErrAlreadyExists, name)
		}
		return nil, fmt.Errorf("inserting csi driver %q: %w", name, err)
	}
	return dbDriver, nil
}

func (p *Persistence) getCSIDriver(ctx context.Context, query, arg string) (*ateapi.CsiDriver, error) {
	var rowName, uid, driverName string
	var version int64
	var protoBytes []byte
	if err := p.pool.QueryRow(ctx, query, arg).Scan(&rowName, &uid, &version, &driverName, &protoBytes); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting csi driver %q: %w", arg, err)
	}
	out := &ateapi.CsiDriver{}
	if err := unmarshalStored(protoBytes, out); err != nil {
		return nil, fmt.Errorf("unmarshaling csi driver: %w", err)
	}
	if err := validateCSIDriverColumns(rowName, out, uid, version, driverName); err != nil {
		return nil, err
	}
	return out, nil
}

func (p *Persistence) GetCSIDriver(ctx context.Context, name string) (*ateapi.CsiDriver, error) {
	return p.getCSIDriver(ctx, `SELECT name, uid, version, driver_name, proto FROM csi_drivers WHERE name = $1`, name)
}

func (p *Persistence) GetCSIDriverByDriverName(ctx context.Context, driverName string) (*ateapi.CsiDriver, error) {
	return p.getCSIDriver(ctx, `SELECT name, uid, version, driver_name, proto FROM csi_drivers WHERE driver_name = $1`, driverName)
}

func (p *Persistence) ListCSIDrivers(ctx context.Context, opts store.ListOptions) (store.ListResponse[*ateapi.CsiDriver], error) {
	opts, err := store.NormalizeListOptions(opts)
	if err != nil {
		return store.ListResponse[*ateapi.CsiDriver]{}, err
	}
	pageSize := opts.PageSize
	token, err := decodePageToken(opts.PageToken, kindCSIDriver, "", 1)
	if err != nil {
		return store.ListResponse[*ateapi.CsiDriver]{}, err
	}
	var last *string
	if len(token.Last) > 0 {
		last = &token.Last[0]
	}
	rows, err := p.pool.Query(ctx, `
		SELECT name, uid, version, driver_name, proto FROM csi_drivers
		WHERE $1::text IS NULL OR name > $1
		ORDER BY name
		LIMIT $2`, last, int64(pageSize)+1)
	if err != nil {
		return store.ListResponse[*ateapi.CsiDriver]{}, fmt.Errorf("listing csi drivers: %w", err)
	}
	defer rows.Close()

	var names []string
	var result []*ateapi.CsiDriver
	for rows.Next() {
		var name, uid, driverName string
		var version int64
		var protoBytes []byte
		if err := rows.Scan(&name, &uid, &version, &driverName, &protoBytes); err != nil {
			return store.ListResponse[*ateapi.CsiDriver]{}, fmt.Errorf("scanning csi driver row: %w", err)
		}
		driver := &ateapi.CsiDriver{}
		if err := unmarshalRow(protoBytes, driver, "csi driver", name); err != nil {
			return store.ListResponse[*ateapi.CsiDriver]{}, err
		}
		if err := validateCSIDriverColumns(name, driver, uid, version, driverName); err != nil {
			return store.ListResponse[*ateapi.CsiDriver]{}, err
		}
		result = append(result, driver)
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		return store.ListResponse[*ateapi.CsiDriver]{}, fmt.Errorf("listing csi drivers: %w", err)
	}
	var nextToken string
	if len(result) > int(pageSize) {
		result = result[:pageSize]
		nextToken = encodePageToken(kindCSIDriver, "", []string{names[pageSize-1]})
	}
	return store.ListResponse[*ateapi.CsiDriver]{Items: result, NextPageToken: nextToken}, nil
}

func (p *Persistence) UpdateCSIDriver(ctx context.Context, name string, precondition store.Precondition, mutate func(toUpdate *ateapi.CsiDriver) error) (*ateapi.CsiDriver, error) {
	if err := precondition.ValidateRequired(); err != nil {
		return nil, err
	}
	var currentUID, currentDriverName string
	var currentVersion int64
	var currentBytes []byte
	err := p.pool.QueryRow(ctx, `SELECT uid, version, driver_name, proto FROM csi_drivers WHERE name = $1`, name).Scan(
		&currentUID, &currentVersion, &currentDriverName, &currentBytes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("getting csi driver %q for update: %w", name, err)
	}
	dbDriver := &ateapi.CsiDriver{}
	if err := unmarshalStored(currentBytes, dbDriver); err != nil {
		return nil, fmt.Errorf("unmarshaling csi driver %q: %w", name, err)
	}
	if err := validateCSIDriverColumns(name, dbDriver, currentUID, currentVersion, currentDriverName); err != nil {
		return nil, err
	}
	if err := precondition.Check(dbDriver.GetMetadata()); err != nil {
		return nil, err
	}

	// Snapshot the stored metadata before handing the driver to mutate.
	// Immutable fields are enforced by declarative validation in the service layer.
	oldMeta := proto.CloneOf(dbDriver.GetMetadata())
	if mutate != nil {
		if err := mutate(dbDriver); err != nil {
			return nil, err
		}
	}
	dbDriver.Metadata = setUpdateMetadata(oldMeta)
	if dbDriver.GetDriverName() != currentDriverName {
		return nil, fmt.Errorf("updating csi driver %q: driver_name is immutable", name)
	}

	updatedBytes, err := proto.Marshal(dbDriver)
	if err != nil {
		return nil, fmt.Errorf("marshaling csi driver: %w", err)
	}
	commandTag, err := p.pool.Exec(ctx, `
		UPDATE csi_drivers SET version = $1, proto = $2
		WHERE name = $3 AND uid = $4 AND version = $5`,
		dbDriver.GetMetadata().GetVersion(), updatedBytes, name, currentUID, currentVersion)
	if err != nil {
		return nil, fmt.Errorf("updating csi driver %q: %w", name, err)
	}
	if commandTag.RowsAffected() == 0 {
		return nil, store.ErrVersionConflict
	}
	if commandTag.RowsAffected() != 1 {
		return nil, fmt.Errorf("updating csi driver %q affected %d rows, want 1", name, commandTag.RowsAffected())
	}
	return dbDriver, nil
}

func (p *Persistence) DeleteCSIDriver(ctx context.Context, name string, precondition store.Precondition) (*ateapi.CsiDriver, error) {
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("beginning csi driver delete: %w", err)
	}
	defer tx.Rollback(ctx) //nolint:errcheck // no-op once committed

	var uid, driverName string
	var version int64
	var protoBytes []byte
	err = tx.QueryRow(ctx, `SELECT uid, version, driver_name, proto FROM csi_drivers WHERE name = $1 FOR UPDATE`, name).Scan(
		&uid, &version, &driverName, &protoBytes)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, store.ErrNotFound
		}
		return nil, fmt.Errorf("locking csi driver %q for delete: %w", name, err)
	}
	deleted := &ateapi.CsiDriver{}
	if err := unmarshalStored(protoBytes, deleted); err != nil {
		return nil, fmt.Errorf("unmarshaling csi driver %q: %w", name, err)
	}
	if err := validateCSIDriverColumns(name, deleted, uid, version, driverName); err != nil {
		return nil, err
	}
	if err := precondition.Check(deleted.GetMetadata()); err != nil {
		return nil, err
	}

	commandTag, err := tx.Exec(ctx, `DELETE FROM csi_drivers WHERE name = $1`, name)
	if err != nil {
		return nil, fmt.Errorf("deleting csi driver %q: %w", name, err)
	}
	if commandTag.RowsAffected() != 1 {
		return nil, fmt.Errorf("deleting csi driver %q affected %d rows, want 1", name, commandTag.RowsAffected())
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("committing csi driver delete %q: %w", name, err)
	}
	deleted.Metadata.DeleteTime = timestamppb.Now()
	return deleted, nil
}
