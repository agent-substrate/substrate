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
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/jackc/pgx/v5"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/proto"
)

// maxExternalVolumeActorRefs matches the +k8s:maxItems=256 bound on
// ExternalVolumeStatus.refs.
const maxExternalVolumeActorRefs = 256

// sharedExternalVolumeRefs returns the deduplicated, sorted list of borrowed
// ExternalVolume refs on actor. Sorting establishes a canonical lock order
// across concurrent multi-volume CreateActor transactions.
func sharedExternalVolumeRefs(actor *ateapi.Actor) []resources.ExternalVolumeRef {
	seen := make(map[resources.ExternalVolumeRef]struct{})
	var refs []resources.ExternalVolumeRef
	for _, vol := range actor.GetStatus().GetExternalVolumes() {
		if !vol.GetShared() {
			continue
		}
		ev := vol.GetExternalVolume()
		if ev == nil || ev.GetAtespace() == "" || ev.GetName() == "" {
			continue
		}
		ref := resources.ExternalVolumeRefFromObjectRef(ev)
		if _, ok := seen[ref]; ok {
			continue
		}
		seen[ref] = struct{}{}
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, func(a, b resources.ExternalVolumeRef) int {
		if c := cmp.Compare(a.Atespace, b.Atespace); c != 0 {
			return c
		}
		return cmp.Compare(a.Name, b.Name)
	})
	return refs
}

// bindActorExternalVolumes locks each borrowed ExternalVolume in tx, checks
// that it is READY and under the ref limit, and records an inactive ActorRef
// before the actor row is inserted.
func bindActorExternalVolumes(ctx context.Context, tx pgx.Tx, actor *ateapi.Actor) error {
	refs := sharedExternalVolumeRefs(actor)
	if len(refs) == 0 {
		return nil
	}
	actorUID := actor.GetMetadata().GetUid()
	actorObjRef := &ateapi.ObjectRef{
		Atespace: actor.GetMetadata().GetAtespace(),
		Name:     actor.GetMetadata().GetName(),
	}
	for _, ref := range refs {
		var currentUID string
		var currentVersion int64
		var currentBytes []byte
		err := tx.QueryRow(ctx, `
			SELECT uid, version, proto FROM external_volumes
			WHERE atespace = $1 AND name = $2
			FOR UPDATE`, ref.Atespace, ref.Name).Scan(&currentUID, &currentVersion, &currentBytes)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return store.ErrFailedPrecondition
			}
			return fmt.Errorf("locking external volume %s/%s: %w", ref.Atespace, ref.Name, err)
		}
		ev := &ateapi.ExternalVolume{}
		if err := unmarshalStored(currentBytes, ev); err != nil {
			return fmt.Errorf("unmarshaling external volume %s/%s: %w", ref.Atespace, ref.Name, err)
		}
		if err := validateProtoMetadataMatchesColumns(fmt.Sprintf("external volume %s/%s", ref.Atespace, ref.Name), ev.GetMetadata(), currentUID, currentVersion); err != nil {
			return err
		}
		st := ev.GetStatus()
		if st == nil || st.GetOwnerActorUid() != "" || st.GetState() != ateapi.ExternalVolumeState_EXTERNAL_VOLUME_STATE_READY || st.GetCsi() == nil {
			return store.ErrFailedPrecondition
		}
		if len(st.GetRefs()) >= maxExternalVolumeActorRefs {
			return store.ErrFailedPrecondition
		}
		alreadyPresent := false
		for _, r := range st.Refs {
			if r.GetActorUid() == actorUID {
				alreadyPresent = true
				break
			}
		}
		if !alreadyPresent {
			st.Refs = append(st.Refs, &ateapi.ExternalVolumeActorRef{
				ActorUid: actorUID,
				Actor:    actorObjRef,
				Active:   false,
			})
		}
		ev.Metadata = setUpdateMetadata(proto.CloneOf(ev.Metadata))
		updatedBytes, err := proto.Marshal(ev)
		if err != nil {
			return fmt.Errorf("marshaling external volume %s/%s: %w", ref.Atespace, ref.Name, err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE external_volumes
			SET version = $1, proto = $2
			WHERE atespace = $3 AND name = $4`,
			ev.GetMetadata().GetVersion(), updatedBytes, ref.Atespace, ref.Name); err != nil {
			return fmt.Errorf("updating external volume %s/%s: %w", ref.Atespace, ref.Name, err)
		}
	}
	return nil
}
