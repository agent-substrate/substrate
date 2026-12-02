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

package controlapi

import (
	"errors"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
)

type preconditionOptions interface {
	GetUid() string
	GetVersion() int64
}

func toDeletePreconditions(opts *ateapi.DeleteOptions) store.Precondition {
	return toPreconditions(opts)
}

func toPreconditions(opts preconditionOptions) store.Precondition {
	if opts == nil {
		return store.Precondition{}
	}
	return store.Precondition{UID: opts.GetUid(), Version: opts.GetVersion()}
}

func actorUIDConflictError(actorRef resources.ActorRef, expectedUID string, err error) error {
	if expectedUID == "" {
		return apierror.Aborted("Actor %s does not have the expected uid", actorRef).WithCause(err)
	}
	return apierror.Aborted("Actor %s does not have uid %s", actorRef, expectedUID).WithCause(err)
}

// checkActorPreconditions returns ABORTED if actor does not match precondition.
func checkActorPreconditions(actorRef resources.ActorRef, precondition store.Precondition, actor *ateapi.Actor) error {
	err := precondition.Check(actor.GetMetadata())
	switch {
	case errors.Is(err, store.ErrUIDConflict):
		return actorUIDConflictError(actorRef, precondition.UID, err)
	case errors.Is(err, store.ErrVersionConflict):
		return apierror.Aborted("Actor %s is not at version %d", actorRef, precondition.Version).WithCause(err)
	}
	return err
}
