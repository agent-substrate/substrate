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
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/grpc/codes"
)

// heldTemplateLeaseStore answers the template lease with ErrLeaseConflict for
// its first conflicts tries, as when the reconciler holds it. A negative
// count conflicts forever.
type heldTemplateLeaseStore struct {
	store.Interface
	key string

	mu        sync.Mutex
	conflicts int
	tries     int
}

func (s *heldTemplateLeaseStore) AcquireLease(ctx context.Context, key string) (*store.Lease, error) {
	if key == s.key {
		s.mu.Lock()
		s.tries++
		held := s.conflicts != 0
		if s.conflicts > 0 {
			s.conflicts--
		}
		s.mu.Unlock()
		if held {
			return nil, store.ErrLeaseConflict
		}
	}
	return s.Interface.AcquireLease(ctx, key)
}

func (s *heldTemplateLeaseStore) setConflicts(n int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.conflicts = n
}

func TestDeleteActorTemplate_HeldTemplateLease(t *testing.T) {
	tests := []struct {
		name string
		// conflicts is how many tries of the lease fail; -1 never frees it.
		conflicts   int
		withVersion bool
		staleVer    bool
		// wantCode is the first call's error code; OK means deleted.
		wantCode   codes.Code
		wantMarked bool
		// retry repeats the call with the same precondition and a free
		// lease, and expects the delete to finish.
		retry bool
	}{
		{name: "waits for the lease", conflicts: 3, wantCode: codes.OK},
		{name: "waits for the lease, version precondition", conflicts: 3, withVersion: true, wantCode: codes.OK},
		{name: "gives up, then a retry finishes", conflicts: -1, wantCode: codes.Aborted, wantMarked: true, retry: true},
		{name: "gives up, then a retry with the same version finishes", conflicts: -1, withVersion: true, wantCode: codes.Aborted, wantMarked: true, retry: true},
		{name: "stale version is refused before the mark", conflicts: -1, staleVer: true, wantCode: codes.Aborted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := t.Context()
			persistence := newTestPersistence(t)
			tmpl := seedSubstrateTemplate(t, ctx, persistence, "tmpl")
			templateRef := resources.ActorTemplateRefFromActorTemplate(tmpl)
			held := &heldTemplateLeaseStore{Interface: persistence, key: templateLeaseKey(templateRef), conflicts: tt.conflicts}
			workflow, _ := newFinalizeWorkflow(held)
			workflow.templateDeleteLeaseWait, workflow.templateDeleteLeasePoll = time.Nanosecond, time.Nanosecond
			if tt.conflicts > 0 {
				workflow.templateDeleteLeaseWait = time.Minute
			}

			precondition := store.Precondition{}
			switch {
			case tt.staleVer:
				precondition = store.Precondition{UID: tmpl.GetMetadata().GetUid(), Version: tmpl.GetMetadata().GetVersion() + 1}
			case tt.withVersion:
				precondition = store.PreconditionFrom(tmpl)
			}
			_, err := workflow.DeleteActorTemplate(ctx, templateRef, precondition)
			if got := apierror.Code(err); got != tt.wantCode {
				t.Fatalf("DeleteActorTemplate = %v (code %v), want code %v", err, got, tt.wantCode)
			}
			if tt.wantCode == codes.Aborted && tt.wantMarked && !strings.Contains(err.Error(), "marked for deletion") {
				t.Errorf("error = %q, want it to say the template is marked for deletion", err)
			}
			if tt.conflicts > 0 && held.tries <= tt.conflicts {
				t.Errorf("lease tries = %d, want more than the %d conflicts", held.tries, tt.conflicts)
			}
			got, getErr := persistence.GetActorTemplate(ctx, templateRef)
			if tt.wantCode == codes.OK {
				if !errors.Is(getErr, store.ErrNotFound) {
					t.Fatalf("GetActorTemplate after delete = %v, want ErrNotFound", getErr)
				}
				return
			}
			if getErr != nil {
				t.Fatal(getErr)
			}
			if marked := got.GetMetadata().GetDeleteTime() != nil; marked != tt.wantMarked {
				t.Fatalf("template marked for deletion = %v, want %v", marked, tt.wantMarked)
			}
			if !tt.retry {
				return
			}
			held.setConflicts(0)
			if _, err := workflow.DeleteActorTemplate(ctx, templateRef, precondition); err != nil {
				t.Fatalf("retried DeleteActorTemplate = %v, want success", err)
			}
			if _, err := persistence.GetActorTemplate(ctx, templateRef); !errors.Is(err, store.ErrNotFound) {
				t.Fatalf("GetActorTemplate after the retried delete = %v, want ErrNotFound", err)
			}
		})
	}
}
