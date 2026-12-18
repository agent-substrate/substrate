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

package mock_test

import (
	"sync"
	"testing"

	"go.ate.dev/substrate/internal/imageprovider/client"
	"go.ate.dev/substrate/internal/imageprovider/client/mock"
)

// The mock records copies, so a caller that reuses its request or slice does
// not change the recorded calls.
func TestClientRecordsCopies(t *testing.T) {
	m := mock.New("")
	ctx := t.Context()
	prep := &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a", AuthKey: "k"}
	_, _ = m.PrepareImage(ctx, prep)
	prep.HolderID = "b"
	set := &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u"}}
	_, _ = m.SetCredentials(ctx, set)
	set.AuthConfig.Username = "other"
	rel := &client.ReleaseRequest{HolderID: "a"}
	_ = m.ReleaseImage(ctx, rel)
	rel.HolderID = "b"
	ids := []string{"a"}
	_, _ = m.ReconcileImages(ctx, ids, 7)
	ids[0] = "b"

	if got := m.PrepareCalls[0].HolderID; got != "a" {
		t.Errorf("PrepareCalls[0] holder = %q, want a", got)
	}
	if got := m.SetCredentialsCalls[0].AuthConfig.Username; got != "u" {
		t.Errorf("SetCredentialsCalls[0] user = %q, want u", got)
	}
	if got := m.ReleaseCalls[0].HolderID; got != "a" {
		t.Errorf("ReleaseCalls[0] holder = %q, want a", got)
	}
	if got := m.ReconcileCalls[0]; got.HolderIDs[0] != "a" || got.SnapshotSequence != 7 {
		t.Errorf("ReconcileCalls[0] = %+v, want holder a and sequence 7", got)
	}
}

func TestClientSequenceIncreases(t *testing.T) {
	m := mock.New("")
	if a, b := m.Sequence(), m.Sequence(); a <= 0 || b <= a {
		t.Errorf("Sequence() = %d then %d, want positive and increasing", a, b)
	}
}

func TestClientSetCredentialsNilAndConcurrentSnapshots(t *testing.T) {
	m := mock.New("")
	ctx := t.Context()
	res, err := m.SetCredentials(ctx, nil)
	if err != nil || res.Generation <= 0 {
		t.Fatalf("SetCredentials(nil) = %+v, %v; want positive generation", res, err)
	}
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			_, _ = m.PrepareImage(ctx, &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a"})
			_ = m.ReleaseImage(ctx, &client.ReleaseRequest{HolderID: "a"})
			_, _ = m.ReconcileImages(ctx, []string{"a"}, 1)
			_, _ = m.SetCredentials(ctx, &client.SetCredentialsRequest{AuthKey: "k", AuthConfig: &client.AuthConfig{Username: "u"}})
		})
		wg.Go(func() {
			_ = m.RecordedPrepareCalls()
			_ = m.RecordedReleaseCalls()
			_ = m.RecordedReconcileCalls()
			_ = m.RecordedSetCredentialsCalls()
		})
	}
	wg.Wait()
	if got := len(m.RecordedSetCredentialsCalls()); got != 5 {
		t.Errorf("RecordedSetCredentialsCalls = %d, want 5", got)
	}
}
