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

package workerservice

import (
	"context"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ateapi/internal/store"
	"go.ate.dev/substrate/internal/installdefaults"
	"go.ate.dev/substrate/internal/resources"
)

// The Worker every test in this package calls about, and the node its atelet
// runs on.
const (
	testWorkerName = "8f1c2d34-5e6a-4b7c-9d8e-0f1a2b3c4d5e"
	testNode       = "node-1"
)

// testAteletSPIFFEID is the atelet identity a Server accepts, and the one the
// certificates from ateletauthtest carry.
var testAteletSPIFFEID = installdefaults.SPIFFEID(installdefaults.SystemNamespace, installdefaults.AteletServiceAccount)

// fakeControl stands in for the Control service. What it records is the
// point of most of the tests: whether the request reached the operation at
// all.
type fakeControl struct {
	calls []*ateapi.SuspendActorRequest
	resp  *ateapi.SuspendActorResponse
	err   error
	// onSuspend, if set, runs before SuspendActor returns, as a write that
	// races the suspend would.
	onSuspend func()

	reports    []appliedReport
	reportErr  error
	crashCalls []crashCall
	crashResp  *ateapi.Actor
}

func (f *fakeControl) SuspendActor(_ context.Context, req *ateapi.SuspendActorRequest) (*ateapi.SuspendActorResponse, error) {
	f.calls = append(f.calls, req)
	if f.onSuspend != nil {
		f.onSuspend()
	}
	return f.resp, f.err
}

func (f *fakeControl) ApplyActorSnapshotState(_ context.Context, actorRef resources.ActorRef, actorUID, node string, state *ateapi.ActorSnapshotState) error {
	f.reports = append(f.reports, appliedReport{actorRef: actorRef, actorUID: actorUID, node: node, state: state})
	return f.reportErr
}

// appliedReport is one ApplyActorSnapshotState call.
type appliedReport struct {
	actorRef resources.ActorRef
	actorUID string
	node     string
	state    *ateapi.ActorSnapshotState
}

// crashCall is one CrashActorReportedByWorker call.
type crashCall struct {
	ActorRef                      resources.ActorRef
	ActorUID, WorkerName, Message string
	Detail                        *ateapi.CrashDetail
}

func (f *fakeControl) CrashActorReportedByWorker(_ context.Context, actorRef resources.ActorRef, actorUID, workerName, message string, detail *ateapi.CrashDetail) (*ateapi.Actor, error) {
	f.crashCalls = append(f.crashCalls, crashCall{actorRef, actorUID, workerName, message, detail})
	return f.crashResp, f.err
}

// testEpoch is the epoch seedReportedWorker records as acquired and active.
const testEpoch = 3

// testIPs are the pod IPs seedReportedWorker records as registered.
var testIPs = []string{"10.1.2.3"}

// seedReportedWorker registers a Worker on nodeName whose worker process has
// already registered with testEpoch, testIPs and capacity, and reported its
// default runtime: identity from the pod, the way the syncer writes it, plus
// the result of an earlier registration.
func seedReportedWorker(t *testing.T, st store.Interface, nodeName string, capacity *ateapi.WorkerResources) *ateapi.Worker {
	t.Helper()
	return seedWorker(t, st, testWorkerName, nodeName, &ateapi.WorkerStatus{
		State:           ateapi.WorkerState_WORKER_STATE_ACTIVE,
		IssuedEpoch:     testEpoch,
		RegisteredEpoch: testEpoch,
		Ips:             testIPs,
		Capacity:        capacity,
		SandboxClasses:  testSandboxClasses,
	})
}

// seedWorker registers a Worker named name on nodeName, with status already
// recorded. name doubles as the pod UID, so it must be UUID-shaped.
func seedWorker(t *testing.T, st store.Interface, name, nodeName string, status *ateapi.WorkerStatus) *ateapi.Worker {
	t.Helper()
	created, err := st.CreateWorker(context.Background(), &ateapi.Worker{
		Metadata:        &ateapi.ResourceMetadata{Name: name},
		WorkerNamespace: "ate-system",
		WorkerPool:      "pool-1",
		WorkerPod:       "worker-pod-1",
		WorkerPodUid:    name,
		NodeName:        nodeName,
		Status:          status,
	})
	if err != nil {
		t.Fatalf("seeding worker %s: %v", name, err)
	}
	return created
}
