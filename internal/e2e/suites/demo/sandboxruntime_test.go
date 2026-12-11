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

package demo

import (
	"context"
	"encoding/json"
	"runtime"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/resources"
	"google.golang.org/protobuf/testing/protocmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/retry"
)

// TestSandboxConfigEdit covers what a suspended actor's MEMORY snapshot
// restores at after its pool's SandboxConfig is edited. Each case starts from
// its own pool on a SandboxConfig holding one version, v1, with an actor
// suspended on it (memory=2, file=2, rootfs=2). After the edit the worker
// re-registers, the actor resumes, and its next suspend stamps the snapshot
// with the runtime it resumed under.
func TestSandboxConfigEdit(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// edit returns the defaultVersion and versions to apply to a config
		// that starts with v1 alone.
		edit func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig)
		// wantFidelity is the fidelity the actor restores at after the edit.
		wantFidelity ateapi.SnapshotFidelity
		// wantOnV1 says the actor still restores under v1's runtime, which
		// the worker then lists in restorable_runtimes. Otherwise it restores
		// under the worker's new default_runtime.
		wantOnV1 bool
		// repoint moves the actor to a copy of its template before the edit.
		repoint bool
		// wantDetached says the resume leaves no node-local checkpoint: a
		// runtime fallback detaches it to durable storage first. The fallback
		// to VOLUMES for a replaced template needs no runtime and keeps it.
		wantDetached bool
		// checkWorker, if set, inspects the worker after it re-registered.
		checkWorker func(t *testing.T, status *ateapi.WorkerStatus)
	}{{
		name: "new default keeps old version restorable",
		edit: func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig) {
			return v2.Name, []atev1.SandboxVersionConfig{v1, v2}
		},
		wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		wantOnV1:     true,
	}, {
		name: "disabled version falls back to ROOTFS",
		edit: func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig) {
			return v2.Name, []atev1.SandboxVersionConfig{withState(v1, atev1.SandboxVersionStateDisabled), v2}
		},
		wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		wantDetached: true,
	}, {
		// The snapshot was taken under another template, which forces VOLUMES
		// on its own; the runtime fallback alone would keep ROOTFS.
		name:    "replaced template on disabled version falls back to VOLUMES",
		repoint: true,
		edit: func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig) {
			return v2.Name, []atev1.SandboxVersionConfig{withState(v1, atev1.SandboxVersionStateDisabled), v2}
		},
		wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES,
	}, {
		// Compatibility keys on sandbox_bundle_hash, not on version names:
		// "v1" now carries v2's assets as the default and "v2" carries v1's,
		// each with a duplicate alias. The worker lists v1's hash once and
		// does not repeat the default in restorable_runtimes.
		name: "swapped version names keep the bundle restorable",
		edit: func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig) {
			return v1.Name, []atev1.SandboxVersionConfig{
				withName(v2, v1.Name), withName(v2, v1.Name+"-alias"),
				withName(v1, v2.Name), withName(v1, v2.Name+"-alias"),
			}
		},
		wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
		wantOnV1:     true,
		checkWorker: func(t *testing.T, status *ateapi.WorkerStatus) {
			if classes := status.GetSandboxClasses(); len(classes) != 1 || len(classes[0].GetRestorableRuntimes()) != 1 {
				t.Fatalf("restorable_runtimes did not deduplicate identical bundle hashes: %v", classes)
			}
		},
	}, {
		// The version keeps its name but its assets change, so its hash
		// changes and no worker can restore the snapshot's memory.
		name: "asset edit under the same version name falls back to ROOTFS",
		edit: func(v1, v2 atev1.SandboxVersionConfig) (string, []atev1.SandboxVersionConfig) {
			return v1.Name, []atev1.SandboxVersionConfig{withName(v2, v1.Name)}
		},
		wantFidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		wantDetached: true,
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := setupSuspendedV1Actor(t, "config-edit")
			if tt.repoint {
				f.repoint(t)
			}
			defaultVersion, versions := tt.edit(f.v1, f.v2)
			f.updateVersions(t, defaultVersion, versions)
			// The worker matched v1 as its default before the edit, so also
			// wait for the default to move off v1's hash.
			status := f.waitForWorker(t, func(status *ateapi.WorkerStatus) bool {
				defHash := runtimeAttribute(hardware.ColdBootRuntime(status), hardware.AttrSandboxBundleHash)
				return defHash != "" && defHash != f.v1Hash && hardware.WorkerMatches(status, f.v1Runtime) == tt.wantOnV1
			})
			if tt.checkWorker != nil {
				tt.checkWorker(t, status)
			}
			wantRuntime := f.v1Runtime
			if !tt.wantOnV1 {
				wantRuntime = hardware.ColdBootRuntime(status)
			}
			resumed := f.resumeAndCheck(t, tt.wantFidelity, wantRuntime)
			if tt.wantDetached {
				f.requireDetached(t, resumed)
			}
		})
	}
}

// TestTagCloneOnDisabledVersion covers an actor cloned from a Tag whose
// snapshot is stamped with a version that was disabled afterwards:
//  1. An actor boots on v1, increments its counters twice (memory=2, file=2,
//     rootfs=2) and suspends. A Tag created from it carries the v1-stamped
//     snapshot.
//  2. The SandboxConfig switches defaultVersion to v2 and disables v1, so no
//     worker can restore v1.
//  3. An actor cloned from the Tag borrows that snapshot and drops from
//     MEMORY to ROOTFS on v2 (memory=1, file=3, rootfs=3).
func TestTagCloneOnDisabledVersion(t *testing.T) {
	t.Parallel()
	f := setupSuspendedV1Actor(t, "tag-clone")

	tagRef := &ateapi.ObjectRef{Atespace: demoAtespace, Name: "tag-" + f.actorName}
	t.Cleanup(func() {
		_, _ = f.clients.SubstrateAPI.DeleteTag(context.Background(), &ateapi.DeleteTagRequest{Tag: tagRef})
	})
	tag, err := f.clients.SubstrateAPI.CreateTag(f.ctx, &ateapi.CreateTagRequest{
		Tag: &ateapi.Tag{
			Metadata:    &ateapi.ResourceMetadata{Atespace: demoAtespace, Name: tagRef.GetName()},
			Scope:       ateapi.TagScope_TAG_SCOPE_ATESPACE,
			SourceActor: f.actorRef,
		},
	})
	if err != nil {
		t.Fatalf("failed to create Tag from v1 actor: %v", err)
	}
	if diff := cmp.Diff(f.v1Runtime, tag.GetStatus().GetSnapshot().GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Fatalf("tag snapshot stamp mismatch (-want v1 +got):\n%s", diff)
	}

	// 2. Switch defaultVersion to v2 and disable v1.
	f.updateVersions(t, f.v2.Name, []atev1.SandboxVersionConfig{withState(f.v1, atev1.SandboxVersionStateDisabled), f.v2})
	status := f.waitForWorker(t, func(status *ateapi.WorkerStatus) bool {
		defHash := runtimeAttribute(hardware.ColdBootRuntime(status), hardware.AttrSandboxBundleHash)
		return defHash != "" && defHash != f.v1Hash && !hardware.WorkerMatches(status, f.v1Runtime)
	})

	// 3. A clone of the Tag drops to ROOTFS on v2.
	clone := f.cloneFromTag(t, tagRef, "clone-"+f.actorName)
	clone.resumeAndCheck(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, hardware.ColdBootRuntime(status))
}

// TestAsyncSuspendSandboxRuntime covers the resume of an asynchronously
// suspended actor, whose MEMORY checkpoint is node-local, after SandboxConfig
// version changes. atelet detaches such a checkpoint on its own after
// --snapshot-detach-delay (30s in e2e), so each change comes before the
// asynchronous suspend and the resume follows it at once.
//  1. An actor boots on v1, increments its counters twice (memory=2, file=2,
//     rootfs=2), and suspends synchronously with a v1-stamped MEMORY snapshot.
//  2. The SandboxConfig moves defaultVersion to v2 with v1 still Enabled. The
//     actor restores MEMORY on v1 through restorable_runtimes (memory=3,
//     file=3, rootfs=3) and suspends asynchronously. It then restores MEMORY
//     on its node without detaching the checkpoint (memory=4, file=4,
//     rootfs=4).
//  3. The SandboxConfig disables v1 while the actor runs on it. The worker
//     re-registers without v1 and the actor keeps running.
//  4. The actor suspends asynchronously on v1. No worker on its node restores
//     v1 at MEMORY, so ResumeActor detaches the checkpoint to durable storage
//     and then restores at ROOTFS on v2 (memory=1, file=5, rootfs=5), the
//     same checks TestSandboxConfigEdit makes after a synchronous suspend.
func TestAsyncSuspendSandboxRuntime(t *testing.T) {
	t.Parallel()
	f := setupSuspendedV1Actor(t, "async-suspend")

	// 2. Move the default to v2 with v1 still Enabled, then suspend
	// asynchronously and resume in place.
	f.updateVersions(t, f.v2.Name, []atev1.SandboxVersionConfig{f.v1, f.v2})
	f.waitForWorker(t, func(status *ateapi.WorkerStatus) bool {
		defHash := runtimeAttribute(hardware.ColdBootRuntime(status), hardware.AttrSandboxBundleHash)
		return defHash != "" && defHash != f.v1Hash && hardware.WorkerMatches(status, f.v1Runtime)
	})
	f.resume(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, f.v1Runtime)
	f.suspend(t, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, f.v1Runtime)
	status := f.resume(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, f.v1Runtime)
	if !hasLocalSnapshot(status) {
		t.Fatalf("local checkpoint detached although restorable_runtimes matched: %v", status.GetSnapshots())
	}

	// 3. Disable v1 while the actor runs on it.
	f.updateVersions(t, f.v2.Name, []atev1.SandboxVersionConfig{withState(f.v1, atev1.SandboxVersionStateDisabled), f.v2})
	workerStatus := f.waitForWorker(t, func(status *ateapi.WorkerStatus) bool {
		defHash := runtimeAttribute(hardware.ColdBootRuntime(status), hardware.AttrSandboxBundleHash)
		return defHash != "" && defHash != f.v1Hash && !hardware.WorkerMatches(status, f.v1Runtime)
	})
	v2Runtime := hardware.ColdBootRuntime(workerStatus)

	// 4. Suspend asynchronously and resume at once: ResumeActor detaches the
	// checkpoint, then falls back to ROOTFS on v2.
	f.suspend(t, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS, f.v1Runtime)
	f.requireDetached(t, f.resumeAndCheck(t, ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, v2Runtime))
}

// sandboxRuntimeFixture is a suspended actor on a pool whose SandboxConfig
// the test owns, so the test can edit versions and watch the worker
// re-register and the actor resume.
type sandboxRuntimeFixture struct {
	ctx         context.Context
	clients     *e2e.Clients
	namespace   string
	poolName    string
	class       atev1.SandboxClass
	configName  string
	v1, v2      atev1.SandboxVersionConfig
	tmpl        *ateapi.ActorTemplate
	templateRef *ateapi.ObjectRef
	actorName   string
	actorRef    *ateapi.ObjectRef
	workerRef   *ateapi.ObjectRef
	// memory, file, and rootfs are the counters the actor last reported, and
	// generation that of its latest snapshot. resume, call, and suspend
	// advance them.
	memory, file, rootfs int
	generation           int32
	// v1Runtime is the runtime the actor first ran under, and v1Hash its
	// sandbox_bundle_hash.
	v1Runtime *ateapi.ActorSandboxRuntime
	v1Hash    string
}

// setupSuspendedV1Actor creates a SandboxConfig holding one version, v1,
// copied from the cluster's class default, a one-worker pool pinned to it, a
// counter ActorTemplate without a golden snapshot, and an actor. It runs the
// actor on v1 for two calls (memory=2, file=2, rootfs=2), suspends it
// synchronously, and checks the MEMORY snapshot is stamped with v1. f.v2 is a
// second version with a different sandbox_bundle_hash that the config does
// not hold yet.
func setupSuspendedV1Actor(t *testing.T, prefix string) *sandboxRuntimeFixture {
	t.Helper()
	nsObj := e2e.CreateNamespace(t)
	ctx := context.Background()
	clients := e2e.GetClients()

	class := atev1.SandboxClassGvisor
	if e2e.IsMicroVM() {
		class = atev1.SandboxClassMicroVM
	}
	baseConfig := newestClassDefault(t, ctx, clients, class)
	v1 := defaultVersionFromConfig(t, baseConfig, "v1")
	v2 := secondSandboxVersion(t, baseConfig, v1, "v2", class)

	configName := "e2e-" + prefix + "-" + nsObj.Name
	if _, err := clients.SubstrateK8s.AteV1().SandboxConfigs().Create(ctx, &atev1.SandboxConfig{
		ObjectMeta: metav1.ObjectMeta{Name: configName},
		Spec: atev1.SandboxConfigSpec{
			SandboxClass:   class,
			DefaultVersion: v1.Name,
			Versions:       []atev1.SandboxVersionConfig{v1},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("failed to create SandboxConfig %s: %v", configName, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_ = clients.SubstrateK8s.AteV1().WorkerPools(nsObj.Name).Delete(cleanupCtx, prefix, metav1.DeleteOptions{})
		if err := clients.SubstrateK8s.AteV1().SandboxConfigs().Delete(cleanupCtx, configName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
			t.Errorf("failed to delete SandboxConfig %s: %v", configName, err)
		}
	})

	tmplName := prefix + "-" + nsObj.Name
	tmpl := e2e.CreateSubstrateCounterTemplate(ctx, t, clients, nsObj.Name, e2e.SubstrateTemplateOptions{
		Atespace: demoAtespace,
		Name:     tmplName,
		PoolName: prefix,
		// Single worker so GetWorker on workerRef observes the only candidate
		// before the second resume.
		PoolReplicas:      1,
		SandboxConfigName: configName,
		Labels:            map[string]string{"demo": nsObj.Name},
		SnapshotConfig: &ateapi.SnapshotConfig{
			StorageLocation:      e2e.SnapshotLocation(t, "ate-demo-"+tmplName),
			PreferredFidelity:    ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
		},
	})

	actorName := prefix + "-" + nsObj.Name
	actorRef := &ateapi.ObjectRef{Atespace: demoAtespace, Name: actorName}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, _ = e2e.RetryAborted(t, cleanupCtx, clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{Actor: actorRef})
	})

	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: demoAtespace, Name: actorName},
		ActorTemplate: e2e.TemplateRef(tmpl),
	}}); err != nil {
		t.Fatalf("failed to create Actor: %v", err)
	}
	waitForActorState(ctx, t, clients, actorName, ateapi.ActorState_ACTOR_STATE_SUSPENDED)

	resumed1, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: actorRef})
	if err != nil {
		t.Fatalf("failed to resume Actor on v1: %v", err)
	}
	waitForActorState(ctx, t, clients, actorName, ateapi.ActorState_ACTOR_STATE_RUNNING)

	assignment1 := resumed1.GetActor().GetStatus().GetWorkerAssignment()
	v1Runtime := assignment1.GetSandboxRuntime()
	v1Hash := runtimeAttribute(v1Runtime, hardware.AttrSandboxBundleHash)
	if v1Hash == "" {
		t.Fatalf("initial assignment runtime %v has no %q attribute", v1Runtime, hardware.AttrSandboxBundleHash)
	}
	workerRef := assignment1.GetWorker()
	if workerRef.GetName() == "" {
		t.Fatalf("initial assignment %v has no worker reference", assignment1)
	}

	for i := 1; i <= 2; i++ {
		resp, err := callActor(t, resources.ActorRef{Atespace: demoAtespace, Name: actorName})
		if err != nil {
			t.Fatalf("failed to call actor on v1 (call %d): %v", i, err)
		}
		validateCounterResponse(t, resp, "on v1", i, i)
		validateRootfsCounter(t, resp, "on v1", i)
	}

	f := &sandboxRuntimeFixture{
		ctx:         ctx,
		clients:     clients,
		namespace:   nsObj.Name,
		poolName:    prefix,
		class:       class,
		configName:  configName,
		v1:          v1,
		v2:          v2,
		tmpl:        tmpl,
		templateRef: e2e.TemplateRef(tmpl),
		actorName:   actorName,
		actorRef:    actorRef,
		workerRef:   workerRef,
		v1Runtime:   v1Runtime,
		v1Hash:      v1Hash,
		memory:      2,
		file:        2,
		rootfs:      2,
	}
	f.suspend(t, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, v1Runtime)
	return f
}

// updateVersions sets the fixture's SandboxConfig defaultVersion and versions.
func (f *sandboxRuntimeFixture) updateVersions(t *testing.T, defaultVersion string, versions []atev1.SandboxVersionConfig) {
	t.Helper()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		sc, err := f.clients.SubstrateK8s.AteV1().SandboxConfigs().Get(f.ctx, f.configName, metav1.GetOptions{})
		if err != nil {
			return err
		}
		sc.Spec.DefaultVersion = defaultVersion
		sc.Spec.Versions = versions
		_, err = f.clients.SubstrateK8s.AteV1().SandboxConfigs().Update(f.ctx, sc, metav1.UpdateOptions{})
		return err
	})
	if err != nil {
		t.Fatalf("failed to update SandboxConfig %s: %v", f.configName, err)
	}
}

// waitForWorker polls the fixture's worker until pred accepts its status, and
// returns that status.
func (f *sandboxRuntimeFixture) waitForWorker(t *testing.T, pred func(*ateapi.WorkerStatus) bool) *ateapi.WorkerStatus {
	t.Helper()
	const timeout = 2 * time.Minute
	ctx, cancel := context.WithTimeout(f.ctx, timeout)
	defer cancel()

	var last *ateapi.WorkerStatus
	for {
		w, err := f.clients.SubstrateAPI.GetWorker(ctx, &ateapi.GetWorkerRequest{Worker: f.workerRef})
		if err == nil {
			last = w.GetStatus()
			if pred(last) {
				return last
			}
		}
		select {
		case <-ctx.Done():
			raw, _ := json.Marshal(last.GetSandboxClasses())
			t.Fatalf("timed out after %v waiting for Worker %s to re-register (last sandbox_classes=%s, err=%v)",
				timeout, f.workerRef.GetName(), raw, err)
		case <-time.After(500 * time.Millisecond):
		}
	}
}

// resumeAndCheck resumes the fixture's actor and checks that the assignment
// records wantRuntime and that one call advances the counters as a restore
// at want does. It then suspends the actor again and checks the new snapshot
// is stamped with wantRuntime. It returns the status the actor resumed with.
// See resume and suspend.
func (f *sandboxRuntimeFixture) resumeAndCheck(t *testing.T, want ateapi.SnapshotFidelity, wantRuntime *ateapi.ActorSandboxRuntime) *ateapi.ActorStatus {
	t.Helper()
	status := f.resume(t, want, wantRuntime)
	f.suspend(t, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, wantRuntime)
	return status
}

// resume resumes the fixture's actor, checks that the assignment records
// wantRuntime, and calls the actor once: the volume counter survives every
// restore, the rootfs counter all but VOLUMES, and the memory counter only
// MEMORY. It returns the status the actor resumed with.
func (f *sandboxRuntimeFixture) resume(t *testing.T, want ateapi.SnapshotFidelity, wantRuntime *ateapi.ActorSandboxRuntime) *ateapi.ActorStatus {
	t.Helper()
	stage := "after " + want.String() + " resume"
	resumed, err := e2e.ResumeActorAwaitCapacity(t, f.ctx, f.clients, &ateapi.ResumeActorRequest{Actor: f.actorRef})
	if err != nil {
		t.Fatalf("failed to resume Actor %s: %v", f.actorName, err)
	}
	waitForActorState(f.ctx, t, f.clients, f.actorName, ateapi.ActorState_ACTOR_STATE_RUNNING)
	status := resumed.GetActor().GetStatus()
	if diff := cmp.Diff(wantRuntime, status.GetWorkerAssignment().GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Fatalf("workerAssignment.sandbox_runtime of %s %s (-want +got):\n%s", f.actorName, stage, diff)
	}
	switch want {
	case ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS:
		f.memory = 0
	case ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES:
		f.memory, f.rootfs = 0, 0
	}
	f.call(t, stage)
	return status
}

// call calls the running actor once and checks every counter advanced.
func (f *sandboxRuntimeFixture) call(t *testing.T, stage string) {
	t.Helper()
	f.memory++
	f.file++
	f.rootfs++
	resp, err := callActor(t, resources.ActorRef{Atespace: demoAtespace, Name: f.actorName})
	if err != nil {
		t.Fatalf("failed to call actor %s %s: %v", f.actorName, stage, err)
	}
	validateCounterResponse(t, resp, stage, f.memory, f.file)
	validateRootfsCounter(t, resp, stage, f.rootfs)
}

// suspend suspends the fixture's actor with mode and checks that its new
// MEMORY snapshot advances the generation and is stamped with wantRuntime:
// the durable snapshot after a synchronous suspend, the node-local
// checkpoint after an asynchronous one.
func (f *sandboxRuntimeFixture) suspend(t *testing.T, mode ateapi.DurabilityMode, wantRuntime *ateapi.ActorSandboxRuntime) {
	t.Helper()
	// After an asynchronous suspend, atelet's report of the background
	// upload can hold the actor's lease when the next suspend arrives.
	suspended, err := e2e.RetryAborted(t, f.ctx, f.clients.SubstrateAPI.SuspendActor, &ateapi.SuspendActorRequest{
		Actor:   f.actorRef,
		Options: &ateapi.SuspendOptions{Mode: mode},
	})
	if err != nil {
		t.Fatalf("failed to suspend Actor %s: %v", f.actorName, err)
	}
	var snap *ateapi.Snapshot
	if mode == ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS {
		waitForActorPaused(f.ctx, t, f.clients, f.actorName)
		snap = localSnapshot(suspended.GetActor().GetStatus())
	} else {
		waitForActorState(f.ctx, t, f.clients, f.actorName, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
		snap = durableSnapshot(suspended.GetActor().GetStatus())
	}
	if snap.GetGeneration() <= f.generation {
		t.Fatalf("snapshot generation of %s = %d, want > %d", f.actorName, snap.GetGeneration(), f.generation)
	}
	if got := snap.GetFidelity(); got != ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY {
		t.Fatalf("snapshot fidelity of %s = %v, want MEMORY", f.actorName, got)
	}
	if diff := cmp.Diff(wantRuntime, snap.GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Fatalf("snapshot sandbox_runtime of %s (-want +got):\n%s", f.actorName, diff)
	}
	f.generation = snap.GetGeneration()
}

// cloneFromTag creates an actor named name from tag, which holds the
// fixture actor's v1-stamped snapshot, and returns a fixture for it on the
// same pool: the clone starts from the counters the Tag captured, and its
// snapshot generations are its own.
func (f *sandboxRuntimeFixture) cloneFromTag(t *testing.T, tag *ateapi.ObjectRef, name string) *sandboxRuntimeFixture {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: demoAtespace, Name: name}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		_, _ = e2e.RetryAborted(t, cleanupCtx, f.clients.SubstrateAPI.DeleteActor, &ateapi.DeleteActorRequest{Actor: ref})
	})
	actor, err := f.clients.SubstrateAPI.CreateActor(f.ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      &ateapi.ResourceMetadata{Atespace: demoAtespace, Name: name},
			ActorTemplate: f.templateRef,
			SourceTag:     tag,
		},
	})
	if err != nil {
		t.Fatalf("failed to create Actor %s from Tag: %v", name, err)
	}
	snap := durableSnapshot(actor.GetStatus())
	if diff := cmp.Diff(f.v1Runtime, snap.GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Fatalf("Actor %s borrowed tag snapshot stamp (-want v1 +got):\n%s", name, diff)
	}
	clone := *f
	clone.actorName = name
	clone.actorRef = ref
	clone.generation = snap.GetGeneration()
	return &clone
}

// repoint creates a copy of the fixture's ActorTemplate under another name
// and moves the actor to it with UpdateActor, so the actor's snapshot no
// longer matches its template.
func (f *sandboxRuntimeFixture) repoint(t *testing.T) {
	t.Helper()
	name := "tmpl-b-" + f.actorName
	ref := &ateapi.ObjectRef{Atespace: demoAtespace, Name: name}
	if _, err := f.clients.SubstrateAPI.CreateActorTemplate(f.ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: &ateapi.ActorTemplate{
		Metadata:       &ateapi.ResourceMetadata{Atespace: demoAtespace, Name: name},
		WorkerSelector: f.tmpl.GetWorkerSelector(),
		Containers:     f.tmpl.GetContainers(),
		Resources:      f.tmpl.GetResources(),
		Volumes:        f.tmpl.GetVolumes(),
		SnapshotConfig: f.tmpl.GetSnapshotConfig(),
	}}); err != nil {
		t.Fatalf("failed to create ActorTemplate %s: %v", name, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = f.clients.SubstrateAPI.DeleteActorTemplate(cleanupCtx, &ateapi.DeleteActorTemplateRequest{ActorTemplate: ref})
	})
	actor, err := f.clients.SubstrateAPI.GetActor(f.ctx, &ateapi.GetActorRequest{Actor: f.actorRef})
	if err != nil {
		t.Fatalf("failed to get Actor %s: %v", f.actorName, err)
	}
	if _, err := f.clients.SubstrateAPI.UpdateActor(f.ctx, &ateapi.UpdateActorRequest{
		Actor: &ateapi.Actor{
			Metadata:      actor.GetMetadata(),
			ActorTemplate: ref,
			SourceTag:     actor.GetSourceTag(),
		},
	}); err != nil {
		t.Fatalf("failed to update Actor %s to template %s: %v", f.actorName, name, err)
	}
}

// requireDetached checks status, the status an actor resumed with after a
// runtime fallback: no node-local snapshot is left, and the latest snapshot,
// the one the suspend took, is durable and stamped with v1.
func (f *sandboxRuntimeFixture) requireDetached(t *testing.T, status *ateapi.ActorStatus) {
	t.Helper()
	if hasLocalSnapshot(status) {
		t.Fatalf("local snapshot of %s survived the runtime fallback: %v", f.actorName, status.GetSnapshots())
	}
	snap := snapshotAtLatestGeneration(status)
	if got := snap.GetDurableSnapshot().GetState(); got != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED {
		t.Fatalf("durable snapshot state of %s at generation %d = %v, want COMPLETED", f.actorName, status.GetLastAssignedGeneration(), got)
	}
	if diff := cmp.Diff(f.v1Runtime, snap.GetSandboxRuntime(), protocmp.Transform()); diff != "" {
		t.Fatalf("detached snapshot sandbox_runtime of %s (-want v1 +got):\n%s", f.actorName, diff)
	}
}

// newestClassDefault returns the cluster's installed class-default
// SandboxConfig for class.
func newestClassDefault(t *testing.T, ctx context.Context, clients *e2e.Clients, class atev1.SandboxClass) *atev1.SandboxConfig {
	t.Helper()
	list, err := clients.SubstrateK8s.AteV1().SandboxConfigs().List(ctx, metav1.ListOptions{})
	if err != nil {
		t.Fatalf("failed to list SandboxConfigs: %v", err)
	}
	var best *atev1.SandboxConfig
	for i := range list.Items {
		sc := &list.Items[i]
		if sc.Spec.SandboxClass != class || sc.Annotations[atev1.SandboxConfigClassDefaultAnnotation] != "true" || !sc.DeletionTimestamp.IsZero() {
			continue
		}
		if best == nil || best.CreationTimestamp.Before(&sc.CreationTimestamp) ||
			(best.CreationTimestamp.Equal(&sc.CreationTimestamp) && sc.Name < best.Name) {
			best = sc
		}
	}
	if best == nil {
		t.Fatalf("no SandboxConfig of class %q is annotated %s=true; the install ships one, see manifests/ate-install", class, atev1.SandboxConfigClassDefaultAnnotation)
	}
	return best
}

// defaultVersionFromConfig returns a copy of sc's default version, named name
// and Enabled.
func defaultVersionFromConfig(t *testing.T, sc *atev1.SandboxConfig, name string) atev1.SandboxVersionConfig {
	t.Helper()
	for i := range sc.Spec.Versions {
		if sc.Spec.Versions[i].Name == sc.Spec.DefaultVersion {
			return withState(withName(sc.Spec.Versions[i], name), atev1.SandboxVersionStateEnabled)
		}
	}
	t.Fatalf("SandboxConfig %s has no version matching defaultVersion %q", sc.Name, sc.Spec.DefaultVersion)
	return atev1.SandboxVersionConfig{}
}

// secondSandboxVersion returns an Enabled version named name whose assets
// produce a different sandbox_bundle_hash than v1. On gVisor it uses another
// installed release, preferring an Enabled one and falling back to a Disabled
// one when only the default is Enabled; on microVM it reuses v1's cached assets
// plus an extra entry, so the bucket needs no second kata asset set.
func secondSandboxVersion(t *testing.T, config *atev1.SandboxConfig, v1 atev1.SandboxVersionConfig, name string, class atev1.SandboxClass) atev1.SandboxVersionConfig {
	t.Helper()
	if class == atev1.SandboxClassGvisor {
		v1Assets, ok := v1.Assets[runtime.GOARCH]
		if !ok {
			t.Fatalf("SandboxConfig %s default version has no assets for %s", config.Name, runtime.GOARCH)
		}
		var fallback *atev1.SandboxVersionConfig
		for i := range config.Spec.Versions {
			version := config.Spec.Versions[i]
			assets, ok := version.Assets[runtime.GOARCH]
			if !ok {
				continue
			}
			if cmp.Equal(assets, v1Assets, cmp.Comparer(func(x, y atev1.AssetFile) bool {
				return x.SHA256 == y.SHA256
			})) {
				continue
			}
			if version.State != nil && *version.State == atev1.SandboxVersionStateDisabled {
				fallback = &config.Spec.Versions[i]
				continue
			}
			return withState(withName(version, name), atev1.SandboxVersionStateEnabled)
		}
		if fallback != nil {
			return withState(withName(*fallback, name), atev1.SandboxVersionStateEnabled)
		}
		t.Fatalf("SandboxConfig %s has no second version for %s", config.Name, runtime.GOARCH)
	}
	v2 := withState(withName(v1, name), atev1.SandboxVersionStateEnabled)
	if class != atev1.SandboxClassGvisor {
		for arch, files := range v2.Assets {
			files["extra"] = files["virtiofsd"]
			v2.Assets[arch] = files
		}
	}
	return v2
}

func TestSecondSandboxVersionUsesInstalledGVisorAssets(t *testing.T) {
	gvisorAssets := func(url, sha string) map[string]map[string]atev1.AssetFile {
		return map[string]map[string]atev1.AssetFile{
			runtime.GOARCH: {"gvisor": {URL: url, SHA256: sha}},
		}
	}
	disabled := atev1.SandboxVersionStateDisabled
	v5Assets := gvisorAssets("s3://gvisor-assets/v5/gvisor.tar.zstd", "v5")
	v6Assets := gvisorAssets("s3://gvisor-assets/v6/gvisor.tar.zstd", "v6")
	v7Assets := gvisorAssets("s3://gvisor-assets/v7/gvisor.tar.zstd", "v7")

	tests := []struct {
		name   string
		config *atev1.SandboxConfig
		want   map[string]map[string]atev1.AssetFile
	}{{
		name: "prefers another enabled version over disabled and skips mirrors",
		config: &atev1.SandboxConfig{Spec: atev1.SandboxConfigSpec{
			DefaultVersion: "v7",
			Versions: []atev1.SandboxVersionConfig{
				{Name: "v7-mirror", Assets: gvisorAssets("s3://mirror/gvisor.tar.zstd", "v7")},
				{Name: "v5", State: &disabled, Assets: v5Assets},
				{Name: "v6", Assets: v6Assets},
				{Name: "v7", Assets: v7Assets},
			},
		}},
		want: v6Assets,
	}, {
		name: "falls back to the latest disabled version when only default is enabled",
		config: &atev1.SandboxConfig{Spec: atev1.SandboxConfigSpec{
			DefaultVersion: "v7",
			Versions: []atev1.SandboxVersionConfig{
				{Name: "v5", State: &disabled, Assets: v5Assets},
				{Name: "v6", State: &disabled, Assets: v6Assets},
				{Name: "v7", Assets: v7Assets},
			},
		}},
		want: v6Assets,
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := secondSandboxVersion(t, tt.config, defaultVersionFromConfig(t, tt.config, "v1"), "v2", atev1.SandboxClassGvisor)
			if got.State == nil || *got.State != atev1.SandboxVersionStateEnabled {
				t.Fatalf("second version state = %v, want %v", got.State, atev1.SandboxVersionStateEnabled)
			}
			if diff := cmp.Diff(tt.want, got.Assets); diff != "" {
				t.Fatalf("second version assets (-want +got):\n%s", diff)
			}
		})
	}
}

// withName returns a copy of v named name.
func withName(v atev1.SandboxVersionConfig, name string) atev1.SandboxVersionConfig {
	v = *v.DeepCopy()
	v.Name = name
	return v
}

// withState returns a copy of v in state.
func withState(v atev1.SandboxVersionConfig, state atev1.SandboxVersionState) atev1.SandboxVersionConfig {
	v = *v.DeepCopy()
	v.State = &state
	return v
}
