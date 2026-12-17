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

// Package upgrade is the rolling upgrade and rollback suite. It takes a
// cluster that runs the previous release with actors on it, upgrades it to
// this checkout, then rolls it back to the previous release. The upgrade runs
// the order of docs/guides/upgrade.md: podcertificate-controller, atelet, the
// WorkerPool's workerImage, the API server, ate-controller, atenet, the
// SandboxConfig, then the rest of the system bundle. Every step except the
// workerImage edit is one ate-setup command. The suite stands in for the
// actors' harness and suspends an actor as soon as its worker pod starts
// terminating. It passes when no actor is CRASHED at any step and every actor
// resumes on a new worker with its memory, or cold-boots at ROOTFS when the
// target SandboxConfig retires its snapshot runtime. Rollback reverses those
// steps but leaves the database schema and system bundle at the new release.
//
// The suite upgrades the cluster it runs on, so it lives outside
// internal/e2e/suites and the default e2e run leaves it out. The actors run on
// the counter demo the previous release installed (go run ./cmd/ate-setup
// --kind deploy demo counter, from that checkout), or on counter-microvm with
// E2E_SANDBOX_CLASS=microvm. After that install writes its record, run from
// this checkout with the old one at ../old:
//
//	ATE_RECORD_DIR=/path/to/records \
//	E2E_ATE_SETUP_CONFIG=/tmp/new.yaml \
//	E2E_ROLLBACK_CHECKOUT=../old \
//	E2E_ROLLBACK_ATE_SETUP_CONFIG=/tmp/old.yaml \
//	.github/scripts/upgrade-e2e/run-suite.sh
//
// ate-setup runs with --config E2E_ATE_SETUP_CONFIG, the previous release's
// install record, as the runbook does. Without it, ate-setup runs with --kind,
// or with E2E_ATE_SETUP_FLAGS for another cluster, and the test's kube context.
// A record of pre-built images has to name the new tag, as the runbook's
// new.yaml does, and the pool rolls to the worker image at that tag. Set
// E2E_ALLOW_CONTROLLER_POOL_ROLL=1 when upgrading across a minor release that
// may change the worker pod template; patch upgrades leave it unset so an
// unexpected template roll still fails.
// .github/workflows/upgrade-e2e.yaml runs the suite on every push to a release
// branch (from both the same minor and, for Y > 0, the previous minor) and
// nightly on main against the newest release. E2E_ROLLBACK_ATE_SETUP and
// E2E_ROLLBACK_ATE_SETUP_CONFIG name the previous release's ate-setup binary
// and install record.
package upgrade

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	"github.com/google/go-containerregistry/pkg/v1/google"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/hardware"
	"go.ate.dev/substrate/internal/portforward"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// sigtermSleepSeconds is how long the counter keeps running after
	// SIGTERM: a day, so a snapshot taken after SIGTERM restores with most
	// of a day left before the exit fires. The eviction contract asks the
	// same of an actor: stay up until suspended.
	sigtermSleepSeconds = 86400

	pollInterval = time.Second
	stateTimeout = 2 * time.Minute
	rollTimeout  = 15 * time.Minute
)

const (
	phaseUpgrade  = "upgrade"
	phaseRollback = "rollback"
)

// The upgrade steps, in order. The pool roll sits between atelet and the API
// server; the others are ate-setup subcommands.
const (
	stepPodcert       = "deploy podcertificate-controller"
	stepAtelet        = "deploy atelet --rollout-timeout=1h"
	stepPoolRoll      = "edit workerImage"
	stepAPIServer     = "deploy apiserver"
	stepController    = "deploy ate-controller"
	stepAtenet        = "deploy atenet"
	stepSandboxConfig = "deploy sandboxconfig"
	stepSystem        = "deploy ate-system --setup-csi=none"
)

// podcertNamespace is where podcertificate-controller runs.
const podcertNamespace = "podcertificate-controller-system"

// counterResponse matches the counter demo's reply. Every call bumps all three
// counters. Under MEMORY restores all three carry over; under a ROOTFS cold
// boot memory resets while file and rootfs carry over.
var counterResponse = regexp.MustCompile(`preserved memory count: (\d+) \| preserved file counter: (\d+) \| preserved rootfs counter: (\d+)`)

// startState is how seedActor leaves an actor ahead of the upgrade. A paused
// actor is suspended asynchronously: SUSPENDED, with its snapshot on the node
// until atelet uploads it in the background. A suspended one waits for the
// upload.
type startState string

const (
	startRunning   startState = "running"
	startPaused    startState = "paused"
	startSuspended startState = "suspended"
)

// actor is one of the suite's counter actors and what it expects of it.
type actor struct {
	atespace, name string
	// before is how the actor is left ahead of the upgrade.
	before startState
	// memoryCalls, fileCalls, and rootfsCalls are the counters the actor last
	// reported.
	memoryCalls int
	fileCalls   int
	rootfsCalls int
}

func (a *actor) ref() *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: a.atespace, Name: a.name}
}

func (a *actor) routerRef() resources.ActorRef {
	return resources.ActorRef{Atespace: a.atespace, Name: a.name}
}

func TestRollingUpgrade(t *testing.T) {
	ctx := context.Background()
	allowControllerRoll := allowControllerPoolRoll(t)
	suffix := strconv.FormatUint(uint64(rand.Uint32()), 36)
	api := &api{c: e2e.GetClients()}
	t.Cleanup(api.close)
	k8s := e2e.GetClients().K8s
	fixture := e2e.SubstrateCounterFixture()
	pool := types.NamespacedName{Namespace: fixture.PoolNamespace, Name: fixture.PoolName}

	installed := describeInstall(ctx, t, api.get(), fixture)
	t.Logf("installed: atelet %s, %d %s workers on %s (sandbox %s)",
		installed.atelet, installed.workers, installed.sandboxClass, installed.workerImage,
		installed.sandboxConfig.Name)
	if installed.workers < 2 {
		t.Fatalf("WorkerPool %s has %d workers, want at least 2", pool, installed.workers)
	}

	newActor := func(name string, before startState) *actor {
		return &actor{name: name + "-" + suffix, atespace: fixture.Atespace, before: before}
	}
	// Every worker but one runs an actor, so the suspended actor can resume
	// onto an old worker after the atelet step.
	var running []*actor
	for i := range installed.workers - 1 {
		running = append(running, newActor(fmt.Sprintf("running-%d", i), startRunning))
	}
	paused := newActor("paused", startPaused)
	suspended := newActor("suspended", startSuspended)
	actors := append(slices.Clone(running), paused, suspended)
	// This actor is created after the upgrade from the old golden snapshot.
	// The harness can watch it before it exists: GetActor then just fails.
	fresh := newActor("fresh", startSuspended)
	allActors := append(slices.Clone(actors), fresh)
	router := newRouter(ctx, t)
	var preUpgradeAssignment *ateapi.WorkerAssignment
	for _, a := range actors {
		createActor(ctx, t, api, fixture, a)
		assignment := seedActor(ctx, t, api, router, a)
		if preUpgradeAssignment == nil {
			preUpgradeAssignment = assignment
		}
	}
	preUpgradeRuntime := preUpgradeAssignment.GetSandboxRuntime()
	workerArch := runtimeAttribute(preUpgradeRuntime, hardware.AttrArchitecture)
	preUpgradeBundleHash := runtimeAttribute(preUpgradeRuntime, hardware.AttrSandboxBundleHash)
	if workerArch == "" || preUpgradeBundleHash == "" {
		t.Fatalf("pre-upgrade sandbox runtime %v is missing %q or %q",
			preUpgradeRuntime, hardware.AttrArchitecture, hardware.AttrSandboxBundleHash)
	}
	preUpgradeWorkerDefaultHash := workerDefaultBundleHash(ctx, t, api.get(), preUpgradeAssignment.GetWorker())
	preUpgradeSandboxVersion, found := findSandboxVersion(installed.sandboxConfig, workerArch, preUpgradeBundleHash, preUpgradeWorkerDefaultHash)
	if !found {
		t.Fatalf("pre-upgrade SandboxConfig %s has no enabled version matching %s bundle hash %q",
			installed.sandboxConfig.Name, workerArch, preUpgradeBundleHash)
	}
	t.Logf("pre-upgrade actors running on SandboxConfig %s version %s (%s, %s)",
		installed.sandboxConfig.Name, preUpgradeSandboxVersion.Name, workerArch, preUpgradeBundleHash)

	harness := startHarness(t, api, k8s, allActors)
	defer harness.stop()

	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepPodcert)
	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepAtelet)

	// The new atelet serves the old workers: the actors that kept running
	// answer, and a suspended one resumes onto the spare old worker.
	router = newRouter(ctx, t)
	for _, a := range running {
		if got := state(ctx, t, api, a); got != ateapi.ActorState_ACTOR_STATE_RUNNING {
			t.Fatalf("actor %q is %v after %s, want it still running", a.name, got, stepAtelet)
		}
		callCounter(ctx, t, router, a, "after "+stepAtelet, false)
	}
	resumeActor(ctx, t, api, router, suspended)
	callCounter(ctx, t, router, suspended, "after "+stepAtelet, false)

	// These run on old workers, so the pool roll has to evict them.
	onOldWorkers := append(slices.Clone(running), suspended)
	var newImage string
	ok := t.Run(phaseStep(phaseUpgrade, stepPoolRoll), func(t *testing.T) {
		harness.setStep(phaseStep(phaseUpgrade, stepPoolRoll))
		newImage = newWorkerImage(ctx, t, installed.sandboxClass)
		if newImage == installed.workerImage {
			t.Fatalf("the new worker image %s is the installed one; nothing to upgrade", newImage)
		}
		// The paused actor's snapshot, which the old atelet wrote, has to be
		// on the node only, so the new atelet restores it at the end. atelet
		// uploads it after its 5m --snapshot-upload-delay.
		assertSnapshotPending(ctx, t, api, paused)
		rollPool(ctx, t, api.get(), fixture.PoolNamespace, fixture.PoolName, newImage)
		// Every old worker is gone, so the harness has suspended these.
		for _, a := range onOldWorkers {
			waitForState(ctx, t, api, a, ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
		}
		assertNoneCrashed(ctx, t, api, actors, stepPoolRoll)
	})
	if !ok {
		t.FailNow()
	}

	// One actor runs through the control plane steps: the old API server
	// places it on a new worker and the new one has to suspend it later.
	router = newRouter(ctx, t)
	resumeActor(ctx, t, api, router, running[0])

	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepAPIServer)
	preControllerTemplate := workerTemplate(ctx, t, k8s, pool)
	templates := workerTemplates(ctx, t, k8s, pool)
	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepController)
	// A minor release may change the worker pod template, which rolls the
	// pool once the new ate-controller reconciles. Give it a minute to
	// start, and if it rolls, wait for the roll to finish.
	waitForPoolRoll(ctx, t, api.get(), fixture.PoolNamespace, fixture.PoolName, newImage, time.Minute)
	controllerRolled := false
	if got := workerTemplates(ctx, t, k8s, pool); got != templates {
		if !allowControllerRoll {
			t.Fatalf("%s rolled the pool: pod templates %s -> %s (set E2E_ALLOW_CONTROLLER_POOL_ROLL=1 for a minor upgrade that changes the worker pod template)", phaseStep(phaseUpgrade, stepController), templates, got)
		}
		controllerRolled = true
		t.Logf("%s rolled the pool: pod templates %s -> %s", phaseStep(phaseUpgrade, stepController), templates, got)
		waitForState(ctx, t, api, running[0], ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
		assertNoneCrashed(ctx, t, api, actors, phaseStep(phaseUpgrade, stepController))
		// Put running[0] back on a worker so one live actor still crosses
		// atenet, SandboxConfig, and ate-system.
		router = newRouter(ctx, t)
		resumeActor(ctx, t, api, router, running[0])
	}
	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepAtenet)
	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepSandboxConfig)
	runStep(ctx, t, api, harness, actors, pool, phaseUpgrade, stepSystem)

	afterConfig := poolSandboxConfig(ctx, t, api.get(), pool)
	versionRetired := !sandboxConfigKeepsVersion(afterConfig, preUpgradeSandboxVersion, workerArch)
	var newDefaultBundleHash string
	if versionRetired {
		t.Logf("SandboxConfig %s retired version %s (%s); expecting ROOTFS cold boots onto %s",
			afterConfig.Name, preUpgradeSandboxVersion.Name, workerArch, afterConfig.Spec.DefaultVersion)
		newDefaultRuntime := waitForWorkersOffBundleHash(ctx, t, api.get(), pool, installed.workers, preUpgradeBundleHash)
		newDefaultBundleHash = runtimeAttribute(newDefaultRuntime, hardware.AttrSandboxBundleHash)
	}

	// Every actor resumes on a new worker with its memory (or cold-boots at
	// ROOTFS on the new default runtime when its pre-upgrade SandboxConfig
	// version was retired), and so does one created after the upgrade from the
	// old golden snapshot.
	createActor(ctx, t, api, fixture, fresh)
	router = newRouter(ctx, t)
	for _, a := range allActors {
		if a == running[0] {
			// running[0] stayed in its pre-upgrade sandbox across
			// stepSandboxConfig and stepSystem.
			verifyActor(ctx, t, api, router, k8s, a, newImage, "after upgrade", true, false, preUpgradeBundleHash)
			continue
		}
		verifyActor(ctx, t, api, router, k8s, a, newImage, "after upgrade", false, versionRetired, newDefaultBundleHash)
	}
	// Once more, so a snapshot the new build wrote restores on the new build.
	// When the pre-upgrade sandbox version was retired, running[0] stayed in
	// its pre-upgrade sandbox during the loop above, so this resume cold-boots
	// it onto the new default runtime and the third resume checks MEMORY
	// restore on that runtime.
	verifyActor(ctx, t, api, router, k8s, running[0], newImage, "after upgrade", false, versionRetired, newDefaultBundleHash)
	if versionRetired {
		verifyActor(ctx, t, api, router, k8s, running[0], newImage, "after upgrade", false, false, newDefaultBundleHash)
	}

	// Roll back in reverse order. The database schema and system bundle stay
	// at the new release, as the version skew policy requires.
	router = newRouter(ctx, t)
	preRollbackAssignment := resumeActor(ctx, t, api, router, running[0]).GetStatus().GetWorkerAssignment()
	preRollbackRuntime := preRollbackAssignment.GetSandboxRuntime()
	preRollbackArch := runtimeAttribute(preRollbackRuntime, hardware.AttrArchitecture)
	preRollbackBundleHash := runtimeAttribute(preRollbackRuntime, hardware.AttrSandboxBundleHash)
	if preRollbackArch == "" || preRollbackBundleHash == "" {
		t.Fatalf("pre-rollback sandbox runtime %v is missing %q or %q",
			preRollbackRuntime, hardware.AttrArchitecture, hardware.AttrSandboxBundleHash)
	}
	preRollbackWorkerDefaultHash := workerDefaultBundleHash(ctx, t, api.get(), preRollbackAssignment.GetWorker())
	preRollbackSandboxVersion, found := findSandboxVersion(afterConfig, preRollbackArch, preRollbackBundleHash, preRollbackWorkerDefaultHash)
	if !found {
		t.Fatalf("pre-rollback SandboxConfig %s has no enabled version matching %s bundle hash %q",
			afterConfig.Name, preRollbackArch, preRollbackBundleHash)
	}
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepSandboxConfig)
	rollbackConfig := poolSandboxConfig(ctx, t, api.get(), pool)
	rollbackRetiresVersion := !sandboxConfigKeepsVersion(rollbackConfig, preRollbackSandboxVersion, preRollbackArch)
	if rollbackRetiresVersion {
		t.Logf("SandboxConfig %s retired version %s (%s) during rollback; expecting ROOTFS cold boots onto %s",
			rollbackConfig.Name, preRollbackSandboxVersion.Name, preRollbackArch, rollbackConfig.Spec.DefaultVersion)
	}
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepAtenet)
	templates = workerTemplates(ctx, t, k8s, pool)
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepController)
	rollbackControllerRolled := false
	var rollbackControllerBundleHash string
	waitForPoolRoll(ctx, t, api.get(), fixture.PoolNamespace, fixture.PoolName, newImage, time.Minute)
	if got := workerTemplates(ctx, t, k8s, pool); got != templates {
		if !allowControllerRoll {
			t.Fatalf("%s rolled the pool: pod templates %s -> %s (set E2E_ALLOW_CONTROLLER_POOL_ROLL=1 for a minor rollback that changes the worker pod template)", phaseStep(phaseRollback, stepController), templates, got)
		}
		rollbackControllerRolled = true
		t.Logf("%s rolled the pool: pod templates %s -> %s", phaseStep(phaseRollback, stepController), templates, got)
		waitForState(ctx, t, api, running[0], ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
		assertNoneCrashed(ctx, t, api, allActors, phaseStep(phaseRollback, stepController))
		router = newRouter(ctx, t)
		if rollbackRetiresVersion {
			rollbackRuntime := waitForWorkersOffBundleHash(ctx, t, api.get(), pool, installed.workers, preRollbackBundleHash)
			rollbackControllerBundleHash = runtimeAttribute(rollbackRuntime, hardware.AttrSandboxBundleHash)
			assignment := resumeActor(ctx, t, api, router, running[0]).GetStatus().GetWorkerAssignment()
			if got := runtimeAttribute(assignment.GetSandboxRuntime(), hardware.AttrSandboxBundleHash); got != rollbackControllerBundleHash {
				t.Errorf("actor %q resumed under sandbox_bundle_hash %q, want %q", running[0].name, got, rollbackControllerBundleHash)
			}
			callCounter(ctx, t, router, running[0], "after rollback controller (ROOTFS cold boot)", true)
		} else {
			resumeActor(ctx, t, api, router, running[0])
		}
	}
	rollbackControllerTemplate := workerTemplate(ctx, t, k8s, pool)
	if !reflect.DeepEqual(preControllerTemplate, rollbackControllerTemplate) {
		want, err := yaml.Marshal(preControllerTemplate)
		if err != nil {
			t.Fatalf("failed to marshal the worker pod template saved before the forward controller step: %v", err)
		}
		got, err := yaml.Marshal(rollbackControllerTemplate)
		if err != nil {
			t.Fatalf("failed to marshal the worker pod template restored by the rollback controller: %v", err)
		}
		t.Fatalf("rollback controller did not restore the worker pod template saved before the forward controller step\nwant:\n%s\ngot:\n%s", want, got)
	}
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepAPIServer)
	ok = t.Run(phaseStep(phaseRollback, stepPoolRoll), func(t *testing.T) {
		harness.setStep(phaseStep(phaseRollback, stepPoolRoll))
		rollPool(ctx, t, api.get(), fixture.PoolNamespace, fixture.PoolName, installed.workerImage)
		waitForState(ctx, t, api, running[0], ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
		assertNoneCrashed(ctx, t, api, allActors, phaseStep(phaseRollback, stepPoolRoll))
	})
	if !ok {
		t.FailNow()
	}
	var rollbackDefaultBundleHash string
	if rollbackRetiresVersion {
		rollbackRuntime := waitForWorkersOffBundleHash(ctx, t, api.get(), pool, installed.workers, preRollbackBundleHash)
		rollbackDefaultBundleHash = runtimeAttribute(rollbackRuntime, hardware.AttrSandboxBundleHash)
	}
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepAtelet)
	runStep(ctx, t, api, harness, allActors, pool, phaseRollback, stepPodcert)
	harness.stop()

	for _, a := range allActors {
		evictions := harness.evictions(a)
		t.Logf("actor %q: before %v, evicted during %q", a.name, a.before, evictions)
		var want []string
		if slices.Contains(onOldWorkers, a) {
			want = append(want, phaseStep(phaseUpgrade, stepPoolRoll))
		}
		if controllerRolled && a == running[0] {
			want = append(want, phaseStep(phaseUpgrade, stepController))
		}
		if rollbackControllerRolled && a == running[0] {
			want = append(want, phaseStep(phaseRollback, stepController))
		}
		if a == running[0] {
			want = append(want, phaseStep(phaseRollback, stepPoolRoll))
		}
		if !slices.Equal(evictions, want) {
			t.Errorf("actor %q was evicted during %q, want %q", a.name, evictions, want)
		}
	}
	router = newRouter(ctx, t)
	for _, a := range allActors {
		expectColdBoot := rollbackRetiresVersion
		if a == running[0] && rollbackControllerBundleHash == rollbackDefaultBundleHash {
			expectColdBoot = false
		}
		verifyActor(ctx, t, api, router, k8s, a, installed.workerImage, "after rollback", false, expectColdBoot, rollbackDefaultBundleHash)
	}
}

// runStep runs one ate-setup step and checks the actors afterwards. Only
// ate-controller may roll the workers (when a minor release changes the worker
// pod template); its caller waits for that roll after the controller starts
// reconciling.
func runStep(ctx context.Context, t *testing.T, api *api, h *harness, actors []*actor, pool types.NamespacedName, phase, step string) {
	t.Helper()
	name := phaseStep(phase, step)
	ok := t.Run(name, func(t *testing.T) {
		h.setStep(name)
		deployments := stepDeployments(step)
		before := make([]string, len(deployments))
		for i, d := range deployments {
			before[i] = deploymentImages(ctx, t, h.k8s, d)
		}
		var atelet string
		if step == stepAtelet {
			atelet = daemonSetImage(ctx, t, h.k8s, "atelet")
		}
		var templates string
		if step != stepController {
			templates = workerTemplates(ctx, t, h.k8s, pool)
		}
		ateSetup(t, phase, strings.Fields(step)...)
		// deploy ate-system reapplies ate-api-server too.
		if step == stepAPIServer || step == stepSystem {
			api.reconnect(ctx, t)
		}
		for i, d := range deployments {
			if got := deploymentImages(ctx, t, h.k8s, d); got == before[i] {
				t.Errorf("Deployment %s still runs %s after %s", d, got, name)
			}
		}
		if step == stepAtelet {
			if got := daemonSetImage(ctx, t, h.k8s, "atelet"); got == atelet {
				t.Errorf("atelet still runs %s after %s", got, name)
			}
		}
		if step != stepController {
			if got := workerTemplates(ctx, t, h.k8s, pool); got != templates {
				t.Errorf("%s rolled the workers: pod templates %s, then %s", name, templates, got)
			}
		}
		assertNoneCrashed(ctx, t, api, actors, name)
	})
	if !ok {
		t.FailNow()
	}
}

func phaseStep(phase, step string) string {
	return phase + "/" + step
}

// createActor creates a from the fixture's template, SUSPENDED, and deletes
// it when the test ends.
func createActor(ctx context.Context, t *testing.T, api *api, fixture e2e.SubstrateFixture, a *actor) {
	t.Helper()
	t.Logf("Creating Actor %q...", a.name)
	if _, err := api.get().SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: a.atespace, Name: a.name},
		ActorTemplate: &ateapi.ObjectRef{Atespace: fixture.Atespace, Name: fixture.Name},
	}}); err != nil {
		t.Fatalf("failed to create Actor %q: %v", a.name, err)
	}
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		_, _ = api.get().SubstrateAPI.DeleteActor(cleanupCtx, &ateapi.DeleteActorRequest{Actor: a.ref()})
	})
	waitForState(ctx, t, api, a, ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
}

// seedActor runs a once, returns its initial worker assignment, and leaves it
// in its before state.
func seedActor(ctx context.Context, t *testing.T, api *api, router *e2e.RouterClient, a *actor) *ateapi.WorkerAssignment {
	t.Helper()
	act := resumeActor(ctx, t, api, router, a)
	assignment := act.GetStatus().GetWorkerAssignment()
	callCounter(ctx, t, router, a, "before upgrade", false)
	switch a.before {
	case startRunning:
	case startPaused:
		suspendActor(ctx, t, api, a, ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS)
	case startSuspended:
		suspendActor(ctx, t, api, a, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
	default:
		t.Fatalf("actor %q: unsupported starting state %v", a.name, a.before)
	}
	return assignment
}

// verifyActor checks that a starts in the expected state (RUNNING when
// expectRunning, SUSPENDED otherwise), runs it on a worker with image, checks
// its sandbox runtime and counters, and suspends it again to free the worker
// for the next one.
func verifyActor(ctx context.Context, t *testing.T, api *api, router *e2e.RouterClient, k8s kubernetes.Interface, a *actor, image, stage string, expectRunning, expectColdBoot bool, wantBundleHash string) {
	t.Helper()
	wantBeforeState := ateapi.ActorState_ACTOR_STATE_SUSPENDED
	if expectRunning {
		wantBeforeState = ateapi.ActorState_ACTOR_STATE_RUNNING
	}
	if got := state(ctx, t, api, a); got != wantBeforeState {
		t.Fatalf("actor %q is %v before verification, want %v", a.name, got, wantBeforeState)
	}

	running := resumeActor(ctx, t, api, router, a)
	wa := running.GetStatus().GetWorkerAssignment()
	pod, err := k8s.CoreV1().Pods(wa.GetWorkerNamespace()).Get(ctx, wa.GetWorkerPod(), metav1.GetOptions{})
	if err != nil {
		t.Fatalf("actor %q: failed to get its worker pod %s/%s: %v", a.name, wa.GetWorkerNamespace(), wa.GetWorkerPod(), err)
	}
	if !podUsesImage(pod, image) {
		t.Errorf("actor %q resumed on worker pod %s, which does not run %s", a.name, pod.Name, image)
	}
	if wantBundleHash != "" {
		if got := runtimeAttribute(wa.GetSandboxRuntime(), hardware.AttrSandboxBundleHash); got != wantBundleHash {
			t.Errorf("actor %q resumed under sandbox_bundle_hash %q, want %q", a.name, got, wantBundleHash)
		}
	}
	if expectColdBoot {
		stage += " (ROOTFS cold boot)"
	}
	callCounter(ctx, t, router, a, stage, expectColdBoot)
	suspendActor(ctx, t, api, a, ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS)
}

// resumeActor brings a to RUNNING, or returns it as is when it already is.
func resumeActor(ctx context.Context, t *testing.T, api *api, router *e2e.RouterClient, a *actor) *ateapi.Actor {
	t.Helper()
	if act := getActor(ctx, t, api, a); act.GetStatus().GetState() == ateapi.ActorState_ACTOR_STATE_RUNNING {
		return act
	}
	t.Logf("Resuming Actor %q...", a.name)
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, api.get(), &ateapi.ResumeActorRequest{Actor: a.ref()}); err != nil {
		t.Fatalf("failed to resume Actor %q: %v", a.name, err)
	}
	act := waitForState(ctx, t, api, a, ateapi.ActorState_ACTOR_STATE_RUNNING, stateTimeout)
	// Re-sent after every resume; a restore that fell back to a cold boot
	// would otherwise start at the 15 s default.
	body := routerCallRetry(ctx, t, router, a, http.MethodGet, fmt.Sprintf("/set-sigterm-sleep?duration=%d", sigtermSleepSeconds))
	t.Logf("actor %q: %s", a.name, strings.TrimSpace(body))
	return act
}

func suspendActor(ctx context.Context, t *testing.T, api *api, a *actor, mode ateapi.DurabilityMode) {
	t.Helper()
	t.Logf("Suspending Actor %q (%v)...", a.name, mode)
	req := &ateapi.SuspendActorRequest{Actor: a.ref(), Options: &ateapi.SuspendOptions{Mode: mode}}
	if _, err := api.get().SubstrateAPI.SuspendActor(ctx, req); err != nil {
		t.Fatalf("failed to suspend Actor %q: %v", a.name, err)
	}
	waitForState(ctx, t, api, a, ateapi.ActorState_ACTOR_STATE_SUSPENDED, stateTimeout)
}

func getActor(ctx context.Context, t *testing.T, api *api, a *actor) *ateapi.Actor {
	t.Helper()
	act, err := api.get().SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: a.ref()})
	if err != nil {
		t.Fatalf("failed to get Actor %q: %v", a.name, err)
	}
	return act
}

// assertSnapshotPending fails if atelet has uploaded a's newest snapshot.
func assertSnapshotPending(ctx context.Context, t *testing.T, api *api, a *actor) {
	t.Helper()
	var newest *ateapi.Snapshot
	for _, snapshot := range getActor(ctx, t, api, a).GetStatus().GetSnapshots() {
		if newest == nil || snapshot.GetGeneration() > newest.GetGeneration() {
			newest = snapshot
		}
	}
	if got := newest.GetDurableSnapshot().GetState(); got != ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING {
		t.Fatalf("actor %q: snapshot generation %d is %v, want PENDING: the run took longer than atelet's upload delay",
			a.name, newest.GetGeneration(), got)
	}
}

func compatAttribute(compat *ateapi.VersionedSandboxCompat, key string) string {
	for _, attribute := range compat.GetAttributes() {
		if attribute.GetKey() == key {
			return attribute.GetValue()
		}
	}
	return ""
}

func runtimeAttribute(sandboxRuntime *ateapi.ActorSandboxRuntime, key string) string {
	return compatAttribute(sandboxRuntime.GetVersion(), key)
}

func state(ctx context.Context, t *testing.T, api *api, a *actor) ateapi.ActorState {
	t.Helper()
	return getActor(ctx, t, api, a).GetStatus().GetState()
}

// waitForState polls until a reaches want. A CRASHED actor fails the test at
// once: there is no way back from it.
func waitForState(ctx context.Context, t *testing.T, api *api, a *actor, want ateapi.ActorState, timeout time.Duration) *ateapi.Actor {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var last ateapi.ActorState
	for time.Now().Before(deadline) {
		act, err := api.get().SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: a.ref()})
		if err == nil {
			last = act.GetStatus().GetState()
			if last == want {
				return act
			}
			if last == ateapi.ActorState_ACTOR_STATE_CRASHED {
				t.Fatalf("actor %q is CRASHED (wanted %v)", a.name, want)
			}
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("timed out after %v waiting for actor %q to be %v (last %v)", timeout, a.name, want, last)
	return nil
}

func assertNoneCrashed(ctx context.Context, t *testing.T, api *api, actors []*actor, step string) {
	t.Helper()
	for _, a := range actors {
		got := state(ctx, t, api, a)
		if got == ateapi.ActorState_ACTOR_STATE_CRASHED {
			t.Fatalf("%s: actor %q is CRASHED", step, a.name)
		}
		t.Logf("%s: actor %q is %v", step, a.name, got)
	}
}

// callCounter bumps a's counter through the router and checks all three
// counters against the last call. Under an expected ROOTFS cold boot, memory
// resets to 0 before the call while file and rootfs continue from the last
// call. A retried request may already have counted before its response was
// lost, so the counters may run ahead by the retries.
func callCounter(ctx context.Context, t *testing.T, router *e2e.RouterClient, a *actor, stage string, expectColdBoot bool) {
	t.Helper()
	body, attempts := routerCallAttempts(ctx, t, router, a, http.MethodPost, "/")
	memory, file, rootfs, ok := parseCounterResponse(body)
	if !ok {
		t.Fatalf("[%s] actor %q: unexpected response: %s", stage, a.name, body)
	}
	if err := validateCounters(a.memoryCalls, a.fileCalls, a.rootfsCalls, memory, file, rootfs, attempts, expectColdBoot); err != nil {
		t.Errorf("[%s] actor %q: %v: %s", stage, a.name, err, strings.TrimSpace(body))
	}
	a.memoryCalls, a.fileCalls, a.rootfsCalls = memory, file, rootfs
}

func parseCounterResponse(body string) (memory, file, rootfs int, ok bool) {
	match := counterResponse.FindStringSubmatch(body)
	if match == nil {
		return 0, 0, 0, false
	}
	memory, _ = strconv.Atoi(match[1])
	file, _ = strconv.Atoi(match[2])
	rootfs, _ = strconv.Atoi(match[3])
	return memory, file, rootfs, true
}

func validateCounters(prevMemory, prevFile, prevRootfs, memory, file, rootfs, attempts int, expectColdBoot bool) error {
	delta := file - prevFile
	wantMemoryBase := prevMemory
	if expectColdBoot {
		wantMemoryBase = 0
	}
	if delta < 1 || delta > attempts || memory != wantMemoryBase+delta || rootfs != prevRootfs+delta {
		return fmt.Errorf("counters memory=%d file=%d rootfs=%d after prev=%d/%d/%d, %d attempts, expectColdBoot=%t",
			memory, file, rootfs, prevMemory, prevFile, prevRootfs, attempts, expectColdBoot)
	}
	return nil
}

// routerCallRetry calls a through the router, retrying for a minute: the
// router can answer 503 for a while after a resume.
func routerCallRetry(ctx context.Context, t *testing.T, router *e2e.RouterClient, a *actor, method, path string) string {
	t.Helper()
	body, _ := routerCallAttempts(ctx, t, router, a, method, path)
	return body
}

func routerCallAttempts(ctx context.Context, t *testing.T, router *e2e.RouterClient, a *actor, method, path string) (body string, attempts int) {
	t.Helper()
	deadline := time.Now().Add(time.Minute)
	var lastErr error
	for attempts = 1; time.Now().Before(deadline); attempts++ {
		body, lastErr = routerCall(ctx, router, a, method, path)
		if lastErr == nil {
			return body, attempts
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("actor %q: %s %s did not answer: %v", a.name, method, path, lastErr)
	return "", attempts
}

func routerCall(ctx context.Context, router *e2e.RouterClient, a *actor, method, path string) (string, error) {
	var resp *http.Response
	var err error
	if method == http.MethodPost {
		resp, err = router.PostJSON(ctx, a.routerRef(), path, nil)
	} else {
		resp, err = router.Get(ctx, a.routerRef(), path)
	}
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("status %d: %s", resp.StatusCode, body)
	}
	return string(body), nil
}

func newRouter(ctx context.Context, t *testing.T) *e2e.RouterClient {
	t.Helper()
	router, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("failed to connect to atenet-router: %v", err)
	}
	t.Cleanup(router.Close)
	return router
}

// api holds the ate API client and rebuilds it after the API server rolls,
// which takes the port-forward the client rides on with it.
type api struct {
	mu    sync.Mutex
	c     *e2e.Clients
	owned bool
}

func (a *api) get() *e2e.Clients {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.c
}

func (a *api) reconnect(ctx context.Context, t *testing.T) {
	t.Helper()
	fresh, err := e2e.NewClients(ctx)
	if err != nil {
		t.Fatalf("failed to reconnect to the API server: %v", err)
	}
	a.mu.Lock()
	old, owned := a.c, a.owned
	a.c, a.owned = fresh, true
	a.mu.Unlock()
	if owned {
		old.Close()
	}
}

// close releases the client reconnect made; the shared one belongs to
// RunTestMain.
func (a *api) close() {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.owned {
		a.c.Close()
		a.owned = false
	}
}

// harness stands in for the actors' operator during the upgrade. It watches
// the RUNNING actors' worker pods and suspends an actor as soon as its pod
// starts terminating, which is what the eviction path asks of every actor,
// and records which upgrade step evicted whom.
type harness struct {
	t      *testing.T
	api    *api
	k8s    kubernetes.Interface
	actors []*actor

	mu      sync.Mutex
	step    string
	evicted map[*actor][]string
	handled map[string]bool

	cancel context.CancelFunc
	done   chan struct{}
	once   sync.Once
}

func startHarness(t *testing.T, api *api, k8s kubernetes.Interface, actors []*actor) *harness {
	ctx, cancel := context.WithCancel(context.Background())
	h := &harness{
		t:       t,
		api:     api,
		k8s:     k8s,
		actors:  actors,
		evicted: make(map[*actor][]string),
		handled: make(map[string]bool),
		cancel:  cancel,
		done:    make(chan struct{}),
	}
	go h.run(ctx)
	return h
}

func (h *harness) setStep(name string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.step = name
}

// evictions lists the steps during which a's worker pod was terminated.
func (h *harness) evictions(a *actor) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.evicted[a]
}

func (h *harness) stop() {
	h.once.Do(func() {
		h.cancel()
		<-h.done
	})
}

func (h *harness) run(ctx context.Context) {
	defer close(h.done)
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		for _, a := range h.actors {
			h.check(ctx, a)
		}
	}
}

// check suspends a if its worker pod is terminating. Errors are left for the
// next tick: the API server is rolling for part of the upgrade, and the actor
// keeps running for a day after SIGTERM.
func (h *harness) check(ctx context.Context, a *actor) {
	clients := h.api.get()
	act, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: a.ref()})
	if err != nil || act.GetStatus().GetState() != ateapi.ActorState_ACTOR_STATE_RUNNING {
		return
	}
	wa := act.GetStatus().GetWorkerAssignment()
	if wa.GetWorkerPod() == "" {
		return
	}
	pod, err := h.k8s.CoreV1().Pods(wa.GetWorkerNamespace()).Get(ctx, wa.GetWorkerPod(), metav1.GetOptions{})
	if err != nil || pod.DeletionTimestamp == nil {
		return
	}
	h.mu.Lock()
	key := a.name + "/" + pod.Name
	step, handled := h.step, h.handled[key]
	h.mu.Unlock()
	if handled {
		return
	}
	h.t.Logf("harness: worker pod %s of actor %q is terminating during %q; suspending", pod.Name, a.name, step)
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: a.ref()}); err != nil {
		h.t.Logf("harness: failed to suspend actor %q: %v", a.name, err)
		return
	}
	h.mu.Lock()
	h.handled[key] = true
	h.evicted[a] = append(h.evicted[a], step)
	h.mu.Unlock()
}

// install is what the cluster ran before the upgrade.
type install struct {
	atelet        string
	workerImage   string
	sandboxClass  atev1.SandboxClass
	sandboxConfig *atev1.SandboxConfig
	workers       int
}

func describeInstall(ctx context.Context, t *testing.T, clients *e2e.Clients, fixture e2e.SubstrateFixture) install {
	t.Helper()
	dss, err := clients.K8s.AppsV1().DaemonSets(e2e.SystemNamespace()).List(ctx, metav1.ListOptions{LabelSelector: "app=atelet"})
	if err != nil || len(dss.Items) != 1 {
		t.Fatalf("expected one atelet DaemonSet, found %d (err %v)", len(dss.Items), err)
	}
	poolRef := types.NamespacedName{Namespace: fixture.PoolNamespace, Name: fixture.PoolName}
	pool, err := clients.SubstrateK8s.AteV1().WorkerPools(poolRef.Namespace).Get(ctx, poolRef.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get WorkerPool %s (deploy with: %s): %v", poolRef, fixture.DeployWith, err)
	}
	sandboxConfig := poolSandboxConfig(ctx, t, clients, poolRef)
	return install{
		atelet:        dss.Items[0].Spec.Template.Spec.Containers[0].Image,
		workerImage:   pool.Spec.WorkerImage,
		sandboxClass:  pool.Spec.DefaultSandboxClass(),
		sandboxConfig: sandboxConfig.DeepCopy(),
		workers:       int(pool.Spec.Replicas),
	}
}

func poolSandboxConfig(ctx context.Context, t *testing.T, clients *e2e.Clients, pool types.NamespacedName) *atev1.SandboxConfig {
	t.Helper()
	workerPool, err := clients.SubstrateK8s.AteV1().WorkerPools(pool.Namespace).Get(ctx, pool.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get WorkerPool %s: %v", pool, err)
	}
	name := workerPool.ResolvedSandboxConfig()
	if name == "" {
		t.Fatalf("WorkerPool %s has no resolved SandboxConfig", pool)
	}
	sandboxConfig, err := clients.SubstrateK8s.AteV1().SandboxConfigs().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get SandboxConfig %q for WorkerPool %s: %v", name, pool, err)
	}
	return sandboxConfig
}

func workerDefaultBundleHash(ctx context.Context, t *testing.T, clients *e2e.Clients, workerRef *ateapi.ObjectRef) string {
	t.Helper()
	if workerRef.GetName() == "" {
		return ""
	}
	worker, err := clients.SubstrateAPI.GetWorker(ctx, &ateapi.GetWorkerRequest{Worker: workerRef})
	if err != nil {
		t.Fatalf("failed to get Worker %q: %v", workerRef.GetName(), err)
	}
	return runtimeAttribute(hardware.ColdBootRuntime(worker.GetStatus()), hardware.AttrSandboxBundleHash)
}

// sandboxBundleHash matches atelet's sandbox_bundle_hash for one version's
// per-architecture assets.
func sandboxBundleHash(assets map[string]atev1.AssetFile) string {
	lines := make([]string, 0, len(assets))
	for name, asset := range assets {
		lines = append(lines, "asset/"+name+"="+asset.SHA256)
	}
	slices.Sort(lines)
	sum := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	return "sha256:" + hex.EncodeToString(sum[:])
}

// findSandboxVersion returns the enabled version of sandboxConfig whose assets
// for arch produce bundleHash. It falls back to DefaultVersionConfig when
// bundleHash matches workerDefaultHash so a future hash-format change does not
// break fresh-install upgrades.
func findSandboxVersion(sandboxConfig *atev1.SandboxConfig, arch, bundleHash, workerDefaultHash string) (*atev1.SandboxVersionConfig, bool) {
	for i := range sandboxConfig.Spec.Versions {
		version := &sandboxConfig.Spec.Versions[i]
		if version.State != nil && *version.State == atev1.SandboxVersionStateDisabled {
			continue
		}
		if assets := version.Assets[arch]; len(assets) > 0 && sandboxBundleHash(assets) == bundleHash {
			return version, true
		}
	}
	if workerDefaultHash != "" && bundleHash == workerDefaultHash {
		return sandboxConfig.Spec.DefaultVersionConfig()
	}
	return nil, false
}

// sandboxConfigKeepsVersion reports whether after still offers an enabled
// version with the same asset digests for arch as beforeVersion. Version names
// and URLs do not affect compatibility, matching atelet's sandbox_bundle_hash.
func sandboxConfigKeepsVersion(after *atev1.SandboxConfig, beforeVersion *atev1.SandboxVersionConfig, arch string) bool {
	wantAssets := beforeVersion.Assets[arch]
	if len(wantAssets) == 0 {
		return false
	}
	for i := range after.Spec.Versions {
		version := &after.Spec.Versions[i]
		if version.State != nil && *version.State == atev1.SandboxVersionStateDisabled {
			continue
		}
		if sameArchAssetDigests(version.Assets[arch], wantAssets) {
			return true
		}
	}
	return false
}

func sameArchAssetDigests(a, b map[string]atev1.AssetFile) bool {
	if len(a) != len(b) {
		return false
	}
	for name, fileA := range a {
		fileB, ok := b[name]
		if !ok || fileA.SHA256 != fileB.SHA256 {
			return false
		}
	}
	return true
}

// waitForWorkersOffBundleHash polls ListWorkers until every active worker of
// pool (at least wantWorkers) has moved its default runtime off retiredHash and
// no longer advertises retiredHash in restorable_runtimes. It returns the
// converged default runtime.
func waitForWorkersOffBundleHash(ctx context.Context, t *testing.T, clients *e2e.Clients, pool types.NamespacedName, wantWorkers int, retiredHash string) *ateapi.ActorSandboxRuntime {
	t.Helper()
	deadline := time.Now().Add(stateTimeout)
	var last string
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.ListWorkers(ctx, &ateapi.ListWorkersRequest{})
		if err == nil {
			converged, summary := poolConvergedOffBundleHash(resp.GetWorkers(), pool, wantWorkers, retiredHash)
			if converged != nil {
				t.Logf("WorkerPool %s workers moved off %s: %s", pool, retiredHash, summary)
				return converged
			}
			last = summary
		} else {
			last = fmt.Sprintf("ListWorkers error: %v", err)
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("timed out after %v waiting for %d active workers of WorkerPool %s to move off %s; last: %s",
		stateTimeout, wantWorkers, pool, retiredHash, last)
	return nil
}

func poolConvergedOffBundleHash(workers []*ateapi.Worker, pool types.NamespacedName, wantWorkers int, retiredHash string) (*ateapi.ActorSandboxRuntime, string) {
	var states []string
	var converged *ateapi.ActorSandboxRuntime
	convergedHash := ""
	active := 0
	allMoved := true
	for _, worker := range workers {
		if worker.GetWorkerNamespace() != pool.Namespace || worker.GetWorkerPool() != pool.Name {
			continue
		}
		status := worker.GetStatus()
		if status.GetState() != ateapi.WorkerState_WORKER_STATE_ACTIVE {
			states = append(states, fmt.Sprintf("%s=%v", worker.GetWorkerPod(), status.GetState()))
			continue
		}
		active++
		cold := hardware.ColdBootRuntime(status)
		defaultHash := runtimeAttribute(cold, hardware.AttrSandboxBundleHash)
		stillHasRetired := workerHasBundleHash(status, retiredHash)
		states = append(states, fmt.Sprintf("%s=ACTIVE(default=%s,hasRetired=%t)", worker.GetWorkerPod(), defaultHash, stillHasRetired))
		if defaultHash == "" || defaultHash == retiredHash || stillHasRetired {
			allMoved = false
			continue
		}
		if convergedHash == "" {
			converged = cold
			convergedHash = defaultHash
		} else if defaultHash != convergedHash {
			allMoved = false
		}
	}
	summary := strings.Join(states, "; ")
	if active < wantWorkers || !allMoved || converged == nil {
		return nil, summary
	}
	return converged, summary
}

func workerHasBundleHash(status *ateapi.WorkerStatus, bundleHash string) bool {
	for _, sandboxClass := range status.GetSandboxClasses() {
		if compatAttribute(sandboxClass.GetDefaultRuntime().GetVersion(), hardware.AttrSandboxBundleHash) == bundleHash {
			return true
		}
		for _, restorable := range sandboxClass.GetRestorableRuntimes() {
			if compatAttribute(restorable.GetVersion(), hardware.AttrSandboxBundleHash) == bundleHash {
				return true
			}
		}
	}
	return false
}

func daemonSetImage(ctx context.Context, t *testing.T, k8s kubernetes.Interface, app string) string {
	t.Helper()
	dss, err := k8s.AppsV1().DaemonSets(e2e.SystemNamespace()).List(ctx, metav1.ListOptions{LabelSelector: "app=" + app})
	if err != nil || len(dss.Items) != 1 {
		t.Fatalf("expected one %s DaemonSet, found %d (err %v)", app, len(dss.Items), err)
	}
	return dss.Items[0].Spec.Template.Spec.Containers[0].Image
}

// stepDeployments are the Deployments a step has to move to this checkout's
// images. atelet is a DaemonSet, which runStep checks on its own.
func stepDeployments(step string) []types.NamespacedName {
	system := e2e.SystemNamespace()
	switch step {
	case stepPodcert:
		return []types.NamespacedName{{Namespace: podcertNamespace, Name: "podcertificate-controller"}}
	case stepAPIServer:
		return []types.NamespacedName{{Namespace: system, Name: e2e.ResourceName("ate-api-server")}}
	case stepController:
		return []types.NamespacedName{{Namespace: system, Name: e2e.ResourceName("ate-controller")}}
	case stepAtenet:
		return []types.NamespacedName{
			{Namespace: system, Name: e2e.ResourceName("atenet-router")},
			{Namespace: system, Name: e2e.ResourceName("atenet-egress")},
		}
	}
	return nil
}

// deploymentImages lists the images in a Deployment's pod template.
func deploymentImages(ctx context.Context, t *testing.T, k8s kubernetes.Interface, d types.NamespacedName) string {
	t.Helper()
	dep, err := k8s.AppsV1().Deployments(d.Namespace).Get(ctx, d.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get Deployment %s: %v", d, err)
	}
	var images []string
	for _, c := range dep.Spec.Template.Spec.Containers {
		images = append(images, c.Image)
	}
	return strings.Join(images, ",")
}

func podUsesImage(pod *corev1.Pod, image string) bool {
	for _, c := range pod.Spec.Containers {
		if c.Name == "worker" {
			return c.Image == image
		}
	}
	return false
}

func TestPodUsesImage(t *testing.T) {
	for _, tt := range []struct {
		name       string
		containers []corev1.Container
		want       bool
	}{
		{name: "worker matches", containers: []corev1.Container{{Name: "worker", Image: "want"}}, want: true},
		{name: "worker differs", containers: []corev1.Container{{Name: "worker", Image: "other"}}},
		{name: "sidecar matches", containers: []corev1.Container{{Name: "worker", Image: "other"}, {Name: "sidecar", Image: "want"}}},
		{name: "worker missing", containers: []corev1.Container{{Name: "sidecar", Image: "want"}}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: tt.containers}}
			if got := podUsesImage(pod, "want"); got != tt.want {
				t.Errorf("podUsesImage() = %t, want %t", got, tt.want)
			}
		})
	}
}

// ateSetup runs the new checkout's ate-setup for an upgrade, or the previous
// release's binary for a rollback.
func ateSetup(t *testing.T, phase string, args ...string) {
	t.Helper()
	if phase == phaseRollback {
		name := os.Getenv("E2E_ROLLBACK_ATE_SETUP")
		config := os.Getenv("E2E_ROLLBACK_ATE_SETUP_CONFIG")
		root := os.Getenv("E2E_ROLLBACK_CHECKOUT")
		if name == "" || config == "" || root == "" {
			t.Fatal("E2E_ROLLBACK_ATE_SETUP, E2E_ROLLBACK_ATE_SETUP_CONFIG, and E2E_ROLLBACK_CHECKOUT are required")
		}
		cmd := []string{"--config=" + config}
		if e2e.KubeContext != "" {
			cmd = append(cmd, "--context="+e2e.KubeContext)
		}
		cmd = append(cmd, "--rollout-timeout=5m")
		cmd = append(cmd, args...)
		e2e.RunCmdInDir(t, root, name, cmd...)
		return
	}
	name, cmd := ateSetupCommand(t, args...)
	e2e.RunCmd(t, name, cmd...)
}

func ateSetupCommand(t *testing.T, args ...string) (name string, cmd []string) {
	t.Helper()
	root, err := e2e.FindRepoRoot()
	if err != nil {
		t.Fatalf("FindRepoRoot: %v", err)
	}
	cmd = []string{"run", filepath.Join(root, "cmd", "ate-setup")}
	switch {
	case os.Getenv("E2E_ATE_SETUP_CONFIG") != "":
		cmd = append(cmd, "--config="+os.Getenv("E2E_ATE_SETUP_CONFIG"))
	case os.Getenv("E2E_ATE_SETUP_FLAGS") != "":
		cmd = append(cmd, strings.Fields(os.Getenv("E2E_ATE_SETUP_FLAGS"))...)
	default:
		cmd = append(cmd, "--kind")
	}
	if e2e.KubeContext != "" {
		cmd = append(cmd, "--context="+e2e.KubeContext)
	}
	// The 60 s default leaves little room on a loaded CI runner. The atelet
	// step passes the runbook's timeout, which comes later and wins.
	cmd = append(cmd, "--rollout-timeout=5m")
	cmd = append(cmd, args...)
	return "go", cmd
}

// newWorkerImage returns the worker image for class to roll the pool to. With
// pre-built images it is the one at the record's tag, pinned by digest as the
// runbook does. From source, this checkout builds and pushes it.
func newWorkerImage(ctx context.Context, t *testing.T, class atev1.SandboxClass) string {
	t.Helper()
	repo, tag := prebuiltImages(t)
	if repo == "" {
		return publishWorkerImage(t, class)
	}
	ref := repo + "/ateworker-" + string(class) + ":" + tag
	parsed, err := name.ParseReference(ref)
	if err != nil {
		t.Fatalf("%s is not a valid image reference: %v", ref, err)
	}
	desc, err := remote.Head(parsed, remote.WithContext(ctx),
		remote.WithAuthFromKeychain(authn.NewMultiKeychain(authn.DefaultKeychain, google.Keychain)))
	if err != nil {
		t.Fatalf("failed to resolve %s to a digest: %v", ref, err)
	}
	return ref + "@" + desc.Digest.String()
}

// allowControllerPoolRoll reports whether stepController may roll the worker
// pool. Minor releases may change the worker pod template; patch releases may
// not.
func allowControllerPoolRoll(t *testing.T) bool {
	t.Helper()
	value := os.Getenv("E2E_ALLOW_CONTROLLER_POOL_ROLL")
	if value == "" {
		return false
	}
	allow, err := strconv.ParseBool(value)
	if err != nil {
		t.Fatalf("invalid E2E_ALLOW_CONTROLLER_POOL_ROLL %q: %v", value, err)
	}
	return allow
}

// prebuiltImages returns the image repository and tag of E2E_ATE_SETUP_CONFIG,
// or empty strings when the install builds from source.
func prebuiltImages(t *testing.T) (repo, tag string) {
	t.Helper()
	path := os.Getenv("E2E_ATE_SETUP_CONFIG")
	if path == "" {
		return "", ""
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read the install record: %v", err)
	}
	var record struct {
		Images struct {
			Repo string `json:"repo"`
			Tag  string `json:"tag"`
		} `json:"images"`
	}
	if err := yaml.Unmarshal(data, &record); err != nil {
		t.Fatalf("failed to parse the install record %s: %v", path, err)
	}
	return strings.TrimSuffix(record.Images.Repo, "/"), record.Images.Tag
}

// publishWorkerImage builds and pushes this checkout's worker image for class
// and returns its ref.
func publishWorkerImage(t *testing.T, class atev1.SandboxClass) string {
	t.Helper()
	image := "ateworker-" + string(class)
	name, cmd := ateSetupCommand(t, "publish", "worker-images")
	out := e2e.RunCmdOutput(t, nil, name, cmd...)
	for line := range strings.Lines(string(out)) {
		if ref, ok := strings.CutPrefix(strings.TrimSpace(line), image+": "); ok {
			return ref
		}
	}
	t.Fatalf("ate-setup publish worker-images printed no %s ref:\n%s", image, out)
	return ""
}

// rollPool points the pool at image and waits until every worker pod runs it.
func rollPool(ctx context.Context, t *testing.T, clients *e2e.Clients, namespace, name, image string) {
	t.Helper()
	pools := clients.SubstrateK8s.AteV1().WorkerPools(namespace)
	pool, err := pools.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get WorkerPool %s/%s: %v", namespace, name, err)
	}
	t.Logf("WorkerPool %s/%s: workerImage %s -> %s", namespace, name, pool.Spec.WorkerImage, image)
	patch, err := json.Marshal(map[string]any{"spec": map[string]any{"workerImage": image}})
	if err != nil {
		t.Fatalf("failed to build the WorkerPool patch: %v", err)
	}
	if _, err := pools.Patch(ctx, name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		t.Fatalf("failed to patch WorkerPool %s/%s: %v", namespace, name, err)
	}
	waitForPoolRoll(ctx, t, clients, namespace, name, image, 0)
}

// waitForPoolRoll waits until every worker pod of the pool runs image from one
// pod template, is ready, and none is terminating, and has stayed that way for
// stable.
func waitForPoolRoll(ctx context.Context, t *testing.T, clients *e2e.Clients, namespace, name, image string, stable time.Duration) {
	t.Helper()
	pool, err := clients.SubstrateK8s.AteV1().WorkerPools(namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get WorkerPool %s/%s: %v", namespace, name, err)
	}
	deadline := time.Now().Add(rollTimeout)
	var last string
	var rolledSince time.Time
	for time.Now().Before(deadline) {
		pods, err := clients.K8s.CoreV1().Pods(namespace).List(ctx, metav1.ListOptions{LabelSelector: "ate.dev/worker-pool=" + name})
		if err == nil {
			rolled := len(pods.Items) == int(pool.Spec.Replicas)
			templates := map[string]bool{}
			var states []string
			for i := range pods.Items {
				pod := &pods.Items[i]
				onImage, ready, terminating := podUsesImage(pod, image), portforward.IsPodReady(pod), pod.DeletionTimestamp != nil
				if !onImage || !ready || terminating {
					rolled = false
				}
				templates[pod.Labels["pod-template-hash"]] = true
				states = append(states, fmt.Sprintf("%s new=%t ready=%t terminating=%t %s", pod.Name, onImage, ready, terminating, e2e.DescribePodState(pod)))
			}
			if len(templates) > 1 {
				rolled = false
			}
			last = strings.Join(states, "; ")
			switch {
			case !rolled:
				rolledSince = time.Time{}
			case rolledSince.IsZero():
				rolledSince = time.Now()
			}
			if rolled && time.Since(rolledSince) >= stable {
				t.Logf("WorkerPool %s/%s rolled: %s", namespace, name, last)
				return
			}
		}
		time.Sleep(pollInterval)
	}
	t.Fatalf("timed out after %v waiting for WorkerPool %s/%s to roll; pods: %s", rollTimeout, namespace, name, last)
}

// workerTemplates lists, by pod-template-hash, the pod templates of the pool's
// worker pods that are not terminating.
func workerTemplates(ctx context.Context, t *testing.T, k8s kubernetes.Interface, pool types.NamespacedName) string {
	t.Helper()
	pods, err := k8s.CoreV1().Pods(pool.Namespace).List(ctx, metav1.ListOptions{LabelSelector: "ate.dev/worker-pool=" + pool.Name})
	if err != nil {
		t.Fatalf("failed to list the worker pods of WorkerPool %s: %v", pool, err)
	}
	var hashes []string
	for _, pod := range pods.Items {
		if pod.DeletionTimestamp == nil {
			hashes = append(hashes, pod.Labels["pod-template-hash"])
		}
	}
	slices.Sort(hashes)
	return strings.Join(slices.Compact(hashes), ",")
}

func workerTemplate(ctx context.Context, t *testing.T, k8s kubernetes.Interface, pool types.NamespacedName) corev1.PodTemplateSpec {
	t.Helper()
	deployment, err := k8s.AppsV1().Deployments(pool.Namespace).Get(ctx, pool.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("failed to get the worker Deployment of WorkerPool %s: %v", pool, err)
	}
	return *deployment.Spec.Template.DeepCopy()
}
