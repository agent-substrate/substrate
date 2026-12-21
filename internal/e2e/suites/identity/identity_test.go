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

package identity

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"testing"
	"time"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

const probeTemplate = "probe"

// activationUIDFile is where the probe template projects the activation UID
// when the install enables the ActorActivationUIDMetadata gate.
const activationUIDFile = "/run/ate/activation-uid"

// probeNamespace is the suite's own probe fixture namespace, and the atespace
// its actors live in.
var probeNamespace string

type whoamiResponse struct {
	File     string `json:"file"`
	Atespace string `json:"atespace"`
	UID      string `json:"uid"`
	Trust    string `json:"trust"`
	Hostname string `json:"hostname"`
	// Held is the actor id read through a file descriptor the probe opened at
	// startup and holds across checkpoints — the snapshot therefore carries an
	// open guest handle on a system-info file, and restore must re-bind it to
	// the regenerated file (virtiofsd find-paths / gofer re-open by path).
	Held string `json:"held"`
	// Error is the probe's file read error(s), if any, so a failed assertion
	// explains why a value was missing.
	Error string `json:"error"`
}

// TestActorIdentity_AfterRestore_IsOwnID_NotGolden is the regression gate for
// per-actor identity. The env-var approach passed unit tests and config.json
// inspection yet was broken at runtime: actors restored from the shared golden
// snapshot all reported the golden actor's ID. This test catches that by
// restoring TWO actors from one golden snapshot and asserting each observes its
// OWN id — and explicitly that it is not the golden id.
//
// It then suspends and resumes one of them: atelet wipes and regenerates the
// system-info files between suspend and resume, so the suspend-time guest
// state (the probe's startup-held fd, plus every inode the pre-suspend whoami
// indexed) must re-bind to the regenerated files at the same paths. The
// micro-VM lane enforces that the hardest: virtiofsd's find-paths migration
// re-opens recorded paths on restore, and a path that moved leaves the guest
// reference faulty (EIO under --migration-on-error=guest-error), which the
// held-fd assertion below catches. A write scheme that relocates real files
// (e.g. a timestamped-directory symlink swap) would break every held fd of
// any actor that ever touched a system-info file.
func TestActorIdentity_AfterRestore_IsOwnID_NotGolden(t *testing.T) {
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	// Add this run's CA before the fixture deploys (DeployProbe only ensures
	// a bundle EXISTS), so the assertions below know the bundle's exact
	// contents.
	wantTrust := e2e.AddEgressCA(t, ctx, clients, "ate-e2e-probe-trust")
	var tmpl *ateapi.ActorTemplate
	probeNamespace, tmpl = e2e.DeployProbe(t, "identity", e2e.WithTrustBundle())
	// The golden actor's id, for the not-golden assertion below. Coupled to
	// the reconciler's naming: the golden actor is named after the template's
	// UID (cmd/ateapi template reconciler), so a naming change there weakens
	// this check to a no-op rather than false-failing it.
	golden := tmpl.GetMetadata().GetUid()

	// Two distinct actors from the same golden snapshot.
	ids := []string{"probe-alpha", "probe-beta"}
	for _, id := range ids {
		createAndResumeActor(t, ctx, clients, id)
	}

	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	seen := map[string]string{}
	seenUIDs := map[string]string{}
	// seenActivations maps each activation UID read before the suspend to its
	// actor. It stays empty when the install did not enable the gate.
	seenActivations := map[string]string{}
	for _, id := range ids {
		got := whoami(t, ctx, rc, id)

		if got.File != id {
			t.Errorf("actor %q: /run/ate/actor-id = %q, want %q (probe read error: %q)", id, got.File, id, got.Error)
		}
		if got.File == golden {
			t.Errorf("actor %q: identity is the GOLDEN snapshot id %q — restore leaked shared state", id, golden)
		}
		if other, dup := seen[got.File]; dup {
			t.Errorf("actor %q and %q both report identity %q — actors are not distinct", id, other, got.File)
		}
		seen[got.File] = id

		// The fd held open since before the golden snapshot must survive the
		// restore and read the restored actor's OWN id: system-info files are
		// regenerated at stable paths precisely so suspend-time guest handles
		// re-bind (a moved or deleted path would leave the handle faulty and
		// fail this read).
		if got.Held != id {
			t.Errorf("actor %q: id via startup-held fd = %q, want %q (probe read error: %q)", id, got.Held, id, got.Error)
		}

		if got.Atespace != probeNamespace {
			t.Errorf("actor %q: /run/ate/atespace = %q, want %q (probe read error: %q)", id, got.Atespace, probeNamespace, got.Error)
		}

		// The projected trust bundle must hold exactly the pool's CAs, as
		// published by the reconciler and sanitized by atelet (junk-tolerant
		// sanitization is pinned by the resolve and pemutil unit tests).
		if !e2e.SameCertificates(got.Trust, wantTrust) {
			t.Errorf("actor %q: /run/ate/trust-bundle.pem = %q, want the certificates in %q (probe read error: %q)", id, got.Trust, wantTrust, got.Error)
		}

		// The projected UID must match the control plane's authoritative view
		// of this actor, and be distinct per actor even though both actors
		// were seeded from the same golden snapshot.
		actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}})
		if err != nil {
			t.Fatalf("GetActor %q: %v", id, err)
		}
		if wantUID := actor.GetMetadata().GetUid(); got.UID != wantUID {
			t.Errorf("actor %q: /run/ate/actor-uid = %q, want %q (probe read error: %q)", id, got.UID, wantUID, got.Error)
		}
		if other, dup := seenUIDs[got.UID]; dup {
			t.Errorf("actor %q and %q both report uid %q — actors are not distinct", id, other, got.UID)
		}
		seenUIDs[got.UID] = id

		// Each actor restored from the golden snapshot gets its own
		// activation.
		if activation := checkActivationUID(t, ctx, clients, rc, id); activation != "" {
			if other, dup := seenActivations[activation]; dup {
				t.Errorf("actor %q and %q both report activation uid %q — activations are not distinct", id, other, activation)
			}
			seenActivations[activation] = id
		}

		// Resolved from the /etc/hosts the runtime writes, not DNS: images
		// commonly ship an empty one.
		for host, want := range map[string]string{"localhost": "127.0.0.1", got.Hostname: "169.254.17.2"} {
			if addrs, err := lookup(ctx, rc, id, host); err != nil || !slices.Contains(addrs, want) {
				t.Errorf("actor %q: lookup %q = %v, %v; want %s", id, host, addrs, err, want)
			}
		}
	}

	// Live refresh: rotate the pool while both actors run and wait until each
	// sees the new sanitized contents at the same path. Both runtimes must
	// surface the host-side rename on their next read.
	liveTrust := e2e.AddEgressCA(t, ctx, clients, "ate-e2e-probe-trust-live")
	for _, id := range ids {
		waitForTrust(t, ctx, rc, id, liveTrust, 2*time.Minute)
	}

	// Full suspend/resume cycle of one actor (see the doc comment): the whoami
	// calls above deliberately seeded the guest state a suspend records — the
	// held fd from probe startup plus the freshly indexed file inodes — and the
	// resume regenerates every file underneath that state.
	//
	// The bundle is rotated first and the suspend does not wait for the live
	// rewrite: whichever side of the suspend it lands on, the resumed actor
	// must see the rotated contents.
	rotatedTrust := e2e.AddEgressCA(t, ctx, clients, "ate-e2e-probe-trust-rotated")
	id := ids[0]
	ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}
	// The actor may edit its /etc files, as under Docker or kubelet, and the
	// edits outlive the suspend like any other rootfs write.
	etcFiles := []string{"/etc/hosts", "/etc/resolv.conf"}
	for _, path := range etcFiles {
		if out, err := probeFile(ctx, rc, id, "/writefile", path); err != nil || out["error"] != "" {
			t.Fatalf("actor %q: editing %s: %v %v", id, path, err, out["error"])
		}
	}
	if _, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref}); err != nil {
		t.Fatalf("SuspendActor %q: %v", id, err)
	}
	waitForActorState(t, ctx, clients, id, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref}); err != nil {
		t.Fatalf("ResumeActor %q (after suspend): %v", id, err)
	}
	waitForActorState(t, ctx, clients, id, ateapi.ActorState_ACTOR_STATE_RUNNING)

	got := whoami(t, ctx, rc, id)
	if got.File != id {
		t.Errorf("after suspend/resume: /run/ate/actor-id = %q, want %q (probe read error: %q)", got.File, id, got.Error)
	}
	if got.Held != id {
		t.Errorf("after suspend/resume: id via startup-held fd = %q, want %q (probe read error: %q)", got.Held, id, got.Error)
	}
	if got.Atespace != probeNamespace {
		t.Errorf("after suspend/resume: /run/ate/atespace = %q, want %q (probe read error: %q)", got.Atespace, probeNamespace, got.Error)
	}
	if wantUID := seenUIDFor(t, seenUIDs, id); got.UID != wantUID {
		t.Errorf("after suspend/resume: /run/ate/actor-uid = %q, want %q (probe read error: %q)", got.UID, wantUID, got.Error)
	}
	if after := checkActivationUID(t, ctx, clients, rc, id); after != "" && after == seenUIDFor(t, seenActivations, id) {
		t.Errorf("after suspend/resume: worker_assignment.actor_activation_uid = %q, unchanged from before the suspend", after)
	}
	for _, path := range etcFiles {
		if out, err := probeFile(ctx, rc, id, "/readfile", path); err != nil || out["content"] != "written by probe" {
			t.Errorf("after suspend/resume: %s = %q, %v %v; want the actor's edit", path, out["content"], err, out["error"])
		}
	}
	waitForTrust(t, ctx, rc, id, rotatedTrust, 10*time.Second)

	// The other actor never cycled: the second rotation must reach it live,
	// undisturbed by a sibling of the same bundle suspending and resuming.
	waitForTrust(t, ctx, rc, ids[1], rotatedTrust, 2*time.Minute)
}

// waitForTrust polls the probe until its projected trust bundle equals want;
// live refresh has no completion signal to wait on.
func waitForTrust(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id, want string, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	var got whoamiResponse
	var lastErr error
	for time.Now().Before(deadline) {
		if got, lastErr = tryWhoami(ctx, rc, id); lastErr == nil && e2e.SameCertificates(got.Trust, want) {
			return
		}
		time.Sleep(2 * time.Second)
	}
	t.Fatalf("actor %q: timed out waiting for the live-refreshed trust bundle: /run/ate/trust-bundle.pem = %q, want %q (probe read error: %q, poll error: %v)", id, got.Trust, want, got.Error, lastErr)
}

// checkActivationUID checks that actor id reads its current activation UID
// from activationUIDFile, and returns it. It returns "" when the install did
// not enable the ActorActivationUIDMetadata gate.
func checkActivationUID(t *testing.T, ctx context.Context, clients *e2e.Clients, rc *e2e.RouterClient, id string) string {
	t.Helper()
	if !e2e.PreviewEnabled(preview.GateActorActivationUIDMetadata) {
		return ""
	}
	actor, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}})
	if err != nil {
		t.Fatalf("GetActor %q: %v", id, err)
	}
	want := actor.GetStatus().GetWorkerAssignment().GetActorActivationUid()
	if want == "" {
		t.Fatalf("actor %q: worker_assignment.actor_activation_uid is empty", id)
	}
	out, err := probeFile(ctx, rc, id, "/readfile", activationUIDFile)
	if err != nil {
		t.Fatalf("actor %q: reading %s: %v", id, activationUIDFile, err)
	}
	if out["content"] != want {
		t.Errorf("actor %q: %s = %q, want %q (probe read error: %q)", id, activationUIDFile, out["content"], want, out["error"])
	}
	return want
}

// seenUIDFor returns the UID recorded for actor id in the first phase of the
// test, so the post-resume assertion checks against the same authoritative
// value rather than a fresh lookup that could mask a UID change.
func seenUIDFor(t *testing.T, seenUIDs map[string]string, id string) string {
	t.Helper()
	for uid, actor := range seenUIDs {
		if actor == id {
			return uid
		}
	}
	t.Fatalf("no UID recorded for actor %q", id)
	return ""
}

func waitForActorState(t *testing.T, ctx context.Context, clients *e2e.Clients, actorName string, want ateapi.ActorState) {
	t.Helper()
	deadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := clients.SubstrateAPI.GetActor(ctx, &ateapi.GetActorRequest{
			Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: actorName},
		})
		if err == nil && resp.GetStatus().GetState() == want {
			return
		}
		time.Sleep(1 * time.Second)
	}
	t.Fatalf("timed out waiting for actor %q to reach state %v", actorName, want)
}

func createAndResumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, id string) {
	t.Helper()
	ref := &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}
	// The actor record lives in the ateapi store and outlives the fixture
	// namespace, so a failed prior run can leak it and wedge every rerun on
	// AlreadyExists. Best-effort clear it before creating (DeleteActor
	// requires SUSPENDED or CRASHED, hence the suspend first).
	_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
	_, _ = clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref})
	if _, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: probeNamespace, Name: id},
		ActorTemplate: &ateapi.ObjectRef{Atespace: probeNamespace, Name: probeTemplate},
	}}); err != nil {
		t.Fatalf("CreateActor %q: %v", id, err)
	}
	t.Cleanup(func() {
		// Suspend is best-effort: the actor may already be suspended, or may
		// never have resumed. A failed delete is only logged — the pre-create
		// clear above keeps the next run working regardless.
		_, _ = clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
		if _, err := clients.SubstrateAPI.DeleteActor(ctx, &ateapi.DeleteActorRequest{Actor: ref}); err != nil {
			t.Logf("cleanup: DeleteActor %q failed, actor leaked (remove with: kubectl ate delete actor %s -a %s): %v", id, id, probeNamespace, err)
		}
	})

	// Resume from the golden snapshot (the restore path).
	if _, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: probeNamespace, Name: id}}); err != nil {
		t.Fatalf("ResumeActor %q: %v", id, err)
	}
}

func whoami(t *testing.T, ctx context.Context, rc *e2e.RouterClient, id string) whoamiResponse {
	t.Helper()
	out, err := tryWhoami(ctx, rc, id)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// lookup asks the probe to resolve host from inside the actor.
func lookup(ctx context.Context, rc *e2e.RouterClient, id, host string) ([]string, error) {
	resp, err := rc.Get(ctx, resources.ActorRef{Atespace: probeNamespace, Name: id}, "/lookup?host="+url.QueryEscape(host))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out struct {
		Addrs []string `json:"addrs"`
		Error string   `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decoding /lookup: %w", err)
	}
	if out.Error != "" {
		return nil, errors.New(out.Error)
	}
	return out.Addrs, nil
}

// probeFile runs the probe's /readfile or /writefile on path.
func probeFile(ctx context.Context, rc *e2e.RouterClient, id, op, path string) (map[string]string, error) {
	resp, err := rc.Get(ctx, resources.ActorRef{Atespace: probeNamespace, Name: id}, op+"?path="+url.QueryEscape(path))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	var out map[string]string
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, fmt.Errorf("decoding %s: %w", op, err)
	}
	return out, nil
}

// tryWhoami is whoami returning the error instead of failing the test.
func tryWhoami(ctx context.Context, rc *e2e.RouterClient, id string) (whoamiResponse, error) {
	var out whoamiResponse
	resp, err := rc.Get(ctx, resources.ActorRef{Atespace: probeNamespace, Name: id}, "/whoami")
	if err != nil {
		return out, fmt.Errorf("GET /whoami for %q: %w", id, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return out, fmt.Errorf("GET /whoami for %q: status %d, body %q", id, resp.StatusCode, body)
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, fmt.Errorf("decoding /whoami for %q: %w", id, err)
	}
	return out, nil
}
