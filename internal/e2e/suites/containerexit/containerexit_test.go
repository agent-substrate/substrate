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

// Package containerexit checks that a worker logs the exit of an actor's
// container while the actor's sandbox stays up.
package containerexit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/e2e"
	"go.ate.dev/substrate/internal/resources"
)

const (
	// probeContainer is the container's name in probe-template.yaml.tmpl.
	probeContainer = "probe"

	// probeExitCode is the code the probe exits with. Go does not exit with it
	// on its own and no signal gives it, so the record has it only if the
	// worker read it from the sandbox.
	probeExitCode = 42

	// exitRecordTimeout bounds the wait for the worker to log the exit.
	exitRecordTimeout = 30 * time.Second
)

// logLine is a line of a worker's log that contains an actor's uid.
type logLine struct {
	// fields is the line as a JSON object. It is nil for a line that is not
	// one.
	fields map[string]any
	// text is the whole line, for a failure message.
	text string
}

// str returns the value of a string field, or "" if the line has none.
func (l logLine) str(key string) string {
	s, _ := l.fields[key].(string)
	return s
}

// labels returns the label group of an actor log record. The group has one of
// two names (see actorlog).
func (l logLine) labels() map[string]any {
	for _, name := range []string{"logging.googleapis.com/labels", "labels"} {
		if group, ok := l.fields[name].(map[string]any); ok {
			return group
		}
	}
	return nil
}

// exitedContainer returns the container that an exit record names, or "" for
// any other line. A worker removes each ate.* key from a container's lines, so
// only a worker can write this key.
func (l logLine) exitedContainer() string {
	return l.str(string(ateattr.ActorExitedContainerNameKey))
}

// TestContainerExitIsLogged makes an actor's container exit while its sandbox
// stays up. It asserts that the worker writes one `Actor container exited`
// record with the container's name and exit code, after the container's last
// line. The worker starts the exit watch in the cold boot and in the restore
// separately, so the test covers an actor from each. A third actor is deleted
// while its container runs, and must get no record.
func TestContainerExitIsLogged(t *testing.T) {
	if _, err := e2e.CheckEnv("KO_DOCKER_REPO"); err != nil {
		t.Fatalf("CheckEnv failed: %v", err)
	}
	ctx := context.Background()
	clients := e2e.GetClients()

	atespace, tmpl := e2e.DeployProbe(t, "containerexit", e2e.WithoutGoldenSnapshot())
	rc, err := e2e.NewRouterClient(t, ctx)
	if err != nil {
		t.Fatalf("NewRouterClient: %v", err)
	}
	defer rc.Close()

	for _, tc := range []struct {
		name  string
		actor string
		// restore suspends and resumes the actor before its container exits,
		// so the container runs from a snapshot.
		restore bool
		// running leaves the container running until the delete, so the
		// terminate is what ends its output.
		running bool
	}{
		{name: "cold boot", actor: "containerexit-cold-boot"},
		{name: "restore", actor: "containerexit-restore", restore: true},
		{name: "terminate", actor: "containerexit-terminate", running: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ref := &ateapi.ObjectRef{Atespace: atespace, Name: tc.actor}
			deleteActor := &ateapi.DeleteActorRequest{Actor: ref}
			created, err := clients.SubstrateAPI.CreateActor(ctx, &ateapi.CreateActorRequest{Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: ref.Atespace, Name: ref.Name},
				ActorTemplate: e2e.TemplateRef(tmpl),
			}})
			if err != nil {
				t.Fatalf("CreateActor %q: %v", ref.Name, err)
			}
			t.Cleanup(func() {
				_, _ = e2e.RetryAborted(t, ctx, clients.SubstrateAPI.DeleteActor, deleteActor)
			})
			// An actor with no snapshot cold-boots on its first resume.
			if n := len(created.GetStatus().GetSnapshots()); n != 0 {
				t.Fatalf("new actor %q has %d snapshots, want none", ref.Name, n)
			}

			uid, worker := resumeActor(t, ctx, clients, ref)
			// The worker pods the actor ran on.
			workers := map[string]*ateapi.WorkerAssignment{worker.GetWorkerPod(): worker}
			if tc.restore {
				suspended, err := clients.SubstrateAPI.SuspendActor(ctx, &ateapi.SuspendActorRequest{Actor: ref})
				if err != nil {
					t.Fatalf("SuspendActor %q: %v", ref.Name, err)
				}
				if got := suspended.GetActor().GetStatus().GetState(); got != ateapi.ActorState_ACTOR_STATE_SUSPENDED {
					t.Fatalf("SuspendActor %q: state %v, want %v", ref.Name, got, ateapi.ActorState_ACTOR_STATE_SUSPENDED)
				}
				// A resume of an actor with no snapshot is a cold boot.
				if len(suspended.GetActor().GetStatus().GetSnapshots()) == 0 {
					t.Fatalf("suspended actor %q has no snapshot, want one for the restore", ref.Name)
				}
				uid, worker = resumeActor(t, ctx, clients, ref)
				workers[worker.GetWorkerPod()] = worker
			}

			want := 0
			if !tc.running {
				want = 1
				exitProbe(t, ctx, clients, rc, tmpl, ref, worker, uid)
			}

			// A suspend and a terminate end the container's output as an exit
			// does, and the worker must log no exit record for them. The
			// delete returns after the worker terminated the actor, and a
			// terminated actor gets no more records, so the count is final.
			if _, err := e2e.RetryAborted(t, ctx, clients.SubstrateAPI.DeleteActor, deleteActor); err != nil {
				t.Fatalf("DeleteActor %q: %v", ref.Name, err)
			}
			var records []logLine
			for _, w := range workers {
				records = append(records, exitRecords(actorLogLines(t, ctx, clients, w, uid))...)
			}
			if len(records) != want {
				t.Errorf("exit records for the actor = %d, want %d:\n%s", len(records), want, tail(records))
			}
		})
	}
}

// exitProbe makes the actor's probe container exit, and checks the exit record
// in the worker's log.
func exitProbe(t *testing.T, ctx context.Context, clients *e2e.Clients, rc *e2e.RouterClient, tmpl *ateapi.ActorTemplate, ref *ateapi.ObjectRef, worker *ateapi.WorkerAssignment, uid string) {
	resp, err := rc.Get(ctx, resources.ActorRef{Atespace: ref.Atespace, Name: ref.Name}, fmt.Sprintf("/exit?code=%d", probeExitCode))
	if err != nil {
		t.Fatalf("GET /exit: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("GET /exit: status %d, body %q", resp.StatusCode, body)
	}

	lines := waitForExitRecord(t, ctx, clients, worker, uid)
	// The probe writes a line that imitates the exit record, and then this
	// line last.
	lastLine := fmt.Sprintf("probe: exiting with code %d", probeExitCode)
	last, imitation, exit := -1, -1, -1
	for i, l := range lines {
		fromProbe := l.labels()[string(ateattr.ActorContainerNameKey)] == probeContainer
		switch {
		case l.exitedContainer() != "":
			exit = i
		case fromProbe && strings.HasSuffix(l.str("message"), lastLine):
			last = i
		case fromProbe && l.str("message") == actorlog.ContainerExitedMessage:
			imitation = i
		}
	}
	if last < 0 || last > exit {
		t.Errorf("the container's last line %q is not before the exit record; the actor's last lines:\n%s", lastLine, tail(lines))
	}
	// The imitation must arrive as a line of the container. The count of the
	// exit records then shows that the worker removed the key from it.
	if imitation < 0 {
		t.Errorf("the probe's imitation of the exit record is not a container line in the worker's log; the actor's last lines:\n%s", tail(lines))
	}

	record := lines[exit]
	if got := record.str("message"); got != actorlog.ContainerExitedMessage {
		t.Errorf("exit record message = %q, want %q", got, actorlog.ContainerExitedMessage)
	}
	if got := record.str("level"); got != "WARN" {
		t.Errorf("exit record level = %q, want WARN", got)
	}
	if got := record.exitedContainer(); got != probeContainer {
		t.Errorf("exit record names container %q, want %q", got, probeContainer)
	}
	if got := record.fields[string(ateattr.ProcessExitCodeKey)]; got != float64(probeExitCode) {
		t.Errorf("exit record %s = %v, want %d", ateattr.ProcessExitCodeKey, got, probeExitCode)
	}
	// kubectl ate logs classes a line by its label group. A container label
	// there marks a line that the container wrote.
	labels := record.labels()
	for key, want := range map[string]string{
		string(ateattr.AtespaceKey):         ref.GetAtespace(),
		string(ateattr.ActorNameKey):        ref.GetName(),
		string(ateattr.ActorUIDKey):         uid,
		string(ateattr.TemplateAtespaceKey): tmpl.GetMetadata().GetAtespace(),
		string(ateattr.TemplateNameKey):     tmpl.GetMetadata().GetName(),
	} {
		if got := labels[key]; got != want {
			t.Errorf("exit record label %s = %v, want %q", key, got, want)
		}
	}
	if got, ok := labels[string(ateattr.ActorContainerNameKey)]; ok {
		t.Errorf("exit record has the label %s = %v, want no container label", ateattr.ActorContainerNameKey, got)
	}
}

// resumeActor resumes the actor and returns its uid and its worker.
func resumeActor(t *testing.T, ctx context.Context, clients *e2e.Clients, ref *ateapi.ObjectRef) (string, *ateapi.WorkerAssignment) {
	t.Helper()
	resp, err := e2e.ResumeActorAwaitCapacity(t, ctx, clients, &ateapi.ResumeActorRequest{Actor: ref})
	if err != nil {
		t.Fatalf("ResumeActor %q: %v", ref.Name, err)
	}
	uid, worker := resp.GetActor().GetMetadata().GetUid(), resp.GetActor().GetStatus().GetWorkerAssignment()
	if uid == "" || worker.GetWorkerNamespace() == "" || worker.GetWorkerPod() == "" {
		t.Fatalf("resumed actor %q has no uid or no worker pod: %v", ref.Name, resp.GetActor())
	}
	return uid, worker
}

// actorLogLines returns the lines of the worker's log that contain the actor's
// uid, in the order the worker wrote them: the actor's records, and the
// worker's own records about the actor.
func actorLogLines(t *testing.T, ctx context.Context, clients *e2e.Clients, worker *ateapi.WorkerAssignment, uid string) []logLine {
	t.Helper()
	namespace, pod := worker.GetWorkerNamespace(), worker.GetWorkerPod()
	raw, err := clients.K8s.CoreV1().Pods(namespace).GetLogs(pod, &corev1.PodLogOptions{Container: "worker"}).DoRaw(ctx)
	if err != nil {
		t.Fatalf("reading the log of worker %s/%s: %v", namespace, pod, err)
	}
	var lines []logLine
	for text := range strings.SplitSeq(string(raw), "\n") {
		if !strings.Contains(text, uid) {
			continue
		}
		l := logLine{text: text}
		// Not every line is a JSON object. Such a line keeps only its text.
		if json.Unmarshal([]byte(text), &l.fields) != nil {
			l.fields = nil
		}
		lines = append(lines, l)
	}
	return lines
}

// exitRecords returns the container exit records among lines.
func exitRecords(lines []logLine) []logLine {
	var records []logLine
	for _, l := range lines {
		if l.exitedContainer() != "" {
			records = append(records, l)
		}
	}
	return records
}

// waitForExitRecord waits for an exit record of the actor in the worker's log
// and returns the actor's lines.
func waitForExitRecord(t *testing.T, ctx context.Context, clients *e2e.Clients, worker *ateapi.WorkerAssignment, uid string) []logLine {
	t.Helper()
	deadline := time.Now().Add(exitRecordTimeout)
	for {
		lines := actorLogLines(t, ctx, clients, worker, uid)
		if len(exitRecords(lines)) > 0 {
			return lines
		}
		if time.Now().After(deadline) {
			t.Fatalf("no exit record of actor %s in the log of worker %s/%s after %v; the actor's last lines:\n%s",
				uid, worker.GetWorkerNamespace(), worker.GetWorkerPod(), exitRecordTimeout, tail(lines))
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// tail returns the last lines as text, for a failure message.
func tail(lines []logLine) string {
	const shown = 10
	if len(lines) > shown {
		lines = lines[len(lines)-shown:]
	}
	out := make([]string, 0, len(lines))
	for _, l := range lines {
		out = append(out, l.text)
	}
	return strings.Join(out, "\n")
}
