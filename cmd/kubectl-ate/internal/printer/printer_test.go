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

package printer

import (
	"bytes"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"go.ate.dev/substrate/api/ateapi/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// pinNow overrides the printer's clock for the duration of a test so that
// age rendering is deterministic, restoring it on cleanup.
func pinNow(t *testing.T, now time.Time) {
	t.Helper()
	prev := TimeNow
	TimeNow = func() time.Time { return now }
	t.Cleanup(func() { TimeNow = prev })
}

func TestFormatAge(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	cases := []struct {
		ago  time.Duration
		want string
	}{
		{5 * time.Minute, "5m"},
		{5 * time.Hour, "5h"},
		{72 * time.Hour, "3d"},
	}
	for _, c := range cases {
		ts := timestamppb.New(now.Add(-c.ago))
		if got := formatAge(ts); got != c.want {
			t.Errorf("formatAge(%s ago) = %q, want %q", c.ago, got, c.want)
		}
	}
}

func TestPrintActorsTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	actors := []*ateapi.Actor{
		{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "id-1",
				Atespace:   "team-a",
				Version:    2,
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "template-1"},
			Status: &ateapi.ActorStatus{
				State: ateapi.ActorState_ACTOR_STATE_RUNNING,
				WorkerAssignment: &ateapi.WorkerAssignment{
					WorkerNamespace: "worker-ns",
					WorkerPod:       "pod-1",
					WorkerPodIps:    []string{"1.2.3.4", "fd00::1"},
				},
			},
		},
	}

	if err := PrintActorsTo(&buf, actors, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `ATESPACE   NAME   TEMPLATE             STATE                 WORKER POD        WORKER IPS        VERSION   AGE
team-a     id-1   default/template-1   ACTOR_STATE_RUNNING   worker-ns/pod-1   1.2.3.4,fd00::1   2         5m
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorsTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	actors := []*ateapi.Actor{
		{
			Metadata: &ateapi.ResourceMetadata{Name: "id-1", Version: 2},
		},
	}

	if err := PrintActorsTo(&buf, actors, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `{
  "actors": [
    {
      "metadata": {
        "name": "id-1",
        "version": "2"
      }
    }
  ]
}
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorsTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	actors := []*ateapi.Actor{
		{
			Metadata: &ateapi.ResourceMetadata{Name: "id-1", Version: 2},
		},
	}

	if err := PrintActorsTo(&buf, actors, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `actors:
- metadata:
    name: id-1
    version: "2"
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorsTo_Table_Sorted(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	actors := []*ateapi.Actor{
		{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "zebra",
				Atespace:   "team-b",
				CreateTime: timestamppb.New(now.Add(-72 * time.Hour)),
			},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "template-1"},
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "alpha",
				Atespace:   "team-a",
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "template-1"},
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_RUNNING},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "beta",
				Atespace:   "team-a",
				CreateTime: timestamppb.New(now.Add(-5 * time.Hour)),
			},
			ActorTemplate: &ateapi.ObjectRef{Atespace: "other", Name: "template-2"},
			Status:        &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		},
	}

	if err := PrintActorsTo(&buf, actors, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Sorted by atespace first, then template namespace, template name, name.
	expected := `ATESPACE   NAME    TEMPLATE             STATE                   WORKER POD   WORKER IPS   VERSION   AGE
team-a     alpha   default/template-1   ACTOR_STATE_RUNNING     <none>                    0         5m
team-a     beta    other/template-2     ACTOR_STATE_SUSPENDED   <none>                    0         5h
team-b     zebra   default/template-1   ACTOR_STATE_SUSPENDED   <none>                    0         3d
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorsTo_Table_TemplateRef(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	actors := []*ateapi.Actor{
		{
			Metadata: &ateapi.ResourceMetadata{
				Name:       "id-1",
				Atespace:   "team-a",
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			ActorTemplate: &ateapi.ObjectRef{
				Atespace: "ate-demo-counter-substrate",
				Name:     "counter",
			},
			Status: &ateapi.ActorStatus{State: ateapi.ActorState_ACTOR_STATE_SUSPENDED},
		},
	}

	if err := PrintActorsTo(&buf, actors, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `ATESPACE   NAME   TEMPLATE                             STATE                   WORKER POD   WORKER IPS   VERSION   AGE
team-a     id-1   ate-demo-counter-substrate/counter   ACTOR_STATE_SUSPENDED   <none>                    0         5m
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorsTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	err := PrintActorsTo(&buf, nil, "xml")
	if err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintActorTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Name: "id-1", Version: 2}}

	if err := PrintActorTo(&buf, actor, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "name": "id-1",
    "version": "2"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	actor := &ateapi.Actor{Metadata: &ateapi.ResourceMetadata{Name: "id-1", Version: 2}}

	if err := PrintActorTo(&buf, actor, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  name: id-1
  version: "2"
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkersTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	workers := []*ateapi.Worker{
		{
			Metadata:        &ateapi.ResourceMetadata{Name: "worker-1", CreateTime: timestamppb.New(now.Add(-72 * time.Hour))},
			WorkerNamespace: "default",
			WorkerPool:      "pool-1",
			WorkerPod:       "pod-1",
			Status: &ateapi.WorkerStatus{
				State:     ateapi.WorkerState_WORKER_STATE_ACTIVE,
				Capacity:  &ateapi.WorkerResources{Actors: 4, CpuMillicores: 2000, MemoryBytes: 4 << 30},
				Allocated: &ateapi.WorkerResources{Actors: 1, CpuMillicores: 500, MemoryBytes: 1 << 30},
			},
		},
	}

	if err := PrintWorkersTo(&buf, workers, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `NAME       POOL     STATE                 ACTORS   CPU(MILLICORES)   MEMORY    POD             AGE
worker-1   pool-1   WORKER_STATE_ACTIVE   1/4      500/2000          1Gi/4Gi   default/pod-1   3d
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

// A worker assigned to an actor created from a substrate ActorTemplate
// carries only ActorTemplateRef; the printer must not dereference the legacy
// CRD ref (regression test for a nil-pointer panic). It also has no Status
// or Metadata set at all, exercising the nil-capacity "-" fallback for
// CPU/MEMORY and the zero-value ACTORS/STATE/AGE rendering.
func TestPrintWorkersTo_Table_Free(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	workers := []*ateapi.Worker{
		{
			WorkerNamespace: "default",
			WorkerPool:      "pool-1",
			WorkerPod:       "pod-1",
		},
	}

	if err := PrintWorkersTo(&buf, workers, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `NAME   POOL     STATE                      ACTORS   CPU(MILLICORES)   MEMORY   POD             AGE
       pool-1   WORKER_STATE_UNSPECIFIED   0/0      -                 -        default/pod-1   56y
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkersTo_Table_Sorted(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	workers := []*ateapi.Worker{
		{
			Metadata:        &ateapi.ResourceMetadata{Name: "worker-z", CreateTime: timestamppb.New(now.Add(-5 * time.Minute))},
			WorkerNamespace: "default",
			WorkerPool:      "pool-1",
			WorkerPod:       "pod-z",
		},
		{
			Metadata:        &ateapi.ResourceMetadata{Name: "worker-a", CreateTime: timestamppb.New(now.Add(-5 * time.Minute))},
			WorkerNamespace: "default",
			WorkerPool:      "pool-1",
			WorkerPod:       "pod-a",
		},
		{
			Metadata:        &ateapi.ResourceMetadata{Name: "worker-o", CreateTime: timestamppb.New(now.Add(-5 * time.Minute))},
			WorkerNamespace: "other",
			WorkerPool:      "pool-2",
			WorkerPod:       "pod-1",
		},
	}

	if err := PrintWorkersTo(&buf, workers, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `NAME       POOL     STATE                      ACTORS   CPU(MILLICORES)   MEMORY   POD             AGE
worker-a   pool-1   WORKER_STATE_UNSPECIFIED   0/0      -                 -        default/pod-a   5m
worker-z   pool-1   WORKER_STATE_UNSPECIFIED   0/0      -                 -        default/pod-z   5m
worker-o   pool-2   WORKER_STATE_UNSPECIFIED   0/0      -                 -        other/pod-1     5m
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkersTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	err := PrintWorkersTo(&buf, nil, "xml")
	if err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintWorkerTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	worker := &ateapi.Worker{Metadata: &ateapi.ResourceMetadata{Name: "worker-1"}}

	if err := PrintWorkerTo(&buf, worker, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "name": "worker-1"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkerTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	worker := &ateapi.Worker{Metadata: &ateapi.ResourceMetadata{Name: "worker-1"}}

	if err := PrintWorkerTo(&buf, worker, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  name: worker-1
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTemplatesTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	templates := []*ateapi.ActorTemplate{
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "ate-demo-counter-substrate",
				Name:       "counter",
				Version:    1,
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			Status: &ateapi.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
					GoldenTag: &ateapi.ObjectRef{Atespace: "ate-demo-counter-substrate", Name: "golden-tag"},
				},
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "ate-demo-counter-substrate-microvm",
				Name:       "counter-microvm",
				Version:    1,
				CreateTime: timestamppb.New(now.Add(-5 * time.Hour)),
			},
			Status: &ateapi.ActorTemplateStatus{
				GoldenSnapshotStatus: &ateapi.GoldenSnapshotStatus{
					ErrorMessage: "golden actor failed to start",
				},
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "ate-demo-counter-substrate",
				Name:       "counter-2",
				Version:    1,
				CreateTime: timestamppb.New(now.Add(-72 * time.Hour)),
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "ate-demo-counter-substrate",
				Name:       "counter-3",
				CreateTime: timestamppb.New(now.Add(-15 * time.Minute)),
			},
			SnapshotConfig: &ateapi.SnapshotConfig{
				GoldenSnapshotConfig: &ateapi.GoldenSnapshotConfig{Mode: ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED},
			},
		},
	}

	if err := PrintActorTemplatesTo(&buf, templates, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Sorted by atespace, then name. The ERROR column only flags that an
	// error message exists; the full text is available via json/yaml.
	expected := `ATESPACE                             NAME              GOLDEN TAG   ERROR   AGE
ate-demo-counter-substrate           counter           golden-tag           5m
ate-demo-counter-substrate           counter-2                              3d
ate-demo-counter-substrate           counter-3         DISABLED             15m
ate-demo-counter-substrate-microvm   counter-microvm                ERROR   5h
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTemplatesTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	templates := []*ateapi.ActorTemplate{
		{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "counter", Version: 1}},
	}

	if err := PrintActorTemplatesTo(&buf, templates, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "actorTemplates": [
    {
      "metadata": {
        "atespace": "team-a",
        "name": "counter",
        "version": "1"
      }
    }
  ]
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTemplatesTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	templates := []*ateapi.ActorTemplate{
		{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "counter", Version: 1}},
	}

	if err := PrintActorTemplatesTo(&buf, templates, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `actorTemplates:
- metadata:
    atespace: team-a
    name: counter
    version: "1"
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTemplatesTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintActorTemplatesTo(&buf, nil, "xml"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintActorTemplateTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	template := &ateapi.ActorTemplate{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "counter", Version: 1}}

	if err := PrintActorTemplateTo(&buf, template, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "atespace": "team-a",
    "name": "counter",
    "version": "1"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintActorTemplateTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	template := &ateapi.ActorTemplate{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "counter", Version: 1}}

	if err := PrintActorTemplateTo(&buf, template, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  atespace: team-a
  name: counter
  version: "1"
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintTagsTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	tags := []*ateapi.Tag{
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v2",
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			Scope: ateapi.TagScope_TAG_SCOPE_PUBLISHED,
			Status: &ateapi.TagStatus{
				ReadyToUse: true,
				Snapshot: &ateapi.Snapshot{
					Fidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
					DurableSnapshot: &ateapi.SnapshotStorage{
						State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
						Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://private/atespaces/team-a/tags/v2"},
					},
				},
			},
		},
		{
			// Pre-upgrade tag without external volume snapshots and proto3
			// default ready_to_use=false still renders as Ready.
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v0",
				CreateTime: timestamppb.New(now.Add(-6 * time.Hour)),
			},
			Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status: &ateapi.TagStatus{
				Snapshot: &ateapi.Snapshot{
					Fidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
					DurableSnapshot: &ateapi.SnapshotStorage{
						State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
						Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://private/atespaces/team-a/tags/v0"},
					},
				},
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v1",
				CreateTime: timestamppb.New(now.Add(-5 * time.Hour)),
			},
			Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status: &ateapi.TagStatus{
				ExternalVolumeSnapshots: []*ateapi.ExternalVolumeSnapshotRef{
					{ExternalVolumeSnapshot: &ateapi.ObjectRef{Atespace: "team-a", Name: "snap-1"}, Uid: "11111111-1111-4111-8111-111111111111"},
				},
				Snapshot: &ateapi.Snapshot{
					Fidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
					DurableSnapshot: &ateapi.SnapshotStorage{
						State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_COMPLETED,
						Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://private/atespaces/team-a/tags/v1"},
					},
				},
			},
		},
		{
			// A tag whose create never finished: it names nothing an Actor can
			// be created from yet, which the STATE column is there to say.
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v3",
				CreateTime: timestamppb.New(now.Add(-30 * time.Second)),
			},
			Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status: &ateapi.TagStatus{
				Snapshot: &ateapi.Snapshot{
					Fidelity: ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
					DurableSnapshot: &ateapi.SnapshotStorage{
						State:  ateapi.SnapshotStorageState_SNAPSHOT_STORAGE_STATE_PENDING,
						Object: &ateapi.ObjectSnapshot{SnapshotUri: "gs://private/atespaces/team-a/tags/v3"},
					},
				},
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v4",
				CreateTime: timestamppb.New(now.Add(-15 * time.Second)),
				DeleteTime: timestamppb.New(now.Add(-5 * time.Second)),
			},
			Scope: ateapi.TagScope_TAG_SCOPE_ATESPACE,
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "v5",
				CreateTime: timestamppb.New(now.Add(-10 * time.Second)),
			},
			Scope:  ateapi.TagScope_TAG_SCOPE_ATESPACE,
			Status: &ateapi.TagStatus{ErrorMessage: "snapshot failed"},
		},
	}

	if err := PrintTagsTo(&buf, tags, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Sorted by atespace, then name.
	expected := `ATESPACE   NAME   SCOPE                 STATE      SNAPSHOT                                FIDELITY                   AGE
team-a     v0     TAG_SCOPE_ATESPACE    Ready      gs://private/atespaces/team-a/tags/v0   SNAPSHOT_FIDELITY_MEMORY   6h
team-a     v1     TAG_SCOPE_ATESPACE    Captured   gs://private/atespaces/team-a/tags/v1   SNAPSHOT_FIDELITY_MEMORY   5h
team-a     v2     TAG_SCOPE_PUBLISHED   Ready      gs://private/atespaces/team-a/tags/v2   SNAPSHOT_FIDELITY_MEMORY   5m
team-a     v3     TAG_SCOPE_ATESPACE    Creating   <none>                                  <none>                     30s
team-a     v4     TAG_SCOPE_ATESPACE    Deleting   <none>                                  <none>                     15s
team-a     v5     TAG_SCOPE_ATESPACE    Failed     <none>                                  <none>                     10s
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintTagsTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintTagsTo(&buf, nil, "xml"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintTagTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	tag := &ateapi.Tag{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "v1"}}

	if err := PrintTagTo(&buf, tag, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "atespace": "team-a",
    "name": "v1"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintTagTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	tag := &ateapi.Tag{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "v1"}}

	if err := PrintTagTo(&buf, tag, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  atespace: team-a
  name: v1
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumesTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	volumes := []*ateapi.ExternalVolume{
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "shared",
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			Status: &ateapi.ExternalVolumeStatus{Csi: &ateapi.CsiVolumeStatus{VolumeId: "nfs-server#exports#shared", DriverName: "nfs.csi.k8s.io"}},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "adopted",
				CreateTime: timestamppb.New(now.Add(-5 * time.Hour)),
			},
			Status: &ateapi.ExternalVolumeStatus{Csi: &ateapi.CsiVolumeStatus{VolumeId: "projects/p/zones/z/disks/preexisting", DriverName: "pd.csi.storage.gke.io"}},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "unprovisioned",
				CreateTime: timestamppb.New(now.Add(-5 * time.Second)),
			},
		},
	}

	if err := PrintExternalVolumesTo(&buf, volumes, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `ATESPACE   NAME            DRIVER                  VOLUME ID                              AGE
team-a     adopted         pd.csi.storage.gke.io   projects/p/zones/z/disks/preexisting   5h
team-a     shared          nfs.csi.k8s.io          nfs-server#exports#shared              5m
team-a     unprovisioned   <none>                  <none>                                 5s
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumesTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintExternalVolumesTo(&buf, nil, "xml"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintExternalVolumeTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	volume := &ateapi.ExternalVolume{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "shared"}}

	if err := PrintExternalVolumeTo(&buf, volume, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "atespace": "team-a",
    "name": "shared"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumeTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	volume := &ateapi.ExternalVolume{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "shared"}}

	if err := PrintExternalVolumeTo(&buf, volume, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  atespace: team-a
  name: shared
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespacesTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	atespaces := []*ateapi.Atespace{
		{Metadata: &ateapi.ResourceMetadata{
			Name:       "team-a",
			CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
		}},
	}

	if err := PrintAtespacesTo(&buf, atespaces, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `NAME     AGE
team-a   5m
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespacesTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	atespaces := []*ateapi.Atespace{
		{Metadata: &ateapi.ResourceMetadata{Name: "team-a"}},
	}

	if err := PrintAtespacesTo(&buf, atespaces, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "atespaces": [
    {
      "metadata": {
        "name": "team-a"
      }
    }
  ]
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespacesTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	atespaces := []*ateapi.Atespace{
		{Metadata: &ateapi.ResourceMetadata{Name: "team-a"}},
	}

	if err := PrintAtespacesTo(&buf, atespaces, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `atespaces:
- metadata:
    name: team-a
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespacesTo_Table_Sorted(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	atespaces := []*ateapi.Atespace{
		{Metadata: &ateapi.ResourceMetadata{Name: "team-c", CreateTime: timestamppb.New(now.Add(-72 * time.Hour))}},
		{Metadata: &ateapi.ResourceMetadata{Name: "team-a", CreateTime: timestamppb.New(now.Add(-5 * time.Minute))}},
		{Metadata: &ateapi.ResourceMetadata{Name: "team-b", CreateTime: timestamppb.New(now.Add(-5 * time.Hour))}},
	}

	if err := PrintAtespacesTo(&buf, atespaces, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	// Sorted by name.
	expected := `NAME     AGE
team-a   5m
team-b   5h
team-c   3d
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespacesTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintAtespacesTo(&buf, nil, "xml"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintAtespaceTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	atespace := &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "team-a"}}

	if err := PrintAtespaceTo(&buf, atespace, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `{
  "metadata": {
    "name": "team-a"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintAtespaceTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	atespace := &ateapi.Atespace{Metadata: &ateapi.ResourceMetadata{Name: "team-a"}}

	if err := PrintAtespaceTo(&buf, atespace, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `metadata:
  name: team-a
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkerTopTo_Table(t *testing.T) {
	var buf bytes.Buffer
	items := []*WorkerTopItem{
		{
			Pod:       "counter-worker-pool-7b9f8-x123",
			Pool:      "counter",
			Class:     "gvisor",
			Status:    "ASSIGNED",
			CPU:       "342m",
			Memory:    "412Mi",
			Namespace: "ate-demo-counter",
		},
		{
			Pod:       "counter-worker-pool-7b9f8-y456",
			Pool:      "counter",
			Class:     "microvm",
			Status:    "FREE",
			CPU:       "2m",
			Memory:    "64Mi",
			Namespace: "ate-demo-counter",
		},
	}

	if err := PrintWorkerTopTo(&buf, items, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `NAME                             POOL      CLASS     STATUS     CPU(CORES)   MEMORY(bytes)
counter-worker-pool-7b9f8-x123   counter   gvisor    ASSIGNED   342m         412Mi
counter-worker-pool-7b9f8-y456   counter   microvm   FREE       2m           64Mi
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkerTopTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	items := []*WorkerTopItem{
		{
			Pod:    "worker-1",
			Pool:   "pool-1",
			Status: "ASSIGNED",
			CPU:    "100m",
			Memory: "128Mi",
		},
	}

	if err := PrintWorkerTopTo(&buf, items, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `{
  "workers": [
    {
      "pod": "worker-1",
      "pool": "pool-1",
      "status": "ASSIGNED",
      "cpu": "100m",
      "memory": "128Mi"
    }
  ]
}
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkerTopTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	items := []*WorkerTopItem{
		{
			Pod:    "worker-1",
			Pool:   "pool-1",
			Status: "ASSIGNED",
			CPU:    "100m",
			Memory: "128Mi",
		},
	}

	if err := PrintWorkerTopTo(&buf, items, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	output := buf.String()

	expected := `workers:
- cpu: 100m
  memory: 128Mi
  pod: worker-1
  pool: pool-1
  status: ASSIGNED
`
	if diff := cmp.Diff(expected, output); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintWorkerTopTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintWorkerTopTo(&buf, nil, "invalid"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintExternalVolumeSnapshotsTo_Table(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	pinNow(t, now)

	var buf bytes.Buffer
	snapshots := []*ateapi.ExternalVolumeSnapshot{
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-b",
				Name:       "snap-ready",
				CreateTime: timestamppb.New(now.Add(-5 * time.Minute)),
			},
			Status: &ateapi.ExternalVolumeSnapshotStatus{
				Owner: &ateapi.TagOwnerRef{
					Tag:              &ateapi.ObjectRef{Atespace: "team-b", Name: "v2"},
					SourceVolumeName: "data",
				},
				Csi:        &ateapi.CsiVolumeSnapshotStatus{DriverName: "pd.csi.storage.gke.io", SnapshotId: "csi-2"},
				ReadyToUse: true,
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "snap-pending",
				CreateTime: timestamppb.New(now.Add(-5 * time.Hour)),
			},
		},
		{
			Metadata: &ateapi.ResourceMetadata{
				Atespace:   "team-a",
				Name:       "snap-captured",
				CreateTime: timestamppb.New(now.Add(-72 * time.Hour)),
			},
			Status: &ateapi.ExternalVolumeSnapshotStatus{
				Owner: &ateapi.TagOwnerRef{
					Tag:              &ateapi.ObjectRef{Atespace: "team-a", Name: "v1"},
					SourceVolumeName: "cache",
				},
				Csi: &ateapi.CsiVolumeSnapshotStatus{DriverName: "pd.csi.storage.gke.io", SnapshotId: "csi-1"},
			},
		},
	}

	if err := PrintExternalVolumeSnapshotsTo(&buf, snapshots, "table"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	expected := `ATESPACE   NAME            TAG      VOLUME   DRIVER                  STATE      AGE
team-a     snap-captured   v1       cache    pd.csi.storage.gke.io   Captured   3d
team-a     snap-pending    <none>   <none>   <none>                  Pending    5h
team-b     snap-ready      v2       data     pd.csi.storage.gke.io   Ready      5m
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumeSnapshotsTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	snapshots := []*ateapi.ExternalVolumeSnapshot{
		{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "snap-1", Version: 1}},
	}
	if err := PrintExternalVolumeSnapshotsTo(&buf, snapshots, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := `{
  "externalVolumeSnapshots": [
    {
      "metadata": {
        "atespace": "team-a",
        "name": "snap-1",
        "version": "1"
      }
    }
  ]
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumeSnapshotsTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	snapshots := []*ateapi.ExternalVolumeSnapshot{
		{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "snap-1", Version: 1}},
	}
	if err := PrintExternalVolumeSnapshotsTo(&buf, snapshots, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := `externalVolumeSnapshots:
- metadata:
    atespace: team-a
    name: snap-1
    version: "1"
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumeSnapshotsTo_Invalid(t *testing.T) {
	var buf bytes.Buffer
	if err := PrintExternalVolumeSnapshotsTo(&buf, nil, "xml"); err == nil {
		t.Errorf("expected error for invalid format, got nil")
	}
}

func TestPrintExternalVolumeSnapshotTo_JSON(t *testing.T) {
	var buf bytes.Buffer
	snapshot := &ateapi.ExternalVolumeSnapshot{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "snap-1", Version: 1}}
	if err := PrintExternalVolumeSnapshotTo(&buf, snapshot, "json"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := `{
  "metadata": {
    "atespace": "team-a",
    "name": "snap-1",
    "version": "1"
  }
}
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}

func TestPrintExternalVolumeSnapshotTo_YAML(t *testing.T) {
	var buf bytes.Buffer
	snapshot := &ateapi.ExternalVolumeSnapshot{Metadata: &ateapi.ResourceMetadata{Atespace: "team-a", Name: "snap-1", Version: 1}}
	if err := PrintExternalVolumeSnapshotTo(&buf, snapshot, "yaml"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expected := `metadata:
  atespace: team-a
  name: snap-1
  version: "1"
`
	if diff := cmp.Diff(expected, buf.String()); diff != "" {
		t.Errorf("output mismatch (-want +got):\n%s", diff)
	}
}
