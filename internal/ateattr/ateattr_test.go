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

package ateattr

import (
	"maps"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/attribute"

	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/resources"

	"go.ate.dev/substrate/api/ateapi/v1"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
)

func toMap(kvs []attribute.KeyValue) map[attribute.Key]attribute.Value {
	m := make(map[attribute.Key]attribute.Value, len(kvs))
	for _, kv := range kvs {
		m[kv.Key] = kv.Value
	}
	return m
}

// assertAttrs checks each expected key is present with the expected value and
// OTel type. want values are string or int64; int64 doubles as the "version must
// not be stringified" check.
func assertAttrs(t *testing.T, got map[attribute.Key]attribute.Value, want map[attribute.Key]any) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("got %d attributes, want %d: %v", len(got), len(want), got)
	}
	for k, wv := range want {
		v, ok := got[k]
		if !ok {
			t.Errorf("missing attribute %s", k)
			continue
		}
		switch exp := wv.(type) {
		case string:
			if v.Type() != attribute.STRING || v.AsString() != exp {
				t.Errorf("%s = %v (%s), want string %q", k, v.String(), v.Type(), exp)
			}
		case int64:
			if v.Type() != attribute.INT64 || v.AsInt64() != exp {
				t.Errorf("%s = %v (%s), want int64 %d", k, v.String(), v.Type(), exp)
			}
		default:
			t.Fatalf("unsupported want type for %s: %T", k, wv)
		}
	}
}

func TestActorAttributes(t *testing.T) {
	tests := []struct {
		name  string
		actor *ateapi.Actor
		want  map[attribute.Key]any
	}{
		{
			name: "full actor",
			actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: "team-a", Name: "support-agent-42", Uid: "uid-abc", Version: 7},
				ActorTemplate: &ateapi.ObjectRef{Atespace: "ate-agents", Name: "support-agent"},
			},
			want: map[attribute.Key]any{
				AtespaceKey:         "team-a",
				ActorNameKey:        "support-agent-42",
				ActorUIDKey:         "uid-abc",
				TemplateNameKey:     "support-agent",
				TemplateAtespaceKey: "ate-agents",
				ActorVersionKey:     int64(7),
			},
		},
		{
			name:  "nil actor yields zero values, not a panic",
			actor: nil,
			want: map[attribute.Key]any{
				AtespaceKey:         "",
				ActorNameKey:        "",
				ActorUIDKey:         "",
				TemplateNameKey:     "",
				TemplateAtespaceKey: "",
				ActorVersionKey:     int64(0),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertAttrs(t, toMap(ActorAttributes(tt.actor)), tt.want)
		})
	}
}

func TestActorRefAttributes(t *testing.T) {
	tests := []struct {
		name     string
		actorRef resources.ActorRef
		want     map[attribute.Key]any
	}{
		{
			name:     "atespace and actor name only",
			actorRef: resources.ActorRef{Atespace: "team-a", Name: "support-agent-42"},
			want: map[attribute.Key]any{
				AtespaceKey:  "team-a",
				ActorNameKey: "support-agent-42",
			},
		},
		{
			name:     "zero ref still produces both keys",
			actorRef: resources.ActorRef{},
			want: map[attribute.Key]any{
				AtespaceKey:  "",
				ActorNameKey: "",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertAttrs(t, toMap(ActorRefAttributes(tt.actorRef)), tt.want)
		})
	}
}

// TestKeySpellings pins the wire spelling of every key. Renaming one silently
// breaks dashboards, alerts, and the contract between ateapi and atelet, so a
// drift must fail here rather than in production.
func TestKeySpellings(t *testing.T) {
	tests := []struct {
		key  attribute.Key
		want string
	}{
		{AtespaceKey, "ate.atespace"},
		{ActorNameKey, "ate.actor.name"},
		{ActorUIDKey, "ate.actor.uid"},
		{ActorContainerNameKey, "ate.actor.container.name"},
		{ActorExitedContainerNameKey, "ate.actor.exited_container.name"},
		{ProcessExitCodeKey, "process.exit.code"},
		{LogIostreamKey, "log.iostream"},
		{TemplateNameKey, "ate.template.name"},
		{TemplateAtespaceKey, "ate.template.atespace"},
		{ActorVersionKey, "ate.actor.version"},
		{ActorStateKey, "ate.actor.state"},
		{LogPartialKey, "ate.log.partial"},
		{ActorOperationNameKey, "ate.actor.operation.name"},
		{WorkerPoolNamespaceKey, "ate.workerpool.namespace"},
		{WorkerPoolNameKey, "ate.workerpool.name"},
		{WorkerStateKey, "ate.worker.state"},
		{WorkerNameKey, "ate.worker.name"},
		{K8sPodNameKey, "k8s.pod.name"},
		{K8sNodeNameKey, "k8s.node.name"},
		{SandboxClassKey, "ate.sandbox.class"},
		{SnapshotKindKey, "ate.snapshot.kind"},
		{SnapshotFidelityKey, "ate.snapshot.fidelity"},
		{SnapshotPhaseKey, "ate.snapshot.phase"},
		{ImageCacheOutcomeKey, "ate.imagecache.outcome"},
		{ImageProviderOutcomeKey, "ate.imageprovider.outcome"},
		{ImageProviderKey, "ate.imageprovider.provider"},
		{ImageProviderSuspendReasonKey, "ate.imageprovider.suspend.reason"},
		{ImageProviderSuspendResultKey, "ate.imageprovider.suspend.result"},
		{SchedulerOutcomeKey, "ate.scheduler.outcome"},
		{ErrorTypeKey, "error.type"},
		{OTLPRelayKey, "ate.otlp.relay"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if string(tt.key) != tt.want {
				t.Errorf("key = %q, want %q", string(tt.key), tt.want)
			}
		})
	}
}

// TestLogFieldSpellings pins the trace-context field names. These are fixed by
// the OTel spec for non-OTLP log formats, not ours to choose: a collector only
// recognizes them at these exact spellings.
func TestLogFieldSpellings(t *testing.T) {
	tests := []struct {
		got  string
		want string
	}{
		{LogTraceIDField, "trace_id"},
		{LogSpanIDField, "span_id"},
		{LogTraceFlagsField, "trace_flags"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("field = %q, want %q", tt.got, tt.want)
			}
		})
	}
}

func TestActorLogLabels(t *testing.T) {
	const containerName = "counter"

	attribution := resources.ActorAttribution{
		Ref:              resources.ActorRef{Atespace: "team-a", Name: "support-agent-42"},
		UID:              "uid-abc",
		TemplateAtespace: "ate-agents",
		TemplateName:     "support-agent",
	}

	tests := []struct {
		name          string
		attribution   resources.ActorAttribution
		containerName string
		want          map[string]string
	}{
		{
			name:          "container output carries the container name",
			attribution:   attribution,
			containerName: containerName,
			want: map[string]string{
				"ate.atespace":             "team-a",
				"ate.actor.name":           "support-agent-42",
				"ate.actor.uid":            "uid-abc",
				"ate.actor.container.name": containerName,
				"ate.template.atespace":    "ate-agents",
				"ate.template.name":        "support-agent",
			},
		},
		{
			name:          "no container name omits the key rather than emitting it empty",
			attribution:   attribution,
			containerName: "",
			want: map[string]string{
				"ate.atespace":          "team-a",
				"ate.actor.name":        "support-agent-42",
				"ate.actor.uid":         "uid-abc",
				"ate.template.atespace": "ate-agents",
				"ate.template.name":     "support-agent",
			},
		},
		{
			name:          "zero attribution still produces the five identity keys",
			attribution:   resources.ActorAttribution{},
			containerName: "",
			want: map[string]string{
				"ate.atespace":          "",
				"ate.actor.name":        "",
				"ate.actor.uid":         "",
				"ate.template.atespace": "",
				"ate.template.name":     "",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ActorLogLabels(tt.attribution, tt.containerName)
			if len(got) != len(tt.want) {
				t.Errorf("got %d labels, want %d: %v", len(got), len(tt.want), got)
			}
			for k, want := range tt.want {
				if v, ok := got[k]; !ok {
					t.Errorf("missing label %s", k)
				} else if v != want {
					t.Errorf("%s = %q, want %q", k, v, want)
				}
			}
		})
	}
}

func TestActorLogAttrs(t *testing.T) {
	tests := []struct {
		name        string
		attribution resources.ActorAttribution
		want        map[string]string
	}{
		{
			name: "identity reaches a component record under the same keys as the label envelope",
			attribution: resources.ActorAttribution{
				Ref:              resources.ActorRef{Atespace: "team-a", Name: "support-agent-42"},
				UID:              "uid-abc",
				TemplateAtespace: "ate-agents",
				TemplateName:     "support-agent",
			},
			want: map[string]string{
				"ate.atespace":          "team-a",
				"ate.actor.name":        "support-agent-42",
				"ate.actor.uid":         "uid-abc",
				"ate.template.atespace": "ate-agents",
				"ate.template.name":     "support-agent",
			},
		},
		{
			name:        "zero attribution still produces the five identity keys",
			attribution: resources.ActorAttribution{},
			want: map[string]string{
				"ate.atespace":          "",
				"ate.actor.name":        "",
				"ate.actor.uid":         "",
				"ate.template.atespace": "",
				"ate.template.name":     "",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := ActorLogAttrs(tt.attribution)
			if len(got) != len(tt.want) {
				t.Errorf("got %d attrs, want %d: %v", len(got), len(tt.want), got)
			}
			for _, attr := range got {
				want, ok := tt.want[attr.Key]
				if !ok {
					t.Errorf("unexpected attr %s", attr.Key)
					continue
				}
				if v := attr.Value.String(); v != want {
					t.Errorf("%s = %q, want %q", attr.Key, v, want)
				}
			}
		})
	}
}

// TestActorLogAttrsMatchesActorLogLabels is what keeps the two log shapes
// joinable. A component record and an actor's own output describe the same actor,
// so a consumer that filters on ate.actor.uid must find it in both; a key renamed
// on one side only would otherwise split the stream in two silently.
func TestActorLogAttrsMatchesActorLogLabels(t *testing.T) {
	t.Parallel()

	attribution := resources.ActorAttribution{
		Ref:              resources.ActorRef{Atespace: "team-a", Name: "support-agent-42"},
		UID:              "uid-abc",
		TemplateAtespace: "ate-agents",
		TemplateName:     "support-agent",
	}

	// The empty container name is the lifecycle-record form: ActorLogAttrs has no
	// container to name, so that is the shape the two must match on.
	labels := ActorLogLabels(attribution, "")
	attrs := ActorLogAttrs(attribution)

	if len(attrs) != len(labels) {
		t.Fatalf("ActorLogAttrs has %d keys, ActorLogLabels has %d", len(attrs), len(labels))
	}
	for _, attr := range attrs {
		want, ok := labels[attr.Key]
		if !ok {
			t.Errorf("key %s is in ActorLogAttrs and not in ActorLogLabels", attr.Key)
			continue
		}
		if v := attr.Value.String(); v != want {
			t.Errorf("%s = %q as an attr and %q as a label", attr.Key, v, want)
		}
	}
}

// TestMetricLabelValues pins the wire value of every bounded metric-label
// constant. These are the exact strings dashboards and alerts group by, so a
// typo or rename must fail here rather than silently fork a time series in
// production.
func TestMetricLabelValues(t *testing.T) {
	tests := []struct {
		got  string
		want string
	}{
		{WorkerStateIdle, "idle"},
		{WorkerStatePartial, "partial"},
		{WorkerStateAtCapacity, "at_capacity"},
		{WorkerStateUnschedulable, "unschedulable"},

		{OperationCreate, "create"},
		{OperationResume, "resume"},
		{OperationSuspend, "suspend"},
		{OperationDelete, "delete"},
		{OperationRevert, "revert"},
		{OperationUnknown, "unknown"},

		{ImageCacheOutcomeHit, "hit"},
		{ImageCacheOutcomeMiss, "miss"},
		{ImageCacheOutcomeError, "error"},
		{ImageCacheOutcomeCancelled, "cancelled"},
		{ImageCacheOutcomeTimeout, "timeout"},

		{ImageProviderOutcomeSuccess, "success"},
		{ImageProviderOutcomeDeclined, "declined"},
		{ImageProviderOutcomeError, "error"},

		{ImageProviderSuspendReasonDraining, "draining"},
		{ImageProviderSuspendReasonLost, "lost"},
		{ImageProviderSuspendResultAccepted, "accepted"},
		{ImageProviderSuspendResultNotHosted, "not_hosted"},
		{ImageProviderSuspendResultFailed, "failed"},

		{SchedulerOutcomeAssigned, "assigned"},
		{SchedulerOutcomeNoCapacity, "no_capacity"},
		{SchedulerOutcomeError, "error"},

		{SnapshotKindLatest, "latest"},
		{SnapshotKindLocal, "local"},
		{SnapshotKindBoot, "boot"},

		{SnapshotFidelityMemory, "memory"},
		{SnapshotFidelityVolumes, "volumes"},
		{SnapshotFidelityRootfs, "rootfs"},
		{SnapshotFidelityUnknown, "unknown"},

		{SnapshotPhaseVolumeMount, "volume_mount"},
		{SnapshotPhaseManifestFetch, "manifest_fetch"},
		{SnapshotPhaseSandboxAssets, "sandbox_assets"},
		{SnapshotPhaseDownload, "download"},
		{SnapshotPhaseOCIUnpack, "oci_unpack"},
		{SnapshotPhaseWorkerRestore, "worker_restore"},
		{SnapshotPhaseWorkerCheckpoint, "worker_checkpoint"},
		{SnapshotPhasePersist, "persist"},
		{SnapshotPhaseCleanup, "cleanup"},
		{SnapshotPhaseTotal, "total"},

		{SandboxClassUnknown, "unknown"},
		{TemplateUnknown, "unknown"},

		{RouterResumeNone, "none"},
		{RouterResumeTriggered, "triggered"},
		{RouterResumeJoined, "joined"},
		{RouterResumeUnknown, "unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("got %q, want %q", tt.got, tt.want)
			}
		})
	}
}

func TestActorMetricAttributes(t *testing.T) {
	actor := &ateapi.Actor{
		ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "counter-template"},
		Status: &ateapi.ActorStatus{
			WorkerAssignment: &ateapi.WorkerAssignment{
				WorkerNamespace: "ate-workers",
				WorkerPool:      "default-pool",
			},
		},
	}

	t.Run("explicit operation", func(t *testing.T) {
		got := toMap(ActorMetricAttributes(actor, "gvisor", OperationResume))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:    "default",
			TemplateNameKey:        "counter-template",
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "default-pool",
			SandboxClassKey:        "gvisor",
			ActorOperationNameKey:  OperationResume,
		}

		assertAttrs(t, got, want)
	})

	t.Run("default unknown values", func(t *testing.T) {
		got := toMap(ActorMetricAttributes(actor, "gvisor", ""))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:    "default",
			TemplateNameKey:        "counter-template",
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "default-pool",
			SandboxClassKey:        "gvisor",
			ActorOperationNameKey:  OperationUnknown,
		}

		assertAttrs(t, got, want)
	})

	// The class is empty when the actor's worker assignment is already clear or
	// carries no sandbox runtime. Empty is not a permitted value.
	t.Run("empty sandbox class is normalized to unknown", func(t *testing.T) {
		got := toMap(ActorMetricAttributes(actor, "", OperationResume))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:    "default",
			TemplateNameKey:        "counter-template",
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "default-pool",
			SandboxClassKey:        SandboxClassUnknown,
			ActorOperationNameKey:  OperationResume,
		}

		assertAttrs(t, got, want)
	})

	t.Run("out of range operation name is normalized to unknown", func(t *testing.T) {
		got := toMap(ActorMetricAttributes(actor, "gvisor", "invalid_op"))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:    "default",
			TemplateNameKey:        "counter-template",
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "default-pool",
			SandboxClassKey:        "gvisor",
			ActorOperationNameKey:  OperationUnknown,
		}

		assertAttrs(t, got, want)
	})

	t.Run("empty template ref reports empty labels", func(t *testing.T) {
		noTemplate := &ateapi.Actor{
			Status: &ateapi.ActorStatus{
				WorkerAssignment: &ateapi.WorkerAssignment{
					WorkerNamespace: "ate-workers",
					WorkerPool:      "default-pool",
				},
			},
		}
		got := toMap(ActorMetricAttributes(noTemplate, "gvisor", OperationResume))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:    "",
			TemplateNameKey:        "",
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "default-pool",
			SandboxClassKey:        "gvisor",
			ActorOperationNameKey:  OperationResume,
		}

		assertAttrs(t, got, want)
	})

	// An actor that crashed before it reached a worker has no pool. Reporting
	// one key of the pair, or an empty-string name, would put that crash in a
	// series that looks like a real pool.
	t.Run("unassigned actor omits both pool keys", func(t *testing.T) {
		unassigned := &ateapi.Actor{
			ActorTemplate: &ateapi.ObjectRef{Atespace: "default", Name: "counter-template"},
		}
		got := toMap(ActorMetricAttributes(unassigned, "gvisor", OperationCreate))
		want := map[attribute.Key]any{
			TemplateAtespaceKey:   "default",
			TemplateNameKey:       "counter-template",
			SandboxClassKey:       "gvisor",
			ActorOperationNameKey: OperationCreate,
		}

		assertAttrs(t, got, want)
	})
}

// TestWorkerPoolAttributes pins the both-or-neither rule. A WorkerPool is
// namespaced, so a name on its own merges same-named pools from different
// namespaces and cannot join against the instruments that carry the pair.
func TestWorkerPoolAttributes(t *testing.T) {
	t.Run("known pool returns the pair", func(t *testing.T) {
		got := toMap(WorkerPoolAttributes("ate-workers", "pool-a"))
		want := map[attribute.Key]any{
			WorkerPoolNamespaceKey: "ate-workers",
			WorkerPoolNameKey:      "pool-a",
		}

		assertAttrs(t, got, want)
	})

	t.Run("unknown pool returns neither key", func(t *testing.T) {
		for _, namespace := range []string{"", "ate-workers"} {
			if got := WorkerPoolAttributes(namespace, ""); len(got) != 0 {
				t.Errorf("WorkerPoolAttributes(%q, \"\") = %v, want no attributes", namespace, got)
			}
		}
	})

	// The reverse of the case this helper exists for: a name without a namespace
	// half-identifies the pool, which joins to nothing on the paired instruments.
	t.Run("name without a namespace returns neither key", func(t *testing.T) {
		if got := WorkerPoolAttributes("", "pool-a"); len(got) != 0 {
			t.Errorf("WorkerPoolAttributes(\"\", \"pool-a\") = %v, want no attributes", got)
		}
	})
}

func TestWorkerMetricAttributes(t *testing.T) {
	const (
		name = "0b6c1f6e-6d0a-4c43-9a43-8f4a2b0e7d11"
		pod  = "pool-a-7c9d8"
		node = "node-1"
	)
	tests := []struct {
		name    string
		classes []*ateapi.WorkerSandboxClass
		want    string
	}{
		{"registered worker", []*ateapi.WorkerSandboxClass{{SandboxClass: "gvisor"}}, "gvisor"},
		// Cleared when a new worker process registers, until it reports again.
		{"class not reported yet", nil, SandboxClassUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := &ateapi.Worker{
				Metadata:        &ateapi.ResourceMetadata{Name: name},
				WorkerNamespace: "ate-workers",
				WorkerPool:      "pool-a",
				WorkerPod:       pod,
				NodeName:        node,
				Status:          &ateapi.WorkerStatus{SandboxClasses: tt.classes},
			}
			assertAttrs(t, toMap(WorkerMetricAttributes(w)), map[attribute.Key]any{
				WorkerNameKey:          name,
				K8sPodNameKey:          pod,
				K8sNodeNameKey:         node,
				WorkerPoolNamespaceKey: "ate-workers",
				WorkerPoolNameKey:      "pool-a",
				SandboxClassKey:        tt.want,
			})
		})
	}
}

// TestSnapshotFidelityValue pins the enum-to-label mapping ateapi and atelet share.
// An unmapped enum value must report unknown rather than its stringified form,
// which would let a wire value widen the label set.
func TestSnapshotFidelityValue(t *testing.T) {
	tests := []struct {
		name  string
		scope ateletpb.SnapshotFidelity
		want  string
	}{
		{name: "memory", scope: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, want: SnapshotFidelityMemory},
		{name: "volumes", scope: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, want: SnapshotFidelityVolumes},
		{name: "rootfs", scope: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, want: SnapshotFidelityRootfs},
		{name: "unspecified", scope: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, want: SnapshotFidelityUnknown},
		{name: "value outside the enum", scope: ateletpb.SnapshotFidelity(9999), want: SnapshotFidelityUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := SnapshotFidelityValue(tt.scope); got != tt.want {
				t.Errorf("SnapshotFidelityValue(%v) = %q, want %q", tt.scope, got, tt.want)
			}
		})
	}
}

// TestActorStateValues pins the spelling of every state a record can report.
func TestActorStateValues(t *testing.T) {
	tests := []struct {
		got  string
		want string
	}{
		{ActorStateResuming, "resuming"},
		{ActorStateRunning, "running"},
		{ActorStateSuspending, "suspending"},
		{ActorStateSuspended, "suspended"},
		{ActorStateCrashed, "crashed"},
		{ActorStateDeleting, "deleting"},
		{ActorStateDeleted, "deleted"},
		{ActorStateUnknown, "unknown"},
	}
	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("got %q, want %q", tt.got, tt.want)
			}
		})
	}
}

// TestActorStateValue pins the mapping producers read the state through, so a
// record reports the state the store holds rather than one named by hand.
func TestActorStateValue(t *testing.T) {
	tests := []struct {
		name  string
		state ateapi.ActorState
		want  string
	}{
		{name: "resuming", state: ateapi.ActorState_ACTOR_STATE_RESUMING, want: ActorStateResuming},
		{name: "running", state: ateapi.ActorState_ACTOR_STATE_RUNNING, want: ActorStateRunning},
		{name: "suspending", state: ateapi.ActorState_ACTOR_STATE_SUSPENDING, want: ActorStateSuspending},
		{name: "suspended", state: ateapi.ActorState_ACTOR_STATE_SUSPENDED, want: ActorStateSuspended},
		{name: "crashed", state: ateapi.ActorState_ACTOR_STATE_CRASHED, want: ActorStateCrashed},
		{name: "deleting", state: ateapi.ActorState_ACTOR_STATE_DELETING, want: ActorStateDeleting},
		{name: "reverting", state: ateapi.ActorState_ACTOR_STATE_REVERTING, want: ActorStateReverting},
		{name: "unspecified", state: ateapi.ActorState_ACTOR_STATE_UNSPECIFIED, want: ActorStateUnknown},
		{name: "value outside the enum", state: ateapi.ActorState(9999), want: ActorStateUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := ActorStateValue(tt.state); got != tt.want {
				t.Errorf("ActorStateValue(%v) = %q, want %q", tt.state, got, tt.want)
			}
		})
	}
}

// TestActorStateValuesMirrorActorState holds the log vocabulary to the control
// plane's state machine. A state added to the enum without a value here would
// leave the stream unable to name the state an actor is in.
//
// ActorStateDeleted is excluded on purpose: the actor row is gone by the time it
// is reported, so no enum value can stand for it. A second such value has to be
// added to this list deliberately.
func TestActorStateValuesMirrorActorState(t *testing.T) {
	// deleted has no enum value because the row is gone; unknown is the
	// mapper's fallback for UNSPECIFIED and anything off the enum.
	noEnumCounterpart := map[string]bool{ActorStateDeleted: true, ActorStateUnknown: true}

	got := map[string]bool{
		ActorStateResuming:   true,
		ActorStateRunning:    true,
		ActorStateSuspending: true,
		ActorStateSuspended:  true,
		ActorStateCrashed:    true,
		ActorStateDeleting:   true,
		ActorStateReverting:  true,
		ActorStateDeleted:    true,
		ActorStateUnknown:    true,
	}

	want := map[string]bool{}
	for value, name := range ateapi.ActorState_name {
		if ateapi.ActorState(value) == ateapi.ActorState_ACTOR_STATE_UNSPECIFIED {
			continue
		}
		want[strings.ToLower(strings.TrimPrefix(name, "ACTOR_STATE_"))] = true
	}

	for state := range want {
		if !got[state] {
			t.Errorf("ateapi.ActorState has %q with no ateattr constant", state)
		}
	}
	for state := range got {
		if !want[state] && !noEnumCounterpart[state] {
			t.Errorf("ateattr has state %q that ateapi.ActorState does not", state)
		}
	}
}

// TestNormalizeSandboxClass covers the cardinality guard: atelet reads the class
// out of a snapshot manifest nothing validates, so anything unrecognized has to
// collapse onto a single value.
func TestNormalizeSandboxClass(t *testing.T) {
	tests := []struct {
		name  string
		class string
		want  string
	}{
		{name: "gvisor", class: string(atev1.SandboxClassGvisor), want: string(atev1.SandboxClassGvisor)},
		{name: "microvm", class: string(atev1.SandboxClassMicroVM), want: string(atev1.SandboxClassMicroVM)},
		{name: "empty", class: "", want: SandboxClassUnknown},
		{name: "unknown runtime", class: "kvm", want: SandboxClassUnknown},
		{name: "casing is not normalized away", class: "GVISOR", want: SandboxClassUnknown},
		{name: "attacker-controlled manifest value", class: "gvisor\";evil=\"1", want: SandboxClassUnknown},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NormalizeSandboxClass(tt.class); got != tt.want {
				t.Errorf("NormalizeSandboxClass(%q) = %q, want %q", tt.class, got, tt.want)
			}
		})
	}
}

func TestNormalizeOperationName(t *testing.T) {
	tests := []struct {
		op   string
		want string
	}{
		{OperationCreate, OperationCreate},
		{OperationResume, OperationResume},
		{OperationSuspend, OperationSuspend},
		{"pause", OperationUnknown},
		{OperationDelete, OperationDelete},
		{OperationRevert, OperationRevert},
		{"", OperationUnknown},
		{"invalid", OperationUnknown},
		{"crash", OperationUnknown},
	}
	for _, tt := range tests {
		if got := NormalizeOperationName(tt.op); got != tt.want {
			t.Errorf("NormalizeOperationName(%q) = %q, want %q", tt.op, got, tt.want)
		}
	}
}

func TestActorRefLogAttrs(t *testing.T) {
	attrs := ActorRefLogAttrs(resources.ActorRef{Atespace: "space-1", Name: "actor-1"})

	got := make(map[string]string, len(attrs))
	for _, a := range attrs {
		got[a.Key] = a.Value.String()
	}
	want := map[string]string{
		string(AtespaceKey):  "space-1",
		string(ActorNameKey): "actor-1",
	}
	if !maps.Equal(got, want) {
		t.Errorf("ActorRefLogAttrs() = %v, want %v", got, want)
	}
}

func TestNormalizeTemplateDimension(t *testing.T) {
	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "empty falls back to unknown", in: "", want: TemplateUnknown},
		{name: "template name preserved", in: "counter", want: "counter"},
		{name: "atespace preserved", in: "ate-demo", want: "ate-demo"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := NormalizeTemplateDimension(tt.in); got != tt.want {
				t.Errorf("NormalizeTemplateDimension(%q) = %q, want %q", tt.in, got, tt.want)
			}
		})
	}
}
