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

package apivalidation

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/preview"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestValidateCreateActorRequest(t *testing.T) {
	// This test verifies validation of user input for creation.  Since status
	// is scrubbed on input, we don't need to test the status field here, other
	// than that it is optional. TestValidateActorUpdate covers status
	// validation and updates.
	validReq := func(actor *ateapi.Actor, mods ...func(actor *ateapi.CreateActorRequest)) *ateapi.CreateActorRequest {
		req := &ateapi.CreateActorRequest{
			Actor: actor,
		}
		for _, m := range mods {
			m(req)
		}
		return req
	}
	withStatus := withActorStatus
	withMetadata := withActorMetadata
	withActorTemplate := withActorActorTemplate
	withSourceTag := withActorSourceTag
	withWorkerSelector := withActorWorkerSelector

	tests := []struct {
		name string
		req  *ateapi.CreateActorRequest
		want field.ErrorList
	}{{
		"valid",
		validReq(validActor()),
		nil,
	}, {
		"valid with status",
		validReq(validActor(withStatus())),
		nil, // ignored on input
	}, {
		"missing actor",
		&ateapi.CreateActorRequest{Actor: nil},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.metadata",
		validReq(validActor(func(a *ateapi.Actor) { a.Metadata = nil })),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata"), "")},
	}, {
		"missing actor.metadata.atespace",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "" }))),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata", "atespace"), "")},
	}, {
		"invalid actor.metadata.atespace",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "NS1" }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.metadata.name",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "" }))),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata", "name"), "")},
	}, {
		"invalid actor.metadata.name",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "ID1" }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"valid actor.actor_template",
		validReq(validActor(withActorTemplate("as", "tmpl"))),
		nil,
	}, {
		"missing actor.actor_template",
		validReq(validActor(func(a *ateapi.Actor) { a.ActorTemplate = nil })),
		field.ErrorList{field.Required(field.NewPath("actor", "actor_template"), "")},
	}, {
		"missing actor.actor_template.atespace",
		validReq(validActor(withActorTemplate("", "tmpl"))),
		field.ErrorList{field.Required(field.NewPath("actor", "actor_template", "atespace"), "")},
	}, {
		"invalid actor.actor_template.atespace",
		validReq(validActor(withActorTemplate("invalid value", "tmpl"))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "actor_template", "atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.actor_template.name",
		validReq(validActor(withActorTemplate("as", ""))),
		field.ErrorList{field.Required(field.NewPath("actor", "actor_template", "name"), "")},
	}, {
		"invalid actor.actor_template.name",
		validReq(validActor(withActorTemplate("as", "invalid value"))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "actor_template", "name"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"valid worker_selector",
		validReq(validActor(withWorkerSelector(map[string]string{"tier": "1"}))),
		nil,
	}, {
		"worker_selector with nil match_labels",
		validReq(validActor(func(a *ateapi.Actor) { a.WorkerSelector = &ateapi.Selector{} })),
		field.ErrorList{field.Invalid(field.NewPath("actor", "worker_selector"), nil, "one of").WithOrigin("union")},
	}, {
		"worker_selector with empty match_labels",
		validReq(validActor(withWorkerSelector(map[string]string{}))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "worker_selector"), nil, "one of").WithOrigin("union")},
	}, {
		"worker_selector with exactly max match_labels",
		validReq(validActor(withWorkerSelector(selectorLabelsOfSize(10)))),
		nil,
	}, {
		"too many worker_selector.match_labels",
		validReq(validActor(withWorkerSelector(selectorLabelsOfSize(11)))),
		field.ErrorList{field.TooMany(field.NewPath("actor", "worker_selector", "match_labels"), 11, 10).WithOrigin("maxProperties")},
	}, {
		"invalid worker_selector label key",
		validReq(validActor(withWorkerSelector(map[string]string{"bad key!": "1"}))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "worker_selector", "match_labels"), "bad key!", "").WithOrigin("format=k8s-label-key")},
	}, {
		"invalid worker_selector label value",
		validReq(validActor(withWorkerSelector(map[string]string{"tier": "not valid!"}))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "worker_selector", "match_labels").Key("tier"), "not valid!", "").WithOrigin("format=k8s-label-value")},
	}, {
		"valid actor.source_tag",
		validReq(validActor(withSourceTag("as", "tag"))),
		nil,
	}, {
		"missing actor.source_tag.atespace",
		validReq(validActor(withSourceTag("", "tag"))),
		field.ErrorList{field.Required(field.NewPath("actor", "source_tag", "atespace"), "")},
	}, {
		"invalid actor.source_tag.atespace",
		validReq(validActor(withSourceTag("invalid value", "tag"))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "source_tag", "atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.source_tag.name",
		validReq(validActor(withSourceTag("as", ""))),
		field.ErrorList{field.Required(field.NewPath("actor", "source_tag", "name"), "")},
	}, {
		"invalid actor.source_tag.name",
		validReq(validActor(withSourceTag("as", "invalid value"))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "source_tag", "name"), nil, "").WithOrigin("format=k8s-short-name")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateCreateActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateActorUpdate(t *testing.T) {
	// This test validates input and output fields, including status.  It also
	// tests updates to all fields.  This is where the majority of validation
	// test cases should live.
	validInput := validActor
	withStatus := withActorStatus
	validOutput := func(mods ...func(*ateapi.Actor)) *ateapi.Actor {
		allMods := []func(*ateapi.Actor){withStatus()} // this needs to go first
		allMods = append(allMods, mods...)
		a := validActor(allMods...)
		return a
	}
	withMetadata := withActorMetadata
	withWorkerSelector := withActorWorkerSelector
	withActorTemplate := withActorActorTemplate
	withSourceTag := withActorSourceTag
	withWorkerAssignment := withActorWorkerAssignment

	tests := []struct {
		name   string
		oldVal *ateapi.Actor
		newVal *ateapi.Actor
		// want is the result with no preview gates enabled.
		want field.ErrorList
		// wantWithPreview maps a --preview value to the result with those
		// gates enabled.
		wantWithPreview map[string]field.ErrorList
	}{{
		name:   "valid",
		oldVal: validInput(),
		newVal: validOutput(),
	}, {
		name:   "missing actor.metadata",
		oldVal: validInput(),
		newVal: validOutput(func(a *ateapi.Actor) { a.Metadata = nil }),
		want:   field.ErrorList{field.Required(field.NewPath("metadata"), "")},
	}, {
		name:   "missing actor.metadata.atespace",
		oldVal: validInput(),
		newVal: validOutput(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "" })),
		want: field.ErrorList{
			field.Required(field.NewPath("metadata", "atespace"), ""),
			field.Invalid(field.NewPath("metadata", "atespace"), nil, "").WithOrigin("immutable"),
		},
	}, {
		name:   "invalid actor.metadata.atespace",
		oldVal: validInput(),
		newVal: validOutput(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "invalid value" })),
		want:   field.ErrorList{field.Invalid(field.NewPath("metadata", "atespace"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "missing actor.metadata.name",
		oldVal: validInput(),
		newVal: validOutput(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "" })),
		want: field.ErrorList{
			field.Required(field.NewPath("metadata", "name"), ""),
			field.Invalid(field.NewPath("metadata", "name"), nil, "").WithOrigin("immutable"),
		},
	}, {
		name:   "invalid actor.metadata.name",
		oldVal: validInput(),
		newVal: validOutput(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "invalid value" })),
		want:   field.ErrorList{field.Invalid(field.NewPath("metadata", "name"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "change actor.actor_template is allowed",
		oldVal: validInput(withActorTemplate("as1", "nm1")),
		newVal: validOutput(withActorTemplate("as2", "nm2")),
	}, {
		name:   "clear actor.actor_template",
		oldVal: validInput(withActorTemplate("as", "nm")),
		newVal: validOutput(func(a *ateapi.Actor) { a.ActorTemplate = nil }),
		want:   field.ErrorList{field.Required(field.NewPath("actor_template"), "")},
	}, {
		name:   "add actor.source_tag",
		oldVal: validInput(),
		newVal: validOutput(withSourceTag("as", "nm")),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "clear actor.source_tag",
		oldVal: validInput(withSourceTag("as", "nm")),
		newVal: validOutput(func(a *ateapi.Actor) { a.SourceTag = nil }),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "change actor.source_tag",
		oldVal: validInput(withSourceTag("as1", "nm1")),
		newVal: validOutput(withSourceTag("as2", "nm2")),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "set valid worker_selector",
		oldVal: validInput(),
		newVal: validOutput(withWorkerSelector(map[string]string{"tier": "1"})),
	}, {
		name:   "clear worker_selector",
		oldVal: validInput(withWorkerSelector(map[string]string{"tier": "1"})),
		newVal: validOutput(),
	}, {
		name:   "modify worker_selector",
		oldVal: validInput(withWorkerSelector(map[string]string{"tier": "1"})),
		newVal: validOutput(withWorkerSelector(map[string]string{"tier": "2"})),
	}, {
		name:   "invalid worker_selector with nil match_labels",
		oldVal: validInput(),
		newVal: validOutput(func(a *ateapi.Actor) { a.WorkerSelector = &ateapi.Selector{} }),
		want:   field.ErrorList{field.Invalid(field.NewPath("worker_selector"), nil, "one of").WithOrigin("union")},
	}, {
		name:   "invalid worker_selector label key",
		oldVal: validInput(),
		newVal: validOutput(withWorkerSelector(map[string]string{"bad key": "2"})),
		want:   field.ErrorList{field.Invalid(field.NewPath("worker_selector", "match_labels"), nil, "").WithOrigin("format=k8s-label-key")},
	}, {
		name:   "invalid worker_selector label value",
		oldVal: validInput(),
		newVal: validOutput(withWorkerSelector(map[string]string{"tier": "bad value"})),
		want:   field.ErrorList{field.Invalid(field.NewPath("worker_selector", "match_labels").Key("tier"), nil, "").WithOrigin("format=k8s-label-value")},
	}, {
		name:   "too many worker_selector.match_labels",
		oldVal: validInput(),
		newVal: validOutput(withWorkerSelector(selectorLabelsOfSize(11))),
		want:   field.ErrorList{field.TooMany(field.NewPath("worker_selector", "match_labels"), 11, 10).WithOrigin("maxProperties")},
	}, {
		name:   "add actor.source_tag",
		oldVal: validInput(),
		newVal: validOutput(withSourceTag("as", "nm")),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "clear actor.source_tag",
		oldVal: validInput(withSourceTag("as", "nm")),
		newVal: validOutput(func(a *ateapi.Actor) { a.SourceTag = nil }),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "change actor.source_tag",
		oldVal: validInput(withSourceTag("as1", "nm1")),
		newVal: validOutput(withSourceTag("as2", "nm2")),
		want:   field.ErrorList{field.Invalid(field.NewPath("source_tag"), nil, "").WithOrigin("immutable")},
	}, {
		name:   "unspecified actor.status",
		oldVal: validInput(withStatus()),
		newVal: validOutput(func(a *ateapi.Actor) { a.Status = nil }),
		want:   field.ErrorList{field.Required(field.NewPath("status"), "")},
	}, {
		name:   "unspecified actor.status.state",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = 0 })),
		want:   field.ErrorList{field.Required(field.NewPath("status", "state"), "")},
	}, {
		name:   "change actor.status.state",
		oldVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = ateapi.ActorState_ACTOR_STATE_RUNNING })),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = ateapi.ActorState_ACTOR_STATE_CRASHED })),
	}, {
		name:   "negative actor.status.state",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = -1 })),
		want:   field.ErrorList{field.Invalid(field.NewPath("status", "state"), nil, "").WithOrigin("minimum")},
	}, {
		name:   "just out of bounds actor.status.state",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = 10 })),
		want:   field.ErrorList{field.Invalid(field.NewPath("status", "state"), nil, "").WithOrigin("maximum")},
	}, {
		name:   "invalid actor.status.state",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.State = 1234567890 })),
		want:   field.ErrorList{field.Invalid(field.NewPath("status", "state"), nil, "").WithOrigin("maximum")},
	}, {
		name:   "set valid actor.status.worker_assignment, IPv4",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) { wa.WorkerPodIps = []string{"1.2.3.4"} }))),
	}, {
		name:   "set valid actor.status.worker_assignment, IPv6",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) { wa.WorkerPodIps = []string{"1234::5678"} }))),
	}, {
		name:   "set valid actor.status.worker_assignment, dual-stack",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerPodIps = []string{"1234::5678", "1.2.3.4"}
		}))),
	}, {
		name:   "invalid actor.status.worker_assignment.worker_pod_ips: two IPv6",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerPodIps = []string{"1234::5678", "1234::9"}
		}))),
		want: field.ErrorList{
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod_ips").Index(1), nil, ""),
		},
	}, {
		name:   "invalid actor.status.worker_assignment.worker_pod_ips: too many",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerPodIps = []string{"1.2.3.4", "1234::5678", "1.2.3.5"}
		}))),
		want: field.ErrorList{
			field.TooMany(field.NewPath("status", "worker_assignment", "worker_pod_ips"), 3, 2).WithOrigin("maxItems"),
		},
	}, {
		name:   "set valid actor.status.worker_assignment.worker_spiffe_id",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerSpiffeId = "spiffe://cluster.local/ns/ns/sa/ateworker"
		}))),
	}, {
		name:   "invalid actor.status.worker_assignment.worker_spiffe_id",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerSpiffeId = "ns/ns/sa/ateworker"
		}))),
		want: field.ErrorList{
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_spiffe_id"), nil, ""),
		},
	}, {
		name:   "set valid actor.status.worker_assignment.sandbox_runtime",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.SandboxRuntime = &ateapi.ActorSandboxRuntime{
				SandboxClass: "gvisor",
				Version:      &ateapi.VersionedSandboxCompat{SchemaVersion: "v1", Attributes: []*ateapi.AttributeEntry{{Key: "architecture", Value: "amd64"}}},
			}
		}))),
	}, {
		name:   "invalid actor.status.worker_assignment.sandbox_runtime.sandbox_class",
		oldVal: validInput(withStatus()),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.SandboxRuntime = &ateapi.ActorSandboxRuntime{
				SandboxClass: "plain",
				Version:      &ateapi.VersionedSandboxCompat{SchemaVersion: "v1", Attributes: []*ateapi.AttributeEntry{{Key: "architecture", Value: "amd64"}}},
			}
		}))),
		want: field.ErrorList{
			field.NotSupported[string](field.NewPath("status", "worker_assignment", "sandbox_runtime", "sandbox_class"), nil, nil),
		},
	}, {
		name:   "clear actor.status.worker_assignment",
		oldVal: validInput(withStatus(withWorkerAssignment())),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.WorkerAssignment = nil })),
	}, {
		name:   "modify actor.status.worker_assignment identity",
		oldVal: validInput(withStatus(withWorkerAssignment())),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) { wa.WorkerPod = "pod2" }))),
		want:   field.ErrorList{field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod"), nil, "").WithOrigin("update")},
	}, {
		name:   "modify actor.status.worker_assignment worker process",
		oldVal: validInput(withStatus(withWorkerAssignment())),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.WorkerEpoch = 2
			wa.WorkerPodIps = []string{"10.9.8.7"}
		}))),
	}, {
		name:   "empty actor.status.worker_assignment",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) { s.WorkerAssignment = &ateapi.WorkerAssignment{} })),
		want: field.ErrorList{
			field.Required(field.NewPath("status", "worker_assignment", "worker"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "worker_namespace"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "worker_pool"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "worker_pod"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "worker_pod_uid"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "worker_pod_ips"), ""),
			field.Required(field.NewPath("status", "worker_assignment", "node_name"), ""),
		},
	}, {
		name:   "invalid actor.status.worker_assignment",
		oldVal: validInput(),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) {
			wa.Worker = &ateapi.ObjectRef{Atespace: "not-allowed", Name: "bad value"}
			wa.WorkerNamespace = "invalid namespace"
			wa.WorkerPool = "invalid pool"
			wa.WorkerPod = "invalid pod"
			wa.WorkerPodUid = "invalid UUID"
			wa.WorkerPodIps = []string{"invalid IP"}
			wa.NodeName = "invalid node"
		}))),
		want: field.ErrorList{
			field.Forbidden(field.NewPath("status", "worker_assignment", "worker", "atespace"), ""),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker", "name"), nil, "").WithOrigin("format=k8s-short-name"),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_namespace"), nil, "").WithOrigin("format=k8s-short-name"),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pool"), nil, "").WithOrigin("format=k8s-long-name"),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod"), nil, "").WithOrigin("format=k8s-long-name"),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod_uid"), nil, "").WithOrigin("format=k8s-uuid"),
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod_ips").Index(0), nil, "").WithOrigin("format=ip-strict"),
			field.Invalid(field.NewPath("status", "worker_assignment", "node_name"), nil, "").WithOrigin("format=k8s-long-name"),
		},
	}, {
		// because we have manual IP format validation, let's be sure
		name:   "invalid actor.status.worker_assignment.worker_pod_ips: leading 0s",
		oldVal: validInput(),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) { wa.WorkerPodIps = []string{"001.002.003.004"} }))),
		want: field.ErrorList{
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod_ips").Index(0), nil, "").WithOrigin("format=ip-strict"),
		},
	}, {
		// because we have manual IP format validation, let's be sure
		name:   "invalid actor.status.worker_assignment.worker_pod_ips: non-canonical",
		oldVal: validInput(),
		newVal: validOutput(withStatus(withWorkerAssignment(func(wa *ateapi.WorkerAssignment) { wa.WorkerPodIps = []string{"0012::0034"} }))),
		want: field.ErrorList{
			field.Invalid(field.NewPath("status", "worker_assignment", "worker_pod_ips").Index(0), nil, "").WithOrigin("format=ip-strict"),
		},
	}, {
		name:   "valid actor.status.assigned_node",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.AssignedNode = "node-1"
		})),
	}, {
		name:   "invalid actor.status.assigned_node",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.AssignedNode = "NOT A NODE"
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "assigned_node"), nil, "").WithOrigin("format=k8s-long-name")},
	}, {
		name:   "valid actor.status.last_assigned_generation",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 1
		})),
	}, {
		name: "increasing actor.status.last_assigned_generation",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 2
		})),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 3
		})),
	}, {
		name: "unchanged actor.status.last_assigned_generation",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 3
		})),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 3
		})),
	}, {
		name: "decreasing actor.status.last_assigned_generation",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 3
		})),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 1
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "last_assigned_generation"), nil, "").WithOrigin("monotonic")},
	}, {
		name: "unsetting actor.status.last_assigned_generation",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 3
		})),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = 0
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "last_assigned_generation"), nil, "").WithOrigin("update")},
	}, {
		name:   "negative actor.status.last_assigned_generation",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.LastAssignedGeneration = -1
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "last_assigned_generation"), nil, "").WithOrigin("minimum")},
	}, {
		name:   "valid actor.status.snapshots with durable object snapshot",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot()}
		})),
	}, {
		name:   "valid actor.status.snapshots actor_template_uid",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.ActorTemplateUid = "01234567-89ab-cdef-0123-456789abcdef"
			})}
		})),
	}, {
		// Each suspend restamps the UID of the template the snapshot was captured under.
		name: "changing actor.status.snapshots.actor_template_uid is allowed",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.ActorTemplateUid = "01234567-89ab-cdef-0123-456789abcdef"
			})}
		})),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.ActorTemplateUid = "fedcba98-7654-3210-fedc-ba9876543210"
			})}
		})),
	}, {
		name:   "invalid actor.status.snapshots.actor_template_uid",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.ActorTemplateUid = "not-a-uuid"
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("actor_template_uid"), nil, "").WithOrigin("format=k8s-uuid")},
	}, {
		name:   "valid actor.status.snapshots uuid and locality",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Uuid = "snap-1"
				snap.Locality = "node-1"
			})}
		})),
	}, {
		name:   "missing actor.status.snapshots.uuid",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Uuid = ""
			})}
		})),
		want: field.ErrorList{field.Required(field.NewPath("status", "snapshots").Index(0).Child("uuid"), "")},
	}, {
		name:   "invalid actor.status.snapshots.uuid",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Uuid = "SNAP 1"
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("uuid"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		name:   "invalid actor.status.snapshots.locality",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Locality = "NODE 1"
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("locality"), nil, "").WithOrigin("format=k8s-long-name")},
	}, {
		name:   "duplicate actor.status.snapshots generation",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{
				validSnapshot(func(snap *ateapi.Snapshot) { snap.Generation = 1 }),
				validSnapshot(func(snap *ateapi.Snapshot) { snap.Generation = 1 }),
			}
		})),
		want: field.ErrorList{field.Duplicate(field.NewPath("status", "snapshots").Index(1), nil)},
	}, {
		name:   "valid actor.status.snapshots.fidelity",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
			})}
		})),
	}, {
		name:   "missing actor.status.snapshots.fidelity",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Fidelity = ateapi.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED
			})}
		})),
		want: field.ErrorList{field.Required(field.NewPath("status", "snapshots").Index(0).Child("fidelity"), "")},
	}, {
		name:   "negative actor.status.snapshots.fidelity",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Fidelity = ateapi.SnapshotFidelity(-1)
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("fidelity"), nil, "").WithOrigin("minimum")},
	}, {
		name:   "invalid actor.status.snapshots.fidelity",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Fidelity = ateapi.SnapshotFidelity(4)
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("fidelity"), nil, "").WithOrigin("maximum")},
	}, {
		name:   "valid actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"erofs-v1", "block-vol-v2"}}
			})}
		})),
	}, {
		name:   "empty actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{}
			})}
		})),
	}, {
		name:   "duplicate actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"erofs-v1", "erofs-v1"}}
			})}
		})),
		want: field.ErrorList{field.Duplicate(field.NewPath("status", "snapshots").Index(0).Child("capabilities", "required").Index(1), nil)},
	}, {
		name:   "too many actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{Required: capabilityTokens(65)}
			})}
		})),
		want: field.ErrorList{field.TooMany(field.NewPath("status", "snapshots").Index(0).Child("capabilities", "required"), 65, 64).WithOrigin("maxItems")},
	}, {
		name:   "empty token in actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{""}}
			})}
		})),
		want: field.ErrorList{
			field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("capabilities", "required").Index(0), nil, "").WithOrigin("format=k8s-short-name"),
		},
	}, {
		name:   "invalid token in actor.status.snapshots.capabilities",
		oldVal: validInput(),
		newVal: validOutput(withStatus(func(s *ateapi.ActorStatus) {
			s.Snapshots = []*ateapi.Snapshot{validSnapshot(func(snap *ateapi.Snapshot) {
				snap.Capabilities = &ateapi.SnapshotCapabilities{Required: []string{"Bad_Cap"}}
			})}
		})),
		want: field.ErrorList{field.Invalid(field.NewPath("status", "snapshots").Index(0).Child("capabilities", "required").Index(0), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		// Status is written by the server, so it is not preview-gated: the
		// volume cases below expect the same result with and without preview.
		name:            "no volumes",
		oldVal:          validActor(withActorStatus()),
		newVal:          validActor(withActorStatus()),
		want:            nil,
		wantWithPreview: map[string]field.ErrorList{"ALL": nil},
	}, {
		// Set-once fields permit the nil->set transition, so a volume added
		// in an update validates like one added at creation.
		name:   "adding a volume",
		oldVal: validActor(withActorStatus()),
		newVal: validActor(withActorStatus(func(s *ateapi.ActorStatus) {
			s.ExternalVolumes = []*ateapi.ActorExternalVolume{{Name: "vol-a"}}
		})),
		want:            nil,
		wantWithPreview: map[string]field.ErrorList{"ALL": nil},
	}, {
		name:   "adding a volume to an actor with no status",
		oldVal: validActor(),
		newVal: validActor(withActorStatus(func(s *ateapi.ActorStatus) {
			s.ExternalVolumes = []*ateapi.ActorExternalVolume{{Name: "vol-a"}}
		})),
		want:            nil,
		wantWithPreview: map[string]field.ErrorList{"ALL": nil},
	}, {
		name: "recording transition on an existing volume",
		oldVal: validInput(withStatus(func(s *ateapi.ActorStatus) {
			s.ExternalVolumes = []*ateapi.ActorExternalVolume{{Name: "vol-a"}}
		})),
		newVal: validActor(withActorStatus(func(s *ateapi.ActorStatus) {
			s.ExternalVolumes = []*ateapi.ActorExternalVolume{{
				Name:           "vol-a",
				ExternalVolume: &ateapi.ObjectRef{Atespace: "team-a", Name: "vol-a-8ba9b6ee2e1a4c0f"},
			}}
		})),
		want:            nil,
		wantWithPreview: map[string]field.ErrorList{"ALL": nil},
	}, {
		name:   "duplicate external_volumes volume_name",
		oldVal: validActor(withActorStatus()),
		newVal: validActor(withActorStatus(func(s *ateapi.ActorStatus) {
			s.ExternalVolumes = []*ateapi.ActorExternalVolume{
				{Name: "vol-a"},
				{Name: "vol-a"},
			}
		})),
		want: field.ErrorList{field.Duplicate(field.NewPath("status", "external_volumes").Index(1), nil)},
		wantWithPreview: map[string]field.ErrorList{
			"ALL": {field.Duplicate(field.NewPath("status", "external_volumes").Index(1), nil)},
		},
	}, {
		name:   "too many external_volumes",
		oldVal: validActor(withActorStatus()),
		newVal: validActor(withActorStatus(func(s *ateapi.ActorStatus) {
			vols := make([]*ateapi.ActorExternalVolume, 33)
			for i := range vols {
				vols[i] = &ateapi.ActorExternalVolume{Name: fmt.Sprintf("vol-%d", i)}
			}
			s.ExternalVolumes = vols
		})),
		want: field.ErrorList{field.TooMany(field.NewPath("status", "external_volumes"), 33, 32).WithOrigin("maxItems")},
		wantWithPreview: map[string]field.ErrorList{
			"ALL": {field.TooMany(field.NewPath("status", "external_volumes"), 33, 32).WithOrigin("maxItems")},
		},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidate(t, func(gates *preview.Gates) field.ErrorList {
				return ValidateActorUpdate(context.Background(), gates, nil, tt.newVal, tt.oldVal, true)
			}, tt.want, tt.wantWithPreview)
		})
	}
}

func TestValidateGetActorRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.GetActorRequest
		want field.ErrorList
	}{{
		"valid",
		&ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"}},
		nil,
	}, {
		"missing actor",
		&ateapi.GetActorRequest{},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.atespace",
		&ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Name: "id1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "atespace"), "")},
	}, {
		"invalid actor.atespace",
		&ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: "NS1", Name: "id1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "atespace"), "NS1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.name",
		&ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "name"), "")},
	}, {
		"invalid actor.name",
		&ateapi.GetActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "ID1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "name"), "ID1", "").WithOrigin("format=k8s-short-name")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateGetActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateListActorsRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.ListActorsRequest
		want field.ErrorList
	}{{
		"valid, atespace scoped",
		&ateapi.ListActorsRequest{Atespace: "ns1"},
		nil,
	}, {
		// Empty atespace means "all atespaces" (kubectl ate get actors -A).
		"valid, empty atespace means all atespaces",
		&ateapi.ListActorsRequest{},
		nil,
	}, {
		"invalid atespace",
		&ateapi.ListActorsRequest{Atespace: "NS1"},
		field.ErrorList{field.Invalid(field.NewPath("atespace"), "NS1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"valid, positive page_size",
		&ateapi.ListActorsRequest{Atespace: "ns1", Options: &ateapi.ListOptions{PageSize: 10}},
		nil,
	}, {
		"negative page_size",
		&ateapi.ListActorsRequest{Atespace: "ns1", Options: &ateapi.ListOptions{PageSize: -1}},
		field.ErrorList{field.Invalid(field.NewPath("options", "page_size"), int32(-1), "").WithOrigin("minimum")},
	}, {
		"valid page_token",
		&ateapi.ListActorsRequest{Atespace: "ns1", Options: &ateapi.ListOptions{PageToken: strings.Repeat("x", 256)}},
		nil,
	}, {
		"too-large page_token",
		&ateapi.ListActorsRequest{Atespace: "ns1", Options: &ateapi.ListOptions{PageToken: strings.Repeat("x", 257)}},
		field.ErrorList{field.TooLongCharacters(field.NewPath("options", "page_token"), "", 256).WithOrigin("maxLength")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateListActorsRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateUpdateActorRequest(t *testing.T) {
	// This test verifies validation of user input for update.  Since status
	// is scrubbed on input, we don't need to test the status field here, other
	// than that it is optional. TestValidateActorUpdate covers status
	// validation and updates.
	validReq := func(actor *ateapi.Actor, mods ...func(actor *ateapi.UpdateActorRequest)) *ateapi.UpdateActorRequest {
		req := &ateapi.UpdateActorRequest{
			Actor: actor,
		}
		for _, m := range mods {
			m(req)
		}
		return req
	}
	validActor := func(mods ...func(*ateapi.Actor)) *ateapi.Actor {
		allMods := []func(*ateapi.Actor){
			func(a *ateapi.Actor) { // this needs to go first
				a.Metadata.Uid = "12345678-1234-1234-1234-123456789abc"
				a.Metadata.Version = 1
			},
		}
		allMods = append(allMods, mods...)
		a := validActor(allMods...)
		return a
	}
	withStatus := withActorStatus
	withMetadata := withActorMetadata

	tests := []struct {
		name string
		req  *ateapi.UpdateActorRequest
		want field.ErrorList
	}{{
		"valid",
		validReq(validActor()),
		nil,
	}, {
		"valid with status",
		validReq(validActor(withStatus())),
		nil, // ignored on input
	}, {
		"missing actor",
		&ateapi.UpdateActorRequest{Actor: nil},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.metadata",
		validReq(validActor(func(a *ateapi.Actor) { a.Metadata = nil })),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata"), "")},
	}, {
		"missing actor.metadata.atespace",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "" }))),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata", "atespace"), "")},
	}, {
		"invalid actor.metadata.atespace",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Atespace = "NS1" }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "atespace"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.metadata.name",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "" }))),
		field.ErrorList{field.Required(field.NewPath("actor", "metadata", "name"), "")},
	}, {
		"invalid actor.metadata.name",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Name = "ID1" }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "name"), nil, "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.metadata.uid precondition",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Uid = "" }))),
		nil,
	}, {
		"invalid actor.metadata.uid precondition",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Uid = "not-a-uuid" }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "uid"), "not-a-uuid", "").WithOrigin("format=k8s-uuid")},
	}, {
		"missing actor.metadata.version precondition",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Version = 0 }))),
		nil,
	}, {
		"negative actor.metadata.version precondition",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) { m.Version = -1 }))),
		field.ErrorList{field.Invalid(field.NewPath("actor", "metadata", "version"), int64(-1), "").WithOrigin("minimum")},
	}, {
		"missing actor.metadata.version and actor.metadata.uid",
		validReq(validActor(withMetadata(func(m *ateapi.ResourceMetadata) {
			m.Uid = ""
			m.Version = 0
		}))),
		nil,
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateUpdateActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateDeleteActorRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.DeleteActorRequest
		want field.ErrorList
	}{{
		"valid",
		&ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"}},
		nil,
	}, {
		"missing actor",
		&ateapi.DeleteActorRequest{},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.atespace",
		&ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Name: "id1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "atespace"), "")},
	}, {
		"invalid actor.atespace",
		&ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: "NS1", Name: "id1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "atespace"), "NS1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.name",
		&ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "name"), "")},
	}, {
		"invalid actor.name",
		&ateapi.DeleteActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "ID1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "name"), "ID1", "").WithOrigin("format=k8s-short-name")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateDeleteActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateResumeActorRequest(t *testing.T) {
	withOptions := func(options *ateapi.ResumeActorRequest_Options) *ateapi.ResumeActorRequest {
		return &ateapi.ResumeActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: options,
		}
	}
	tests := []struct {
		name string
		req  *ateapi.ResumeActorRequest
		want field.ErrorList
	}{{
		"valid snapshot options",
		withOptions(&ateapi.ResumeActorRequest_Options{Uid: "c4652e88-7079-448b-94ce-55b45fa12c43", SnapshotUuid: "snap-1", SnapshotGeneration: 1}),
		nil,
	}, {
		"empty options",
		withOptions(&ateapi.ResumeActorRequest_Options{}),
		nil,
	}, {
		"snapshot generation missing",
		withOptions(&ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1"}),
		field.ErrorList{field.Required(field.NewPath("options", "snapshot_generation"), "")},
	}, {
		"snapshot UUID missing",
		withOptions(&ateapi.ResumeActorRequest_Options{SnapshotGeneration: 1}),
		field.ErrorList{field.Required(field.NewPath("options", "snapshot_uuid"), "")},
	}, {
		"negative snapshot generation",
		withOptions(&ateapi.ResumeActorRequest_Options{SnapshotUuid: "snap-1", SnapshotGeneration: -1}),
		field.ErrorList{field.Invalid(field.NewPath("options", "snapshot_generation"), nil, "").WithOrigin("minimum")},
	}, {
		"malformed snapshot UUID",
		withOptions(&ateapi.ResumeActorRequest_Options{SnapshotUuid: "Bad/Snapshot", SnapshotGeneration: 1}),
		field.ErrorList{field.Invalid(field.NewPath("options", "snapshot_uuid"), "Bad/Snapshot", "").WithOrigin("format=k8s-short-name")},
	}, {
		"valid",
		&ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"}},
		nil,
	}, {
		"missing actor",
		&ateapi.ResumeActorRequest{},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.atespace",
		&ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Name: "id1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "atespace"), "")},
	}, {
		"invalid actor.atespace",
		&ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: "NS1", Name: "id1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "atespace"), "NS1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.name",
		&ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "name"), "")},
	}, {
		"invalid actor.name",
		&ateapi.ResumeActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "ID1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "name"), "ID1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"valid options",
		&ateapi.ResumeActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.ResumeActorRequest_Options{Uid: someActorUID, Version: 3},
		},
		nil,
	}, {
		"invalid options.uid",
		&ateapi.ResumeActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.ResumeActorRequest_Options{Uid: "not-a-uuid"},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")},
	}, {
		"negative options.version",
		&ateapi.ResumeActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.ResumeActorRequest_Options{Version: -1},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "version"), nil, "").WithOrigin("minimum")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateResumeActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateSuspendActorRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.SuspendActorRequest
		want field.ErrorList
	}{{
		"valid",
		&ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"}},
		nil,
	}, {
		"missing actor",
		&ateapi.SuspendActorRequest{},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing actor.atespace",
		&ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Name: "id1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "atespace"), "")},
	}, {
		"invalid actor.atespace",
		&ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: "NS1", Name: "id1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "atespace"), "NS1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"missing actor.name",
		&ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1"}},
		field.ErrorList{field.Required(field.NewPath("actor", "name"), "")},
	}, {
		"invalid actor.name",
		&ateapi.SuspendActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "ID1"}},
		field.ErrorList{field.Invalid(field.NewPath("actor", "name"), "ID1", "").WithOrigin("format=k8s-short-name")},
	}, {
		"synchronous mode",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		},
		nil,
	}, {
		"asynchronous mode",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		},
		nil,
	}, {
		"mode unspecified",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{},
		},
		nil,
	}, {
		"mode negative",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode(-1)},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "mode"), nil, "").WithOrigin("minimum")},
	}, {
		"mode unknown",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode(3)},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "mode"), nil, "").WithOrigin("maximum")},
	}, {
		"valid options guards",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS, Uid: someActorUID, Version: 3},
		},
		nil,
	}, {
		"invalid options.uid",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Uid: "not-a-uuid"},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")},
	}, {
		"negative options.version",
		&ateapi.SuspendActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.SuspendOptions{Version: -1},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "version"), nil, "").WithOrigin("minimum")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateSuspendActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateRevertActorRequest(t *testing.T) {
	tests := []struct {
		name string
		req  *ateapi.RevertActorRequest
		want field.ErrorList
	}{{
		"valid",
		&ateapi.RevertActorRequest{Actor: &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"}},
		nil,
	}, {
		"missing actor",
		&ateapi.RevertActorRequest{},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"valid options",
		&ateapi.RevertActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.RevertActorRequest_Options{Uid: someActorUID, Version: 3},
		},
		nil,
	}, {
		"invalid options.uid",
		&ateapi.RevertActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.RevertActorRequest_Options{Uid: "not-a-uuid"},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "uid"), nil, "").WithOrigin("format=k8s-uuid")},
	}, {
		"negative options.version",
		&ateapi.RevertActorRequest{
			Actor:   &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Options: &ateapi.RevertActorRequest_Options{Version: -1},
		},
		field.ErrorList{field.Invalid(field.NewPath("options", "version"), nil, "").WithOrigin("minimum")},
	}}
	gates := preview.NewForTest(t)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateRevertActorRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}

func TestValidateMintActorCertificateRequest(t *testing.T) {
	validUID := "3b9f1e77-2c4d-4a80-91be-6d5c8f0a7e21"
	tests := []struct {
		name string
		req  *ateapi.MintActorCertificateRequest
		want field.ErrorList
	}{{
		"valid",
		&ateapi.MintActorCertificateRequest{
			Actor:                     &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			ActorUid:                  validUID,
			CertificateSigningRequest: []byte("csr"),
		},
		nil,
	}, {
		"missing actor",
		&ateapi.MintActorCertificateRequest{
			ActorUid:                  validUID,
			CertificateSigningRequest: []byte("csr"),
		},
		field.ErrorList{field.Required(field.NewPath("actor"), "")},
	}, {
		"missing atespace",
		&ateapi.MintActorCertificateRequest{
			Actor:                     &ateapi.ObjectRef{Name: "id1"},
			ActorUid:                  validUID,
			CertificateSigningRequest: []byte("csr"),
		},
		field.ErrorList{field.Required(field.NewPath("actor", "atespace"), "")},
	}, {
		"missing uid",
		&ateapi.MintActorCertificateRequest{
			Actor:                     &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			CertificateSigningRequest: []byte("csr"),
		},
		field.ErrorList{field.Required(field.NewPath("actor_uid"), "")},
	}, {
		"invalid uid",
		&ateapi.MintActorCertificateRequest{
			Actor:                     &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			ActorUid:                  "not-a-uid",
			CertificateSigningRequest: []byte("csr"),
		},
		field.ErrorList{field.Invalid(field.NewPath("actor_uid"), nil, "").WithOrigin("format=k8s-uuid")},
	}, {
		"missing csr",
		&ateapi.MintActorCertificateRequest{
			Actor:    &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			ActorUid: validUID,
		},
		field.ErrorList{field.Required(field.NewPath("certificate_signing_request"), "")},
	}}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateMintActorCertificateRequest(context.Background(), preview.NewForTest(t), tt.req), tt.want)
		})
	}
}

// validActor returns a minimal Actor which should pass input validation.
func validActor(mods ...func(*ateapi.Actor)) *ateapi.Actor {
	a := &ateapi.Actor{
		Metadata:      &ateapi.ResourceMetadata{Atespace: "ns1", Name: "id1"},
		ActorTemplate: &ateapi.ObjectRef{Atespace: "ns1", Name: "tmpl1"},
	}
	for _, m := range mods {
		m(a)
	}
	return a
}

// withActorMetadata returns a modifier func (see validActor) which sets
// the actor's resource metadata to a valid value.
func withActorMetadata(mutate func(*ateapi.ResourceMetadata)) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) { mutate(a.Metadata) }
}

// withActorStatus returns a modifier func (see validActor) which sets the
// actor's status to a valid value.
func withActorStatus(mods ...func(*ateapi.ActorStatus)) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) {
		a.Status = &ateapi.ActorStatus{
			State: ateapi.ActorState_ACTOR_STATE_SUSPENDED,
		}
		for _, m := range mods {
			m(a.Status)
		}
	}
}

// withActorWorkerSelector returns a modifier func (see validActor) which sets
// the actor's worker_selector to a valid value.
func withActorWorkerSelector(labels map[string]string) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) {
		a.WorkerSelector = &ateapi.Selector{
			MatchLabels: labels,
		}
	}
}

// withActorActorTemplate returns a modifier func (see validActor) which sets
// the actor's actor_template to a valid value.
func withActorActorTemplate(atespace, name string) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) { a.ActorTemplate = &ateapi.ObjectRef{Atespace: atespace, Name: name} }
}

// withActorSourceTag returns a modifier func (see validActor) which sets
// the actor's source_tag to a valid value.
func withActorSourceTag(atespace, name string) func(*ateapi.Actor) {
	return func(a *ateapi.Actor) { a.SourceTag = &ateapi.ObjectRef{Atespace: atespace, Name: name} }
}

// withActorWorkerAssignment returns a modifier func (see validActor) which sets
// the actor's worker_assignment to a valid value.
func withActorWorkerAssignment(mods ...func(*ateapi.WorkerAssignment)) func(*ateapi.ActorStatus) {
	return func(s *ateapi.ActorStatus) {
		s.WorkerAssignment = &ateapi.WorkerAssignment{
			Worker:          &ateapi.ObjectRef{Name: "worker"},
			WorkerNamespace: "ns",
			WorkerPool:      "pool",
			WorkerPod:       "pod",
			WorkerPodUid:    "12345678-1234-1234-1234-123456789abc",
			WorkerPodIps:    []string{"1.2.3.4"},
			NodeName:        "node1",
		}
		for _, m := range mods {
			m(s.WorkerAssignment)
		}
	}
}

func TestValidateMintActorJWTRequest(t *testing.T) {
	withExpiration := func(seconds int64) *ateapi.MintActorJwtRequest {
		return &ateapi.MintActorJwtRequest{
			Actor:             &ateapi.ObjectRef{Atespace: "ns1", Name: "id1"},
			Audiences:         []string{"https://example.com"},
			ExpirationSeconds: seconds,
		}
	}
	path := field.NewPath("expiration_seconds")
	withDigest := func(size int) *ateapi.MintActorJwtRequest {
		req := withExpiration(300)
		req.ClientCertificateSha256 = make([]byte, size)
		return req
	}
	digestPath := field.NewPath("client_certificate_sha256")
	if errs := ValidateMintActorJWTRequest(t.Context(), preview.NewForTest(t), withDigest(32)); len(errs) != 1 || errs[0].Type != field.ErrorTypeForbidden {
		t.Fatalf("digest without preview: got %v, want one forbidden error", errs)
	}
	tests := []struct {
		name string
		req  *ateapi.MintActorJwtRequest
		want field.ErrorList
	}{
		{name: "minimum expiration", req: withExpiration(300)},
		{name: "maximum expiration", req: withExpiration(3600)},
		{name: "short digest", req: withDigest(31), want: field.ErrorList{field.Invalid(digestPath, 31, "")}},
		{name: "exact digest", req: withDigest(32)},
		{name: "oversized digest", req: withDigest(33), want: field.ErrorList{field.Invalid(digestPath, 33, "")}},
		{name: "missing expiration", req: withExpiration(0), want: field.ErrorList{field.Required(path, "")}},
		{name: "negative expiration", req: withExpiration(-1), want: field.ErrorList{field.Invalid(path, int64(-1), "").WithOrigin("minimum")}},
		{name: "expiration below minimum", req: withExpiration(299), want: field.ErrorList{field.Invalid(path, int64(299), "").WithOrigin("minimum")}},
		{name: "expiration above maximum", req: withExpiration(3601), want: field.ErrorList{field.Invalid(path, int64(3601), "").WithOrigin("maximum")}},
	}
	gates := preview.NewForTest(t, string(preview.GateEgressClientCertificates))
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assertValidateErr(t, ValidateMintActorJWTRequest(context.Background(), gates, tt.req), tt.want)
		})
	}
}
