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

// Package preview manages preview feature gates enabled via the --preview flag.
//
// A binary calls New with its --preview values and passes the returned Gates
// to the code that checks them.
package preview

//go:generate go run ../../tools/preview-gate-docs --out ../../docs/reference/preview-gates.md

import (
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"

	"k8s.io/apimachinery/pkg/api/operation"
)

// Gate identifies a gate-controlled preview feature.  Preview gates are
// disabled by default, except:
//   - when a gated feature becomes "stable" (aka GA)
//   - when a gated feature is removed
//
// In both cases, the gate is retained for a while (for compatibility with
// existing uses of the --preview flag), but the feature is either always
// enabled or totally disabled, respectively. Such gates are "vestigial".
type Gate string

// DocLink points to documentation for a preview gate, relative to
// docs/reference/.
type DocLink struct {
	Title string
	Path  string
}

// GateInfo describes a declared preview gate for runtime handling and
// generated documentation.
type GateInfo struct {
	// Name is the gate's identifier, populated by KnownGates.
	Name Gate
	// IntroducedIn is the minor release (vX.Y) that introduced this gate.
	IntroducedIn string
	// GraduatedIn is the minor release (vX.Y) in which the feature graduated
	// to default-on, or empty while the feature is still in preview.
	GraduatedIn string
	// ClientOptIn reports whether clients must opt in via the preview header.
	ClientOptIn bool
	Description string
	Docs        []DocLink
}

// Gates should always be named in UpperCamelCase.  Please keep this list
// sorted alphabetically by value.
const (
	// GateActorActivationUIDMetadata controls whether an ActorTemplate may
	// project ACTOR_METADATA_FIELD_ACTIVATION_UID.
	GateActorActivationUIDMetadata Gate = "ActorActivationUIDMetadata"

	// GateActorIPv6 controls whether IPv6 is added to actor networks.
	GateActorIPv6 Gate = "ActorIPv6"

	// GateAsyncTrash controls whether atelet retires actor directories and
	// superseded local snapshots into per-mount .trash directories for
	// background removal instead of deleting them synchronously. Even when
	// disabled, atelet sweeps leftover .trash entries in the background at
	// startup so rollbacks from a release with AsyncTrash enabled reclaim disk.
	GateAsyncTrash Gate = "AsyncTrash"

	// GateDurableDirCapacityLimit controls whether a durableDir volume may
	// declare a capacity_bytes limit. gVisor enforces it; the microVM sandbox
	// class rejects a limit until its durable-dir storage is block-backed.
	GateDurableDirCapacityLimit Gate = "DurableDirCapacityLimit"

	// GateEgressClientCertificates controls HTTPS egress client authentication.
	GateEgressClientCertificates Gate = "EgressClientCertificates"

	// GateEgressTCPHostnameRules controls tcp egress rules matched by hostname.
	// This is implemented by correlating DNS names with fake addresses in the
	// worker so connections are tunneled to the egress gateway by name.
	GateEgressTCPHostnameRules Gate = "EgressTCPHostnameRules"

	// GateExternalVolumes controls whether external volumes are supported.
	GateExternalVolumes Gate = "ExternalVolumes"

	// GateGoldenEgressPolicy controls configuring a golden actor's egress policy on its template.
	GateGoldenEgressPolicy Gate = "GoldenEgressPolicy"

	// GateIngressCache controls whether the ingress router caches actor to
	// worker bindings and routes cache hits around ext_proc.
	GateIngressCache Gate = "IngressCache"

	// GatePerTemplateSnapshotLocation controls whether an ActorTemplate may
	// set snapshotConfig.storage_location. When disabled, the API rejects the
	// field and snapshots are stored under ate-api-server's
	// --snapshot-location.
	GatePerTemplateSnapshotLocation Gate = "PerTemplateSnapshotLocation"
)

// All is the pseudo-gate name that enables every known gate.
const All = "ALL"

// realGates maps all declared preview gates to their metadata. Run
// hack/update/codegen.sh after changing this map to update
// docs/reference/preview-gates.md.
var realGates = map[Gate]GateInfo{
	GateActorActivationUIDMetadata: {
		IntroducedIn: "v1.2",
		ClientOptIn:  true,
		Description:  "Lets a systemInfo volume's `actorMetadata` data source project `ACTOR_METADATA_FIELD_ACTIVATION_UID`, which identifies the actor's current run or restore.",
		Docs: []DocLink{
			{Title: "SystemInfo Volumes", Path: "api-guide.md#systeminfo-volumes"},
		},
	},
	GateActorIPv6: {
		IntroducedIn: "v1.1",
		Description: "Adds IPv6 to actor networks on workers whose Pods have an IPv6 address (required on IPv6-only clusters). " +
			"Actor networks retain their private IPv4 link for ingress, DNS, and wakeup probes, so applications must listen on IPv4 or a dual-stack socket.",
		Docs: []DocLink{
			{Title: "Egress Traffic", Path: "../guides/egress-traffic.md"},
		},
	},
	GateAsyncTrash: {
		IntroducedIn: "v1.2",
		Description: "Retires actor directories and superseded local snapshots into per-mount `.trash` directories for background removal instead of deleting them synchronously. " +
			"Even when disabled, `atelet` sweeps leftover `.trash` entries in the background at startup for rollback safety.",
		Docs: []DocLink{
			{Title: "Observability", Path: "../guides/observability.md"},
		},
	},
	GateDurableDirCapacityLimit: {
		IntroducedIn: "v1.2",
		ClientOptIn:  true,
		Description:  "Lets an ActorTemplate cap a durableDir volume with capacity_bytes. gVisor enforces the limit with the durable-dir tmpfs size option; the microVM sandbox class rejects a limit until its durable-dir storage is block-backed.",
		Docs: []DocLink{
			{Title: "ActorTemplate", Path: "api-guide.md#2-actortemplate-the-workload-blueprint"},
		},
	},
	GateEgressClientCertificates: {
		IntroducedIn: "v1.1",
		ClientOptIn:  true,
		Description:  "Enables HTTPS upstream client certificates and certificate-bound actor JWTs (`tls_effects`, `MintActorCertificate`, and `client_certificate_sha256` on `MintActorJwt`).",
		Docs: []DocLink{
			{Title: "MintActorCertificate", Path: "api-guide.md#mintactorcertificate"},
			{Title: "Actor JWTs", Path: "../guides/actor-jwts.md"},
		},
	},
	GateEgressTCPHostnameRules: {
		IntroducedIn: "v1.1",
		ClientOptIn:  true,
		Description:  "Enables `tcp` egress rules matched by hostname. This is implemented by correlating DNS names with fake addresses in the worker so connections are tunneled to the egress gateway by name.",
		Docs: []DocLink{
			{Title: "DNS Correlation", Path: "../guides/dns-correlation.md"},
		},
	},
	GateExternalVolumes: {
		IntroducedIn: "v1.0",
		ClientOptIn:  true,
		Description:  "Integrates Agent Substrate with Container Storage Interface (CSI) drivers to dynamically provision per-actor external volumes whose state persists across suspends and resumes.",
		Docs: []DocLink{
			{Title: "CSI Volumes", Path: "../guides/csi-volumes.md"},
			{Title: "Deploying CSI Drivers", Path: "../guides/csi-deployment.md"},
		},
	},
	GateGoldenEgressPolicy: {
		IntroducedIn: "v1.0",
		ClientOptIn:  true,
		Description:  "Lets an `ActorTemplate` define outbound network rules (`golden_egress_policy`) for the temporary golden actor while building its golden snapshot, without granting that network access to actors at runtime.",
		Docs: []DocLink{
			{Title: "Golden Egress Policy", Path: "api-guide.md#golden-egress-policy-goldenegresspolicy"},
		},
	},
	GateIngressCache: {
		IntroducedIn: "v1.1",
		Description: "Caches `<atespace>/<actor>` to worker IP bindings in `atenet-router` (`--atenet-dataplane=envoy`) so bodiless HTTP requests—and requests with a body that opt in via `x-ate-no-router-replay: true`—bypass `ext_proc`, " +
			"lowering ingress latency and reducing `ResumeActor` load on `ate-api-server`.",
		Docs: []DocLink{
			{Title: "Envoy Substrate Ingress Cache", Path: "../../cmd/dataplane/envoy/dynamic-modules/ingress-cache/README.md"},
		},
	},
	GatePerTemplateSnapshotLocation: {
		IntroducedIn: "v1.0",
		ClientOptIn:  true,
		Description:  "Lets each `ActorTemplate` store actor snapshots under its own object-storage URI prefix (`snapshot_config.storage_location`) instead of `ate-api-server`'s cluster-wide `--snapshot-location`.",
		Docs: []DocLink{
			{Title: "Snapshot Storage Layout", Path: "api-guide.md#snapshot-storage-layout"},
			{Title: "Snapshot storage", Path: "../guides/operator-install.md#snapshot-storage"},
		},
	},
}

// realKnownGates lists all declared preview gate names, sorted alphabetically.
var realKnownGates = slices.Sorted(maps.Keys(realGates))

// KnownGates returns metadata for all declared preview gates, sorted by name.
func KnownGates() []GateInfo {
	out := make([]GateInfo, len(realKnownGates))
	for i, name := range realKnownGates {
		g := realGates[name]
		g.Name = name
		g.Docs = slices.Clone(g.Docs)
		out[i] = g
	}
	return out
}

// Gates holds the state of each known preview gate. Build one with New. It is
// immutable, so one value may be shared freely.
type Gates struct {
	known    []Gate
	enabled  map[string]bool // all gate-names -> enabled?
	disabled map[string]bool // all gate-names -> false
}

// New returns the preview gates set by the --preview flag values, and logs
// their state. The special value All enables all known gates. With no values,
// all gates are disabled.
func New(values ...string) (*Gates, error) {
	g, err := newGates(realKnownGates, values...)
	if err != nil {
		return nil, err
	}
	slog.Info("initializing preview gates", slog.String("state", g.String()))
	return g, nil
}

// newGates is New with the known gates as a parameter, so tests can use fake
// gates.
func newGates(knownGates []Gate, values ...string) (*Gates, error) {
	knownGates = slices.Sorted(slices.Values(knownGates))
	m, err := newGateMap(knownGates, values...)
	if err != nil {
		return nil, err
	}
	return &Gates{known: knownGates, enabled: m, disabled: newDisabledMap(knownGates)}, nil
}

// String returns the state of every known gate, like "[A=on, B=off]".
func (g *Gates) String() string {
	en := make([]string, 0, len(g.known))
	for _, k := range g.known {
		v := "off"
		if g.enabled[string(k)] {
			v = "on"
		}
		en = append(en, fmt.Sprintf("%s=%s", k, v))
	}
	return fmt.Sprintf("[%s]", strings.Join(en, ", "))
}

// newGateMap creates a map of the gate states, or returns an error if any
// value is not a known gate.
func newGateMap(knownGates []Gate, values ...string) (map[string]bool, error) {
	tmpMap := make(map[string]bool, len(knownGates))
	all := false
	// add all the specified gates
	for _, v := range values {
		if v == All {
			all = true
		} else if slices.Contains(knownGates, Gate(v)) {
			tmpMap[string(v)] = true
		} else {
			return nil, fmt.Errorf("unknown preview gate %q: supported gates: %q", v, append([]Gate{All}, knownGates...))
		}
	}
	// add the rest
	for _, g := range knownGates {
		s := string(g)
		tmpMap[s] = tmpMap[s] || all
	}
	return tmpMap, nil
}

func newDisabledMap(knownGates []Gate) map[string]bool {
	m := make(map[string]bool, len(knownGates))
	for _, g := range knownGates {
		m[string(g)] = false
	}
	return m
}

// Verify checks that the given values are all valid preview gates.
func Verify(values ...string) error {
	return verify(realKnownGates, values...)
}

// verify is Verify with the known gates as a parameter, so tests can use fake
// gates.
func verify(knownGates []Gate, values ...string) error {
	_, err := newGateMap(knownGates, values...)
	return err
}

// IsEnabled reports whether the given preview gate is enabled. Unknown gates
// are always treated as disabled.
func (g *Gates) IsEnabled(gate Gate) bool {
	return g.enabled[string(gate)]
}

// Enabled returns the names of the enabled gates, sorted.
func (g *Gates) Enabled() []string {
	var ret []string
	for _, k := range g.known {
		if g.enabled[string(k)] {
			ret = append(ret, string(k))
		}
	}
	return ret
}

// implement operation.OptionGetter
type optionGetter struct {
	gates map[string]bool
}

func (o optionGetter) Get(gate string) (enabled, defined bool) {
	enabled, defined = o.gates[gate]
	return enabled, defined
}

var _ operation.OptionGetter = optionGetter{}

// OptionGetter returns an operation.OptionGetter that can be used to query
// the enabled state of preview gates.
func (g *Gates) OptionGetter() operation.OptionGetter {
	return optionGetter{g.enabled}
}

// DisabledOptionGetter returns an operation.OptionGetter that can be used to
// report all preview gates as disabled.
func (g *Gates) DisabledOptionGetter() operation.OptionGetter {
	return optionGetter{g.disabled}
}
