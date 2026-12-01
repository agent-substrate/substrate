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

package steps

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
	"go.ate.dev/substrate/internal/ateclient"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/resources"
)

// AteClient connects to the ate-api-server, port-forwarding if needed. It
// opts in to preview features if the install enables any.
func (e *Env) AteClient(ctx context.Context) (*ateclient.Client, error) {
	var opts []grpc.DialOption
	if len(e.Cfg.PreviewGates) > 0 {
		opts = preview.DialOptionsWithOptIn()
	}
	return ateclient.NewClient(ctx, e.Cfg.Kubeconfig, e.Cfg.Context, "", "", false, opts...)
}

// EnsureAtespace creates the atespace if it does not already exist. The store
// enforces that an ActorTemplate's atespace exists at create time.
func EnsureAtespace(ctx context.Context, client *ateclient.Client, atespace string) error {
	_, err := client.CreateAtespace(ctx, &ateapi.CreateAtespaceRequest{
		Atespace: &ateapi.Atespace{
			Metadata: &ateapi.ResourceMetadata{Name: atespace},
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		return nil
	}
	return err
}

// unmarshalProtoManifest parses a single protojson-shaped YAML or JSON
// document into dst. Parsing is strict so typos fail instead of being dropped.
func unmarshalProtoManifest(manifest []byte, dst proto.Message) error {
	jsonData, err := yaml.YAMLToJSON(manifest)
	if err != nil {
		return fmt.Errorf("invalid YAML: %w", err)
	}
	if string(jsonData) == "null" {
		return fmt.Errorf("manifest is empty")
	}
	return protojson.Unmarshal(jsonData, dst)
}

// ActorTemplateFromManifest parses a single protojson-shaped YAML or JSON
// document into an ActorTemplate, as `kubectl ate create actor-template`
// does. Parsing is strict: unknown fields are an error, so typos don't
// silently drop configuration.
func ActorTemplateFromManifest(manifest []byte) (*ateapi.ActorTemplate, error) {
	template := &ateapi.ActorTemplate{}
	if err := unmarshalProtoManifest(manifest, template); err != nil {
		return nil, err
	}
	return template, nil
}

// CSIDriverFromManifest parses a single protojson-shaped YAML or JSON
// document into a CsiDriver, as `kubectl ate create csi-driver` does.
func CSIDriverFromManifest(manifest []byte) (*ateapi.CsiDriver, error) {
	driver := &ateapi.CsiDriver{}
	if err := unmarshalProtoManifest(manifest, driver); err != nil {
		return nil, err
	}
	return driver, nil
}

type csiDriverClient interface {
	CreateCsiDriver(ctx context.Context, in *ateapi.CreateCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
	GetCsiDriver(ctx context.Context, in *ateapi.GetCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
	UpdateCsiDriver(ctx context.Context, in *ateapi.UpdateCsiDriverRequest, opts ...grpc.CallOption) (*ateapi.CsiDriver, error)
}

// RegisterCSIDrivers creates or updates the canonical CsiDriver resources for
// the selected CSI driver when ate-api-server is deployed. If ate-api-server
// rejects the request because the ExternalVolumes preview gate is disabled,
// registration is skipped with a warning.
func (e *Env) RegisterCSIDrivers(ctx context.Context, driver string) error {
	if err := ValidateCSIDriver(driver); err != nil {
		return err
	}
	spec := csiDrivers[driver]
	if spec.installsNothing() {
		return nil
	}
	drivers, err := csiDriversForDriver(e.Cfg, spec)
	if err != nil {
		return err
	}
	present, err := e.Kube.DeploymentExists(ctx, e.Namespace(), "ate-api-server")
	if err != nil {
		return err
	}
	if !present {
		log.Step("ate-api-server not found; skipping CsiDriver registration")
		return nil
	}

	client, err := e.AteClient(ctx)
	if err != nil {
		return err
	}
	defer client.Close()

	return registerCSIDrivers(ctx, client, drivers)
}

func csiDriversForDriver(cfg *config.Config, spec csiDriverSpec) ([]*ateapi.CsiDriver, error) {
	var paths []string
	if spec.hostpath {
		paths = append(paths, cfg.Path("hack", "csi", "csi-driver-hostpath.yaml"))
	}
	if spec.nfs {
		paths = append(paths, cfg.Path("hack", "csi", "csi-driver-nfs.yaml"))
	}
	drivers := make([]*ateapi.CsiDriver, 0, len(paths))
	for _, p := range paths {
		data, err := os.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("reading csi driver manifest %s: %w", p, err)
		}
		d, err := CSIDriverFromManifest(data)
		if err != nil {
			return nil, fmt.Errorf("parsing csi driver manifest %s: %w", p, err)
		}
		drivers = append(drivers, d)
	}
	return drivers, nil
}

// isExternalVolumesDisabledError reports whether err is ate-api-server's
// rejection when the ExternalVolumes preview gate is disabled.
func isExternalVolumesDisabledError(err error) bool {
	return preview.IsGateDisabledError(err, preview.GateExternalVolumes)
}

func registerCSIDrivers(ctx context.Context, client csiDriverClient, drivers []*ateapi.CsiDriver) error {
	// Opt in on the request so ate-setup setup csi works without --preview
	// against an ate-api-server deployed with --preview=ExternalVolumes.
	ctx = metadata.AppendToOutgoingContext(ctx, preview.Header, "true")
	for _, driver := range drivers {
		name := driver.GetMetadata().GetName()
		_, err := client.CreateCsiDriver(ctx, &ateapi.CreateCsiDriverRequest{CsiDriver: driver})
		if err == nil {
			log.Stepf("registered csi driver %q", name)
			continue
		}
		if isExternalVolumesDisabledError(err) {
			log.Warnf("Skipping CsiDriver registration: %s preview gate is disabled on ate-api-server.", preview.GateExternalVolumes)
			return nil
		}
		if status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("creating csi driver %q: %w", name, err)
		}
		existing, getErr := client.GetCsiDriver(ctx, &ateapi.GetCsiDriverRequest{
			CsiDriver: &ateapi.ObjectRef{Name: name},
		})
		if getErr != nil {
			return fmt.Errorf("getting existing csi driver %q: %w", name, getErr)
		}
		if existing.GetDriverName() != driver.GetDriverName() {
			return fmt.Errorf("csi driver %q already exists with a different driverName (got %q, want %q); delete and recreate it",
				name, existing.GetDriverName(), driver.GetDriverName())
		}
		if csiDriverSpecEqual(driver, existing) {
			log.Stepf("csi driver %q already exists; keeping it", name)
			continue
		}
		updated := proto.CloneOf(driver)
		updated.Metadata = &ateapi.ResourceMetadata{
			Name:    name,
			Uid:     existing.GetMetadata().GetUid(),
			Version: existing.GetMetadata().GetVersion(),
		}
		if _, err := client.UpdateCsiDriver(ctx, &ateapi.UpdateCsiDriverRequest{CsiDriver: updated}); err != nil {
			if isExternalVolumesDisabledError(err) {
				log.Warnf("Skipping CsiDriver registration: %s preview gate is disabled on ate-api-server.", preview.GateExternalVolumes)
				return nil
			}
			return fmt.Errorf("updating csi driver %q: %w", name, err)
		}
		log.Stepf("updated csi driver %q", name)
	}
	return nil
}

func csiDriverSpecEqual(a, b *ateapi.CsiDriver) bool {
	ac, bc := proto.CloneOf(a), proto.CloneOf(b)
	if ac != nil {
		ac.Metadata = nil
	}
	if bc != nil {
		bc.Metadata = nil
	}
	return proto.Equal(ac, bc)
}

// ExternalVolumeClassFromManifest parses a single protojson-shaped YAML or
// JSON document into an ExternalVolumeClass, as `kubectl ate create
// external-volume-class` does.
func ExternalVolumeClassFromManifest(manifest []byte) (*ateapi.ExternalVolumeClass, error) {
	class := &ateapi.ExternalVolumeClass{}
	if err := unmarshalProtoManifest(manifest, class); err != nil {
		return nil, err
	}
	return class, nil
}

type externalVolumeClassClient interface {
	CreateExternalVolumeClass(ctx context.Context, in *ateapi.CreateExternalVolumeClassRequest, opts ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error)
	GetExternalVolumeClass(ctx context.Context, in *ateapi.GetExternalVolumeClassRequest, opts ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error)
	DeleteExternalVolumeClass(ctx context.Context, in *ateapi.DeleteExternalVolumeClassRequest, opts ...grpc.CallOption) (*ateapi.ExternalVolumeClass, error)
}

type canonicalExternalVolumeClass struct {
	class    *ateapi.ExternalVolumeClass
	recreate bool
}

// RegisterExternalVolumeClasses creates the canonical ExternalVolumeClass
// resources for the selected CSI driver when ate-api-server is deployed and
// has the ExternalVolumes preview gate enabled. The kind-only hostpath class
// is recreated on each run; existing NFS classes with the same spec are kept
// and differing specs return an error.
func (e *Env) RegisterExternalVolumeClasses(ctx context.Context, driver string) error {
	if err := ValidateCSIDriver(driver); err != nil {
		return err
	}
	spec := csiDrivers[driver]
	if spec.installsNothing() {
		return nil
	}
	classes, err := externalVolumeClassesForDriver(e.Cfg, spec)
	if err != nil {
		return err
	}
	present, err := e.Kube.DeploymentExists(ctx, e.Namespace(), "ate-api-server")
	if err != nil {
		return err
	}
	if !present {
		log.Step("ate-api-server not found; skipping ExternalVolumeClass registration")
		return nil
	}

	client, err := e.AteClient(ctx)
	if err != nil {
		return err
	}
	defer client.Close()

	return registerExternalVolumeClasses(ctx, client, classes)
}

func externalVolumeClassesForDriver(cfg *config.Config, spec csiDriverSpec) ([]canonicalExternalVolumeClass, error) {
	type manifestEntry struct {
		path     string
		recreate bool
	}
	var entries []manifestEntry
	if spec.hostpath {
		entries = append(entries, manifestEntry{
			path:     cfg.Path("hack", "csi", "external-volume-class-hostpath.yaml"),
			recreate: true,
		})
	}
	if spec.nfs {
		entries = append(entries, manifestEntry{
			path: cfg.Path("hack", "csi", "external-volume-class-nfs.yaml"),
		})
	}
	classes := make([]canonicalExternalVolumeClass, 0, len(entries))
	for _, entry := range entries {
		data, err := os.ReadFile(entry.path)
		if err != nil {
			return nil, fmt.Errorf("reading external volume class manifest %s: %w", entry.path, err)
		}
		class, err := ExternalVolumeClassFromManifest(data)
		if err != nil {
			return nil, fmt.Errorf("parsing external volume class manifest %s: %w", entry.path, err)
		}
		classes = append(classes, canonicalExternalVolumeClass{class: class, recreate: entry.recreate})
	}
	return classes, nil
}

func registerExternalVolumeClasses(ctx context.Context, client externalVolumeClassClient, classes []canonicalExternalVolumeClass) error {
	// Opt in on the request so ate-setup setup csi works without --preview
	// against an ate-api-server deployed with --preview=ExternalVolumes.
	ctx = metadata.AppendToOutgoingContext(ctx, preview.Header, "true")
	for _, entry := range classes {
		class := entry.class
		name := class.GetMetadata().GetName()
		_, err := client.CreateExternalVolumeClass(ctx, &ateapi.CreateExternalVolumeClassRequest{ExternalVolumeClass: class})
		if err == nil {
			log.Stepf("registered external volume class %q", name)
			continue
		}
		if preview.IsGateDisabledError(err, preview.GateExternalVolumes) {
			log.Warnf("Skipping ExternalVolumeClass registration: ate-api-server has %s preview gate disabled (deploy with --preview=%s to enable).", preview.GateExternalVolumes, preview.GateExternalVolumes)
			return nil
		}
		if status.Code(err) != codes.AlreadyExists {
			return fmt.Errorf("creating external volume class %q: %w", name, err)
		}
		if entry.recreate {
			_, delErr := client.DeleteExternalVolumeClass(ctx, &ateapi.DeleteExternalVolumeClassRequest{
				ExternalVolumeClass: &ateapi.ObjectRef{Name: name},
			})
			if delErr != nil && status.Code(delErr) != codes.NotFound {
				return fmt.Errorf("deleting existing external volume class %q: %w", name, delErr)
			}
			if _, err := client.CreateExternalVolumeClass(ctx, &ateapi.CreateExternalVolumeClassRequest{ExternalVolumeClass: class}); err != nil {
				return fmt.Errorf("recreating external volume class %q: %w", name, err)
			}
			log.Stepf("registered external volume class %q", name)
			continue
		}
		existing, getErr := client.GetExternalVolumeClass(ctx, &ateapi.GetExternalVolumeClassRequest{
			ExternalVolumeClass: &ateapi.ObjectRef{Name: name},
		})
		if getErr != nil {
			return fmt.Errorf("getting existing external volume class %q: %w", name, getErr)
		}
		if !externalVolumeClassEqual(class, existing) {
			return fmt.Errorf("external volume class %q already exists with a different spec (got csiDriver=%q parameters=%v mountOptions=%v, want csiDriver=%q parameters=%v mountOptions=%v); delete and recreate it",
				name,
				existing.GetCsi().GetCsiDriver().GetName(), existing.GetCsi().GetParameters(), existing.GetCsi().GetMountOptions(),
				class.GetCsi().GetCsiDriver().GetName(), class.GetCsi().GetParameters(), class.GetCsi().GetMountOptions())
		}
		log.Stepf("external volume class %q already exists; keeping it", name)
	}
	return nil
}

func externalVolumeClassEqual(want, got *ateapi.ExternalVolumeClass) bool {
	wantCSI, gotCSI := want.GetCsi(), got.GetCsi()
	return want.GetMetadata().GetName() == got.GetMetadata().GetName() &&
		(wantCSI == nil) == (gotCSI == nil) &&
		wantCSI.GetCsiDriver().GetName() == gotCSI.GetCsiDriver().GetName() &&
		wantCSI.GetCsiDriver().GetAtespace() == gotCSI.GetCsiDriver().GetAtespace() &&
		maps.Equal(wantCSI.GetParameters(), gotCSI.GetParameters()) &&
		slices.Equal(wantCSI.GetMountOptions(), gotCSI.GetMountOptions())
}

// EnsureExternalVolumeClassAtespaceAccess ensures atespace is listed in the
// allowed_atespace binding of className's AccessPolicy, creating the policy if
// none exists and retrying optimistic-concurrency conflicts.
func EnsureExternalVolumeClassAtespaceAccess(ctx context.Context, client ateclient.ExternalVolumeClassAccessPolicyClient, className, atespace string) error {
	added, err := ateclient.AllowAtespaceOnExternalVolumeClass(ctx, client, className, atespace)
	if err != nil {
		return err
	}
	if added {
		log.Stepf("granted atespace %q access to external volume class %q", atespace, className)
	}
	return nil
}

// CreateActorTemplate creates the template through the ate API. Actor
// templates are immutable (no update RPC), so an existing template is left
// in place: delete the demo and redeploy to change it.
func CreateActorTemplate(ctx context.Context, client *ateclient.Client, template *ateapi.ActorTemplate) error {
	ref := resources.ActorTemplateRefFromActorTemplate(template)
	_, err := client.CreateActorTemplate(ctx, &ateapi.CreateActorTemplateRequest{ActorTemplate: template})
	if status.Code(err) == codes.AlreadyExists {
		log.Stepf("actor template %s already exists; keeping it (delete the demo to replace it)", ref)
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating actor template %s: %w", ref, err)
	}
	return nil
}

// CreateActor creates an actor from template through the ate API, leaving an
// existing actor in place so re-running deploy is idempotent.
func CreateActor(ctx context.Context, client *ateclient.Client, actor resources.ActorRef, template resources.ActorTemplateRef) error {
	_, err := client.CreateActor(ctx, &ateapi.CreateActorRequest{
		Actor: &ateapi.Actor{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: actor.Atespace,
				Name:     actor.Name,
			},
			ActorTemplate: template.ToObjectRef(),
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		log.Stepf("actor %s already exists; keeping it", actor)
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating actor %s: %w", actor, err)
	}
	return nil
}

// CreateActorEgressPolicy gives actor an egress policy with rules, leaving an
// existing policy in place so re-running deploy is idempotent.
func CreateActorEgressPolicy(ctx context.Context, client *ateclient.Client, actor resources.ActorRef, rules []*ateapi.EgressRule) error {
	_, err := client.CreateActorEgressPolicy(ctx, &ateapi.CreateActorEgressPolicyRequest{
		Actor: actor.ToObjectRef(),
		EgressPolicy: &ateapi.EgressPolicy{
			Metadata: &ateapi.ResourceMetadata{
				Atespace: actor.Atespace,
				Name:     resources.SingletonName,
			},
			Rules: rules,
		},
	})
	if status.Code(err) == codes.AlreadyExists {
		log.Stepf("egress policy for actor %s already exists; keeping it", actor)
		return nil
	}
	if err != nil {
		return fmt.Errorf("creating egress policy for actor %s: %w", actor, err)
	}
	return nil
}

// WaitActorTemplateGolden blocks until the template's golden snapshot is
// built. It fails fast when the template reconciler reports an error, and
// returns immediately for a template that opted out of the golden snapshot.
func WaitActorTemplateGolden(ctx context.Context, client *ateclient.Client, ref resources.ActorTemplateRef, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	// The last Get error rides along in the timeout error: a wait that spent
	// its whole budget on a broken connection should say so, not point at the
	// template reconciler.
	var lastErr error
	for {
		template, err := client.GetActorTemplate(ctx, &ateapi.GetActorTemplateRequest{ActorTemplate: ref.ToObjectRef()})
		lastErr = err
		if err == nil {
			if template.GetSnapshotConfig().GetGoldenSnapshotConfig().GetMode() == ateapi.GoldenSnapshotMode_GOLDEN_SNAPSHOT_MODE_DISABLED {
				// The template opted out: no golden snapshot will ever appear,
				// and none is needed.
				return nil
			}
			goldenStatus := template.GetStatus().GetGoldenSnapshotStatus()
			if goldenStatus.GetGoldenTag().GetName() != "" {
				return nil
			}
			if msg := goldenStatus.GetErrorMessage(); msg != "" {
				return fmt.Errorf("actor template %s failed: %s", ref, msg)
			}
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				return fmt.Errorf("timed out waiting for actor template %s golden snapshot: last error: %w", ref, lastErr)
			}
			return fmt.Errorf("timed out waiting for actor template %s golden snapshot", ref)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(5 * time.Second):
		}
	}
}

// DeleteSubstrateDemo removes a substrate demo's control-plane resources:
// every actor created from the given templates, then the templates (which
// server-side also removes their golden actors and snapshots), then the
// atespaces. A cluster without a reachable
// ate-api-server is not an error -- there is nothing to clean up.
func (e *Env) DeleteSubstrateDemo(ctx context.Context, refs []resources.ActorTemplateRef, atespaces []string) error {
	present, err := e.Kube.DeploymentExists(ctx, e.Namespace(), "ate-api-server")
	if err != nil {
		return err
	}
	if !present {
		log.Step("ate-api-server not found; skipping actor cleanup")
		return nil
	}

	client, err := e.AteClient(ctx)
	if err != nil {
		log.Warnf("could not connect to ate-api-server; skipping actor cleanup: %v", err)
		return nil
	}
	defer client.Close()

	actors, err := listAllActors(ctx, client)
	if err != nil {
		log.Warnf("could not list actors; skipping actor cleanup: %v", err)
		return nil
	}

	for _, ref := range refs {
		log.Stepf("Deleting actors for %s", ref)
		for _, actor := range actors {
			if resources.ActorTemplateRefFromObjectRef(actor.GetActorTemplate()) != ref {
				continue
			}
			actorRef := resources.ActorRefFromActor(actor)
			log.Stepf("  deleting actor %s/%s", actorRef.Atespace, actorRef.Name)
			if _, err := client.DeleteActor(ctx, &ateapi.DeleteActorRequest{
				Actor: actorRef.ToObjectRef(),
			}); err != nil {
				log.Warnf("while deleting actor %s/%s: %v", actorRef.Atespace, actorRef.Name, err)
			}
		}
	}

	for _, ref := range refs {
		if _, err := client.DeleteActorTemplate(ctx, &ateapi.DeleteActorTemplateRequest{ActorTemplate: ref.ToObjectRef()}); err != nil && status.Code(err) != codes.NotFound {
			log.Warnf("while deleting actor template %s: %v", ref, err)
		}
	}

	for _, atespace := range atespaces {
		if _, err := client.DeleteAtespace(ctx, &ateapi.DeleteAtespaceRequest{Atespace: &ateapi.ObjectRef{Name: atespace}}); err != nil && status.Code(err) != codes.NotFound {
			log.Warnf("while deleting atespace %s: %v", atespace, err)
		}
	}
	return nil
}
