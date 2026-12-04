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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/moby/sys/user"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"golang.org/x/sync/errgroup"
)

const (
	// capabilityAll is the sentinel a template may put in drop to clear the
	// whole default set. It is rejected in add (see ateapi.Capabilities).
	capabilityAll = "ALL"
)

// defaultCapabilities is what an actor container gets when its template asks
// for no adjustment. Names are unprefixed; resolveCapabilities adds the OCI
// "CAP_" prefix.
var defaultCapabilities = []string{
	"AUDIT_WRITE",
	"KILL",
	"NET_BIND_SERVICE",
}

// resolveCapabilities computes a container's effective capability set as
// default - drop + add. Drop applies first, so a capability named in both is
// granted. The result is CAP_-prefixed and sorted for a stable OCI spec: the
// spec is written on every run and a reordered set would churn the bundle.
func resolveCapabilities(caps *ateletpb.Capabilities) []string {
	effective := make(map[string]struct{}, len(defaultCapabilities))
	for _, c := range defaultCapabilities {
		effective[c] = struct{}{}
	}
	for _, d := range caps.GetDrop() {
		if d == capabilityAll {
			clear(effective)
			break
		}
		delete(effective, d)
	}
	for _, a := range caps.GetAdd() {
		effective[a] = struct{}{}
	}

	out := make([]string, 0, len(effective))
	for c := range effective {
		out = append(out, "CAP_"+c)
	}
	sort.Strings(out)
	return out
}

// prepareOCIDirectory pulls the container's image and writes the overlay spec
// the worker composes its rootfs from. It returns the image and the process's
// working directory, which the worker creates through the overlay.
func prepareOCIDirectory(ctx context.Context, imageCache *imagecache.Store, actorUID, containerName, ref string, volumes []*ateletpb.Volume, volumeMounts []*ateletpb.VolumeMount) (*imagecache.Image, string, error) {
	tracer := otel.Tracer("prepareOCIDirectory")

	ctx, span := tracer.Start(ctx, "prepareOCIDirectory")
	span.SetAttributes(attribute.String("image", ref))
	defer span.End()

	bundlePath := ateletpath.OCIBundlePath(actorUID, containerName)

	// Clear any previous bundle contents (belt and suspenders:
	// actordirs.ResetActorDirs already wiped the bundle dir on the Run/Restore
	// path).
	if err := imagecache.RemoveAllWritable(bundlePath); err != nil {
		return nil, "", fmt.Errorf("while clearing bundle %q: %w", bundlePath, err)
	}

	// The bundle's rootfs is composed by worker as an overlay mount just before
	// the workload runs: the cached image layers are the read-only lowerdirs,
	// and the bundle-local upper/work hold this actor's private writes (wiped
	// between runs, preserving the pristine-rootfs-per-run contract the old
	// full re-untar provided). atelet only prepares the (empty) directories:
	// it has no CAP_SYS_ADMIN, so it cannot mount.
	for _, d := range []string{"rootfs", "upper", "work"} {
		if err := os.MkdirAll(path.Join(bundlePath, d), 0o700); err != nil {
			return nil, "", fmt.Errorf("in os.MkdirAll for container bundle dir: %w", err)
		}
	}

	var (
		img          *imagecache.Image
		imageVolumes []imagecache.ImageVolumeOverlay
	)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		var err error
		if img, err = imageCache.EnsureImage(gctx, ref); err != nil {
			return fmt.Errorf("in imageCache.EnsureImage(%q): %w", ref, err)
		}
		return nil
	})
	g.Go(func() error {
		var err error
		imageVolumes, err = resolveImageVolumes(gctx, imageCache, volumes, volumeMounts)
		return err
	})
	if err := g.Wait(); err != nil {
		return nil, "", err
	}
	cwd, err := resolveCwd(&img.Config)
	if err != nil {
		return nil, "", fmt.Errorf("while resolving the working directory of container %q: %w", containerName, err)
	}

	// Every bind target must exist in the rootfs for the mount to attach, and
	// the working directory for the process to start; worker creates them
	// through the mounted overlay (they land in the actor's upper).
	var extraDirs []string
	for _, vm := range volumeMounts {
		extraDirs = append(extraDirs, vm.GetMountPath())
	}
	if cwd != "/" {
		extraDirs = append(extraDirs, cwd)
	}
	if err := imagecache.WriteSpec(bundlePath, &imagecache.OverlaySpec{
		ImageDigest:  img.Digest.String(),
		Layers:       img.LayerDirs,
		ExtraDirs:    extraDirs,
		ImageVolumes: imageVolumes,
	}); err != nil {
		return nil, "", fmt.Errorf("while writing overlay spec: %w", err)
	}

	return img, cwd, nil
}

// resolveCwd reads the image's WORKDIR; none means "/". The OCI spec requires
// an absolute path.
func resolveCwd(imageCfg *v1.Config) (string, error) {
	if imageCfg == nil || imageCfg.WorkingDir == "" {
		return "/", nil
	}
	if !path.IsAbs(imageCfg.WorkingDir) {
		return "", fmt.Errorf("image WorkingDir %q is not absolute", imageCfg.WorkingDir)
	}
	return path.Clean(imageCfg.WorkingDir), nil
}

// resolveImageVolumes pulls the image behind every image-typed volume this
// container mounts and returns what the overlay spec needs to compose each.
func resolveImageVolumes(ctx context.Context, imageCache *imagecache.Store, volumes []*ateletpb.Volume, volumeMounts []*ateletpb.VolumeMount) ([]imagecache.ImageVolumeOverlay, error) {
	mounted := make(map[string]bool, len(volumeMounts))
	for _, vm := range volumeMounts {
		mounted[vm.GetName()] = true
	}

	var wanted []*ateletpb.Volume
	for _, vol := range volumes {
		if vol.GetImage() == nil || !mounted[vol.GetName()] {
			continue
		}
		wanted = append(wanted, vol)
	}

	// Pull the volumes concurrently; each entry lands at its own index so the
	// spec order stays the template order.
	out := make([]imagecache.ImageVolumeOverlay, len(wanted))
	g, gctx := errgroup.WithContext(ctx)
	for i, vol := range wanted {
		g.Go(func() error {
			volRef := vol.GetImage().GetReference()
			img, err := imageCache.EnsureImage(gctx, volRef)
			if err != nil {
				return fmt.Errorf("in imageCache.EnsureImage(%q) for volume %q: %w", volRef, vol.GetName(), err)
			}
			out[i] = imagecache.ImageVolumeOverlay{
				Name:        vol.GetName(),
				ImageDigest: img.Digest.String(),
				Layers:      img.LayerDirs,
			}
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return out, nil
}

// resolveActorEnv computes the final container environment from the image's ENV
// and the ActorTemplate env, with the template taking precedence. Duplicate keys
// are removed in favor of template env > image env, and a default PATH stands in
// when neither source sets one.
func resolveActorEnv(imageCfg *v1.Config, templateEnv []string) []string {
	var imageEnv []string
	if imageCfg != nil {
		imageEnv = imageCfg.Env
	}

	seen := make(map[string]struct{})
	var out []string
	add := func(entries ...string) {
		for _, e := range entries {
			key, _, _ := strings.Cut(e, "=")
			if key == "" {
				continue
			}
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, e)
		}
	}

	add(templateEnv...)
	add(imageEnv...)
	add("PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin")
	return out
}

// resolveProcessArgs computes the final process argv for a container,
// following Kubernetes Pod semantics: setting command overrides both the
// image's ENTRYPOINT and its CMD (CMD is dropped, not appended), while
// setting only args overrides just the image's CMD.
func resolveProcessArgs(imageCfg *v1.Config, command, args []string) ([]string, error) {
	var entrypoint, cmd []string
	if imageCfg != nil {
		entrypoint = imageCfg.Entrypoint
		cmd = imageCfg.Cmd
	}
	if len(command) > 0 {
		entrypoint = command
		cmd = nil
	}
	if len(args) > 0 {
		cmd = args
	}

	argv := make([]string, 0, len(entrypoint)+len(cmd))
	argv = append(argv, entrypoint...)
	argv = append(argv, cmd...)
	if len(argv) == 0 {
		return nil, fmt.Errorf("no command specified: image defines neither ENTRYPOINT nor CMD and the container sets neither command nor args")
	}
	return argv, nil
}

// resolveImageUser resolves the container's process identity from the image's
// USER and securityContext, against the image's own /etc/passwd and
// /etc/group, either of which may be absent.
func resolveImageUser(img *imagecache.Image, securityContext *ateletpb.SecurityContext) (*ateworkerpb.ProcessUser, error) {
	var passwd, group io.Reader
	if userSpec(img.Config.User, securityContext) != "" {
		var err error
		if passwd, err = readOptionalImageFile(img, "etc/passwd"); err != nil {
			return nil, err
		}
		if group, err = readOptionalImageFile(img, "etc/group"); err != nil {
			return nil, err
		}
	}
	return resolveUser(img.Config.User, securityContext, passwd, group)
}

// readOptionalImageFile returns a nil reader for a file the image lacks.
func readOptionalImageFile(img *imagecache.Image, name string) (io.Reader, error) {
	b, err := img.ReadFile(name)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(b), nil
}

// resolveUser follows Docker's rules for USER "user[:group]": numeric ids as
// is, a bare uid with its login group from passwd (gid 0 without an entry),
// names looked up or an error, group memberships as supplementary groups.
// securityContext's run_as_user and run_as_group replace parts of the image's
// USER (see userSpec), and its supplemental_groups are added. As in
// Kubernetes, the user keeps its group memberships when run_as_group sets the
// primary group. Ids are bounded to int32. A nil reader means the image lacks
// the file. No USER and no security settings is root, reported as nil.
func resolveUser(imageUser string, securityContext *ateletpb.SecurityContext, passwd, group io.Reader) (*ateworkerpb.ProcessUser, error) {
	// The image's USER must be user[:group] unless run_as_user replaces it.
	runAsUserSet := securityContext != nil && securityContext.RunAsUser != nil
	runAsGroupSet := securityContext != nil && securityContext.RunAsGroup != nil
	if !runAsUserSet && strings.Count(imageUser, ":") > 1 {
		return nil, fmt.Errorf("image User %q: want user[:group]", imageUser)
	}
	var identity *ateworkerpb.ProcessUser
	if spec := userSpec(imageUser, securityContext); spec != "" {
		// An explicit group drops the memberships, so look up the user alone
		// and set run_as_group afterwards.
		lookup := spec
		if runAsGroupSet {
			lookup, _, _ = strings.Cut(spec, ":")
		}
		u, err := user.GetExecUser(lookup, nil, passwd, group)
		if err != nil {
			return nil, fmt.Errorf("user %q: %w", lookup, err)
		}
		identity = &ateworkerpb.ProcessUser{Uid: uint32(u.Uid), Gid: uint32(u.Gid)}
		if runAsGroupSet {
			identity.Gid = uint32(securityContext.GetRunAsGroup())
		}
		for _, gid := range u.Sgids {
			identity.AdditionalGids = append(identity.AdditionalGids, uint32(gid))
		}
	}
	if groups := securityContext.GetSupplementalGroups(); len(groups) > 0 {
		if identity == nil {
			identity = &ateworkerpb.ProcessUser{}
		}
		for _, gid := range groups {
			if id := uint32(gid); id != identity.Gid && !slices.Contains(identity.AdditionalGids, id) {
				identity.AdditionalGids = append(identity.AdditionalGids, id)
			}
		}
	}
	if securityContext.GetRunAsNonRoot() && identity.GetUid() == 0 {
		switch {
		case runAsUserSet:
			return nil, errors.New("runAsNonRoot is set, but runAsUser is 0")
		case imageUser == "":
			return nil, errors.New("runAsNonRoot is set, but the image has no USER, so the process would run as root; set runAsUser to a non-zero uid")
		default:
			return nil, fmt.Errorf("runAsNonRoot is set, but the image USER %q resolves to uid 0; set runAsUser to a non-zero uid", imageUser)
		}
	}
	return identity, nil
}

// userSpec is the USER to resolve: run_as_user replaces the image's user and
// any group it names, and run_as_group replaces the group.
func userSpec(imageUser string, securityContext *ateletpb.SecurityContext) string {
	if securityContext == nil || (securityContext.RunAsUser == nil && securityContext.RunAsGroup == nil) {
		return imageUser
	}
	userPart, groupPart, _ := strings.Cut(imageUser, ":")
	if securityContext.RunAsUser != nil {
		userPart, groupPart = strconv.Itoa(int(securityContext.GetRunAsUser())), ""
	}
	if securityContext.RunAsGroup != nil {
		groupPart = strconv.Itoa(int(securityContext.GetRunAsGroup()))
	}
	if groupPart == "" {
		return userPart
	}
	return userPart + ":" + groupPart
}
