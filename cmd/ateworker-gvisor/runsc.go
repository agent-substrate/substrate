//go:build linux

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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"

	"github.com/opencontainers/runtime-spec/specs-go"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/sizing"
)

type runsc struct {
	path     string
	actorUID string
	// actorDirs are the actor's directories, from the request.
	actorDirs *ateworkerpb.ActorDirs
	// size is the actor's declared limits.
	size sizing.SandboxSize
	// durableVolumes are the durable-dir volume names declared to the sandbox.
	durableVolumes []string
	// containers are the workload's containers, from the request.
	containers []*ateworkerpb.Container
	// flags holds the configured flags; must not be nil.
	flags *flagStore
	// enableCoreTags enables Linux core scheduling tags (--enable-core-tags).
	enableCoreTags bool
}

// buildArgs constructs the runsc argument vector for command, appending
// containerName at the end if non-empty:
//
//	<combined globalFlags> -root <stateDir> <command> <subcommandFlags> <extraArgs> [<containerName>]
func (r *runsc) buildArgs(command, containerName string, extraArgs ...string) []string {
	cfg := r.flags.get()
	globalFlags := cfg.globalFlags(command)
	subcommandFlags := cfg.subcommandFlags(command)

	args := make([]string, 0,
		len(globalFlags)+1+2+1+len(subcommandFlags)+len(extraArgs)+1)
	args = append(args, globalFlags...)
	if r.enableCoreTags && !hasCoreTagsFlag(globalFlags) {
		args = append(args, "--enable-core-tags")
	}
	args = append(args, "-root", runscStateDir(r.actorDirs))
	args = append(args, command)
	args = append(args, subcommandFlags...)
	args = append(args, extraArgs...)
	if containerName != "" {
		args = append(args, containerName)
	}
	return args
}

// hasCoreTagsFlag reports whether globalFlags explicitly configures runsc's
// enable-core-tags flag (in either single-dash or double-dash form), so an
// operator override such as --enable-core-tags=false in the flags file is not
// clobbered by the auto-detected default.
func hasCoreTagsFlag(globalFlags []string) bool {
	for _, f := range globalFlags {
		if f == "--" {
			return false
		}
		if !strings.HasPrefix(f, "-") {
			continue
		}
		trimmed := strings.TrimPrefix(strings.TrimPrefix(f, "-"), "-")
		if trimmed == "enable-core-tags" || strings.HasPrefix(trimmed, "enable-core-tags=") {
			return true
		}
	}
	return false
}

// disablesCoreTags reports whether globalFlags explicitly disables runsc's
// enable-core-tags flag (e.g. --enable-core-tags=false or -enable-core-tags=0).
func disablesCoreTags(globalFlags []string) bool {
	disabled := false
	for _, f := range globalFlags {
		if f == "--" {
			break
		}
		if !strings.HasPrefix(f, "-") {
			continue
		}
		trimmed := strings.TrimPrefix(strings.TrimPrefix(f, "-"), "-")
		if trimmed == "enable-core-tags" {
			disabled = false
		} else if val, ok := strings.CutPrefix(trimmed, "enable-core-tags="); ok {
			b, err := strconv.ParseBool(val)
			disabled = err == nil && !b
		}
	}
	return disabled
}

// command returns a command object that executes runsc with args.
func (r *runsc) command(ctx context.Context, args []string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, r.path, args...)
	env := slices.DeleteFunc(os.Environ(), func(e string) bool {
		return strings.HasPrefix(e, "GOMAXPROCS=")
	})
	cmd.Env = append(env, "GOMAXPROCS=2")
	return cmd
}

// durableVolumeNames returns the sorted, deduplicated durable-dir volume names
// mounted by workload containers.
func durableVolumeNames(spec *ateworkerpb.WorkloadSpec) []string {
	var names []string
	for _, c := range spec.GetContainers() {
		for _, m := range c.GetDurableDirVolumeMounts() {
			names = append(names, m.GetName())
		}
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// noRootContainerArgs returns the flag that tells runsc the sandbox has no
// root container. runsc refuses the flag for any other container.
func noRootContainerArgs(containerName string) []string {
	if containerName == ocispec.SandboxID {
		return []string{"-no-root-container"}
	}
	return nil
}

// writeSpec builds the container's OCI spec, shapes it for gVisor, and saves it
// into the container's bundle.
func (r *runsc) writeSpec(containerName string) error {
	bundlePath := ociBundlePath(r.actorDirs, containerName)
	var spec *specs.Spec
	if containerName == ocispec.SandboxID {
		// atelet makes only the application containers' bundles.
		if err := os.MkdirAll(bundlePath, 0o700); err != nil {
			return fmt.Errorf("while creating bundle %q: %w", bundlePath, err)
		}
		spec = ocispec.BuildSandbox(r.actorUID)
	} else {
		i := slices.IndexFunc(r.containers, func(c *ateworkerpb.Container) bool { return c.GetName() == containerName })
		if i < 0 {
			return fmt.Errorf("container %q is not in the workload spec", containerName)
		}
		spec = ocispec.Build(ocispec.Options{ActorUID: r.actorUID, ActorDirs: r.actorDirs, Container: r.containers[i]})
	}
	ocispec.ShapeGVisor(spec, ocispec.GVisorOptions{
		ActorUID:       r.actorUID,
		ActorDirs:      r.actorDirs,
		ContainerName:  containerName,
		DurableVolumes: r.durableVolumes,
		Size:           r.size,
	})
	return ocispec.Save(bundlePath, spec)
}

// createArgs builds the argv for `runsc create <container>`. Factored out so
// the argument construction can be unit-tested without executing runsc.
func (r *runsc) createArgs(containerName string, additionalArgs []string) []string {
	args := append(noRootContainerArgs(containerName),
		"-bundle", ociBundlePath(r.actorDirs, containerName),
		"-pid-file", pidFilePath(r.actorDirs, containerName),
	)
	args = append(args, additionalArgs...)
	return r.buildArgs("create", containerName, args...)
}

func (r *runsc) cmdCreate(ctx context.Context, out io.Writer, containerName string, additionalArgs []string) error {
	slog.InfoContext(ctx, "About to run runsc create", slog.String("container", containerName))

	if err := r.writeSpec(containerName); err != nil {
		return fmt.Errorf("while writing the OCI spec for %q: %w", containerName, err)
	}

	cmd := r.command(ctx, r.createArgs(containerName, additionalArgs))
	cmd.Stdout = out
	cmd.Stderr = out

	err := cmd.Run()
	if err != nil {
		return fmt.Errorf("while running `runsc create`: %w", err)
	}

	return nil
}

func (r *runsc) cmdStart(ctx context.Context, out io.Writer, containerName string) error {
	slog.InfoContext(ctx, "About to run runsc start", slog.String("container", containerName))

	cmd := r.command(ctx, r.buildArgs("start", containerName))
	cmd.Stdout = out
	cmd.Stderr = out

	err := cmd.Run()
	if err != nil {
		return fmt.Errorf("while running `runsc start`: %w", err)
	}

	return nil
}

// checkpointArgs builds the argv for `runsc checkpoint <container>`. Factored
// out so the argument construction can be unit-tested without executing runsc.
func (r *runsc) checkpointArgs(containerName, checkpointPath string, fsCheckpointPaths []string) []string {
	extra := make([]string, 0, 2+2*len(fsCheckpointPaths))
	extra = append(extra, "-image-path", checkpointPath)
	for _, p := range fsCheckpointPaths {
		extra = append(extra, "-fs-checkpoint-paths", p)
	}
	return r.buildArgs("checkpoint", containerName, extra...)
}

// errSandboxSaving marks a checkpoint error that may have left the sentry
// saving. The sandbox exits when its save ends.
var errSandboxSaving = errors.New("the sandbox may have kept saving")

func (r *runsc) cmdCheckpoint(ctx context.Context, containerName, checkpointPath string, fsCheckpointPaths []string) error {
	slog.InfoContext(ctx, "About to run runsc checkpoint", slog.String("container", containerName))

	cmd := r.command(ctx, r.checkpointArgs(containerName, checkpointPath, fsCheckpointPaths))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	var exit *exec.ExitError
	if errors.As(err, &exit) && !exit.Exited() {
		return fmt.Errorf("while running `runsc checkpoint`: %w: %w", err, errSandboxSaving)
	}
	if err != nil {
		return fmt.Errorf("while running `runsc checkpoint`: %w", err)
	}
	return nil
}

// fsCheckpointArgs builds the argv for `runsc fscheckpoint <container>`.
// Factored out so the argument construction can be unit-tested without
// executing runsc.
func (r *runsc) fsCheckpointArgs(containerName, checkpointPath string, fsCheckpointPaths []string) []string {
	extra := make([]string, 0, 2+2*len(fsCheckpointPaths))
	extra = append(extra, "-image-path", checkpointPath)
	for _, ddv := range fsCheckpointPaths {
		extra = append(extra, "-path", ddv)
	}
	return r.buildArgs("fscheckpoint", containerName, extra...)
}

func (r *runsc) cmdFsCheckpoint(ctx context.Context, containerName, checkpointPath string, fsCheckpointPaths []string) error {
	slog.InfoContext(ctx, "About to run runsc fscheckpoint", slog.String("container", containerName))

	cmd := r.command(ctx, r.fsCheckpointArgs(containerName, checkpointPath, fsCheckpointPaths))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	if err != nil {
		return fmt.Errorf("while running `runsc fscheckpoint`: %w", err)
	}
	return nil
}

// restoreArgs builds the argv for `runsc restore <container>`. Factored out so
// the argument construction can be unit-tested without executing runsc.
func (r *runsc) restoreArgs(containerName, checkpointPath string) []string {
	args := append(noRootContainerArgs(containerName),
		"-bundle", ociBundlePath(r.actorDirs, containerName),
		"-image-path", checkpointPath,
		"-pid-file", pidFilePath(r.actorDirs, containerName),
	)
	return r.buildArgs("restore", containerName, args...)
}

// We take a checkpoint only of the sandbox, but we need to call restore on each
// container, using the same checkpoint.
func (r *runsc) cmdRestore(ctx context.Context, out io.Writer, containerName, checkpointPath string) error {
	slog.InfoContext(ctx, "About to run runsc restore", slog.String("container", containerName))

	if err := r.writeSpec(containerName); err != nil {
		return fmt.Errorf("while writing the OCI spec for %q: %w", containerName, err)
	}

	cmd := r.command(ctx, r.restoreArgs(containerName, checkpointPath))
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("while running `runsc restore`: %w", err)
	}
	return nil
}

// cmdDelete deletes the containers in the given order with one runsc
// execution. runsc stops at the first container it fails to delete.
func (r *runsc) cmdDelete(ctx context.Context, containerNames ...string) error {
	cmd := r.command(ctx, r.buildArgs("delete", "", containerNames...))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	if err != nil {
		return fmt.Errorf("while running `runsc delete`: %w", err)
	}
	return nil
}

// cmdKill sends signal to the given container's process(es) inside the gVisor
// sandbox. Used during graceful shutdown to propagate SIGTERM to the actor.
func (r *runsc) cmdKill(ctx context.Context, containerName, signal string) error {
	slog.InfoContext(ctx, "About to run runsc kill", slog.String("container", containerName), slog.String("signal", signal))

	cmd := r.command(ctx, r.buildArgs("kill", "", containerName, signal))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("while running `runsc kill`: %w", err)
	}
	return nil
}

// runWait runs `runsc wait [extraArgs...] <container>` and blocks until the
// waited-on condition completes.
func (r *runsc) runWait(ctx context.Context, containerName string, extraArgs ...string) error {
	cmd := r.command(ctx, r.buildArgs("wait", containerName, extraArgs...))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("while running `runsc wait`: %w", err)
	}
	return nil
}

// cmdWait blocks until the given container's process exits. Used during
// graceful shutdown to confirm the actor has stopped before ateworker exits.
func (r *runsc) cmdWait(ctx context.Context, containerName string) error {
	slog.InfoContext(ctx, "About to run runsc wait", slog.String("container", containerName))
	return r.runWait(ctx, containerName)
}

// cmdState returns the container's status, as `runsc state` prints it:
// running while the first process lives, stopped after it exits or when the
// sandbox is gone.
func (r *runsc) cmdState(ctx context.Context, containerName string) (string, error) {
	cmd := r.command(ctx, r.buildArgs("state", containerName))
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return "", fmt.Errorf("while running `runsc state`: %w", err)
	}
	var state struct {
		Status string `json:"status"`
	}
	if err := json.Unmarshal(out, &state); err != nil {
		return "", fmt.Errorf("while parsing `runsc state` output: %w", err)
	}
	return state.Status, nil
}

// cmdExitCode returns the exit code `runsc wait` prints for the container. It
// blocks while the container runs.
func (r *runsc) cmdExitCode(ctx context.Context, containerName string) (int32, error) {
	cmd := r.command(ctx, r.buildArgs("wait", containerName))
	cmd.Stderr = os.Stderr
	out, err := cmd.Output()
	if err != nil {
		return 0, fmt.Errorf("while running `runsc wait`: %w", err)
	}
	var result struct {
		ExitStatus *int32 `json:"exitStatus"`
	}
	if err := json.Unmarshal(out, &result); err != nil {
		return 0, fmt.Errorf("while parsing `runsc wait` output: %w", err)
	}
	if result.ExitStatus == nil {
		return 0, fmt.Errorf("`runsc wait` printed no exit status: %q", out)
	}
	return *result.ExitStatus, nil
}

// cmdWaitRestore blocks until background page loading from `runsc restore -background` completes.
func (r *runsc) cmdWaitRestore(ctx context.Context, containerName string) error {
	return r.runWait(ctx, containerName, "-restore")
}

// cmdWaitFSRestore blocks until background filesystem page loading from
// `--fs-restore-image-path` completes for the given container.
func (r *runsc) cmdWaitFSRestore(ctx context.Context, containerName string) error {
	return r.runWait(ctx, containerName, "-fsrestore")
}
