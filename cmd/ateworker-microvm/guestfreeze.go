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
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// guestFreezeTimeout bounds freezing or thawing all of an actor's containers.
const guestFreezeTimeout = 5 * time.Second

// containerFreezer is the kata-agent calls that freeze and thaw guest
// containers. The agent freezes a container's cgroup, so its processes stop
// in the guest kernel while the agent and the rest of the guest keep running.
type containerFreezer interface {
	PauseContainer(ctx context.Context, containerID string) error
	ResumeContainer(ctx context.Context, containerID string) error
}

// restoredGuestAgent is the kata-agent calls activateRestoredGuest makes.
type restoredGuestAgent interface {
	containerFreezer
	guestClockSetter
	agentReseeder
}

// freezesForSnapshot reports whether a MEMORY snapshot on h is taken with the
// actor's containers frozen. Cloud Hypervisor does not advance an MSHV guest's
// clock across a restore, so on MSHV the containers stay frozen in the
// snapshot until the restore has reseeded the CRNG and set the clock. KVM
// guests keep a correct clock across a restore and are not frozen.
func freezesForSnapshot(h hypervisor) bool {
	return h == hypervisorMSHV
}

// errThawFailed marks a failed freeze whose rollback could not thaw a
// container it had frozen, so that container may still be frozen.
var errThawFailed = errors.New("could not thaw every guest container it froze")

// freezeGuestContainers freezes the containers ids in the guest. If one fails
// it thaws, best effort, the ones it froze and the failing one, whose freeze
// may have applied with only its reply lost, and returns the error. When a
// container may still be frozen after that, the error also wraps
// errThawFailed: an earlier one did not thaw, or the failing one did not thaw
// for any reason other than the agent's refusal to thaw a container that is
// not frozen. timeout bounds the freeze, and the rollback gets as long again.
//
// PauseContainer returns once kata-agent has written the container's
// cgroup.freeze. It does not wait for cgroup.events to report frozen, and the
// agent has no call that reads it, so the freeze can still be finishing when
// this returns. The guest kernel's cgroup v2 freezer traps a task in the
// frozen cgroup before the task returns to user mode, but a syscall already in
// progress can continue in the kernel and may finish after the VM resumes.
func freezeGuestContainers(ctx context.Context, ac containerFreezer, ids []string, timeout time.Duration) error {
	fctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for i, id := range ids {
		err := ac.PauseContainer(fctx, id)
		if err == nil {
			continue
		}
		freezeErr := fmt.Errorf("while freezing guest container %q: %w", id, err)
		// The freeze context may be what expired; the rollback gets its own.
		tctx, tcancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer tcancel()
		var thawErrs []error
		if terr := ac.ResumeContainer(tctx, id); terr != nil && !agentRefusedNotFrozen(terr) {
			thawErrs = append(thawErrs, fmt.Errorf("while thawing guest container %q: %w", id, terr))
		}
		if terr := thawEach(tctx, ac, ids[:i]); terr != nil {
			thawErrs = append(thawErrs, terr)
		}
		if len(thawErrs) > 0 {
			return fmt.Errorf("%w, and %w: %w", freezeErr, errThawFailed, errors.Join(thawErrs...))
		}
		return freezeErr
	}
	return nil
}

// agentRefusedNotFrozen reports whether err is the kata-agent's refusal to
// thaw a container that is not frozen: rustjail's LinuxContainer.resume fails
// with "container status is: <state>, not paused", which the agent sends as
// INTERNAL. Only that proves the container runs; any other error, a timeout or
// a lost connection among them, leaves it possibly frozen. The message is from
// kata 4.4.0:
// https://github.com/kata-containers/kata-containers/blob/f9cbda4d235b345340bf461e4aaba8c89e841d8d/src/agent/rustjail/src/container.rs#L327-L331
func agentRefusedNotFrozen(err error) bool {
	return status.Code(err) == codes.Internal && strings.Contains(err.Error(), "not paused")
}

// thawEach thaws every container in ids, continuing past failures, and
// returns them joined.
func thawEach(ctx context.Context, ac containerFreezer, ids []string) error {
	var errs []error
	for _, id := range ids {
		if err := ac.ResumeContainer(ctx, id); err != nil {
			errs = append(errs, fmt.Errorf("while thawing guest container %q: %w", id, err))
		}
	}
	return errors.Join(errs...)
}

// thawGuestContainers thaws the containers ids of a restored guest, stopping
// at the first failure. The restore then fails and its VM is stopped. To
// limit what runs until then, a failure re-freezes, best effort, the ones
// already thawed and the failing one, whose thaw may have applied with only
// its reply lost; a container whose re-freeze fails runs until the VM stops.
// timeout bounds the thaw, and the re-freeze gets as long again.
func thawGuestContainers(ctx context.Context, ac containerFreezer, ids []string, timeout time.Duration) error {
	tctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	for i, id := range ids {
		err := ac.ResumeContainer(tctx, id)
		if err == nil {
			continue
		}
		fctx, fcancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
		defer fcancel()
		for _, thawed := range ids[:i+1] {
			if ferr := ac.PauseContainer(fctx, thawed); ferr != nil && thawed != id {
				slog.WarnContext(ctx, "Failed to re-freeze a guest container after a failed thaw; it may run until the restore tears the VM down",
					slog.String("container", thawed), slog.Any("err", ferr))
			}
		}
		return fmt.Errorf("while thawing guest container %q: %w", id, err)
	}
	return nil
}

// activateRestoredGuest resumes a restored guest's vCPUs, dials its
// kata-agent, and readies the guest for its containers: it reseeds the CRNG
// and, on MSHV, sets the clock and then asks the agent to thaw the containers
// guestQuiesce asked it to freeze (see freezesForSnapshot). On MSHV the reseed
// and the clock set finish before the thaw request. A task that returns from
// the kernel while its freeze is requested is trapped before it reaches user
// mode, but a syscall already in progress at the checkpoint can continue in
// the kernel and may finish after the resume (see freezeGuestContainers).
// On KVM only the CRNG is reseeded, and the containers run from the resume
// on, so a workload can read the snapshot's entropy until the reseed lands.
//
// A failure fails the restore, and the caller stops the VM. The resume, dial,
// reseed and clock set report their failures through restoreGuestReadyError.
// A step before the thaw fails with every container still frozen; a failed
// thaw re-freezes, best effort, the ones already thawed, so a failed re-freeze
// can leave some running until the VM stops. The agent is returned whenever
// the dial succeeded, so the caller can close it. If only a fresh connection
// from reseedDial answers the reseed (see reseedGuestCRNG), that connection
// is returned and serves the clock set and the thaw. reseeded is when the
// reseed finished, read from now, and is zero if it did not finish. actorUID
// only labels log lines.
func activateRestoredGuest[A restoredGuestAgent](ctx context.Context, h hypervisor, actorUID string, resumeVM func(context.Context) error, dial, reseedDial func(context.Context) (A, error), ids []string, now func() time.Time) (ac A, reseeded time.Time, err error) {
	if err := resumeVM(ctx); err != nil {
		return ac, reseeded, restoreGuestReadyError(ctx, "resuming restored guest", err)
	}
	ac, err = dial(ctx)
	if err != nil {
		return ac, reseeded, restoreGuestReadyError(ctx, "dialing kata-agent after resume", err)
	}
	active, err := reseedGuestCRNG(ctx, actorUID, ac, reseedDial)
	if err != nil {
		return ac, reseeded, restoreGuestReadyError(ctx, "reseeding guest CRNG", err)
	}
	ac = active
	reseeded = now()
	if err := syncGuestClock(ctx, h, ac, now, guestClockTimeout); err != nil {
		return ac, reseeded, restoreGuestReadyError(ctx, "setting the guest clock", err)
	}
	if freezesForSnapshot(h) {
		if err := thawGuestContainers(ctx, ac, ids, guestFreezeTimeout); err != nil {
			return ac, reseeded, err
		}
	}
	return ac, reseeded, nil
}

// guestQuiesce freezes a guest's containers for a checkpoint at scope. On a
// backend that freezes for a MEMORY snapshot (freezesForSnapshot) it freezes
// the containers ids through ac before the checkpoint deactivates the actor's
// tunnel and pauses the VM, so the snapshot holds them frozen. Elsewhere it
// does nothing.
//
// Once the freeze succeeds nothing in the checkpoint thaws the containers,
// whatever fails after it: a VM pause that returns an error may still apply,
// and a thaw racing it could leave the VM paused with its containers
// runnable. Only a restore, in a new VM, thaws them, so the VM's record that
// they are frozen stays true for a retry.
type guestQuiesce struct {
	h     hypervisor
	scope ateworkerpb.SnapshotFidelity
	ac    containerFreezer
	ids   []string
	// containersFrozen is the VM's record that a checkpoint has frozen every
	// container in ids (runningActor.checkpointFrozeContainers). It outlives a
	// failed checkpoint, since nothing thaws them until a new VM restores.
	// Must not be nil.
	containersFrozen *bool
}

// errFreezeUnchanged marks a failed freeze that left every container as it
// was: the VM state read failed, or the rollback thawed every container the
// freeze touched. A retry of the checkpoint can freeze them again.
var errFreezeUnchanged = errors.New("guest containers left running")

// freeze checks that the VM runs and freezes the guest's containers, if this
// checkpoint does that (freezes). Its caller has waited for the VM's API.
//
// A failed VM state read, or a failed freeze whose rollback thawed every
// container, wraps errFreezeUnchanged. It does not when the actor has no
// kata-agent connection, which only a torn-down VM lacks; when it finds the
// VM paused without a recorded freeze, since its containers may be runnable
// and its agent could not freeze them; or when the rollback may have left a
// container frozen (errThawFailed).
func (q *guestQuiesce) freeze(ctx context.Context, vmPaused func(context.Context) (bool, error)) error {
	if !q.freezes() {
		return nil
	}
	if q.ac == nil {
		return errors.New("while freezing guest containers: the actor has no kata-agent connection")
	}
	paused, err := vmPaused(ctx)
	if err != nil {
		return fmt.Errorf("while reading the guest's VM state: %w: %w", errFreezeUnchanged, err)
	}
	if paused {
		return errors.New("while freezing guest containers: the guest's VM is paused, but no checkpoint froze its containers")
	}
	if err := freezeGuestContainers(ctx, q.ac, q.ids, guestFreezeTimeout); err != nil {
		if errors.Is(err, errThawFailed) {
			return err
		}
		return fmt.Errorf("%w: %w", errFreezeUnchanged, err)
	}
	*q.containersFrozen = true
	return nil
}

// freezes reports whether this checkpoint freezes the guest's containers: a
// MEMORY snapshot on a backend that freezes for one, unless an earlier attempt
// of this checkpoint froze them. Those are still frozen, whether or not that
// attempt's VM pause applied.
func (q *guestQuiesce) freezes() bool {
	return q.scope == ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY && freezesForSnapshot(q.h) && !*q.containersFrozen
}
