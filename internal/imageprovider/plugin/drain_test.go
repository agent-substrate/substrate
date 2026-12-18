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

package plugin

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/internal/imageprovider/client"
)

func TestDriverDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithDrainTimeout(time.Hour))
		const inUse, idle = "example.com/in-use:v1", "example.com/idle:v1"
		prepare(t, d, inUse, "in-use")
		prepare(t, d, idle, "idle")
		release(t, d, "idle")

		drained := make(chan bool)
		go func() { drained <- d.Drain(t.Context()) }()
		synctest.Wait()

		if !d.Draining() {
			t.Error("Draining = false after Drain started")
		}
		if exists(workDirOf(d, idle)) {
			t.Error("an idle image is still mounted while draining")
		}
		if canProvide(t, d, inUse) {
			t.Error("CanProvide = true while draining")
		}
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: inUse, HolderID: "new", AuthKey: testAuthKey}); !errors.Is(err, client.ErrNotSupported) {
			t.Errorf("PrepareImage while draining = %v, want ErrNotSupported", err)
		}
		// Conflicting with an existing holder during drain must return
		// ErrHolderConflict rather than ErrNotSupported so callers do not
		// release the live holder.
		if _, err := d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: idle, HolderID: "in-use", AuthKey: testAuthKey}); !errors.Is(err, ErrHolderConflict) {
			t.Errorf("PrepareImage conflict while draining = %v, want ErrHolderConflict", err)
		}
		select {
		case <-drained:
			t.Fatal("Drain returned with a holder")
		default:
		}

		release(t, d, "in-use")
		if !<-drained {
			t.Error("Drain = false after the last holder was released")
		}
		if exists(workDirOf(d, inUse)) {
			t.Error("an image is still mounted after its last holder was released while draining")
		}
	})
}

// Drain returns when a preparation in flight fails and leaves no holder.
func TestDriverDrainAfterFailedPrepare(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		block := make(chan struct{})
		d, _ := newTestDriver(t, WithDrainTimeout(time.Hour), WithLayerMounter(func(context.Context, *MountEnv) (*MountedLayers, error) {
			<-block
			return nil, errors.New("boom")
		}))
		go func() {
			_, _ = d.PrepareImage(t.Context(), rootA(d), &client.PrepareRequest{ImageRef: "example.com/app:v1", HolderID: "a", AuthKey: testAuthKey})
		}()
		synctest.Wait()

		drained := make(chan bool)
		go func() { drained <- d.Drain(t.Context()) }()
		synctest.Wait()
		close(block)
		if !<-drained {
			t.Error("Drain = false after the only preparation failed")
		}
	})
}

func TestDriverDrainTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithDrainTimeout(time.Minute))
		prepare(t, d, "example.com/in-use:v1", "a")
		if d.Drain(t.Context()) {
			t.Error("Drain = true with a holder after the drain timeout")
		}
	})
}

// Drain does not return until the last image's overlay teardown finishes, not
// merely when d.holders becomes empty during unbind.
func TestDriverDrainWaitsForTeardownCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		d, _ := newTestDriver(t, WithDrainTimeout(time.Hour))
		const ref = "example.com/in-use:v1"
		prepare(t, d, ref, "a")
		overlayTarget := filepath.Join(workDirOf(d, ref), rootfsDir)

		inOverlayUnmount := make(chan struct{})
		releaseOverlay := make(chan struct{})
		mounts(d).unmountHook = func(target string) {
			if target == overlayTarget {
				close(inOverlayUnmount)
				<-releaseOverlay
			}
		}

		drained := make(chan bool, 1)
		go func() { drained <- d.Drain(t.Context()) }()
		synctest.Wait()

		relDone := make(chan struct{})
		go func() {
			release(t, d, "a")
			close(relDone)
		}()
		<-inOverlayUnmount
		synctest.Wait()

		select {
		case <-drained:
			t.Fatal("Drain returned while overlay teardown was still running")
		default:
		}
		close(releaseOverlay)
		<-relDone
		if !<-drained {
			t.Error("Drain = false after teardown finished")
		}
	})
}

// Drain waits for restored images with unknownRoots until ReconcileImages
// clears them and finishes tearing them down.
func TestDriverDrainWaitsForUnknownRoots(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const ref = "example.com/app:v1"
		d, snap := newTestDriver(t)
		prepare(t, d, ref, "a")
		if err := os.WriteFile(filepath.Join(workDirOf(d, ref), holdersFile), []byte("{"), 0o600); err != nil {
			t.Fatal(err)
		}
		nd := restartDriver(t, d, snap, WithDrainTimeout(time.Hour))

		drained := make(chan bool, 1)
		go func() { drained <- nd.Drain(t.Context()) }()
		synctest.Wait()

		select {
		case <-drained:
			t.Fatal("Drain returned while an image still had unknownRoots")
		default:
		}

		reconcile(t, nd, rootA(nd))
		if !<-drained {
			t.Error("Drain = false after unknownRoots was reconciled")
		}
	})
}
