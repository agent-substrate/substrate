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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"go.ate.dev/substrate/internal/actorlock"
	"go.ate.dev/substrate/internal/actorlog"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateworker"
	"go.ate.dev/substrate/internal/atunnel"
	"go.ate.dev/substrate/internal/atunnel/egress"
	"go.ate.dev/substrate/internal/atunnel/ingress"
	"go.ate.dev/substrate/internal/linuxsys"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/ocispec"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/roottest"
	"go.ate.dev/substrate/internal/workerstats"
	"golang.org/x/sys/unix"
	"google.golang.org/grpc/codes"
)

// fakeRunsc stands in for *runsc. containers is the set runsc has a record of;
// calls logs every command.
type fakeRunsc struct {
	containers map[string]bool
	calls      []string
}

func newFakeRunsc(containers ...string) *fakeRunsc {
	f := &fakeRunsc{containers: map[string]bool{}}
	for _, name := range containers {
		f.containers[name] = true
	}
	return f
}

// cmdDelete succeeds for a container runsc has no record of, as
// runsc delete -force does.
func (f *fakeRunsc) cmdDelete(_ context.Context, names ...string) error {
	f.calls = append(f.calls, "delete "+strings.Join(names, " "))
	for _, name := range names {
		delete(f.containers, name)
	}
	return nil
}

func (f *fakeRunsc) cmdKill(_ context.Context, name, signal string) error {
	f.calls = append(f.calls, "kill "+name+" "+signal)
	return nil
}

func (f *fakeRunsc) cmdWait(_ context.Context, name string) error {
	f.calls = append(f.calls, "wait "+name)
	return nil
}

func assertCalls(t *testing.T, f *fakeRunsc, want ...string) {
	t.Helper()
	if !slices.Equal(f.calls, want) {
		t.Errorf("runsc calls = %v, want %v", f.calls, want)
	}
}

var appContainers = []*ateworkerpb.Container{{Name: "app"}}

// cleanupContainers deletes the application containers before the sandbox,
// with one runsc command, whatever runsc still has a record of.
func TestCleanupContainers(t *testing.T) {
	tests := []struct {
		name    string
		present []string
	}{
		{name: "every container present", present: []string{"app", "_sandbox"}},
		{name: "sandbox already gone", present: []string{"app"}},
		{name: "everything already gone"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeRunsc(tc.present...)
			if err := cleanupContainers(context.Background(), f, appContainers); err != nil {
				t.Fatalf("cleanupContainers: %v", err)
			}
			assertCalls(t, f, "delete app _sandbox")
			if len(f.containers) != 0 {
				t.Errorf("containers survived cleanup: %v", slices.Sorted(maps.Keys(f.containers)))
			}
		})
	}
}

// The sandbox must outlive the deletes of the
// containers inside it, so stopping the actor leaves it to cleanup.
func TestStopContainersLeavesTheSandboxToCleanup(t *testing.T) {
	f := newFakeRunsc()
	stopContainers(context.Background(), f, appContainers)
	var want []string
	for _, c := range appContainers {
		want = append(want, "kill "+c.GetName()+" SIGKILL", "wait "+c.GetName())
	}
	assertCalls(t, f, want...)
}

func TestTerminateContainers(t *testing.T) {
	containers := []*ateworkerpb.Container{{Name: "app"}, {Name: "sidecar"}}
	tests := []struct {
		name          string
		sandboxExited bool
		wantStopCalls []string
	}{
		{name: "sandbox exited", sandboxExited: true},
		{
			name:          "sandbox exit unconfirmed",
			wantStopCalls: []string{"kill app SIGKILL", "wait app", "kill sidecar SIGKILL", "wait sidecar"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeRunsc("app", "sidecar", "_sandbox")
			if err := terminateContainers(context.Background(), f, containers, tc.sandboxExited); err != nil {
				t.Fatalf("terminateContainers: %v", err)
			}
			want := append(tc.wantStopCalls, "delete app sidecar _sandbox")
			assertCalls(t, f, want...)
		})
	}
}

func TestTeardownContainers(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deleteErr error
		// leaf, if set, holds the files the sandbox's cgroup leaf starts with.
		leaf map[string]string
		// checkpointLeaf simulates processes that could not leave checkpointing.
		checkpointLeaf map[string]string
		// wantKilled is what cgroup.kill holds afterwards.
		wantKilled string
		// wantReleased is whether runsc's records are dropped.
		wantReleased bool
		// wantAppLeafRemoved is whether the app container's empty leaf is
		// removed.
		wantAppLeafRemoved bool
		// wantCkptKilled is what the checkpoint cgroup's cgroup.kill holds
		// afterwards.
		wantCkptKilled string
		wantErr        bool
	}{{
		name:               "deleted",
		wantReleased:       true,
		wantAppLeafRemoved: true,
	}, {
		name:               "records missing, sandbox kill failed",
		leaf:               map[string]string{"cgroup.kill": ""},
		wantKilled:         "1",
		wantAppLeafRemoved: true,
		wantErr:            true,
	}, {
		name:               "delete failed, no sandbox leaf",
		deleteErr:          errors.New("exit status 128"),
		wantReleased:       true,
		wantAppLeafRemoved: true,
	}, {
		// A missing cgroup.events fails the wait for the leaf to empty, as a
		// sandbox that does not die would. The app leaf is still removed.
		name:               "delete and kill failed",
		deleteErr:          errors.New("exit status 128"),
		leaf:               map[string]string{"cgroup.kill": ""},
		wantKilled:         "1",
		wantAppLeafRemoved: true,
		wantErr:            true,
	}, {
		name:               "checkpoint kill failed",
		checkpointLeaf:     map[string]string{"cgroup.kill": ""},
		wantAppLeafRemoved: true,
		wantCkptKilled:     "1",
		wantErr:            true,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			s := &AteWorkerService{cgroupRoot: t.TempDir()}
			leaf := s.sandboxLeaf(testActor.UID)
			if tc.leaf != nil {
				if err := os.Mkdir(leaf, 0o755); err != nil {
					t.Fatal(err)
				}
				writeCgroupFiles(t, leaf, tc.leaf)
			}
			appLeaf := s.containerLeaf(testActor.UID, "app")
			if err := os.Mkdir(appLeaf, 0o755); err != nil {
				t.Fatal(err)
			}
			ckpt := checkpointCgroupDir(s.cgroupRoot, testActor.UID)
			if tc.checkpointLeaf != nil {
				if err := os.Mkdir(ckpt, 0o755); err != nil {
					t.Fatal(err)
				}
				writeCgroupFiles(t, ckpt, tc.checkpointLeaf)
			}
			actorDirs := &ateworkerpb.ActorDirs{RootDir: t.TempDir(), OciBundleDir: t.TempDir()}
			record := filepath.Join(runscStateDir(actorDirs), "app")
			if err := os.MkdirAll(record, 0o700); err != nil {
				t.Fatal(err)
			}

			stopped, err := s.teardownContainers(context.Background(), testActor.UID, actorDirs, []string{"app"}, func() error { return tc.deleteErr })
			if (err != nil) != tc.wantErr {
				t.Fatalf("teardownContainers() = %v, want error %t", err, tc.wantErr)
			}
			if stopped != tc.wantReleased {
				t.Errorf("teardownContainers stopped = %t, want %t", stopped, tc.wantReleased)
			}
			if tc.leaf != nil {
				if got, err := os.ReadFile(filepath.Join(leaf, "cgroup.kill")); err != nil || string(got) != tc.wantKilled {
					t.Errorf("cgroup.kill = %q, %v; want %q", got, err, tc.wantKilled)
				}
			}
			if _, err := os.Stat(record); os.IsNotExist(err) != tc.wantReleased {
				t.Errorf("runsc record stat error = %v, want released %t", err, tc.wantReleased)
			}
			if _, err := os.Stat(appLeaf); os.IsNotExist(err) != tc.wantAppLeafRemoved {
				t.Errorf("app leaf stat error = %v, want removed %t", err, tc.wantAppLeafRemoved)
			}
			if tc.checkpointLeaf != nil {
				if got, err := os.ReadFile(filepath.Join(ckpt, "cgroup.kill")); err != nil || string(got) != tc.wantCkptKilled {
					t.Errorf("checkpoint cgroup.kill = %q, %v; want %q", got, err, tc.wantCkptKilled)
				}
			}
		})
	}
}

func terminationFixture(t *testing.T) (*AteWorkerService, *hostedActor, *ateworkerpb.ActorDirs, []string) {
	t.Helper()
	attribution := testActor
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	hosted := &hostedActor{attribution: attribution, ctx: ctx, cancel: cancel}
	dirs := &ateworkerpb.ActorDirs{RootDir: t.TempDir(), OciBundleDir: t.TempDir()}
	markers := []string{filepath.Join(runscStateDir(dirs), "state"), pidFilePath(dirs, ocispec.SandboxID)}
	for _, path := range markers {
		if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("retained"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s := &AteWorkerService{
		cgroupRoot: t.TempDir(),
		actors:     map[string]*hostedActor{attribution.UID: hosted},
		flags:      &flagStore{cfg: &flagConfig{}},
		tunnel:     &atunnel.Tunnel{Ingress: &ingress.Server{}, Egress: &egress.Proxy{}},
	}
	return s, hosted, dirs, markers
}

func assertTerminationRetained(t *testing.T, s *AteWorkerService, hosted *hostedActor, markers []string) {
	t.Helper()
	if s.lookupActor(hosted.attribution.UID) != hosted || hosted.ctx.Err() != nil {
		t.Error("failed termination discarded the hosted actor")
	}
	for _, path := range markers {
		if data, err := os.ReadFile(path); err != nil || string(data) != "retained" {
			t.Errorf("failed termination discarded %s: data=%q err=%v", path, data, err)
		}
	}
}

func TestTerminateWorkloadRetainsStateUntilCgroupsAreRemoved(t *testing.T) {
	for _, leaf := range []string{"_sandbox", "_ckpt"} {
		t.Run(leaf, func(t *testing.T) {
			s, hosted, dirs, markers := terminationFixture(t)
			uid := hosted.attribution.UID
			cgroupDir := filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(uid, leaf))
			if err := os.Mkdir(cgroupDir, 0o755); err != nil {
				t.Fatal(err)
			}
			remaining := filepath.Join(cgroupDir, "remaining")
			if err := os.WriteFile(remaining, []byte("remaining"), 0o600); err != nil {
				t.Fatal(err)
			}
			runscPath := filepath.Join(t.TempDir(), "missing-runsc")
			for range 2 {
				if err := s.terminateWorkload(context.Background(), hosted.attribution.Ref, uid, runscPath, dirs, appContainers, false); err == nil {
					t.Fatal("termination succeeded despite failed cleanup")
				}
				assertTerminationRetained(t, s, hosted, markers)
			}
			if err := os.Remove(remaining); err != nil {
				t.Fatal(err)
			}
			// Successful fallback cleanup completes termination despite runsc errors.
			if err := s.terminateWorkload(context.Background(), hosted.attribution.Ref, uid, runscPath, dirs, appContainers, false); err != nil {
				t.Fatalf("termination after cgroup removal: %v", err)
			}
			if s.lookupActor(uid) != nil {
				t.Error("termination retained the actor after cgroups were removed")
			}
			for _, path := range markers {
				if _, err := os.Stat(path); !os.IsNotExist(err) {
					t.Errorf("termination retained %s: %v", path, err)
				}
			}
		})
	}
}

func TestTerminateWorkloadRetainsLiveSandboxWithoutCgroups(t *testing.T) {
	s, hosted, dirs, markers := terminationFixture(t)
	cmd, sandbox := startFakeSandbox(t)
	fd, err := unix.FcntlInt(uintptr(sandbox.pidfd), unix.F_DUPFD_CLOEXEC, 0)
	if err != nil {
		t.Fatal(err)
	}
	hosted.sandbox = &sandboxProcess{pid: sandbox.pid, pidfd: fd}
	t.Cleanup(func() {
		if hosted.sandbox != nil {
			hosted.sandbox.Close()
			hosted.sandbox = nil
		}
	})
	runscPath := filepath.Join(t.TempDir(), "missing-runsc")
	uid := hosted.attribution.UID
	if err := s.terminateWorkload(context.Background(), hosted.attribution.Ref, uid, runscPath, dirs, appContainers, false); err == nil {
		t.Fatal("termination succeeded with a live sandbox")
	}
	assertTerminationRetained(t, s, hosted, markers)
	if err := cmd.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = cmd.Wait()
	_ = s.terminateWorkload(context.Background(), hosted.attribution.Ref, uid, runscPath, dirs, appContainers, false)
	if s.lookupActor(uid) != nil {
		t.Error("termination retained the actor after sandbox exit")
	}
}

func TestCheckpointRetriesRetainedCleanup(t *testing.T) {
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = t.TempDir()
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })
	synctest.Test(t, func(t *testing.T) {
		s, hosted, dirs, markers := terminationFixture(t)
		uid := hosted.attribution.UID
		s.locks, s.inFlight = actorlock.New(), actorlock.NewInFlight()
		s.maxActors = 1
		s.actorLogger = actorlog.NewActorLogger(io.Discard, false)
		hosted.usage = workerstats.NewActivation(time.Now(), false)
		hosted.session = &workloadSession{}
		rec := withUsageRecorder(s)
		leaf := s.sandboxLeaf(uid)
		mustMkdir(t, leaf)
		const remaining = "remaining"
		blocker := filepath.Join(leaf, remaining)
		mustWrite(t, blocker, remaining)
		actorDirs := testDirs()
		actorDirs.RootDir, actorDirs.OciBundleDir = dirs.RootDir, dirs.OciBundleDir
		actorDirs.CheckpointDir = t.TempDir()
		actorDirs.SandboxAssetsDir = nodepath.ActorSandboxAssetsDir(uid)
		mustMkdir(t, actorDirs.SandboxAssetsDir)
		runscPath := filepath.Join(actorDirs.SandboxAssetsDir, "runsc")
		truePath, err := exec.LookPath("true")
		if err != nil {
			t.Fatal(err)
		}
		fixture, err := os.ReadFile(truePath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(runscPath, fixture, 0o700); err != nil {
			t.Fatal(err)
		}
		caller, cancel := context.WithCancel(t.Context())
		defer cancel()
		req := &ateworkerpb.CheckpointWorkloadRequest{
			Atespace: hosted.attribution.Ref.Atespace, ActorName: hosted.attribution.Ref.Name,
			ActorUid: uid, Spec: testSpec(), ActorDirs: actorDirs, RunscPath: runscPath,
			Fidelity: ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS,
		}
		if _, err := s.CheckpointWorkload(caller, req); err != nil {
			t.Fatal(err)
		}
		cancel()
		synctest.Wait()
		assertTerminationRetained(t, s, hosted, markers)
		// A caller retry must keep a completed snapshot while teardown retries.
		const snapshotFile = "rootfs.bin"
		mustWrite(t, filepath.Join(actorDirs.CheckpointDir, snapshotFile), "snapshot")
		completed := &ateworkerpb.CheckpointWorkloadResponse{SnapshotFiles: []string{snapshotFile}}
		if err := ateworker.RecordCheckpoint(actorDirs.CheckpointDir, s.bootID, req.GetFidelity(), completed); err != nil {
			t.Fatal(err)
		}
		resp, err := s.CheckpointWorkload(t.Context(), req)
		if err != nil || !slices.Equal(resp.GetSnapshotFiles(), completed.GetSnapshotFiles()) {
			t.Fatalf("retried checkpoint = %v, %v; want completed snapshot", resp, err)
		}
		req.Fidelity = ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
		if _, err := s.CheckpointWorkload(t.Context(), req); apierror.Code(err) != codes.FailedPrecondition {
			t.Fatalf("checkpoint with different fidelity = %v, want FailedPrecondition", err)
		}
		req.Fidelity = ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
		if _, err := os.Stat(filepath.Join(actorDirs.CheckpointDir, snapshotFile)); err != nil {
			t.Fatalf("retried checkpoint deleted its snapshot: %v", err)
		}
		if _, _, err := s.admitActor(resources.ActorAttribution{UID: otherActorUID}, "", 0); err == nil {
			t.Fatal("retained execution released capacity")
		}
		// Atelet can remove runtime files after the checkpoint returns.
		if err := os.Remove(runscPath); err != nil {
			t.Fatal(err)
		}
		if err := resetRunscStateAndPidFileDirs(actorDirs); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		select {
		case <-hosted.ctx.Done():
		case <-time.After(5 * time.Second):
			t.Fatal("checkpoint cleanup did not release the actor")
		}
		synctest.Wait()
		if s.lookupActor(uid) != nil {
			t.Fatal("checkpoint cleanup retained the actor")
		}
		if _, err := os.Stat(leaf); !os.IsNotExist(err) {
			t.Errorf("checkpoint cleanup retained its cgroup: %v", err)
		}
		if got := rec.Kinds(); len(got) != 1 || got[0] != ateattr.StatsKindFinal {
			t.Errorf("usage records = %v, want one final record", got)
		}
		next, _, err := s.admitActor(resources.ActorAttribution{UID: otherActorUID}, "", 0)
		if err != nil {
			t.Fatalf("checkpoint cleanup did not release capacity: %v", err)
		}
		t.Cleanup(next.cancel)
	})
}

func TestCheckpointCleanupDoesNotStopReplacement(t *testing.T) {
	for _, sameWorker := range []bool{true, false} {
		t.Run(fmt.Sprintf("sameWorker=%t", sameWorker), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				s, hosted, dirs, markers := terminationFixture(t)
				s.locks = actorlock.New()
				hosted.usage = workerstats.NewActivation(time.Now(), false)
				withUsageRecorder(s)
				uid := hosted.attribution.UID
				if !s.locks.Lock(t.Context(), uid) {
					t.Fatal("could not lock the actor")
				}
				s.retryTermination(hosted, dirs, appContainers)
				s.retryTermination(hosted, dirs, appContainers)
				synctest.Wait()
				next := s
				if !sameWorker {
					next = &AteWorkerService{actors: map[string]*hostedActor{}, maxActors: 1, cgroupRoot: t.TempDir()}
				}
				replacement, _, err := next.admitActor(hosted.attribution, "", 0)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(replacement.cancel)
				// Workers on a node share these files, but have separate cgroups.
				if err := resetRunscStateAndPidFileDirs(dirs); err != nil {
					t.Fatal(err)
				}
				for _, path := range markers {
					mustWrite(t, path, "retained")
				}
				leaf := next.sandboxLeaf(uid)
				mustMkdir(t, leaf)
				s.locks.Unlock(uid)
				synctest.Wait()
				assertTerminationRetained(t, next, replacement, markers)
				if _, err := os.Stat(leaf); err != nil {
					t.Errorf("cleanup removed the replacement's cgroup: %v", err)
				}
				if !sameWorker && s.lookupActor(uid) != nil {
					t.Error("old worker retained the actor after local cleanup")
				}
			})
		})
	}
}

func TestCheckpointCleanupRetryBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s, hosted, dirs, markers := terminationFixture(t)
		s.locks = actorlock.New()
		s.maxActors = 1
		hosted.usage = workerstats.NewActivation(time.Now(), false)
		rec := withUsageRecorder(s)
		uid := hosted.attribution.UID
		leaf := s.sandboxLeaf(uid)
		mustMkdir(t, leaf)
		const remaining = "remaining"
		blocker := filepath.Join(leaf, remaining)
		mustWrite(t, blocker, remaining)
		s.retryTermination(hosted, dirs, appContainers)
		synctest.Wait()
		assertTerminationRetained(t, s, hosted, markers)
		func() {
			if !s.locks.Lock(t.Context(), uid) {
				t.Fatal("could not lock the actor")
			}
			defer s.locks.Unlock(uid)
			// Fake time includes the retry's wait for the actor lock.
			<-time.After(cleanupRetryBudget)
			synctest.Wait()
			if err := os.Remove(blocker); err != nil {
				t.Fatal(err)
			}
		}()
		// Repeated scheduling must not reset an activation's expired budget.
		s.retryTermination(hosted, dirs, appContainers)
		<-time.After(cleanupRetryInterval)
		synctest.Wait()
		assertTerminationRetained(t, s, hosted, markers)
		if _, err := os.Stat(leaf); err != nil {
			t.Errorf("expired retry removed its cgroup: %v", err)
		}
		if _, _, err := s.admitActor(resources.ActorAttribution{UID: otherActorUID}, "", 0); err == nil {
			t.Error("expired retry released capacity")
		}
		if got := rec.Kinds(); len(got) != 0 {
			t.Errorf("usage records = %v, want no final record for retained execution", got)
		}
	})
}

type cancelStartupLog struct{ cancel context.CancelFunc }

func (w cancelStartupLog) Write(p []byte) (int, error) {
	if bytes.Contains(p, []byte("cancel-startup")) {
		w.cancel()
	}
	return len(p), nil
}

func TestFailedStartupVerifiesCleanup(t *testing.T) {
	roottest.Require(t, "creates actor network namespaces")
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = t.TempDir()
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })
	fixture, err := os.ReadFile("testdata/fail-create.sh")
	if err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"Run", "Restore"} {
		for _, blocked := range []bool{false, true} {
			for _, canceled := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/blocked=%t/canceled=%t", operation, blocked, canceled), func(t *testing.T) {
					ctx, cancel := context.WithCancel(t.Context())
					defer cancel()
					proxy, err := egress.New(linuxsys.TCPOriginalDestination)
					if err != nil {
						t.Fatal(err)
					}
					s := &AteWorkerService{
						locks:       actorlock.New(),
						inFlight:    actorlock.NewInFlight(),
						actors:      map[string]*hostedActor{},
						maxActors:   1,
						cgroupRoot:  t.TempDir(),
						flags:       &flagStore{cfg: &flagConfig{}},
						tunnel:      &atunnel.Tunnel{Ingress: &ingress.Server{}, Egress: proxy, EgressPort: 18080},
						actorLogger: actorlog.NewActorLogger(cancelStartupLog{cancel}, false),
					}
					s.epoch.Store(1)
					t.Cleanup(func() {
						if err := s.unhostActor(context.Background(), testActor.UID); err != nil {
							t.Error(err)
						}
					})
					dirs := testDirs()
					dirs.RootDir = t.TempDir()
					dirs.OciBundleDir = filepath.Join(dirs.RootDir, "bundles")
					dirs.RestoreDir = filepath.Join(dirs.RootDir, "restore")
					if err := os.MkdirAll(dirs.SandboxAssetsDir, 0o700); err != nil {
						t.Fatal(err)
					}
					runscPath := filepath.Join(dirs.SandboxAssetsDir, "runsc")
					if err := os.WriteFile(runscPath, fixture, 0o700); err != nil {
						t.Fatal(err)
					}
					cgroupDir := filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(testActor.UID, ocispec.SandboxID))
					t.Setenv("CLEANUP_TEST_CGROUP", cgroupDir)
					t.Setenv("CLEANUP_TEST_BLOCKED", strconv.FormatBool(blocked))
					t.Setenv("CLEANUP_TEST_CANCEL", strconv.FormatBool(canceled))
					switch operation {
					case "Run":
						req := validRunRequest()
						req.ActorDirs, req.RunscPath = dirs, runscPath
						_, err = s.RunWorkload(ctx, req)
					case "Restore":
						req := validRestoreRequest()
						req.ActorDirs, req.RunscPath = dirs, runscPath
						req.Fidelity = ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
						_, err = s.RestoreWorkload(ctx, req)
					}
					if err == nil || !strings.Contains(err.Error(), "while creating the sandbox") {
						t.Fatalf("startup returned %v, want sandbox create failure", err)
					}
					if _, markerErr := os.Stat(cgroupDir + ".created"); markerErr != nil {
						t.Fatalf("startup did not reach the runtime fixture: %v; startup error: %v", markerErr, err)
					}
					if canceled && ctx.Err() == nil {
						t.Fatal("startup did not reach the cancellation barrier")
					}
					markers := []string{filepath.Join(runscStateDir(dirs), "state"), pidFilePath(dirs, ocispec.SandboxID)}
					if blocked {
						hosted := s.lookupActor(testActor.UID)
						if hosted == nil {
							t.Fatal("failed startup discarded the actor before cgroup removal")
						}
						assertTerminationRetained(t, s, hosted, markers)
						if !strings.Contains(err.Error(), "while removing") {
							t.Errorf("startup discarded the cgroup cleanup error: %v", err)
						}
						if err := os.Remove(filepath.Join(cgroupDir, "remaining")); err != nil {
							t.Fatal(err)
						}
						waitForCleanup(t, s, hosted)
						return
					}
					if s.lookupActor(testActor.UID) != nil {
						t.Error("failed startup retained the actor after execution cleanup")
					}
					for _, path := range append(markers, cgroupDir) {
						if _, err := os.Stat(path); !os.IsNotExist(err) {
							t.Errorf("failed startup retained %s: %v", path, err)
						}
					}
				})
			}
		}
	}
}

func waitForCleanup(t *testing.T, s *AteWorkerService, hosted *hostedActor) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	select {
	case <-hosted.ctx.Done():
	case <-ctx.Done():
		t.Fatal("worker did not release its actor")
	}
	// Unhosting cancels the activation before closing its network.
	uid := hosted.attribution.UID
	if !s.locks.Lock(ctx, uid) {
		t.Fatal("worker did not finish cleanup")
	}
	defer s.locks.Unlock(uid)
	if s.lookupActor(uid) != nil {
		t.Error("worker kept the actor hosted after cleanup")
	}
}

// The retry releases a stopped actor even when its mounts cannot be detached,
// as a normal teardown does.
func TestCleanupRetryReleasesStoppedActorWhenUnmountFails(t *testing.T) {
	s, hosted, dirs, _ := terminationFixture(t)
	s.locks = actorlock.New()
	// Unmounting refuses a relative path.
	dirs.OciBundleDir = "bundles"

	s.retryTermination(hosted, dirs, nil)

	waitForCleanup(t, s, hosted)
}

// A startup that stops the previous activation and then fails before hosting
// its replacement must not leave the stopped activation holding a slot.
func TestFailedStartupReleasesStoppedExecution(t *testing.T) {
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = t.TempDir()
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })
	for _, operation := range []string{"Run", "Restore"} {
		t.Run(operation, func(t *testing.T) {
			s, hosted, fixtureDirs, _ := terminationFixture(t)
			delete(s.actors, hosted.attribution.UID)
			hosted.attribution = testActor
			hosted.usage = workerstats.NewActivation(time.Now(), false)
			hosted.session = &workloadSession{}
			s.actors[testActor.UID] = hosted
			s.locks, s.inFlight = actorlock.New(), actorlock.NewInFlight()
			s.actorLogger = actorlog.NewActorLogger(io.Discard, false)
			s.epoch.Store(1)
			rec := withUsageRecorder(s)
			leaf := s.sandboxLeaf(testActor.UID)
			mustMkdir(t, leaf)

			dirs := testDirs()
			dirs.OciBundleDir = fixtureDirs.OciBundleDir
			// A file in place of the actor's root fails the runtime state
			// reset, which runs after the previous sandbox is stopped.
			dirs.RootDir = filepath.Join(t.TempDir(), "root")
			mustWrite(t, dirs.RootDir, "")
			if err := os.MkdirAll(dirs.SandboxAssetsDir, 0o700); err != nil {
				t.Fatal(err)
			}
			runscPath := filepath.Join(dirs.SandboxAssetsDir, "runsc")
			mustWrite(t, runscPath, "")

			var err error
			switch operation {
			case "Run":
				req := validRunRequest()
				req.ActorDirs, req.RunscPath = dirs, runscPath
				_, err = s.RunWorkload(t.Context(), req)
			case "Restore":
				req := validRestoreRequest()
				req.ActorDirs, req.RunscPath = dirs, runscPath
				_, err = s.RestoreWorkload(t.Context(), req)
			}

			if err == nil || !strings.Contains(err.Error(), runscStateDir(dirs)) {
				t.Fatalf("startup returned %v, want the runtime state reset failure", err)
			}
			if _, statErr := os.Stat(leaf); !os.IsNotExist(statErr) {
				t.Errorf("startup kept the previous sandbox cgroup: %v", statErr)
			}
			if s.lookupActor(testActor.UID) != nil || hosted.ctx.Err() == nil {
				t.Error("failed startup kept the stopped activation hosted")
			}
			if got := rec.Kinds(); len(got) != 1 || got[0] != ateattr.StatsKindFinal {
				t.Errorf("usage records = %v, want one final record", got)
			}
		})
	}
}

func TestStartupPreservesUnverifiedExecution(t *testing.T) {
	origActorsDir := nodepath.ActorsDir
	nodepath.ActorsDir = t.TempDir()
	t.Cleanup(func() { nodepath.ActorsDir = origActorsDir })
	for _, operation := range []string{"Run", "Restore"} {
		for _, blocked := range []string{"_sandbox", "_ckpt", "app", "live sandbox"} {
			t.Run(operation+"/"+blocked, func(t *testing.T) {
				s, hosted, fixtureDirs, markers := terminationFixture(t)
				delete(s.actors, hosted.attribution.UID)
				hosted.attribution = testActor
				s.actors[testActor.UID] = hosted
				s.locks, s.inFlight = actorlock.New(), actorlock.NewInFlight()
				s.actorLogger = actorlog.NewActorLogger(io.Discard, false)
				s.epoch.Store(1)
				if blocked == "live sandbox" {
					_, sandbox := startFakeSandbox(t)
					fd, err := unix.FcntlInt(uintptr(sandbox.pidfd), unix.F_DUPFD_CLOEXEC, 0)
					if err != nil {
						t.Fatal(err)
					}
					hosted.sandbox = &sandboxProcess{pid: sandbox.pid, pidfd: fd}
					t.Cleanup(func() {
						if hosted.sandbox != nil {
							hosted.sandbox.Close()
						}
					})
				} else {
					cgroupDir := filepath.Join(s.cgroupRoot, ocispec.GVisorCgroupLeaf(testActor.UID, blocked))
					if err := os.Mkdir(cgroupDir, 0o700); err != nil {
						t.Fatal(err)
					}
					if err := os.WriteFile(filepath.Join(cgroupDir, "remaining"), nil, 0o600); err != nil {
						t.Fatal(err)
					}
				}
				dirs := testDirs()
				dirs.RootDir, dirs.OciBundleDir = fixtureDirs.RootDir, fixtureDirs.OciBundleDir
				if err := os.MkdirAll(dirs.SandboxAssetsDir, 0o700); err != nil {
					t.Fatal(err)
				}
				runscPath := filepath.Join(dirs.SandboxAssetsDir, "runsc")
				if err := os.WriteFile(runscPath, nil, 0o700); err != nil {
					t.Fatal(err)
				}
				for range 2 {
					var err error
					switch operation {
					case "Run":
						req := validRunRequest()
						req.ActorDirs, req.RunscPath = dirs, runscPath
						_, err = s.RunWorkload(t.Context(), req)
					case "Restore":
						req := validRestoreRequest()
						req.ActorDirs, req.RunscPath = dirs, runscPath
						_, err = s.RestoreWorkload(t.Context(), req)
					}
					if err == nil {
						t.Fatal("startup replaced unverified execution")
					}
					wantError := "while removing"
					if blocked == "live sandbox" {
						wantError = "still running"
					}
					if !strings.Contains(err.Error(), wantError) {
						t.Fatalf("startup returned %v, want %q", err, wantError)
					}
					assertTerminationRetained(t, s, hosted, markers)
					if blocked == "live sandbox" && (hosted.sandbox == nil || hosted.sandbox.hasExited()) {
						t.Error("startup discarded the live sandbox pidfd")
					}
				}
			})
		}
	}
}
