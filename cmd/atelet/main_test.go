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
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/spf13/pflag"
	"go.ate.dev/substrate/cmd/atelet/internal/actordirs"
	"go.ate.dev/substrate/cmd/atelet/internal/ateletpath"
	"go.ate.dev/substrate/cmd/atelet/internal/snapshottracker"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/ateattr"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/atelet"
	"go.ate.dev/substrate/internal/imagecache"
	"go.ate.dev/substrate/internal/preview"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"go.ate.dev/substrate/internal/resources"
	"go.ate.dev/substrate/internal/serverboot"
	"go.ate.dev/substrate/pkg/objectstorage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/testing/protocmp"
	"google.golang.org/protobuf/types/known/emptypb"
)

const (
	snapshotOwnerUID = "3d7f1b62-8a04-4c19-b5e6-2f9c7a1d0e38"

	// Bucket-relative paths, as the object store keys them.
	testSnapshotPath   = "bucket/root/atespaces/ate-demo/actors/" + snapshotOwnerUID + "/snapshots/counter-1-snap"
	pausedSnapshotPath = "bucket/root/atespaces/ate-demo/actors/" + snapshotOwnerUID + "/snapshots/snap-1"

	testSnapshotURI   = "gs://" + testSnapshotPath
	pausedSnapshotURI = "gs://" + pausedSnapshotPath
)

// TestPortFlagDefault verifies the default value of the --port flag.
func TestPortFlagDefault(t *testing.T) {
	f := pflag.Lookup("port")
	if f == nil {
		t.Fatal("no --port flag registered")
	}
	if want := strconv.Itoa(atelet.DefaultPort); f.DefValue != want {
		t.Errorf("--port default = %q, want %q", f.DefValue, want)
	}
}

// The snapshot delay flags must be positive, the upload timeout must not be
// negative (0 turns it off), and the upload delay must not exceed the detach
// delay, which the defaults satisfy too.
func TestValidateSnapshotDelayFlags(t *testing.T) {
	setFlags := func(upload, detach, timeout, giveUp time.Duration) {
		*snapshotUploadDelay, *snapshotDetachDelay, *snapshotUploadTimeout, *snapshotReportGiveUpAfter = upload, detach, timeout, giveUp
	}
	t.Cleanup(func() {
		setFlags(snapshottracker.DefaultUploadDelay, snapshottracker.DefaultDetachDelay, snapshottracker.DefaultUploadTimeout, snapshottracker.DefaultReportGiveUpAfter)
	})

	for _, tc := range []struct {
		name                            string
		upload, detach, timeout, giveUp time.Duration
		wantErr                         bool
	}{
		{"defaults", snapshottracker.DefaultUploadDelay, snapshottracker.DefaultDetachDelay, snapshottracker.DefaultUploadTimeout, snapshottracker.DefaultReportGiveUpAfter, false},
		{"upload sooner than detach", time.Minute, time.Hour, 5 * time.Minute, time.Minute, false},
		{"upload as late as detach", time.Hour, time.Hour, 5 * time.Minute, time.Minute, false},
		{"upload later than detach", time.Hour, time.Minute, 5 * time.Minute, time.Minute, true},
		{"zero upload delay", 0, time.Hour, 5 * time.Minute, time.Minute, true},
		{"negative detach delay", time.Minute, -time.Minute, 5 * time.Minute, time.Minute, true},
		{"zero upload timeout", time.Minute, time.Hour, 0, time.Minute, false},
		{"negative upload timeout", time.Minute, time.Hour, -time.Minute, time.Minute, true},
		{"zero report give-up delay", time.Minute, time.Hour, 5 * time.Minute, 0, true},
		{"negative report give-up delay", time.Minute, time.Hour, 5 * time.Minute, -time.Minute, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setFlags(tc.upload, tc.detach, tc.timeout, tc.giveUp)
			if err := validateSnapshotDelayFlags(); (err != nil) != tc.wantErr {
				t.Errorf("upload=%v detach=%v timeout=%v giveUp=%v: err = %v, wantErr %v", tc.upload, tc.detach, tc.timeout, tc.giveUp, err, tc.wantErr)
			}
		})
	}
}

// --snapshot-upload-est-throughput-mib must be between 0, which adds no time
// for a snapshot's size, and maxSnapshotUploadEstMiBps, so its rate in bytes
// cannot overflow, and defaults to the tracker's default throughput in MiB/s.
func TestValidateSnapshotUploadEstThroughput(t *testing.T) {
	t.Cleanup(func() { *snapshotUploadEstMiBps = snapshottracker.DefaultUploadEstThroughput >> 20 })
	for _, tc := range []struct {
		mibps   int
		wantErr bool
	}{
		{snapshottracker.DefaultUploadEstThroughput >> 20, false},
		{1, false},
		{0, false},
		{maxSnapshotUploadEstMiBps, false},
		{maxSnapshotUploadEstMiBps + 1, true},
		{-1, true},
	} {
		*snapshotUploadEstMiBps = tc.mibps
		if err := validateSnapshotDelayFlags(); (err != nil) != tc.wantErr {
			t.Errorf("--snapshot-upload-est-throughput-mib=%d: err = %v, wantErr %v", tc.mibps, err, tc.wantErr)
		}
	}

	f := pflag.Lookup("snapshot-upload-est-throughput-mib")
	if f == nil {
		t.Fatal("no --snapshot-upload-est-throughput-mib flag registered")
	}
	if want := "100"; f.DefValue != want {
		t.Errorf("--snapshot-upload-est-throughput-mib default = %q, want %q", f.DefValue, want)
	}
}

// Upload, detach, and report worker flags must be at least 1, and each flag
// defaults to the tracker's default count.
func TestValidateSnapshotWorkerFlags(t *testing.T) {
	setFlags := func(upload, detach, report int) {
		*snapshotUploadWorkers, *snapshotDetachWorkers, *snapshotReportWorkers = upload, detach, report
	}
	t.Cleanup(func() {
		setFlags(snapshottracker.DefaultUploadWorkers, snapshottracker.DefaultDetachWorkers, snapshottracker.DefaultReportWorkers)
	})

	for _, tc := range []struct {
		name                   string
		upload, detach, report int
		wantErr                bool
	}{
		{"defaults", snapshottracker.DefaultUploadWorkers, snapshottracker.DefaultDetachWorkers, snapshottracker.DefaultReportWorkers, false},
		{"single worker each", 1, 1, 1, false},
		{"zero upload workers", 0, 2, 1, true},
		{"negative upload workers", -1, 2, 1, true},
		{"zero detach workers", 2, 0, 1, true},
		{"negative detach workers", 2, -1, 1, true},
		{"zero report workers", 2, 2, 0, true},
		{"negative report workers", 2, 2, -1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setFlags(tc.upload, tc.detach, tc.report)
			if err := validateSnapshotWorkerFlags(); (err != nil) != tc.wantErr {
				t.Errorf("upload=%d detach=%d report=%d: err = %v, wantErr %v", tc.upload, tc.detach, tc.report, err, tc.wantErr)
			}
		})
	}

	for name, want := range map[string]int{
		"snapshot-upload-workers": snapshottracker.DefaultUploadWorkers,
		"snapshot-detach-workers": snapshottracker.DefaultDetachWorkers,
		"snapshot-report-workers": snapshottracker.DefaultReportWorkers,
	} {
		f := pflag.Lookup(name)
		if f == nil {
			t.Errorf("no --%s flag registered", name)
			continue
		}
		if f.DefValue != strconv.Itoa(want) {
			t.Errorf("--%s default = %q, want %d", name, f.DefValue, want)
		}
	}
}

func TestSnapshotManifestActorMetadata(t *testing.T) {
	rec := sandboxAssetsRecord{
		Atespace:              "team-a",
		ActorName:             "actor-1",
		ActorUID:              "actor-uid",
		ActorTemplateAtespace: "templates",
		ActorTemplateName:     "agent",
		Fidelity:              ateattr.SnapshotFidelityMemory,
	}
	got, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"atespace":"team-a"`, `"actorName":"actor-1"`, `"actorUid":"actor-uid"`, `"actorTemplateAtespace":"templates"`, `"actorTemplateName":"agent"`, `"fidelity":"memory"`} {
		if !bytes.Contains(got, []byte(want)) {
			t.Errorf("manifest %s missing %s", got, want)
		}
	}
}

// TestSnapshotManifestFidelityAbsent pins that the on-node record written at
// Run/Restore, which has no fidelity, parses back with an empty fidelity and
// does not serialize a fidelity key at all.
func TestSnapshotManifestFidelityAbsent(t *testing.T) {
	legacy := []byte(`{"sandboxClass":"gvisor","snapshotFiles":["checkpoint.img"]}`)
	rec, err := unmarshalSandboxRecord(legacy)
	if err != nil {
		t.Fatalf("unmarshalSandboxRecord(legacy manifest): %v", err)
	}
	if rec.Fidelity != "" {
		t.Errorf("manifest fidelity = %q, want empty", rec.Fidelity)
	}

	got, err := json.Marshal(sandboxAssetsRecord{SandboxClass: "gvisor"})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(got, []byte(`"fidelity"`)) {
		t.Errorf("fidelity-less record serialized a fidelity key: %s", got)
	}
}

// TestPrepareOCIBundlesFillsContainerSpec pins that each container's spec
// carries its resolved args, env, capabilities and resource limits.
func TestPrepareOCIBundlesFillsContainerSpec(t *testing.T) {
	useTempNodeDirs(t)
	host := imageVolumeTestRegistry(t)
	image := host + "/actor:v1"
	pushTestImage(t, image, singleFileLayer(t, "bin/app", "app"))
	spec := &ateletpb.WorkloadSpec{
		Containers: []*ateletpb.Container{{
			Name:    "app",
			Image:   image,
			Command: []string{"/bin/app"},
			Args:    []string{"serve"},
			Env:     []*ateletpb.EnvVar{{Name: "GREETING", Value: "hello"}},
			SecurityContext: &ateletpb.SecurityContext{
				Capabilities: &ateletpb.Capabilities{Add: []string{"SETUID"}, Drop: []string{"KILL"}},
			},
			Resources: &ateletpb.ResourceRequirements{Limits: &ateletpb.Resources{MemoryBytes: 1 << 30, CpuMillicores: 500}},
		}},
	}

	s := &Atelet{imageCache: newImageVolumeStore(t)}
	got, err := s.prepareOCIBundles(t.Context(), "actor-uid-1", spec, imagecache.Form{})
	if err != nil {
		t.Fatalf("prepareOCIBundles: %v", err)
	}
	want := []*ateworkerpb.ContainerSpec{{
		Args:         []string{"/bin/app", "serve"},
		Env:          []string{"GREETING=hello", "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
		Capabilities: []string{"CAP_AUDIT_WRITE", "CAP_NET_BIND_SERVICE", "CAP_SETUID"},
		Resources:    &ateworkerpb.ResourceRequirements{Limits: &ateworkerpb.Resources{MemoryBytes: 1 << 30, CpuMillicores: 500}},
		Cwd:          "/",
	}}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("prepareOCIBundles container specs mismatch (-want +got):\n%s", diff)
	}
}

// TestPrepareOCIBundlesResolvesUsers pins that a container runs as its image's
// USER, resolved against the image's own passwd and group files; a USER the
// image cannot resolve fails the run.
func TestPrepareOCIBundlesResolvesUsers(t *testing.T) {
	useTempNodeDirs(t)
	host := imageVolumeTestRegistry(t)
	etc := []v1.Layer{
		singleFileLayer(t, "etc/passwd", "root:x:0:0:root:/root:/bin/sh\nnonroot:x:65532:65532::/home/nonroot:/sbin/nologin\n"),
		singleFileLayer(t, "etc/group", "root:x:0:\nnonroot:x:65532:\nvideo:x:44:nonroot\n"),
	}
	app := pushTestImageWithConfig(t, host+"/app:v1", v1.Config{User: "nonroot", Cmd: []string{"/bin/app"}}, etc...)
	s := &Atelet{imageCache: newImageVolumeStore(t)}

	spec := &ateletpb.WorkloadSpec{Containers: []*ateletpb.Container{{Name: "app", Image: app}}}
	for _, form := range []imagecache.Form{{}, {EROFS: true}} {
		got, err := s.prepareOCIBundles(t.Context(), "actor-uid-1", spec, form)
		if err != nil {
			t.Fatalf("prepareOCIBundles(form=%+v): %v", form, err)
		}
		want := &ateworkerpb.ProcessUser{Uid: 65532, Gid: 65532, AdditionalGids: []uint32{44}}
		if diff := cmp.Diff(want, got[0].GetUser(), protocmp.Transform()); diff != "" {
			t.Errorf("app user mismatch (form=%+v) (-want +got):\n%s", form, diff)
		}
	}

	unresolvable := pushTestImageWithConfig(t, host+"/nobody:v1", v1.Config{User: "nobody", Cmd: []string{"/bin/app"}})
	spec = &ateletpb.WorkloadSpec{Containers: []*ateletpb.Container{{Name: "app", Image: unresolvable}}}
	if _, err := s.prepareOCIBundles(t.Context(), "actor-uid-2", spec, imagecache.Form{}); err == nil {
		t.Error("prepareOCIBundles succeeded with a USER the image has no passwd entry for, want an error")
	}
}

// TestPrepareOCIBundlesStartsInTheImageWorkdir pins that a container starts in
// its image's WORKDIR, created through the overlay when the image lacks it.
func TestPrepareOCIBundlesStartsInTheImageWorkdir(t *testing.T) {
	useTempNodeDirs(t)
	host := imageVolumeTestRegistry(t)
	image := pushTestImageWithConfig(t, host+"/app:v1", v1.Config{Cmd: []string{"/bin/app"}, WorkingDir: "/home/nonroot"})
	spec := &ateletpb.WorkloadSpec{Containers: []*ateletpb.Container{{Name: "app", Image: image}}}

	const actorUID = "actor-uid-1"
	s := &Atelet{imageCache: newImageVolumeStore(t)}
	got, err := s.prepareOCIBundles(t.Context(), actorUID, spec, imagecache.Form{})
	if err != nil {
		t.Fatalf("prepareOCIBundles: %v", err)
	}
	if cwd := got[0].GetCwd(); cwd != "/home/nonroot" {
		t.Errorf("Cwd = %q, want /home/nonroot", cwd)
	}
	overlay, err := imagecache.ReadSpec(ateletpath.OCIBundlePath(actorUID, "app"))
	if err != nil {
		t.Fatalf("imagecache.ReadSpec: %v", err)
	}
	if !slices.Contains(overlay.ExtraDirs, "/home/nonroot") {
		t.Errorf("ExtraDirs = %v, want the working directory", overlay.ExtraDirs)
	}
}

func TestSnapshotManifestRejectsNonLocalFile(t *testing.T) {
	manifest, err := json.Marshal(sandboxAssetsRecord{
		SandboxClass:  "gvisor",
		SnapshotFiles: []string{"../outside"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unmarshalSandboxRecord(manifest); err == nil {
		t.Fatal("unmarshalSandboxRecord() accepted a path outside the checkpoint directory")
	}
}

func TestSnapshotManifestRejectsDataFileNotInSnapshotFiles(t *testing.T) {
	manifest, err := json.Marshal(sandboxAssetsRecord{
		SandboxClass:      "gvisor",
		SnapshotFiles:     []string{"checkpoint.img"},
		DataSnapshotFiles: []string{"data.tar"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := unmarshalSandboxRecord(manifest); err == nil {
		t.Fatal("unmarshalSandboxRecord() accepted a data file that is not one of the snapshot files")
	}
}

func TestCheckpointSnapshotFiles(t *testing.T) {
	for _, tc := range []struct {
		name     string
		files    []string
		data     []string
		required bool
		wantErr  bool
	}{
		{name: "required and present", files: []string{"checkpoint.img"}, required: true},
		{name: "data subset", files: []string{"checkpoint.img", "data.tar"}, data: []string{"data.tar"}, required: true},
		{name: "fs subdir data subset", files: []string{"checkpoint.img", "fs/fscheckpoint.pb", "fs/multitar.img"}, data: []string{"fs/fscheckpoint.pb", "fs/multitar.img"}, required: true},
		{name: "data not a snapshot file", files: []string{"checkpoint.img"}, data: []string{"data.tar"}, required: true, wantErr: true},
		{name: "optional and empty", required: false},
		{name: "required and empty", required: true, wantErr: true},
		{name: "escapes the directory", files: []string{"../outside"}, required: true, wantErr: true},
		{name: "nested", files: []string{"a/b"}, required: true, wantErr: true},
		{name: "dot", files: []string{"."}, required: true, wantErr: true},
		{name: "unclean alias", files: []string{"checkpoint.img", "./checkpoint.img"}, required: true, wantErr: true},
		{name: "duplicate", files: []string{"checkpoint.img", "checkpoint.img"}, required: true, wantErr: true},
		{name: "manifest name", files: []string{"checkpoint.img", sandboxManifestName}, required: true, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			files, data, err := checkpointSnapshotFiles(&ateworkerpb.CheckpointWorkloadResponse{SnapshotFiles: tc.files, DataSnapshotFiles: tc.data}, tc.required)
			if (err != nil) != tc.wantErr {
				t.Fatalf("checkpointSnapshotFiles() = %v, %v, %v; wantErr %v", files, data, err, tc.wantErr)
			}
			if err == nil && !slices.Equal(data, tc.data) {
				t.Errorf("data files = %v, want %v", data, tc.data)
			}
		})
	}
}

func TestUploadSnapshotRejectsSymlinkOutsideRoot(t *testing.T) {
	parent := t.TempDir()
	checkpointDir := filepath.Join(parent, "checkpoint-state")
	if err := os.Mkdir(checkpointDir, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "outside")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(checkpointDir, "checkpoint.img")); err != nil {
		t.Fatal(err)
	}
	uri, err := resources.ParseSnapshotURI(testSnapshotURI)
	if err != nil {
		t.Fatal(err)
	}
	store := &recordingObjectStorage{}
	err = newPluginHerder(t, store).uploadSnapshot(context.Background(), testActor, uri, checkpointDir,
		&sandboxAssetsRecord{SnapshotFiles: []string{"checkpoint.img"}})
	if err == nil {
		t.Fatal("uploadSnapshot() followed a symlink outside the checkpoint directory")
	}
	if got := store.keys(); len(got) != 0 {
		t.Fatalf("uploaded objects = %v, want none", got)
	}
}

func TestDownloadExternalCheckpointRejectsSymlinkOutsideRoot(t *testing.T) {
	parent := t.TempDir()
	restoreDir := filepath.Join(parent, "restore-state")
	if err := os.Mkdir(restoreDir, 0o700); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "outside")
	if err := os.WriteFile(outside, []byte("keep me"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(restoreDir, "checkpoint.img")); err != nil {
		t.Fatal(err)
	}

	store := &recordingObjectStorage{}
	payload := filepath.Join(parent, "payload")
	if err := os.WriteFile(payload, []byte("replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := objectstorage.SendLocalFileToGCSWithZstd(context.Background(), store, testSnapshotURI+"/checkpoint.img.zstd", payload); err != nil {
		t.Fatal(err)
	}
	err := newPluginHerder(t, store).downloadExternalCheckpoint(
		context.Background(), testActor, testSnapshotURI, restoreDir, []string{"checkpoint.img"}, cacheModeOff)
	if err == nil {
		t.Fatal("downloadExternalCheckpoint() followed a symlink outside the restore directory")
	}
	if got, err := os.ReadFile(outside); err != nil || string(got) != "keep me" {
		t.Fatalf("outside file = %q, %v; want unchanged", got, err)
	}
}

func TestCheckLocalSnapshotFilesRejectsSymlink(t *testing.T) {
	parent := t.TempDir()
	snapshotDir := filepath.Join(parent, "local-checkpoint", "pause-1")
	if err := os.MkdirAll(snapshotDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(snapshotDir, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(parent, "outside")
	if err := os.WriteFile(outside, []byte("secret"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(snapshotDir, "checkpoint.img")); err != nil {
		t.Fatal(err)
	}

	if err := checkLocalSnapshotFiles(snapshotDir, []string{"config.json"}); err != nil {
		t.Errorf("checkLocalSnapshotFiles(regular file) = %v, want nil", err)
	}
	if err := checkLocalSnapshotFiles(snapshotDir, []string{"config.json", "checkpoint.img"}); err == nil {
		t.Error("checkLocalSnapshotFiles accepted a symlink, want an error")
	}
	if err := checkLocalSnapshotFiles(snapshotDir, []string{"missing"}); err == nil {
		t.Error("checkLocalSnapshotFiles accepted a missing file, want an error")
	}
}

// Every valid atelet scope must map to its worker counterpart.
func TestToWorkerFidelity(t *testing.T) {
	tests := []struct {
		in   ateletpb.SnapshotFidelity
		want ateworkerpb.SnapshotFidelity
	}{
		{ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
		{ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
		{ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
		{ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED},
		{ateletpb.SnapshotFidelity(99), ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED},
	}
	for _, tc := range tests {
		if got := toWorkerFidelity(tc.in); got != tc.want {
			t.Errorf("toWorkerFidelity(%v) = %v, want %v", tc.in, got, tc.want)
		}
	}
}

// TestStageAssetRejectsBadHash confirms stageAsset validates the asset hash
// before it looks for an already-staged file, not merely "at some point". To
// prove the ordering, it plants a file at the destination: a correctly-ordered
// stageAsset validates first and returns an error, while a regression that
// checked the destination first would find this file and return it with a
// nil error, failing the test.
func TestStageAssetRejectsBadHash(t *testing.T) {
	dst := filepath.Join(t.TempDir(), "asset")
	if err := os.WriteFile(dst, []byte("planted"), 0o755); err != nil {
		t.Fatalf("planting staged file: %v", err)
	}

	s := &Atelet{sandboxAssetCache: newTestAssetCache(t)}
	_, err := s.stageAsset(context.Background(), assetEntry{SHA256: "deadbeef"}, dst)
	if err == nil {
		t.Fatal("stageAsset returned the planted file for an invalid hash; validation must run before the staged check")
	}
	// The error must come from the validation step, proving it ran before the
	// staged check could return the planted file.
	if !strings.Contains(err.Error(), "while validating asset hash") {
		t.Errorf("error did not come from hash validation: %v", err)
	}
}

// fakeObjectStorage serves fixed bytes for GetObject so stageAsset can be tested.
type fakeObjectStorage struct {
	data []byte
	err  error
	// gets, if set, counts GetObject calls.
	gets *atomic.Int32
	// delay, if set, holds each GetObject so concurrent callers overlap.
	delay time.Duration
}

func (f fakeObjectStorage) GetObject(_ context.Context, _, _ string) (io.ReadCloser, error) {
	if f.gets != nil {
		f.gets.Add(1)
	}
	time.Sleep(f.delay)
	if f.err != nil {
		return nil, f.err
	}
	return io.NopCloser(bytes.NewReader(f.data)), nil
}

func (fakeObjectStorage) PutObject(_ context.Context, _, _ string, _ io.Reader) error { return nil }

// TestStageAssetStreaming covers the streamed download: good asset cached
// and staged, over-cap rejected, hash mismatch rejected (failures leave no
// cache entry).
func TestStageAssetStreaming(t *testing.T) {
	origCap := maxAssetBytes
	t.Cleanup(func() { maxAssetBytes = origCap })

	content := []byte("micro-vm kernel bytes")
	goodHash := fmt.Sprintf("%x", sha256.Sum256(content))
	const url = "gs://test-bucket/asset"

	t.Run("good asset is cached and staged", func(t *testing.T) {
		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{data: content}}
		path, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: goodHash})
		if err != nil {
			t.Fatalf("stageAsset: %v", err)
		}
		got, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading staged asset: %v", err)
		}
		if !bytes.Equal(got, content) {
			t.Errorf("staged bytes = %q, want %q", got, content)
		}
		fi, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if fi.Mode().Perm() != 0o555 {
			t.Errorf("staged mode = %v, want 0555 (read-only, executable)", fi.Mode().Perm())
		}
		if n := cachedAssets(t, root); n != 1 {
			t.Errorf("cache holds %d assets, want 1", n)
		}
	})

	t.Run("over-cap asset rejected, cache not written", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = 4 // content is longer than this
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{data: content}}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: goodHash})
		if err == nil {
			t.Fatal("stageAsset accepted an over-cap asset")
		}
		if n := cachedAssets(t, root); n != 0 {
			t.Errorf("over-cap download left %d assets in the cache", n)
		}
	})

	t.Run("hash mismatch rejected, cache not written", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = origCap
		wrongHash := strings.Repeat("a", 64) // valid 64-hex format, wrong value
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{data: content}}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: wrongHash})
		if err == nil {
			t.Fatal("stageAsset accepted a hash mismatch")
		}
		if n := cachedAssets(t, root); n != 0 {
			t.Errorf("mismatched download left %d assets in the cache", n)
		}
	})

	t.Run("missing object keeps the client's sentinel", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = origCap
		// The objectstorage clients tag a missing object with ErrObjectNotFound.
		notFound := fmt.Errorf("%w: no such object", objectstorage.ErrObjectNotFound)
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{err: notFound}}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: goodHash})
		if !errors.Is(err, objectstorage.ErrObjectNotFound) {
			t.Errorf("missing-object error lost the client's sentinel: %v", err)
		}
	})

	t.Run("malformed url is rejected", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = origCap
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{data: content}}
		// Invalid percent-escape: url.Parse rejects it inside objectstorage.Open.
		_, err := stageTestAsset(t, s, root, assetEntry{URL: "gs://bucket/%zz", SHA256: goodHash})
		if err == nil {
			t.Fatal("stageAsset accepted a malformed URL")
		}
	})

	t.Run("network error keeps its context wrap", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = origCap
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{err: errors.New("connection refused")}}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: goodHash})
		if err == nil {
			t.Fatal("stageAsset accepted a failing open")
		}
		if !strings.Contains(err.Error(), "while fetching") {
			t.Errorf("open failure lost its context wrap: %v", err)
		}
	})

	t.Run("already staged asset is kept without a fetch", func(t *testing.T) {
		root := t.TempDir()
		maxAssetBytes = origCap
		var gets atomic.Int32
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: fakeObjectStorage{data: content, gets: &gets}}
		path, err := stageTestAsset(t, s, root, assetEntry{URL: url, SHA256: goodHash})
		if err != nil {
			t.Fatalf("stageAsset: %v", err)
		}
		// A Checkpoint or Terminate of the same activation finds the link
		// Run staged and uses it as it is.
		again, err := s.stageAsset(context.Background(), assetEntry{URL: url, SHA256: goodHash}, path)
		if err != nil || again != path {
			t.Fatalf("stageAsset onto a staged path = %q, %v; want %q", again, err, path)
		}
		if gets.Load() != 1 {
			t.Errorf("object fetched %d times, want 1", gets.Load())
		}
	})
}

// TestRPCBoundariesReject confirms each of the three RPCs validates path inputs
// before touching its (here nil) dependencies. A traversal value must be
// rejected as InvalidArgument rather than panicking or surfacing as
// Internal. Guards against a future removal or reordering of the validation
// call at any boundary.
func TestRPCBoundariesReject(t *testing.T) {
	s := &Atelet{}
	ctx := context.Background()
	badUID := "../escape" // valid actor ref, invalid worker pod UID
	const okAtespace, okID, okActorUID = "ate-demo", "counter-1", "123e4567-e89b-12d3-a456-426614174000"
	okSpec := &ateletpb.WorkloadSpec{Containers: []*ateletpb.Container{{
		Name:  "worker",
		Image: "example.com/app@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
	}}}

	wantInvalidArgument := func(t *testing.T, rpc string, err error) {
		t.Helper()
		if err == nil {
			t.Errorf("%s accepted an invalid worker pod UID", rpc)
			return
		}
		if code := apierror.Code(err); code != codes.InvalidArgument {
			t.Errorf("%s returned code %v, want InvalidArgument", rpc, code)
		}
	}

	t.Run("Run", func(t *testing.T) {
		_, err := s.Run(ctx, &ateletpb.RunRequest{
			Atespace: okAtespace, ActorName: okID,
			ActorUid: okActorUID, WorkerPodUid: badUID, Spec: okSpec,
		})
		wantInvalidArgument(t, "Run", err)
	})
	t.Run("Checkpoint", func(t *testing.T) {
		_, err := s.Checkpoint(ctx, &ateletpb.CheckpointRequest{
			Atespace: okAtespace, ActorName: okID,
			ActorUid: okActorUID, WorkerPodUid: badUID, Spec: okSpec,
		})
		wantInvalidArgument(t, "Checkpoint", err)
	})
	t.Run("Restore", func(t *testing.T) {
		_, err := s.Restore(ctx, &ateletpb.RestoreRequest{
			Atespace: okAtespace, ActorName: okID,
			ActorUid: okActorUID, WorkerPodUid: badUID, Spec: okSpec,
		})
		wantInvalidArgument(t, "Restore", err)
	})
	t.Run("Terminate", func(t *testing.T) {
		_, err := s.Terminate(ctx, &ateletpb.TerminateRequest{
			Atespace: okAtespace, ActorName: okID,
			ActorUid: okActorUID, ActorTemplateAtespace: "default", ActorTemplateName: "template",
			WorkerPodUid: badUID, Spec: okSpec,
		})
		wantInvalidArgument(t, "Terminate", err)
	})
}

func TestBuildWorkerWorkloadSpecForwardsWakeupProbe(t *testing.T) {
	in := &ateletpb.WorkloadSpec{
		Containers: []*ateletpb.Container{
			{
				Name:  "with-probe",
				Image: "main",
				WakeupProbe: &ateletpb.WakeupProbe{
					HttpGet:        &ateletpb.HttpGetAction{Path: "/health", Port: 8080},
					TimeoutSeconds: 45,
				},
			},
			{
				Name: "without-probe",
			},
		},
	}
	want := &ateworkerpb.WorkloadSpec{
		Containers: []*ateworkerpb.Container{
			{
				Name: "with-probe",
				WakeupProbe: &ateworkerpb.WakeupProbe{
					HttpGet:        &ateworkerpb.HttpGetAction{Path: "/health", Port: 8080},
					TimeoutSeconds: 45,
				},
			},
			{Name: "without-probe"},
		},
	}
	got, err := buildWorkerWorkloadSpec(in, nil)
	if err != nil {
		t.Fatalf("buildWorkerWorkloadSpec failed: %v", err)
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("buildWorkerWorkloadSpec mismatch (-want +got):\n%s", diff)
	}
}

func TestBuildWorkerWorkloadSpecForwardsContainerSpecs(t *testing.T) {
	in := &ateletpb.WorkloadSpec{
		Containers: []*ateletpb.Container{{Name: "main"}, {Name: "sidecar"}},
	}
	containerSpecs := []*ateworkerpb.ContainerSpec{
		{Args: []string{"/app", "serve"}},
		{Args: []string{"/sidecar"}},
	}
	want := &ateworkerpb.WorkloadSpec{
		Containers: []*ateworkerpb.Container{
			{Name: "main", ContainerSpec: &ateworkerpb.ContainerSpec{Args: []string{"/app", "serve"}}},
			{Name: "sidecar", ContainerSpec: &ateworkerpb.ContainerSpec{Args: []string{"/sidecar"}}},
		},
	}
	got, err := buildWorkerWorkloadSpec(in, containerSpecs)
	if err != nil {
		t.Fatalf("buildWorkerWorkloadSpec failed: %v", err)
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("buildWorkerWorkloadSpec mismatch (-want +got):\n%s", diff)
	}
}

func TestBuildWorkerWorkloadSpecForwardsDurableDirMounts(t *testing.T) {
	in := &ateletpb.WorkloadSpec{
		Volumes: []*ateletpb.Volume{
			{Name: "data", DurableDir: &ateletpb.DurableDirVolumeSource{}},
			{Name: "cache", DurableDir: &ateletpb.DurableDirVolumeSource{}},
			{Name: "scratch", External: &ateletpb.ExternalVolumeSource{}},
			{Name: "system-info", SystemInfo: &ateletpb.SystemInfoVolumeSource{}},
		},
		Containers: []*ateletpb.Container{
			{
				Name: "main",
				VolumeMounts: []*ateletpb.VolumeMount{
					{Name: "data", MountPath: "/home/counter"},
					{Name: "cache", MountPath: "/var/cache"},
					{Name: "scratch", MountPath: "/scratch"},
					{Name: "system-info", MountPath: "/run/ate"},
				},
			},
			{
				Name: "sidecar",
				VolumeMounts: []*ateletpb.VolumeMount{
					{Name: "data", MountPath: "/shared"},
				},
			},
			{Name: "no-volumes"},
		},
	}
	// worker needs the volume NAME as well as the path: the name selects the
	// per-volume directory on the host, and an actor may have several.
	want := &ateworkerpb.WorkloadSpec{
		Containers: []*ateworkerpb.Container{
			{
				Name: "main",
				DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/home/counter"},
					{Name: "cache", MountPath: "/var/cache"},
				},
				ExternalVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "scratch", MountPath: "/scratch"},
				},
				SystemInfoVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "system-info", MountPath: "/run/ate"},
				},
			},
			{
				Name: "sidecar",
				DurableDirVolumeMounts: []*ateworkerpb.VolumeMount{
					{Name: "data", MountPath: "/shared"},
				},
			},
			{Name: "no-volumes"},
		},
	}
	got, err := buildWorkerWorkloadSpec(in, nil)
	if err != nil {
		t.Fatalf("buildWorkerWorkloadSpec failed: %v", err)
	}
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("buildWorkerWorkloadSpec mismatch (-want +got):\n%s", diff)
	}
}

func TestBuildWorkerWorkloadSpecValidation(t *testing.T) {
	tests := []struct {
		name    string
		in      *ateletpb.WorkloadSpec
		wantErr string
	}{
		{
			name: "missing volume definition",
			in: &ateletpb.WorkloadSpec{
				Volumes: []*ateletpb.Volume{
					{Name: "data", DurableDir: &ateletpb.DurableDirVolumeSource{}},
				},
				Containers: []*ateletpb.Container{
					{
						Name: "ctr",
						VolumeMounts: []*ateletpb.VolumeMount{
							{Name: "missing-vol", MountPath: "/data"},
						},
					},
				},
			},
			wantErr: `container "ctr" mounts volume "missing-vol" which is not defined in workload volumes`,
		},
		{
			name: "unsupported volume source",
			in: &ateletpb.WorkloadSpec{
				Volumes: []*ateletpb.Volume{
					{Name: "data"},
				},
				Containers: []*ateletpb.Container{
					{
						Name: "ctr",
						VolumeMounts: []*ateletpb.VolumeMount{
							{Name: "data", MountPath: "/data"},
						},
					},
				},
			},
			wantErr: `container "ctr" mounts volume "data" with no source set`,
		},
		{
			name: "duplicate volume names",
			in: &ateletpb.WorkloadSpec{
				Volumes: []*ateletpb.Volume{
					{Name: "data", DurableDir: &ateletpb.DurableDirVolumeSource{}},
					{Name: "data", External: &ateletpb.ExternalVolumeSource{}},
				},
				Containers: []*ateletpb.Container{
					{
						Name: "ctr",
						VolumeMounts: []*ateletpb.VolumeMount{
							{Name: "data", MountPath: "/data"},
						},
					},
				},
			},
			wantErr: `duplicate volume name "data" in workload spec`,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := buildWorkerWorkloadSpec(tc.in, nil)
			if err == nil {
				t.Fatal("expected error, got nil")
			}
			if got, want := err.Error(), tc.wantErr; !strings.Contains(got, want) {
				t.Errorf("error mismatch:\nwant: %s\ngot:  %s", want, got)
			}
		})
	}
}

func TestToWorkerEgressGateway(t *testing.T) {
	if got := toWorkerEgressGateway(nil); got != nil {
		t.Fatalf("toWorkerEgressGateway(nil) = %v, want nil", got)
	}
	want := &ateworkerpb.EgressGateway{Address: "egress.example:443"}
	got := toWorkerEgressGateway(&ateletpb.EgressGateway{Address: want.Address})
	if diff := cmp.Diff(want, got, protocmp.Transform()); diff != "" {
		t.Errorf("toWorkerEgressGateway mismatch (-want +got):\n%s", diff)
	}
}

func TestRemoveActorDirsReclaimsTheRoot(t *testing.T) {
	useTempNodeDirs(t)
	const actorUID = "actor-uid-1"

	if err := actordirs.ResetActorDirs(actorUID); err != nil {
		t.Fatalf("ResetActorDirs: %v", err)
	}
	// Written at Run and deliberately kept out of the directories reset wipes.
	if err := os.WriteFile(ateletpath.ActorSandboxAssetsFile(actorUID), []byte("{}"), 0o600); err != nil {
		t.Fatalf("writing sandbox assets file: %v", err)
	}

	if err := actordirs.RemoveActorDirs(actorUID); err != nil {
		t.Fatalf("RemoveActorDirs: %v", err)
	}

	assertDirGone(t, "actor dir", ateletpath.ActorPath(actorUID))

	assertDirGone(t, "actor snapshot dir", ateletpath.ActorSnapshotPath(actorUID))
}

// assertDirGone fails t if dir still exists, naming what is left in it.
func assertDirGone(t *testing.T, what, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if os.IsNotExist(err) {
		return
	}
	if err != nil {
		t.Errorf("reading %s %s: %v", what, dir, err)
		return
	}
	left := make([]string, 0, len(entries))
	for _, e := range entries {
		left = append(left, e.Name())
	}
	t.Errorf("%s %s survived with %d entries: %v", what, dir, len(left), left)
}

func TestResetActorDirsCreatesBothTrees(t *testing.T) {
	useTempNodeDirs(t)
	const actorUID = "actor-uid-isolation"

	if err := actordirs.ResetActorDirs(actorUID); err != nil {
		t.Fatalf("ResetActorDirs(%q) failed: %v", actorUID, err)
	}
	for root, dirs := range map[string]map[string]string{
		ateletpath.ActorSnapshotPath(actorUID): {
			"CheckpointStateDir": ateletpath.CheckpointStateDir(actorUID),
			"RestoreStateDir":    ateletpath.RestoreStateDir(actorUID),
		},
		ateletpath.ActorPath(actorUID): {
			"OCIBundleDir":              ateletpath.OCIBundleDir(actorUID),
			"DurableDirVolumeMountsDir": ateletpath.DurableDirVolumeMountsDir(actorUID),
			"SystemInfoVolumeRootsDir":  ateletpath.SystemInfoVolumeRootsDir(actorUID),
			"ExternalVolumeMountsDir":   ateletpath.ExternalVolumeMountsDir(actorUID),
		},
	} {
		for name, dir := range dirs {
			if rel, err := filepath.Rel(root, dir); err != nil || !filepath.IsLocal(rel) {
				t.Errorf("%s = %q, want it under %q", name, dir, root)
			}
			if info, err := os.Stat(dir); err != nil || !info.IsDir() {
				t.Errorf("ResetActorDirs did not create %s (%q): err=%v", name, dir, err)
			}
		}
	}
}

func TestRemoveActorDirsKeepsActorDirWhenSnapshotTreeRemains(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root ignores directory permissions, so no snapshot can be made undeletable")
	}
	useTempNodeDirs(t)
	const actorUID = "actor-uid-1"

	if err := actordirs.ResetActorDirs(actorUID); err != nil {
		t.Fatalf("ResetActorDirs(%q) failed: %v", actorUID, err)
	}
	record := ateletpath.ActorSandboxAssetsFile(actorUID)
	if err := os.WriteFile(record, []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A local snapshot dir with no write bit: its file cannot be unlinked.
	stuck := ateletpath.LocalSnapshotDir(actorUID, "pause-stuck")
	if err := os.MkdirAll(stuck, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stuck, "checkpoint.img"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(stuck, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(stuck, 0o700) })

	if err := actordirs.RemoveActorDirs(actorUID); err == nil {
		t.Fatal("RemoveActorDirs() = nil, want an error for the undeletable snapshot")
	}
	if _, err := os.Stat(record); err != nil {
		t.Errorf("sandbox record %s is gone (err=%v), want it kept for a retried Terminate", record, err)
	}
}

// TestRemoveActorDirsKeepsPopulatedVolume checks that removing the root does
// not defeat the mount safety actordirs.ResetActorDirs provides: a volume
// directory with contents means the unmount did not take, and deleting it would
// take the mounted volume's data rather than the actor's.
func TestRemoveActorDirsKeepsPopulatedVolume(t *testing.T) {
	useTempNodeDirs(t)
	const actorUID = "actor-uid-1"

	stillMounted := filepath.Join(ateletpath.ExternalVolumeHostPath(actorUID, "data"), "payload")
	if err := os.MkdirAll(filepath.Dir(stillMounted), 0o755); err != nil {
		t.Fatalf("creating volume dir: %v", err)
	}
	if err := os.WriteFile(stillMounted, []byte("volume contents"), 0o600); err != nil {
		t.Fatalf("writing volume contents: %v", err)
	}

	err := actordirs.RemoveActorDirs(actorUID)
	if err == nil {
		t.Fatal("RemoveActorDirs succeeded with a populated volume dir, want an error")
	}
	if strings.Contains(err.Error(), "%w") {
		t.Errorf("RemoveActorDirs error %q has a literal %%w", err)
	}
	if _, err := os.Stat(stillMounted); err != nil {
		t.Errorf("RemoveActorDirs deleted the contents of a volume that was still populated: %v", err)
	}
}

func TestResetDir(t *testing.T) {
	t.Run("empties and recreates the directory", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "state")
		if err := os.MkdirAll(filepath.Join(dir, "sub"), 0o700); err != nil {
			t.Fatal(err)
		}
		if err := actordirs.ResetDir("state dir", dir, os.RemoveAll, 0o750); err != nil {
			t.Fatalf("ResetDir: %v", err)
		}
		entries, err := os.ReadDir(dir)
		if err != nil || len(entries) != 0 {
			t.Errorf("ReadDir = %v, %v, want an empty directory", entries, err)
		}
		if info, err := os.Stat(dir); err != nil || info.Mode().Perm() != 0o750 {
			t.Errorf("Stat = %v, %v, want mode 0750", info, err)
		}
	})

	t.Run("names the directory when the remove fails", func(t *testing.T) {
		boom := errors.New("boom")
		err := actordirs.ResetDir("state dir", t.TempDir(), func(string) error { return boom }, 0o700)
		if !errors.Is(err, boom) {
			t.Fatalf("ResetDir = %v, want it to wrap %v", err, boom)
		}
		if got, want := err.Error(), "while deleting state dir: boom"; got != want {
			t.Errorf("error = %q, want %q", got, want)
		}
	})

	t.Run("names the directory when the create fails", func(t *testing.T) {
		file := filepath.Join(t.TempDir(), "file")
		if err := os.WriteFile(file, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		err := actordirs.ResetDir("state dir", filepath.Join(file, "child"), func(string) error { return nil }, 0o700)
		if err == nil || !strings.HasPrefix(err.Error(), "while creating state dir: ") {
			t.Errorf("ResetDir = %v, want an error starting %q", err, "while creating state dir: ")
		}
		if err != nil && strings.Contains(err.Error(), "%w") {
			t.Errorf("error %q has a literal %%w", err)
		}
	})
}

// blockerDesc registers a single unary method whose handler blocks until block
// is closed (or the RPC context is cancelled). It lets a test hold one RPC
// "in-flight" across a drain without any generated proto.
func blockerDesc(block <-chan struct{}) grpc.ServiceDesc {
	return grpc.ServiceDesc{
		ServiceName: "drain.test.Blocker",
		HandlerType: (*any)(nil),
		Methods: []grpc.MethodDesc{{
			MethodName: "Block",
			Handler: func(_ any, ctx context.Context, dec func(any) error, _ grpc.UnaryServerInterceptor) (any, error) {
				if err := dec(new(emptypb.Empty)); err != nil {
					return nil, err
				}
				select {
				case <-block:
					return new(emptypb.Empty), nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			},
		}},
	}
}

// newBlockingTestServer starts a gRPC server on a loopback port exposing the
// blocker service and returns it with a connected client.
func newBlockingTestServer(t *testing.T, block <-chan struct{}) (*grpc.Server, *grpc.ClientConn) {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	desc := blockerDesc(block)
	srv.RegisterService(&desc, nil)
	go func() { _ = srv.Serve(lis) }()

	conn, err := grpc.NewClient(
		lis.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return srv, conn
}

func callBlock(conn *grpc.ClientConn) <-chan error {
	rpcErr := make(chan error, 1)
	go func() {
		rpcErr <- conn.Invoke(context.Background(), "/drain.test.Blocker/Block",
			new(emptypb.Empty), new(emptypb.Empty))
	}()
	return rpcErr
}

// TestDrainOnShutdownInFlightFinishes asserts that an RPC already in flight when
// SIGTERM arrives is allowed to complete (GracefulStop waits for it) and that
// readiness flips to not-ready.
func TestDrainOnShutdownInFlightFinishes(t *testing.T) {
	*drainDelay = 0
	*drainTimeout = 5 * time.Second

	block := make(chan struct{})
	srv, conn := newBlockingTestServer(t, block)

	rpcErr := callBlock(conn)
	time.Sleep(100 * time.Millisecond) // let the RPC reach the handler

	readiness := &serverboot.Readiness{}
	ctx, cancel := context.WithCancel(context.Background())
	drainDone := drainOnShutdown(ctx, srv, readiness)

	cancel() // simulate SIGTERM

	// Release the handler shortly after the drain begins; a graceful drain must
	// wait for it rather than abort it.
	time.Sleep(100 * time.Millisecond)
	close(block)

	select {
	case err := <-rpcErr:
		if err != nil {
			t.Fatalf("in-flight RPC should complete during graceful drain, got: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("in-flight RPC did not complete")
	}

	select {
	case <-drainDone:
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not complete")
	}
	if readiness.Ready() {
		t.Fatal("readiness should be not-ready after drain")
	}
}

// TestDrainOnShutdownForceStopsAfterTimeout asserts that an RPC still running
// past drain-timeout is forcefully cancelled by Stop().
func TestDrainOnShutdownForceStopsAfterTimeout(t *testing.T) {
	*drainDelay = 0
	*drainTimeout = 200 * time.Millisecond

	block := make(chan struct{}) // never closed → handler blocks past the timeout
	srv, conn := newBlockingTestServer(t, block)

	rpcErr := callBlock(conn)
	time.Sleep(100 * time.Millisecond)

	readiness := &serverboot.Readiness{}
	ctx, cancel := context.WithCancel(context.Background())
	start := time.Now()
	drainDone := drainOnShutdown(ctx, srv, readiness)
	cancel()

	select {
	case <-drainDone:
	case <-time.After(3 * time.Second):
		t.Fatal("drain did not force-stop within deadline")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("force stop took too long (%v); expected ~drain-timeout", elapsed)
	}

	select {
	case err := <-rpcErr:
		if err == nil {
			t.Fatal("in-flight RPC should have been aborted by force stop")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight RPC did not return after force stop")
	}
	if readiness.Ready() {
		t.Fatal("readiness should be not-ready after drain")
	}
}

// Image volumes appear on their own ImageVolumeMounts field, separate from durable-dir mounts.
func TestBuildWorkerWorkloadSpec_ImageVolumeMounts(t *testing.T) {
	spec := &ateletpb.WorkloadSpec{
		Volumes: []*ateletpb.Volume{
			{Name: "agent", Image: &ateletpb.ImageVolumeSource{}},
			{Name: "data", DurableDir: &ateletpb.DurableDirVolumeSource{}},
			{Name: "ext", External: &ateletpb.ExternalVolumeSource{}},
		},
		Containers: []*ateletpb.Container{{
			Name: "app",
			VolumeMounts: []*ateletpb.VolumeMount{
				{Name: "agent", MountPath: "/ate"},
				{Name: "data", MountPath: "/var/data"},
				{Name: "ext", MountPath: "/mnt/ext"},
			},
		}},
	}

	got, err := buildWorkerWorkloadSpec(spec, nil)
	if err != nil {
		t.Fatalf("buildWorkerWorkloadSpec: %v", err)
	}
	if len(got.GetContainers()) != 1 {
		t.Fatalf("containers = %d, want 1", len(got.GetContainers()))
	}
	ctr := got.GetContainers()[0]

	if len(ctr.GetImageVolumeMounts()) != 1 {
		t.Fatalf("image volume mounts = %v, want 1", ctr.GetImageVolumeMounts())
	}
	if name, path := ctr.GetImageVolumeMounts()[0].GetName(), ctr.GetImageVolumeMounts()[0].GetMountPath(); name != "agent" || path != "/ate" {
		t.Errorf("image volume mount = (%q, %q), want (agent, /ate)", name, path)
	}
	if len(ctr.GetDurableDirVolumeMounts()) != 1 || ctr.GetDurableDirVolumeMounts()[0].GetName() != "data" {
		t.Errorf("durable mounts = %v, want just data", ctr.GetDurableDirVolumeMounts())
	}
}

// recordingObjectStorage serves gets from and records puts into one map, so
// upload tests can assert exactly which objects landed.
type recordingObjectStorage struct {
	mu      sync.Mutex
	objects map[string][]byte
	putErr  error
	onPut   func()
}

func (r *recordingObjectStorage) GetObject(_ context.Context, bucket, object string) (io.ReadCloser, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	b, ok := r.objects[bucket+"/"+object]
	if !ok {
		return nil, fmt.Errorf("%w: Bucket:%q, Object:%q", objectstorage.ErrObjectNotFound, bucket, object)
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (r *recordingObjectStorage) PutObject(_ context.Context, bucket, object string, reader io.Reader) error {
	if r.onPut != nil {
		r.onPut()
	}
	if r.putErr != nil {
		return r.putErr
	}
	b, err := io.ReadAll(reader)
	if err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.objects == nil {
		r.objects = map[string][]byte{}
	}
	r.objects[bucket+"/"+object] = b
	return nil
}

func (r *recordingObjectStorage) keys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(r.objects))
	for k := range r.objects {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

// writeLocalSnapshot lays a node-local snapshot out in dir: the given files
// plus the marshaled manifest beside them.
func writeLocalSnapshot(t *testing.T, dir string, rec sandboxAssetsRecord, contents map[string]string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("creating snapshot dir: %v", err)
	}
	for name, body := range contents {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatalf("writing snapshot file %s: %v", name, err)
		}
	}
	manifest, err := json.Marshal(rec)
	if err != nil {
		t.Fatalf("marshaling manifest: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, sandboxManifestName), manifest, 0o600); err != nil {
		t.Fatalf("writing manifest: %v", err)
	}
}

func immediateUploadConfig() *ateletpb.UploadConfig {
	return &ateletpb.UploadConfig{
		Mode: ateletpb.UploadMode_UPLOAD_MODE_IMMEDIATE,
	}
}

func deferredUploadConfig() *ateletpb.UploadConfig {
	return &ateletpb.UploadConfig{
		Mode: ateletpb.UploadMode_UPLOAD_MODE_DEFERRED,
	}
}

func validCheckpointRequest() *ateletpb.CheckpointRequest {
	return &ateletpb.CheckpointRequest{
		Atespace:              "ate-demo",
		ActorName:             "counter-1",
		ActorTemplateAtespace: "ate-demo",
		ActorTemplateName:     "counter",
		WorkerPodUid:          "422938ba-8860-4983-a25d-d6bcb0a69d4e",
		ActorUid:              "123e4567-e89b-12d3-a456-426614174000",
		Spec:                  &ateletpb.WorkloadSpec{Containers: []*ateletpb.Container{{Name: "worker"}}},
		Snapshot: &ateletpb.Snapshot{
			SnapshotUuid: "snap-1",
			Generation:   1,
			Fidelity:     ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			Object:       &ateletpb.ObjectStorage{SnapshotUri: testSnapshotURI},
		},
		UploadConfig: immediateUploadConfig(),
	}
}

func validPromoteSnapshotRequest() *ateletpb.PromoteSnapshotRequest {
	return &ateletpb.PromoteSnapshotRequest{
		Atespace:              "ate-demo",
		ActorName:             "counter-1",
		ActorUid:              "123e4567-e89b-12d3-a456-426614174000",
		ActorTemplateAtespace: "ate-demo",
		ActorTemplateName:     "counter",
		Snapshot: &ateletpb.Snapshot{
			SnapshotUuid: "pause-snap-1",
			Generation:   1,
			Fidelity:     ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY,
			Object:       &ateletpb.ObjectStorage{SnapshotUri: pausedSnapshotURI},
		},
	}
}

func TestUploadLocalCheckpointDir(t *testing.T) {
	ctx := context.Background()
	uri, err := resources.ParseSnapshotURI(pausedSnapshotURI)
	if err != nil {
		t.Fatalf("ParseSnapshotURI: %v", err)
	}
	fullRec := func(class string) sandboxAssetsRecord {
		return sandboxAssetsRecord{
			SandboxClass:      class,
			SnapshotFiles:     []string{"config.json", "memory-ranges", "data.tar"},
			DataSnapshotFiles: []string{"data.tar"},
			Fidelity:          ateattr.SnapshotFidelityMemory,
		}
	}

	remoteManifest := func(t *testing.T, store *recordingObjectStorage) sandboxAssetsRecord {
		t.Helper()
		b, ok := store.objects[pausedSnapshotPath+"/manifest.json"]
		if !ok {
			t.Fatal("no manifest uploaded")
		}
		rec, err := unmarshalSandboxRecord(b)
		if err != nil {
			t.Fatalf("parsing uploaded manifest: %v", err)
		}
		return *rec
	}

	t.Run("matching scope uploads all files", func(t *testing.T) {
		store := &recordingObjectStorage{}
		s := newPluginHerder(t, store)
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		writeLocalSnapshot(t, dir, fullRec("microvm"), map[string]string{
			"config.json": "cfg", "memory-ranges": "mem", "data.tar": "data",
		})

		if _, _, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), dir, uri); err != nil {
			t.Fatalf("uploadLocalCheckpointDir: %v", err)
		}
		want := []string{
			pausedSnapshotPath + "/config.json.zstd",
			pausedSnapshotPath + "/data.tar.zstd",
			pausedSnapshotPath + "/manifest.json",
			pausedSnapshotPath + "/memory-ranges.zstd",
		}
		if got := store.keys(); !slices.Equal(got, want) {
			t.Errorf("uploaded objects = %v, want %v", got, want)
		}
		if rec := remoteManifest(t, store); rec.Fidelity != ateattr.SnapshotFidelityMemory {
			t.Errorf("uploaded manifest fidelity = %q, want %q", rec.Fidelity, ateattr.SnapshotFidelityMemory)
		}
	})

	t.Run("matching rootfs fidelity uploads all files", func(t *testing.T) {
		store := &recordingObjectStorage{}
		s := newPluginHerder(t, store)
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		writeLocalSnapshot(t, dir, sandboxAssetsRecord{
			SandboxClass:      "microvm",
			SnapshotFiles:     []string{"rootfs-upper-app.tar", "data.tar"},
			DataSnapshotFiles: []string{"data.tar"},
			Fidelity:          ateattr.SnapshotFidelityRootfs,
		}, map[string]string{"rootfs-upper-app.tar": "upper", "data.tar": "data"})

		req := validPromoteSnapshotRequest()
		req.Snapshot.Fidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
		if _, _, err := s.uploadLocalCheckpointDir(ctx, req, dir, uri); err != nil {
			t.Fatalf("uploadLocalCheckpointDir: %v", err)
		}
		want := []string{
			pausedSnapshotPath + "/data.tar.zstd",
			pausedSnapshotPath + "/manifest.json",
			pausedSnapshotPath + "/rootfs-upper-app.tar.zstd",
		}
		if got := store.keys(); !slices.Equal(got, want) {
			t.Errorf("uploaded objects = %v, want %v", got, want)
		}
		if rec := remoteManifest(t, store); rec.Fidelity != ateattr.SnapshotFidelityRootfs {
			t.Errorf("uploaded manifest fidelity = %q, want %q", rec.Fidelity, ateattr.SnapshotFidelityRootfs)
		}
	})

	// The capture and the upload always carry the template's one fidelity;
	// a mismatch in either direction is drift, never a conversion.
	for _, tc := range []struct {
		name     string
		captured string
		desired  ateletpb.SnapshotFidelity
	}{
		{"volumes capture cannot become memory", ateattr.SnapshotFidelityVolumes, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
		{"memory capture cannot become volumes", ateattr.SnapshotFidelityMemory, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
		{"memory capture cannot become rootfs", ateattr.SnapshotFidelityMemory, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
		{"rootfs capture cannot become memory", ateattr.SnapshotFidelityRootfs, ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &recordingObjectStorage{}
			s := newPluginHerder(t, store)
			dir := filepath.Join(t.TempDir(), "pause-snap-1")
			rec := fullRec("microvm")
			rec.Fidelity = tc.captured
			writeLocalSnapshot(t, dir, rec, map[string]string{
				"config.json": "cfg", "memory-ranges": "mem", "data.tar": "data",
			})

			req := validPromoteSnapshotRequest()
			req.Snapshot.Fidelity = tc.desired
			_, _, err := s.uploadLocalCheckpointDir(ctx, req, dir, uri)
			if got := apierror.Code(err); got != codes.FailedPrecondition {
				t.Fatalf("status.Code = %v (err %v), want FailedPrecondition", got, err)
			}
			if len(store.keys()) != 0 {
				t.Errorf("objects uploaded despite rejection: %v", store.keys())
			}
		})
	}

	t.Run("manifest without scope is rejected", func(t *testing.T) {
		store := &recordingObjectStorage{}
		s := newPluginHerder(t, store)
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		writeLocalSnapshot(t, dir, sandboxAssetsRecord{
			SandboxClass:  "microvm",
			SnapshotFiles: []string{"data.tar"},
		}, map[string]string{"data.tar": "data"})

		req := validPromoteSnapshotRequest()
		req.Snapshot.Fidelity = ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
		_, _, err := s.uploadLocalCheckpointDir(ctx, req, dir, uri)
		if got := apierror.Code(err); got != codes.FailedPrecondition {
			t.Fatalf("status.Code = %v (err %v), want FailedPrecondition for a scope-less manifest", got, err)
		}
		if len(store.keys()) != 0 {
			t.Errorf("objects uploaded despite rejection: %v", store.keys())
		}
	})

	t.Run("gone locally but already uploaded succeeds", func(t *testing.T) {
		store := &recordingObjectStorage{objects: map[string][]byte{
			pausedSnapshotPath + "/manifest.json": []byte(`{"sandboxClass":"microvm"}`),
		}}
		s := newPluginHerder(t, store)

		if _, _, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), filepath.Join(t.TempDir(), "never-created"), uri); err != nil {
			t.Fatalf("uploadLocalCheckpointDir: %v", err)
		}
	})

	t.Run("gone locally and remotely is NotFound", func(t *testing.T) {
		s := newPluginHerder(t, &recordingObjectStorage{})

		_, _, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), filepath.Join(t.TempDir(), "never-created"), uri)
		// atelet's server interceptor decides the code ate-api-server sees.
		_, wireErr := ateinterceptors.InternalServerUnaryInterceptor(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/test"},
			func(context.Context, any) (any, error) { return nil, err })
		if got := status.Code(wireErr); got != codes.NotFound {
			t.Fatalf("code = %v (err %v), want NotFound", got, wireErr)
		}
		if !strings.Contains(err.Error(), "gone and no uploaded copy exists") {
			t.Errorf("error = %v, want it to name the unrecoverable local snapshot", err)
		}
	})

	t.Run("upload failure returns the error", func(t *testing.T) {
		s := newPluginHerder(t, &recordingObjectStorage{putErr: errors.New("boom")})
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		writeLocalSnapshot(t, dir, fullRec("microvm"), map[string]string{
			"config.json": "cfg", "memory-ranges": "mem", "data.tar": "data",
		})

		_, _, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), dir, uri)
		if err == nil {
			t.Fatal("uploadLocalCheckpointDir succeeded, want error")
		}
	})

	t.Run("earlier boot already uploaded skips upload", func(t *testing.T) {
		store := &recordingObjectStorage{
			objects: map[string][]byte{
				pausedSnapshotPath + "/manifest.json": []byte(`{"sandboxClass":"microvm"}`),
			},
			putErr: errors.New("must not upload a local copy from before the node rebooted"),
		}
		s := newPluginHerder(t, store)
		s.bootID = "boot-2"
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		rec := fullRec("microvm")
		rec.BootID = "boot-1"
		writeLocalSnapshot(t, dir, rec, map[string]string{
			"config.json": "cfg", "memory-ranges": "", "data.tar": "data",
		})

		_, uploaded, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), dir, uri)
		if err != nil {
			t.Fatalf("uploadLocalCheckpointDir: %v", err)
		}
		if uploaded {
			t.Error("uploaded = true, want false when the remote manifest already exists")
		}
	})

	t.Run("earlier boot not uploaded is NotFound", func(t *testing.T) {
		store := &recordingObjectStorage{}
		s := newPluginHerder(t, store)
		s.bootID = "boot-2"
		dir := filepath.Join(t.TempDir(), "pause-snap-1")
		rec := fullRec("microvm")
		rec.BootID = "boot-1"
		writeLocalSnapshot(t, dir, rec, map[string]string{
			"config.json": "cfg", "memory-ranges": "mem", "data.tar": "data",
		})

		_, uploaded, err := s.uploadLocalCheckpointDir(ctx, validPromoteSnapshotRequest(), dir, uri)
		if uploaded {
			t.Error("uploaded = true, want false")
		}
		if got := apierror.Code(err); got != codes.NotFound {
			t.Fatalf("code = %v (err %v), want NotFound", got, err)
		}
		if len(store.keys()) != 0 {
			t.Errorf("objects uploaded for a local copy from before the node rebooted: %v", store.keys())
		}
	})
}

func TestShouldHaveSnapshots(t *testing.T) {
	tests := []struct {
		name string
		req  *ateletpb.CheckpointRequest
		want bool
	}{
		{
			name: "full scope always expects snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY},
			},
			want: true,
		},
		{
			name: "rootfs fidelity always expects snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS},
			},
			want: true,
		},
		{
			name: "data scope with durable volumes expects snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
				Spec: &ateletpb.WorkloadSpec{
					Volumes: []*ateletpb.Volume{
						{Name: "durable", DurableDir: &ateletpb.DurableDirVolumeSource{}},
					},
				},
			},
			want: true,
		},
		{
			name: "data scope with only CSI volumes does not expect snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
				Spec: &ateletpb.WorkloadSpec{
					Volumes: []*ateletpb.Volume{
						{Name: "csi", External: &ateletpb.ExternalVolumeSource{}},
					},
				},
			},
			want: false,
		},
		{
			name: "data scope with both durable and CSI volumes expects snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
				Spec: &ateletpb.WorkloadSpec{
					Volumes: []*ateletpb.Volume{
						{Name: "durable", DurableDir: &ateletpb.DurableDirVolumeSource{}},
						{Name: "csi", External: &ateletpb.ExternalVolumeSource{}},
					},
				},
			},
			want: true,
		},
		{
			name: "data scope with no volumes does not expect snapshots",
			req: &ateletpb.CheckpointRequest{
				Snapshot: &ateletpb.Snapshot{Fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES},
				Spec:     &ateletpb.WorkloadSpec{},
			},
			want: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := shouldHaveSnapshots(tc.req); got != tc.want {
				t.Errorf("shouldHaveSnapshots() = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestServingCheck pins the readiness contract at startup: /readyz holds
// 503 until main has opened the gRPC port, whatever else is already up.
func TestServingCheck(t *testing.T) {
	served := make(chan struct{})
	check := servingCheck(served)
	if err := check(context.Background()); err == nil {
		t.Error("servingCheck passed before the port was opened")
	}
	close(served)
	if err := check(context.Background()); err != nil {
		t.Errorf("servingCheck after the port opened = %v, want nil", err)
	}
}

// A worker that is unavailable, whether refusing workloads until it registers
// or unreachable after a restart, reaches atelet's caller as Unavailable so the
// resume or suspend is retried. Any other worker failure is Internal.
func TestWorkerCallError(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
		want codes.Code
	}{
		{name: "worker refuses", err: status.Error(codes.Unavailable, "worker has not registered yet"), want: codes.Unavailable},
		{name: "worker unreachable", err: fmt.Errorf("dial: %w", status.Error(codes.Unavailable, "connection refused")), want: codes.Unavailable},
		{name: "worker fails", err: status.Error(codes.Internal, "sandbox would not start"), want: codes.Internal},
		{name: "worker canceled", err: status.Error(codes.Canceled, "gave up waiting for the actor's lock: context canceled"), want: codes.Internal},
		{name: "worker deadline exceeded", err: status.Error(codes.DeadlineExceeded, "gave up waiting for the actor's lock: context deadline exceeded"), want: codes.Internal},
		{name: "plain error", err: errors.New("boom"), want: codes.Internal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := apierror.Code(workerCallError("RestoreWorkload", tc.err)); got != tc.want {
				t.Errorf("workerCallError() code = %v, want %v", got, tc.want)
			}
		})
	}
}

// rootfsForm picks EROFS layer images only for microVM actors when the
// RootfsErofs preview gate is enabled.
func TestRootfsForm(t *testing.T) {
	off := &Atelet{previewGates: preview.NewForTest(t)}
	on := &Atelet{previewGates: preview.NewForTest(t, string(preview.GateRootfsErofs))}
	nilGates := &Atelet{}

	for _, tc := range []struct {
		name  string
		s     *Atelet
		class string
		want  imagecache.Form
	}{
		{name: "gate off microvm", s: off, class: "microvm", want: imagecache.Form{}},
		{name: "nil gates microvm", s: nilGates, class: "microvm", want: imagecache.Form{}},
		{name: "gate on microvm", s: on, class: "microvm", want: imagecache.Form{EROFS: true}},
		{name: "gate on gvisor", s: on, class: "gvisor", want: imagecache.Form{}},
		{name: "gate on empty", s: on, class: "", want: imagecache.Form{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.rootfsForm(tc.class); got != tc.want {
				t.Errorf("rootfsForm(%q) = %+v, want %+v", tc.class, got, tc.want)
			}
		})
	}
}

// restoreRootfsForm matches MEMORY and ROOTFS snapshots to their recorded
// layer format regardless of the preview gate, while VOLUMES cold-boots using
// the current gate.
func TestRestoreRootfsForm(t *testing.T) {
	off := &Atelet{previewGates: preview.NewForTest(t)}
	on := &Atelet{previewGates: preview.NewForTest(t, string(preview.GateRootfsErofs))}
	erofsFiles := []string{"config.json", erofsLayersSnapshotFile}
	plainFiles := []string{"config.json", "rootfs-upper-app.tar"}

	for _, tc := range []struct {
		name     string
		s        *Atelet
		class    string
		fidelity ateletpb.SnapshotFidelity
		files    []string
		want     imagecache.Form
	}{
		{name: "memory erofs snapshot with gate off", s: off, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, files: erofsFiles, want: imagecache.Form{EROFS: true}},
		{name: "memory plain snapshot with gate on", s: on, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, files: plainFiles, want: imagecache.Form{}},
		{name: "rootfs erofs snapshot with gate off", s: off, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, files: erofsFiles, want: imagecache.Form{EROFS: true}},
		{name: "rootfs plain snapshot with gate on", s: on, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS, files: plainFiles, want: imagecache.Form{}},
		{name: "volumes with gate on ignores snapshot files", s: on, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, files: plainFiles, want: imagecache.Form{EROFS: true}},
		{name: "volumes with gate off ignores snapshot files", s: off, class: "microvm", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES, files: erofsFiles, want: imagecache.Form{}},
		{name: "gvisor always fs", s: on, class: "gvisor", fidelity: ateletpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY, files: erofsFiles, want: imagecache.Form{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.s.restoreRootfsForm(tc.class, tc.fidelity, tc.files); got != tc.want {
				t.Errorf("restoreRootfsForm() = %+v, want %+v", got, tc.want)
			}
		})
	}
}
