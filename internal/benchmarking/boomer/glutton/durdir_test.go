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

package glutton

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	gluttonsvc "go.ate.dev/substrate/internal/benchmarking/glutton"
	"go.ate.dev/substrate/internal/benchmarking/glutton/fake"
	gluttonpb "go.ate.dev/substrate/internal/proto/glutton"
	"go.opentelemetry.io/otel/trace/noop"
)

func TestDurDirLoopSequence(t *testing.T) {
	tests := []struct {
		name          string
		resumeMode    string
		lifecycleMode string
		wantGRPCCall  []string
		wantHTTPCall  []string
		wantMode      ateapi.DurabilityMode
	}{
		{
			name:         "explicit resume mode",
			resumeMode:   dynconfig.ResumeModeExplicit,
			wantGRPCCall: []string{"SuspendActor(async)", "ResumeActor"},
			wantHTTPCall: []string{fake.ReadDiskRoute, fake.ReadDiskRoute, fake.WriteDiskRoute},
			wantMode:     ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
		{
			name:         "implicit resume mode",
			resumeMode:   dynconfig.ResumeModeImplicit,
			wantGRPCCall: []string{"SuspendActor(async)"}, // No ResumeActor RPC!
			wantHTTPCall: []string{fake.ReadDiskRoute, fake.ReadDiskRoute, fake.WriteDiskRoute},
			wantMode:     ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
		{
			name:          "sync lifecycle mode",
			lifecycleMode: dynconfig.LifecycleModeSync,
			resumeMode:    dynconfig.ResumeModeExplicit,
			wantGRPCCall:  []string{"SuspendActor", "ResumeActor"},
			wantHTTPCall:  []string{fake.ReadDiskRoute, fake.ReadDiskRoute, fake.WriteDiskRoute},
			wantMode:      ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		},
		{
			name:          "async lifecycle mode",
			lifecycleMode: dynconfig.LifecycleModeAsync,
			resumeMode:    dynconfig.ResumeModeExplicit,
			wantGRPCCall:  []string{"SuspendActor(async)", "ResumeActor"},
			wantHTTPCall:  []string{fake.ReadDiskRoute, fake.ReadDiskRoute, fake.WriteDiskRoute},
			wantMode:      ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fake.Server{Data: []byte("seq content")}
			fakeCtrl := &fakeControlClient{}
			cfg := &userclass.Config{
				APIStub: fakeCtrl,
				Dyn: dynconfig.Static(durDirKnobs{
					Lifecycle: dynconfig.Lifecycle{ResumeMode: tc.resumeMode, LifecycleMode: tc.lifecycleMode},
				}),
			}
			du := newTestDurDirUser(t, srv, cfg)
			du.expectedDigest = srv.HexDigest()

			du.step(context.Background(), dynconfig.Get[durDirKnobs](cfg.Dyn))

			if got := fakeCtrl.recordedCalls(); !reflect.DeepEqual(got, tc.wantGRPCCall) {
				t.Errorf("gRPC calls: got %v, want %v", got, tc.wantGRPCCall)
			}
			if got := srv.RecordedPaths(); !reflect.DeepEqual(got, tc.wantHTTPCall) {
				t.Errorf("HTTP calls: got %v, want %v", got, tc.wantHTTPCall)
			}
			for _, req := range fakeCtrl.recordedSuspendRequests() {
				if got := req.GetOptions().GetMode(); got != tc.wantMode {
					t.Errorf("suspend mode = %v, want %v", got, tc.wantMode)
				}
			}
		})
	}
}

func TestDurDirUsesConfiguredFileSize(t *testing.T) {
	configuredSize := int64(1048576) // 1 MiB
	srv := &fake.Server{Data: make([]byte, configuredSize)}
	du := newTestDurDirUser(t, srv, nil)

	if err := du.writeDisk(context.Background(), "TestConfiguredSize", configuredSize, gluttonpb.WriteMode_WRITE_MODE_TRUNCATE); err != nil {
		t.Fatalf("writeDisk failed: %v", err)
	}

	recorded := srv.RecordedWriteSizes()
	if len(recorded) != 1 {
		t.Fatalf("recorded write sizes: got %d calls, want 1", len(recorded))
	}
	if int64(recorded[0]) != configuredSize {
		t.Errorf("WriteDisk received size %d, want %d", recorded[0], configuredSize)
	}
}

func TestDurDirTestFileIsAValidGluttonKey(t *testing.T) {
	if !regexp.MustCompile(`^[a-zA-Z0-9_-]+$`).MatchString(durDirTestFile) {
		t.Fatalf("durDirTestFile %q would be rejected by glutton", durDirTestFile)
	}
}

func TestDurDirDigestOnlyAcceptsEmptyPayload(t *testing.T) {
	srv := &fake.Server{
		Data:         make([]byte, 1024),
		EmptyPayload: true,
	}
	du := newTestDurDirUser(t, srv, nil)
	du.expectedDigest = srv.HexDigest()

	if err := du.readDisk(context.Background(), t.Name(), gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY); err != nil {
		t.Fatalf("expected readDisk to succeed in digest-only mode with empty payload, got: %v", err)
	}
}

func TestDurDirDataModeRejectsEmptyPayload(t *testing.T) {
	srv := &fake.Server{
		Data:         make([]byte, 1024),
		EmptyPayload: true,
	}
	du := newTestDurDirUser(t, srv, nil)
	du.expectedDigest = srv.HexDigest()

	if err := du.readDisk(context.Background(), t.Name(), gluttonpb.ReadMode_READ_MODE_DATA); err == nil {
		t.Fatalf("expected readDisk to fail in data mode with empty payload, got nil")
	}
}

func TestDurDirDigestOnlyStillRejectsWrongDigest(t *testing.T) {
	wrongHash := sha256.Sum256([]byte("wrong data"))
	srv := &fake.Server{
		Data:         make([]byte, 1024),
		Digest:       wrongHash[:],
		EmptyPayload: true,
	}
	du := newTestDurDirUser(t, srv, nil)
	h := sha256.Sum256(srv.Data)
	du.expectedDigest = hex.EncodeToString(h[:])

	if err := du.readDisk(context.Background(), t.Name(), gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY); err == nil {
		t.Fatalf("expected readDisk to fail in digest-only mode on wrong digest, got nil")
	}
}

func TestDurDirReadModeSentOnWire(t *testing.T) {
	srv := &fake.Server{}
	du := newTestDurDirUser(t, srv, nil)
	du.expectedDigest = srv.HexDigest()

	if err := du.readDisk(context.Background(), t.Name(), gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY); err != nil {
		t.Fatalf("readDisk failed: %v", err)
	}

	recorded := srv.RecordedReadModes()
	if len(recorded) != 1 {
		t.Fatalf("recorded read modes: got %d calls, want 1", len(recorded))
	}
	if recorded[0] != gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY {
		t.Errorf("wire ReadMode: got %v, want %v", recorded[0], gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY)
	}
}

func TestDurDirBootstrapUsesConfiguredResumeMode(t *testing.T) {
	tests := []struct {
		name            string
		resumeMode      string
		wantResumeActor bool
	}{
		{
			name:            "explicit resume mode",
			resumeMode:      dynconfig.ResumeModeExplicit,
			wantResumeActor: true,
		},
		{
			name:            "implicit resume mode",
			resumeMode:      dynconfig.ResumeModeImplicit,
			wantResumeActor: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			srv := &fake.Server{Data: []byte("data")}
			fakeCtrl := &fakeControlClient{}
			cfg := newTestConfig(t, srv, &userclass.Config{
				APIStub: fakeCtrl,
				Dyn: dynconfig.Static(durDirKnobs{
					FileSize:  int64(len(srv.Data)),
					Lifecycle: dynconfig.Lifecycle{ResumeMode: tc.resumeMode},
				}),
			})

			rt := &durDirRuntime{cfg: cfg}
			_, err := rt.startUser(context.Background(), dynconfig.Get[durDirKnobs](cfg.Dyn))
			if err != nil {
				t.Fatalf("startUser failed: %v", err)
			}

			calls := fakeCtrl.recordedCalls()
			gotResumeActor := slices.Contains(calls, "ResumeActor")
			if gotResumeActor != tc.wantResumeActor {
				t.Errorf("ResumeActor in recordedCalls: got %v, want %v (calls = %v)", gotResumeActor, tc.wantResumeActor, calls)
			}
		})
	}
}

func TestDurDirBootstrapFailureSuspendsBeforeDelete(t *testing.T) {
	srv := &fake.Server{Status: http.StatusInternalServerError}
	fakeCtrl := &fakeControlClient{}
	cfg := newTestConfig(t, srv, &userclass.Config{
		APIStub: fakeCtrl,
		Dyn: dynconfig.Static(durDirKnobs{
			FileSize:  1024,
			Lifecycle: dynconfig.Lifecycle{ResumeMode: dynconfig.ResumeModeExplicit},
		}),
	})

	rt := &durDirRuntime{cfg: cfg}
	_, err := rt.startUser(context.Background(), dynconfig.Get[durDirKnobs](cfg.Dyn))
	if err == nil {
		t.Fatalf("startUser expected error on failing server, got nil")
	}

	calls := fakeCtrl.recordedCalls()
	if len(calls) < 2 || calls[len(calls)-2] != "SuspendActor(async)" || calls[len(calls)-1] != "DeleteActor" {
		t.Errorf("recordedCalls must end with [SuspendActor(async), DeleteActor], got %v", calls)
	}
	suspends := fakeCtrl.recordedSuspendRequests()
	if len(suspends) == 0 {
		t.Fatalf("got no SuspendActor requests")
	}
	if got, want := suspends[len(suspends)-1].GetOptions().GetMode(), ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS; got != want {
		t.Errorf("suspend mode = %v, want %v", got, want)
	}
}

func TestDurDirShutdownHibernatesBeforeDelete(t *testing.T) {
	tests := []struct {
		name          string
		lifecycleMode string
		wantCalls     []string
		wantMode      ateapi.DurabilityMode
	}{
		{
			name:      "default lifecycle mode",
			wantCalls: []string{"SuspendActor(async)", "DeleteActor"},
			wantMode:  ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
		{
			name:          "sync lifecycle mode",
			lifecycleMode: dynconfig.LifecycleModeSync,
			wantCalls:     []string{"SuspendActor", "DeleteActor"},
			wantMode:      ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS,
		},
		{
			name:          "async lifecycle mode",
			lifecycleMode: dynconfig.LifecycleModeAsync,
			wantCalls:     []string{"SuspendActor(async)", "DeleteActor"},
			wantMode:      ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			fakeCtrl := &fakeControlClient{}
			cfg := &userclass.Config{
				APIStub: fakeCtrl,
				Dyn: dynconfig.Static(durDirKnobs{
					Lifecycle: dynconfig.Lifecycle{LifecycleMode: tc.lifecycleMode},
				}),
			}
			du := newTestDurDirUser(t, &fake.Server{}, cfg)

			rt := &durDirRuntime{cfg: du.cfg}
			rt.users.Store(boomerutil.GoroutineID(), du)
			rt.shutdown(context.Background())

			if got := fakeCtrl.recordedCalls(); !reflect.DeepEqual(got, tc.wantCalls) {
				t.Errorf("recordedCalls = %v, want %v", got, tc.wantCalls)
			}
			suspends := fakeCtrl.recordedSuspendRequests()
			if len(suspends) != 1 {
				t.Fatalf("got %d SuspendActor requests, want 1", len(suspends))
			}
			if got := suspends[0].GetOptions().GetMode(); got != tc.wantMode {
				t.Errorf("suspend mode = %v, want %v", got, tc.wantMode)
			}
		})
	}
}

func TestDurDirSingleFileRotatingChurn(t *testing.T) {
	tempDir := t.TempDir()
	startGlutton := func() (*gluttonsvc.Service, *httptest.Server) {
		t.Helper()
		svc, err := gluttonsvc.New(tempDir)
		if err != nil {
			t.Fatalf("glutton.New: %v", err)
		}
		h, err := gluttonsvc.Handler(gluttonsvc.ModeHTTP, svc)
		if err != nil {
			svc.Close()
			t.Fatalf("glutton.Handler: %v", err)
		}
		return svc, httptest.NewServer(h)
	}

	svc1, ts1 := startGlutton()
	defer svc1.Close()
	defer ts1.Close()

	fakeCtrl := &fakeControlClient{}
	knobs := durDirKnobs{
		FileSize:  8192,
		ChurnSize: 4096,
		ReadMode:  readModeDigest,
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  ts1.URL,
		HTTPClient: ts1.Client(),
		APIStub:    fakeCtrl,
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	assertDigest := func(label string, u *durDirUser, data []byte) {
		t.Helper()
		sum := sha256.Sum256(data)
		if got, want := u.expectedDigest, hex.EncodeToString(sum[:]); got != want {
			t.Errorf("%s: expectedDigest = %q, want %q", label, got, want)
		}
	}

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	path := filepath.Join(tempDir, durDirTestFile)
	afterBootstrap, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after bootstrap: %v", err)
	}
	if len(afterBootstrap) != 8192 {
		t.Fatalf("file size after bootstrap = %d, want 8192", len(afterBootstrap))
	}
	assertDigest("bootstrap", u, afterBootstrap)

	u.step(context.Background(), knobs)
	afterStep1, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after step 1: %v", err)
	}
	if len(afterStep1) != 8192 {
		t.Fatalf("file size after step 1 = %d, want 8192", len(afterStep1))
	}
	if bytes.Equal(afterBootstrap[:4096], afterStep1[:4096]) {
		t.Error("step 1 churn left [0,4Ki) unchanged")
	}
	if !bytes.Equal(afterBootstrap[4096:], afterStep1[4096:]) {
		t.Error("step 1 churn touched [4Ki,8Ki)")
	}
	assertDigest("step 1", u, afterStep1)

	// Simulate a cold-boot resume (SNAPSHOT_FIDELITY_VOLUMES): a brand-new
	// glutton service with empty in-memory state backed by the same durable
	// directory must still advance to [4Ki,8Ki) via the client-tracked offset.
	svc2, ts2 := startGlutton()
	defer svc2.Close()
	defer ts2.Close()
	cfg.RouterURL = ts2.URL
	cfg.HTTPClient = ts2.Client()

	u.step(context.Background(), knobs)
	afterStep2, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after step 2: %v", err)
	}
	if !bytes.Equal(afterStep1[:4096], afterStep2[:4096]) {
		t.Error("step 2 churn touched [0,4Ki); want advancing window across cold-boot restart")
	}
	if bytes.Equal(afterStep1[4096:], afterStep2[4096:]) {
		t.Error("step 2 churn left [4Ki,8Ki) unchanged")
	}
	assertDigest("step 2", u, afterStep2)

	// Verify final digest matches an explicit ReadDisk against the restarted server.
	if err := u.readDisk(context.Background(), "DurDirVerifyFinal", gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY); err != nil {
		t.Fatalf("final readDisk verification failed: %v", err)
	}
}

func TestDurDirSingleFileChurnExceedsFileSize(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := gluttonsvc.New(tempDir)
	if err != nil {
		t.Fatalf("glutton.New: %v", err)
	}
	defer svc.Close()

	h, err := gluttonsvc.Handler(gluttonsvc.ModeHTTP, svc)
	if err != nil {
		t.Fatalf("glutton.Handler: %v", err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	knobs := durDirKnobs{
		FileSize:  4096,
		ChurnSize: 16384, // larger than FileSize: glutton clamps to 4096
		ReadMode:  readModeDigest,
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  ts.URL,
		HTTPClient: ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	path := filepath.Join(tempDir, durDirTestFile)
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}

	u.step(context.Background(), knobs)
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if len(after) != 4096 {
		t.Fatalf("file size = %d, want 4096", len(after))
	}
	if bytes.Equal(before, after) {
		t.Error("oversized churn left file unchanged")
	}
	sum := sha256.Sum256(after)
	if got, want := u.expectedDigest, hex.EncodeToString(sum[:]); got != want {
		t.Errorf("expectedDigest = %q, want %q (overwrite likely failed size check)", got, want)
	}
}

func TestDurDirSingleFileDynamicResizeWithChurn(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := gluttonsvc.New(tempDir)
	if err != nil {
		t.Fatalf("glutton.New: %v", err)
	}
	defer svc.Close()

	h, err := gluttonsvc.Handler(gluttonsvc.ModeHTTP, svc)
	if err != nil {
		t.Fatalf("glutton.Handler: %v", err)
	}
	ts := httptest.NewServer(h)
	defer ts.Close()

	knobs := durDirKnobs{
		FileSize:  4096,
		ChurnSize: 2048,
		ReadMode:  readModeDigest,
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  ts.URL,
		HTTPClient: ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	u.step(context.Background(), knobs) // advances diskCursor to 2048

	// Dynamically raise FileSize: next step must truncate to the new size and
	// reset diskCursor, then the following step rotates on the resized file.
	resized := knobs
	resized.FileSize = 8192
	u.step(context.Background(), resized)

	path := filepath.Join(tempDir, durDirTestFile)
	afterResize, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after resize: %v", err)
	}
	if len(afterResize) != 8192 {
		t.Fatalf("file size after dynamic resize = %d, want 8192", len(afterResize))
	}
	if u.diskCursor != 0 {
		t.Errorf("diskCursor after resize = %d, want 0", u.diskCursor)
	}

	u.step(context.Background(), resized)
	afterRotate, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after rotate: %v", err)
	}
	if bytes.Equal(afterResize[:2048], afterRotate[:2048]) {
		t.Error("rotate after resize left [0,2Ki) unchanged")
	}
	if !bytes.Equal(afterResize[2048:], afterRotate[2048:]) {
		t.Error("rotate after resize touched [2Ki,8Ki)")
	}
}
