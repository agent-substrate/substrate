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
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"slices"
	"sync"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	gluttonsvc "go.ate.dev/substrate/internal/benchmarking/glutton"
	"go.ate.dev/substrate/internal/benchmarking/glutton/fake"
	gluttonpb "go.ate.dev/substrate/internal/proto/glutton"
	"go.opentelemetry.io/otel/trace/noop"
	"google.golang.org/protobuf/proto"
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

type recordedScriptCall struct {
	writes []*gluttonpb.WriteDiskRequest
	reads  []*gluttonpb.ReadDiskRequest
}

type recordingGluttonServer struct {
	tempDir string
	svc     *gluttonsvc.Service
	ts      *httptest.Server

	mu         sync.Mutex
	scripts    []recordedScriptCall
	failStatus []int // optional per-request HTTP status overrides (0 = pass through)
}

func newRecordingGluttonServer(t *testing.T) *recordingGluttonServer {
	t.Helper()
	tempDir := t.TempDir()
	svc, err := gluttonsvc.New(tempDir)
	if err != nil {
		t.Fatalf("glutton.New: %v", err)
	}
	t.Cleanup(svc.Close)

	h, err := gluttonsvc.Handler(gluttonsvc.ModeHTTP, svc)
	if err != nil {
		t.Fatalf("glutton.Handler: %v", err)
	}

	rec := &recordingGluttonServer{tempDir: tempDir, svc: svc}
	rec.ts = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if r.URL.Path == runScriptRoute {
			var req gluttonpb.RunScriptRequest
			if err := proto.Unmarshal(body, &req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			var call recordedScriptCall
			for _, step := range req.GetScript().GetSteps() {
				for _, opReq := range step.GetOperation().GetRequests() {
					if wd := opReq.GetWriteDisk(); wd != nil {
						call.writes = append(call.writes, wd)
					}
					if rd := opReq.GetReadDisk(); rd != nil {
						call.reads = append(call.reads, rd)
					}
				}
			}
			rec.mu.Lock()
			rec.scripts = append(rec.scripts, call)
			var statusOverride int
			if len(rec.failStatus) > 0 {
				statusOverride = rec.failStatus[0]
				rec.failStatus = rec.failStatus[1:]
			}
			rec.mu.Unlock()
			if statusOverride != 0 {
				http.Error(w, "injected failure", statusOverride)
				return
			}
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(rec.ts.Close)
	return rec
}

func (r *recordingGluttonServer) scriptCalls() []recordedScriptCall {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]recordedScriptCall, len(r.scripts))
	copy(out, r.scripts)
	return out
}

func (r *recordingGluttonServer) setFailStatuses(statuses ...int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.failStatus = append([]int(nil), statuses...)
}

func (r *recordingGluttonServer) readFiles(t *testing.T, numFiles, wantSize int) [][]byte {
	t.Helper()
	out := make([][]byte, numFiles)
	for i := range numFiles {
		key := durDirFileKey(i)
		data, err := os.ReadFile(filepath.Join(r.tempDir, key))
		if err != nil {
			t.Fatalf("read %s: %v", key, err)
		}
		if len(data) != wantSize {
			t.Fatalf("%s size = %d, want %d", key, len(data), wantSize)
		}
		out[i] = data
	}
	return out
}

var durDirHTTPMetrics = []string{
	"DurDirWrite",
	"DurDirServeInitial",
	"DurDirServeAfterResume",
	"DurDirServeWarm",
	"DurDirOverwrite",
}

type metricSnapshot struct {
	success map[string]float64
	failure map[string]float64
}

func snapshotDurDirMetrics() metricSnapshot {
	snap := metricSnapshot{
		success: make(map[string]float64, len(durDirHTTPMetrics)),
		failure: make(map[string]float64, len(durDirHTTPMetrics)),
	}
	for _, name := range durDirHTTPMetrics {
		snap.success[name] = getPromCounter(name, "success")
		snap.failure[name] = getPromCounter(name, "failure")
	}
	return snap
}

func assertDurDirMetricsDelta(t *testing.T, before metricSnapshot, wantSuccess, wantFailure map[string]int) {
	t.Helper()
	for _, name := range durDirHTTPMetrics {
		gotSucc := int(getPromCounter(name, "success") - before.success[name])
		gotFail := int(getPromCounter(name, "failure") - before.failure[name])
		if gotSucc != wantSuccess[name] {
			t.Errorf("metric %s success delta = %d, want %d", name, gotSucc, wantSuccess[name])
		}
		if gotFail != wantFailure[name] {
			t.Errorf("metric %s failure delta = %d, want %d", name, gotFail, wantFailure[name])
		}
	}
}

func readKeys(reqs []*gluttonpb.ReadDiskRequest) []string {
	keys := make([]string, len(reqs))
	for i, r := range reqs {
		keys[i] = r.GetKey()
	}
	return keys
}

func writeKeys(reqs []*gluttonpb.WriteDiskRequest) []string {
	keys := make([]string, len(reqs))
	for i, r := range reqs {
		keys[i] = r.GetKey()
	}
	return keys
}

func TestDurDirMultiFileSequentialSubsetsAndWrapAround(t *testing.T) {
	rec := newRecordingGluttonServer(t)
	knobs := durDirKnobs{
		FileSize:  256,
		ReadSize:  512, // 2 of 3 files read per cycle
		ChurnSize: 512, // 2 of 3 files rewritten per cycle
		NumFiles:  3,
		ReadMode:  readModeData, // multi-file /runscript must still send READ_MODE_DIGEST_ONLY
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  rec.ts.URL,
		HTTPClient: rec.ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	beforeMetrics := snapshotDurDirMetrics()

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	afterBootstrap := rec.readFiles(t, 3, 256)

	// Step 1: reads [0,1], overwrites [0,1], leaves 2 untouched.
	u.step(context.Background(), knobs)
	afterStep1 := rec.readFiles(t, 3, 256)
	for _, i := range []int{0, 1} {
		if bytes.Equal(afterBootstrap[i], afterStep1[i]) {
			t.Errorf("step 1 left %s unchanged", durDirFileKey(i))
		}
	}
	if !bytes.Equal(afterBootstrap[2], afterStep1[2]) {
		t.Errorf("step 1 modified %s", durDirFileKey(2))
	}

	// Step 2: wraps mid-window — reads [2,0], overwrites [2,0], leaves 1 untouched.
	u.step(context.Background(), knobs)
	afterStep2 := rec.readFiles(t, 3, 256)
	for _, i := range []int{2, 0} {
		if bytes.Equal(afterStep1[i], afterStep2[i]) {
			t.Errorf("step 2 left %s unchanged", durDirFileKey(i))
		}
	}
	if !bytes.Equal(afterStep1[1], afterStep2[1]) {
		t.Errorf("step 2 modified %s", durDirFileKey(1))
	}

	// Step 3: reads [1,2], overwrites [1,2], leaves 0 untouched.
	u.step(context.Background(), knobs)
	afterStep3 := rec.readFiles(t, 3, 256)
	for _, i := range []int{1, 2} {
		if bytes.Equal(afterStep2[i], afterStep3[i]) {
			t.Errorf("step 3 left %s unchanged", durDirFileKey(i))
		}
	}
	if !bytes.Equal(afterStep2[0], afterStep3[0]) {
		t.Errorf("step 3 modified %s", durDirFileKey(0))
	}

	// Verify wire protocol: 2 bootstrap calls + 3 steps * 3 calls = 11 /runscript calls.
	calls := rec.scriptCalls()
	if len(calls) != 11 {
		t.Fatalf("recorded /runscript calls = %d, want 11", len(calls))
	}
	// Every read call must force READ_MODE_DIGEST_ONLY despite ReadMode=data.
	for i, c := range calls {
		for _, rd := range c.reads {
			if rd.GetReadMode() != gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY {
				t.Errorf("call %d read %s used mode %v, want READ_MODE_DIGEST_ONLY", i, rd.GetKey(), rd.GetReadMode())
			}
		}
		for _, wd := range c.writes {
			if wd.GetWriteMode() != gluttonpb.WriteMode_WRITE_MODE_TRUNCATE {
				t.Errorf("call %d write %s used mode %v, want WRITE_MODE_TRUNCATE", i, wd.GetKey(), wd.GetWriteMode())
			}
		}
	}

	wantWindows := [][]string{
		{"bench-data-0000", "bench-data-0001"},
		{"bench-data-0002", "bench-data-0000"},
		{"bench-data-0001", "bench-data-0002"},
	}
	for stepIdx, want := range wantWindows {
		base := 2 + stepIdx*3
		if got := readKeys(calls[base].reads); !reflect.DeepEqual(got, want) {
			t.Errorf("step %d ServeAfterResume keys = %v, want %v", stepIdx+1, got, want)
		}
		if got := readKeys(calls[base+1].reads); !reflect.DeepEqual(got, want) {
			t.Errorf("step %d ServeWarm keys = %v, want %v", stepIdx+1, got, want)
		}
		if got := writeKeys(calls[base+2].writes); !reflect.DeepEqual(got, want) {
			t.Errorf("step %d Overwrite keys = %v, want %v", stepIdx+1, got, want)
		}
	}

	assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
		"DurDirWrite":            1,
		"DurDirServeInitial":     1,
		"DurDirServeAfterResume": 3,
		"DurDirServeWarm":        3,
		"DurDirOverwrite":        3,
	}, nil)
}

func TestDurDirMultiFileReadCursorUnchangedOnFailure(t *testing.T) {
	rec := newRecordingGluttonServer(t)
	knobs := durDirKnobs{
		FileSize:  256,
		ReadSize:  512, // 2 of 4 files
		ChurnSize: 256,
		NumFiles:  4,
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  rec.ts.URL,
		HTTPClient: rec.ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	beforeMetrics := snapshotDurDirMetrics()

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}

	// Fail DurDirServeAfterResume: readCursor must remain 0.
	rec.setFailStatuses(http.StatusInternalServerError)
	u.step(context.Background(), knobs)
	if u.readCursor != 0 {
		t.Fatalf("readCursor after ServeAfterResume failure = %d, want 0", u.readCursor)
	}

	// Fail DurDirServeWarm (allow ServeAfterResume, fail second read): readCursor must still remain 0.
	rec.setFailStatuses(0, http.StatusInternalServerError)
	u.step(context.Background(), knobs)
	if u.readCursor != 0 {
		t.Fatalf("readCursor after ServeWarm failure = %d, want 0", u.readCursor)
	}

	// Next step succeeds and must still read [0, 1], then advance readCursor to 2.
	u.step(context.Background(), knobs)
	if u.readCursor != 2 {
		t.Fatalf("readCursor after successful step = %d, want 2", u.readCursor)
	}

	calls := rec.scriptCalls()
	// 2 bootstrap + 1 (failed ServeAfterResume) + 2 (ok ServeAfterResume + failed ServeWarm) + 3 (full step) = 8
	if len(calls) != 8 {
		t.Fatalf("recorded /runscript calls = %d, want 8", len(calls))
	}
	wantFirstWindow := []string{"bench-data-0000", "bench-data-0001"}
	if got := readKeys(calls[5].reads); !reflect.DeepEqual(got, wantFirstWindow) {
		t.Errorf("retry ServeAfterResume keys = %v, want %v", got, wantFirstWindow)
	}

	assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
		"DurDirWrite":            1,
		"DurDirServeInitial":     1,
		"DurDirServeAfterResume": 2,
		"DurDirServeWarm":        1,
		"DurDirOverwrite":        1,
	}, map[string]int{
		"DurDirServeAfterResume": 1,
		"DurDirServeWarm":        1,
	})
}

func TestDurDirMultiFileRandomSubsetReadAndOverwrite(t *testing.T) {
	rec := newRecordingGluttonServer(t)
	knobs := durDirKnobs{
		FileSize:   256,
		ReadSize:   512, // 2 random files read per cycle
		ChurnSize:  512, // 2 random files overwritten in-place per cycle
		NumFiles:   8,
		AccessMode: accessModeRandom,
		ReadMode:   readModeData, // default data mode: /runscript must still use READ_MODE_DIGEST_ONLY
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  rec.ts.URL,
		HTTPClient: rec.ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	beforeMetrics := snapshotDurDirMetrics()

	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	before := rec.readFiles(t, 8, 256)

	u.step(context.Background(), knobs)

	calls := rec.scriptCalls()
	// 2 bootstrap + 3 step calls = 5
	if len(calls) != 5 {
		t.Fatalf("recorded /runscript calls = %d, want 5", len(calls))
	}
	afterResume := calls[2]
	serveWarm := calls[3]
	overwrite := calls[4]

	if len(afterResume.reads) != 2 {
		t.Fatalf("ServeAfterResume read count = %d, want 2", len(afterResume.reads))
	}
	if !reflect.DeepEqual(readKeys(afterResume.reads), readKeys(serveWarm.reads)) {
		t.Errorf("ServeWarm keys %v != ServeAfterResume keys %v", readKeys(serveWarm.reads), readKeys(afterResume.reads))
	}
	if afterResume.reads[0].GetKey() == afterResume.reads[1].GetKey() {
		t.Errorf("ServeAfterResume sampled duplicate key %q", afterResume.reads[0].GetKey())
	}
	for _, rd := range append(slices.Clone(afterResume.reads), serveWarm.reads...) {
		if rd.GetReadMode() != gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY {
			t.Errorf("read %s mode = %v, want READ_MODE_DIGEST_ONLY", rd.GetKey(), rd.GetReadMode())
		}
	}

	if len(overwrite.writes) != 2 {
		t.Fatalf("Overwrite write count = %d, want 2", len(overwrite.writes))
	}
	if overwrite.writes[0].GetKey() == overwrite.writes[1].GetKey() {
		t.Errorf("Overwrite sampled duplicate key %q", overwrite.writes[0].GetKey())
	}
	writtenSet := make(map[string]bool, 2)
	for _, wd := range overwrite.writes {
		if wd.GetWriteMode() != gluttonpb.WriteMode_WRITE_MODE_OVERWRITE {
			t.Errorf("random overwrite %s mode = %v, want WRITE_MODE_OVERWRITE", wd.GetKey(), wd.GetWriteMode())
		}
		writtenSet[wd.GetKey()] = true
	}

	after := rec.readFiles(t, 8, 256)
	changed := 0
	for i := range 8 {
		key := durDirFileKey(i)
		diff := !bytes.Equal(after[i], before[i])
		if diff != writtenSet[key] {
			t.Errorf("%s modified=%v, want %v", key, diff, writtenSet[key])
		}
		if diff {
			changed++
		}
	}
	if changed != 2 {
		t.Errorf("expected exactly 2 files overwritten in step, got %d", changed)
	}

	assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
		"DurDirWrite":            1,
		"DurDirServeInitial":     1,
		"DurDirServeAfterResume": 1,
		"DurDirServeWarm":        1,
		"DurDirOverwrite":        1,
	}, nil)
}

func TestDurDirMultiFileFullChurnAndOversizedClamping(t *testing.T) {
	// Direct overflow check on filesForBytes with math.MaxInt64.
	if got := filesForBytes(4, 256, math.MaxInt64); got != 4 {
		t.Fatalf("filesForBytes(4, 256, MaxInt64) = %d, want 4", got)
	}
	if got := filesForBytes(4, 256, 1); got != 1 {
		t.Fatalf("filesForBytes(4, 256, 1) = %d, want 1", got)
	}
	if got := filesForBytes(4, 256, 0); got != 4 {
		t.Fatalf("filesForBytes(4, 256, 0) = %d, want 4", got)
	}

	rec := newRecordingGluttonServer(t)
	knobs := durDirKnobs{
		FileSize:  256,
		NumFiles:  4,
		ReadSize:  0, // read all 4 files
		ChurnSize: 0, // rewrite all 4 files
		Lifecycle: dynconfig.Lifecycle{
			ResumeMode:    dynconfig.ResumeModeExplicit,
			LifecycleMode: dynconfig.LifecycleModeAsync,
		},
	}
	cfg := &userclass.Config{
		Atespace:   "test-atespace",
		RouterURL:  rec.ts.URL,
		HTTPClient: rec.ts.Client(),
		APIStub:    &fakeControlClient{},
		Tracer:     noop.NewTracerProvider().Tracer("test"),
		Dyn:        dynconfig.Static(knobs),
	}

	beforeMetrics := snapshotDurDirMetrics()
	rt := &durDirRuntime{cfg: cfg}
	u, err := rt.startUser(context.Background(), knobs)
	if err != nil {
		t.Fatalf("startUser failed: %v", err)
	}
	afterBootstrap := rec.readFiles(t, 4, 256)

	// Step 1: ChurnSize == 0 and ReadSize == 0 must read and overwrite all 4 files.
	u.step(context.Background(), knobs)
	afterStep1 := rec.readFiles(t, 4, 256)
	for i := range 4 {
		if bytes.Equal(afterBootstrap[i], afterStep1[i]) {
			t.Errorf("step 1 (ChurnSize=0) left %s unchanged", durDirFileKey(i))
		}
	}

	// Step 2: Oversized ReadSize and ChurnSize clamp cleanly to NumFiles.
	oversized := knobs
	oversized.ReadSize = 10000
	oversized.ChurnSize = 10000
	u.step(context.Background(), oversized)
	afterStep2 := rec.readFiles(t, 4, 256)
	for i := range 4 {
		if bytes.Equal(afterStep1[i], afterStep2[i]) {
			t.Errorf("step 2 (oversized ChurnSize) left %s unchanged", durDirFileKey(i))
		}
	}

	calls := rec.scriptCalls()
	if len(calls) != 8 {
		t.Fatalf("recorded /runscript calls = %d, want 8", len(calls))
	}
	for _, idx := range []int{2, 3, 5, 6} {
		if len(calls[idx].reads) != 4 {
			t.Errorf("call %d read count = %d, want 4", idx, len(calls[idx].reads))
		}
	}
	for _, idx := range []int{4, 7} {
		if len(calls[idx].writes) != 4 {
			t.Errorf("call %d write count = %d, want 4", idx, len(calls[idx].writes))
		}
	}

	assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
		"DurDirWrite":            1,
		"DurDirServeInitial":     1,
		"DurDirServeAfterResume": 2,
		"DurDirServeWarm":        2,
		"DurDirOverwrite":        2,
	}, nil)
}

func TestDurDirLiveConfigChangePinsBootstrappedLayout(t *testing.T) {
	t.Run("multi-file VU ignores live NumFiles and FileSize changes", func(t *testing.T) {
		rec := newRecordingGluttonServer(t)
		knobs := durDirKnobs{
			FileSize:  256,
			NumFiles:  4,
			ChurnSize: 256,
			Lifecycle: dynconfig.Lifecycle{
				ResumeMode:    dynconfig.ResumeModeExplicit,
				LifecycleMode: dynconfig.LifecycleModeAsync,
			},
		}
		cfg := &userclass.Config{
			Atespace:   "test-atespace",
			RouterURL:  rec.ts.URL,
			HTTPClient: rec.ts.Client(),
			APIStub:    &fakeControlClient{},
			Tracer:     noop.NewTracerProvider().Tracer("test"),
			Dyn:        dynconfig.Static(knobs),
		}

		beforeMetrics := snapshotDurDirMetrics()
		rt := &durDirRuntime{cfg: cfg}
		u, err := rt.startUser(context.Background(), knobs)
		if err != nil {
			t.Fatalf("startUser failed: %v", err)
		}

		// Live update changes NumFiles (4 -> 8) and FileSize (256 -> 512), plus switches to random access.
		mutated := knobs
		mutated.NumFiles = 8
		mutated.FileSize = 512
		mutated.ReadSize = 256
		mutated.ChurnSize = 256
		mutated.AccessMode = accessModeRandom
		u.step(context.Background(), mutated)

		// Live update changes NumFiles back to 1 and FileSize to 1024.
		singleCfg := knobs
		singleCfg.NumFiles = 1
		singleCfg.FileSize = 1024
		singleCfg.ReadSize = 0
		singleCfg.ChurnSize = 0
		u.step(context.Background(), singleCfg)

		// All 4 bootstrapped files remain 256B and no extra files were created.
		rec.readFiles(t, 4, 256)
		if _, err := os.Stat(filepath.Join(rec.tempDir, durDirFileKey(4))); !os.IsNotExist(err) {
			t.Errorf("unexpected file %s created after live NumFiles change", durDirFileKey(4))
		}
		assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
			"DurDirWrite":            1,
			"DurDirServeInitial":     1,
			"DurDirServeAfterResume": 2,
			"DurDirServeWarm":        2,
			"DurDirOverwrite":        2,
		}, nil)
	})

	t.Run("single-file VU ignores live switch to multi-file even with ChurnSize over 2 GiB", func(t *testing.T) {
		rec := newRecordingGluttonServer(t)
		knobs := durDirKnobs{
			FileSize: 4096,
			NumFiles: 1,
			ReadMode: readModeDigest,
			Lifecycle: dynconfig.Lifecycle{
				ResumeMode:    dynconfig.ResumeModeExplicit,
				LifecycleMode: dynconfig.LifecycleModeAsync,
			},
		}
		cfg := &userclass.Config{
			Atespace:   "test-atespace",
			RouterURL:  rec.ts.URL,
			HTTPClient: rec.ts.Client(),
			APIStub:    &fakeControlClient{},
			Tracer:     noop.NewTracerProvider().Tracer("test"),
			Dyn:        dynconfig.Static(knobs),
		}

		beforeMetrics := snapshotDurDirMetrics()
		rt := &durDirRuntime{cfg: cfg}
		u, err := rt.startUser(context.Background(), knobs)
		if err != nil {
			t.Fatalf("startUser failed: %v", err)
		}

		// Live update switches to multi-file with ChurnSize > math.MaxInt32.
		mutated := knobs
		mutated.NumFiles = 4
		mutated.ChurnSize = 3 << 30
		u.step(context.Background(), mutated)

		if len(rec.scriptCalls()) != 0 {
			t.Errorf("single-file VU unexpectedly issued %d /runscript calls", len(rec.scriptCalls()))
		}
		assertDurDirMetricsDelta(t, beforeMetrics, map[string]int{
			"DurDirWrite":            1,
			"DurDirServeInitial":     1,
			"DurDirServeAfterResume": 1,
			"DurDirServeWarm":        1,
			"DurDirOverwrite":        1,
		}, nil)
	})
}
