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
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/ateinterceptors"
	"go.ate.dev/substrate/internal/atenet"
	"go.ate.dev/substrate/internal/benchmarking/boomer/boomerutil"
	"go.ate.dev/substrate/internal/benchmarking/boomer/dynconfig"
	bmetrics "go.ate.dev/substrate/internal/benchmarking/boomer/metrics"
	"go.ate.dev/substrate/internal/benchmarking/boomer/userclass"
	gluttonpb "go.ate.dev/substrate/internal/proto/glutton"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/propagation"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	// Locust class name from tests/durdir.py; must match boomer.Task.Name.
	durDirUserClass    = "DurdirUser"
	defaultDurTemplate = "glutton-durdir-data"

	writeDiskRoute = "/writedisk"
	readDiskRoute  = "/readdisk"
	runScriptRoute = "/runscript"

	durDirTestFile = "bench-data"

	defaultFileSize int64 = 8388608 // 8 MiB
)

func init() {
	userclass.Add(userclass.Entry{
		Name:       "durdir",
		LocustFile: "durdir.py",
		UserClass:  durDirUserClass,
		Config:     durDirCodec,
		Init:       initDurDir,
	})
}

// initDurDir creates a runtime tied to cfg and returns a boomer-compatible task
// function plus a Shutdown hook the caller should run before exit.
func initDurDir(cfg *userclass.Config) (taskFn func(), shutdown func(context.Context)) {
	if cfg.Tracer == nil {
		cfg.Tracer = otel.Tracer("substrate-boomer/glutton-durdir")
	}
	rt := &durDirRuntime{cfg: cfg}
	return rt.iterate, rt.shutdown
}

type durDirRuntime struct {
	cfg   *userclass.Config
	users sync.Map // goroutineID -> *durDirUser
}

func (r *durDirRuntime) dynamicWait() time.Duration {
	return dynconfig.Get[durDirKnobs](r.cfg.Dyn).WaitTime.Draw()
}

func (r *durDirRuntime) iterate() {
	gid := boomerutil.GoroutineID()
	val, loaded := r.users.Load(gid)
	if !loaded {
		dynCfg := dynconfig.Get[durDirKnobs](r.cfg.Dyn)
		u, err := r.startUser(context.Background(), dynCfg)
		if err != nil {
			slog.Warn("durdir on_start failed; goroutine will retry next iter",
				slog.String("err", err.Error()))
			time.Sleep(r.dynamicWait())
			return
		}
		val, _ = r.users.LoadOrStore(gid, u)
	}
	user := val.(*durDirUser)

	dynCfg := dynconfig.Get[durDirKnobs](r.cfg.Dyn)
	ctx := context.Background()
	user.step(ctx, dynCfg)

	time.Sleep(r.dynamicWait())
}

func (r *durDirRuntime) startUser(ctx context.Context, dynCfg durDirKnobs) (*durDirUser, error) {
	tmpl := dynCfg.Template
	if tmpl == "" {
		tmpl = defaultDurTemplate
	}

	u := &durDirUser{
		cfg:          r.cfg,
		actorName:    "sb-" + uuid.NewString(),
		templateName: tmpl,
		userClass:    durDirUserClass,
	}
	bmetrics.UpdateUsers(durDirUserClass, 1)
	if err := u.ensureAtespace(ctx); err != nil {
		bmetrics.UpdateUsers(durDirUserClass, -1)
		return nil, err
	}
	if err := u.create(ctx); err != nil {
		bmetrics.UpdateUsers(durDirUserClass, -1)
		return nil, err
	}
	if err := u.bootstrap(ctx, dynCfg); err != nil {
		u.hibernateAndDelete(ctx, dynCfg)
		bmetrics.UpdateUsers(durDirUserClass, -1)
		return nil, err
	}
	return u, nil
}

func (r *durDirRuntime) shutdown(ctx context.Context) {
	dynCfg := dynconfig.Get[durDirKnobs](r.cfg.Dyn)
	r.users.Range(func(_, val any) bool {
		u := val.(*durDirUser)
		u.hibernateAndDelete(ctx, dynCfg)
		bmetrics.UpdateUsers(durDirUserClass, -1)
		return true
	})
}

type durDirUser struct {
	cfg            *userclass.Config
	actorName      string
	templateName   string
	userClass      string
	numFiles       int
	expectedDigest string
	expectedSize   int64
	diskCursor     int64
	readCursor     int
	fileCursor     int
}

func (u *durDirUser) ref() *ateapi.ObjectRef {
	return &ateapi.ObjectRef{Atespace: u.cfg.Atespace, Name: u.actorName}
}

func (u *durDirUser) ensureAtespace(ctx context.Context) error {
	return u.tracedCall(ctx, "CreateAtespace", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.CreateAtespace(callCtx, &ateapi.CreateAtespaceRequest{
			Atespace: &ateapi.Atespace{
				Metadata: &ateapi.ResourceMetadata{
					Name: u.cfg.Atespace,
				},
			},
		}, grpc.Trailer(tr))
		if err == nil {
			return nil
		}
		if s, ok := status.FromError(err); ok && s.Code() == codes.AlreadyExists {
			return nil
		}
		return err
	})
}

func (u *durDirUser) create(ctx context.Context) error {
	return u.tracedCall(ctx, "CreateActor", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.CreateActor(callCtx, &ateapi.CreateActorRequest{
			Actor: &ateapi.Actor{
				Metadata:      &ateapi.ResourceMetadata{Atespace: u.cfg.Atespace, Name: u.actorName},
				ActorTemplate: &ateapi.ObjectRef{Atespace: templateAtespace, Name: u.templateName},
			},
		}, grpc.Trailer(tr))
		return err
	})
}

func (u *durDirUser) resume(ctx context.Context, mode string) bool {
	// In implicit mode, the actor stays suspended until router traffic wakes it.
	if mode == dynconfig.ResumeModeImplicit {
		return true
	}
	err := u.tracedCall(ctx, "ResumeActor", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.ResumeActor(callCtx, &ateapi.ResumeActorRequest{
			Actor: u.ref(),
		}, grpc.Trailer(tr))
		return err
	})
	return err == nil
}

func (u *durDirUser) pause(ctx context.Context) {
	_ = u.tracedCall(ctx, "SuspendActorAsync", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.SuspendActor(callCtx, &ateapi.SuspendActorRequest{
			Actor:   u.ref(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		}, grpc.Trailer(tr))
		return err
	})
}

func (u *durDirUser) suspend(ctx context.Context) {
	_ = u.tracedCall(ctx, "SuspendActor", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.SuspendActor(callCtx, &ateapi.SuspendActorRequest{
			Actor:   u.ref(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		}, grpc.Trailer(tr))
		return err
	})
}

func (u *durDirUser) hibernate(ctx context.Context, dynCfg durDirKnobs) {
	if dynCfg.LifecycleMode == dynconfig.LifecycleModeSync {
		u.suspend(ctx)
	} else {
		u.pause(ctx)
	}
}

// hibernateAndDelete hibernates (suspends or pauses) the actor before deleting it.
// The hibernate call is unmetered (teardown precondition, not benchmark latency),
// while the delete is metered so true leaks still surface in failures.csv.
func (u *durDirUser) hibernateAndDelete(ctx context.Context, dynCfg durDirKnobs) {
	if dynCfg.LifecycleMode == dynconfig.LifecycleModeSync {
		_, _ = u.cfg.APIStub.SuspendActor(ctx, &ateapi.SuspendActorRequest{
			Actor:   u.ref(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_SYNCHRONOUS},
		})
	} else {
		_, _ = u.cfg.APIStub.SuspendActor(ctx, &ateapi.SuspendActorRequest{
			Actor:   u.ref(),
			Options: &ateapi.SuspendOptions{Mode: ateapi.DurabilityMode_DURABILITY_MODE_ASYNCHRONOUS},
		})
	}
	u.delete(ctx)
}

func (u *durDirUser) delete(ctx context.Context) {
	_ = u.tracedCall(ctx, "DeleteActor", func(callCtx context.Context, tr *metadata.MD) error {
		_, err := u.cfg.APIStub.DeleteActor(callCtx, &ateapi.DeleteActorRequest{
			Actor: u.ref(),
		}, grpc.Trailer(tr))
		return err
	})
}

func (u *durDirUser) tracedCall(ctx context.Context, name string, do func(context.Context, *metadata.MD) error) error {
	ctx, span := u.cfg.Tracer.Start(ctx, name)
	defer span.End()

	start := time.Now()
	var tr metadata.MD
	err := do(ctx, &tr)
	latency := time.Since(start)

	// Report wall clock; the server's own elapsed time stays on the span.
	if serverLatency, source := boomerutil.ElapsedFromMD(tr, ateinterceptors.ServerElapsedTrailer, 0); source == boomerutil.SourceServer {
		span.SetAttributes(attribute.Float64("server.elapsed_ms", boomerutil.MsFloat(serverLatency)))
	}
	boomerutil.LogSampledTrace(span, name, latency, boomerutil.SourceClient, err)
	if err != nil {
		bmetrics.RecordFailure("grpc", name, u.userClass, latency, err.Error())
		return err
	}
	bmetrics.RecordSuccess("grpc", name, u.userClass, latency, 0)
	return nil
}

func (u *durDirUser) params(dynCfg durDirKnobs) (int64, gluttonpb.ReadMode) {
	fileSize := dynCfg.FileSize
	if fileSize <= 0 {
		fileSize = defaultFileSize
	}
	readMode := gluttonpb.ReadMode_READ_MODE_DATA
	if dynCfg.ReadMode == readModeDigest {
		readMode = gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY
	}
	return fileSize, readMode
}

func (u *durDirUser) step(ctx context.Context, dynCfg durDirKnobs) {
	fileSize, readMode := u.params(dynCfg)

	// 1. Suspend or pause actor
	u.hibernate(ctx, dynCfg)

	// 2. Resume — a no-op in implicit mode, where router traffic wakes the actor.
	if !u.resume(ctx, dynCfg.ResumeMode) {
		return
	}

	// 3. Serve after resume (single-file: verify digest; multi-file: verify file count and byte totals)
	if u.numFiles > 1 {
		numFiles := u.numFiles
		bootFileSize := u.expectedSize
		readFiles := filesForBytes(numFiles, bootFileSize, dynCfg.ReadSize)
		var readIndices []int
		if dynCfg.AccessMode == accessModeRandom {
			readIndices = randomFileIndices(numFiles, readFiles)
		} else {
			readIndices = sequentialFileIndices(numFiles, u.readCursor, readFiles)
		}
		if err := u.readMultiDiskIndices(ctx, "DurDirServeAfterResume", readIndices, bootFileSize); err != nil {
			return
		}
		if err := u.readMultiDiskIndices(ctx, "DurDirServeWarm", readIndices, bootFileSize); err != nil {
			return
		}
		if dynCfg.AccessMode != accessModeRandom {
			u.readCursor = (u.readCursor + readFiles) % numFiles
		}
		churnFiles := filesForBytes(numFiles, bootFileSize, dynCfg.ChurnSize)
		if dynCfg.AccessMode == accessModeRandom {
			writeIndices := randomFileIndices(numFiles, churnFiles)
			if err := u.writeMultiDiskIndices(ctx, "DurDirOverwrite", writeIndices, bootFileSize, gluttonpb.WriteMode_WRITE_MODE_OVERWRITE); err != nil {
				return
			}
			return
		}
		writeIndices := sequentialFileIndices(numFiles, u.fileCursor, churnFiles)
		if err := u.writeMultiDiskIndices(ctx, "DurDirOverwrite", writeIndices, bootFileSize, gluttonpb.WriteMode_WRITE_MODE_TRUNCATE); err != nil {
			return
		}
		u.fileCursor = (u.fileCursor + churnFiles) % numFiles
		return
	}
	if err := u.readDisk(ctx, "DurDirServeAfterResume", readMode); err != nil {
		return
	}

	// 4. Serve warm (immediate second read: measures page cache warming delta)
	if err := u.readDisk(ctx, "DurDirServeWarm", readMode); err != nil {
		return
	}

	// 5. Overwrite file with fresh random bytes. If fileSize changed dynamically
	// via /boomer-config, truncate once to resize before resuming rotation.
	writeSize := fileSize
	writeMode := gluttonpb.WriteMode_WRITE_MODE_TRUNCATE
	if dynCfg.ChurnSize > 0 && fileSize == u.expectedSize {
		// Clamp to MaxInt32 in case a live config update switches to multi-file
		// with ChurnSize > 2 GiB while this VU remains in single-file mode.
		writeSize = min(dynCfg.ChurnSize, math.MaxInt32)
		writeMode = gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE
	}
	if err := u.writeDisk(ctx, "DurDirOverwrite", writeSize, writeMode); err != nil {
		return
	}
}

func (u *durDirUser) bootstrap(ctx context.Context, dynCfg durDirKnobs) error {
	fileSize, readMode := u.params(dynCfg)

	if !u.resume(ctx, dynCfg.ResumeMode) {
		return fmt.Errorf("initial resume failed")
	}

	if dynCfg.NumFiles > 1 {
		allIndices := sequentialFileIndices(dynCfg.NumFiles, 0, dynCfg.NumFiles)
		if err := u.writeMultiDiskIndices(ctx, "DurDirWrite", allIndices, fileSize, gluttonpb.WriteMode_WRITE_MODE_TRUNCATE); err != nil {
			return fmt.Errorf("initial multi WriteDisk failed: %w", err)
		}
		if err := u.readMultiDiskIndices(ctx, "DurDirServeInitial", allIndices, fileSize); err != nil {
			return fmt.Errorf("initial multi ReadDisk failed: %w", err)
		}
		u.numFiles = dynCfg.NumFiles
		u.expectedSize = fileSize
		return nil
	}

	u.numFiles = 1
	// Initial write to create DurDir file
	if err := u.writeDisk(ctx, "DurDirWrite", fileSize, gluttonpb.WriteMode_WRITE_MODE_TRUNCATE); err != nil {
		return fmt.Errorf("initial WriteDisk failed: %w", err)
	}

	// Initial read to verify file
	if err := u.readDisk(ctx, "DurDirServeInitial", readMode); err != nil {
		return fmt.Errorf("initial ReadDisk failed: %w", err)
	}

	return nil
}

func durDirFileKey(idx int) string {
	return fmt.Sprintf("%s-%04d", durDirTestFile, idx)
}

// filesForBytes returns ceil(budget / fileSize) clamped to [1, numFiles],
// or numFiles when budget <= 0.
func filesForBytes(numFiles int, fileSize, budget int64) int {
	if budget <= 0 {
		return numFiles
	}
	n := 1 + (budget-1)/fileSize
	if n >= int64(numFiles) {
		return numFiles
	}
	return int(n)
}

func sequentialFileIndices(numFiles, offset, count int) []int {
	indices := make([]int, count)
	for i := 0; i < count; i++ {
		indices[i] = (offset + i) % numFiles
	}
	return indices
}

func randomFileIndices(totalFiles, count int) []int {
	return rand.Perm(totalFiles)[:count]
}

func (u *durDirUser) writeMultiDiskIndices(ctx context.Context, metricName string, indices []int, fileSize int64, writeMode gluttonpb.WriteMode) error {
	count := len(indices)
	steps := make([]*gluttonpb.Step, count)
	for i, idx := range indices {
		steps[i] = &gluttonpb.Step{
			Kind: &gluttonpb.Step_Operation{
				Operation: &gluttonpb.Operation{
					Requests: []*gluttonpb.Request{{
						Kind: &gluttonpb.Request_WriteDisk{
							WriteDisk: &gluttonpb.WriteDiskRequest{
								Key:       durDirFileKey(idx),
								Size:      int32(fileSize),
								WriteMode: writeMode,
							},
						},
					}},
				},
			},
		}
	}
	req := &gluttonpb.RunScriptRequest{
		Script: &gluttonpb.Block{Steps: steps},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return err
	}
	wantBytes := int64(count) * fileSize
	_, err = u.httpProtoCall(ctx, metricName, runScriptRoute, body, func(respBytes []byte) error {
		var resp gluttonpb.RunScriptResponse
		if err := proto.Unmarshal(respBytes, &resp); err != nil {
			return fmt.Errorf("unmarshal RunScriptResponse: %w", err)
		}
		stats := resp.GetResult().GetStats()
		if stats.GetRequestsRun() != int64(count) {
			return fmt.Errorf("RunScript write requests_run=%d, want %d", stats.GetRequestsRun(), count)
		}
		if stats.GetDiskBytesWritten() != wantBytes {
			return fmt.Errorf("RunScript disk_bytes_written=%d, want %d", stats.GetDiskBytesWritten(), wantBytes)
		}
		return nil
	})
	return err
}

// readMultiDiskIndices reads each selected file via /runscript. RunScript only
// returns aggregated Stats (discarding per-request Data and Sha256), so it
// always uses READ_MODE_DIGEST_ONLY to stream files server-side without
// allocating full-file heap copies in glutton, verifying file count and byte totals.
func (u *durDirUser) readMultiDiskIndices(ctx context.Context, metricName string, indices []int, fileSize int64) error {
	numFiles := len(indices)
	steps := make([]*gluttonpb.Step, numFiles)
	for i, idx := range indices {
		steps[i] = &gluttonpb.Step{
			Kind: &gluttonpb.Step_Operation{
				Operation: &gluttonpb.Operation{
					Requests: []*gluttonpb.Request{{
						Kind: &gluttonpb.Request_ReadDisk{
							ReadDisk: &gluttonpb.ReadDiskRequest{
								Key:      durDirFileKey(idx),
								ReadMode: gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY,
							},
						},
					}},
				},
			},
		}
	}
	req := &gluttonpb.RunScriptRequest{
		Script: &gluttonpb.Block{Steps: steps},
	}
	body, err := proto.Marshal(req)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return err
	}
	wantBytes := int64(numFiles) * fileSize
	_, err = u.httpProtoCall(ctx, metricName, runScriptRoute, body, func(respBytes []byte) error {
		var resp gluttonpb.RunScriptResponse
		if err := proto.Unmarshal(respBytes, &resp); err != nil {
			return fmt.Errorf("unmarshal RunScriptResponse: %w", err)
		}
		stats := resp.GetResult().GetStats()
		if stats.GetRequestsRun() != int64(numFiles) {
			return fmt.Errorf("RunScript read requests_run=%d, want %d", stats.GetRequestsRun(), numFiles)
		}
		if stats.GetDiskBytesRead() != wantBytes {
			return fmt.Errorf("RunScript disk_bytes_read=%d, want %d", stats.GetDiskBytesRead(), wantBytes)
		}
		return nil
	})
	return err
}

func (u *durDirUser) writeDisk(ctx context.Context, metricName string, size int64, mode gluttonpb.WriteMode) error {
	req := &gluttonpb.WriteDiskRequest{
		Key:       durDirTestFile,
		Size:      int32(size),
		WriteMode: mode,
	}
	if mode == gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE {
		req.Offset = proto.Int64(u.diskCursor)
	}
	body, err := proto.Marshal(req)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return err
	}

	wantSize := size
	switch mode {
	case gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE:
		wantSize = u.expectedSize
	case gluttonpb.WriteMode_WRITE_MODE_OVERWRITE:
		if u.expectedSize > size {
			wantSize = u.expectedSize
		}
	}

	var newDigest string
	var newSize int64
	_, err = u.httpProtoCall(ctx, metricName, writeDiskRoute, body, func(respBytes []byte) error {
		var resp gluttonpb.WriteDiskResponse
		if err := proto.Unmarshal(respBytes, &resp); err != nil {
			return fmt.Errorf("unmarshal WriteDiskResponse: %w", err)
		}
		if resp.GetSize() != wantSize {
			return fmt.Errorf("WriteDisk size mismatch: got %d, want %d", resp.GetSize(), wantSize)
		}
		if len(resp.GetSha256()) == 0 {
			return fmt.Errorf("WriteDisk sha256 is empty")
		}
		newDigest = hex.EncodeToString(resp.GetSha256())
		newSize = resp.GetSize()
		return nil
	})

	if err != nil {
		return err
	}
	u.expectedDigest = newDigest
	u.expectedSize = newSize
	switch mode {
	case gluttonpb.WriteMode_WRITE_MODE_TRUNCATE:
		u.diskCursor = 0
	case gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE:
		if newSize > 0 {
			u.diskCursor = (u.diskCursor + min(size, newSize)) % newSize
		}
	}
	return nil
}

func (u *durDirUser) readDisk(ctx context.Context, metricName string, readMode gluttonpb.ReadMode) error {
	req := &gluttonpb.ReadDiskRequest{
		Key:      durDirTestFile,
		ReadMode: readMode,
	}
	body, err := proto.Marshal(req)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return err
	}

	expectedDigest := u.expectedDigest
	expectedSize := u.expectedSize

	_, err = u.httpProtoCall(ctx, metricName, readDiskRoute, body, func(respBytes []byte) error {
		var resp gluttonpb.ReadDiskResponse
		if err := proto.Unmarshal(respBytes, &resp); err != nil {
			return fmt.Errorf("unmarshal ReadDiskResponse: %w", err)
		}
		if resp.GetSize() != expectedSize {
			return fmt.Errorf("ReadDisk size mismatch: got %d, want %d", resp.GetSize(), expectedSize)
		}
		respDigest := hex.EncodeToString(resp.GetSha256())
		if respDigest != expectedDigest {
			return fmt.Errorf("ReadDisk response sha256 mismatch: got %q, want %q", respDigest, expectedDigest)
		}
		if readMode == gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY {
			return nil
		}
		h := sha256.Sum256(resp.GetData())
		computedDigest := hex.EncodeToString(h[:])
		if computedDigest != expectedDigest {
			return fmt.Errorf("ReadDisk payload sha256 mismatch: computed %q, want %q", computedDigest, expectedDigest)
		}
		return nil
	})

	return err
}

// httpProtoCall issues a POST request to route with body and records metrics and traces.
// Metrics record client-perceived latency because the measurement target is Substrate,
// not glutton.
func (u *durDirUser) httpProtoCall(ctx context.Context, metricName, route string, body []byte, validate func([]byte) error) ([]byte, error) {
	ctx, span := u.cfg.Tracer.Start(ctx, metricName)
	defer span.End()

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, u.cfg.RouterURL+route, bytes.NewReader(body))
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, 0, err.Error())
		return nil, err
	}
	httpReq.Header.Set("Content-Type", "application/x-protobuf")
	httpReq.Header.Set(atenet.TargetActorHeader, u.cfg.Atespace+"/"+u.actorName)
	otel.GetTextMapPropagator().Inject(ctx, propagation.HeaderCarrier(httpReq.Header))

	start := time.Now()
	resp, err := u.cfg.HTTPClient.Do(httpReq)
	clientLatency := time.Since(start)
	if err != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, clientLatency, err.Error())
		return nil, err
	}
	defer resp.Body.Close()

	respBody, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		bmetrics.RecordFailure("http", metricName, u.userClass, clientLatency, readErr.Error())
		return nil, readErr
	}

	serverLatency, source := boomerutil.ElapsedFromHeader(resp.Header, ateinterceptors.ServerElapsedTrailer, clientLatency)
	if source == boomerutil.SourceServer {
		span.SetAttributes(attribute.Float64("server.elapsed_ms", boomerutil.MsFloat(serverLatency)))
	}

	if resp.StatusCode >= 400 {
		httpErr := fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
		boomerutil.LogSampledTrace(span, metricName, clientLatency, boomerutil.SourceClient, httpErr)
		bmetrics.RecordFailure("http", metricName, u.userClass, clientLatency, httpErr.Error())
		return nil, httpErr
	}

	if validate != nil {
		if err := validate(respBody); err != nil {
			boomerutil.LogSampledTrace(span, metricName, clientLatency, boomerutil.SourceClient, err)
			bmetrics.RecordFailure("http", metricName, u.userClass, clientLatency, err.Error())
			return nil, err
		}
	}

	boomerutil.LogSampledTrace(span, metricName, clientLatency, boomerutil.SourceClient, nil)
	bmetrics.RecordSuccess("http", metricName, u.userClass, clientLatency, int64(len(respBody)))
	return respBody, nil
}
