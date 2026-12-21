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
	"os"
	"path/filepath"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	gluttonpb "go.ate.dev/substrate/internal/proto/glutton"
)

func TestWriteDiskReadDiskRoundTrip(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	tests := []struct {
		name string
		key  string
		size int32
	}{
		{name: "zero size", key: "zero", size: 0},
		{name: "small size", key: "small", size: 1024},
		{name: "chunk unaligned size", key: "unaligned", size: (1 << 20) + 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			writeResp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
				Key:       tt.key,
				Size:      tt.size,
				WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
			})
			if err != nil {
				t.Fatalf("WriteDisk failed: %v", err)
			}
			if writeResp.GetSize() != int64(tt.size) {
				t.Errorf("WriteDisk size mismatch: got %d, want %d", writeResp.GetSize(), tt.size)
			}

			// 1. Full data read
			readResp, err := svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{
				Key:      tt.key,
				ReadMode: gluttonpb.ReadMode_READ_MODE_DATA,
			})
			if err != nil {
				t.Fatalf("ReadDisk (DATA) failed: %v", err)
			}

			if readResp.GetSize() != int64(tt.size) {
				t.Errorf("ReadDisk size mismatch: got %d, want %d", readResp.GetSize(), tt.size)
			}
			if !bytes.Equal(readResp.GetSha256(), writeResp.GetSha256()) {
				t.Errorf("sha256 mismatch between WriteDisk and ReadDisk")
			}
			if len(readResp.GetData()) != int(tt.size) {
				t.Errorf("ReadDisk data length mismatch: got %d, want %d", len(readResp.GetData()), tt.size)
			}

			computedDigest := sha256.Sum256(readResp.GetData())
			if !bytes.Equal(readResp.GetSha256(), computedDigest[:]) {
				t.Errorf("ReadDisk returned sha256 does not match computed digest of returned data")
			}

			// 2. Digest-only read
			digestResp, err := svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{
				Key:      tt.key,
				ReadMode: gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY,
			})
			if err != nil {
				t.Fatalf("ReadDisk (DIGEST_ONLY) failed: %v", err)
			}
			if digestResp.GetSize() != int64(tt.size) {
				t.Errorf("ReadDisk (DIGEST_ONLY) size mismatch: got %d, want %d", digestResp.GetSize(), tt.size)
			}
			if !bytes.Equal(digestResp.GetSha256(), writeResp.GetSha256()) {
				t.Errorf("sha256 mismatch between WriteDisk and ReadDisk (DIGEST_ONLY)")
			}
			if len(digestResp.GetData()) != 0 {
				t.Errorf("ReadDisk (DIGEST_ONLY) should not return data payload, got %d bytes", len(digestResp.GetData()))
			}
		})
	}
}

func TestWriteDiskTruncateProducesExactSize(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "testfile"
	size := int32(2048)

	_, err = svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      size,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	})
	if err != nil {
		t.Fatalf("WriteDisk failed: %v", err)
	}

	filePath := filepath.Join(tempDir, key)
	fi, err := os.Stat(filePath)
	if err != nil {
		t.Fatalf("os.Stat failed: %v", err)
	}
	if fi.Size() != int64(size) {
		t.Errorf("file size on disk mismatch: got %d, want %d", fi.Size(), size)
	}
}

func TestWriteDiskOverwriteDigestMatchesReadDisk(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "overwrittenfile"

	// 1. Initial write of large file (4096 bytes)
	_, err = svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	})
	if err != nil {
		t.Fatalf("WriteDisk (large) failed: %v", err)
	}

	// 2. Overwrite prefix with smaller size (1024 bytes) without truncation
	overwriteResp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      1024,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE,
	})
	if err != nil {
		t.Fatalf("WriteDisk (overwrite) failed: %v", err)
	}

	if overwriteResp.GetSize() != 4096 {
		t.Errorf("expected WriteDisk under OVERWRITE to report total file size 4096, got %d", overwriteResp.GetSize())
	}

	// 3. ReadDisk reads the entire file (4096 bytes)
	readResp, err := svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{
		Key:      key,
		ReadMode: gluttonpb.ReadMode_READ_MODE_DATA,
	})
	if err != nil {
		t.Fatalf("ReadDisk failed: %v", err)
	}

	if readResp.GetSize() != 4096 {
		t.Errorf("expected ReadDisk size 4096, got %d", readResp.GetSize())
	}
	if !bytes.Equal(readResp.GetSha256(), overwriteResp.GetSha256()) {
		t.Errorf("expected WriteDisk(OVERWRITE) whole-file digest to match ReadDisk digest")
	}
}

func TestReadDiskRejectsInvalidKey(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	_, err = svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{Key: "../escape"})
	if err == nil {
		t.Error("expected error for invalid key with path traversal, got nil")
	}
	if s, ok := status.FromError(err); !ok || s.Code() != codes.InvalidArgument {
		t.Errorf("expected InvalidArgument code, got %v", err)
	}
}

func TestReadDiskNotFound(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	_, err = svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{Key: "nonexistent"})
	if err == nil {
		t.Error("expected error for nonexistent file, got nil")
	}
	if s, ok := status.FromError(err); !ok || s.Code() != codes.NotFound {
		t.Errorf("expected NotFound code, got %v", err)
	}
}

func TestWriteDiskRotateAdvances(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "rotatefile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("WriteDisk (truncate) failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}

	firstResp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	})
	if err != nil {
		t.Fatalf("first rotate failed: %v", err)
	}
	if firstResp.GetSize() != 8192 {
		t.Errorf("first rotate size = %d, want 8192", firstResp.GetSize())
	}
	afterFirst, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after first rotate: %v", err)
	}
	if bytes.Equal(before[:4096], afterFirst[:4096]) {
		t.Error("first rotate left [0,4Ki) unchanged")
	}
	if !bytes.Equal(before[4096:], afterFirst[4096:]) {
		t.Error("first rotate touched [4Ki,8Ki)")
	}
	readResp, err := svc.ReadDisk(ctx, &gluttonpb.ReadDiskRequest{
		Key:      key,
		ReadMode: gluttonpb.ReadMode_READ_MODE_DIGEST_ONLY,
	})
	if err != nil {
		t.Fatalf("ReadDisk after first rotate failed: %v", err)
	}
	if !bytes.Equal(readResp.GetSha256(), firstResp.GetSha256()) {
		t.Error("first rotate sha256 does not match ReadDisk sha256")
	}

	secondResp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	})
	if err != nil {
		t.Fatalf("second rotate failed: %v", err)
	}
	if secondResp.GetSize() != 8192 {
		t.Errorf("second rotate size = %d, want 8192", secondResp.GetSize())
	}
	afterSecond, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after second rotate: %v", err)
	}
	if !bytes.Equal(afterFirst[:4096], afterSecond[:4096]) {
		t.Error("second rotate touched [0,4Ki); want the window to advance")
	}
	if bytes.Equal(afterFirst[4096:], afterSecond[4096:]) {
		t.Error("second rotate left [4Ki,8Ki) unchanged")
	}
}

func TestWriteDiskRotateWraps(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "wrapfile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("WriteDisk (truncate) failed: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      6144,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("first rotate failed: %v", err)
	}
	afterFirst, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after first rotate: %v", err)
	}

	resp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      6144,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	})
	if err != nil {
		t.Fatalf("wrapping rotate failed: %v", err)
	}
	afterSecond, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after wrapping rotate: %v", err)
	}
	if bytes.Equal(afterFirst[6144:], afterSecond[6144:]) {
		t.Error("wrapping rotate left [6Ki,8Ki) unchanged")
	}
	if bytes.Equal(afterFirst[:4096], afterSecond[:4096]) {
		t.Error("wrapping rotate left wrapped [0,4Ki) unchanged")
	}
	if !bytes.Equal(afterFirst[4096:6144], afterSecond[4096:6144]) {
		t.Error("wrapping rotate touched [4Ki,6Ki)")
	}
	computed := sha256.Sum256(afterSecond)
	if !bytes.Equal(resp.GetSha256(), computed[:]) {
		t.Error("wrapping rotate sha256 does not match file contents")
	}
}

func TestWriteDiskRotateNeedsExistingNonEmptyFile(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       "missing",
		Size:      1024,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("rotate on missing file = %v, want NotFound", err)
	}

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       "empty",
		Size:      0,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("WriteDisk empty failed: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       "empty",
		Size:      1024,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); status.Code(err) != codes.NotFound {
		t.Errorf("rotate on empty file = %v, want NotFound", err)
	}
}

func TestWriteDiskTruncateResetsRotateCursor(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "resetfile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("first rotate failed: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("reset WriteDisk failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("rotate after truncate failed: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if bytes.Equal(before[:4096], after[:4096]) {
		t.Error("rotate after truncate left [0,4Ki) unchanged; cursor was not reset")
	}
	if !bytes.Equal(before[4096:], after[4096:]) {
		t.Error("rotate after truncate touched [4Ki,8Ki)")
	}
}

func TestWriteDiskRotateClampsAndKeepsRotating(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "clampfile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}

	resp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      1 << 20,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	})
	if err != nil {
		t.Fatalf("oversized rotate failed: %v", err)
	}
	if resp.GetSize() != 4096 {
		t.Errorf("oversized rotate size = %d, want 4096", resp.GetSize())
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if len(after) != 4096 {
		t.Fatalf("file size after oversized rotate = %d, want 4096", len(after))
	}
	if bytes.Equal(before, after) {
		t.Error("oversized rotate left file unchanged")
	}

	// Cursor remains valid for subsequent rotates.
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      1024,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("follow-up rotate failed: %v", err)
	}
}

func TestWriteDiskRotateZeroSize(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir, WithSyncWrites())
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "zerofile"
	path := filepath.Join(tempDir, key)

	initResp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	})
	if err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}

	resp, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      0,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	})
	if err != nil {
		t.Fatalf("zero-size rotate failed: %v", err)
	}
	if resp.GetSize() != 4096 {
		t.Errorf("zero-size rotate size = %d, want 4096", resp.GetSize())
	}
	if !bytes.Equal(resp.GetSha256(), initResp.GetSha256()) {
		t.Error("zero-size rotate changed digest")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Error("zero-size rotate modified file bytes")
	}
}

func TestWriteDiskRotateExplicitOffsetAndValidation(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "offsetfile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}

	// Explicit offset targets [4Ki, 8Ki) directly without needing prior rotates.
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
		Offset:    proto.Int64(4096),
	}); err != nil {
		t.Fatalf("explicit-offset rotate failed: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if !bytes.Equal(before[:4096], after[:4096]) {
		t.Error("explicit-offset rotate at 4Ki touched [0,4Ki)")
	}
	if bytes.Equal(before[4096:], after[4096:]) {
		t.Error("explicit-offset rotate at 4Ki left [4Ki,8Ki) unchanged")
	}

	// Negative offset is rejected.
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      1024,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
		Offset:    proto.Int64(-1),
	}); status.Code(err) != codes.InvalidArgument {
		t.Errorf("negative offset = %v, want InvalidArgument", err)
	}

	// Offset on non-rotate write modes is rejected.
	for _, mode := range []gluttonpb.WriteMode{
		gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
		gluttonpb.WriteMode_WRITE_MODE_OVERWRITE,
	} {
		if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
			Key:       key,
			Size:      1024,
			WriteMode: mode,
			Offset:    proto.Int64(0),
		}); status.Code(err) != codes.InvalidArgument {
			t.Errorf("offset with %v = %v, want InvalidArgument", mode, err)
		}
	}
}

func TestWriteDiskIngestResetsRotateCursor(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "ingestfile"
	path := filepath.Join(tempDir, key)

	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      8192,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("first rotate failed: %v", err)
	}

	// Truncating Ingest must reset the rotate cursor back to 0.
	if _, err := svc.Ingest(ctx, &gluttonpb.IngestRequest{
		Key:     key,
		Payload: bytes.Repeat([]byte("a"), 8192),
	}); err != nil {
		t.Fatalf("Ingest failed: %v", err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read before: %v", err)
	}
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
	}); err != nil {
		t.Fatalf("rotate after Ingest failed: %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read after: %v", err)
	}
	if bytes.Equal(before[:4096], after[:4096]) {
		t.Error("rotate after Ingest left [0,4Ki) unchanged; cursor was not reset")
	}
	if !bytes.Equal(before[4096:], after[4096:]) {
		t.Error("rotate after Ingest touched [4Ki,8Ki)")
	}
}

func TestRunScriptWriteDiskRotateClampedStats(t *testing.T) {
	tempDir := t.TempDir()
	svc, err := New(tempDir)
	if err != nil {
		t.Fatalf("failed to create glutton service: %v", err)
	}
	defer svc.Close()

	ctx := context.Background()
	key := "scriptrotate"
	if _, err := svc.WriteDisk(ctx, &gluttonpb.WriteDiskRequest{
		Key:       key,
		Size:      4096,
		WriteMode: gluttonpb.WriteMode_WRITE_MODE_TRUNCATE,
	}); err != nil {
		t.Fatalf("initial WriteDisk failed: %v", err)
	}

	resp, err := svc.RunScript(ctx, &gluttonpb.RunScriptRequest{
		Script: &gluttonpb.Block{
			Steps: []*gluttonpb.Step{{
				Kind: &gluttonpb.Step_Operation{
					Operation: &gluttonpb.Operation{
						Requests: []*gluttonpb.Request{{
							Kind: &gluttonpb.Request_WriteDisk{
								WriteDisk: &gluttonpb.WriteDiskRequest{
									Key:       key,
									Size:      16384,
									WriteMode: gluttonpb.WriteMode_WRITE_MODE_OVERWRITE_ROTATE,
								},
							},
						}},
					},
				},
			}},
		},
	})
	if err != nil {
		t.Fatalf("RunScript failed: %v", err)
	}
	if got := resp.GetResult().GetStats().GetDiskBytesWritten(); got != 4096 {
		t.Errorf("DiskBytesWritten = %d, want clamped file size 4096", got)
	}
}
