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

package objectstorage

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
)

// memStore is an in-memory ObjectStorage for round-trip tests.
type memStore struct{ m map[string][]byte }

func newMemStore() *memStore { return &memStore{m: map[string][]byte{}} }

func (s *memStore) PutObject(_ context.Context, bucket, object string, r io.Reader) error {
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.m[bucket+"/"+object] = b
	return nil
}

func (s *memStore) GetObject(_ context.Context, bucket, object string) (io.ReadCloser, error) {
	b, ok := s.m[bucket+"/"+object]
	if !ok {
		return nil, fmt.Errorf("object %q/%q not found", bucket, object)
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

type closeErrorReader struct {
	io.ReadCloser
	closeErr error
}

func (r *closeErrorReader) Close() error {
	return errors.Join(r.ReadCloser.Close(), r.closeErr)
}

type closeErrorStore struct {
	*memStore
	closeErr error
}

func (s *closeErrorStore) GetObject(ctx context.Context, bucket, object string) (io.ReadCloser, error) {
	r, err := s.memStore.GetObject(ctx, bucket, object)
	if err != nil {
		return nil, err
	}
	return &closeErrorReader{ReadCloser: r, closeErr: s.closeErr}, nil
}

func TestFetchFromGCSWithZstdCloseError(t *testing.T) {
	var compressed bytes.Buffer
	if _, err := writeContent(context.Background(), &compressed, bytes.NewBufferString("snapshot payload"), 2); err != nil {
		t.Fatal(err)
	}
	closeErr := errors.New("object reader close failed")
	for _, tc := range []struct {
		name    string
		data    []byte
		wantErr error
	}{
		{name: "successful decode", data: compressed.Bytes(), wantErr: closeErr},
		{name: "truncated object", data: compressed.Bytes()[:compressed.Len()-1], wantErr: io.ErrUnexpectedEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := &closeErrorStore{memStore: newMemStore(), closeErr: closeErr}
			store.m["bucket/snapshot"] = tc.data
			err := fetchFromGCSWithZstd(context.Background(), store, "gs://bucket/snapshot", io.Discard)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("fetchFromGCSWithZstd() error = %v, want %v", err, tc.wantErr)
			}
		})
	}
}

// streamingMemStore is a memStore that advertises streaming PutObject support, so
// sendZstd takes the pipe (compress∥upload overlap) path used for GCS
// instead of staging a seekable temp file.
type streamingMemStore struct{ *memStore }

func (s *streamingMemStore) supportsStreamingPut() {}

// TestSparseUploadStreamingRoundTrip drives the STREAMING upload path (GCS-like
// backend) end-to-end through the real entry points: the object must still be the
// sparse-extent format (magic) and download byte-exact. This guards the pipe path
// that overlaps compression with the upload.
func TestSparseUploadStreamingRoundTrip(t *testing.T) {
	const size = 8 << 20
	want := make([]byte, size)
	regions := [][2]int{{0, 4096}, {2 << 20, 70000}, {size - 9000, 5000}}
	for _, e := range regions {
		for i := e[0]; i < e[0]+e[1]; i++ {
			want[i] = byte((i*7)%251 + 1)
		}
	}
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "memory-ranges")
	src, err := os.Create(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Truncate(size); err != nil {
		t.Fatal(err)
	}
	for _, e := range regions {
		if _, err := src.WriteAt(want[e[0]:e[0]+e[1]], int64(e[0])); err != nil {
			t.Fatal(err)
		}
	}
	src.Close()

	store := &streamingMemStore{newMemStore()}
	ctx := context.Background()
	const gsURL = "gs://bucket/snap/memory-ranges.zstd"
	if err := SendLocalFileToGCSWithZstd(ctx, store, gsURL, srcPath); err != nil {
		t.Fatalf("streaming upload: %v", err)
	}
	stored := store.m["bucket/snap/memory-ranges.zstd"]
	if len(stored) < len(sparseMagic) || string(stored[:len(sparseMagic)]) != sparseMagic {
		t.Fatalf("streaming-stored object is not sparse-extent format (magic=%q)", stored[:min(len(stored), len(sparseMagic))])
	}
	if int64(len(stored)) >= size/2 {
		t.Errorf("stored %d bytes; expected far less than logical %d (holes not skipped)", len(stored), size)
	}
	dstPath := filepath.Join(dir, "restored")
	if err := FetchLocalFileFromGCSWithZstd(ctx, store, gsURL, dstPath); err != nil {
		t.Fatalf("download: %v", err)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("streaming round-trip mismatch: len(got)=%d len(want)=%d", len(got), len(want))
	}
}

// TestSparseUploadDownloadRoundTrip drives the real upload+download entry points
// through an in-memory store: a genuinely sparse source file (multiple data extents
// separated by holes) must upload in the sparse-extent format (magic) and download
// byte-exact AND sparse on disk. This is the guest memory image, so correctness is
// non-negotiable.
func TestSparseUploadDownloadRoundTrip(t *testing.T) {
	const size = 8 << 20 // 8 MiB logical
	want := make([]byte, size)
	// Three populated extents at varied offsets/sizes (aligned + unaligned), the
	// rest holes — mirrors scattered resident pages in free RAM.
	fill := func(start, n int) {
		for i := start; i < start+n; i++ {
			want[i] = byte((i*7)%251 + 1) // never zero
		}
	}
	fill(0, 4096)         // first page
	fill(2<<20, 70000)    // interior, crosses 64KiB boundaries
	fill(size-9000, 5000) // near end, leaving a trailing hole

	// Write the source as a genuinely sparse file (holes between the extents).
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "memory-ranges")
	src, err := os.Create(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Truncate(size); err != nil {
		t.Fatal(err)
	}
	for _, e := range [][2]int{{0, 4096}, {2 << 20, 70000}, {size - 9000, 5000}} {
		if _, err := src.WriteAt(want[e[0]:e[0]+e[1]], int64(e[0])); err != nil {
			t.Fatal(err)
		}
	}
	src.Close()

	store := newMemStore()
	ctx := context.Background()
	const gsURL = "gs://bucket/snap/memory-ranges.zstd"
	if err := SendLocalFileToGCSWithZstd(ctx, store, gsURL, srcPath); err != nil {
		t.Fatalf("upload: %v", err)
	}
	// The stored object must use the sparse-extent format (magic header).
	stored := store.m["bucket/snap/memory-ranges.zstd"]
	if len(stored) < len(sparseMagic) || string(stored[:len(sparseMagic)]) != sparseMagic {
		t.Fatalf("stored object is not sparse-extent format (magic=%q)", stored[:min(len(stored), len(sparseMagic))])
	}
	// The compressed object must be far smaller than the logical size (holes skipped).
	if int64(len(stored)) >= size/2 {
		t.Errorf("stored %d bytes; expected far less than logical %d (holes not skipped)", len(stored), size)
	}

	dstPath := filepath.Join(dir, "restored")
	if err := FetchLocalFileFromGCSWithZstd(ctx, store, gsURL, dstPath); err != nil {
		t.Fatalf("download: %v", err)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("round-trip mismatch: len(got)=%d len(want)=%d", len(got), len(want))
	}
	if fi, err := os.Stat(dstPath); err == nil {
		if blk := diskBlocks(fi); blk > 0 {
			t.Logf("restored sparse: apparent=%d actual=%d", size, blk*512)
			if blk*512 >= int64(size) {
				t.Logf("note: restored file not sparse on this fs — correctness still holds")
			}
		}
	}
}

// TestSparseVersionRejected confirms the reader refuses a sparse snapshot whose
// format version it doesn't understand (rather than misparsing it). This is the
// guest memory image, so a future incompatible layout must fail loudly.
func TestSparseVersionRejected(t *testing.T) {
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "memory-ranges")
	f, err := os.Create(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Truncate(1 << 20); err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteAt([]byte("hello sparse"), 4096); err != nil {
		t.Fatal(err)
	}
	if err := f.Sync(); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, _, err := writeSparseZstd(context.Background(), &buf, f, 2); err != nil {
		t.Fatalf("writeSparseZstd: %v", err)
	}
	f.Close()

	blob := buf.Bytes()
	// The version is the little-endian uint32 immediately after the 8-byte magic;
	// corrupt it so it no longer matches sparseVersion.
	blob[len(sparseMagic)] ^= 0xFF

	out, err := os.Create(filepath.Join(dir, "out"))
	if err != nil {
		t.Fatal(err)
	}
	defer out.Close()
	// readSparseZstd is called with the reader positioned just after the magic.
	if _, err := readSparseZstd(out, bytes.NewReader(blob[len(sparseMagic):]), true); err == nil {
		t.Fatal("expected an unsupported-version error, got nil")
	}
}

// TestWriteSparseZstdSkipsHoles asserts the encoder feeds ONLY the populated
// extents to zstd (not the whole logical image). Gated on the fs actually reporting
// the source as sparse (ext4/Linux does; macOS/APFS in CI dev may not — skipped there).
func TestWriteSparseZstdSkipsHoles(t *testing.T) {
	const size = 8 << 20
	dir := t.TempDir()
	srcPath := filepath.Join(dir, "memory-ranges")
	src, err := os.Create(srcPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := src.Truncate(size); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 70000)
	for i := range data {
		data[i] = byte(i%251 + 1)
	}
	if _, err := src.WriteAt(data, 2<<20); err != nil { // one ~70KB extent in a sea of holes
		t.Fatal(err)
	}
	if err := src.Sync(); err != nil {
		t.Fatal(err)
	}
	if fi, err := os.Stat(srcPath); err != nil {
		t.Fatal(err)
	} else if blk := diskBlocks(fi); blk == 0 || blk*512 >= int64(size) {
		t.Skipf("fs did not make the source sparse (actual=%d, logical=%d) — can't assert hole-skipping here", blk*512, size)
	}
	if _, err := src.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	logical, dataBytes, err := writeSparseZstd(context.Background(), &buf, src, 2)
	if err != nil {
		t.Fatalf("writeSparseZstd: %v", err)
	}
	if logical != size {
		t.Errorf("logical=%d, want %d", logical, size)
	}
	if dataBytes >= int64(size)/2 {
		t.Errorf("dataBytes=%d fed to zstd; expected ~70KB (holes not skipped)", dataBytes)
	}
	t.Logf("fed %d data bytes for a %d logical image (holes skipped)", dataBytes, size)
}

// TestPlainZstdBackwardCompatRoundTrip drives the NON-file upload path (plain zstd,
// no magic) and confirms the download auto-detects + restores it — i.e. snapshots
// written before the sparse-extent format still restore.
func TestPlainZstdBackwardCompatRoundTrip(t *testing.T) {
	want := bytes.Repeat([]byte("agent-substrate snapshot payload\n"), 4096)
	store := newMemStore()
	ctx := context.Background()
	const gsURL = "gs://bucket/snap/config.json.zstd"
	// Use a non-file reader to hit the plain-zstd branch (no magic).
	if err := sendZstd(ctx, store, gsURL, bytes.NewReader(want)); err != nil {
		t.Fatalf("upload: %v", err)
	}
	stored := store.m["bucket/snap/config.json.zstd"]
	if len(stored) >= len(sparseMagic) && string(stored[:len(sparseMagic)]) == sparseMagic {
		t.Fatal("non-file upload unexpectedly used the sparse-extent format")
	}
	dir := t.TempDir()
	dstPath := filepath.Join(dir, "config.json")
	if err := FetchLocalFileFromGCSWithZstd(ctx, store, gsURL, dstPath); err != nil {
		t.Fatalf("download: %v", err)
	}
	got, err := os.ReadFile(dstPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("plain round-trip mismatch: len(got)=%d len(want)=%d", len(got), len(want))
	}
}

// diskBlocks returns the number of 512-byte blocks the file occupies on disk (for
// the sparseness check), or 0 if unavailable on this platform/fs.
func diskBlocks(fi os.FileInfo) int64 {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		return int64(st.Blocks)
	}
	return 0
}

// TestCopyZstdSparse checks the sparse decompress is byte-exact (it's the guest
// memory image — corruption = a dead guest) and actually punches holes for the
// zero regions.
func TestCopyZstdSparse(t *testing.T) {
	// A mostly-zero image with non-zero data at the start, an interior block, the
	// tail-but-not-end, and aligned + unaligned sizes. Mirrors a guest memory-ranges:
	// scattered resident pages in a sea of zero (free) RAM.
	const size = 4 << 20 // 4 MiB
	want := make([]byte, size)
	for i := 0; i < 4096; i++ { // first page
		want[i] = byte(i%251 + 1)
	}
	for i := 1 << 20; i < (1<<20)+9000; i++ { // interior, crosses a 64KiB block boundary
		want[i] = byte(i%253 + 1)
	}
	for i := size - 5000; i < size-1000; i++ { // near the end, leaving a trailing zero hole
		want[i] = byte(i%249 + 1)
	}

	dir := t.TempDir()
	out := filepath.Join(dir, "memory-ranges")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	size64, written, err := copyZstdSparse(f, bytes.NewReader(want))
	if err != nil {
		t.Fatalf("copyZstdSparse: %v", err)
	}
	if size64 != int64(len(want)) {
		t.Errorf("logical size = %d, want %d", size64, len(want))
	}
	if written >= int64(len(want)) {
		t.Errorf("written %d bytes; expected far less than %d for a mostly-zero image (not sparse)", written, len(want))
	}

	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("round-trip mismatch: len(got)=%d len(want)=%d", len(got), len(want))
	}

	// Best-effort sparseness check: the file should occupy fewer 512-byte blocks than
	// its apparent size (holes punched). fs-dependent, so only log if unavailable.
	if fi, err := os.Stat(out); err == nil {
		if st := diskBlocks(fi); st > 0 {
			actual := st * 512
			t.Logf("sparse: apparent=%d actual=%d written=%d", len(want), actual, written)
			if actual >= int64(len(want)) {
				t.Logf("note: file not sparse on this fs (actual=%d >= apparent=%d) — correctness still holds", actual, len(want))
			}
		}
	}
}

// TestWriteDecodeContentRoundTrip exercises the io-only compress/decompress halves
// (writeContent / decodeContent) directly — no object store — for both the sparse
// (file source) and plain (non-file reader) paths.
func TestWriteDecodeContentRoundTrip(t *testing.T) {
	dir := t.TempDir()

	t.Run("sparse file", func(t *testing.T) {
		const size = 8 << 20
		srcPath := filepath.Join(dir, "src")
		src, err := os.Create(srcPath)
		if err != nil {
			t.Fatal(err)
		}
		defer src.Close()
		if err := src.Truncate(size); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, 70000)
		for i := range data {
			data[i] = byte(i%251 + 1)
		}
		if _, err := src.WriteAt(data, 2<<20); err != nil { // one extent in a sea of holes
			t.Fatal(err)
		}
		if err := src.Sync(); err != nil {
			t.Fatal(err)
		}
		if _, err := src.Seek(0, io.SeekStart); err != nil {
			t.Fatal(err)
		}

		var buf bytes.Buffer
		wres, err := writeContent(context.Background(), &buf, src, 2)
		if err != nil {
			t.Fatalf("writeContent: %v", err)
		}
		if !wres.sparse {
			t.Error("writeContent: sparse=false for a file source")
		}
		if wres.logicalBytes != size {
			t.Errorf("writeContent logicalBytes=%d, want %d", wres.logicalBytes, size)
		}

		encoded := buf.Bytes()
		forEachDecodePath(t, func(t *testing.T, parallel bool) {
			dstPath := filepath.Join(t.TempDir(), "dst")
			dst, err := os.Create(dstPath)
			if err != nil {
				t.Fatal(err)
			}
			defer dst.Close()
			dres, err := decodeContent(dst, bytes.NewReader(encoded), parallel)
			if err != nil {
				t.Fatalf("decodeContent: %v", err)
			}
			if !dres.sparse {
				t.Error("decodeContent: sparse=false for a sparse-extent stream")
			}
			if dres.logicalBytes != size {
				t.Errorf("decodeContent logicalBytes=%d, want %d", dres.logicalBytes, size)
			}

			want, err := os.ReadFile(srcPath)
			if err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dstPath)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, want) {
				t.Fatalf("sparse round-trip mismatch: len(got)=%d len(want)=%d", len(got), len(want))
			}
		})
	})

	t.Run("plain reader", func(t *testing.T) {
		want := bytes.Repeat([]byte("substrate payload\n"), 1000)
		var buf bytes.Buffer
		wres, err := writeContent(context.Background(), &buf, bytes.NewReader(want), 2)
		if err != nil {
			t.Fatalf("writeContent: %v", err)
		}
		if wres.sparse {
			t.Error("writeContent: sparse=true for a non-file reader")
		}
		encoded := buf.Bytes()
		forEachDecodePath(t, func(t *testing.T, parallel bool) {
			var out bytes.Buffer
			if _, err := decodeContent(&out, bytes.NewReader(encoded), parallel); err != nil {
				t.Fatalf("decodeContent: %v", err)
			}
			if !bytes.Equal(out.Bytes(), want) {
				t.Fatalf("plain round-trip mismatch: len(got)=%d len(want)=%d", out.Len(), len(want))
			}
		})
	})
}

// TestCopyZstdSparseClearsStaleData exercises the defensive dst.Truncate(0): a dst
// that already holds bytes — here larger than and different from the new content —
// must come out byte-exact, with the would-be holes reading back as zero (not the
// stale bytes) and the file shrunk to the new logical size.
func TestCopyZstdSparseClearsStaleData(t *testing.T) {
	const size = 2 << 20
	want := make([]byte, size)
	for i := 0; i < 4096; i++ { // first page
		want[i] = byte(i%251 + 1)
	}
	for i := 1 << 20; i < (1<<20)+4096; i++ { // an interior page, rest stays a hole
		want[i] = byte(i%253 + 1)
	}

	out := filepath.Join(t.TempDir(), "dst")
	f, err := os.Create(out)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	// Pre-fill with stale non-zero bytes, larger than the new content, so the test
	// also covers shrinking to the exact logical size.
	stale := make([]byte, size+size/2)
	for i := range stale {
		stale[i] = 0xFF
	}
	if _, err := f.Write(stale); err != nil {
		t.Fatal(err)
	}

	if _, _, err := copyZstdSparse(f, bytes.NewReader(want)); err != nil {
		t.Fatalf("copyZstdSparse: %v", err)
	}

	got, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("stale data not cleared / wrong size: len(got)=%d len(want)=%d", len(got), len(want))
	}
}

// parZstdStream returns n bytes of incompressible data and its parZstd encoding.
func parZstdStream(t *testing.T, n int) (data, stream []byte) {
	t.Helper()
	data = make([]byte, n)
	rand.NewChaCha8([32]byte{}).Read(data)
	var buf bytes.Buffer
	zw := newParZstd(&buf, 2)
	if _, err := zw.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return data, buf.Bytes()
}

type countingReader struct {
	r io.Reader
	n atomic.Int64
}

func (c *countingReader) Read(p []byte) (int, error) {
	n, err := c.r.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func TestNewZstdReaderDecodesFramesConcurrently(t *testing.T) {
	withGOMAXPROCS(t, 2)
	waitFrameDecodeSlots()
	data, stream := parZstdStream(t, 3*parZstdChunk)
	src := &countingReader{r: bytes.NewReader(stream)}
	zr, err := newZstdReader(src, true)
	if err != nil {
		t.Fatal(err)
	}
	defer zr.Close()
	first := make([]byte, 1)
	if _, err := io.ReadFull(zr, first); err != nil {
		t.Fatal(err)
	}
	// Only a frame-parallel decoder reads a whole frame before its first output.
	if n := src.n.Load(); n < parZstdChunk {
		t.Errorf("read %d bytes of input before the first output, want at least one frame (%d)", n, parZstdChunk)
	}
	rest, err := io.ReadAll(zr)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(append(first, rest...), data) {
		t.Fatal("decoded output differs from the input")
	}
}

// blockingReader returns the first n bytes of r, then blocks until unblock is
// closed.
type blockingReader struct {
	r       io.Reader
	n       int
	unblock chan struct{}
}

func (b *blockingReader) Read(p []byte) (int, error) {
	if b.n == 0 {
		<-b.unblock
		return 0, errors.New("source closed")
	}
	p = p[:min(len(p), b.n)]
	n, err := b.r.Read(p)
	b.n -= n
	return n, err
}

type failingWriter struct{}

func (failingWriter) Write([]byte) (int, error) { return 0, syscall.ENOSPC }

func TestDecodeContentDoesNotWaitForSourceOnError(t *testing.T) {
	withGOMAXPROCS(t, 2)
	waitFrameDecodeSlots()
	_, stream := parZstdStream(t, 3*parZstdChunk)
	synctest.Test(t, func(t *testing.T) {
		src := &blockingReader{r: bytes.NewReader(stream), n: len(stream) / 2, unblock: make(chan struct{})}
		done := make(chan error, 1)
		go func() {
			_, err := decodeContent(failingWriter{}, src, true)
			done <- err
		}()
		synctest.Wait()
		select {
		case err := <-done:
			if !errors.Is(err, syscall.ENOSPC) {
				t.Errorf("decodeContent error = %v, want ENOSPC", err)
			}
		default:
			t.Error("decodeContent waited for the blocked source")
		}
		close(src.unblock)
	})
}

// waitFrameDecodeSlots waits until decoders that earlier tests closed in the
// background free their frame decode slots.
func waitFrameDecodeSlots() {
	for range maxFrameDecodes {
		frameDecodeSlots <- struct{}{}
	}
	for range maxFrameDecodes {
		<-frameDecodeSlots
	}
}

func TestNewZstdReaderLimitsFrameDecodes(t *testing.T) {
	withGOMAXPROCS(t, 2)
	// Hold every slot, as other downloads would.
	for range maxFrameDecodes {
		frameDecodeSlots <- struct{}{}
	}
	defer func() {
		for range maxFrameDecodes {
			select {
			case <-frameDecodeSlots:
			default:
			}
		}
	}()
	zr, err := newZstdReader(bytes.NewReader(nil), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := zr.(*frameDecoder); ok {
		t.Error("newZstdReader returned a *frameDecoder with no free slot")
	}
	zr.Close()

	<-frameDecodeSlots
	zr, err = newZstdReader(bytes.NewReader(nil), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := zr.(*frameDecoder); !ok {
		t.Fatalf("newZstdReader returned %T with a free slot, want *frameDecoder", zr)
	}
	if _, err := io.ReadAll(zr); err != nil {
		t.Fatal(err)
	}
	zr.Close()
	zr.Close()
	select {
	case frameDecodeSlots <- struct{}{}:
	default:
		t.Error("Close did not free the frame decode slot")
	}
}
