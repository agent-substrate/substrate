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

package imagecache

import (
	"archive/tar"
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/compression"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/empty"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
)

// bufferedResponse buffers a response so a test registry can alter it.
type bufferedResponse struct {
	header http.Header
	code   int
	buf    bytes.Buffer
}

func (r *bufferedResponse) Header() http.Header         { return r.header }
func (r *bufferedResponse) WriteHeader(code int)        { r.code = code }
func (r *bufferedResponse) Write(p []byte) (int, error) { return r.buf.Write(p) }

// newTamperingRegistry serves blobs as pushed, except that GETs of the blob
// whose hex is in *tamper get byte 4 flipped. That is the gzip header MTIME,
// which no gzip check covers, so the blob still decompresses to the same
// content and only the compressed digest check can notice.
func newTamperingRegistry(t *testing.T, tamper *string) string {
	t.Helper()
	_, host := newWrappedRegistry(t, func(inner http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || *tamper == "" || !strings.HasSuffix(r.URL.Path, "/blobs/sha256:"+*tamper) {
				inner.ServeHTTP(w, r)
				return
			}
			resp := &bufferedResponse{header: http.Header{}, code: http.StatusOK}
			inner.ServeHTTP(resp, r)
			body := resp.buf.Bytes()
			body[4] ^= 0xff
			for k, v := range resp.header {
				w.Header()[k] = v
			}
			w.WriteHeader(resp.code)
			w.Write(body)
		})
	})
	return host
}

// pushLyingImage pushes an image whose only layer is content but whose
// config claims claimed's diffID.
func pushLyingImage(t *testing.T, ref string, content, claimed v1.Layer) {
	t.Helper()
	img, err := mutate.AppendLayers(empty.Image, content)
	if err != nil {
		t.Fatal(err)
	}
	cfgFile, err := img.ConfigFile()
	if err != nil {
		t.Fatal(err)
	}
	cfgFile = cfgFile.DeepCopy()
	claimedDiffID, err := claimed.DiffID()
	if err != nil {
		t.Fatal(err)
	}
	cfgFile.RootFS.DiffIDs = []v1.Hash{claimedDiffID}
	if img, err = mutate.ConfigFile(img, cfgFile); err != nil {
		t.Fatal(err)
	}
	tag, err := name.ParseReference(ref, name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.Write(tag, img); err != nil {
		t.Fatal(err)
	}
}

func libLayers(t *testing.T) (good, evil v1.Layer) {
	t.Helper()
	good = layerFromEntries(t, []tarEntry{{name: "lib", typeflag: tar.TypeReg, mode: 0o644, body: "good"}})
	evil = layerFromEntries(t, []tarEntry{{name: "lib", typeflag: tar.TypeReg, mode: 0o644, body: "EVIL"}})
	return good, evil
}

func readLib(t *testing.T, layerDir string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(layerDir, layerFSDirName, "lib"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// assertPoolEmpty fails on any entry in the layer pool. Unlike
// layerDirsOnDisk it counts .tmp-* dirs too: a rejected unpack must leave
// nothing behind.
func assertPoolEmpty(t *testing.T, s *Store) {
	t.Helper()
	entries, err := os.ReadDir(s.layersDir())
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		t.Errorf("unexpected entry in layer pool: %s", e.Name())
	}
}

// captureLogs sends the default logger to a buffer until the test ends.
func captureLogs(t *testing.T) *bytes.Buffer {
	t.Helper()
	// slog.SetDefault also points the log package at the handler, and setting
	// slog back does not undo that, so restore all three.
	prev, prevOut, prevFlags := slog.Default(), log.Writer(), log.Flags()
	t.Cleanup(func() {
		slog.SetDefault(prev)
		log.SetOutput(prevOut)
		log.SetFlags(prevFlags)
	})
	var buf bytes.Buffer
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	return &buf
}

// A blob whose bytes differ from the manifest digest is rejected, even
// though it decompresses to the claimed diffID.
func TestPullRejectsBlobNotMatchingManifestDigest(t *testing.T) {
	var tamper string
	host := newTamperingRegistry(t, &tamper)
	good, _ := libLayers(t)
	ref := host + "/test/tampered:latest"
	pushImage(t, ref, v1.Config{}, good)
	blobDigest, err := good.Digest()
	if err != nil {
		t.Fatal(err)
	}
	tamper = blobDigest.Hex

	s := newTestStore(t)
	_, err = s.EnsureImage(context.Background(), ref)
	if err == nil || !strings.Contains(err.Error(), "error verifying sha256 checksum") {
		t.Fatalf("EnsureImage error = %v, want a compressed digest mismatch", err)
	}
	assertPoolEmpty(t, s)
}

// An image claiming another layer's diffID cannot plant its content under
// that diffID for a later image to reuse.
func TestPullRejectsContentNotMatchingClaimedDiffID(t *testing.T) {
	_, host := newTestRegistry(t)
	good, evil := libLayers(t)
	evilRef, goodRef := host+"/test/evil:latest", host+"/test/good:latest"
	pushLyingImage(t, evilRef, evil, good)
	pushImage(t, goodRef, v1.Config{}, good)

	logs := captureLogs(t)
	s := newTestStore(t)
	if _, err := s.EnsureImage(context.Background(), evilRef); !errors.Is(err, errDiffIDMismatch) {
		t.Fatalf("lying pull error = %v, want errDiffIDMismatch", err)
	}
	if !strings.Contains(logs.String(), "level=WARN msg=\"Image layer does not match its claimed diffID\"") {
		t.Errorf("no mismatch WARN in logs:\n%s", logs)
	}
	assertPoolEmpty(t, s)

	img, err := s.EnsureImage(context.Background(), goodRef)
	if err != nil {
		t.Fatal(err)
	}
	if got := readLib(t, img.LayerDirs[0]); got != "good" {
		t.Errorf("good image's lib = %q, want %q", got, "good")
	}
}

// A content mismatch is the image's, so it is not re-downloaded once per
// candidate credential.
func TestDiffIDMismatchNotRetriedPerCredential(t *testing.T) {
	good, evil := libLayers(t)
	evilBlobDigest, err := evil.Digest()
	if err != nil {
		t.Fatal(err)
	}
	var gets atomic.Int32
	_, host := newWrappedRegistry(t, func(inner http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/blobs/"+evilBlobDigest.String()) {
				gets.Add(1)
			}
			inner.ServeHTTP(w, r)
		})
	})
	ref := host + "/test/evil:latest"
	pushLyingImage(t, ref, evil, good)

	kc := &candidateKeychain{auths: []authn.Authenticator{
		authn.FromConfig(authn.AuthConfig{Username: "a", Password: "a"}),
		authn.FromConfig(authn.AuthConfig{Username: "b", Password: "b"}),
	}}
	s := newTestStore(t, WithKeychain(kc))
	if _, err := s.EnsureImage(context.Background(), ref); !errors.Is(err, errDiffIDMismatch) {
		t.Fatalf("EnsureImage error = %v, want errDiffIDMismatch", err)
	}
	if n := gets.Load(); n != 1 {
		t.Errorf("lying blob downloaded %d times, want 1", n)
	}
}

// gatedLayer holds a layer flight open: its compressed stream closes
// started, blocks until release is closed, then fails with err if set.
type gatedLayer struct {
	v1.Layer
	started, release chan struct{}
	err              error
}

func newGatedLayer(layer v1.Layer, err error) gatedLayer {
	return gatedLayer{Layer: layer, started: make(chan struct{}), release: make(chan struct{}), err: err}
}

func (g gatedLayer) Compressed() (io.ReadCloser, error) {
	close(g.started)
	<-g.release
	if g.err != nil {
		return nil, g.err
	}
	return g.Layer.Compressed()
}

// openCountingLayer counts opens of its compressed stream.
type openCountingLayer struct {
	v1.Layer
	opens *atomic.Int32
}

func (c openCountingLayer) Compressed() (io.ReadCloser, error) {
	c.opens.Add(1)
	return c.Layer.Compressed()
}

// joinFlight runs ensureLayer for leader, then for joiner once the leader's
// flight is open, and releases the leader only after the joiner has joined
// its flight. Call inside a synctest bubble.
func joinFlight(t *testing.T, s *Store, diffID v1.Hash, leader gatedLayer, joiner v1.Layer) (leaderErr error, joinerDir string, joinerErr error) {
	t.Helper()
	leaderDone := make(chan error, 1)
	go func() {
		_, err := s.ensureLayer(t.Context(), diffID, leader)
		leaderDone <- err
	}()
	<-leader.started

	joinerDone := make(chan struct{})
	go func() {
		joinerDir, joinerErr = s.ensureLayer(t.Context(), diffID, joiner)
		close(joinerDone)
	}()
	// Every goroutine is now blocked: the leader on release, the joiner
	// waiting on the leader's flight.
	synctest.Wait()
	close(leader.release)
	leaderErr = <-leaderDone
	<-joinerDone
	return leaderErr, joinerDir, joinerErr
}

// A lying pull holds its own flight, so an honest pull of the same diffID
// completes without waiting on it or inheriting its error.
func TestLyingPullDoesNotFailConcurrentHonestPull(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTestStore(t)
		good, evil := libLayers(t)
		diffID, err := good.DiffID()
		if err != nil {
			t.Fatal(err)
		}
		lying := newGatedLayer(evil, nil)
		lyingDone := make(chan error, 1)
		go func() {
			_, err := s.ensureLayer(t.Context(), diffID, lying)
			lyingDone <- err
		}()
		<-lying.started

		// The lying flight is still held open.
		dir, err := s.ensureLayer(t.Context(), diffID, good)
		if err != nil {
			t.Fatalf("honest ensureLayer: %v", err)
		}
		if got := readLib(t, dir); got != "good" {
			t.Errorf("honest layer's lib = %q, want %q", got, "good")
		}

		close(lying.release)
		if err := <-lyingDone; !errors.Is(err, errDiffIDMismatch) {
			t.Fatalf("lying ensureLayer error = %v, want errDiffIDMismatch", err)
		}
		if got := readLib(t, dir); got != "good" {
			t.Errorf("after the lying pull, lib = %q, want %q", got, "good")
		}
	})
}

// Pulls of the same blob still share one flight, and its result.
func TestSameBlobPullsShareOneFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := newTestStore(t)
		good, _ := libLayers(t)
		diffID, err := good.DiffID()
		if err != nil {
			t.Fatal(err)
		}
		outage := errors.New("registry unavailable")
		var opens atomic.Int32
		_, _, err = joinFlight(t, s, diffID, newGatedLayer(good, outage), openCountingLayer{Layer: good, opens: &opens})
		if !errors.Is(err, outage) {
			t.Errorf("joiner error = %v, want the leader's %v", err, outage)
		}
		if n := opens.Load(); n != 0 {
			t.Errorf("joiner opened its own layer %d times, want 0", n)
		}
	})
}

type uncompressedLayer struct{ v1.Layer }

func (u uncompressedLayer) Compressed() (io.ReadCloser, error) { return u.Uncompressed() }

var errBlobEOF = errors.New("compressed blob read to EOF")

// blobEOFLayer returns errBlobEOF where its compressed stream would return
// io.EOF. go-containerregistry checks the manifest digest only at that EOF.
type blobEOFLayer struct{ v1.Layer }

func (l blobEOFLayer) Compressed() (io.ReadCloser, error) {
	rc, err := l.Layer.Compressed()
	if err != nil {
		return nil, err
	}
	return struct {
		io.Reader
		io.Closer
	}{io.MultiReader(rc, iotest.ErrReader(errBlobEOF)), rc}, nil
}

// The hash covers the whole uncompressed stream, while the returned length
// covers only what the consumer read.
func TestReadVerifiedLayerDrainsStream(t *testing.T) {
	good, evil := libLayers(t)
	diffID, err := good.DiffID()
	if err != nil {
		t.Fatal(err)
	}
	zstdLayer := func(body string) v1.Layer {
		return layerFromEntries(t, []tarEntry{{name: "lib", typeflag: tar.TypeReg, mode: 0o644, body: body}}, tarball.WithCompression(compression.ZStd))
	}
	readTen := func(r io.Reader) error {
		_, err := io.CopyN(io.Discard, r, 10)
		return err
	}
	for _, tc := range []struct {
		name       string
		good, evil v1.Layer
	}{
		{name: "gzip", good: good, evil: evil},
		{name: "zstd", good: zstdLayer("good"), evil: zstdLayer("EVIL")},
		{name: "uncompressed", good: uncompressedLayer{good}, evil: uncompressedLayer{evil}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			n, err := readVerifiedLayer(tc.good, diffID, readTen)
			if err != nil {
				t.Fatalf("readVerifiedLayer(good): %v", err)
			}
			if n != 10 {
				t.Errorf("length = %d, want 10", n)
			}
			if _, err := readVerifiedLayer(tc.evil, diffID, readTen); !errors.Is(err, errDiffIDMismatch) {
				t.Errorf("readVerifiedLayer(evil) error = %v, want errDiffIDMismatch", err)
			}
			if _, err := readVerifiedLayer(blobEOFLayer{tc.good}, diffID, readTen); !errors.Is(err, errBlobEOF) {
				t.Errorf("readVerifiedLayer error = %v, want %v: the compressed blob must be read to EOF", err, errBlobEOF)
			}
		})
	}
}

// Bytes after the tar end marker are hashed but never land on disk, so they
// must not count toward the size GC accounts for.
func TestRecordedSizeExcludesTrailingBytes(t *testing.T) {
	tarBytes := buildTar(t, []tarEntry{{name: "lib", typeflag: tar.TypeReg, mode: 0o644, body: "good"}})
	padded := append(bytes.Clone(tarBytes), make([]byte, 1<<20)...)
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(padded)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	diffID, err := layer.DiffID()
	if err != nil {
		t.Fatal(err)
	}
	s := newTestStore(t)
	dir, err := s.ensureLayer(context.Background(), diffID, layer)
	if err != nil {
		t.Fatalf("ensureLayer: %v", err)
	}
	contents, err := os.ReadFile(filepath.Join(dir, layerSizeFileName))
	if err != nil {
		t.Fatal(err)
	}
	size, err := strconv.ParseInt(strings.TrimSpace(string(contents)), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if size <= 0 || size > int64(len(tarBytes)) {
		t.Errorf("recorded size = %d, want in (0, %d]", size, len(tarBytes))
	}
}

// Multi-MiB gzip layers exercise pgzip's 1 MiB x 8 read-ahead pipeline:
// valid streams verify to their exact byte count, diffID mismatches fail
// cleanly, and early consumer aborts terminate background read-ahead
// goroutines without leaking (enforced by synctest.Test).
func TestReadVerifiedLayerMultiMiBGzip(t *testing.T) {
	const payloadSize = 5 << 20 // 5 MiB: spans multiple 1 MiB pgzip read-ahead blocks.
	body := make([]byte, payloadSize)
	for i := range body {
		body[i] = byte((i*31 + i/257) & 0xff)
	}
	tarBytes := buildTar(t, []tarEntry{{name: "blob.bin", typeflag: tar.TypeReg, mode: 0o644, body: string(body)}})
	layer, err := tarball.LayerFromOpener(func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(tarBytes)), nil
	})
	if err != nil {
		t.Fatal(err)
	}
	diffID, err := layer.DiffID()
	if err != nil {
		t.Fatal(err)
	}

	t.Run("valid diffID", func(t *testing.T) {
		var got bytes.Buffer
		n, err := readVerifiedLayer(layer, diffID, func(r io.Reader) error {
			_, err := io.Copy(&got, r)
			return err
		})
		if err != nil {
			t.Fatalf("readVerifiedLayer: %v", err)
		}
		if n != int64(len(tarBytes)) {
			t.Errorf("consumed = %d, want %d", n, len(tarBytes))
		}
		if !bytes.Equal(got.Bytes(), tarBytes) {
			t.Errorf("decompressed bytes mismatch")
		}
	})

	t.Run("diffID mismatch", func(t *testing.T) {
		wrongDiffID := v1.Hash{Algorithm: "sha256", Hex: strings.Repeat("0", 64)}
		if _, err := readVerifiedLayer(layer, wrongDiffID, func(r io.Reader) error {
			_, err := io.CopyN(io.Discard, r, 64<<10)
			return err
		}); !errors.Is(err, errDiffIDMismatch) {
			t.Fatalf("readVerifiedLayer(wrong diffID) = %v, want errDiffIDMismatch", err)
		}
	})

	t.Run("early consumer abort does not leak read-ahead goroutines", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			abortErr := errors.New("consumer aborted early")
			_, err := readVerifiedLayer(layer, diffID, func(r io.Reader) error {
				if _, err := io.CopyN(io.Discard, r, 64<<10); err != nil {
					return err
				}
				return abortErr
			})
			if !errors.Is(err, abortErr) {
				t.Fatalf("readVerifiedLayer(abort) = %v, want %v", err, abortErr)
			}
		})
	})
}
