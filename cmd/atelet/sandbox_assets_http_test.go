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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
	atev1 "go.ate.dev/substrate/api/infra/k8s/ate/v1"
	"go.ate.dev/substrate/internal/apierror"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/utils/ptr"
)

func fastHTTPRetries(t *testing.T) {
	t.Helper()
	origInit, origMax, origAttempts := httpRetryInitialBackoff, httpRetryMaxBackoff, httpRetryMaxAttempts
	httpRetryInitialBackoff = time.Millisecond
	httpRetryMaxBackoff = 5 * time.Millisecond
	httpRetryMaxAttempts = 4
	t.Cleanup(func() {
		httpRetryInitialBackoff = origInit
		httpRetryMaxBackoff = origMax
		httpRetryMaxAttempts = origAttempts
	})
}

type archiveEntrySpec struct {
	name     string
	typeflag byte
	linkname string
	body     []byte
}

func buildTarZst(t *testing.T, entries []archiveEntrySpec) []byte {
	t.Helper()
	var buf bytes.Buffer
	zw, err := zstd.NewWriter(&buf)
	if err != nil {
		t.Fatal(err)
	}
	writeTarEntries(t, zw, entries)
	if err := zw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func buildTarGz(t *testing.T, entries []archiveEntrySpec) []byte {
	t.Helper()
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	writeTarEntries(t, gw, entries)
	if err := gw.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func writeTarEntries(t *testing.T, w io.Writer, entries []archiveEntrySpec) {
	t.Helper()
	tw := tar.NewWriter(w)
	for _, e := range entries {
		tf := e.typeflag
		if tf == 0 {
			tf = tar.TypeReg
		}
		hdr := &tar.Header{
			Name:     e.name,
			Typeflag: tf,
			Linkname: e.linkname,
			Mode:     0o755,
			Size:     int64(len(e.body)),
		}
		if tf != tar.TypeReg {
			hdr.Size = 0
		}
		if err := tw.WriteHeader(hdr); err != nil {
			t.Fatal(err)
		}
		if tf == tar.TypeReg {
			if _, err := tw.Write(e.body); err != nil {
				t.Fatal(err)
			}
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
}

func sha256Hex(b []byte) string {
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

func TestFetchAssetHTTPAndHTTPS(t *testing.T) {
	fastHTTPRetries(t)
	content := []byte("cloud-hypervisor static binary bytes")
	sum := sha256Hex(content)

	t.Run("http direct without plugin", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		p, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/cloud-hypervisor-static", SHA256: sum})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
			t.Errorf("bytes = %q, want %q", got, content)
		}
	})

	t.Run("https direct without plugin", func(t *testing.T) {
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		root := t.TempDir()
		client := srv.Client()
		client.CheckRedirect = checkAssetRedirect
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: client}
		p, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/cloud-hypervisor-static", SHA256: sum})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
			t.Errorf("bytes = %q, want %q", got, content)
		}
	})

	t.Run("plugin declines https then falls back to anonymous http", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		f := newAssetHerderFixture(t, "s3")
		f.herder.httpClient = srv.Client()
		p, err := f.fetch(t.Context(), assetEntry{URL: srv.URL + "/ch", SHA256: sum})
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
			t.Errorf("bytes = %q, want %q", got, content)
		}
		if f.plugin.calls.Load() != 1 || hits.Load() != 1 || f.bucket.gets.Load() != 0 {
			t.Errorf("plugin=%d http=%d bucket=%d, want 1/1/0", f.plugin.calls.Load(), hits.Load(), f.bucket.gets.Load())
		}
	})

	t.Run("plugin serving https skips anonymous http", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		f := newAssetHerderFixture(t, "s3")
		f.herder.assetPlugin = fakeAssetClient{data: content}
		f.herder.httpClient = srv.Client()
		p, err := f.fetch(t.Context(), assetEntry{URL: srv.URL + "/private-blob", SHA256: sum})
		if err != nil {
			t.Fatalf("fetch: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
			t.Errorf("bytes = %q, want %q", got, content)
		}
		if hits.Load() != 0 {
			t.Errorf("anonymous http hits = %d, want 0", hits.Load())
		}
	})

	t.Run("plugin PermissionDenied on https does not fall back", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		f := newAssetHerderFixture(t, "s3")
		f.herder.assetPlugin = fakeAssetClient{err: status.Error(codes.PermissionDenied, "denied")}
		f.herder.httpClient = srv.Client()
		if _, err := f.fetch(t.Context(), assetEntry{URL: srv.URL + "/denied", SHA256: sum}); err == nil {
			t.Fatal("fetch succeeded, want error")
		}
		if hits.Load() != 0 {
			t.Errorf("anonymous http hits = %d, want 0", hits.Load())
		}
	})

	for _, statusCode := range []int{http.StatusRequestTimeout, http.StatusTooManyRequests, http.StatusServiceUnavailable, githubExpiredRedirectStatus} {
		t.Run(fmt.Sprintf("retries HTTP %d and succeeds", statusCode), func(t *testing.T) {
			var attempts atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if attempts.Add(1) < 3 {
					w.WriteHeader(statusCode)
					return
				}
				_, _ = w.Write(content)
			}))
			defer srv.Close()

			root := t.TempDir()
			s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
			p, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/asset", SHA256: sum})
			if err != nil {
				t.Fatalf("stageTestAsset: %v", err)
			}
			if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
				t.Errorf("bytes = %q, want %q", got, content)
			}
			if attempts.Load() != 3 {
				t.Errorf("attempts = %d, want 3", attempts.Load())
			}
		})
	}

	t.Run("404 fails immediately without retry", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			http.NotFound(w, r)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		if _, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/missing", SHA256: sum}); err == nil {
			t.Fatal("stageTestAsset succeeded, want error")
		}
		if attempts.Load() != 1 {
			t.Errorf("attempts = %d, want 1", attempts.Load())
		}
	})

	t.Run("redirect query secret does not leak on failure", func(t *testing.T) {
		const secret = "TOP-SECRET-JWT"
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/release" {
				http.Redirect(w, r, "/signed?jwt="+secret, http.StatusFound)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		}))
		defer srv.Close()

		logs := captureLogs(t)
		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/release", SHA256: sum})
		if err == nil {
			t.Fatal("stageTestAsset succeeded, want error")
		}
		for name, text := range map[string]string{"err": err.Error(), "logs": logs.String()} {
			if strings.Contains(text, secret) {
				t.Errorf("%s leaked redirect secret:\n%s", name, text)
			}
		}
	})

	t.Run("https to http redirect downgrade is refused without retry", func(t *testing.T) {
		plain := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write(content)
		}))
		defer plain.Close()

		var attempts atomic.Int32
		tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			http.Redirect(w, r, plain.URL+"/asset", http.StatusFound)
		}))
		defer tlsSrv.Close()

		client := tlsSrv.Client()
		client.CheckRedirect = checkAssetRedirect
		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: client}
		_, err := stageTestAsset(t, s, root, assetEntry{URL: tlsSrv.URL + "/asset", SHA256: sum})
		if err == nil || !strings.Contains(err.Error(), "https to http") {
			t.Fatalf("stageTestAsset = %v, want https-to-http error", err)
		}
		if attempts.Load() != 1 {
			t.Errorf("attempts = %d, want 1", attempts.Load())
		}
	})

	t.Run("mid-stream connection drop retries and succeeds", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if attempts.Add(1) == 1 {
				w.Header().Set("Content-Length", fmt.Sprintf("%d", len(content)))
				_, _ = w.Write(content[:4])
				if f, ok := w.(http.Flusher); ok {
					f.Flush()
				}
				if hj, ok := w.(http.Hijacker); ok {
					conn, _, err := hj.Hijack()
					if err == nil {
						_ = conn.Close()
					}
				}
				return
			}
			_, _ = w.Write(content)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		p, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/asset", SHA256: sum})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, content) {
			t.Errorf("bytes = %q, want %q", got, content)
		}
		if attempts.Load() != 2 {
			t.Errorf("attempts = %d, want 2", attempts.Load())
		}
	})

	t.Run("sha256 mismatch fails without retry", func(t *testing.T) {
		var attempts atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts.Add(1)
			_, _ = w.Write([]byte("wrong bytes"))
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		if _, err := stageTestAsset(t, s, root, assetEntry{URL: srv.URL + "/asset", SHA256: sum}); err == nil {
			t.Fatal("stageTestAsset succeeded, want checksum error")
		}
		if attempts.Load() != 1 {
			t.Errorf("attempts = %d, want 1", attempts.Load())
		}
		if n := cachedAssets(t, root); n != 0 {
			t.Errorf("cached assets = %d, want 0", n)
		}
	})
}

func TestFetchAssetArchiveMember(t *testing.T) {
	fastHTTPRetries(t)

	kernelBytes := []byte("vmlinux-6.18.62-211 kernel bytes")
	rootfsBytes := []byte("kata-containers-substrate.img bytes")
	virtiofsdBytes := []byte("virtiofsd static binary")

	t.Run("forward symlink resolves in a single HTTP request (kata amd64 layout)", func(t *testing.T) {
		archive := buildTarZst(t, []archiveEntrySpec{
			{name: "./opt/kata/share/kata-containers/vmlinux.container", typeflag: tar.TypeSymlink, linkname: "vmlinux-6.18.62-211"},
			{name: "./opt/kata/share/kata-containers/vmlinux-6.18.62-211", body: kernelBytes},
			{name: "./opt/kata/share/kata-containers/kata-containers-substrate.img", body: rootfsBytes},
		})
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write(archive)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		p, err := stageTestAsset(t, s, root, assetEntry{
			URL:         srv.URL + "/kata-static-substrate-4.4.0-amd64.tar.zst",
			ArchivePath: "opt/kata/share/kata-containers/vmlinux.container",
			SHA256:      sha256Hex(kernelBytes),
		})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, kernelBytes) {
			t.Errorf("bytes = %q, want %q", got, kernelBytes)
		}
		if hits.Load() != 1 {
			t.Errorf("HTTP hits = %d, want 1", hits.Load())
		}
	})

	t.Run("backward symlink resolves in two HTTP requests (kata arm64 layout)", func(t *testing.T) {
		archive := buildTarZst(t, []archiveEntrySpec{
			{name: "./opt/kata/share/kata-containers/vmlinux-6.18.62-211", body: kernelBytes},
			{name: "./opt/kata/share/kata-containers/vmlinux.container", typeflag: tar.TypeSymlink, linkname: "vmlinux-6.18.62-211"},
		})
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			_, _ = w.Write(archive)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		p, err := stageTestAsset(t, s, root, assetEntry{
			URL:         srv.URL + "/kata-static-substrate-4.4.0-arm64.tar.zst",
			ArchivePath: "opt/kata/share/kata-containers/vmlinux.container",
			SHA256:      sha256Hex(kernelBytes),
		})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, kernelBytes) {
			t.Errorf("bytes = %q, want %q", got, kernelBytes)
		}
		if hits.Load() != 2 {
			t.Errorf("HTTP hits = %d, want 2", hits.Load())
		}
	})

	t.Run("tar.gz member extraction and retry on HTTP 618", func(t *testing.T) {
		archive := buildTarGz(t, []archiveEntrySpec{
			{name: "opt/kata/libexec/virtiofsd", body: virtiofsdBytes},
		})
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if hits.Add(1) == 1 {
				w.WriteHeader(githubExpiredRedirectStatus)
				return
			}
			_, _ = w.Write(archive)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		p, err := stageTestAsset(t, s, root, assetEntry{
			URL:         srv.URL + "/kata-static.tar.gz",
			ArchivePath: "opt/kata/libexec/virtiofsd",
			SHA256:      sha256Hex(virtiofsdBytes),
		})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, virtiofsdBytes) {
			t.Errorf("bytes = %q, want %q", got, virtiofsdBytes)
		}
		if hits.Load() != 2 {
			t.Errorf("HTTP hits = %d, want 2", hits.Load())
		}
	})

	t.Run("gs archive extraction works anonymously", func(t *testing.T) {
		archive := buildTarZst(t, []archiveEntrySpec{
			{name: "opt/kata/libexec/virtiofsd", body: virtiofsdBytes},
		})
		root := t.TempDir()
		storage := &bucketStorage{objects: map[string][]byte{"public-bucket/kata.tar.zst": archive}}
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), anonGCSClient: storage}
		p, err := stageTestAsset(t, s, root, assetEntry{
			URL:         "gs://public-bucket/kata.tar.zst",
			ArchivePath: "opt/kata/libexec/virtiofsd",
			SHA256:      sha256Hex(virtiofsdBytes),
		})
		if err != nil {
			t.Fatalf("stageTestAsset: %v", err)
		}
		if got, _ := os.ReadFile(p); !bytes.Equal(got, virtiofsdBytes) {
			t.Errorf("bytes = %q, want %q", got, virtiofsdBytes)
		}
	})

	t.Run("rejects unsafe archivePath and non-anonymous schemes before network", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
		}))
		defer srv.Close()

		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
		for _, tc := range []struct {
			name     string
			entry    assetEntry
			wantCode codes.Code
		}{
			{"absolute path", assetEntry{URL: srv.URL + "/a.tar.zst", ArchivePath: "/etc/passwd", SHA256: sha256Hex(kernelBytes)}, codes.InvalidArgument},
			{"dotdot path", assetEntry{URL: srv.URL + "/a.tar.zst", ArchivePath: "opt/../etc/passwd", SHA256: sha256Hex(kernelBytes)}, codes.InvalidArgument},
			{"trailing slash", assetEntry{URL: srv.URL + "/a.tar.zst", ArchivePath: "opt/kata/", SHA256: sha256Hex(kernelBytes)}, codes.InvalidArgument},
			{"backslash", assetEntry{URL: srv.URL + "/a.tar.zst", ArchivePath: `opt\kata`, SHA256: sha256Hex(kernelBytes)}, codes.InvalidArgument},
			{"unsupported archive suffix", assetEntry{URL: srv.URL + "/a.zip", ArchivePath: "opt/kata/virtiofsd", SHA256: sha256Hex(kernelBytes)}, codes.InvalidArgument},
			{"s3 scheme with archivePath", assetEntry{URL: "s3://bucket/a.tar.zst", ArchivePath: "opt/kata/virtiofsd", SHA256: sha256Hex(kernelBytes)}, codes.FailedPrecondition},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := stageTestAsset(t, s, root, tc.entry)
				if apierror.Code(err) != tc.wantCode {
					t.Fatalf("code = %s (%v), want %s", apierror.Code(err), err, tc.wantCode)
				}
			})
		}
		if hits.Load() != 0 {
			t.Errorf("HTTP hits = %d, want 0", hits.Load())
		}
	})

	t.Run("gvisor asset rejects archivePath", func(t *testing.T) {
		root := t.TempDir()
		s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root)}
		_, err := s.stageGVisorRelease(t.Context(), assetEntry{
			URL:         "https://example.com/gvisor.tar.zst",
			ArchivePath: "runsc",
			SHA256:      sha256Hex(kernelBytes),
		}, filepath.Join(root, "gvisor"))
		if apierror.Code(err) != codes.InvalidArgument {
			t.Fatalf("stageGVisorRelease = %v (code %s), want InvalidArgument", err, apierror.Code(err))
		}
	})

	t.Run("symlink escape, cycle, missing member, and bad sha256 fail", func(t *testing.T) {
		cases := []struct {
			name        string
			entries     []archiveEntrySpec
			archivePath string
			sha         string
			wantErr     string
		}{
			{
				name: "absolute symlink target",
				entries: []archiveEntrySpec{
					{name: "opt/link", typeflag: tar.TypeSymlink, linkname: "/etc/passwd"},
				},
				archivePath: "opt/link",
				sha:         sha256Hex(kernelBytes),
				wantErr:     "invalid target",
			},
			{
				name: "escaping relative symlink",
				entries: []archiveEntrySpec{
					{name: "opt/link", typeflag: tar.TypeSymlink, linkname: "../../etc/passwd"},
				},
				archivePath: "opt/link",
				sha:         sha256Hex(kernelBytes),
				wantErr:     "escapes the archive",
			},
			{
				name: "symlink cycle",
				entries: []archiveEntrySpec{
					{name: "opt/a", typeflag: tar.TypeSymlink, linkname: "b"},
					{name: "opt/b", typeflag: tar.TypeSymlink, linkname: "a"},
				},
				archivePath: "opt/a",
				sha:         sha256Hex(kernelBytes),
				wantErr:     "cycle",
			},
			{
				name: "missing member",
				entries: []archiveEntrySpec{
					{name: "opt/other", body: kernelBytes},
				},
				archivePath: "opt/missing",
				sha:         sha256Hex(kernelBytes),
				wantErr:     "not found",
			},
			{
				name: "sha256 mismatch",
				entries: []archiveEntrySpec{
					{name: "opt/vmlinux", body: []byte("tampered")},
				},
				archivePath: "opt/vmlinux",
				sha:         sha256Hex(kernelBytes),
				wantErr:     "sha256 mismatch",
			},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				archive := buildTarZst(t, tc.entries)
				srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = w.Write(archive)
				}))
				defer srv.Close()

				root := t.TempDir()
				s := &Atelet{sandboxAssetCache: newTestAssetCacheAt(t, root), httpClient: srv.Client()}
				_, err := stageTestAsset(t, s, root, assetEntry{
					URL:         srv.URL + "/kata.tar.zst",
					ArchivePath: tc.archivePath,
					SHA256:      tc.sha,
				})
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("err = %v, want substring %q", err, tc.wantErr)
				}
				if n := cachedAssets(t, root); n != 0 {
					t.Errorf("cached assets = %d, want 0", n)
				}
			})
		}
	})
}

func TestRecordForArchCopiesArchivePathAndPreservesBundleHash(t *testing.T) {
	sha := strings.Repeat("a", 64)
	cfgDirect := &atev1.SandboxConfig{
		Spec: atev1.SandboxConfigSpec{
			SandboxClass: atev1.SandboxClassMicroVM,
			Versions: []atev1.SandboxVersionConfig{{
				Name: "v3",
				Assets: map[string]map[string]atev1.AssetFile{
					runtime.GOARCH: {
						"virtiofsd": {URL: "gs://bucket/virtiofsd", SHA256: sha},
					},
				},
			}},
		},
	}
	cfgArchive := &atev1.SandboxConfig{
		Spec: atev1.SandboxConfigSpec{
			SandboxClass: atev1.SandboxClassMicroVM,
			Versions: []atev1.SandboxVersionConfig{{
				Name: "v3",
				Assets: map[string]map[string]atev1.AssetFile{
					runtime.GOARCH: {
						"virtiofsd": {
							URL:         "https://github.com/kata-containers/kata-containers/releases/download/4.4.0/kata-static-4.4.0-amd64.tar.zst",
							ArchivePath: ptr.To("opt/kata/libexec/virtiofsd"),
							SHA256:      sha,
						},
					},
				},
			}},
		},
	}

	recDirect, ok := recordForArch(cfgDirect, &cfgDirect.Spec.Versions[0])
	if !ok {
		t.Fatal("recordForArch(direct) = false")
	}
	recArchive, ok := recordForArch(cfgArchive, &cfgArchive.Spec.Versions[0])
	if !ok {
		t.Fatal("recordForArch(archive) = false")
	}
	if recArchive.Assets["virtiofsd"].ArchivePath != "opt/kata/libexec/virtiofsd" {
		t.Errorf("ArchivePath = %q, want opt/kata/libexec/virtiofsd", recArchive.Assets["virtiofsd"].ArchivePath)
	}
	if h1, h2 := bundleHash(recDirect), bundleHash(recArchive); h1 != h2 {
		t.Errorf("bundleHash changed: direct=%s archive=%s", h1, h2)
	}
}
