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
	"bufio"
	"bytes"
	"compress/bzip2"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	gzip "github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"go.ate.dev/substrate/pkg/objectstorage"
)

const (
	// maxArchiveSymlinkHops bounds symlink and hard-link resolution within an archive.
	maxArchiveSymlinkHops = 8
	// maxHTTPRedirects matches net/http's default redirect cap.
	maxHTTPRedirects = 10
	// githubExpiredRedirectStatus is the HTTP status release-assets.githubusercontent.com
	// returns when GitHub redirects to a stale signed URL (jwt:expired).
	githubExpiredRedirectStatus = 618
)

var (
	// HTTP retry tuning; vars so unit tests can keep retries fast.
	httpRetryInitialBackoff = 2 * time.Second
	httpRetryMaxBackoff     = 30 * time.Second
	httpRetryMaxAttempts    = 5

	defaultAssetHTTPClient = newAssetHTTPClient()

	errRedirectNotAllowed = errors.New("redirect not allowed")
)

type archiveFormat int

const (
	archiveFormatTar archiveFormat = iota + 1
	archiveFormatGzip
	archiveFormatBzip2
	archiveFormatZstd
)

// parseArchiveFormat selects tar decompression from the URL path suffix.
func parseArchiveFormat(urlPath string) (archiveFormat, error) {
	switch {
	case strings.HasSuffix(urlPath, ".tar.gz"), strings.HasSuffix(urlPath, ".tgz"):
		return archiveFormatGzip, nil
	case strings.HasSuffix(urlPath, ".tar.bz2"), strings.HasSuffix(urlPath, ".tbz2"):
		return archiveFormatBzip2, nil
	case strings.HasSuffix(urlPath, ".tar.zst"), strings.HasSuffix(urlPath, ".tar.zstd"):
		return archiveFormatZstd, nil
	case strings.HasSuffix(urlPath, ".tar"):
		return archiveFormatTar, nil
	default:
		return 0, fmt.Errorf("unsupported archive format for URL %s (must be .tar.gz, .tgz, .tar.bz2, .tbz2, .tar.zst, .tar.zstd, or .tar)", urlPath)
	}
}

// newTarDecompressor wraps r in the decompressor for format. singleThreaded
// disables zstd background read-ahead so callers that stop mid-archive do not
// keep pulling the rest of a large HTTP body.
func newTarDecompressor(format archiveFormat, r io.Reader, urlPath string, singleThreaded bool) (io.Reader, func(), error) {
	buf := bufio.NewReader(r)
	switch format {
	case archiveFormatGzip:
		gzr, err := gzip.NewReader(buf)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create gzip reader for %s: %w", urlPath, err)
		}
		return gzr, func() { _ = gzr.Close() }, nil
	case archiveFormatBzip2:
		return bzip2.NewReader(buf), func() {}, nil
	case archiveFormatZstd:
		var opts []zstd.DOption
		if singleThreaded {
			opts = append(opts, zstd.WithDecoderConcurrency(1))
		}
		zr, err := zstd.NewReader(buf, opts...)
		if err != nil {
			return nil, nil, fmt.Errorf("failed to create zstd reader for %s: %w", urlPath, err)
		}
		return zr, func() { zr.Close() }, nil
	case archiveFormatTar:
		return buf, func() {}, nil
	default:
		return nil, nil, fmt.Errorf("unsupported archive format for URL %s", urlPath)
	}
}

// newAssetHTTPClient returns an HTTP client for anonymous sandbox asset downloads.
// Total download duration is bounded by the caller's context, not Client.Timeout.
func newAssetHTTPClient() *http.Client {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.TLSHandshakeTimeout = 15 * time.Second
	tr.ResponseHeaderTimeout = 30 * time.Second
	return &http.Client{
		Transport:     tr,
		CheckRedirect: checkAssetRedirect,
	}
}

// checkAssetRedirect caps redirect depth, limits schemes to http/https, and
// blocks https -> http downgrades.
func checkAssetRedirect(req *http.Request, via []*http.Request) error {
	if len(via) >= maxHTTPRedirects {
		return fmt.Errorf("%w: stopped after %d redirects", errRedirectNotAllowed, maxHTTPRedirects)
	}
	if req.URL.Scheme != "http" && req.URL.Scheme != "https" {
		return fmt.Errorf("%w: unsupported redirect scheme %q", errRedirectNotAllowed, req.URL.Scheme)
	}
	if len(via) > 0 && via[len(via)-1].URL.Scheme == "https" && req.URL.Scheme == "http" {
		return fmt.Errorf("%w: refusing https to http redirect", errRedirectNotAllowed)
	}
	return nil
}

func (s *Atelet) assetHTTPClient() *http.Client {
	if s.httpClient != nil {
		return s.httpClient
	}
	return defaultAssetHTTPClient
}

// retryableTransferError marks a mid-stream HTTP read failure that should be
// retried from the original URL.
type retryableTransferError struct {
	err error
}

func (e *retryableTransferError) Error() string { return e.err.Error() }
func (e *retryableTransferError) Unwrap() error { return e.err }

// trackingReader records the first non-EOF read error from its underlying
// stream so tar/zstd callers can tell a broken HTTP connection from corrupt data.
type trackingReader struct {
	r   io.Reader
	err error
}

func (t *trackingReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if err != nil && err != io.EOF && t.err == nil {
		t.err = err
	}
	return n, err
}

func isRetryableHTTPStatus(code int) bool {
	return code == http.StatusRequestTimeout ||
		code == http.StatusTooManyRequests ||
		(code >= 500 && code <= 599) ||
		code == githubExpiredRedirectStatus
}

// retryAfterDelay parses a delta-seconds Retry-After header, clamped to maxWait.
func retryAfterDelay(h string, maxWait time.Duration) (time.Duration, bool) {
	if h == "" {
		return 0, false
	}
	secs, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || secs <= 0 {
		return 0, false
	}
	d := time.Duration(secs) * time.Second
	if d > maxWait {
		d = maxWait
	}
	return d, true
}

func sleepWithContext(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// doHTTPAsset GETs rawURL and hands the 200 response body to consume, retrying
// transport errors, mid-stream read drops, and transient HTTP statuses (408,
// 429, 5xx, and GitHub's 618 expired-redirect status). Each attempt requests
// rawURL again so redirects are refreshed.
func (s *Atelet) doHTTPAsset(ctx context.Context, rawURL, shown string, consume func(rc io.ReadCloser) error) error {
	client := s.assetHTTPClient()
	backoff := httpRetryInitialBackoff
	var lastErr error

	for attempt := 1; attempt <= httpRetryMaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("while fetching %s: %w", shown, err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return fmt.Errorf("while building request for %s: %v", shown, urlErrorCause(err))
		}
		resp, err := client.Do(req)
		if err != nil {
			// strip *url.Error so redirect targets and query strings never leak
			cause := urlErrorCause(err)
			if errors.Is(err, errRedirectNotAllowed) || ctx.Err() != nil {
				return fmt.Errorf("while fetching %s: %w", shown, cause)
			}
			lastErr = fmt.Errorf("while fetching %s: %w", shown, cause)
			if attempt == httpRetryMaxAttempts {
				return lastErr
			}
			slog.WarnContext(ctx, "HTTP sandbox asset request failed; retrying",
				slog.String("url", shown), slog.Int("attempt", attempt), slog.Any("err", cause))
			if err := sleepWithContext(ctx, backoff); err != nil {
				return fmt.Errorf("while fetching %s: %w", shown, err)
			}
			backoff = min(backoff*2, httpRetryMaxBackoff)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			retryAfter := resp.Header.Get("Retry-After")
			statusCode := resp.StatusCode
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("while fetching %s: unexpected HTTP status %d", shown, statusCode)
			if !isRetryableHTTPStatus(statusCode) || attempt == httpRetryMaxAttempts {
				return lastErr
			}
			wait := backoff
			if d, ok := retryAfterDelay(retryAfter, httpRetryMaxBackoff); ok {
				wait = d
			}
			slog.WarnContext(ctx, "HTTP sandbox asset request returned retryable status; retrying",
				slog.String("url", shown), slog.Int("status", statusCode), slog.Int("attempt", attempt))
			if err := sleepWithContext(ctx, wait); err != nil {
				return fmt.Errorf("while fetching %s: %w", shown, err)
			}
			backoff = min(backoff*2, httpRetryMaxBackoff)
			continue
		}

		err = consume(resp.Body)
		_ = resp.Body.Close()
		if err == nil {
			return nil
		}
		var retryErr *retryableTransferError
		if !errors.As(err, &retryErr) || ctx.Err() != nil || attempt == httpRetryMaxAttempts {
			return err
		}
		lastErr = err
		slog.WarnContext(ctx, "HTTP sandbox asset stream interrupted; retrying",
			slog.String("url", shown), slog.Int("attempt", attempt), slog.Any("err", retryErr.err))
		if err := sleepWithContext(ctx, backoff); err != nil {
			return fmt.Errorf("while fetching %s: %w", shown, err)
		}
		backoff = min(backoff*2, httpRetryMaxBackoff)
	}
	return lastErr
}

// downloadAnonymousHTTP downloads rawURL into dstPath over HTTP(S), verifying
// maxAssetBytes and sha256.
func (s *Atelet) downloadAnonymousHTTP(ctx context.Context, rawURL, shown, dstPath string, wantSum []byte) error {
	slog.DebugContext(ctx, "Streaming anonymous HTTP download", slog.String("url", shown))
	return s.doHTTPAsset(ctx, rawURL, shown, func(rc io.ReadCloser) error {
		tr := &trackingReader{r: rc}
		err := copyVerified(tr, shown, dstPath, wantSum)
		if err != nil && tr.err != nil {
			return &retryableTransferError{err: err}
		}
		return err
	})
}

// validateArchivePath checks that p is a clean relative POSIX path within an archive.
func validateArchivePath(p string) error {
	if p == "" {
		return errors.New("archivePath must not be empty")
	}
	if strings.HasPrefix(p, "/") || strings.HasSuffix(p, "/") || strings.Contains(p, `\`) {
		return fmt.Errorf("archivePath %q must be a clean relative POSIX path", p)
	}
	for _, seg := range strings.Split(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return fmt.Errorf("archivePath %q must not contain empty, '.', or '..' segments", p)
		}
	}
	return nil
}

// cleanTarPath normalizes a tar header path to a relative POSIX path without
// leading "./" or "/".
func cleanTarPath(raw string) string {
	trimmed := strings.TrimPrefix(strings.TrimPrefix(raw, "./"), "/")
	if trimmed == "" {
		return ""
	}
	return strings.TrimPrefix(path.Clean(trimmed), "/")
}

func isLocalPOSIXPath(p string) bool {
	if p == "" || p == "." || strings.HasPrefix(p, "/") || strings.Contains(p, `\`) {
		return false
	}
	return filepath.IsLocal(filepath.FromSlash(p))
}

func resolveArchiveSymlink(linkPath, target string) (string, error) {
	if target == "" || path.IsAbs(target) || strings.Contains(target, `\`) {
		return "", fmt.Errorf("archive symlink %q has invalid target %q", linkPath, target)
	}
	resolved := path.Clean(path.Join(path.Dir(linkPath), target))
	if !isLocalPOSIXPath(resolved) {
		return "", fmt.Errorf("archive symlink %q target %q escapes the archive", linkPath, target)
	}
	return resolved, nil
}

type archiveMemberRedirectError struct {
	target string
}

func (e *archiveMemberRedirectError) Error() string {
	return fmt.Sprintf("archive member redirected to %q", e.target)
}

// downloadArchiveMember streams u, extracts memberPath into dstPath, and
// verifies maxAssetBytes and sha256. Relative symlinks and hard links within
// the archive are resolved safely: forward symlinks resolve in one pass, and a
// symlink pointing to an earlier entry triggers one re-read for the resolved
// target.
func (s *Atelet) downloadArchiveMember(ctx context.Context, u *url.URL, shown, memberPath, dstPath string, wantSum []byte) error {
	format, err := parseArchiveFormat(shown)
	if err != nil {
		return err
	}
	want := memberPath
	visited := map[string]bool{want: true}

	for range maxArchiveSymlinkHops + 1 {
		consume := func(rc io.ReadCloser) error {
			tr := &trackingReader{r: rc}
			err := extractArchiveMember(ctx, tr, format, shown, want, dstPath, wantSum, visited)
			if err != nil && tr.err != nil {
				var redir *archiveMemberRedirectError
				if !errors.As(err, &redir) {
					return &retryableTransferError{err: err}
				}
			}
			return err
		}

		var streamErr error
		if u.Scheme == "http" || u.Scheme == "https" {
			slog.DebugContext(ctx, "Streaming archive member over HTTP",
				slog.String("url", shown), slog.String("archive_path", want))
			streamErr = s.doHTTPAsset(ctx, u.String(), shown, consume)
		} else {
			slog.DebugContext(ctx, "Streaming archive member from storage",
				slog.String("url", shown), slog.String("archive_path", want))
			rc, err := objectstorage.Open(ctx, s.anonGCSClient, u.String())
			if err != nil {
				return fmt.Errorf("while fetching %v: %w", shown, err)
			}
			streamErr = consume(rc)
			_ = rc.Close()
		}

		if streamErr == nil {
			return nil
		}
		var redir *archiveMemberRedirectError
		if !errors.As(streamErr, &redir) {
			return streamErr
		}
		want = redir.target
	}
	return fmt.Errorf("too many archive symlink hops resolving %q in %s", memberPath, shown)
}

// extractArchiveMember scans one compressed tar stream for want, writes it to
// dstPath once found, checks maxAssetBytes and sha256, and stops reading.
func extractArchiveMember(
	ctx context.Context,
	r io.Reader,
	format archiveFormat,
	shown, want, dstPath string,
	wantSum []byte,
	visited map[string]bool,
) error {
	// single-threaded zstd stops pulling from the HTTP body once the member is extracted.
	dr, closeDecomp, err := newTarDecompressor(format, io.LimitReader(r, maxAssetBytes+1), shown, true)
	if err != nil {
		return err
	}
	defer closeDecomp()

	tr := tar.NewReader(io.LimitReader(dr, maxAssetBytes+1))
	redirected := false
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("archive extraction canceled for %s: %w", shown, err)
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			if redirected {
				return &archiveMemberRedirectError{target: want}
			}
			return fmt.Errorf("archive member %q not found in %s", want, shown)
		}
		if err != nil {
			return fmt.Errorf("while reading archive %s: %w", shown, err)
		}
		name := cleanTarPath(hdr.Name)
		if name != want {
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeReg:
			return copyArchiveMemberVerified(tr, shown, want, dstPath, wantSum)
		case tar.TypeSymlink:
			target, err := resolveArchiveSymlink(name, hdr.Linkname)
			if err != nil {
				return fmt.Errorf("in archive %s: %w", shown, err)
			}
			if visited[target] {
				return fmt.Errorf("archive symlink cycle for %q in %s", target, shown)
			}
			if len(visited) > maxArchiveSymlinkHops {
				return fmt.Errorf("too many archive symlink hops resolving %q in %s", name, shown)
			}
			visited[target] = true
			want = target
			redirected = true
		case tar.TypeLink:
			target := cleanTarPath(hdr.Linkname)
			if !isLocalPOSIXPath(target) {
				return fmt.Errorf("archive hard link %q has invalid target %q in %s", name, hdr.Linkname, shown)
			}
			if visited[target] {
				return fmt.Errorf("archive link cycle for %q in %s", target, shown)
			}
			if len(visited) > maxArchiveSymlinkHops {
				return fmt.Errorf("too many archive link hops resolving %q in %s", name, shown)
			}
			visited[target] = true
			want = target
			redirected = true
		default:
			return fmt.Errorf("archive member %q in %s has unsupported tar type %d", name, shown, hdr.Typeflag)
		}
	}
}

func copyArchiveMemberVerified(r io.Reader, shown, memberPath, dstPath string, wantSum []byte) error {
	out, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return wrapFileSystemErr("while opening temp file", err)
	}
	defer out.Close()
	hasher := sha256.New()
	n, err := io.Copy(io.MultiWriter(out, hasher), io.LimitReader(r, maxAssetBytes+1))
	if err != nil {
		return wrapFileSystemErr(fmt.Sprintf("while extracting %s from %s", memberPath, shown), err)
	}
	if n > maxAssetBytes {
		return fmt.Errorf("asset %s (%s) exceeds %d-byte cap", shown, memberPath, maxAssetBytes)
	}
	if got := hasher.Sum(nil); !bytes.Equal(got, wantSum) {
		return fmt.Errorf("asset %s (%s) sha256 mismatch; got=%x want=%x", shown, memberPath, got, wantSum)
	}
	if err := out.Close(); err != nil {
		return wrapFileSystemErr("while closing temp file", err)
	}
	return nil
}
