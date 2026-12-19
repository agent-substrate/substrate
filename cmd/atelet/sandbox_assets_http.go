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
	"net"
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
	// maxZstdDecoderWindow caps memory allocated by zstd decompression before sha256 verification.
	// 128 MiB matches zstd --ultra -22 (used by upstream gvisor.tar.zstd).
	maxZstdDecoderWindow = 128 << 20
	// githubExpiredRedirectStatus is the HTTP status release-assets.githubusercontent.com
	// returns when GitHub redirects to a stale signed URL (jwt:expired).
	githubExpiredRedirectStatus = 618

	defaultHTTPRetryInitialBackoff = 2 * time.Second
	defaultHTTPRetryMaxBackoff     = 30 * time.Second
	defaultHTTPRetryMaxAttempts    = 5
)

type httpAssetRetryConfig struct {
	initialBackoff time.Duration
	maxBackoff     time.Duration
	maxAttempts    int
}

func defaultHTTPAssetRetryConfig() httpAssetRetryConfig {
	return httpAssetRetryConfig{
		initialBackoff: defaultHTTPRetryInitialBackoff,
		maxBackoff:     defaultHTTPRetryMaxBackoff,
		maxAttempts:    defaultHTTPRetryMaxAttempts,
	}
}

var errRedirectNotAllowed = errors.New("redirect not allowed")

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

// newTarDecompressor wraps r in the decompressor for format. zstdOpts are
// passed to zstd.NewReader when format is archiveFormatZstd.
func newTarDecompressor(format archiveFormat, r io.Reader, urlPath string, zstdOpts ...zstd.DOption) (io.Reader, func(), error) {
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
		zr, err := zstd.NewReader(buf, zstdOpts...)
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

// classifyHTTPDoError maps an http.Client.Do error to a URL-free error and
// reports whether the request should be retried. http.Client can embed raw
// redirect Location headers in inner errors (such as malformed Location parse
// errors), so this never formats the inner error text.
func classifyHTTPDoError(ctx context.Context, err error) (error, bool) {
	if errors.Is(err, errRedirectNotAllowed) {
		return urlErrorCause(err), false
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr, false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded, true
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		return errors.New("HTTP request timed out"), true
	}
	return errors.New("HTTP request failed"), true
}

// doHTTPAsset GETs rawURL and hands the 200 response body to consume, retrying
// transport errors, mid-stream read drops, and transient HTTP statuses (408,
// 429, 5xx, and GitHub's 618 expired-redirect status). Each attempt requests
// rawURL again so redirects are refreshed.
func (s *Atelet) doHTTPAsset(ctx context.Context, rawURL, shown string, consume func(rc io.ReadCloser) error) error {
	if s.httpClient == nil {
		return fmt.Errorf("while fetching %s: HTTP client is not configured", shown)
	}
	retry := s.httpRetry
	if retry.maxAttempts <= 0 {
		return fmt.Errorf("while fetching %s: HTTP retry config is not configured", shown)
	}
	backoff := retry.initialBackoff
	var lastErr error

	for attempt := 1; attempt <= retry.maxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("while fetching %s: %w", shown, err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, rawURL, nil)
		if err != nil {
			return fmt.Errorf("while building request for %s: %v", shown, urlErrorCause(err))
		}
		resp, err := s.httpClient.Do(req)
		if err != nil {
			cause, retryable := classifyHTTPDoError(ctx, err)
			if !retryable {
				return fmt.Errorf("while fetching %s: %w", shown, cause)
			}
			lastErr = fmt.Errorf("while fetching %s: %w", shown, cause)
			if attempt == retry.maxAttempts {
				return lastErr
			}
			slog.WarnContext(ctx, "HTTP sandbox asset request failed; retrying",
				slog.String("url", shown), slog.Int("attempt", attempt), slog.Any("err", cause))
			if err := sleepWithContext(ctx, backoff); err != nil {
				return fmt.Errorf("while fetching %s: %w", shown, err)
			}
			backoff = min(backoff*2, retry.maxBackoff)
			continue
		}

		if resp.StatusCode != http.StatusOK {
			retryAfter := resp.Header.Get("Retry-After")
			statusCode := resp.StatusCode
			_ = resp.Body.Close()
			lastErr = fmt.Errorf("while fetching %s: unexpected HTTP status %d", shown, statusCode)
			if !isRetryableHTTPStatus(statusCode) || attempt == retry.maxAttempts {
				return lastErr
			}
			wait := backoff
			if d, ok := retryAfterDelay(retryAfter, retry.maxBackoff); ok {
				wait = d
			}
			slog.WarnContext(ctx, "HTTP sandbox asset request returned retryable status; retrying",
				slog.String("url", shown), slog.Int("status", statusCode), slog.Int("attempt", attempt))
			if err := sleepWithContext(ctx, wait); err != nil {
				return fmt.Errorf("while fetching %s: %w", shown, err)
			}
			backoff = min(backoff*2, retry.maxBackoff)
			continue
		}

		err = consume(resp.Body)
		_ = resp.Body.Close()
		if err == nil {
			return nil
		}
		var retryErr *retryableTransferError
		if !errors.As(err, &retryErr) || ctx.Err() != nil || attempt == retry.maxAttempts {
			return err
		}
		lastErr = err
		slog.WarnContext(ctx, "HTTP sandbox asset stream interrupted; retrying",
			slog.String("url", shown), slog.Int("attempt", attempt), slog.Any("err", retryErr.err))
		if err := sleepWithContext(ctx, backoff); err != nil {
			return fmt.Errorf("while fetching %s: %w", shown, err)
		}
		backoff = min(backoff*2, retry.maxBackoff)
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

type archiveMemberTarget struct {
	origPath string
	wantPath string
	dstPath  string
	wantSum  []byte
	visited  map[string]bool
	done     bool
}

type attemptArchiveTarget struct {
	target     *archiveMemberTarget
	wantPath   string
	visited    map[string]bool
	redirected bool
	done       bool
}

var errArchiveMembersPending = errors.New("archive members pending symlink re-read")

// downloadArchiveMember streams u, extracts memberPath into dstPath, and
// verifies maxAssetBytes and sha256.
func (s *Atelet) downloadArchiveMember(ctx context.Context, u *url.URL, shown, memberPath, dstPath string, wantSum []byte) error {
	return s.downloadArchiveMembers(ctx, u, shown, []*archiveMemberTarget{{
		origPath: memberPath,
		wantPath: memberPath,
		dstPath:  dstPath,
		wantSum:  wantSum,
		visited:  map[string]bool{memberPath: true},
	}})
}

// downloadArchiveMembers streams u, extracts every target in targets, and
// verifies maxAssetBytes and sha256 for each. Relative symlinks and hard links
// within the archive resolve in one pass when pointing forward, and re-read
// only for unresolved backward links. Per-attempt state is cloned inside each
// HTTP attempt so a retry after a mid-stream drop never mistakes a re-seen
// symlink for a cycle.
func (s *Atelet) downloadArchiveMembers(ctx context.Context, u *url.URL, shown string, targets []*archiveMemberTarget) error {
	format, err := parseArchiveFormat(shown)
	if err != nil {
		return err
	}

	for range maxArchiveSymlinkHops + 1 {
		var pending []*archiveMemberTarget
		for _, t := range targets {
			if !t.done {
				pending = append(pending, t)
			}
		}
		if len(pending) == 0 {
			return nil
		}

		consume := func(rc io.ReadCloser) error {
			attemptTargets := make([]*attemptArchiveTarget, len(pending))
			for i, t := range pending {
				v := make(map[string]bool, len(t.visited))
				for k := range t.visited {
					v[k] = true
				}
				attemptTargets[i] = &attemptArchiveTarget{
					target:   t,
					wantPath: t.wantPath,
					visited:  v,
				}
			}

			tr := &trackingReader{r: rc}
			err := extractArchiveMembers(ctx, tr, format, shown, attemptTargets)
			if err != nil && tr.err != nil && !errors.Is(err, errArchiveMembersPending) {
				return &retryableTransferError{err: err}
			}
			if err == nil || errors.Is(err, errArchiveMembersPending) {
				for _, at := range attemptTargets {
					at.target.done = at.done
					at.target.wantPath = at.wantPath
					at.target.visited = at.visited
				}
			}
			return err
		}

		var streamErr error
		if u.Scheme == "http" || u.Scheme == "https" {
			slog.DebugContext(ctx, "Streaming archive members over HTTP",
				slog.String("url", shown), slog.Int("pending", len(pending)))
			streamErr = s.doHTTPAsset(ctx, u.String(), shown, consume)
		} else {
			slog.DebugContext(ctx, "Streaming archive members from storage",
				slog.String("url", shown), slog.Int("pending", len(pending)))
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
		if !errors.Is(streamErr, errArchiveMembersPending) {
			return streamErr
		}
	}
	for _, t := range targets {
		if !t.done {
			return fmt.Errorf("too many archive symlink hops resolving %q in %s", t.origPath, shown)
		}
	}
	return nil
}

// extractArchiveMembers scans one compressed tar stream for all pending
// targets, extracts and verifies each as encountered, and stops reading once
// every target is satisfied.
func extractArchiveMembers(
	ctx context.Context,
	r io.Reader,
	format archiveFormat,
	shown string,
	targets []*attemptArchiveTarget,
) error {
	// single-threaded zstd stops pulling from the HTTP body once all targets are extracted,
	// and maxZstdDecoderWindow bounds memory while decompressing before sha256 verification.
	dr, closeDecomp, err := newTarDecompressor(
		format,
		io.LimitReader(r, maxAssetBytes+1),
		shown,
		zstd.WithDecoderConcurrency(1),
		zstd.WithDecoderMaxWindow(maxZstdDecoderWindow),
	)
	if err != nil {
		return err
	}
	defer closeDecomp()

	tr := tar.NewReader(io.LimitReader(dr, maxAssetBytes+1))
	remaining := len(targets)
	for {
		if err := ctx.Err(); err != nil {
			return fmt.Errorf("archive extraction canceled for %s: %w", shown, err)
		}
		hdr, err := tr.Next()
		if err == io.EOF {
			if remaining == 0 {
				return nil
			}
			anyRedirected := false
			for _, at := range targets {
				if at.done {
					continue
				}
				if at.redirected {
					anyRedirected = true
				} else {
					return fmt.Errorf("archive member %q not found in %s", at.wantPath, shown)
				}
			}
			if anyRedirected {
				return errArchiveMembersPending
			}
			return nil
		}
		if err != nil {
			return fmt.Errorf("while reading archive %s: %w", shown, err)
		}
		name := cleanTarPath(hdr.Name)
		var matched []*attemptArchiveTarget
		for _, at := range targets {
			if !at.done && at.wantPath == name {
				matched = append(matched, at)
			}
		}
		if len(matched) == 0 {
			continue
		}
		switch hdr.Typeflag {
		case tar.TypeReg:
			if err := copyArchiveMembersVerified(tr, shown, name, matched); err != nil {
				return err
			}
			for _, at := range matched {
				at.done = true
				remaining--
			}
			if remaining == 0 {
				return nil
			}
		case tar.TypeSymlink:
			target, err := resolveArchiveSymlink(name, hdr.Linkname)
			if err != nil {
				return fmt.Errorf("in archive %s: %w", shown, err)
			}
			for _, at := range matched {
				if at.visited[target] {
					return fmt.Errorf("archive symlink cycle for %q in %s", target, shown)
				}
				if len(at.visited) > maxArchiveSymlinkHops {
					return fmt.Errorf("too many archive symlink hops resolving %q in %s", name, shown)
				}
				at.visited[target] = true
				at.wantPath = target
				at.redirected = true
			}
		case tar.TypeLink:
			target := cleanTarPath(hdr.Linkname)
			if !isLocalPOSIXPath(target) {
				return fmt.Errorf("archive hard link %q has invalid target %q in %s", name, hdr.Linkname, shown)
			}
			for _, at := range matched {
				if at.visited[target] {
					return fmt.Errorf("archive link cycle for %q in %s", target, shown)
				}
				if len(at.visited) > maxArchiveSymlinkHops {
					return fmt.Errorf("too many archive link hops resolving %q in %s", name, shown)
				}
				at.visited[target] = true
				at.wantPath = target
				at.redirected = true
			}
		default:
			return fmt.Errorf("archive member %q in %s has unsupported tar type %d", name, shown, hdr.Typeflag)
		}
	}
}

func copyArchiveMembersVerified(r io.Reader, shown, memberPath string, matched []*attemptArchiveTarget) error {
	first := matched[0]
	if err := copyArchiveMemberVerified(r, shown, memberPath, first.target.dstPath, first.target.wantSum); err != nil {
		return err
	}
	for _, at := range matched[1:] {
		if !bytes.Equal(at.target.wantSum, first.target.wantSum) {
			return fmt.Errorf("asset %s (%s) has conflicting sha256 for the same member: %x vs %x", shown, memberPath, first.target.wantSum, at.target.wantSum)
		}
		if err := copyFileContents(first.target.dstPath, at.target.dstPath); err != nil {
			return wrapFileSystemErr(fmt.Sprintf("while copying %s from %s", memberPath, shown), err)
		}
	}
	return nil
}

func copyFileContents(srcPath, dstPath string) error {
	in, err := os.Open(srcPath)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dstPath, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	defer out.Close()
	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Close()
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
