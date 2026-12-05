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
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sync"
	"time"

	"cloud.google.com/go/storage"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/option"
)

// uploadPoolSize is how many storage.Clients the parallel part upload spreads its
// parts over. One client keeps a single HTTP/2 connection per host and multiplexes
// every part onto it, so parts that should be independent share one TCP stream:
// measured on a GKE worker node at 8 streams, 334 MB/s shared against 518 MB/s with a
// connection each. The same holds for the many small objects a node moves at once:
// each snapshot below the part and range thresholds is a single request, so the
// single-request paths draw on this pool too (see nextClient). Callers that pass
// option.WithHTTPClient share that HTTP client across every pooled storage.Client.
const uploadPoolSize = 8

// newPool builds the uploadPoolSize clients transfers are spread over, from the
// same opts as the client they stand in for: a pooled client that authenticates
// differently from the one that opened an object fails partway through reading
// it. It is built with that client rather than on first use, so a burst of
// transfers on a fresh node does not wait for it. A pool that could not be
// completed is used as far as it got, down to none: that costs throughput, not
// correctness.
func newPool(ctx context.Context, opts []option.ClientOption) []*storage.Client {
	pool := make([]*storage.Client, 0, uploadPoolSize)
	for range uploadPoolSize {
		c, err := storage.NewClient(ctx, opts...)
		if err != nil {
			slog.WarnContext(ctx, "GCS connection pool is short; transfers share fewer connections",
				slog.Int("built", len(pool)), slog.Int("want", uploadPoolSize), slog.Any("err", err))
			break
		}
		setRetry(c)
		pool = append(pool, c)
	}
	return pool
}

// uploadClient returns the client part i should use, or the default client if there
// is no pool.
func (g *gcsClient) uploadClient(i int) *storage.Client {
	if len(g.pool) == 0 {
		return g.client
	}
	return g.pool[i%len(g.pool)]
}

// nextClient hands out pooled clients round-robin, for a transfer that is one
// request and so has no part or range index of its own.
func (g *gcsClient) nextClient() *storage.Client {
	return g.uploadClient(int(g.next.Add(1) - 1))
}

// One stream to GCS tops out near 100 MiB/s however it is chunked; several do not
// (measured at 300 MiB: 82-107 MiB/s on one stream, 233-257 on four). So a large object
// is cut into parts, uploaded concurrently, and composed server-side. The parts are
// byte ranges of the same stream, so the result is byte-identical to a single
// PutObject and the download path is unaffected.
const (
	// uploadCompositeMin is the size below which an object goes up as one request.
	// Small objects lose to parts — 24 MiB measured 258-314ms as one request against
	// 310-410ms as two — so this sits at the conservative end of that bracket.
	// uploadPartSize/uploadConcurrency come from s3.go: same peak on both backends.
	uploadCompositeMin = 64 << 20
	// maxComposeSources is GCS's limit on sources per compose call. More parts than
	// this are folded in rounds.
	maxComposeSources = 32
)

// putComposite uploads head followed by rest as concurrent parts, then composes them
// into object. Only for objects past uploadCompositeMin; putSingle handles the rest.
func (g *gcsClient) putComposite(ctx context.Context, bucket, object string, head io.Reader, rest io.Reader) error {
	bkt := g.client.Bucket(bucket)
	runID, err := newRunID()
	if err != nil {
		return err
	}

	var parts []*storage.ObjectHandle
	// Parts are scratch either way. A closure, because parts grows below.
	defer func() { removeScratch(ctx, parts) }()

	// The stream is read in order here and whole parts handed to the uploaders; buffers
	// cycle through free so the peak stays at uploadConcurrency of them.
	free := make(chan []byte, uploadConcurrency)
	for range uploadConcurrency {
		free <- make([]byte, uploadPartSize)
	}
	g2, gctx := errgroup.WithContext(ctx)
	g2.SetLimit(uploadConcurrency)

	src := io.MultiReader(head, rest)
	for i := 0; ; i++ {
		var buf []byte
		select {
		case buf = <-free:
		case <-gctx.Done():
			return errors.Join(g2.Wait(), gctx.Err())
		}
		n, readErr := io.ReadFull(src, buf)
		if n > 0 {
			part := bkt.Object(fmt.Sprintf("%s.part-%s-%04d", object, runID, i))
			parts = append(parts, part)
			upPart := g.uploadClient(i).Bucket(bucket).Object(part.ObjectName())
			data := buf[:n]
			g2.Go(func() error {
				defer func() { free <- buf }()
				return writeObject(gctx, upPart, data, n)
			})
		} else {
			free <- buf
		}
		if readErr != nil {
			if errors.Is(readErr, io.EOF) || errors.Is(readErr, io.ErrUnexpectedEOF) {
				break
			}
			return errors.Join(fmt.Errorf("while reading upload part %d: %w", i, readErr), g2.Wait())
		}
	}
	if err := g2.Wait(); err != nil {
		return fmt.Errorf("while uploading parts of %q: %w", object, err)
	}
	return composeAll(ctx, bkt, object, parts, runID)
}

// newRunID returns an id that keeps concurrent or retried uploads of the same object
// from colliding on part names, and makes leftovers from a crash identifiable.
func newRunID() (string, error) {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("while naming upload parts: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// cleanupTimeout bounds removeScratch. Cleanup runs on a context detached from
// the upload's, which may be the reason it is unwinding, and setRetry retries
// until the context ends.
var cleanupTimeout = 30 * time.Second

// cleanupConcurrency is how many objects removeScratch deletes at once, as
// internal/objectstore's DeletePrefix does. Deleting a large upload's parts one
// at a time would leave little of cleanupTimeout for retries.
const cleanupConcurrency = 8

// removeScratch deletes objs, which are scratch whether or not the upload
// succeeded, cleanupConcurrency at a time and all within one cleanupTimeout. It
// is best-effort and never fails the upload: objects it cannot delete are left
// behind, and how many, with the first error, is logged.
func removeScratch(ctx context.Context, objs []*storage.ObjectHandle) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	var (
		mu    sync.Mutex
		left  int
		first error
		g     errgroup.Group
	)
	g.SetLimit(cleanupConcurrency)
	for _, o := range objs {
		g.Go(func() error {
			err := o.Delete(ctx)
			if err == nil || errors.Is(err, storage.ErrObjectNotExist) {
				return nil
			}
			mu.Lock()
			defer mu.Unlock()
			left++
			if first == nil {
				first = fmt.Errorf("while removing scratch object %q: %w", o.ObjectName(), err)
			}
			return nil
		})
	}
	_ = g.Wait()
	if left > 0 {
		slog.WarnContext(ctx, "Leaving scratch objects behind", slog.Int("count", left), slog.Any("err", first))
	}
}

// writeObject writes data to obj in one request.
func writeObject(ctx context.Context, obj *storage.ObjectHandle, data []byte, size int) error {
	w := obj.NewWriter(ctx)
	// The part is already in memory; no reason to let the client cut it up again.
	w.ChunkSize = size
	if _, err := w.Write(data); err != nil {
		_ = w.Close()
		return err
	}
	return w.Close()
}

// composeAll composes parts into object, folding in rounds when there are more parts
// than GCS accepts in one call. The intermediates it creates are removed on return; the
// caller removes parts.
func composeAll(ctx context.Context, bkt *storage.BucketHandle, object string, parts []*storage.ObjectHandle, runID string) error {
	if len(parts) == 0 {
		return fmt.Errorf("no parts to compose into %q", object)
	}
	var mids []*storage.ObjectHandle
	defer func() { removeScratch(ctx, mids) }()

	round := 0
	for len(parts) > maxComposeSources {
		var next []*storage.ObjectHandle
		for i := 0; i < len(parts); i += maxComposeSources {
			end := min(i+maxComposeSources, len(parts))
			group := parts[i:end]
			if len(group) == 1 {
				next = append(next, group[0])
				continue
			}
			mid := bkt.Object(fmt.Sprintf("%s.compose-%s-%d-%04d", object, runID, round, i))
			// Before Run: it can fail after GCS committed mid.
			mids = append(mids, mid)
			if _, err := mid.ComposerFrom(group...).Run(ctx); err != nil {
				return fmt.Errorf("while composing parts of %q: %w", object, err)
			}
			next = append(next, mid)
		}
		parts = next
		round++
	}
	if len(parts) == 1 {
		// Exactly one part long: copy, since compose needs two or more sources.
		if _, err := bkt.Object(object).CopierFrom(parts[0]).Run(ctx); err != nil {
			return fmt.Errorf("while copying single part into %q: %w", object, err)
		}
		return nil
	}
	if _, err := bkt.Object(object).ComposerFrom(parts...).Run(ctx); err != nil {
		return fmt.Errorf("while composing %q: %w", object, err)
	}
	return nil
}
