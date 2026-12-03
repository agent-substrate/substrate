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

package tokenexchange

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/resources"
)

var testActor = resources.ActorRef{Atespace: "default", Name: "my-actor"}

func testSource() *ateapi.TokenExchangeSource {
	return &ateapi.TokenExchangeSource{
		TokenUrl: "https://sts.example.com/token",
		SubjectActorJwt: &ateapi.ActorJwtSource{
			Audiences:         []string{"https://sts.example.com"},
			ExpirationSeconds: 3600,
		},
		Resources:          []string{"https://api.example.com/v1"},
		Audiences:          []string{"api.example.com"},
		Scopes:             []string{"write", "read"},
		RequestedTokenType: tokenTypeAccessToken,
		AdditionalParameters: []*ateapi.FormEntry{
			{Key: "identity_provider_id", Value: "idp-1"},
		},
	}
}

// fakeMinter's nth call returns "subject-<n>", or err when set. With hang
// set, it instead blocks until its ctx ends and returns the bare ctx error,
// as actorjwt.Minter does.
type fakeMinter struct {
	calls atomic.Int32
	last  atomic.Pointer[ateapi.ActorJwtSource]
	err   error
	hang  bool
}

func (m *fakeMinter) Token(ctx context.Context, _ resources.ActorRef, src *ateapi.ActorJwtSource) (string, error) {
	n := m.calls.Add(1)
	m.last.Store(src)
	if m.hang {
		<-ctx.Done()
		return "", ctx.Err()
	}
	if m.err != nil {
		return "", m.err
	}
	return fmt.Sprintf("subject-%d", n), nil
}

// fakeEndpoint answers the nth exchange with access token "at-<n>" and
// expiresIn, a JSON member such as `,"expires_in":900` or "" for none. A
// status other than 0 or 200 answers with an OAuth error instead. gate, when
// non-nil, blocks each exchange until it is closed or its request ends.
type fakeEndpoint struct {
	calls     atomic.Int32
	lastForm  atomic.Pointer[url.Values]
	expiresIn string
	status    int
	token     string
	gate      chan struct{}
}

func (e *fakeEndpoint) RoundTrip(req *http.Request) (*http.Response, error) {
	n := e.calls.Add(1)
	body, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	form, err := url.ParseQuery(string(body))
	if err != nil {
		return nil, err
	}
	e.lastForm.Store(&form)
	if e.gate != nil {
		select {
		case <-e.gate:
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
	tok := e.token
	if tok == "" {
		tok = fmt.Sprintf("at-%d", n)
	}
	code, answer := http.StatusOK, fmt.Sprintf(`{"access_token":%q%s}`, tok, e.expiresIn)
	if e.status != 0 && e.status != http.StatusOK {
		code, answer = e.status, `{"error":"temporarily_unavailable"}`
	}
	return &http.Response{StatusCode: code, Body: io.NopCloser(strings.NewReader(answer)), Header: http.Header{}, Request: req}, nil
}

func newTestBroker(m *fakeMinter, e *fakeEndpoint) *Broker {
	return NewBroker(m, &Client{httpClient: &http.Client{Transport: e}})
}

func mustToken(t *testing.T, b *Broker, src *ateapi.TokenExchangeSource) string {
	t.Helper()
	token, err := b.Token(t.Context(), testActor, src)
	if err != nil {
		t.Fatalf("Token: %v", err)
	}
	return token
}

func TestTokenReuse(t *testing.T) {
	for _, tt := range []struct {
		name      string
		expiresIn string
		reuse     time.Duration
	}{
		{"until a third of the lifetime remains", `,"expires_in":900`, 600 * time.Second},
		{"until 30 seconds remain", `,"expires_in":60`, 30 * time.Second},
		{"for 60 seconds without expires_in", "", 60 * time.Second},
		{"for at most an hour", `,"expires_in":86400`, time.Hour},
		{"for at most an hour with the longest expires_in", `,"expires_in":9223372036854775807`, time.Hour},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				b := newTestBroker(&fakeMinter{}, &fakeEndpoint{expiresIn: tt.expiresIn})
				if got := mustToken(t, b, testSource()); got != "at-1" {
					t.Fatalf("first token = %q, want at-1", got)
				}
				time.Sleep(tt.reuse - time.Second)
				if got := mustToken(t, b, testSource()); got != "at-1" {
					t.Errorf("token %v later = %q, want the cached at-1", tt.reuse-time.Second, got)
				}
				time.Sleep(2 * time.Second)
				if got := mustToken(t, b, testSource()); got != "at-2" {
					t.Errorf("token %v later = %q, want a new at-2", tt.reuse+time.Second, got)
				}
			})
		})
	}
}

func TestDoNotCacheShortLivedTokens(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{expiresIn: `,"expires_in":30`}
		b := newTestBroker(&fakeMinter{}, endpoint)
		mustToken(t, b, testSource())
		if got := mustToken(t, b, testSource()); got != "at-2" {
			t.Errorf("second token = %q, want a new at-2", got)
		}
	})
}

func TestExchangeSendsMintedSubjectToken(t *testing.T) {
	minter, endpoint := &fakeMinter{}, &fakeEndpoint{}
	src := testSource()
	src.Resources = []string{"https://api.example.com/v2", "https://api.example.com/v1"}
	src.Audiences = []string{"b.example.com", "a.example.com"}
	src.AdditionalParameters = []*ateapi.FormEntry{
		{Key: "identity_provider_id", Value: "idp-1"},
		{Key: "tag", Value: "first"},
		{Key: "tag", Value: "second"},
	}
	mustToken(t, newTestBroker(minter, endpoint), src)

	wantMint := &ateapi.ActorJwtSource{Audiences: []string{"https://sts.example.com"}, ExpirationSeconds: 3600}
	if got := minter.last.Load(); !proto.Equal(got, wantMint) {
		t.Errorf("minted %v, want %v", got, wantMint)
	}
	wantForm := url.Values{
		"grant_type":           {grantTypeTokenExchange},
		"subject_token":        {"subject-1"},
		"subject_token_type":   {tokenTypeJWT},
		"resource":             {"https://api.example.com/v1", "https://api.example.com/v2"},
		"audience":             {"a.example.com", "b.example.com"},
		"scope":                {"read write"},
		"requested_token_type": {tokenTypeAccessToken},
		"identity_provider_id": {"idp-1"},
		"tag":                  {"first", "second"},
	}
	if diff := cmp.Diff(wantForm, *endpoint.lastForm.Load()); diff != "" {
		t.Errorf("form (-want +got):\n%s", diff)
	}
}

func TestMissingPreconditions(t *testing.T) {
	for _, tt := range []struct {
		name      string
		nilClient bool
		src       *ateapi.TokenExchangeSource
	}{
		{name: "nil source", src: nil},
		{name: "nil subject_actor_jwt", src: func() *ateapi.TokenExchangeSource { s := testSource(); s.SubjectActorJwt = nil; return s }()},
		{name: "nil client", nilClient: true, src: testSource()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			minter, endpoint := &fakeMinter{}, &fakeEndpoint{}
			var b *Broker
			if tt.nilClient {
				b = NewBroker(minter, nil)
			} else {
				b = newTestBroker(minter, endpoint)
			}
			if _, err := b.Token(t.Context(), testActor, tt.src); status.Code(err) != codes.FailedPrecondition {
				t.Errorf("Token error = %v, want FailedPrecondition", err)
			}
			if minter.calls.Load() != 0 || endpoint.calls.Load() != 0 {
				t.Errorf("calls = (%d mint, %d exchange), want (0, 0)", minter.calls.Load(), endpoint.calls.Load())
			}
		})
	}
}

func TestCollapseConcurrentExchanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		tokens := make([]string, 10)
		var wg sync.WaitGroup
		for i := range tokens {
			wg.Go(func() { tokens[i] = mustToken(t, b, testSource()) })
		}
		synctest.Wait()
		close(endpoint.gate)
		wg.Wait()
		if n := endpoint.calls.Load(); n != 1 {
			t.Errorf("%d exchanges, want 1", n)
		}
		for i, got := range tokens {
			if got != "at-1" {
				t.Errorf("caller %d got %q, want at-1", i, got)
			}
		}
	})
}

// A caller that gives up gets DeadlineExceeded, and the exchange it started
// still fills the cache.
func TestExchangeOutlivesCaller(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if _, err := b.Token(ctx, testActor, testSource()); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("Token error = %v, want code DeadlineExceeded", err)
		}
		close(endpoint.gate)
		synctest.Wait()
		if got := mustToken(t, b, testSource()); got != "at-1" {
			t.Errorf("token = %q, want at-1 from the abandoned exchange", got)
		}
		if n := endpoint.calls.Load(); n != 1 {
			t.Errorf("%d exchanges, want 1", n)
		}
	})
}

// An endpoint that never answers releases its key after exchangeTimeout, so a
// later request starts a new exchange instead of joining the stuck one.
func TestHungExchangeTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
		defer cancel()
		if _, err := b.Token(ctx, testActor, testSource()); err == nil {
			t.Fatal("Token succeeded, want an error")
		}
		// Just before the deadline, a new caller joins the stuck exchange
		// rather than starting another.
		time.Sleep(exchangeTimeout - 4*time.Second - time.Second)
		ctx2, cancel2 := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel2()
		if _, err := b.Token(ctx2, testActor, testSource()); status.Code(err) != codes.DeadlineExceeded {
			t.Fatalf("Token before the deadline: error = %v, want code DeadlineExceeded", err)
		}
		if n := endpoint.calls.Load(); n != 1 {
			t.Fatalf("%d exchanges before the deadline, want 1", n)
		}
		time.Sleep(2 * time.Second)
		close(endpoint.gate)
		if got := mustToken(t, b, testSource()); got != "at-2" {
			t.Errorf("token = %q, want at-2 from a new exchange", got)
		}
	})
}

func TestKeyOnActorAndEverythingSent(t *testing.T) {
	for _, tt := range []struct {
		name     string
		actor    resources.ActorRef
		mutate   func(*ateapi.TokenExchangeSource)
		wantSame bool
	}{
		{name: "another actor", actor: resources.ActorRef{Atespace: "default", Name: "other"}},
		{name: "another atespace", actor: resources.ActorRef{Atespace: "other", Name: "my-actor"}},
		{name: "another token URL", mutate: func(s *ateapi.TokenExchangeSource) { s.TokenUrl = "https://sts.example.com/v2/token" }},
		{name: "another subject JWT audience", mutate: func(s *ateapi.TokenExchangeSource) {
			s.SubjectActorJwt.Audiences = []string{"https://other-sts.example.com"}
		}},
		{name: "another subject JWT lifetime", mutate: func(s *ateapi.TokenExchangeSource) { s.SubjectActorJwt.ExpirationSeconds = 900 }},
		{name: "another resource", mutate: func(s *ateapi.TokenExchangeSource) { s.Resources = []string{"https://other.example.com/v1"} }},
		{name: "another audience", mutate: func(s *ateapi.TokenExchangeSource) { s.Audiences = []string{"other.example.com"} }},
		{name: "other scopes", mutate: func(s *ateapi.TokenExchangeSource) { s.Scopes = []string{"read"} }},
		{name: "reordered scopes", mutate: func(s *ateapi.TokenExchangeSource) { s.Scopes = []string{"read", "write"} }, wantSame: true},
		{name: "delimiter collision in scopes", mutate: func(s *ateapi.TokenExchangeSource) { s.Scopes = []string{"read write"} }},
		{name: "another requested_token_type", mutate: func(s *ateapi.TokenExchangeSource) { s.RequestedTokenType = "" }},
		{name: "another additional parameter", mutate: func(s *ateapi.TokenExchangeSource) {
			s.AdditionalParameters = []*ateapi.FormEntry{{Key: "identity_provider_id", Value: "idp-2"}}
		}},
		{name: "repeated additional parameter", mutate: func(s *ateapi.TokenExchangeSource) {
			s.AdditionalParameters = append(s.AdditionalParameters, &ateapi.FormEntry{Key: "identity_provider_id", Value: "idp-1"})
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
			b := newTestBroker(&fakeMinter{}, endpoint)
			first := mustToken(t, b, testSource())
			actor, src := testActor, testSource()
			if tt.actor != (resources.ActorRef{}) {
				actor = tt.actor
			}
			if tt.mutate != nil {
				tt.mutate(src)
			}
			second, err := b.Token(t.Context(), actor, src)
			if err != nil {
				t.Fatalf("Token: %v", err)
			}
			want := int32(2)
			if tt.wantSame {
				want = 1
				if second != first {
					t.Errorf("second token = %q, want %q", second, first)
				}
			} else if second == first {
				t.Errorf("second token = %q, want a distinct token from %q", second, first)
			}
			if n := endpoint.calls.Load(); n != want {
				t.Errorf("%d exchanges, want %d", n, want)
			}
		})
	}
}

func TestMintErrorWrapsErrMint(t *testing.T) {
	endpoint := &fakeEndpoint{}
	b := newTestBroker(&fakeMinter{err: status.Error(codes.NotFound, "actor not found")}, endpoint)
	_, err := b.Token(t.Context(), testActor, testSource())
	if !errors.Is(err, ErrMint) || status.Code(err) != codes.NotFound {
		t.Errorf("Token error = %v, want ErrMint with code NotFound", err)
	}
	if n := endpoint.calls.Load(); n != 0 {
		t.Errorf("%d exchanges after a failed mint, want 0", n)
	}
}

func TestDoNotCacheErrors(t *testing.T) {
	endpoint := &fakeEndpoint{status: http.StatusServiceUnavailable}
	b := newTestBroker(&fakeMinter{}, endpoint)
	_, err := b.Token(t.Context(), testActor, testSource())
	if status.Code(err) != codes.Unavailable || errors.Is(err, ErrMint) {
		t.Fatalf("Token error = %v, want code Unavailable without ErrMint", err)
	}
	endpoint.status = http.StatusOK
	if got := mustToken(t, b, testSource()); got != "at-2" {
		t.Errorf("token after a failed exchange = %q, want at-2", got)
	}
}

// A mint that runs out the flight's time is DeadlineExceeded, which callers
// retry, not the Unknown of a bare context error.
func TestMintTimeoutIsDeadlineExceeded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{}
		b := newTestBroker(&fakeMinter{hang: true}, endpoint)
		ctx, cancel := context.WithTimeout(t.Context(), 2*exchangeTimeout)
		defer cancel()
		_, err := b.Token(ctx, testActor, testSource())
		if !errors.Is(err, ErrMint) || status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("Token error = %v (code %v), want ErrMint with code DeadlineExceeded", err, status.Code(err))
		}
		if n := endpoint.calls.Load(); n != 0 {
			t.Errorf("%d exchanges after a failed mint, want 0", n)
		}
	})
}

func TestDoNotCacheMintErrors(t *testing.T) {
	minter := &fakeMinter{err: status.Error(codes.Unavailable, "ateapi unavailable")}
	endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
	b := newTestBroker(minter, endpoint)
	if _, err := b.Token(t.Context(), testActor, testSource()); !errors.Is(err, ErrMint) {
		t.Fatalf("Token error = %v, want ErrMint", err)
	}
	minter.err = nil
	if got := mustToken(t, b, testSource()); got != "at-1" {
		t.Errorf("token after a failed mint = %q, want at-1", got)
	}
	if n := minter.calls.Load(); n != 2 {
		t.Errorf("%d mints, want 2", n)
	}
}

func TestCallerCancelIsCanceled(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			synctest.Wait()
			cancel()
		}()
		if _, err := b.Token(ctx, testActor, testSource()); status.Code(err) != codes.Canceled {
			t.Errorf("Token error = %v, want code Canceled", err)
		}
		close(endpoint.gate)
	})
}

func TestAlreadyCanceledCallerDoesNotExchange(t *testing.T) {
	minter, endpoint := &fakeMinter{}, &fakeEndpoint{}
	b := newTestBroker(minter, endpoint)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := b.Token(ctx, testActor, testSource()); status.Code(err) != codes.Canceled {
		t.Errorf("Token error = %v, want code Canceled", err)
	}
	if minter.calls.Load() != 0 || endpoint.calls.Load() != 0 {
		t.Errorf("calls = (%d mint, %d exchange), want (0, 0)", minter.calls.Load(), endpoint.calls.Load())
	}
}

func TestLiveCallerSeesExchangeTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		ctx, cancel := context.WithTimeout(t.Context(), 2*exchangeTimeout)
		defer cancel()
		if _, err := b.Token(ctx, testActor, testSource()); status.Code(err) != codes.DeadlineExceeded {
			t.Errorf("Token error = %v, want code DeadlineExceeded", err)
		}
		close(endpoint.gate)
	})
}

func TestConcurrentExchangeLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		b.limiter = newConcurrencyLimiter(2, 2, 2)

		var wg sync.WaitGroup
		for i := range 2 {
			src := testSource()
			src.TokenUrl = fmt.Sprintf("https://sts.example.com/token-%d", i)
			wg.Go(func() {
				mustToken(t, b, src)
			})
		}
		synctest.Wait()

		overflow := testSource()
		overflow.TokenUrl = "https://sts.example.com/token-overflow"
		if _, err := b.Token(t.Context(), testActor, overflow); status.Code(err) != codes.Unavailable {
			t.Errorf("Token while full: error = %v, want code Unavailable", err)
		}

		// A caller joining an already in-flight key coalesces via singleflight
		// without needing another limiter slot.
		sameKey := testSource()
		sameKey.TokenUrl = "https://sts.example.com/token-0"
		joined := make(chan error, 1)
		go func() {
			_, err := b.Token(t.Context(), testActor, sameKey)
			joined <- err
		}()
		synctest.Wait()

		close(endpoint.gate)
		wg.Wait()
		if err := <-joined; err != nil {
			t.Errorf("coalesced caller got %v, want nil", err)
		}
		if got := mustToken(t, b, overflow); got == "" {
			t.Error("Token after release returned empty token")
		}
	})
}

func TestPerAtespaceConcurrencyIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		b.limiter = newConcurrencyLimiter(4, 2, 4)

		tenantA := resources.ActorRef{Atespace: "tenant-a", Name: "actor"}
		tenantB := resources.ActorRef{Atespace: "tenant-b", Name: "actor"}

		var wg sync.WaitGroup
		for i := range 2 {
			src := testSource()
			src.TokenUrl = fmt.Sprintf("https://sts-%d.example.com/token", i)
			wg.Go(func() {
				if _, err := b.Token(t.Context(), tenantA, src); err != nil {
					t.Errorf("tenant-a Token: %v", err)
				}
			})
		}
		synctest.Wait()

		extraA := testSource()
		extraA.TokenUrl = "https://sts-overflow.example.com/token"
		if _, err := b.Token(t.Context(), tenantA, extraA); status.Code(err) != codes.Unavailable {
			t.Errorf("tenant-a overflow: error = %v, want Unavailable", err)
		}

		srcB := testSource()
		srcB.TokenUrl = "https://sts-b.example.com/token"
		wg.Go(func() {
			if _, err := b.Token(t.Context(), tenantB, srcB); err != nil {
				t.Errorf("tenant-b Token: %v", err)
			}
		})
		synctest.Wait()
		if n := endpoint.calls.Load(); n != 3 {
			t.Errorf("in-flight exchanges = %d, want 3 (2 tenant-a + 1 tenant-b)", n)
		}

		close(endpoint.gate)
		wg.Wait()
		b.limiter.mu.Lock()
		gotTotal, gotSpaces, gotHosts := b.limiter.total, len(b.limiter.byAtespace), len(b.limiter.byHost)
		b.limiter.mu.Unlock()
		if gotTotal != 0 || gotSpaces != 0 || gotHosts != 0 {
			t.Errorf("limiter leaked state: total=%d spaces=%d hosts=%d", gotTotal, gotSpaces, gotHosts)
		}
	})
}

func TestPerHostConcurrencyIsolation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)
		b.limiter = newConcurrencyLimiter(4, 4, 2)

		var wg sync.WaitGroup
		for i := range 2 {
			actor := resources.ActorRef{Atespace: fmt.Sprintf("ns-%d", i), Name: "actor"}
			src := testSource()
			src.TokenUrl = fmt.Sprintf("https://slow.example.com:%d/token", 8443+i)
			wg.Go(func() {
				if _, err := b.Token(t.Context(), actor, src); err != nil {
					t.Errorf("slow host Token: %v", err)
				}
			})
		}
		synctest.Wait()

		otherActor := resources.ActorRef{Atespace: "ns-2", Name: "actor"}
		sameHost := testSource()
		sameHost.TokenUrl = "https://SLOW.example.com:9443/token"
		if _, err := b.Token(t.Context(), otherActor, sameHost); status.Code(err) != codes.Unavailable {
			t.Errorf("same-host overflow: error = %v, want Unavailable", err)
		}

		healthyHost := testSource()
		healthyHost.TokenUrl = "https://healthy.example.com/token"
		wg.Go(func() {
			if _, err := b.Token(t.Context(), otherActor, healthyHost); err != nil {
				t.Errorf("healthy host Token: %v", err)
			}
		})
		synctest.Wait()
		if n := endpoint.calls.Load(); n != 3 {
			t.Errorf("in-flight exchanges = %d, want 3 (2 slow + 1 healthy)", n)
		}

		close(endpoint.gate)
		wg.Wait()
	})
}

func TestCacheEvictsLeastRecentlyUsed(t *testing.T) {
	endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
	b := newTestBroker(&fakeMinter{}, endpoint)
	b.tokens = newTokenCache(2, 2, cacheSweepInterval)

	src := func(n int) *ateapi.TokenExchangeSource {
		s := testSource()
		s.TokenUrl = fmt.Sprintf("https://sts.example.com/token-%d", n)
		return s
	}
	mustToken(t, b, src(1))
	mustToken(t, b, src(2))
	// Touch src(1) so src(2) is least recently used when src(3) is inserted.
	mustToken(t, b, src(1))
	mustToken(t, b, src(3))
	// src(1) stays cached; src(2) was evicted and triggers a fourth exchange.
	mustToken(t, b, src(1))
	mustToken(t, b, src(2))
	if n := endpoint.calls.Load(); n != 4 {
		t.Errorf("%d exchanges, want 4 after LRU eviction", n)
	}
}

func TestCachePerAtespaceIsolationAndExpiredBeforeLiveEviction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
		b := newTestBroker(&fakeMinter{}, endpoint)
		b.tokens = newTokenCache(4, 2, cacheSweepInterval)

		tenantA := resources.ActorRef{Atespace: "tenant-a", Name: "actor"}
		tenantB := resources.ActorRef{Atespace: "tenant-b", Name: "actor"}
		src := func(n int) *ateapi.TokenExchangeSource {
			s := testSource()
			s.TokenUrl = fmt.Sprintf("https://sts.example.com/token-%d", n)
			return s
		}

		tokB, err := b.Token(t.Context(), tenantB, src(1))
		if err != nil {
			t.Fatalf("tenant-b Token: %v", err)
		}
		for i := range 5 {
			if _, err := b.Token(t.Context(), tenantA, src(i)); err != nil {
				t.Fatalf("tenant-a Token(%d): %v", i, err)
			}
		}
		gotB, err := b.Token(t.Context(), tenantB, src(1))
		if err != nil {
			t.Fatalf("tenant-b second Token: %v", err)
		}
		if gotB != tokB {
			t.Errorf("tenant-b token = %q, want cached %q (evicted by tenant-a)", gotB, tokB)
		}

		b2 := newTestBroker(&fakeMinter{}, &fakeEndpoint{expiresIn: `,"expires_in":900`})
		b2.tokens = newTokenCache(2, 2, time.Hour)
		b2.tokens.add("ns", "live", "tok-live", 10*time.Minute, time.Now())
		b2.tokens.add("ns", "short", "tok-short", 30*time.Second, time.Now())
		time.Sleep(31 * time.Second)
		b2.tokens.add("ns", "new", "tok-new", 10*time.Minute, time.Now())
		if got, ok := b2.tokens.get("live", time.Now()); !ok || got != "tok-live" {
			t.Errorf("live entry = (%q, %v), want (tok-live, true) after sweeping expired entry", got, ok)
		}
	})
}

func TestCacheSweepsExpiredEntriesPeriodically(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newTokenCache(10, 10, time.Minute)
		c.add("idle-ns", "k1", "tok-1", 30*time.Second, time.Now())
		if got := c.len(); got != 1 {
			t.Fatalf("len = %d, want 1", got)
		}
		time.Sleep(time.Minute)
		_, _ = c.get("unrelated", time.Now())
		if got := c.len(); got != 0 {
			t.Errorf("len after sweep = %d, want 0", got)
		}
		c.mu.Lock()
		spaces := len(c.byAtespace)
		c.mu.Unlock()
		if spaces != 0 {
			t.Errorf("byAtespace len after sweep = %d, want 0", spaces)
		}
	})
}

func TestNilBrokerAndNilMinterReturnFailedPrecondition(t *testing.T) {
	var nilBroker *Broker
	if _, err := nilBroker.Token(t.Context(), testActor, testSource()); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("nil Broker: error = %v, want FailedPrecondition", err)
	}
	b := NewBroker(nil, &Client{})
	if _, err := b.Token(t.Context(), testActor, testSource()); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("nil minter: error = %v, want FailedPrecondition", err)
	}
}

func TestDetachedMintCanceledMapsToUnavailable(t *testing.T) {
	b := newTestBroker(&fakeMinter{err: context.Canceled}, &fakeEndpoint{})
	_, err := b.Token(t.Context(), testActor, testSource())
	if !errors.Is(err, ErrMint) || status.Code(err) != codes.Unavailable {
		t.Errorf("Token error = %v (code %v), want ErrMint with code Unavailable", err, status.Code(err))
	}
}

func TestSemaphoreReleasedAfterError(t *testing.T) {
	endpoint := &fakeEndpoint{status: http.StatusServiceUnavailable}
	b := newTestBroker(&fakeMinter{}, endpoint)
	b.limiter = newConcurrencyLimiter(1, 1, 1)

	if _, err := b.Token(t.Context(), testActor, testSource()); status.Code(err) != codes.Unavailable {
		t.Fatalf("first Token error = %v, want Unavailable", err)
	}
	endpoint.status = http.StatusOK
	if got := mustToken(t, b, testSource()); got != "at-2" {
		t.Errorf("token after failed exchange = %q, want at-2", got)
	}
}

func TestBrokerConcurrentCacheAndLimiterStress(t *testing.T) {
	endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
	b := newTestBroker(&fakeMinter{}, endpoint)
	b.tokens = newTokenCache(16, 4, time.Millisecond)
	b.limiter = newConcurrencyLimiter(8, 3, 4)

	var wg sync.WaitGroup
	for g := range 16 {
		wg.Go(func() {
			for i := range 20 {
				actor := resources.ActorRef{Atespace: fmt.Sprintf("ns-%d", g%4), Name: fmt.Sprintf("actor-%d", g)}
				src := testSource()
				src.TokenUrl = fmt.Sprintf("https://sts-%d.example.com/token-%d", i%3, i%6)
				_, err := b.Token(t.Context(), actor, src)
				if err != nil && status.Code(err) != codes.Unavailable {
					t.Errorf("unexpected error: %v", err)
				}
			}
		})
	}
	wg.Wait()
}
