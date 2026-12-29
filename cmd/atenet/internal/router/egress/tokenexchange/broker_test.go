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

const (
	testActorUID      = "1b4e28ba-2fa1-11d2-883f-0016d3cca427"
	otherTestActorUID = "4c73e15c-e122-455f-8138-397f83668bd6"
)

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
	calls   atomic.Int32
	last    atomic.Pointer[ateapi.ActorJwtSource]
	lastUID atomic.Pointer[string]
	err     error
	hang    bool
}

func (m *fakeMinter) Token(ctx context.Context, _ resources.ActorRef, actorUID string, src *ateapi.ActorJwtSource, _ []byte) (string, error) {
	n := m.calls.Add(1)
	m.last.Store(src)
	m.lastUID.Store(&actorUID)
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
	delay     time.Duration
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
	if e.delay > 0 {
		select {
		case <-time.After(e.delay):
		case <-req.Context().Done():
			return nil, req.Context().Err()
		}
	}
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
	token, err := b.Token(t.Context(), testActor, testActorUID, src)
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
		{"for two thirds of a 24-hour token", `,"expires_in":86400`, 16 * time.Hour},
		{"with the longest expires_in", `,"expires_in":9223372036854775807`, time.Duration(maxExpiresIn) * time.Second * 2 / 3},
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
			if _, err := b.Token(t.Context(), testActor, testActorUID, tt.src); status.Code(err) != codes.FailedPrecondition {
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
		if _, err := b.Token(ctx, testActor, testActorUID, testSource()); status.Code(err) != codes.DeadlineExceeded {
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
		if _, err := b.Token(ctx, testActor, testActorUID, testSource()); err == nil {
			t.Fatal("Token succeeded, want an error")
		}
		// Just before the deadline, a new caller joins the stuck exchange
		// rather than starting another.
		time.Sleep(exchangeTimeout - 4*time.Second - time.Second)
		ctx2, cancel2 := context.WithTimeout(t.Context(), 500*time.Millisecond)
		defer cancel2()
		if _, err := b.Token(ctx2, testActor, testActorUID, testSource()); status.Code(err) != codes.DeadlineExceeded {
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
		actorUID string
		mutate   func(*ateapi.TokenExchangeSource)
		wantSame bool
	}{
		{name: "another actor", actor: resources.ActorRef{Atespace: "default", Name: "other"}},
		{name: "another atespace", actor: resources.ActorRef{Atespace: "other", Name: "my-actor"}},
		{name: "another actor UID", actorUID: otherTestActorUID},
		{name: "atespace and name boundary", actor: resources.ActorRef{Atespace: "default/my", Name: "actor"}},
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
			actor, actorUID, src := testActor, testActorUID, testSource()
			if tt.actor != (resources.ActorRef{}) {
				actor = tt.actor
			}
			if tt.actorUID != "" {
				actorUID = tt.actorUID
			}
			if tt.mutate != nil {
				tt.mutate(src)
			}
			second, err := b.Token(t.Context(), actor, actorUID, src)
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
	_, err := b.Token(t.Context(), testActor, testActorUID, testSource())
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
	_, err := b.Token(t.Context(), testActor, testActorUID, testSource())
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
		_, err := b.Token(ctx, testActor, testActorUID, testSource())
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
	if _, err := b.Token(t.Context(), testActor, testActorUID, testSource()); !errors.Is(err, ErrMint) {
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
		if _, err := b.Token(ctx, testActor, testActorUID, testSource()); status.Code(err) != codes.Canceled {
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
	if _, err := b.Token(ctx, testActor, testActorUID, testSource()); status.Code(err) != codes.Canceled {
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
		if _, err := b.Token(ctx, testActor, testActorUID, testSource()); status.Code(err) != codes.DeadlineExceeded || errors.Is(err, ErrMint) {
			t.Errorf("Token error = %v, want code DeadlineExceeded without ErrMint", err)
		}
		close(endpoint.gate)
	})
}

func TestNilBrokerAndNilMinterReturnFailedPrecondition(t *testing.T) {
	var nilBroker *Broker
	if _, err := nilBroker.Token(t.Context(), testActor, testActorUID, testSource()); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("nil Broker: error = %v, want FailedPrecondition", err)
	}
	b := NewBroker(nil, &Client{})
	if _, err := b.Token(t.Context(), testActor, testActorUID, testSource()); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("nil minter: error = %v, want FailedPrecondition", err)
	}
}

func TestDetachedMintCanceledMapsToUnavailable(t *testing.T) {
	for _, tt := range []struct {
		name string
		err  error
	}{
		{"bare context.Canceled", context.Canceled},
		{"wrapped gRPC Canceled", fmt.Errorf("minting actor JWT: %w", status.Error(codes.Canceled, "server draining"))},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newTestBroker(&fakeMinter{err: tt.err}, &fakeEndpoint{})
			_, err := b.Token(t.Context(), testActor, testActorUID, testSource())
			if !errors.Is(err, ErrMint) || status.Code(err) != codes.Unavailable {
				t.Errorf("Token error = %v (code %v), want ErrMint with code Unavailable", err, status.Code(err))
			}
		})
	}
}

func TestRejectsOversizedTokens(t *testing.T) {
	endpoint := &fakeEndpoint{
		expiresIn: `,"expires_in":900`,
		token:     strings.Repeat("a", maxAccessTokenBytes+1),
	}
	b := newTestBroker(&fakeMinter{}, endpoint)
	if _, err := b.Token(t.Context(), testActor, testActorUID, testSource()); status.Code(err) != codes.FailedPrecondition {
		t.Errorf("Token error = %v, want code FailedPrecondition", err)
	}
}

func TestExchangeSnapshotsCallerSource(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		minter, endpoint := &fakeMinter{}, &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(minter, endpoint)
		src := testSource()
		ctx, cancel := context.WithCancel(t.Context())
		go func() {
			synctest.Wait()
			cancel()
		}()
		if _, err := b.Token(ctx, testActor, testActorUID, src); status.Code(err) != codes.Canceled {
			t.Fatalf("Token error = %v, want Canceled", err)
		}
		// Mutate caller's proto while the detached exchange is still in flight.
		src.TokenUrl = "https://mutated.example.com/token"
		src.RequestedTokenType = "mutated"
		src.SubjectActorJwt.Audiences[0] = "https://mutated-sts.example.com"
		src.SubjectActorJwt.ExpirationSeconds = 300
		close(endpoint.gate)
		synctest.Wait()

		wantMint := &ateapi.ActorJwtSource{Audiences: []string{"https://sts.example.com"}, ExpirationSeconds: 3600}
		if got := minter.last.Load(); !proto.Equal(got, wantMint) {
			t.Errorf("detached mint saw %v, want original %v", got, wantMint)
		}
		if got := minter.lastUID.Load(); got == nil || *got != testActorUID {
			t.Errorf("detached mint saw actor UID %v, want %q", got, testActorUID)
		}
		if got := endpoint.lastForm.Load().Get("requested_token_type"); got != tokenTypeAccessToken {
			t.Errorf("detached exchange saw requested_token_type %q, want %q", got, tokenTypeAccessToken)
		}
		if got := mustToken(t, b, testSource()); got != "at-1" {
			t.Errorf("subsequent token = %q, want cached at-1", got)
		}
	})
}

func TestSlowExchangeReducesReuseTTL(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		// 5s round-trip with expires_in=60 leaves 55s at response time, so
		// reuse is 55s - 30s = 25s.
		b := newTestBroker(&fakeMinter{}, &fakeEndpoint{expiresIn: `,"expires_in":60`, delay: 5 * time.Second})
		if got := mustToken(t, b, testSource()); got != "at-1" {
			t.Fatalf("first token = %q, want at-1", got)
		}
		time.Sleep(24 * time.Second)
		if got := mustToken(t, b, testSource()); got != "at-1" {
			t.Errorf("token after 24s = %q, want cached at-1", got)
		}
		time.Sleep(2 * time.Second)
		if got := mustToken(t, b, testSource()); got != "at-2" {
			t.Errorf("token after 26s = %q, want refreshed at-2", got)
		}
	})
	synctest.Test(t, func(t *testing.T) {
		// 6s round-trip with expires_in=35 leaves 29s <= 30s, so don't cache.
		b := newTestBroker(&fakeMinter{}, &fakeEndpoint{expiresIn: `,"expires_in":35`, delay: 6 * time.Second})
		mustToken(t, b, testSource())
		if got := mustToken(t, b, testSource()); got != "at-2" {
			t.Errorf("second token = %q, want uncached at-2", got)
		}
	})
}

func TestKeyNormalizationAndOrderSensitivity(t *testing.T) {
	base := func() *ateapi.TokenExchangeSource {
		s := testSource()
		s.SubjectActorJwt.Audiences = []string{"https://sts-b.example.com", "https://sts-a.example.com"}
		s.Resources = []string{"https://api.example.com/v2", "https://api.example.com/v1"}
		s.Audiences = []string{"b.example.com", "a.example.com"}
		s.AdditionalParameters = []*ateapi.FormEntry{{Key: "tag", Value: "first"}, {Key: "tag", Value: "second"}}
		return s
	}
	for _, tt := range []struct {
		name     string
		mutate   func(*ateapi.TokenExchangeSource)
		wantSame bool
	}{
		{name: "reordered subject JWT audiences", mutate: func(s *ateapi.TokenExchangeSource) {
			s.SubjectActorJwt.Audiences = []string{"https://sts-a.example.com", "https://sts-b.example.com"}
		}, wantSame: true},
		{name: "reordered resources", mutate: func(s *ateapi.TokenExchangeSource) {
			s.Resources = []string{"https://api.example.com/v1", "https://api.example.com/v2"}
		}, wantSame: true},
		{name: "reordered audiences", mutate: func(s *ateapi.TokenExchangeSource) {
			s.Audiences = []string{"a.example.com", "b.example.com"}
		}, wantSame: true},
		{name: "reordered repeated additional parameters", mutate: func(s *ateapi.TokenExchangeSource) {
			s.AdditionalParameters = []*ateapi.FormEntry{{Key: "tag", Value: "second"}, {Key: "tag", Value: "first"}}
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			endpoint := &fakeEndpoint{expiresIn: `,"expires_in":900`}
			b := newTestBroker(&fakeMinter{}, endpoint)
			first := mustToken(t, b, base())
			secondSrc := base()
			tt.mutate(secondSrc)
			second := mustToken(t, b, secondSrc)
			if tt.wantSame && second != first {
				t.Errorf("second token = %q, want cached %q", second, first)
			}
			if !tt.wantSame && second == first {
				t.Errorf("second token = %q, want distinct token from %q", second, first)
			}
		})
	}
}

func TestFollowerSurvivesLeaderCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		endpoint := &fakeEndpoint{gate: make(chan struct{})}
		b := newTestBroker(&fakeMinter{}, endpoint)

		leaderCtx, cancelLeader := context.WithCancel(t.Context())
		leaderErr := make(chan error, 1)
		go func() {
			_, err := b.Token(leaderCtx, testActor, testActorUID, testSource())
			leaderErr <- err
		}()
		synctest.Wait()

		followerTok := make(chan string, 1)
		go func() {
			followerTok <- mustToken(t, b, testSource())
		}()
		synctest.Wait()

		cancelLeader()
		if err := <-leaderErr; status.Code(err) != codes.Canceled {
			t.Fatalf("leader error = %v, want Canceled", err)
		}
		close(endpoint.gate)
		if got := <-followerTok; got != "at-1" {
			t.Errorf("follower token = %q, want at-1", got)
		}
		if n := endpoint.calls.Load(); n != 1 {
			t.Errorf("%d exchanges, want 1", n)
		}
	})
}
