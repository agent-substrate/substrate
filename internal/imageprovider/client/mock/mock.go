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

// Package mock provides an in-memory client.Client for tests that need no
// live image provider plugin.
package mock

import (
	"context"
	"slices"
	"sync"

	imageprovider "go.ate.dev/substrate/api/imageprovider/v1preview"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// ReconcileCall is one recorded ReconcileImages call.
type ReconcileCall struct {
	HolderIDs        []string
	SnapshotSequence int64
}

// Client is a configurable client.Client. Set the Func fields before use.
type Client struct {
	mu      sync.Mutex
	lastSeq int64

	ProviderName string
	// PluginState is returned by Info. The zero value means SERVING.
	PluginState imageprovider.PluginState
	// InstanceID is returned by Info.
	InstanceID string
	// AuthKeysNeedingCredentials is returned by Info.
	AuthKeysNeedingCredentials []string
	// SupportedForms is returned by Info. Empty defaults to [IMAGE_FORM_ROOTFS].
	SupportedForms []imageprovider.ImageForm
	// MaxSequence is returned by Info.
	MaxSequence int64

	InfoFunc           func(ctx context.Context) (*client.PluginInfo, error)
	PrepareImageFunc   func(ctx context.Context, req *client.PrepareRequest) (*client.PrepareResult, error)
	ReleaseImageFunc   func(ctx context.Context, req *client.ReleaseRequest) error
	ReconcileFunc      func(ctx context.Context, holderIDs []string, snapshotSequence int64) (*client.ReconcileResult, error)
	SetCredentialsFunc func(ctx context.Context, req *client.SetCredentialsRequest) (*client.SetCredentialsResult, error)

	PrepareCalls        []*client.PrepareRequest
	ReleaseCalls        []*client.ReleaseRequest
	ReconcileCalls      []ReconcileCall
	SetCredentialsCalls []*client.SetCredentialsRequest
}

var _ client.Client = (*Client)(nil)

// New returns a Client named providerName, or "mock" if it is empty.
func New(providerName string) *Client {
	if providerName == "" {
		providerName = "mock"
	}
	return &Client{ProviderName: providerName}
}

// Name returns ProviderName.
func (m *Client) Name() string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ProviderName
}

// Sequence returns 1, 2, 3 and so on.
func (m *Client) Sequence() int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.lastSeq++
	return m.lastSeq
}

// Info calls InfoFunc if set. Otherwise it returns ProviderName,
// PluginState, InstanceID, AuthKeysNeedingCredentials, SupportedForms and
// MaxSequence, with PLUGIN_STATE_UNSPECIFIED reported as PLUGIN_STATE_SERVING.
func (m *Client) Info(ctx context.Context) (*client.PluginInfo, error) {
	m.mu.Lock()
	fn := m.InfoFunc
	forms := slices.Clone(m.SupportedForms)
	if len(forms) == 0 {
		forms = []imageprovider.ImageForm{imageprovider.ImageForm_IMAGE_FORM_ROOTFS}
	}
	info := &client.PluginInfo{
		ProviderName:               m.ProviderName,
		State:                      m.PluginState,
		InstanceID:                 m.InstanceID,
		AuthKeysNeedingCredentials: slices.Clone(m.AuthKeysNeedingCredentials),
		SupportedForms:             forms,
		MaxSequence:                m.MaxSequence,
	}
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	if info.State == imageprovider.PluginState_PLUGIN_STATE_UNSPECIFIED {
		info.State = imageprovider.PluginState_PLUGIN_STATE_SERVING
	}
	return info, nil
}

// PrepareImage records a copy of req and calls PrepareImageFunc if set.
// Otherwise it returns client.ErrNotSupported.
func (m *Client) PrepareImage(ctx context.Context, req *client.PrepareRequest) (*client.PrepareResult, error) {
	m.mu.Lock()
	m.PrepareCalls = append(m.PrepareCalls, clone(req))
	fn := m.PrepareImageFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return nil, client.ErrNotSupported
}

// ReleaseImage records a copy of req and calls ReleaseImageFunc if set.
func (m *Client) ReleaseImage(ctx context.Context, req *client.ReleaseRequest) error {
	m.mu.Lock()
	m.ReleaseCalls = append(m.ReleaseCalls, clone(req))
	fn := m.ReleaseImageFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	return nil
}

// ReconcileImages records a copy of its arguments and calls ReconcileFunc if
// set. Otherwise it restores every holder.
func (m *Client) ReconcileImages(ctx context.Context, holderIDs []string, snapshotSequence int64) (*client.ReconcileResult, error) {
	m.mu.Lock()
	m.ReconcileCalls = append(m.ReconcileCalls, ReconcileCall{HolderIDs: slices.Clone(holderIDs), SnapshotSequence: snapshotSequence})
	fn := m.ReconcileFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, holderIDs, snapshotSequence)
	}
	return &client.ReconcileResult{}, nil
}

// SetCredentials records a copy of req and calls SetCredentialsFunc if set.
// Otherwise it returns the request's generation, or Sequence() if it is
// zero, and AUTH_REFRESH_NOT_NEEDED.
func (m *Client) SetCredentials(ctx context.Context, req *client.SetCredentialsRequest) (*client.SetCredentialsResult, error) {
	m.mu.Lock()
	rec := clone(req)
	if rec != nil {
		rec.AuthConfig = clone(rec.AuthConfig)
	}
	m.SetCredentialsCalls = append(m.SetCredentialsCalls, rec)
	fn := m.SetCredentialsFunc
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, req)
	}
	var gen int64
	if req != nil {
		gen = req.Generation
	}
	if gen == 0 {
		gen = m.Sequence()
	}
	return &client.SetCredentialsResult{Generation: gen, AuthRefresh: imageprovider.AuthRefresh_AUTH_REFRESH_NOT_NEEDED}, nil
}

// RecordedPrepareCalls returns a snapshot of recorded PrepareImage requests.
func (m *Client) RecordedPrepareCalls() []*client.PrepareRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*client.PrepareRequest, len(m.PrepareCalls))
	for i, req := range m.PrepareCalls {
		out[i] = clone(req)
	}
	return out
}

// RecordedReleaseCalls returns a snapshot of recorded ReleaseImage requests.
func (m *Client) RecordedReleaseCalls() []*client.ReleaseRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*client.ReleaseRequest, len(m.ReleaseCalls))
	for i, req := range m.ReleaseCalls {
		out[i] = clone(req)
	}
	return out
}

// RecordedReconcileCalls returns a snapshot of recorded ReconcileImages calls.
func (m *Client) RecordedReconcileCalls() []ReconcileCall {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]ReconcileCall, len(m.ReconcileCalls))
	for i, call := range m.ReconcileCalls {
		out[i] = ReconcileCall{HolderIDs: slices.Clone(call.HolderIDs), SnapshotSequence: call.SnapshotSequence}
	}
	return out
}

// RecordedSetCredentialsCalls returns a snapshot of recorded SetCredentials requests.
func (m *Client) RecordedSetCredentialsCalls() []*client.SetCredentialsRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]*client.SetCredentialsRequest, len(m.SetCredentialsCalls))
	for i, req := range m.SetCredentialsCalls {
		rec := clone(req)
		if rec != nil {
			rec.AuthConfig = clone(rec.AuthConfig)
		}
		out[i] = rec
	}
	return out
}

// clone returns a copy of *p, or nil.
func clone[T any](p *T) *T {
	if p == nil {
		return nil
	}
	c := *p
	return &c
}

// Close does nothing.
func (m *Client) Close() error {
	return nil
}
