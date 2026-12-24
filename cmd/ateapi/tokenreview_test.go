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
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"go.ate.dev/substrate/cmd/ateapi/internal/apiauthn"
	"go.opentelemetry.io/otel/metric/noop"
	authorizationv1 "k8s.io/api/authorization/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

// captureLogs sends the default logger's records to the returned function,
// which decodes them.
func captureLogs(t *testing.T) func() []map[string]any {
	t.Helper()
	var buf bytes.Buffer
	orig := slog.Default()
	t.Cleanup(func() { slog.SetDefault(orig) })
	slog.SetDefault(slog.New(slog.NewJSONHandler(&buf, nil)))
	return func() []map[string]any {
		var records []map[string]any
		dec := json.NewDecoder(&buf)
		for dec.More() {
			var r map[string]any
			if err := dec.Decode(&r); err != nil {
				t.Fatalf("decode log: %v", err)
			}
			records = append(records, r)
		}
		return records
	}
}

// fakeSSAR returns a clientset whose SelfSubjectAccessReviews answer allowed,
// or fail with err, and a pointer to the reviews it received.
func fakeSSAR(allowed bool, err error) (*fake.Clientset, *[]*authorizationv1.SelfSubjectAccessReview) {
	var reviews []*authorizationv1.SelfSubjectAccessReview
	client := fake.NewClientset()
	client.PrependReactor("create", "selfsubjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		review := action.(k8stesting.CreateAction).GetObject().(*authorizationv1.SelfSubjectAccessReview)
		reviews = append(reviews, review)
		if err != nil {
			return true, nil, err
		}
		out := review.DeepCopy()
		out.Status.Allowed = allowed
		if !allowed {
			out.Status.Reason = "no RBAC policy matched"
		}
		return true, out, nil
	})
	return client, &reviews
}

func TestCheckTokenReviewAccess(t *testing.T) {
	tests := []struct {
		name    string
		allowed bool
		err     error
		// wantError is a substring of the Error record, or empty for none.
		wantError string
	}{
		{name: "allowed", allowed: true},
		{name: "denied", wantError: "ate-api-server cannot create TokenReviews"},
		{name: "check failed", err: errors.New("connection refused"), wantError: "Cannot check whether ate-api-server can create TokenReviews"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := captureLogs(t)
			client, reviews := fakeSSAR(tt.allowed, tt.err)

			checkTokenReviewAccess(t.Context(), client.AuthorizationV1().SelfSubjectAccessReviews())

			if len(*reviews) != 1 {
				t.Fatalf("SelfSubjectAccessReviews = %d, want 1", len(*reviews))
			}
			want := authorizationv1.ResourceAttributes{Group: "authentication.k8s.io", Resource: "tokenreviews", Verb: "create"}
			if got := (*reviews)[0].Spec.ResourceAttributes; got == nil || *got != want {
				t.Errorf("ResourceAttributes = %+v, want %+v", got, want)
			}
			var errs []map[string]any
			for _, r := range logs() {
				if r["level"] == "ERROR" {
					errs = append(errs, r)
				}
			}
			if tt.wantError == "" {
				if len(errs) != 0 {
					t.Errorf("Error records = %v, want none", errs)
				}
				return
			}
			if len(errs) != 1 {
				t.Fatalf("Error records = %v, want 1", errs)
			}
			msg, _ := errs[0]["msg"].(string)
			for _, s := range []string{tt.wantError, "fail with Unavailable", tokenReviewRule} {
				if !strings.Contains(msg, s) {
					t.Errorf("Error record %q does not contain %q", msg, s)
				}
			}
		})
	}
}

func TestNewTokenReviewer(t *testing.T) {
	const clusterIssuer = "https://cluster.example"
	// {"iss":"https://cluster.example"}
	const token = "e30.eyJpc3MiOiJodHRwczovL2NsdXN0ZXIuZXhhbXBsZSJ9.c2ln"
	tests := []struct {
		name      string
		issuer    string
		wantLevel string
		wantMsg   string
		wantSSARs int
	}{
		{
			name:      "trusted issuer",
			issuer:    clusterIssuer,
			wantLevel: "INFO",
			wantMsg:   "Checking the cluster's ServiceAccount tokens with TokenReview",
			wantSSARs: 1,
		},
		{
			name:      "untrusted issuer",
			issuer:    "https://other.example",
			wantLevel: "WARN",
			wantMsg:   "No JWT provider has the cluster's issuer, so its ServiceAccount tokens are rejected as from an untrusted issuer",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "token")
			if err := os.WriteFile(path, []byte(token), 0o600); err != nil {
				t.Fatal(err)
			}
			logs := captureLogs(t)
			client, reviews := fakeSSAR(true, nil)
			providers := []apiauthn.JWTProvider{{Name: "kubernetes", Issuer: tt.issuer}}

			r, err := newTokenReviewer(t.Context(), &rest.Config{Host: "https://kubernetes.test", BearerTokenFile: path}, providers, noop.NewMeterProvider().Meter(""), client.AuthorizationV1().SelfSubjectAccessReviews())
			if err != nil || r == nil {
				t.Fatalf("newTokenReviewer() = %v, %v, want a TokenReviewer", r, err)
			}

			if len(*reviews) != tt.wantSSARs {
				t.Errorf("SelfSubjectAccessReviews = %d, want %d", len(*reviews), tt.wantSSARs)
			}
			records := logs()
			if len(records) != 1 {
				t.Fatalf("log records = %v, want 1", records)
			}
			if got := records[0]["level"]; got != tt.wantLevel {
				t.Errorf("level = %v, want %s", got, tt.wantLevel)
			}
			if got := records[0]["msg"]; got != tt.wantMsg {
				t.Errorf("msg = %q, want %q", got, tt.wantMsg)
			}
			if got := records[0]["issuer"]; got != clusterIssuer {
				t.Errorf("issuer = %v, want %s", got, clusterIssuer)
			}
		})
	}
}
