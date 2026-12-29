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

package egress

import (
	"context"
	"testing"
)

// Missing TLS material is an error, never a silent plaintext downgrade; going
// without TLS takes the explicit Insecure opt-in.
func TestDialProviderRequiresTLSMaterial(t *testing.T) {
	if _, err := DialProvider(context.Background(), ProviderDialConfig{Address: "provider:50051"}); err == nil {
		t.Fatal("DialProvider() error = nil, want an error when the CA and client credential bundle are missing")
	}

	// grpc.NewClient is lazy, so the opt-in path needs no listening server.
	conn, err := DialProvider(context.Background(), ProviderDialConfig{Address: "provider:50051", Insecure: true})
	if err != nil {
		t.Fatalf("DialProvider(Insecure) error = %v, want the explicit opt-in to dial", err)
	}
	conn.Close()
}

// A resolved credential becomes part of an HTTP header, so trailing CR/LF is
// trimmed and any other control character denies the request instead of going
// out as an invalid header value.
func TestSanitizeSecret(t *testing.T) {
	for _, tc := range []struct {
		name    string
		in      string
		want    string
		wantErr bool
	}{
		{name: "plain secret", in: "s3cr3t", want: "s3cr3t"},
		{name: "trailing newline trimmed", in: "s3cr3t\n", want: "s3cr3t"},
		{name: "trailing CRLF trimmed", in: "s3cr3t\r\n", want: "s3cr3t"},
		{name: "high bytes kept", in: "s3cr3t\x80\xff", want: "s3cr3t\x80\xff"},
		{name: "empty", in: "", wantErr: true},
		{name: "only a newline", in: "\n", wantErr: true},
		{name: "only CRLF", in: "\r\n", wantErr: true},
		{name: "embedded newline", in: "s3cr3t\nX-Injected: 1", wantErr: true},
		{name: "embedded tab", in: "s3cr3t\t", wantErr: true},
		{name: "embedded DEL", in: "s3cr3t\x7f", wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := sanitizeSecret([]byte(tc.in))
			if (err != nil) != tc.wantErr {
				t.Fatalf("sanitizeSecret(%q) error = %v, wantErr %t", tc.in, err, tc.wantErr)
			}
			if !tc.wantErr && string(got) != tc.want {
				t.Errorf("sanitizeSecret(%q) = %q, want %q", tc.in, got, tc.want)
			}
		})
	}
}

func TestProviderName(t *testing.T) {
	for _, tc := range []struct {
		in, want string
		wantErr  bool
	}{
		{in: "", want: ""},
		{in: "k8s.io", want: "k8s.io"},
		{in: "ate-secret://k8s.io", wantErr: true},
		{in: "k8s.io/default", wantErr: true},
		{in: "k8s.io?x=1", wantErr: true},
	} {
		got, err := ProviderName(tc.in)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("ProviderName(%q) = %q, %v; want %q, error %t", tc.in, got, err, tc.want, tc.wantErr)
		}
	}
}
