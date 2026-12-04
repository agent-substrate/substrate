//  Copyright 2026 The Agent Substrate Authors
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

package main

import (
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"go.ate.dev/substrate/internal/proto/ateletpb"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/testing/protocmp"
)

func TestResolveActorEnv(t *testing.T) {
	defaultPath := "PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

	tests := []struct {
		name        string
		image       *v1.Config
		templateEnv []string
		want        []string
	}{
		{
			name:        "template overrides image by key",
			image:       &v1.Config{Env: []string{"FOO=image"}},
			templateEnv: []string{"FOO=template"},
			want:        []string{"FOO=template", defaultPath},
		},
		{
			name:        "default PATH applies when neither sets it",
			image:       &v1.Config{Env: []string{"FOO=image"}},
			templateEnv: []string{"BAR=template"},
			want:        []string{"BAR=template", "FOO=image", defaultPath},
		},
		{
			name:  "image PATH overrides default",
			image: &v1.Config{Env: []string{"PATH=/image/bin"}},
			want:  []string{"PATH=/image/bin"},
		},
		{
			name:        "template PATH overrides default",
			image:       &v1.Config{},
			templateEnv: []string{"PATH=/template/bin"},
			want:        []string{"PATH=/template/bin"},
		},
		{
			name:  "blank and keyless entries are dropped",
			image: &v1.Config{Env: []string{"", "=novalue"}},
			want:  []string{defaultPath},
		},
		{
			name:        "nil image config uses template env and default PATH",
			image:       nil,
			templateEnv: []string{"FOO=template"},
			want:        []string{"FOO=template", defaultPath},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := resolveActorEnv(tc.image, tc.templateEnv)
			if !slices.Equal(got, tc.want) {
				t.Errorf("resolveActorEnv(%v, %v) =\n  %v\nwant:\n  %v", tc.image, tc.templateEnv, got, tc.want)
			}
		})
	}
}

func TestResolveProcessArgs(t *testing.T) {
	cfg := func(entrypoint, cmd []string) *v1.Config {
		return &v1.Config{Entrypoint: entrypoint, Cmd: cmd}
	}

	tests := []struct {
		name    string
		image   *v1.Config
		command []string
		args    []string
		want    []string
		wantErr bool
	}{
		{
			name:  "image ENTRYPOINT+CMD used when neither is overridden",
			image: cfg([]string{"/app"}, []string{"--serve"}),
			want:  []string{"/app", "--serve"},
		},
		{
			name:  "args override CMD, image ENTRYPOINT kept",
			image: cfg([]string{"/init", "/wrapper.sh"}, nil),
			args:  []string{"serve"},
			want:  []string{"/init", "/wrapper.sh", "serve"},
		},
		{
			name:    "command overrides both ENTRYPOINT and CMD",
			image:   cfg([]string{"/app"}, []string{"--serve"}),
			command: []string{"/other"},
			want:    []string{"/other"},
		},
		{
			name:    "command and args override both",
			image:   cfg([]string{"/app"}, []string{"--serve"}),
			command: []string{"/other"},
			args:    []string{"--flag"},
			want:    []string{"/other", "--flag"},
		},
		{
			name:  "image ENTRYPOINT only, no CMD",
			image: cfg([]string{"/ko-app/counter"}, nil),
			want:  []string{"/ko-app/counter"},
		},
		{
			name:    "no image config, command supplies argv",
			image:   nil,
			command: []string{"/pause"},
			want:    []string{"/pause"},
		},
		{
			name:    "empty argv is an error",
			image:   cfg(nil, nil),
			wantErr: true,
		},
		{
			name:    "nil image and no overrides is an error",
			image:   nil,
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := resolveProcessArgs(tc.image, tc.command, tc.args)
			if (err != nil) != tc.wantErr {
				t.Fatalf("resolveProcessArgs(%v, %v, %v) err = %v, wantErr %v", tc.image, tc.command, tc.args, err, tc.wantErr)
			}
			if err != nil {
				return
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("resolveProcessArgs(%v, %v, %v) = %v, want %v", tc.image, tc.command, tc.args, got, tc.want)
			}
		})
	}
}

// wantDefaultCapabilities is the set a container gets when it asks for no
// adjustment. It is spelled out rather than derived from defaultCapabilities so
// that widening or narrowing the default is a deliberate test change.
var wantDefaultCapabilities = []string{
	"CAP_AUDIT_WRITE",
	"CAP_KILL",
	"CAP_NET_BIND_SERVICE",
}

func withoutCaps(in []string, drop ...string) []string {
	out := slices.Clone(in)
	for _, d := range drop {
		out = slices.DeleteFunc(out, func(c string) bool { return c == d })
	}
	return out
}

func withCaps(in []string, add ...string) []string {
	out := append(slices.Clone(in), add...)
	slices.Sort(out)
	return out
}

func TestResolveUser(t *testing.T) {
	const passwd = "root:x:0:0:root:/root:/bin/sh\n" +
		"jovyan:x:1000:100::/home/jovyan:/bin/bash\n" +
		"nonroot:x:65532:65532::/home/nonroot:/sbin/nologin\n"
	const group = "root:x:0:\n" +
		"users:x:100:\n" +
		"nonroot:x:65532:\n" +
		"video:x:44:nonroot,jovyan\n" +
		"audio:x:29:nonroot\n"
	tests := []struct {
		name            string
		user            string
		securityContext *ateletpb.SecurityContext
		passwd, group   string // empty: the image lacks the file
		want            *ateworkerpb.ProcessUser
		wantErr         bool
	}{
		{name: "no USER is root, reported as nil", user: "", passwd: passwd, group: group, want: nil},
		{name: "bare uid, no passwd", user: "1000", want: &ateworkerpb.ProcessUser{Uid: 1000}},
		{name: "bare uid takes its login group and memberships", user: "1000", passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 100, AdditionalGids: []uint32{44}}},
		{name: "bare uid without a passwd entry", user: "1001", passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1001}},
		{name: "uid:gid passes through", user: "1000:2000", passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 2000}},
		{name: "named user", user: "nonroot", passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 65532, Gid: 65532, AdditionalGids: []uint32{44, 29}}},
		{name: "named user and group", user: "jovyan:video", passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 44}},
		{name: "named user missing from passwd", user: "nobody", passwd: passwd, wantErr: true},
		{name: "named group missing from group", user: "1000:staff", passwd: passwd, group: group, wantErr: true},
		{name: "above int32", user: "2147483648", wantErr: true},
		{name: "third field", user: "1000:1000:1", wantErr: true},
		{name: "run_as_user replaces the USER and its group", user: "jovyan:video", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(65532)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 65532, Gid: 65532, AdditionalGids: []uint32{44, 29}}},
		{name: "run_as_user without a passwd entry gets gid 0", user: "nonroot", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(1001)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1001}},
		{name: "run_as_user 0 is root", user: "nonroot", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(0)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{}},
		{name: "run_as_group replaces only the group and keeps memberships", user: "nonroot", securityContext: &ateletpb.SecurityContext{RunAsGroup: proto.Int32(3000)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 65532, Gid: 3000, AdditionalGids: []uint32{44, 29}}},
		{name: "run_as_group keeps a malformed USER an error", user: "1000:2000:3000", securityContext: &ateletpb.SecurityContext{RunAsGroup: proto.Int32(3000)}, wantErr: true},
		{name: "run_as_group without a USER keeps uid 0", user: "", securityContext: &ateletpb.SecurityContext{RunAsGroup: proto.Int32(3000)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Gid: 3000}},
		{name: "run_as_user and run_as_group keep the uid's memberships", user: "", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(1000), RunAsGroup: proto.Int32(3000)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 3000, AdditionalGids: []uint32{44}}},
		{name: "run_as_group replaces the group of a user:group USER and keeps memberships", user: "jovyan:video", securityContext: &ateletpb.SecurityContext{RunAsGroup: proto.Int32(3000)}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 1000, Gid: 3000, AdditionalGids: []uint32{44}}},
		{name: "supplemental_groups are added once", user: "nonroot", securityContext: &ateletpb.SecurityContext{SupplementalGroups: []int32{29, 65532, 5000}}, passwd: passwd, group: group, want: &ateworkerpb.ProcessUser{Uid: 65532, Gid: 65532, AdditionalGids: []uint32{44, 29, 5000}}},
		{name: "supplemental_groups without a USER", user: "", securityContext: &ateletpb.SecurityContext{SupplementalGroups: []int32{5000}}, want: &ateworkerpb.ProcessUser{AdditionalGids: []uint32{5000}}},
		{name: "run_as_non_root rejects no USER", user: "", securityContext: &ateletpb.SecurityContext{RunAsNonRoot: true}, wantErr: true},
		{name: "run_as_non_root rejects a USER that resolves to root", user: "root", securityContext: &ateletpb.SecurityContext{RunAsNonRoot: true}, passwd: passwd, group: group, wantErr: true},
		{name: "run_as_non_root rejects run_as_user 0", user: "nonroot", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(0), RunAsNonRoot: true}, passwd: passwd, group: group, wantErr: true},
		{name: "run_as_non_root accepts run_as_user over no USER", user: "", securityContext: &ateletpb.SecurityContext{RunAsUser: proto.Int32(1000), RunAsNonRoot: true}, want: &ateworkerpb.ProcessUser{Uid: 1000}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var passwdR, groupR io.Reader
			if tc.passwd != "" {
				passwdR = strings.NewReader(tc.passwd)
			}
			if tc.group != "" {
				groupR = strings.NewReader(tc.group)
			}
			got, err := resolveUser(tc.user, tc.securityContext, passwdR, groupR)
			if (err != nil) != tc.wantErr {
				t.Fatalf("resolveUser(%q) = %v, %v; wantErr %v", tc.user, got, err, tc.wantErr)
			}
			if diff := cmp.Diff(tc.want, got, protocmp.Transform()); err == nil && diff != "" {
				t.Errorf("resolveUser(%q) mismatch (-want +got):\n%s", tc.user, diff)
			}
		})
	}
}

func TestResolveCwd(t *testing.T) {
	for _, tc := range []struct {
		image   *v1.Config
		want    string
		wantErr bool
	}{
		{image: nil, want: "/"},
		{image: &v1.Config{}, want: "/"},
		{image: &v1.Config{WorkingDir: "/home/jovyan"}, want: "/home/jovyan"},
		{image: &v1.Config{WorkingDir: "/app/"}, want: "/app"},
		{image: &v1.Config{WorkingDir: "app"}, wantErr: true},
	} {
		got, err := resolveCwd(tc.image)
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("resolveCwd(%+v) = %q, %v; want %q, wantErr %v", tc.image, got, err, tc.want, tc.wantErr)
		}
	}
}

func TestResolveCapabilities(t *testing.T) {
	tests := []struct {
		name string
		caps *ateletpb.Capabilities
		want []string
	}{{
		name: "unset keeps the default set",
		caps: nil,
		want: wantDefaultCapabilities,
	}, {
		name: "empty keeps the default set",
		caps: &ateletpb.Capabilities{},
		want: wantDefaultCapabilities,
	}, {
		name: "drop removes from the default set",
		caps: &ateletpb.Capabilities{Drop: []string{"NET_BIND_SERVICE", "AUDIT_WRITE"}},
		want: withoutCaps(wantDefaultCapabilities, "CAP_NET_BIND_SERVICE", "CAP_AUDIT_WRITE"),
	}, {
		name: "add grants on top of the default set",
		caps: &ateletpb.Capabilities{Add: []string{"SYS_CHROOT"}},
		want: withCaps(wantDefaultCapabilities, "CAP_SYS_CHROOT"),
	}, {
		name: "drop ALL clears the default set",
		caps: &ateletpb.Capabilities{Drop: []string{"ALL"}},
		want: nil,
	}, {
		name: "drop ALL with add gives an exact set",
		caps: &ateletpb.Capabilities{Drop: []string{"ALL"}, Add: []string{"SETUID", "CHOWN"}},
		want: []string{"CAP_CHOWN", "CAP_SETUID"},
	}, {
		// Drop applies first, so naming a capability in both grants it.
		name: "add wins over drop",
		caps: &ateletpb.Capabilities{Drop: []string{"KILL"}, Add: []string{"KILL"}},
		want: wantDefaultCapabilities,
	}, {
		name: "adding a default capability does not duplicate it",
		caps: &ateletpb.Capabilities{Add: []string{"KILL"}},
		want: wantDefaultCapabilities,
	}, {
		name: "dropping a capability outside the default set is a no-op",
		caps: &ateletpb.Capabilities{Drop: []string{"SYS_ADMIN"}},
		want: wantDefaultCapabilities,
	}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := resolveCapabilities(tt.caps)
			if !slices.Equal(got, tt.want) {
				t.Errorf("resolveCapabilities() = %v, want %v", got, tt.want)
			}
		})
	}
}
