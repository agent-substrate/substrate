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

package resources

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/internal/apierror"
	"go.ate.dev/substrate/internal/nodepath"
	"go.ate.dev/substrate/internal/proto/ateworkerpb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/apimachinery/pkg/api/operation"
	"k8s.io/apimachinery/pkg/api/validate"
	"k8s.io/apimachinery/pkg/util/sets"
	"k8s.io/apimachinery/pkg/util/validation/field"
)

func TestToGRPCStatusError(t *testing.T) {
	err := ToGRPCStatusError(field.ErrorList{field.Required(field.NewPath("actor_name"), "")})
	if got := status.Code(err); got != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", got)
	}
	if !strings.Contains(status.Convert(err).Message(), "actor_name") {
		t.Errorf("message %q does not name the field", status.Convert(err).Message())
	}
}

func TestToAPIError(t *testing.T) {
	err := ToAPIError(field.ErrorList{field.Required(field.NewPath("actor_name"), "")})
	if got := apierror.Code(err); got != codes.InvalidArgument {
		t.Errorf("code = %v, want InvalidArgument", got)
	}
	if !strings.Contains(err.Error(), "actor_name") {
		t.Errorf("message %q does not name the field", err.Error())
	}
}

func TestToAPIErrorEmpty(t *testing.T) {
	for _, tc := range []struct {
		name string
		errs field.ErrorList
	}{
		{
			name: "nil",
			errs: nil,
		},
		{
			name: "empty",
			errs: field.ErrorList{},
		},
	} {
		if err := ToAPIError(tc.errs); err != nil {
			t.Errorf("%s: ToAPIError = %v, want nil", tc.name, err)
		}
	}
}

func TestDeepEqual(t *testing.T) {
	// Proto messages carry internal state that reflect.DeepEqual would
	// compare; proto.Equal compares only field values.
	a := &ateapi.ObjectRef{Atespace: "a", Name: "x"}
	b := &ateapi.ObjectRef{Atespace: "a", Name: "x"}
	_ = a.String() // populates a's internal state, not b's

	tests := []struct {
		name string
		got  bool
		want bool
	}{
		{name: "equal protos", got: DeepEqual(a, b), want: true},
		{name: "different protos", got: DeepEqual(a, &ateapi.ObjectRef{Atespace: "a", Name: "y"}), want: false},
		{name: "nil protos", got: DeepEqual[*ateapi.ObjectRef](nil, nil), want: true},
		{name: "equal non-protos", got: DeepEqual([]string{"a"}, []string{"a"}), want: true},
		{name: "different non-protos", got: DeepEqual(1, 2), want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.got != tt.want {
				t.Errorf("DeepEqual() = %v, want %v", tt.got, tt.want)
			}
		})
	}
}

func TestIsValidResourceName(t *testing.T) {
	tests := []struct {
		name  string
		value string
		valid bool
	}{
		{"valid lowercase", "my-actor-1", true},
		{"valid single char", "a", true},
		{"missing name", "", false},
		{"invalid uppercase", "My-Actor", false},
		{"invalid start hyphen", "-actor", false},
		{"valid start number", "1actor", true},
		{"invalid end hyphen", "actor-", false},
		{"invalid special chars", "actor@1", false},
		{"longest", strings.Repeat("a", maxResourceNameLength), true},
		{"invalid length", strings.Repeat("a", maxResourceNameLength+1), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := IsValidResourceName(tt.value); got != tt.valid {
				t.Errorf("IsValidResourceName(%q) = %v, want %v", tt.value, got, tt.valid)
			}
		})
	}
}

func TestValidateWorkerPodUID(t *testing.T) {
	tests := []struct {
		name    string
		uid     string
		wantErr bool
	}{
		{"uuid valid", "422938ba-8860-4983-a25d-d6bcb0a69d4e", false},
		{"separator", "a/b", true},
		{"traversal", "..", true},
		{"empty", "", true},
		{"uppercase", "Pod-UID", true},
		{"too long", strings.Repeat("a", 64), true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateWorkerPodUID(tt.uid); (err != nil) != tt.wantErr {
				t.Errorf("ValidateWorkerPodUID(%q) err = %v, wantErr %v", tt.uid, err, tt.wantErr)
			}
		})
	}
}

func TestValidateSnapshotLocation(t *testing.T) {
	tests := []struct {
		name     string
		location string
		wantErr  bool
	}{
		{"valid with trailing slash", "gs://bucket/actors/1234/snapshots/5678/", false},
		{"valid without path", "gs://bucket", false},
		{"valid root path", "gs://bucket/", false},
		// Scheme is storage-backend policy, not validated here.
		{"valid alternate scheme", "s3://bucket/path", false},
		{"valid without scheme", "//bucket/path", false},
		// Only path segments are restricted.
		{"dotted bucket", "gs://my.bucket/snaps", false},
		{"letters, digits, '_' and '-'", "gs://bucket/Team_A-1/snaps_v2", false},
		{"empty", "", true},
		{"missing bucket", "gs://", true},
		{"no scheme or bucket", "bucket/path", true},
		{"unparseable", "://bucket", true},
		// Appended object names must not be swallowed by URL components.
		{"query", "gs://bucket/path?x=1", true},
		{"empty query", "gs://bucket/path?", true},
		{"fragment", "gs://bucket/path#frag", true},
		{"userinfo", "gs://user@bucket/path", true},
		// Opaque form (no //) parses with an empty host, so it is rejected
		// on either the bucket or the opaque check.
		{"opaque", "gs:bucket/path", true},

		{"dot in a segment", "gs://bucket/snaps.v1", true},
		{"dot dot", "gs://bucket/team-a/../team-b", true},
		{"trailing dot dot", "gs://bucket/path/..", true},
		{"escaped dot dot", "gs://bucket/%2e%2e/path", true},
		{"dot", "gs://bucket/./path", true},
		{"triple dot", "gs://bucket/.../path", true},
		{"space padded dot dot", "gs://bucket/a/%20..%20/b", true},
		{"trailing space dot dot", "gs://bucket/a/..%20/b", true},
		{"empty segment", "gs://bucket/a//b", true},
		{"double root slash", "gs://bucket//", true},
		{"space", "gs://bucket/a%20b", true},
		{"no-break space", "gs://bucket/a%C2%A0b", true},
		{"non-ASCII letter", "gs://bucket/caf%C3%A9", true},
		{"escaped letter", "gs://bucket/%61bc", true},
		{"backslash", `gs://bucket/team-a\..\team-b`, true},
		{"escaped backslash", "gs://bucket/a%5Cb", true},

		// Every owner's objects are stored under <location>/atespaces/, so
		// a location must not contain that segment, or it could sit inside
		// an atespace's or an owner's prefix.
		{"under another actor's prefix", "gs://snaps/root/atespaces/team-a/actors/0b4e7c4e-2f3a-4d43-9a5e-0f6d1c2b3a4d", true},
		{"atespaces at the end", "gs://snaps/root/atespaces/", true},
		{"mixed-case atespaces", "gs://snaps/root/AteSpaces/team-a", true},
		{"upper-case atespaces", "gs://snaps/root/ATESPACES/team-a", true},
		{"escaped atespaces", "gs://snaps/root/%61tespaces/team-a", true},
		{"escaped separators", "gs://snaps/root%2Fatespaces%2Fteam-a", true},
		{"atespaces as part of a segment", "gs://snaps/root/my-atespaces/atespaces_old", false},

		// Too long to mint locally, which ValidateGCSLocationLength checks.
		{"long gs path", "gs://bucket/" + strings.Repeat("a", 333), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateSnapshotLocation(tt.location); (err != nil) != tt.wantErr {
				t.Errorf("ValidateSnapshotLocation(%q) err = %v, wantErr %v", tt.location, err, tt.wantErr)
			}
		})
	}

	// An empty segment gets its own message, not the allowlist's.
	const emptySegment = "gs://bucket/a//b"
	if err := ValidateSnapshotLocation(emptySegment); err == nil || !strings.Contains(err.Error(), "must not contain an empty path segment") {
		t.Errorf("ValidateSnapshotLocation(%q) err = %v, want an empty path segment error", emptySegment, err)
	}
}

func TestValidateGCSLocationLength(t *testing.T) {
	for _, tt := range []struct {
		name     string
		location string
		wantErr  bool
	}{
		{"longest gs path", "gs://bucket/" + strings.Repeat("a", 332), false},
		{"gs path one byte too long", "gs://bucket/" + strings.Repeat("a", 333), true},
		{"gs path too long with a trailing slash", "gs://bucket/" + strings.Repeat("a", 333) + "/", true},
		{"gs bucket alone too long", "gs://" + strings.Repeat("b", 340), true},
		{"upper-case GS path too long", "GS://bucket/" + strings.Repeat("a", 333), true},
		{"long s3 path", "s3://bucket/" + strings.Repeat("a", 333), false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := ValidateGCSLocationLength(tt.location); (err != nil) != tt.wantErr {
				t.Errorf("ValidateGCSLocationLength(%q) err = %v, wantErr %v", tt.location, err, tt.wantErr)
			}
		})
	}
}

func TestValidateIP(t *testing.T) {
	tests := []struct {
		name    string
		ip      string
		wantMsg string // empty means valid
	}{
		{"valid ipv4", "192.168.1.1", ""},
		{"valid ipv6", "2001:db8::1", ""},
		{"invalid format", "not-an-ip", "must be a valid IP address"},
		{"ipv4-mapped ipv6", "::ffff:192.168.1.1", "must not be an IPv4-mapped IPv6 address"},
		{"non-canonical ipv6", "2001:db8:0:0:0:0:0:1", "must be in canonical form"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := ValidateIP(tt.ip, field.NewPath("ip"))
			if tt.wantMsg == "" {
				if len(errs) > 0 {
					t.Fatalf("expected 0 errors, got %v", errs)
				}
			} else {
				if len(errs) == 0 {
					t.Fatalf("expected error matching %q, got 0", tt.wantMsg)
				}
				err := errs[0]
				got := err.Error()
				if matched, matchErr := regexp.MatchString(tt.wantMsg, got); matchErr != nil {
					t.Fatalf("failed to compile regex %q: %v", tt.wantMsg, matchErr)
				} else if !matched {
					t.Errorf("expected message matching %q, got %q", tt.wantMsg, got)
				}
			}
		})
	}
}

func TestValidateUUID(t *testing.T) {
	tests := []struct {
		name    string
		uuid    string
		wantMsg string // empty means valid
	}{
		{"valid", "123e4567-e89b-12d3-a456-426614174000", ""},
		{"too short", "123e4567", "must be a lowercase UUID"},
		{"too long", "123e4567-e89b-12d3-a456-4266141740001", "must be a lowercase UUID"},
		{"missing dashes", "123e4567e89b12d3a456426614174000", "must be a lowercase UUID"},
		{"uppercase hex", "123E4567-E89B-12D3-A456-426614174000", "must be a lowercase UUID"},
		{"invalid characters", "123e4567-e89b-12d3-a456-42661417400g", "must be a lowercase UUID"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := ValidateUUID(tt.uuid, field.NewPath("uuid"))
			if tt.wantMsg == "" {
				if len(errs) > 0 {
					t.Fatalf("expected 0 errors, got %v", errs)
				}
			} else {
				if len(errs) == 0 {
					t.Fatalf("expected error matching %q, got 0", tt.wantMsg)
				}
				err := errs[0]
				got := err.Error()
				if matched, matchErr := regexp.MatchString(tt.wantMsg, got); matchErr != nil {
					t.Fatalf("failed to compile regex %q: %v", tt.wantMsg, matchErr)
				} else if !matched {
					t.Errorf("expected message matching %q, got %q", tt.wantMsg, got)
				}
			}
		})
	}
}

func TestValidateSandboxClass(t *testing.T) {
	path := field.NewPath("sandbox_class")
	tests := []struct {
		name  string
		class string
		want  field.ErrorList
	}{
		{name: "gvisor", class: "gvisor"},
		{name: "microvm", class: "microvm"},
		{name: "empty left to tags", class: ""},
		{name: "unknown class", class: "kata", want: field.ErrorList{field.NotSupported[string](path, nil, nil)}},
		{name: "case-sensitive", class: "GVISOR", want: field.ErrorList{field.NotSupported[string](path, nil, nil)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field.ErrorMatcher{}.ByType().ByField().Test(t, tt.want, ValidateSandboxClass(path, tt.class))
		})
	}
}

func testActorDirs() *ateworkerpb.ActorDirs {
	return &ateworkerpb.ActorDirs{
		RootDir:                   "/node/actors/a",
		OciBundleDir:              "/node/actors/a/bundles",
		CheckpointDir:             "/node/actors/a/checkpoint-state",
		RestoreDir:                "/node/actors/a/restore-state",
		DurableDirVolumeMountsDir: "/node/actors/a/durable-dir",
		SystemInfoVolumeRootsDir:  "/node/actors/a/system-info",
		ExternalVolumeMountsDir:   "/node/actors/a/volumes",
		SandboxAssetsDir:          "/node/actors/a/sandbox-assets",
	}
}

func TestValidateSnapshotFidelity(t *testing.T) {
	volumes := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_VOLUMES
	rootfs := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_ROOTFS
	memory := ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_MEMORY
	all := []ateworkerpb.SnapshotFidelity{volumes, rootfs, memory}
	noRootfs := []ateworkerpb.SnapshotFidelity{volumes, memory}
	for _, tc := range []struct {
		name      string
		fidelity  ateworkerpb.SnapshotFidelity
		supported []ateworkerpb.SnapshotFidelity
		wantErr   bool
	}{
		{"volumes", volumes, all, false},
		{"memory", memory, all, false},
		{"rootfs where supported", rootfs, all, false},
		{"rootfs where unsupported", rootfs, noRootfs, true},
		{"unspecified", ateworkerpb.SnapshotFidelity_SNAPSHOT_FIDELITY_UNSPECIFIED, all, true},
		{"outside the enum", ateworkerpb.SnapshotFidelity(99), all, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateSnapshotFidelity(tc.fidelity, tc.supported, field.NewPath("fidelity"))
			if gotErr := len(errs) != 0; gotErr != tc.wantErr {
				t.Fatalf("ValidateSnapshotFidelity(%v) = %v, wantErr %t", tc.fidelity, errs, tc.wantErr)
			}
			for _, e := range errs {
				if e.Field != "fidelity" {
					t.Errorf("error names field %q, want %q", e.Field, "fidelity")
				}
			}
		})
	}
}

func TestValidateActorDirs(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs
		// wantField is the field the one expected error names; empty means valid.
		wantField string
	}{
		{"valid", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs { return actorDirs }, ""},
		// Presence is the tags' job: nil and empty are not this check's to report.
		{"nil", func(*ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs { return nil }, ""},
		{"missing dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.RestoreDir = ""
			return actorDirs
		}, ""},
		{"relative dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.OciBundleDir = "bundles"
			return actorDirs
		}, "actor_dirs.oci_bundle_dir"},
		{"unclean dir", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.CheckpointDir = "/node/actors/a/../b/checkpoint-state"
			return actorDirs
		}, "actor_dirs.checkpoint_dir"},
		{"relative root", func(actorDirs *ateworkerpb.ActorDirs) *ateworkerpb.ActorDirs {
			actorDirs.RootDir = "node/actors/a"
			return actorDirs
		}, "actor_dirs.root_dir"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateActorDirs(tc.mutate(testActorDirs()), field.NewPath("actor_dirs"))
			if tc.wantField == "" {
				if len(errs) != 0 {
					t.Fatalf("ValidateActorDirs() = %v, want no errors", errs)
				}
				return
			}
			if len(errs) != 1 || errs[0].Field != tc.wantField {
				t.Fatalf("ValidateActorDirs() = %v, want one error on %s", errs, tc.wantField)
			}
		})
	}
}

const testPinnedImage = "example.com/app@sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"

// stringRuleCase is one input to a single-string rule and whether it fails.
type stringRuleCase struct {
	name    string
	value   string
	wantErr bool
}

func runStringRule(t *testing.T, rule func(*field.Path, string) field.ErrorList, tests []stringRuleCase) {
	t.Helper()
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			errs := rule(field.NewPath("f"), tt.value)
			if (len(errs) > 0) != tt.wantErr {
				t.Errorf("value %q: errs = %v, wantErr %v", tt.value, errs, tt.wantErr)
			}
		})
	}
}

func TestValidateRuntimeAssetPath(t *testing.T) {
	// on macOS the temp dir is behind the /var symlink
	root, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	asset := filepath.Join(root, "runsc-abc")
	if err := os.WriteFile(asset, nil, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(root, "gvisor-abc"), 0o755); err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(root, "gvisor-abc", "runsc")
	if err := os.WriteFile(nested, nil, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "evil")
	if err := os.WriteFile(outside, nil, 0o755); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(root, "runsc-link")
	if err := os.Symlink(outside, link); err != nil {
		t.Fatal(err)
	}
	linkedDir := filepath.Join(root, "gvisor-link")
	if err := os.Symlink(filepath.Dir(outside), linkedDir); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name    string
		path    string
		wantErr bool
	}{
		{"asset", asset, false},
		{"release dir asset", nested, false},
		{"empty", "", true},
		{"relative", "runsc-abc", true},
		{"unclean", root + "/gvisor-abc/../runsc-abc", true},
		{"outside root", outside, true},
		{"root itself", root, true},
		{"directory", filepath.Join(root, "gvisor-abc"), true},
		{"sibling with root prefix", root + "-other/runsc", true},
		{"host binary", "/bin/sh", true},
		{"symlink out of root", link, true},
		{"symlinked directory", filepath.Join(linkedDir, "evil"), true},
		{"missing", filepath.Join(root, "runsc-missing"), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateRuntimeAssetPath(root, tc.path, field.NewPath("runsc_path"))
			if gotErr := len(errs) > 0; gotErr != tc.wantErr {
				t.Errorf("ValidateRuntimeAssetPath(%q) = %v, want error: %v", tc.path, errs, tc.wantErr)
			}
		})
	}
}

func TestValidatePinnedImage(t *testing.T) {
	runStringRule(t, ValidatePinnedImage, []stringRuleCase{
		{"empty is left to tags", "", false},
		{"pinned", testPinnedImage, false},
		{"tag only", "example.com/app:v1", true},
		{"malformed digest", "example.com/app@sha256:abc", true},
		{"malformed reference", "Example.com/App", true},
	})
}

func TestValidateMountPath(t *testing.T) {
	runStringRule(t, ValidateMountPath, []stringRuleCase{
		{"empty is left to tags", "", false},
		{"clean absolute", "/data/cache", false},
		{"relative", "data", true},
		{"root", "/", true},
		{"trailing slash", "/data/", true},
		{"double slash", "/data//x", true},
		{"colon", "/data:x", true},
		{"dot segment", "/data/./x", true},
		{"dot-dot segment", "/data/../x", true},
		{"control character", "/data\x01", true},
		{"dev", "/dev", true},
		{"devpts", "/dev/pts", true},
		{"proc", "/proc", true},
		{"sys", "/sys", true},
		{"under devpts", "/dev/pts/0", true},
		{"under proc", "/proc/foo", true},
		{"under sys", "/sys/fs/cgroup", true},
		{"under dev", "/dev/shm", false},
		{"proc prefix", "/procfs", false},
	})
}

func TestValidateProjectedPath(t *testing.T) {
	runStringRule(t, ValidateProjectedPath, []stringRuleCase{
		{"empty is left to tags", "", false},
		{"relative file", "identity/name", false},
		{"absolute", "/etc/name", true},
		{"escape", "../name", true},
	})
}

func TestValidateCapabilities(t *testing.T) {
	tests := []struct {
		name     string
		caps     []string
		drop     bool
		wantErrs int
	}{
		{"valid names", []string{"NET_BIND_SERVICE", "SYS_CHROOT"}, false, 0},
		{"add outside the allowlist", []string{"MKNOD", "SYS_ADMIN", "NET_RAW", "SYS_PTRACE", "DAC_READ_SEARCH"}, false, 5},
		{"drop outside the allowlist", []string{"MKNOD", "SYS_ADMIN"}, true, 0},
		{"CAP_ prefix in drop", []string{"CAP_NET_ADMIN"}, true, 1},
		{"every allowed name in add", sets.List(AllowedAddCapabilities), false, 0},
		{"ALL rejected for add", []string{"ALL"}, false, 1},
		{"ALL accepted for drop", []string{"ALL"}, true, 0},
		{"CAP_ prefix", []string{"CAP_NET_ADMIN"}, false, 1},
		{"lowercase", []string{"net_admin"}, false, 1},
		{"too long", []string{strings.Repeat("A", 64)}, false, 1},
		{"each bad entry reported", []string{"CAP_X", "ok", "CHOWN"}, false, 2},
		{"unknown name", []string{"NET_ADIMN"}, false, 1},
		{"unknown name in drop", []string{"NET_ADIMN"}, true, 1},
		{"every known name in drop", sets.List(linuxCapabilities), true, 0},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			validate := ValidateAddCapabilities
			if tt.drop {
				validate = ValidateDropCapabilities
			}
			if errs := validate(field.NewPath("caps"), tt.caps); len(errs) != tt.wantErrs {
				t.Errorf("errs = %v, want %d", errs, tt.wantErrs)
			}
		})
	}
}

func TestValidateNestedMountPaths(t *testing.T) {
	path := field.NewPath("volume_mounts")
	tests := []struct {
		name  string
		paths []string
		want  field.ErrorList
	}{
		{name: "siblings", paths: []string{"/a", "/b", "/ab"}},
		{name: "identical paths are left to the list key", paths: []string{"/a", "/a"}},
		{name: "empty paths are skipped", paths: []string{"", "/a"}},
		{
			name:  "nested under an earlier mount",
			paths: []string{"/a", "/a/b"},
			want:  field.ErrorList{field.Invalid(path.Index(1).Child("mount_path"), nil, "")},
		},
		{
			name:  "nested over an earlier mount",
			paths: []string{"/a/b", "/a"},
			want:  field.ErrorList{field.Invalid(path.Index(1).Child("mount_path"), nil, "")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field.ErrorMatcher{}.ByType().ByField().Test(t, tt.want, ValidateNestedMountPaths(path, tt.paths))
		})
	}
}

// TestValidateNestedMountPathsAt pins that each finding lands on the field
// the caller maps its index to, which is how a caller spanning several lists
// points at the right one.
func TestValidateNestedMountPathsAt(t *testing.T) {
	fields := []*field.Path{
		field.NewPath("external_volume_mounts").Index(0).Child("mount_path"),
		field.NewPath("image_volume_mounts").Index(0).Child("mount_path"),
		field.NewPath("image_volume_mounts").Index(1).Child("mount_path"),
	}
	got := ValidateNestedMountPathsAt([]string{"/a", "/b", "/a/c"}, func(i int) *field.Path { return fields[i] })
	want := field.ErrorList{field.Invalid(fields[2], nil, "")}
	field.ErrorMatcher{}.ByType().ByField().Test(t, want, got)
}

func TestValidateCSIMap(t *testing.T) {
	path := field.NewPath("publish_context")
	many := make(map[string]string, 100)
	for i := range 100 {
		many[fmt.Sprintf("key-%03d", i)] = "v"
	}
	tests := []struct {
		name string
		m    map[string]string
		want field.ErrorList
	}{
		{name: "nil"},
		{name: "one long value", m: map[string]string{"token": strings.Repeat("x", 4000)}},
		{name: "many small entries", m: many},
		{name: "over the CSI spec limit, within the headroom", m: map[string]string{"k": strings.Repeat("x", 8*1024)}},
		{name: "exactly the bound", m: map[string]string{"k": strings.Repeat("x", 40*1024-1)}},
		{name: "one byte over", m: map[string]string{"k": strings.Repeat("x", 40*1024)}, want: field.ErrorList{field.TooLong(path, nil, 40*1024)}},
		{name: "over across entries", m: map[string]string{"a": strings.Repeat("x", 20*1024), "b": strings.Repeat("y", 20*1024)}, want: field.ErrorList{field.TooLong(path, nil, 40*1024)}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field.ErrorMatcher{}.ByType().ByField().Test(t, tt.want, ValidateCSIMap(path, tt.m))
		})
	}
}

func TestValidateCSIParameters(t *testing.T) {
	path := field.NewPath("parameters")
	tests := []struct {
		name string
		m    map[string]string
		want field.ErrorList
	}{
		{name: "nil"},
		{name: "valid", m: map[string]string{"server": "nfs.local", "share": "/"}},
		{name: "exactly 4096 bytes", m: map[string]string{"k": strings.Repeat("v", 4095)}},
		{name: "4097 bytes", m: map[string]string{"k": strings.Repeat("v", 4096)}, want: field.ErrorList{field.TooLong(path, nil, 4096)}},
		{name: "NUL byte in key", m: map[string]string{"a\x00b": "v"}, want: field.ErrorList{field.Invalid(path.Key("a\x00b"), nil, "")}},
		{name: "NUL byte in value", m: map[string]string{"k": "v\x00x"}, want: field.ErrorList{field.Invalid(path.Key("k"), nil, "")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field.ErrorMatcher{}.ByType().ByField().Test(t, tt.want, ValidateCSIParameters(path, tt.m))
		})
	}
}

func TestValidateMountOptions(t *testing.T) {
	path := field.NewPath("mount_options")
	tests := []struct {
		name    string
		options []string
		want    field.ErrorList
	}{
		{name: "nil"},
		{name: "valid", options: []string{"nfsvers=4.1", "noatime"}},
		{name: "exactly 4096 bytes", options: slices.Repeat([]string{strings.Repeat("a", 256)}, 16)},
		{name: "4097 bytes", options: append(slices.Repeat([]string{strings.Repeat("a", 256)}, 16), "x"), want: field.ErrorList{field.TooLong(path, nil, 4096)}},
		{name: "leading whitespace", options: []string{" ro"}, want: field.ErrorList{field.Invalid(path.Index(0), nil, "")}},
		{name: "trailing whitespace", options: []string{"ro "}, want: field.ErrorList{field.Invalid(path.Index(0), nil, "")}},
		{name: "NUL byte", options: []string{"ro\x00"}, want: field.ErrorList{field.Invalid(path.Index(0), nil, "")}},
		{name: "newline control char", options: []string{"ro\nnoatime"}, want: field.ErrorList{field.Invalid(path.Index(0), nil, "")}},
		{name: "DEL control char", options: []string{"ro\x7f"}, want: field.ErrorList{field.Invalid(path.Index(0), nil, "")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			field.ErrorMatcher{}.ByType().ByField().Test(t, tt.want, ValidateMountOptions(path, tt.options))
		})
	}
}

func TestValidateHostPort(t *testing.T) {
	runStringRule(t, ValidateHostPort, []stringRuleCase{
		{name: "empty is left to presence tags", value: ""},
		{name: "dns name", value: "atenet-egress.ate-system.svc:443"},
		{name: "fully qualified dns name", value: "atenet-egress.ate-system.svc.cluster.local.:443"},
		{name: "ipv4", value: "10.0.0.1:8080"},
		{name: "ipv6", value: "[fd00::1]:443"},
		{name: "missing port", value: "atenet-egress.ate-system.svc", wantErr: true},
		{name: "empty host", value: ":443", wantErr: true},
		{name: "bare dot host", value: ".:443", wantErr: true},
		{name: "uppercase host", value: "Egress.Example:443", wantErr: true},
		{name: "host with a path", value: "egress/../x:443", wantErr: true},
		{name: "port zero", value: "egress.example:0", wantErr: true},
		{name: "port too large", value: "egress.example:65536", wantErr: true},
		{name: "named port", value: "egress.example:https", wantErr: true},
		{name: "unbracketed ipv6", value: "fd00::1:443", wantErr: true},
	})
}

func TestValidateSandboxAssetsDir(t *testing.T) {
	orig := nodepath.ActorsDir
	nodepath.ActorsDir = "/node/actors"
	t.Cleanup(func() { nodepath.ActorsDir = orig })
	for _, tc := range []struct {
		name     string
		actorUID string
		dir      string
		wantErr  bool
	}{
		{"the actor's own dir", "actor-a", "/node/actors/actor-a/sandbox-assets", false},
		{"another actor's dir", "actor-a", "/node/actors/actor-b/sandbox-assets", true},
		{"a dir elsewhere", "actor-a", "/usr/bin", true},
		{"the root", "actor-a", "/", true},
		{"a traversing uid", "../etc", "/node/etc/sandbox-assets", true},
		{"an empty uid", "", "/node/actors/sandbox-assets", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			errs := ValidateSandboxAssetsDir(tc.actorUID, tc.dir, field.NewPath("actor_dirs", "sandbox_assets_dir"))
			if (len(errs) > 0) != tc.wantErr {
				t.Errorf("ValidateSandboxAssetsDir(%q, %q) = %v, wantErr %v", tc.actorUID, tc.dir, errs, tc.wantErr)
			}
		})
	}
}

// A duplicate entry error carries the whole entry as its bad value, and the
// error text renders it as JSON. The error is logged as a string, past the
// logging handler's proto redaction, so a debug_redact field in the entry must
// be masked before the text is built.
func TestValidationErrorsRedactDebugRedactFields(t *testing.T) {
	const secret = "sk-do-not-log"
	env := []*ateapi.EnvVar{
		{Name: "API_KEY", Value: secret},
		{Name: "API_KEY", Value: secret},
	}
	errs := validate.PtrSliceUnique(context.Background(), operation.Operation{Type: operation.Create},
		field.NewPath("env"), env, nil,
		func(a, b *ateapi.EnvVar) bool { return a.Name == b.Name })
	if len(errs) == 0 {
		t.Fatal("PtrSliceUnique found no duplicate")
	}

	// A nil entry renders by panicking, so it is dropped and the rest of the
	// list still reaches the message.
	withNil := append(field.ErrorList{nil}, errs...)
	for name, toErr := range map[string]func(field.ErrorList) error{
		"ToAPIError":        ToAPIError,
		"ToGRPCStatusError": ToGRPCStatusError,
		"ToInternalError":   ToInternalError,
	} {
		for _, list := range []field.ErrorList{errs, withNil} {
			msg := toErr(list).Error()
			if strings.Contains(msg, secret) {
				t.Errorf("%s: message %q contains the env value", name, msg)
			}
			if !strings.Contains(msg, "API_KEY") {
				t.Errorf("%s: message %q does not name the duplicate", name, msg)
			}
		}
		if msg := toErr(field.ErrorList{nil}).Error(); !strings.Contains(msg, "validation failed") {
			t.Errorf("%s: message for a nil-only list = %q", name, msg)
		}
	}
	if got := errs[0].BadValue.(*ateapi.EnvVar).GetValue(); got != secret {
		t.Errorf("caller's error list was modified: value = %q", got)
	}
}
