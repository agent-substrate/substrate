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

package plugin

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"runtime"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"go.ate.dev/substrate/internal/imageprovider/client"
)

// ChainInfo holds the OCI ChainID of a layer and of its parent.
type ChainInfo struct {
	ChainID       string
	ParentChainID string
}

// ComputeChainIDs computes the OCI ChainIDs for an ordered slice of layer
// DiffIDs.
func ComputeChainIDs(diffIDs []string) []ChainInfo {
	res := make([]ChainInfo, len(diffIDs))
	parent := ""
	for i, diff := range diffIDs {
		current := diff
		if parent != "" {
			h := sha256.Sum256([]byte(parent + " " + diff))
			current = "sha256:" + hex.EncodeToString(h[:])
		}
		res[i] = ChainInfo{
			ChainID:       current,
			ParentChainID: parent,
		}
		parent = current
	}
	return res
}

// SanitizePathKey turns an OCI image reference into a fixed-length directory
// name. A client passes the rootfs path under it to overlayfs as a lowerdir+
// value, which the kernel caps at 256 bytes, so the name must not grow with
// the reference.
func SanitizePathKey(ref string) string {
	sum := sha256.Sum256([]byte(ref))
	return hex.EncodeToString(sum[:16])
}

// CanonicalImageRef returns the normalized reference for imageRef. When digest
// is non-empty, it returns <repo>@<digest>, taking precedence over any digest
// on imageRef so an index-pinned reference shares the same key as a tag
// resolved to the same platform manifest. When digest is empty, it keeps any
// digest on imageRef (dropping any tag), normalizes tag-only references via
// name.Reference.Name, or returns imageRef unchanged if parsing fails.
func CanonicalImageRef(imageRef, digest string) string {
	ref, err := name.ParseReference(imageRef)
	if err != nil {
		return imageRef
	}
	if digest != "" {
		return ref.Context().Name() + "@" + digest
	}
	if d, ok := ref.(name.Digest); ok {
		return d.Context().Name() + "@" + d.DigestStr()
	}
	return ref.Name()
}

// RemoteOptions returns go-containerregistry remote options that authenticate
// with authConfig when non-nil (using authn.Anonymous if authConfig has no
// credentials, without falling back to keychain), else with keychain when
// non-nil, and anonymously when both are nil.
func RemoteOptions(ctx context.Context, keychain authn.Keychain, authConfig *client.AuthConfig) []remote.Option {
	opts := []remote.Option{
		remote.WithContext(ctx),
		remote.WithPlatform(v1.Platform{OS: runtime.GOOS, Architecture: runtime.GOARCH}),
	}
	if authConfig != nil {
		if auth := authenticator(authConfig); auth != nil {
			return append(opts, remote.WithAuth(auth))
		}
		return append(opts, remote.WithAuth(authn.Anonymous))
	}
	if keychain != nil {
		return append(opts, remote.WithAuthFromKeychain(keychain))
	}
	return append(opts, remote.WithAuth(authn.Anonymous))
}

// authenticator returns c as an authenticator, or nil if c has no
// credentials. go-containerregistry exchanges an identity token for a
// registry token itself.
func authenticator(c *client.AuthConfig) authn.Authenticator {
	if c.Empty() {
		return nil
	}
	return authn.FromConfig(authn.AuthConfig{
		Username:      c.Username,
		Password:      c.Password,
		Auth:          c.Auth,
		IdentityToken: c.IdentityToken,
		RegistryToken: c.RegistryToken,
	})
}
