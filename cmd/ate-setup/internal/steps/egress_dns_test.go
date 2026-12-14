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

package steps

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/types/known/durationpb"
	k8syaml "k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/yaml"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/kustomize"
)

// TestEgressDNSCacheSettings requires ALL, dns_min_refresh_rate,
// dns_failure_refresh_rate, and the resolved address filter on every dynamic
// forward proxy DNS cache in the install tree, so a new egress manifest is
// checked the day it is added rather than the day it is installed.
// atenet-egress.yaml says why.
func TestEgressDNSCacheSettings(t *testing.T) {
	for _, path := range manifestPaths(t) {
		caches := dnsCacheConfigs(t, path)
		if len(caches) == 0 {
			continue
		}
		t.Run(filepath.Base(path), func(t *testing.T) {
			requireDNSCacheSettings(t, caches)
		})
	}
}

// TestRenderedOverlaysDNSCacheSettings repeats the check against the output of
// every overlay, because a manifest is not what gets applied: a patch or a
// configMapGenerator can put back a pin that no file in the tree contains.
func TestRenderedOverlaysDNSCacheSettings(t *testing.T) {
	for _, dir := range overlayDirs(t) {
		t.Run(filepath.Base(dir), func(t *testing.T) {
			rendered, err := kustomize.Build(dir)
			if err != nil {
				t.Fatalf("rendering %s: %v", dir, err)
			}
			requireDNSCacheSettings(t, dnsCacheConfigsIn(t, dir, bytes.NewReader(rendered)))
		})
	}
}

// TestEgressManifestsCarryDNSCaches pins the cache count of the envoy egress
// manifest the installer selects, so a walk that quietly stopped matching
// fails here instead of passing TestEgressDNSCacheSettings vacuously.
func TestEgressManifestsCarryDNSCaches(t *testing.T) {
	const want = 8
	env := &Env{Cfg: &config.Config{Root: repoRoot(t)}}
	path := env.atenetEgressManifestPath()
	if got := len(dnsCacheConfigs(t, path)); got != want {
		t.Errorf("%s has %d dns_cache_config blocks, want %d", path, got, want)
	}
}

// TestOverlayDiscoveryCoversTheInstaller keeps the discovery in overlayDirs
// honest: a renamed or unparseable kustomization would drop an overlay from
// the rendered check silently, leaving it to pass over an empty set.
func TestOverlayDiscoveryCoversTheInstaller(t *testing.T) {
	root := repoRoot(t)
	discovered := overlayDirs(t)

	want := []string{
		filepath.Join(root, installDir, "agentgateway-egress"),
		filepath.Join(root, installDir, "agentgateway-router"),
	}
	for _, kind := range []bool{false, true} {
		for _, router := range []string{config.RouterEnvoy, config.RouterAgentgateway} {
			if overlay := SystemOverlay(&config.Config{Kind: kind, Router: router}); overlay != "" {
				want = append(want, filepath.Join(root, overlay))
			}
		}
	}

	for _, dir := range want {
		if !slices.Contains(discovered, dir) {
			t.Errorf("the installer renders %s, but overlay discovery did not find it", dir)
		}
	}
}

func requireDNSCacheSettings(t *testing.T, caches []map[string]any) {
	t.Helper()
	// A sample of the denied ranges: loopback, link-local, NAT64 well-known
	// prefix forms, and GCE/GKE IPv6 metadata addresses.
	mustDeny := []netip.Prefix{
		netip.MustParsePrefix("127.0.0.0/8"),
		netip.MustParsePrefix("169.254.0.0/16"),
		netip.MustParsePrefix("::1/128"),
		netip.MustParsePrefix("fe80::/10"),
		netip.MustParsePrefix("64:ff9b::0.0.0.0/104"),
		netip.MustParsePrefix("64:ff9b::127.0.0.0/104"),
		netip.MustParsePrefix("64:ff9b::169.254.0.0/112"),
		netip.MustParsePrefix("fd20:ce::254/128"),
		netip.MustParsePrefix("fd20:ce::252/128"),
	}
	for _, cache := range caches {
		if got := cache["dns_lookup_family"]; got != "ALL" {
			t.Errorf("dns_cache_config %v: dns_lookup_family = %v, want ALL", cache["name"], got)
		}
		requireDNSFailureRefreshRate(t, cache)
		var denied []netip.Prefix
		filter, _ := cache["resolved_address_filter"].(map[string]any)
		ranges, _ := filter["ranges"].([]any)
		for _, r := range ranges {
			r, _ := r.(map[string]any)
			raw := fmt.Sprintf("%v/%v", r["address_prefix"], r["prefix_len"])
			prefix, err := netip.ParsePrefix(raw)
			if err != nil {
				t.Errorf("dns_cache_config %v: invalid resolved_address_filter range %q: %v", cache["name"], raw, err)
				continue
			}
			denied = append(denied, prefix.Masked())
		}
		if filter["invert_match"] == true {
			t.Errorf("dns_cache_config %v: resolved_address_filter is inverted", cache["name"])
		}
		for _, want := range mustDeny {
			want = want.Masked()
			covered := slices.ContainsFunc(denied, func(d netip.Prefix) bool {
				return d.Bits() <= want.Bits() && d.Contains(want.Addr())
			})
			if !covered {
				t.Errorf("dns_cache_config %v: resolved_address_filter does not deny %s", cache["name"], want)
			}
		}
	}
}

func requireDNSFailureRefreshRate(t *testing.T, cache map[string]any) {
	t.Helper()
	name := cache["name"]

	rate, ok := cache["dns_failure_refresh_rate"].(map[string]any)
	if !ok {
		t.Errorf("dns_cache_config %v: missing dns_failure_refresh_rate (Envoy defaults to caching DNS failures for 60s)", name)
		return
	}
	base, ok := parseProtoDuration(t, fmt.Sprintf("dns_cache_config %v: dns_failure_refresh_rate.base_interval", name), rate["base_interval"])
	if !ok {
		return
	}
	if base < time.Second || base > 5*time.Second {
		t.Errorf("dns_cache_config %v: dns_failure_refresh_rate.base_interval = %s, want duration in [1s, 5s]", name, base)
		return
	}
	maxDur, ok := parseProtoDuration(t, fmt.Sprintf("dns_cache_config %v: dns_failure_refresh_rate.max_interval", name), rate["max_interval"])
	if !ok {
		return
	}
	if maxDur < base || maxDur > 10*time.Second {
		t.Errorf("dns_cache_config %v: dns_failure_refresh_rate.max_interval = %s, want duration in [%s, 10s]", name, maxDur, base)
	}
	// Envoy floors failure backoff at dns_min_refresh_rate (default 5s, minimum 1s).
	// Keep dns_min_refresh_rate <= base_interval so failure backoff starts at base_interval.
	minDur, ok := parseProtoDuration(t, fmt.Sprintf("dns_cache_config %v: dns_min_refresh_rate", name), cache["dns_min_refresh_rate"])
	if !ok {
		return
	}
	if minDur < time.Second || minDur > base {
		t.Errorf("dns_cache_config %v: dns_min_refresh_rate = %s, want duration in [1s, %s]", name, minDur, base)
	}
}

func parseProtoDuration(t *testing.T, field string, raw any) (time.Duration, bool) {
	t.Helper()
	s, ok := raw.(string)
	if !ok || s == "" {
		t.Errorf("%s = %v, want protobuf Duration string (for example \"1s\")", field, raw)
		return 0, false
	}
	var pb durationpb.Duration
	if err := protojson.Unmarshal([]byte(`"`+s+`"`), &pb); err != nil {
		t.Errorf("%s = %q is not a valid protobuf Duration: %v", field, s, err)
		return 0, false
	}
	return pb.AsDuration(), true
}

func repoRoot(t *testing.T) string {
	t.Helper()
	root, err := config.RepoRoot()
	if err != nil {
		t.Fatalf("resolving the repository root: %v", err)
	}
	return root
}

// manifestPaths is every YAML file that ships, not a fixture list, so the
// guard covers the config the install actually applies.
func manifestPaths(t *testing.T) []string {
	t.Helper()
	var paths []string
	walkManifests(t, func(path string) {
		if strings.HasSuffix(path, ".yaml") || strings.HasSuffix(path, ".yml") {
			paths = append(paths, path)
		}
	})
	return paths
}

// overlayDirs is every buildable kustomization root. Components are skipped:
// they are fragments that only render through the overlay that includes them.
func overlayDirs(t *testing.T) []string {
	t.Helper()
	var dirs []string
	walkManifests(t, func(path string) {
		if filepath.Base(path) != "kustomization.yaml" {
			return
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatalf("reading %s: %v", path, err)
		}
		var head struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal(raw, &head); err != nil {
			t.Fatalf("parsing %s: %v", path, err)
		}
		if head.Kind != "Component" {
			dirs = append(dirs, filepath.Dir(path))
		}
	})
	return dirs
}

func walkManifests(t *testing.T, visit func(path string)) {
	t.Helper()
	root := filepath.Join(repoRoot(t), "manifests")
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !d.IsDir() {
			visit(path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walking %s: %v", root, err)
	}
}

func dnsCacheConfigs(t *testing.T, path string) []map[string]any {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("opening %s: %v", path, err)
	}
	defer f.Close()
	return dnsCacheConfigsIn(t, path, f)
}

func dnsCacheConfigsIn(t *testing.T, name string, r io.Reader) []map[string]any {
	t.Helper()
	var caches []map[string]any
	reader := k8syaml.NewYAMLReader(bufio.NewReader(r))
	for {
		doc, err := reader.Read()
		if errors.Is(err, io.EOF) {
			return caches
		}
		if err != nil {
			t.Fatalf("reading %s: %v", name, err)
		}
		var object struct {
			Kind string            `json:"kind"`
			Data map[string]string `json:"data"`
		}
		if err := yaml.Unmarshal(doc, &object); err != nil {
			t.Fatalf("parsing a document of %s: %v", name, err)
		}
		if object.Kind != "ConfigMap" {
			continue
		}
		for _, value := range object.Data {
			var parsed any
			if err := yaml.Unmarshal([]byte(value), &parsed); err != nil {
				// Not every ConfigMap value is YAML.
				continue
			}
			caches = append(caches, collectDNSCacheConfigs(parsed)...)
		}
	}
}

func collectDNSCacheConfigs(node any) []map[string]any {
	var caches []map[string]any
	switch node := node.(type) {
	case map[string]any:
		for key, value := range node {
			if cache, ok := value.(map[string]any); ok && key == "dns_cache_config" {
				caches = append(caches, cache)
			}
			caches = append(caches, collectDNSCacheConfigs(value)...)
		}
	case []any:
		for _, value := range node {
			caches = append(caches, collectDNSCacheConfigs(value)...)
		}
	}
	return caches
}
