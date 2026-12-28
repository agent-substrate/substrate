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
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"go.ate.dev/substrate/internal/imagecache"
)

func TestRunConfigValidate(t *testing.T) {
	valid := runConfig{cacheDir: "/c", refsFile: "r.txt", evictIdle: 10 * time.Minute, minFreeGB: 150}
	cases := []struct {
		name    string
		mutate  func(*runConfig)
		wantErr string // substring of the error; "" means valid
		usage   bool   // wraps errUsage
	}{
		{"refs mode defaults", func(c *runConfig) {}, "", false},
		{"missing cache-dir", func(c *runConfig) { c.cacheDir = "" }, "exactly one", true},
		{"neither mode", func(c *runConfig) { c.refsFile = "" }, "exactly one", true},
		{"both modes", func(c *runConfig) { c.evictAll = true }, "exactly one", true},
		{"negative idle rejected everywhere", func(c *runConfig) { c.evictIdle = -time.Hour }, "must be >= 0", false},
		{"low idle fine on a validation host", func(c *runConfig) { c.evictIdle = 10 * time.Second }, "", false},
		{"low idle floored on a live node", func(c *runConfig) { c.evictIdle = 10 * time.Second; c.live = true; c.force = true }, "is below", false},
		{"live node refuses without force", func(c *runConfig) { c.live = true }, "--force", false},
		{"live node with force", func(c *runConfig) { c.live = true; c.force = true }, "", false},
		{"live flush refuses without force", func(c *runConfig) { c.refsFile = ""; c.evictAll = true; c.live = true }, "--force", false},
		{"flush with a refs-mode flag", func(c *runConfig) {
			c.refsFile = ""
			c.evictAll = true
			c.setFlags = []string{"cache-dir", "evict-all", "parallel"}
		}, "only valid with --refs-file", true},
		{"flush with its own flags", func(c *runConfig) {
			c.refsFile = ""
			c.evictAll = true
			c.setFlags = []string{"cache-dir", "evict-idle", "evict-all", "force"}
		}, "", false},
		{"future flags fail closed", func(c *runConfig) {
			c.refsFile = ""
			c.evictAll = true
			c.setFlags = []string{"some-new-flag"}
		}, "only valid with --refs-file", true},
		{"min-free-gb overflow", func(c *runConfig) { c.minFreeGB = math.MaxUint64 }, "overflows", false},
		{"min-free-gb past the int64 target", func(c *runConfig) { c.minFreeGB = 10_000_000_000 }, "overflows", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := valid
			tc.mutate(&c)
			err := c.validate()
			if tc.wantErr == "" {
				if err != nil {
					t.Fatalf("validate() = %v, want nil", err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("validate() = %v, want error containing %q", err, tc.wantErr)
			}
			if got := errors.Is(err, errUsage); got != tc.usage {
				t.Errorf("errors.Is(err, errUsage) = %v, want %v", got, tc.usage)
			}
		})
	}
}

func TestLooksLikeLiveNode(t *testing.T) {
	dir := t.TempDir()
	if !looksLikeLiveNode(dir) {
		t.Error("existing dir: want true")
	}
	if looksLikeLiveNode(filepath.Join(dir, "missing")) {
		t.Error("missing dir: want false")
	}
}

func TestRequireExistingCache(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(t *testing.T) string // returns the cache dir
		wantErr bool
	}{
		{"missing dir", func(t *testing.T) string { return filepath.Join(t.TempDir(), "missing") }, true},
		{"empty dir", func(t *testing.T) string { return t.TempDir() }, true},
		{"version is a dir", func(t *testing.T) string {
			dir := t.TempDir()
			if err := os.Mkdir(filepath.Join(dir, "version"), 0o700); err != nil {
				t.Fatal(err)
			}
			return dir
		}, true},
		{"cache made by imagecache.New", func(t *testing.T) string {
			dir := t.TempDir()
			if _, err := imagecache.New(dir); err != nil {
				t.Fatal(err)
			}
			return dir
		}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := requireExistingCache(tc.setup(t))
			if gotErr := err != nil; gotErr != tc.wantErr {
				t.Errorf("requireExistingCache() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestFreeGBNamesTheSentinel(t *testing.T) {
	if got := freeGB(filepath.Join(t.TempDir(), "missing")); got != "unknown" {
		t.Errorf("freeGB(missing path) = %q, want \"unknown\"", got)
	}
}
