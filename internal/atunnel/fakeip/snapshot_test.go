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

package fakeip

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSaveAndLoad(t *testing.T) {
	saved := newMap(slog.Default(), capacity,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.18.3.232"), netip.MustParseAddr("198.18.3.232"), false),
		mustPoolAt(t, defaultPrefix6, netip.MustParseAddr("2001:2::100"), netip.MustParseAddr("2001:2::100"), false),
	)
	a4 := mustAddress(t, saved, "a.example.com")
	a6 := mustAddress6(t, saved, "a.example.com")
	b4 := mustAddress(t, saved, "b.example.com")  // IPv4-only
	c6 := mustAddress6(t, saved, "c.example.com") // IPv6-only

	dir := t.TempDir()
	file, err := saved.Save(dir)
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if file != fileName {
		t.Fatalf("Save wrote %q, want %q", file, fileName)
	}
	raw, err := os.ReadFile(filepath.Join(dir, fileName))
	if err != nil {
		t.Fatalf("reading saved file: %v", err)
	}
	// Verify JSON omits unused address fields for single-family entries.
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal raw JSON: %v", err)
	}
	for _, item := range decoded["names"].([]any) {
		entry := item.(map[string]any)
		switch entry["name"] {
		case "b.example.com":
			if _, has6 := entry["address6"]; has6 {
				t.Errorf("IPv4-only entry serialized address6: %v", entry)
			}
		case "c.example.com":
			if _, has4 := entry["address"]; has4 {
				t.Errorf("IPv6-only entry serialized address: %v", entry)
			}
		}
	}

	loaded, err := Load(dir, slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	// Checked through Address/Address6, which would hand out a new address for a
	// name the loaded map did not know.
	if got := mustAddress(t, loaded, "a.example.com"); got != a4 {
		t.Errorf("a IPv4 after Load = %s, want %s", got, a4)
	}
	if got := mustAddress6(t, loaded, "a.example.com"); got != a6 {
		t.Errorf("a IPv6 after Load = %s, want %s", got, a6)
	}
	if got := mustAddress(t, loaded, "b.example.com"); got != b4 {
		t.Errorf("b IPv4 after Load = %s, want %s", got, b4)
	}
	if got := mustAddress6(t, loaded, "c.example.com"); got != c6 {
		t.Errorf("c IPv6 after Load = %s, want %s", got, c6)
	}
	if gotName, ok := loaded.Name(c6); !ok || gotName != "c.example.com" {
		t.Errorf("Name(%s) after Load = %q, %v, want c.example.com", c6, gotName, ok)
	}
	// A new name gets the same next address in both pools, so the loaded map
	// cannot hand out an address the saved one already gave away.
	if got, want := mustAddress(t, loaded, "new.example.com"), mustAddress(t, saved, "new.example.com"); got != want {
		t.Errorf("first new IPv4 address after Load = %s, want %s", got, want)
	}
	if got, want := mustAddress6(t, loaded, "new.example.com"), mustAddress6(t, saved, "new.example.com"); got != want {
		t.Errorf("first new IPv6 address after Load = %s, want %s", got, want)
	}
}

// The addresses a map gave out can run past the end of either pool and wrap to
// its start.
func TestSaveAndLoadAcrossTheEndOfThePool(t *testing.T) {
	saved := newMap(slog.Default(), capacity,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.19.255.250"), netip.MustParseAddr("198.19.255.250"), false),
		mustPoolAt(t, defaultPrefix6, netip.MustParseAddr("2001:2:0:ffff:ffff:ffff:ffff:fffc"), netip.MustParseAddr("2001:2:0:ffff:ffff:ffff:ffff:fffc"), false),
	)
	addresses := map[string]netip.Addr{}
	addresses6 := map[string]netip.Addr{}
	for i := range 12 {
		name := fmt.Sprintf("host-%d.example.com", i)
		addresses[name] = mustAddress(t, saved, name)
		addresses6[name] = mustAddress6(t, saved, name)
	}

	dir := t.TempDir()
	if _, err := saved.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := Load(dir, slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	for name, want := range addresses {
		if got := mustAddress(t, loaded, name); got != want {
			t.Errorf("IPv4 address of %s after Load = %s, want %s", name, got, want)
		}
		if got6, want6 := mustAddress6(t, loaded, name), addresses6[name]; got6 != want6 {
			t.Errorf("IPv6 address of %s after Load = %s, want %s", name, got6, want6)
		}
	}
	if got, want := mustAddress(t, loaded, "new.example.com"), mustAddress(t, saved, "new.example.com"); got != want {
		t.Errorf("first new IPv4 address after Load = %s, want %s", got, want)
	}
	if got, want := mustAddress6(t, loaded, "new.example.com"), mustAddress6(t, saved, "new.example.com"); got != want {
		t.Errorf("first new IPv6 address after Load = %s, want %s", got, want)
	}
}

// A pool that gave out every usable address must stay exhausted after restore.
func TestLoadKeepsUsedUpPool(t *testing.T) {
	saved := newMap(slog.Default(), capacity,
		mustPoolAt(t, defaultPrefix, netip.MustParseAddr("198.18.0.10"), netip.MustParseAddr("198.18.0.8"), false),
		newPool(defaultPrefix6),
	)
	mustAddress(t, saved, "a.example.com")
	mustAddress(t, saved, "b.example.com")
	if addr, outcome := saved.Address("c.example.com"); outcome != Exhausted {
		t.Fatalf("Address() = %s, want none left", addr)
	}

	dir := t.TempDir()
	if _, err := saved.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := Load(dir, slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if addr, outcome := loaded.Address("c.example.com"); outcome != Exhausted {
		t.Fatalf("Address() after Load = %s, want none left", addr)
	}
	// IPv6 is independent and still allocates.
	mustAddress6(t, loaded, "c.example.com")
}

func TestLoadKeepsOrderOfUse(t *testing.T) {
	saved := newMap(slog.Default(), 3, newPool(defaultPrefix), newPool(defaultPrefix6))
	a := mustAddress(t, saved, "a.example.com")
	b := mustAddress(t, saved, "b.example.com")
	mustAddress(t, saved, "c.example.com")
	// a is now the most recently used, so b is the oldest.
	mustAddress(t, saved, "a.example.com")

	dir := t.TempDir()
	if _, err := saved.Save(dir); err != nil {
		t.Fatalf("Save: %v", err)
	}
	loaded, err := Load(dir, slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	loaded.capacity = 3
	mustAddress(t, loaded, "d.example.com")

	if name, ok := loaded.Name(b); ok {
		t.Errorf("Name(%s) = %q, want b.example.com forgotten as the name used longest ago", b, name)
	}
	if name, ok := loaded.Name(a); !ok || name != "a.example.com" {
		t.Errorf("Name(%s) = %q, %v, want a.example.com kept", a, name, ok)
	}
}

func TestSaveWritesNothingWithoutNames(t *testing.T) {
	tests := []struct {
		name string
		m    *Map
	}{
		{name: "nil map", m: nil},
		{name: "map that gave out no address", m: New(slog.Default())},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			file, err := tc.m.Save(dir)
			if err != nil || file != "" {
				t.Fatalf("Save = %q, %v, want no file", file, err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 0 {
				t.Fatalf("Save left %d files in the directory, want none", len(entries))
			}
		})
	}
}

func TestLoadWithoutFile(t *testing.T) {
	m, err := Load(t.TempDir(), slog.Default())
	if err != nil || m != nil {
		t.Fatalf("Load without a saved map = %v, %v, want no map and no error", m, err)
	}
}

func TestSaveFailsInMissingDirectory(t *testing.T) {
	m := New(slog.Default())
	mustAddress(t, m, "a.example.com")
	if _, err := m.Save(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("Save into a missing directory succeeded")
	}
}

func TestLoadKeepsMostRecentNamesOverCapacity(t *testing.T) {
	const extra = 5
	start := netip.MustParseAddr("198.18.0.1")
	next := start
	names := make([]savedName, 0, capacity+extra)
	for len(names) < capacity+extra {
		names = append(names, savedName{Name: fmt.Sprintf("host-%d.example.com", len(names)), Address: next})
		next = next.Next()
	}
	dir := t.TempDir()
	writeSavedMap(t, dir, savedMap{
		Version: fileVersion,
		Pool:    savedPool{Prefix: defaultPrefix, Start: start, Next: next},
		Pool6:   savedPool{Prefix: defaultPrefix6, Start: netip.MustParseAddr("2001:2::1"), Next: netip.MustParseAddr("2001:2::1")},
		Names:   names,
	})

	m, err := Load(dir, slog.Default())
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := m.recent.Len(); got != capacity {
		t.Fatalf("Load kept %d names, want %d", got, capacity)
	}
	for i, saved := range names {
		_, ok := m.Name(saved.Address)
		if want := i >= extra; ok != want {
			t.Fatalf("name %d of %d: known = %v, want %v", i, len(names), ok, want)
		}
	}
}

func TestDecodeMapIgnoresUnknownFields(t *testing.T) {
	content := `{"version":1,"pool":{"prefix":"198.18.0.0/15","start":"198.18.0.1","next":"198.18.0.10"},"pool6":{"prefix":"2001:2::/48","start":"2001:2::1","next":"2001:2::2"},"added_later":true,"names":[{"name":"a.example.com","address":"198.18.0.5","address6":"2001:2::1","added_later":1}]}`
	m, err := decodeMap([]byte(content), slog.Default())
	if err != nil {
		t.Fatalf("decodeMap: %v", err)
	}
	if name, ok := m.Name(netip.MustParseAddr("198.18.0.5")); !ok || name != "a.example.com" {
		t.Fatalf("Name(198.18.0.5) = %q, %v, want a.example.com", name, ok)
	}
	if name, ok := m.Name(netip.MustParseAddr("2001:2::1")); !ok || name != "a.example.com" {
		t.Fatalf("Name(2001:2::1) = %q, %v, want a.example.com", name, ok)
	}
}

func TestDecodeMapWarnsAndSkipsInvalidHostnames(t *testing.T) {
	badNames := []string{
		"a.example.com\r\nHost: evil.example",
		"a.example.com:22",
		"A.example.com",
		"a.example.com.",
		"169.254.169.254",
		"",
	}
	for _, bad := range badNames {
		t.Run(fmt.Sprintf("%q", bad), func(t *testing.T) {
			var logs bytes.Buffer
			log := slog.New(slog.NewTextHandler(&logs, nil))
			skippedAddr := netip.MustParseAddr("198.18.0.2")
			goodAddr := netip.MustParseAddr("198.18.0.3")
			data, err := json.Marshal(savedMap{
				Version: fileVersion,
				Pool:    savedPool{Prefix: defaultPrefix, Start: netip.MustParseAddr("198.18.0.1"), Next: netip.MustParseAddr("198.18.0.10")},
				Pool6:   savedPool{Prefix: defaultPrefix6, Start: netip.MustParseAddr("2001:2::1"), Next: netip.MustParseAddr("2001:2::1")},
				Names: []savedName{
					{Name: bad, Address: skippedAddr},
					{Name: "good.example.com", Address: goodAddr},
				},
			})
			if err != nil {
				t.Fatal(err)
			}

			m, err := decodeMap(data, log)
			if err != nil {
				t.Fatalf("decodeMap returned error for bad hostname %q: %v", bad, err)
			}
			if !strings.Contains(logs.String(), "level=WARN") {
				t.Errorf("expected a WARN log for skipped hostname %q, got:\n%s", bad, logs.String())
			}
			if name, ok := m.Name(skippedAddr); ok {
				t.Errorf("skipped address %s mapped to %q, want unmapped", skippedAddr, name)
			}
			if name, ok := m.Name(goodAddr); !ok || name != "good.example.com" {
				t.Errorf("Name(%s) = %q, %v, want good.example.com", goodAddr, name, ok)
			}
			// The skipped entry's address stays in the already-allocated range so it is not reused.
			if got := mustAddress(t, m, "next.example.com"); got != netip.MustParseAddr("198.18.0.10") {
				t.Errorf("next allocated address = %s, want 198.18.0.10", got)
			}
		})
	}
}

func TestDecodeMapRejectsInvalid(t *testing.T) {
	okPool4 := savedPool{Prefix: defaultPrefix, Start: netip.MustParseAddr("198.18.0.1"), Next: netip.MustParseAddr("198.18.0.10")}
	okPool6 := savedPool{Prefix: defaultPrefix6, Start: netip.MustParseAddr("2001:2::1"), Next: netip.MustParseAddr("2001:2::10")}
	valid := savedName{Name: "a.example.com", Address: netip.MustParseAddr("198.18.0.5"), Address6: netip.MustParseAddr("2001:2::5")}

	tests := []struct {
		name    string
		content any
		wantErr string
	}{
		{name: "not JSON", content: "{", wantErr: "decoding"},
		{name: "no version", content: savedMap{Pool: okPool4, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "version 0"},
		{name: "version from a newer worker", content: savedMap{Version: fileVersion + 1, Pool: okPool4, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "version 2"},
		{name: "another IPv4 address range", content: savedMap{Version: fileVersion, Pool: savedPool{Prefix: netip.MustParsePrefix("100.64.0.0/10"), Start: netip.MustParseAddr("100.64.0.1"), Next: netip.MustParseAddr("100.64.0.2")}, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "100.64.0.0/10"},
		{name: "no IPv4 address range", content: savedMap{Version: fileVersion, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "uses IPv4 addresses from"},
		{name: "another IPv6 address range", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: savedPool{Prefix: netip.MustParsePrefix("2001:db8::/48"), Start: netip.MustParseAddr("2001:db8::1"), Next: netip.MustParseAddr("2001:db8::2")}, Names: []savedName{valid}}, wantErr: "2001:db8::/48"},
		{name: "no IPv6 address range", content: savedMap{Version: fileVersion, Pool: okPool4, Names: []savedName{valid}}, wantErr: "uses IPv6 addresses from"},
		{name: "IPv4 cursor outside pool", content: savedMap{Version: fileVersion, Pool: savedPool{Prefix: defaultPrefix, Start: netip.MustParseAddr("198.18.0.0"), Next: netip.MustParseAddr("198.18.0.5")}, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "outside"},
		{name: "IPv6 cursor outside pool", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: savedPool{Prefix: defaultPrefix6, Start: netip.MustParseAddr("2001:2::"), Next: netip.MustParseAddr("2001:2::5")}, Names: []savedName{valid}}, wantErr: "outside"},
		{name: "exhausted with different start and next", content: savedMap{Version: fileVersion, Pool: savedPool{Prefix: defaultPrefix, Start: netip.MustParseAddr("198.18.0.1"), Next: netip.MustParseAddr("198.18.0.2"), Exhausted: true}, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "exhausted"},
		{name: "IPv4 address not given out yet", content: savedMap{Version: fileVersion, Pool: savedPool{Prefix: defaultPrefix, Start: netip.MustParseAddr("198.18.0.1"), Next: netip.MustParseAddr("198.18.0.4")}, Pool6: okPool6, Names: []savedName{valid}}, wantErr: "not given out yet"},
		{name: "IPv6 address not given out yet", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: savedPool{Prefix: defaultPrefix6, Start: netip.MustParseAddr("2001:2::1"), Next: netip.MustParseAddr("2001:2::4")}, Names: []savedName{valid}}, wantErr: "not given out yet"},
		{name: "IPv4 address outside the range", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{{Name: "a.example.com", Address: netip.MustParseAddr("10.0.0.1")}}}, wantErr: "not a fake IPv4 address"},
		{name: "IPv6 address in address field", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{{Name: "a.example.com", Address: netip.MustParseAddr("2001:2::5")}}}, wantErr: "not a fake IPv4 address"},
		{name: "IPv4 address in address6 field", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{{Name: "a.example.com", Address6: netip.MustParseAddr("198.18.0.5")}}}, wantErr: "not a fake IPv6 address"},
		{name: "network address in entry", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{{Name: "a.example.com", Address: netip.MustParseAddr("198.18.0.0")}}}, wantErr: "not a fake IPv4 address"},
		{name: "missing both addresses", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{{Name: "a.example.com"}}}, wantErr: "no fake address"},
		{name: "name twice", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{valid, {Name: valid.Name, Address: netip.MustParseAddr("198.18.0.6")}}}, wantErr: "twice"},
		{name: "IPv4 address twice", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{valid, {Name: "b.example.com", Address: valid.Address}}}, wantErr: "twice"},
		{name: "IPv6 address twice", content: savedMap{Version: fileVersion, Pool: okPool4, Pool6: okPool6, Names: []savedName{valid, {Name: "b.example.com", Address6: valid.Address6}}}, wantErr: "twice"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			var data []byte
			if raw, ok := tc.content.(string); ok {
				data = []byte(raw)
			} else {
				var err error
				data, err = json.Marshal(tc.content)
				if err != nil {
					t.Fatal(err)
				}
			}
			_, err := decodeMap(data, slog.Default())
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("decodeMap error = %v, want one containing %q", err, tc.wantErr)
			}
		})
	}
}

func writeSavedMap(t *testing.T, dir string, content any) {
	t.Helper()
	data, err := json.Marshal(content)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, fileName), data, 0o600); err != nil {
		t.Fatal(err)
	}
}
