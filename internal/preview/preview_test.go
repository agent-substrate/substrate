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

package preview

import (
	"os"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func TestNew(t *testing.T) {
	tests := []struct {
		name    string
		values  []string
		wantErr bool
		want    map[string]bool
	}{
		{name: "no values", want: map[string]bool{"Fake": false, "Phony": false}},
		{name: "ALL", values: []string{"ALL"}, want: map[string]bool{"Fake": true, "Phony": true}},
		{name: "Fake", values: []string{"Fake"}, want: map[string]bool{"Fake": true, "Phony": false}},
		{name: "Phony", values: []string{"Phony"}, want: map[string]bool{"Fake": false, "Phony": true}},
		{name: "Fake and Phony", values: []string{"Phony", "Fake"}, want: map[string]bool{"Fake": true, "Phony": true}},
		{name: "repeated ALL", values: []string{"ALL", "ALL"}, want: map[string]bool{"Fake": true, "Phony": true}},
		{name: "unknown", values: []string{"Bogus"}, wantErr: true},
		{name: "empty", values: []string{""}, wantErr: true},
		{name: "star is not a wildcard", values: []string{"*"}, wantErr: true},
		{name: "lowercase all", values: []string{"all"}, wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			g, err := newGates([]Gate{"Fake", "Phony"}, tc.values...)
			if (err != nil) != tc.wantErr {
				t.Fatalf("newGates(%q) error = %v, wantErr %v", tc.values, err, tc.wantErr)
			}
			if tc.wantErr {
				return
			}
			if diff := cmp.Diff(tc.want, g.enabled); diff != "" {
				t.Errorf("enabled mismatch (-want +got):\n%s", diff)
			}
		})
	}
}

var (
	upperCamelCase = regexp.MustCompile(`^[A-Z][A-Za-z0-9]*[a-z0-9]$`)
	minorVersion   = regexp.MustCompile(`^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$`)
)

func parseMinorVersion(v string) (major, minor int, ok bool) {
	if !minorVersion.MatchString(v) {
		return 0, 0, false
	}
	majStr, minStr, _ := strings.Cut(v, ".")
	maj, err1 := strconv.Atoi(majStr)
	min, err2 := strconv.Atoi(minStr)
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return maj, min, true
}

func TestRealGatesAreUpperCamelCase(t *testing.T) {
	// Sanity-check the pattern itself.
	for _, s := range []string{"ExternalVolumes", "ActorIPv6", "Foo", "FooV2", "FooBar2Baz"} {
		if !upperCamelCase.MatchString(s) {
			t.Errorf("pattern rejected valid name %q", s)
		}
	}
	for _, s := range []string{"", "externalVolumes", "External_Volumes", "External-Volumes", "EXTERNAL", All, "F", "Foo Bar"} {
		if upperCamelCase.MatchString(s) {
			t.Errorf("pattern accepted invalid name %q", s)
		}
	}

	for _, s := range []string{"0.6", "1.0", "1.1", "2.10"} {
		if _, _, ok := parseMinorVersion(s); !ok {
			t.Errorf("parseMinorVersion rejected valid version %q", s)
		}
	}
	for _, s := range []string{"", "v1.1", "1.1.0", "01.1", "1", "1.a"} {
		if _, _, ok := parseMinorVersion(s); ok {
			t.Errorf("parseMinorVersion accepted invalid version %q", s)
		}
	}

	if len(realGateInfos) == 0 {
		t.Fatal("no real gates defined")
	}
	for i, info := range realGateInfos {
		g := info.Name
		if !upperCamelCase.MatchString(string(g)) {
			t.Errorf("gate %q is not UpperCamelCase", g)
		}
		if i > 0 && realGateInfos[i-1].Name >= g {
			t.Errorf("realGateInfos not sorted: %q before %q", realGateInfos[i-1].Name, g)
		}
		introMaj, introMin, ok := parseMinorVersion(info.IntroducedIn)
		if !ok {
			t.Errorf("gate %q has invalid IntroducedIn %q (want X.Y)", g, info.IntroducedIn)
		}
		if info.DefaultedIn != "" {
			defMaj, defMin, defOK := parseMinorVersion(info.DefaultedIn)
			if !defOK {
				t.Errorf("gate %q has invalid DefaultedIn %q (want X.Y)", g, info.DefaultedIn)
			} else if ok && (defMaj < introMaj || (defMaj == introMaj && defMin < introMin)) {
				t.Errorf("gate %q has DefaultedIn %q earlier than IntroducedIn %q", g, info.DefaultedIn, info.IntroducedIn)
			}
		}
		if strings.TrimSpace(info.Description) == "" {
			t.Errorf("gate %q has empty Description", g)
		}
		for _, doc := range info.Docs {
			if strings.TrimSpace(doc.Title) == "" || strings.TrimSpace(doc.Path) == "" {
				t.Errorf("gate %q has incomplete DocLink %+v", g, doc)
			}
		}
	}
}

func TestRealGatesAreDocumented(t *testing.T) {
	doc, err := os.ReadFile("../../docs/reference/preview-gates.md")
	if err != nil {
		t.Fatalf("reading preview-gates.md: %v", err)
	}
	lines := strings.Split(string(doc), "\n")
	wantHeadings := make([]string, len(realKnownGates))
	for i, g := range realKnownGates {
		wantHeadings[i] = "### `" + string(g) + "`"
	}
	var gotHeadings []string
	for _, line := range lines {
		if strings.HasPrefix(line, "### `") && strings.HasSuffix(line, "`") {
			gotHeadings = append(gotHeadings, line)
		}
	}
	if diff := cmp.Diff(wantHeadings, gotHeadings); diff != "" {
		t.Errorf("docs/reference/preview-gates.md gate headings mismatch (run hack/update/codegen.sh) (-want +got):\n%s", diff)
	}
}

func TestIsEnabledKnownGate(t *testing.T) {
	g := NewForTestFake(t, []Gate{"Fake"}, "ALL")
	if !g.IsEnabled(Gate("Fake")) {
		t.Errorf("IsEnabled(Fake) = false, want true")
	}
}

func TestIsEnabledUnknownGate(t *testing.T) {
	g := NewForTestFake(t, []Gate{"Fake"}, "ALL")
	if g.IsEnabled(Gate("Bogus")) {
		t.Errorf("IsEnabled(unknown) = true, want false")
	}
}

func TestVerify(t *testing.T) {
	fakeGates := []Gate{"Fake", "Other"}

	for _, tc := range []struct {
		values  []string
		wantErr bool
	}{
		{values: nil},
		{values: []string{"ALL"}},
		{values: []string{"Fake"}},
		{values: []string{"Fake", "Other"}},
		{values: []string{"Bogus"}, wantErr: true},
		{values: []string{"ALL", "Bogus"}, wantErr: true},
	} {
		if err := verify(fakeGates, tc.values...); (err != nil) != tc.wantErr {
			t.Errorf("Verify(%q) = %v, want error %v", tc.values, err, tc.wantErr)
		}
	}
}

func TestEnabled(t *testing.T) {
	g := NewForTestFake(t, []Gate{"C", "A", "B"}, "C", "A")
	if diff := cmp.Diff([]string{"A", "C"}, g.Enabled()); diff != "" {
		t.Errorf("Enabled() mismatch (-want +got):\n%s", diff)
	}
}

func TestOptionGetter(t *testing.T) {
	g := NewForTestFake(t, []Gate{"On", "Off"}, "On")
	for _, tc := range []struct {
		name        string
		getter      func() (bool, bool)
		wantEnabled bool
		wantDefined bool
	}{
		{name: "enabled known gate", getter: func() (bool, bool) { return g.OptionGetter().Get("On") }, wantEnabled: true, wantDefined: true},
		{name: "disabled known gate", getter: func() (bool, bool) { return g.OptionGetter().Get("Off") }, wantEnabled: false, wantDefined: true},
		{name: "unknown gate", getter: func() (bool, bool) { return g.OptionGetter().Get("Bogus") }, wantEnabled: false, wantDefined: false},
		{name: "disabled getter on enabled gate", getter: func() (bool, bool) { return g.DisabledOptionGetter().Get("On") }, wantEnabled: false, wantDefined: true},
		{name: "disabled getter on unknown gate", getter: func() (bool, bool) { return g.DisabledOptionGetter().Get("Bogus") }, wantEnabled: false, wantDefined: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gotEnabled, gotDefined := tc.getter()
			if gotEnabled != tc.wantEnabled || gotDefined != tc.wantDefined {
				t.Errorf("Get() = (%v, %v), want (%v, %v)", gotEnabled, gotDefined, tc.wantEnabled, tc.wantDefined)
			}
		})
	}
}
