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

// Command gen writes internal/selfseccomp's per-architecture syscall tables
// from the syscall lists in syscalls.go and the vendored golang.org/x/sys/unix
// syscall numbers, in one step. Names without a native syscall number on an
// architecture (32-bit and compat names in moby's list) are left out and
// listed in a comment in that architecture's table.
package main

import (
	"bytes"
	"flag"
	"fmt"
	"go/format"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

// goarchs are the architectures the worker images are built for.
var goarchs = []string{"amd64", "arm64"}

var sysnumLine = regexp.MustCompile(`SYS_([A-Z0-9_]+)\s*=\s*([0-9]+)`)

// syscallNumbers reads the native syscall numbers from a vendored
// zsysnum_linux_<arch>.go.
func syscallNumbers(path string) (map[string]uint32, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	numbers := map[string]uint32{}
	for _, m := range sysnumLine.FindAllStringSubmatch(string(data), -1) {
		n, err := strconv.ParseUint(m[2], 10, 32)
		if err != nil {
			return nil, fmt.Errorf("%s: parsing %s: %w", path, m[0], err)
		}
		numbers[strings.ToLower(m[1])] = uint32(n)
	}
	if len(numbers) == 0 {
		return nil, fmt.Errorf("%s: found no SYS_* constants", path)
	}
	return numbers, nil
}

// allowedNames returns the syscalls allowed without an argument check on
// goarch, sorted. A name listed twice is an error.
func allowedNames(goarch string) ([]string, error) {
	names := slices.Concat(mobyDefault, workerSyscalls, archSyscalls[goarch])
	slices.Sort(names)
	for i := 1; i < len(names); i++ {
		if names[i] == names[i-1] {
			return nil, fmt.Errorf("syscall %s is listed twice", names[i])
		}
	}
	for _, name := range []string{"bpf", "socket", "personality"} {
		if slices.Contains(names, name) {
			return nil, fmt.Errorf("%s is allowed unconditionally, but it has argument rules", name)
		}
	}
	return names, nil
}

type rule struct {
	op    string
	value uint64
}

// conditionalRules are the args[0] rules for socket and personality, as in
// moby's profile, and for bpf, limited to runsc's device filter commands.
func conditionalRules() map[string][]rule {
	socket := []rule{{"opLessThan", socketFamilies.below}}
	for _, family := range socketFamilies.equal {
		socket = append(socket, rule{"opEqual", family})
	}
	var personality []rule
	for _, p := range personalities {
		personality = append(personality, rule{"opEqual", p})
	}
	var bpfRules []rule
	for _, cmd := range bpfCommands {
		bpfRules = append(bpfRules, rule{"opEqual", cmd})
	}
	return map[string][]rule{"bpf": bpfRules, "socket": socket, "personality": personality}
}

// render returns the generated Go source of goarch's table.
func render(goarch string, numbers map[string]uint32) ([]byte, error) {
	names, err := allowedNames(goarch)
	if err != nil {
		return nil, err
	}
	var allowed []uint32
	var skipped []string
	for _, name := range names {
		if n, ok := numbers[name]; ok {
			allowed = append(allowed, n)
		} else {
			skipped = append(skipped, name)
		}
	}
	slices.Sort(allowed)
	if len(slices.Compact(slices.Clone(allowed))) != len(allowed) {
		return nil, fmt.Errorf("%s: two allowed names share a syscall number", goarch)
	}
	var maxKnown uint32
	for _, n := range numbers {
		maxKnown = max(maxKnown, n)
	}

	upper := strings.ToUpper(goarch)
	var buf bytes.Buffer
	buf.WriteString(header)
	fmt.Fprintf(&buf, "// allowedSyscalls%s lists the native %s syscall numbers allowed unconditionally.\n", upper, goarch)
	fmt.Fprintf(&buf, "var allowedSyscalls%s = []uint32{\n", upper)
	for _, n := range allowed {
		fmt.Fprintf(&buf, "\t%d,\n", n)
	}
	buf.WriteString("}\n")
	if len(skipped) > 0 {
		fmt.Fprintf(&buf, "\n// Skipped (no native %s syscall): %s\n", goarch, strings.Join(skipped, ", "))
	}

	fmt.Fprintf(&buf, "\n// maxKnownSyscall%s is the highest %s syscall number in the vendored\n", upper, goarch)
	buf.WriteString("// golang.org/x/sys/unix. The filter returns ENOSYS above it.\n")
	fmt.Fprintf(&buf, "const maxKnownSyscall%s = %d\n", upper, maxKnown)

	rules := conditionalRules()
	condNames := make([]string, 0, len(rules))
	for name := range rules {
		condNames = append(condNames, name)
	}
	slices.Sort(condNames)
	fmt.Fprintf(&buf, "\n// conditionalSyscalls%s lists native %s syscalls allowed only for matching args[0] values.\n", upper, goarch)
	fmt.Fprintf(&buf, "var conditionalSyscalls%s = []conditionalSyscall{\n", upper)
	for _, name := range condNames {
		n, ok := numbers[name]
		if !ok {
			return nil, fmt.Errorf("%s: no native syscall number for %s", goarch, name)
		}
		fmt.Fprintf(&buf, "\t{Name: %q, Nr: %d, Rules: []conditionalRule{\n", name, n)
		for _, r := range rules[name] {
			if r.value > 0xFFFFFFFF {
				return nil, fmt.Errorf("%s: %s value %d exceeds uint32", goarch, name, r.value)
			}
			fmt.Fprintf(&buf, "\t\t{Op: %s, Value: %d},\n", r.op, r.value)
		}
		buf.WriteString("\t}},\n")
	}
	buf.WriteString("}\n")

	return format.Source(buf.Bytes())
}

const header = `//go:build linux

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

// Code generated by internal/selfseccomp/gen. DO NOT EDIT.

package selfseccomp

`

// tableName is the file goarch's table is written to. It is <arch>_ rather
// than _<arch>.go so both tables compile on every Linux architecture for the
// cross-architecture unit tests.
func tableName(goarch string) string {
	return goarch + "_syscallnum.go"
}

func generate(out, vendorDir string) error {
	for _, goarch := range goarchs {
		numbers, err := syscallNumbers(filepath.Join(vendorDir, "zsysnum_linux_"+goarch+".go"))
		if err != nil {
			return err
		}
		src, err := render(goarch, numbers)
		if err != nil {
			return fmt.Errorf("%s table: %w", goarch, err)
		}
		if err := os.WriteFile(filepath.Join(out, tableName(goarch)), src, 0o644); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	out := flag.String("out", ".", "directory to write the tables to")
	vendorDir := flag.String("vendor", "../../vendor/golang.org/x/sys/unix", "vendored golang.org/x/sys/unix directory")
	flag.Parse()
	if err := generate(*out, *vendorDir); err != nil {
		log.Fatal(err)
	}
}
