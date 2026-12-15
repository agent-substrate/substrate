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
	"fmt"
	"strings"
)

const (
	// DefaultSandboxClasses is the default value of --sandbox-classes.
	DefaultSandboxClasses = "gvisor,microvm"

	microvmSandboxConfigName = "microvm"
)

// ValidateSandboxClasses reports whether classes is a valid --sandbox-classes value.
func ValidateSandboxClasses(classes string) error {
	_, _, err := parseSandboxClasses(classes)
	return err
}

func parseSandboxClasses(classes string) (gvisor, microvm bool, err error) {
	if strings.TrimSpace(classes) == "" {
		return true, true, nil
	}
	for _, raw := range strings.Split(classes, ",") {
		switch c := strings.TrimSpace(raw); c {
		case "gvisor":
			gvisor = true
		case "microvm":
			microvm = true
		default:
			return false, false, fmt.Errorf("unknown sandbox class %q (valid options: gvisor, microvm)", c)
		}
	}
	return gvisor, microvm, nil
}
