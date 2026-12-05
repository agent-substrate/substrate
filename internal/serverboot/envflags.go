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

package serverboot

import (
	"fmt"
	"os"

	"github.com/spf13/pflag"
)

// EnvFlag names a flag and the environment variable that sets it when the
// command line doesn't.
type EnvFlag struct {
	Flag string
	Env  string
}

// ApplyEnvFlags sets each flag the command line left unset from its
// environment variable, parsed as the flag's type. It skips unset and empty
// variables, and marks each flag it sets as changed.
func ApplyEnvFlags(fs *pflag.FlagSet, bindings []EnvFlag) error {
	for _, b := range bindings {
		if fs.Lookup(b.Flag) == nil {
			return fmt.Errorf("unknown flag %q for %s", b.Flag, b.Env)
		}
		if fs.Changed(b.Flag) {
			continue
		}
		val, ok := os.LookupEnv(b.Env)
		if !ok || val == "" {
			continue
		}
		if err := fs.Set(b.Flag, val); err != nil {
			return fmt.Errorf("%s=%q: %w", b.Env, val, err)
		}
	}
	return nil
}
