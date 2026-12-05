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
	"os"
	"strings"
	"testing"

	"github.com/spf13/pflag"
)

func TestApplyEnvFlags(t *testing.T) {
	const (
		envStr  = "SERVERBOOT_TEST_STR"
		envInt  = "SERVERBOOT_TEST_INT"
		envBool = "SERVERBOOT_TEST_BOOL"
	)

	newFlags := func() (*pflag.FlagSet, *string, *int, *bool) {
		fs := pflag.NewFlagSet("test", pflag.ContinueOnError)
		s := fs.String("str-flag", "default", "")
		n := fs.Int("int-flag", 42, "")
		b := fs.Bool("bool-flag", true, "")
		return fs, s, n, b
	}

	unset := func(t *testing.T, keys ...string) {
		t.Helper()
		for _, k := range keys {
			t.Setenv(k, "")
			if err := os.Unsetenv(k); err != nil {
				t.Fatalf("Unsetenv(%s): %v", k, err)
			}
		}
	}

	t.Run("populates string int and bool flags from env", func(t *testing.T) {
		unset(t, envStr, envInt, envBool)
		t.Setenv(envStr, ":6060")
		t.Setenv(envInt, "10")
		t.Setenv(envBool, "false")

		fs, s, n, b := newFlags()
		bindings := []EnvFlag{
			{Flag: "str-flag", Env: envStr},
			{Flag: "int-flag", Env: envInt},
			{Flag: "bool-flag", Env: envBool},
		}
		if err := ApplyEnvFlags(fs, bindings); err != nil {
			t.Fatalf("ApplyEnvFlags() error = %v", err)
		}
		if *s != ":6060" || *n != 10 || *b {
			t.Errorf("got (%q, %d, %v), want (%q, %d, %v)", *s, *n, *b, ":6060", 10, false)
		}
		for _, name := range []string{"str-flag", "int-flag", "bool-flag"} {
			if !fs.Changed(name) {
				t.Errorf("flag %q Changed = false, want true", name)
			}
		}
		// Calling a second time is idempotent.
		t.Setenv(envStr, ":7070")
		if err := ApplyEnvFlags(fs, bindings); err != nil {
			t.Fatalf("second ApplyEnvFlags() error = %v", err)
		}
		if *s != ":6060" {
			t.Errorf("second ApplyEnvFlags() overwrote *s to %q, want %q", *s, ":6060")
		}
	})

	t.Run("explicit CLI flag wins over valid or invalid env including zero and false", func(t *testing.T) {
		unset(t, envStr, envInt, envBool)
		t.Setenv(envStr, ":6060")
		t.Setenv(envInt, "abc")
		t.Setenv(envBool, "true")

		fs, s, n, b := newFlags()
		if err := fs.Parse([]string{"--str-flag=cli", "--int-flag=0", "--bool-flag=false"}); err != nil {
			t.Fatalf("Parse(): %v", err)
		}
		bindings := []EnvFlag{
			{Flag: "str-flag", Env: envStr},
			{Flag: "int-flag", Env: envInt},
			{Flag: "bool-flag", Env: envBool},
		}
		if err := ApplyEnvFlags(fs, bindings); err != nil {
			t.Fatalf("ApplyEnvFlags() error = %v", err)
		}
		if *s != "cli" || *n != 0 || *b {
			t.Errorf("got (%q, %d, %v), want (%q, %d, %v)", *s, *n, *b, "cli", 0, false)
		}
	})

	t.Run("unset and empty env leave defaults untouched", func(t *testing.T) {
		unset(t, envStr, envInt, envBool)
		t.Setenv(envStr, "")
		t.Setenv(envInt, "")

		fs, s, n, b := newFlags()
		bindings := []EnvFlag{
			{Flag: "str-flag", Env: envStr},
			{Flag: "int-flag", Env: envInt},
			{Flag: "bool-flag", Env: envBool},
		}
		if err := ApplyEnvFlags(fs, bindings); err != nil {
			t.Fatalf("ApplyEnvFlags() error = %v", err)
		}
		if *s != "default" || *n != 42 || !*b {
			t.Errorf("got (%q, %d, %v), want (%q, %d, %v)", *s, *n, *b, "default", 42, true)
		}
		for _, name := range []string{"str-flag", "int-flag", "bool-flag"} {
			if fs.Changed(name) {
				t.Errorf("flag %q Changed = true, want false", name)
			}
		}
	})

	t.Run("zero int env succeeds", func(t *testing.T) {
		unset(t, envInt)
		t.Setenv(envInt, "0")

		fs, _, n, _ := newFlags()
		if err := ApplyEnvFlags(fs, []EnvFlag{{Flag: "int-flag", Env: envInt}}); err != nil {
			t.Fatalf("ApplyEnvFlags() error = %v", err)
		}
		if *n != 0 {
			t.Errorf("*n = %d, want 0", *n)
		}
	})

	t.Run("unknown flag fails even when env is unset", func(t *testing.T) {
		unset(t, "SERVERBOOT_TEST_MISSING")

		fs, _, _, _ := newFlags()
		err := ApplyEnvFlags(fs, []EnvFlag{{Flag: "no-such-flag", Env: "SERVERBOOT_TEST_MISSING"}})
		if err == nil || !strings.Contains(err.Error(), `unknown flag "no-such-flag"`) {
			t.Fatalf("ApplyEnvFlags() error = %v, want unknown flag error", err)
		}
	})

	t.Run("invalid int and bool env return error naming env and value in slice order", func(t *testing.T) {
		unset(t, envInt, envBool)
		t.Setenv(envInt, "bad")
		t.Setenv(envBool, "badbool")

		fs, _, _, _ := newFlags()
		err := ApplyEnvFlags(fs, []EnvFlag{
			{Flag: "int-flag", Env: envInt},
			{Flag: "bool-flag", Env: envBool},
		})
		if err == nil || !strings.Contains(err.Error(), envInt+`="bad"`) {
			t.Fatalf("ApplyEnvFlags() error = %v, want first failing binding %s=\"bad\"", err, envInt)
		}

		t.Setenv(envInt, "1")
		fs2, _, _, _ := newFlags()
		err2 := ApplyEnvFlags(fs2, []EnvFlag{
			{Flag: "int-flag", Env: envInt},
			{Flag: "bool-flag", Env: envBool},
		})
		if err2 == nil || !strings.Contains(err2.Error(), envBool+`="badbool"`) {
			t.Fatalf("ApplyEnvFlags() error = %v, want %s=\"badbool\"", err2, envBool)
		}
	})
}
