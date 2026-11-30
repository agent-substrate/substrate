// Copyright 2026 The Agent Substrate Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//	http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
package steps

import (
	"context"
	"fmt"

	"go.ate.dev/substrate/cmd/ate-setup/internal/log"
)

const (
	defaultFirecrackerFileName = "manifests/ate-install/firecracker/firecracker"
)

type FirecrackerPrepared struct {
	bucket   string
	digests  map[string]map[string]string
	fileName string
}

func (e *Env) PrepareFirecrackerVMDeps(ctx context.Context) (*FirecrackerPrepared, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	log.Step("preparing firecracker deps")
	// for now return emptu bucket and digests
	return &FirecrackerPrepared{
		fileName: e.firecrackerFile(),
	}, nil
}

func (e *Env) firecrackerFile() string {
	if e.Cfg.Kind {
		// for now return the file schema with the default file name
		return fmt.Sprintf("file://%s", defaultFirecrackerFileName)
	}
	// TODO: comeback and handle the bucket and digests later
	return ""
}
