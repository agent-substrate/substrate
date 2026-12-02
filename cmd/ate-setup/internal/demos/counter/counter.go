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

// Package counter installs the counter demo: a counter actor exercising
// snapshot, resume, and atenet ingress, optionally with an external volume
// attached so the CSI path is covered end to end.
package counter

import (
	"context"
	"fmt"
	"os"

	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/demos"
	"go.ate.dev/substrate/cmd/ate-setup/internal/steps"
	"go.ate.dev/substrate/internal/resources"
)

const (
	namespace = "ate-demo-counter"
	template  = "demos/counter/counter-template.yaml.tmpl"

	defaultExternalVolumeClass = "csi-nfs"
)

func (d *demo) externalVolumeValues(e *steps.Env) map[string]string {
	evc := e.Cfg.Resolved().String("demo.counter.externalVolumeClass")
	return map[string]string{
		"VALIDATE_EXISTING_FILE_PATH_ARG": "  - --validate-existing-file-path=/external-data/test.txt",
		"EXTERNAL_VOLUME_MOUNTS": "  - name: external-data\n" +
			"    mountPath: /external-data",
		"EXTERNAL_VOLUMES": "- name: external-data\n" +
			"  external:\n" +
			"    template:\n" +
			"      capacityBytes: 1073741824 # 1Gi\n" +
			"      externalVolumeClass:\n" +
			"        name: " + evc,
	}
}

// demo is the counter demo, which can optionally be deployed with an external
// volume attached.
type demo struct {
	demos.Substrate
}

func init() {
	d := &demo{}
	d.Substrate = demos.Substrate{
		DemoName:           "demo-counter",
		Short:              "A counter actor exercising snapshot, resume, and atenet ingress",
		WorkerPoolManifest: "demos/counter/counter.yaml.tmpl",
		Deployments:        []steps.TemplateRef{{Atespace: namespace, Name: "counter"}},
		Templates: []demos.SubstrateTemplate{{
			Manifest: "demos/counter/counter-template.yaml.tmpl",
			Ref:      resources.ActorTemplateRef{Atespace: namespace, Name: "counter"},
		}},
		RenderValues: d.renderValues,
	}
	demos.Register(d)
}

// Settings declares the demo's configuration. Commands is left empty:
// demos.Register fills in the demo's own deploy command path.
func (d *demo) Settings() []config.Setting {
	return []config.Setting{
		{
			Key: "demo.counter.withExternalVolume", Env: "ATE_DEMO_COUNTER_WITH_EXTERNAL_VOLUME",
			Flag: "with-external-volume", Kind: config.KindBool, Default: "false",
			Usage: "Attach an external volume and validate a pre-seeded file on it (run \"setup csi\" first)",
		},
		{
			Key: "demo.counter.externalVolumeClass", Env: "EXTERNAL_VOLUME_CLASS",
			Flag: "external-volume-class", Kind: config.KindString, Default: defaultExternalVolumeClass,
			Usage: "ExternalVolumeClass backing the external volume, e.g. csi-nfs or csi-hostpath. Must be used --with-external-volume=true.",
		},
	}
}

// renderValues opts the template's external-volume lines in when the flag is
// set; with no values they are dropped.
func (d *demo) renderValues(_ context.Context, e *steps.Env) (map[string]string, error) {
	if os.Getenv("STORAGE_CLASS") != "" {
		return nil, fmt.Errorf("STORAGE_CLASS was renamed to EXTERNAL_VOLUME_CLASS; unset STORAGE_CLASS and set EXTERNAL_VOLUME_CLASS instead")
	}
	if !e.Cfg.Resolved().Bool("demo.counter.withExternalVolume") {
		return nil, nil
	}
	return d.externalVolumeValues(e), nil
}
