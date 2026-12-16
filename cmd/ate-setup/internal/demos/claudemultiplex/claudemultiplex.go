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

// Package claudemultiplex installs the claude-code-multiplex demo, which runs
// several Claude Code agents side by side on one WorkerPool.
//
// Its workload is a Dockerfile-based node:20-slim and Claude Code wrapper
// rather than a Go binary, so the image is built with docker buildx instead of
// ko and the resolved digest is substituted into the agent templates.
package claudemultiplex

import (
	"context"
	"fmt"

	"go.ate.dev/substrate/api/ateapi/v1"
	"go.ate.dev/substrate/cmd/ate-setup/internal/config"
	"go.ate.dev/substrate/cmd/ate-setup/internal/demos"
	"go.ate.dev/substrate/cmd/ate-setup/internal/images"
	"go.ate.dev/substrate/cmd/ate-setup/internal/steps"
	"go.ate.dev/substrate/internal/resources"
)

const (
	poolManifest = "demos/claude-code-multiplex/claude-code-multiplex.yaml.tmpl"
	workload     = "demos/claude-code-multiplex/workload"
	// atespace doubles as the pool's k8s namespace.
	atespace = "claude-multiplex-demo"
	// imageName is appended to KO_DOCKER_REPO to form the workload image
	// repository.
	imageName = "claude-multiplex-demo-workload"
)

// demo wraps a demos.Substrate rather than embedding it, so the shared render
// test does not pick this demo up: its agent templates carry placeholders
// (WORKLOAD_IMAGE, ANTHROPIC_API_KEY) that only exist at deploy time, and this
// package's own test renders them with stand-in values instead.
type demo struct {
	sub demos.Substrate
}

func init() {
	d := &demo{}
	d.sub = demos.Substrate{
		DemoName:           "demo-claude-code-multiplex",
		Short:              "Several Claude Code agents multiplexed onto one WorkerPool (requires ANTHROPIC_API_KEY, KO_DOCKER_REPO)",
		WorkerPoolManifest: poolManifest,
		Deployments:        []steps.TemplateRef{{Atespace: atespace, Name: "claude-workerpool"}},
		Templates:          agentTemplates(),
		RenderValues:       d.renderValues,
	}
	demos.Register(d)
}

// agentSpec pairs each demo actor name with the ActorTemplate it derives from.
type agentSpec struct {
	actor    string
	template string
}

var agents = []agentSpec{
	{actor: "luna", template: "agent-luna"},
	{actor: "mars", template: "agent-mars"},
	{actor: "orion", template: "agent-orion"},
}

// anthropicEgress lets an agent reach the Anthropic API. The egress gateway
// denies an actor without a policy, and passing the TLS through means Claude
// Code needs no trust bundle for the gateway's CA.
var anthropicEgress = []*ateapi.EgressRule{{
	TlsPassthrough: &ateapi.TlsPassthroughRule{
		Hostnames: []string{"api.anthropic.com"},
		Ports:     &ateapi.Ports{Numbers: []int32{443}},
	},
}}

// agentTemplates lists the demo's three agent ActorTemplates.
func agentTemplates() []demos.SubstrateTemplate {
	templates := make([]demos.SubstrateTemplate, 0, len(agents))
	for _, a := range agents {
		templates = append(templates, demos.SubstrateTemplate{
			Manifest: "demos/claude-code-multiplex/" + a.template + "-template.yaml.tmpl",
			Ref:      resources.ActorTemplateRef{Atespace: atespace, Name: a.template},
		})
	}
	return templates
}

func (d *demo) Name() string        { return d.sub.Name() }
func (d *demo) Description() string { return d.sub.Description() }

// Settings reports none: the demo reads ANTHROPIC_API_KEY, which the
// installer already owns as demo.anthropicAPIKey.
func (d *demo) Settings() []config.Setting { return nil }

func (d *demo) Deploy(ctx context.Context, e *steps.Env) error {
	if e.Cfg.AnthropicAPIKey == "" {
		return fmt.Errorf("ANTHROPIC_API_KEY must be set")
	}
	if e.Cfg.KODockerRepo == "" {
		return fmt.Errorf("KO_DOCKER_REPO must be set (see hack/ate-dev-env.sh.example)")
	}
	if err := images.CheckBuildx(ctx); err != nil {
		return err
	}
	if err := d.sub.Deploy(ctx, e); err != nil {
		return err
	}

	client, err := e.AteClient(ctx)
	if err != nil {
		return err
	}
	defer client.Close()

	for _, a := range agents {
		actorRef := resources.ActorRef{Atespace: atespace, Name: a.actor}
		templateRef := resources.ActorTemplateRef{Atespace: atespace, Name: a.template}
		if err := steps.CreateActor(ctx, client, actorRef, templateRef); err != nil {
			return err
		}
		if err := steps.CreateActorEgressPolicy(ctx, client, actorRef, anthropicEgress); err != nil {
			return err
		}
	}
	return nil
}

// Delete needs no credentials: only the pool manifest is rendered, and it
// carries none of the deploy-time placeholders.
func (d *demo) Delete(ctx context.Context, e *steps.Env) ([]string, error) {
	return d.sub.Delete(ctx, e)
}

// renderValues builds the workload image and returns the placeholder values
// the agent templates need.
func (d *demo) renderValues(ctx context.Context, e *steps.Env) (map[string]string, error) {
	image, err := images.BuildDockerfileImage(ctx, e.Cfg.Root, e.Cfg.KODockerRepo, imageName, e.Cfg.Path(workload), e.Cfg.KODefaultPlatforms, e.Cfg.DockerBuildFlags)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		"ANTHROPIC_API_KEY": e.Cfg.AnthropicAPIKey,
		"WORKLOAD_IMAGE":    image,
	}, nil
}
