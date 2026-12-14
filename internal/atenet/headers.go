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

// Package atenet defines the shared contract for Substrate actor networking.
package atenet

import (
	"fmt"
	"strings"

	"go.ate.dev/substrate/internal/resources"
)

const (
	// TargetActorHeader identifies the actor selected for ingress routing as
	// "<atespace>/<actor>". HTTP field names are case-insensitive; this uses its
	// HTTP/2 wire form so dataplane configuration and metadata are native.
	TargetActorHeader = "ate-target-actor"

	// NoRouterReplayHeader is the request header a client sets to "true" to
	// retry stale ingress cache hits itself. The router then serves the
	// request from the cache even if it has a body, and never replays it.
	// The Envoy routes strip it before the request reaches the actor.
	NoRouterReplayHeader = "x-ate-no-router-replay"

	// NotDeliveredHeader is the response header the ingress cache sets to
	// "true" on a stale hit it did not replay, when no byte of the request
	// reached the actor. Envoy strips it unconditionally from actor response
	// headers (via route ResponseHeadersToRemove) and HTTP/2 response trailers
	// (via envoy.filters.http.header_mutation), even when IngressCache is off;
	// agentgateway neither emits nor strips it.
	NotDeliveredHeader = "x-ate-not-delivered"
)

// ParseTargetActor parses and validates a TargetActorHeader value.
func ParseTargetActor(value string) (resources.ActorRef, error) {
	atespace, actorName, ok := strings.Cut(value, "/")
	if !ok || strings.Contains(actorName, "/") ||
		!resources.IsValidResourceName(atespace) || !resources.IsValidResourceName(actorName) {
		return resources.ActorRef{}, fmt.Errorf("invalid actor reference %q", value)
	}
	return resources.ActorRef{Atespace: atespace, Name: actorName}, nil
}
