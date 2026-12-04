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

// Package nodepath holds the node-level paths more than one component needs:
// the host directory atelet and the workers both mount, the sockets and netns
// they find each other by, the per-actor parent directories, and where atelet
// stages runtime binaries.
package nodepath

import (
	"os"
	"path/filepath"
	"strings"
)

// BasePath is the root shared folder on the host filesystem, mounted at the
// same path into the atelet and worker containers.
const BasePath = "/var/lib/ate"

// ActorsDir is the parent of the per-actor directories atelet prepares.
var ActorsDir = filepath.Join(BasePath, "actors")

// SnapshotsDir is the parent of the per-actor snapshot directories, separate
// from ActorsDir so it can be mounted on its own disk.
var SnapshotsDir = filepath.Join(BasePath, "snapshots")

// UnderBasePath reports whether dir resolves to a directory strictly under
// BasePath; BasePath itself does not count. A relative dir resolves against
// the process working directory. Callers use it to tell a cache directory
// configured off the shared mount, and judge the consequence themselves: the
// image cache's GC watermarks then measure a different volume than actor
// state, and the snapshot cache cannot be filled at all, since the
// object-store plugin writes only under the base path.
func UnderBasePath(dir string) bool {
	abs, err := filepath.Abs(dir)
	if err != nil {
		abs = filepath.Clean(dir)
	}
	return strings.HasPrefix(abs, BasePath+string(os.PathSeparator))
}

// ActorSandboxAssetsDir is where atelet stages an actor's sandbox runtime
// assets, hard-linked from its asset cache, and the only location a worker
// runs a sandbox binary from. Both sides derive it from the actor UID, so a
// worker can check that the directory a request names is the actor's own.
func ActorSandboxAssetsDir(actorUID string) string {
	return filepath.Join(ActorsDir, actorUID, "sandbox-assets")
}

// ActorEgressGatewayDir holds atelet's persisted egress gateway state for an
// actor.
func ActorEgressGatewayDir(actorUID string) string {
	return filepath.Join(ActorsDir, actorUID, "egress-gateway")
}

// ActorEgressGatewayTrustBundlePath is the PEM file atelet maintains for an
// actor activation. Atunnel uses it when present and otherwise uses the
// worker's legacy trust bundle.
func ActorEgressGatewayTrustBundlePath(actorUID, activationUID string) string {
	return filepath.Join(ActorEgressGatewayDir(actorUID), activationUID, "trust-bundle.pem")
}

// ActorEgressGatewayRegistrationPath records which ClusterTrustBundle atelet
// must refresh for the actor's current activation.
func ActorEgressGatewayRegistrationPath(actorUID string) string {
	return filepath.Join(ActorEgressGatewayDir(actorUID), "registration.json")
}

// WorkerSupportSocket is the node-local atelet socket used by atunnel
// to request credentials for the worker's current actor assignment.
var WorkerSupportSocket = filepath.Join(BasePath, "worker-support.sock")

// AteletOTLPSocketPath is the node-scoped unix socket atelet serves the OTLP
// relay on (see internal/otlprelay). It is node-scoped rather than per-pod
// because every worker on the node pushes into the same relay: atelet is a
// DaemonSet, so one socket collapses N per-pod collector connections into one
// per-node connection.
//
// It sits directly under BasePath, which is the host directory already mounted
// at the same path into atelet and into every worker pod, so no new volume is
// needed for worker to reach it. Note that BasePath is mounted writable
// (workerpool_apply.go) and shared with WorkerSupportSocket and the image
// cache, so a worker pod can unlink or replace this socket. Confining
// atelet-owned sockets to a subdirectory mounted read-only would be an
// improvement, but it is a property of the whole BasePath mount rather than of
// this socket — a read-only subdir needs its own volume and mount, and the pod
// keeps CAP_SYS_ADMIN. Tracked separately rather than solved here.
func AteletOTLPSocketPath() string {
	return filepath.Join(
		BasePath,
		"atelet-otlp.sock",
	)
}

// WorkersDir is the parent of every per-worker directory, so listing it is how
// a scraper with no prior knowledge discovers the node's workers. atelet
// creates WorkerPath(podUID) when it first stages the pod's default sandbox
// runtime under it, before it writes the pod's sandbox runtimes file, and
// removes it when the pod is deleted; the worker also MkdirAlls it at boot. A
// directory may exist before its worker listens on its socket.
func WorkersDir() string {
	return filepath.Join(BasePath, "workers")
}

func WorkerPath(podUID string) string {
	return filepath.Join(WorkersDir(), podUID)
}

func WorkerSocketPath(podUID string) string {
	return filepath.Join(
		WorkerPath(podUID),
		"worker.sock",
	)
}

// SandboxRuntimesFileName is the base name of the file in WorkerPath(podUID)
// where atelet keeps the sandbox runtimes of a worker's pool, a
// sandboxruntimes.File. A runtime it lists may not have its assets on the
// node yet.
const SandboxRuntimesFileName = "sandbox-runtimes.json"

// WorkerSandboxRuntimesPath is the path of the sandbox runtimes file atelet
// writes for the worker pod with the given UID.
func WorkerSandboxRuntimesPath(podUID string) string {
	return filepath.Join(
		WorkerPath(podUID),
		SandboxRuntimesFileName,
	)
}

// ActorNetNSName names an actor's sandbox network namespace.
func ActorNetNSName(actorUID string) string {
	return "worker-actor:" + actorUID
}

// ActorNetNSPath is the mount path of the actor's named namespace.
func ActorNetNSPath(actorUID string) string {
	return filepath.Join("/run/netns", ActorNetNSName(actorUID))
}
