---
title: "Image Provider Plugin"
linkTitle: "Image Provider Plugin"
weight: 12
docsite: false
description: >
  How atelet prepares container images through a node's image provider plugin.
---

# Image Provider Plugin

By default atelet pulls each container and image volume image into the
node-local image cache. A node can also run an image provider plugin, a
DaemonSet that prepares image layers itself, for example by loading them lazily
from a remote store. The plugin API and a library for writing plugins live in
[ai-on-gke/image-provider-plugin](https://github.com/ai-on-gke/image-provider-plugin).

The plugin is a preview feature. atelet prepares images through it only when
the `ImageProviderPlugin` [preview gate](../dev/preview-gates.md) is on.

## Configuration

atelet talks to the plugin over the Unix socket that `--image-provider-socket`
names, `/run/ate/image-provider/plugin.sock` by default. The atelet DaemonSet
mounts only the node's `/run/ate/image-provider`, read-only. An empty flag
value turns the plugin off. atelet uses the plugin only while its socket
exists, so you can install and remove a plugin without restarting atelet.

atelet and the plugin roll out independently. Within the v1alpha1 API, changes
only add fields and enum values. A breaking change gets a new proto package,
and a plugin on another package answers `UNIMPLEMENTED`, so atelet pulls into
the image cache instead.

The plugin returns one read-only rootfs directory per image, with all layers
applied, under `/var/lib/ate/image-provider`. atelet sends that path as its
mount root on every call and creates it at startup. The worker stacks the
rootfs as an overlayfs lowerdir. The plugin DaemonSet must mount `/var/lib/ate`
with `Bidirectional` propagation, so that atelet and the worker pods see its
mounts, and pass `--mount-root=/var/lib/ate/image-provider`. The plugin may
also serve other clients, each under its own mount root.

## Enabling the preview gate

Install with the `ImageProviderPlugin` gate, for example
`ATE_PREVIEW=ImageProviderPlugin` with ate-setup. Turn the gate on only after
every WorkerPool runs the release that has it. atelet then writes overlay specs
at version 2 for plugin images, which older workers reject.

With the gate off, atelet pulls every image into the image cache and does not
talk to the plugin. The remaining differences from a release without the plugin
are the `--image-provider-socket` flag, the read-only `/run/ate/image-provider`
mount, and idle metric instruments. ate-setup passes `ATE_PREVIEW` to the
worker pods too, so changing it rolls every WorkerPool. Actors that resume
after the roll use the image cache.

Before you roll atelet back to a release without the gate, turn the gate off
and wait until no actor holds a plugin image. An older atelet cannot read the
version 2 overlay specs: its image cache GC skips every pass while one is on
the node, and an older worker cannot mount one.

## Preparing an image

For each image a Run or Restore needs, atelet:

1. Serves a digest ref straight from the image cache when the cache holds the
   whole image.
2. Otherwise, with the gate on, asks the plugin with `CanProvide`. If it serves
   the image, atelet sends the registry credentials it resolves for the image's
   auth key with `SetCredentials` before the first `PrepareImage` with that
   auth key. The auth key is the image's repository, for example
   `us-docker.pkg.dev/project/repo/image`, so images in one repository share
   credentials. atelet then calls `PrepareImage` with that auth key. When
   atelet finds no credentials, such as for a public repository, it sends an
   empty auth key. The calls time out after 5 seconds, 10 seconds and 1 minute.
3. When `PrepareImage` fails because the plugin holds no credentials for the
   auth key or the registry rejected them, sets fresh credentials and retries
   once if it finds any.
4. Pulls into the image cache when the plugin declines the image, fails, times
   out, or returns a digest other than the one the ref pins.

atelet records each request on `ate.imageprovider.requests` and
`ate.imageprovider.duration`. See [Observability](observability.md).
