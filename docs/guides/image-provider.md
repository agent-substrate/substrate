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
from a remote store. The plugin API lives in `api/imageprovider/v1preview`, the
shared driver library lives in `internal/imageprovider/plugin`, and a standalone
Nydus plugin lives in `cmd/image-provider/nydus`.

The plugin is a preview feature. atelet prepares images through it only when
the `ImageProviderPlugin` [preview gate](../dev/preview-gates.md) is on.

## Configuration

atelet talks to the plugin over the Unix socket that `--image-provider-socket`
names, `/run/ate/image-provider/plugin.sock` by default. The atelet DaemonSet
mounts only the node's `/run/ate/image-provider`, read-only. An empty flag
value turns the plugin off. atelet uses the plugin only while its socket
exists, so you can install and remove a plugin without restarting atelet.

atelet and the plugin roll out independently. `v1preview` is a preview API;
breaking changes move to a new proto package, and a plugin on another package
answers `UNIMPLEMENTED`, so atelet pulls into the image cache instead.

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

With the gate off, atelet pulls every image into the image cache. It creates no
plugin client at startup unless an overlay spec still records a holder from
when the gate was on or the plugin socket is present on the node. Then it
removes, reconciles and refreshes remaining holders, and suspends their actors
when the plugin drains or loses them, but adds no new ones. atelet decides at
startup, so it keeps the client until it restarts. Once atelet restarts with no
holders and no plugin socket left, the remaining differences from a release
without the plugin are the `--image-provider-socket` flag, the read-only
`/run/ate/image-provider` mount, and idle metric instruments. ate-setup passes
`ATE_PREVIEW` to the worker pods too, so changing it rolls every WorkerPool.
Actors that resume after the roll use the image cache.

Before you roll atelet back to a release without the gate, turn the gate off
and wait until no actor holds a plugin image. Keep `--image-provider-socket`
set until then: with the flag empty, atelet creates no plugin client and cannot
remove the holders. An older atelet cannot read the version 2 overlay specs:
its image cache GC skips every pass while one is on the node, and an older
worker cannot mount one.

## Preparing an image

For each image a Run or Restore needs, atelet:

1. Serves a digest ref straight from the image cache when the cache holds the
   whole image.
2. Otherwise, with the gate on, atelet sends the registry credentials it resolves
   for the image's auth key with `SetCredentials` before the first `PrepareImage`
   with that auth key, and again when the plugin reports it needs them. The auth
   key is the image's repository, for example `us-docker.pkg.dev/project/repo/image`,
   so images in one repository share credentials. atelet then calls
   `PrepareImage` with that auth key. When atelet finds no credentials, such as
   for a public repository, it sends an empty auth key. The calls time out
   after 10 seconds and 1 minute.
3. When `PrepareImage` fails because the plugin holds no credentials for the
   auth key or the registry rejected them, sets fresh credentials and retries
   once if it finds any.
4. Pulls into the image cache when the plugin declines the image, fails, times
   out, or returns a digest other than the one the ref pins.

atelet records each request on `ate.imageprovider.requests` and
`ate.imageprovider.duration`. See [Observability](observability.md).

## Holders

The plugin keeps an image's layers while any holder on it is left. atelet names
each holder `<actor UID>/<container>`, or `<actor UID>/<container>/<volume>`
for an image volume, and records it in the bundle's `rootfs-overlay.json`.

atelet removes an actor's holders when the actor checkpoints, crashes, or
terminates, and when a Run or Restore fails. Each time `GetPluginInfo` returns
a new `instance_id`, which the plugin changes every time it starts, and every 5
minutes, atelet sends `ReconcileImages` with the IDs of the holders the overlay
specs on the node record and those it is adding. It also sends a sequence it
took before it listed them, and `PrepareImage` sends a later one, so the plugin
keeps the holders added while the reconcile runs. The plugin drops atelet's
other holders and leaves other clients' holders alone. When the plugin reports
a holder lost, atelet logs it and asks the control plane to suspend the
holder's actor. A plugin that cannot tell yet whether it can restore a holder
fails with `UNAVAILABLE` and changes no holders. atelet then suspends nothing.
atelet retries a failed reconcile with a backoff from 2 seconds to a minute,
and counts it on `ate.imageprovider.reconcile.failures`. A restarted plugin
restores its holders from disk before it serves, so activations do not wait for
the reconcile.

## Refreshing credentials

While the plugin reports `AUTH_REFRESH_REQUIRED` for an auth key, atelet sends
fresh credentials with one `SetCredentials` per auth key every minute, skipping
anonymous holders whose persisted auth key is empty. It also refreshes right
away the auth keys that `GetPluginInfo` returns in `auth_keys_needing_credentials`,
for example after the plugin restarts. atelet skips an auth key it finds no
credentials for and tries again on the next refresh. It counts the other
failures on `ate.imageprovider.set_credentials.failures`.

## Draining the plugin

A stopping plugin reports `PLUGIN_STATE_DRAINING` from `GetPluginInfo` and
serves no new images, so new activations use the image cache. While it drains,
atelet asks the control plane to suspend each running actor on the node that
has a holder. The actor resumes later from its snapshot. atelet counts each
request on `ate.imageprovider.suspends` by reason and result.
