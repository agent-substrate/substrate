# Overview

This document describes how clients such as atelet and an image provider
plugin built on `plugin.Driver` work together on a node. The API comments in
`api/imageprovider/v1preview/imageprovider.proto` are the contract.

## Deployment

A plugin runs as a DaemonSet, with one pod per node it serves. It listens on
`/run/ate/image-provider/plugin.sock` (`client.DefaultSocketPath`). The socket
has a directory of its own, so a client can mount only that directory,
read-only. `client.GRPCClient.CanProvide` returns `client.ErrNoPlugin` while
the socket does not exist, so a client can notice a plugin being installed or
removed without restarting. A `nodeSelector` on the DaemonSet limits the
plugin to some nodes.

The plugin trusts every client that can connect to its socket. The socket
has mode 0600, so only its owner, normally root, can connect.

## Clients and mount roots

Several clients, for example Substrate and Ray, can share one plugin on a
node. Each client has a fixed mount root, a host directory that the plugin
owns and the client does not write to, and passes it in every request. atelet
uses `/var/lib/ate/image-provider`. The plugin mounts a client's images only
under the client's mount root, and keys holders by mount root and holder ID, so
clients never see each other's holders. Two clients must not use the same mount
root.

The plugin serves only the mount roots set with `WithMountRoots`. It answers
`CanProvide` with false for any other mount root, and `PrepareImage` with
`FAILED_PRECONDITION`. An empty `CanProvideRequest.image_ref` checks readiness
for the mount root and form (used by `ProbeUnixSocket`). At startup
`ServeUnixSocket` creates each mount root and exits unless the mount root is
under a mount with shared propagation before waiting for the provider or
preparing the work dir, since its bind mounts would not reach the clients
otherwise. In Kubernetes, mount each mount root into the plugin container with
`mountPropagation: Bidirectional`, and into the client with
`HostToContainer`.

## Image preparation

For each image a workload needs, the client calls `CanProvide` and, if the
plugin serves the image, `PrepareImage` with `IMAGE_FORM_ROOTFS` and the
`auth_key` of the credentials it set with `SetCredentials`. The plugin returns
one read-only root filesystem directory under the client's mount root, with
all layers applied.
The client may stack a writable overlayfs on it. The plugin may decline an
image, and then the client pulls it itself.

`plugin.Driver` keys images by canonical reference (`<repository>@<digest>`),
so tags and digest references in the same repository that resolve to one digest
share one image while distinct repositories or mirrors keep independent mounts
and credentials. It mounts each image once in its private work dir. A
provider that mounts the whole image as one directory gives the image's root
filesystem directly. When it mounts each layer separately, the driver stacks
them in a read-only overlayfs using the `lowerdir+` mount option (requiring
Linux 6.7+ or 6.6.23+). The driver then bind-mounts the root filesystem
read-only via `open_tree`/`mount_setattr`/`move_mount` at
`<mount root>/<provider>/<image key>` for each client that has a holder on the
image. The image key is a hash of the canonical reference, so the directory
depends only on the mount root and the canonical reference, and stays the same
across plugin restarts.

The driver coalesces concurrent preparations of an image, reuses a mounted
image, and caches each reference's resolution until it removes the image, so
a tag resolves again only after that. It remembers the images the provider
declined for a while.

## Holders

Each `PrepareImage` adds the holder that the caller names in `holder_id` under
its `mount_root`, and each `ReleaseImage` removes one by its ID. A retried
`PrepareImage` with the same image reference and `auth_key` returns the held
image without adding a second holder. A holder ID reused with another image,
`auth_key` or form under the same mount root fails with `ALREADY_EXISTS`.
Releasing a holder the plugin does not have succeeds.

When the last holder of an image under a mount root goes, the driver unmounts
the image from that mount root. When the last holder of an image goes, the
driver keeps the image mounted in its work dir for an idle time, then
unmounts it.

## Restarts and reconcile

The driver writes `image.json` in each image's work dir, with what a new
plugin needs to take the image over, including the mount roots the image is
bind-mounted under. It records the image's holders, with their image
references, auth keys and sequences, in `holders.json` whenever they change.
It never writes credentials to disk.

At startup the plugin restores the images and holders it recorded, so it
serves requests that arrive before `ReconcileImages` with the same holders and
images. It removes the image work dirs without a readable `image.json`,
which a plugin that crashed while preparing an image left.

When a client or the plugin restarts, the client sends `ReconcileImages` with
the IDs of the holders its workloads still need under its mount root, and the
`snapshot_sequence` it took before it listed them. A client
learns that the plugin restarted when `GetPluginInfo` returns a new
`instance_id`. The driver keeps those holders, and returns in `lost_holders` the
ones it has no record of or whose image is gone from disk. The client stops
the workloads they belong to. The driver drops its other holders under that
mount root, except those whose latest `PrepareImage` had a higher `sequence`
than `snapshot_sequence`, so a `PrepareImage` that the client started after
its snapshot keeps its holder. It unmounts from that mount root the images
with no holder under it, and removes the images that no holder uses. Holders
under other mount roots stay.

If a layer stat fails with anything other than not-exist or `ENOTCONN` (a
disconnected FUSE endpoint), the driver cannot tell whether the image survived.
`ReconcileImages` then returns `UNAVAILABLE` and changes no holders, and the
client retries.

## Credentials

The client gives the plugin registry credentials with `SetCredentials`, filed
under an `auth_key` under its mount root. Holders with the same `auth_key`
share them. The driver keeps the credentials with the highest `generation` in
memory, loses them when it restarts, and sweeps unused credentials after a
grace period, `WithCredentialGracePeriod`. A `PrepareImage` with an `auth_key`
the driver holds no credentials for fails with
`ERROR_REASON_CREDENTIALS_REQUIRED`, and one the registry rejects with
`ERROR_REASON_CREDENTIALS_REJECTED`. An empty `auth_key` reads the image
anonymously, never with the node's credentials.

A lazily loading provider reads the registry long after `PrepareImage`
returns, so the credentials it got there can expire while the holder exists.
`PrepareImage` passes the credentials to the layer mounter when it mounts the
image, and never changes the credentials of a mounted image. The layer mounter
passes them to the provider. `snapshotter.Backend.MountLayers` does not, so a provider
that needs them uses its own layer mounter. `SetCredentials` passes credentials
to the auth refresh hook for every image with a holder with the `auth_key`. The
hook receives the image reference of a holder on the image with the `auth_key`.
When holders with several auth keys share a same-repository image, the provider
gets the credentials with the highest generation, and fails over to the next
remaining auth key when the winning auth key's last holder on that image is
released. Per-image locks serialize concurrent pushes for one image so a slower
call cannot leave older credentials in the provider, while refreshes for
unrelated images run concurrently.

The provider picks who keeps credentials fresh, for example from a
`--credential-renewal` flag and `plugin.CredentialRenewalOptions`:

- `client`: the plugin reports `AUTH_REFRESH_REQUIRED` in `PrepareImage` and
  `SetCredentials` while a holder uses the `auth_key`. The caller then calls
  `SetCredentials` on each `auth_key` with fresh credentials before the old
  ones expire. `GetPluginInfo` lists the auth keys whose holders need
  credentials: after a restart, and after the hook failed or the registry
  rejected them.
- `self`: the plugin reports `AUTH_REFRESH_NOT_NEEDED` and renews
  credentials with its own keychain every minute for held images that have at
  least one holder with a non-empty `auth_key`. It ignores the credentials
  callers set, reads the image and sets `MountEnv.Keychain` for a holder with
  an `auth_key`, and declines an image its keychain cannot read. An empty
  `auth_key` leaves `MountEnv.Keychain` nil and reads anonymously. The plugin
  reads with its own identity, so use it only with node-level credentials, not
  per-workload ones such as pull secrets.

`SetCredentials` returns `INVALID_ARGUMENT` for empty credentials or a
generation that is not positive, and `UNAVAILABLE` when it stored the
credentials but the hook failed, so the caller retries with the same
generation. It never adds a holder, so a call that races a release cannot
leak a holder. A provider that reads the whole image during `PrepareImage`
reports `AUTH_REFRESH_NOT_NEEDED`.

## Draining

When the plugin pod receives SIGTERM, `ServeUnixSocket` drains the driver:

1. `GetPluginInfo` reports `PLUGIN_STATE_DRAINING`, `CanProvide` returns
   false, and `PrepareImage` declines every image, so clients pull new images
   themselves.
2. Idle images are unmounted at once.
3. The workloads that have holders should cycle, so their clients release the
   holders. Each image is unmounted when its last holder is released.
4. When the last holder is released, or the drain timeout passes, the plugin
   stops serving and writes `/run/ate/drain-complete`.

A FUSE-backed provider must not exit while workloads read its mounts. Its
container can run a `preStop` hook that waits for the drain-complete file, with
a termination grace period longer than the drain timeout.

## On-disk layout

```
/var/lib/ate/image-provider-cache/<provider>/   the driver's work dir
├── version                                     layout version and generation
└── <image key>/                                one per canonical image ref
    ├── image.json                              the image, for a restarted plugin
    ├── holders.json                            the image's holders
    └── rootfs/                                 overlay of the layers, if several

<mount root>/<provider>/<image key>/            read-only bind mount of the
                                                image's root filesystem
```

A plugin that finds a different layout version in its work dir removes the
image directories in it at startup. So does one started with another
`WithWorkDirGeneration`. If it cannot remove one, it exits with an error and
tries again on the next start.
