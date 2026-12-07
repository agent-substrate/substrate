---
title: "MITM Egress Interception"
linkTitle: "MITM Trust Bundle"
weight: 9
aliases:
  - "/docs/security/egress-security/"
description: >
  Configure actors to trust the egress gateway's MITM CA for HTTPS header and credential injection.
---

# Enabling man-in-the-middle (MITM) interception for Actor Egress policy

## Overview

Substrate has special handling for traffic leaving actors --- it is routed
through the egress gateway.  Connections that use TLS (likely the vast majority
of your traffic to external destinations, like requests to google.com) require
special configuration inside your actor in order to successfully establish the
TLS connection.

The exact needed configuration is slightly different depending on whether you
are using `tls_passthrough` (no interception) rules, or `https` (interception)
rules.  This doc gives you a recipe for configuring your actors that will work
for both scenarios.

Connections allowed via a `tls_passthrough` rule are just forwarded through the
egress gateway, with no modifications.  The TLS connections are established
directly between the actor and the external destination, so the egress gateway
has no visibility into the connection (beyond metadata such as the destination).

Connections allowed via an `https` rule have TLS terminated at the egress
gateway, so that the gateway can inspect the requests and inject credentials.
The gateway then open a new TLS connection to the real destination, and sends
the modified requests.

The egress gateway does the TLS termination using server certificates it mints
on-the-fly using a built-in CA.  In order for the interception to work, the code
you run inside the actor must be explicitly configured to trust this built-in
CA.  Substrate can automatically inject the root certificates for this CA into
the actor's filesystem using a SystemInfo volume with a TrustBundle data source.

Note: DNS traffic from the actor (both TCP and UDP) is not forwarded to the
gateway. Instead, the sandbox's DNS relay forwards a query to the worker pod's
resolvers, which are the host cluster's configured DNS servers, only when the
queried hostname matches a host or host wildcard in the actor's egress policy:
queries from an actor without a policy, or for a hostname not matched by any
rule, are answered `NXDOMAIN`.

## Configuring a workload to trust public and man-in-the-middle CAs

Add a `systemInfo` volume with a `trustBundle` data source to the actor
template (the manifest you pass to `kubectl ate create actor-template -f`),
and mount it in each container that makes TLS connections:

```yaml
metadata:
  atespace: my-atespace
  name: my-actor
containers:
- name: app
  image: registry.example.com/app@sha256:<digest>
  volumeMounts:
  - name: system-info
    mountPath: /run/ate/egress-trust-bundle
volumes:
- name: system-info
  systemInfo:
    dataSources:
    # This file will contain trust anchors for both the MITM CA and standard
    # public WebPKI CAs, meaning it will work for actors that use `https` rules,
    # `tls_passthrough` rules, or a mix.
    - trustBundle:
        names:
        - egress-mitm.ate.dev
        - system-roots.ate.dev
        path: trust-bundle.pem
resources:
  limits:
    cpuMillicores: 1000
    memoryBytes: 536870912
```

Substrate only offers a few built-in trust bundles with well-known names:
* `egress-mitm.ate.dev` — the egress gateway CA.
* `system-roots.ate.dev` — A selection of public CA root certificates provided
  by Substrate.  In official Substrate images, this is the Mozilla Root Store as
  shipped on Debian (consumed via the distroless-static base image).

You then need to configure your application to use the trust-bundle file.  In
general, this is application specific, but many runtimes respect the
SSL_CERT_FILE environment variables.  Here are some common scenarios and the
configuration they support:

| Runtime/Library | Setting | Notes |
|---|---|---|
| Go | SSL_CERT_FILE=/run/ate/egress-trust-bundle/trust-bundle.pem |  |
| Python (most things) | SSL_CERT_FILE=/run/ate/egress-trust-bundle/trust-bundle.pem | Anything using OpenSSL's default paths: `ssl`, `urllib`, `aiohttp`, `psql` ... |
| Python (requests) | REQUESTS_CA_BUNDLE=/run/ate/egress-trust-bundle/trust-bundle.pem | |
| pip (uses requests) | REQUESTS_CA_BUNDLE=/run/ate/egress-trust-bundle/trust-bundle.pem | |
| Node.js | NODE_EXTRA_CA_CERTS=/run/ate/egress-trust-bundle/trust-bundle.pem | |
| Deno | DENO_CERT=/run/ate/egress-trust-bundle/trust-bundle.pem | |
| curl | SSL_CERT_FILE=/run/ate/egress-trust-bundle/trust-bundle.pem ||
| git (HTTPS remotes) | GIT_SSL_CAINFO=/run/ate/egress-trust-bundle/trust-bundle.pem ||

Note: If your application relies on an additional private CA built into the
system trust store of your base container image (for example, if your enterprise
setup has an additional layer of TLS man-in-the-middle for traffic leaving your
network), then you will find that whether or not it is respected depends on the
software you are running inside your actor.  For example, Deno and Python
requests treat their environment variable overrides as *completely replacing*
the system trust store, where as most things that support SSL_CERT_FILE treat it
as *additive* to the system trust store.  If you need to support this scenario,
you will need to use an entrypoint wrapper to build a file containing the
substrate-provided roots along with your custom roots (or directly configure
this setup in your application's startup logic).    See the [example](#example-entrypoint-wrapper-for-custom-roots) below.

## Example entrypoint wrapper for custom roots

```sh
#!/bin/sh
set -eu
sys=/etc/ssl/certs/ca-certificates.crt   # RHEL family: /etc/pki/tls/certs/ca-bundle.crt
ca=/run/ate/egress-trust-bundle/trust-bundle.pem
out=/tmp/ca-bundle.pem
{ cat "$sys"; echo; cat "$ca"; } > "$out"
export SSL_CERT_FILE="$out" REQUESTS_CA_BUNDLE="$out" CURL_CA_BUNDLE="$out" GIT_SSL_CAINFO="$out" PIP_CERT="$out"
export NODE_EXTRA_CA_CERTS="$ca" DENO_CERT="$ca"
exec "$@"
```

Note: Do not bake the bundle into the image at build time. It will tie the image to one cluster's CA and breaks on rotation.

## Verify

`demos/egress/egress-template.yaml.tmpl` is a complete working template that
does exactly this. Deploy it:

```bash
go run ./cmd/ate-setup deploy demo egress
```

Then drive an actor's egress at an HTTPS URL an `https` rule allows and
confirm it returns a response rather than a certificate error. The minted leaf
chains to no public root, so a `200` is positive evidence that the projected
bundle did the validating.

## Operational notes

* Problems with trust bundles will block actor startup.  Error messages:
  - `... unknown trust bundle "foo"`: You tried to use an unknown trust bundle name.
  - `... trust bundle "egress-mitm.ate.dev": ClusterTrustBundle "egress-mitm.ate.dev:mitm:primary-bundle" not found`: Your substrate installation is misconfigured.
    With `--no-atenet-egress`, a deploy creates no Secret `egress-mitm-ca-pool`, and without that Secret this bundle does not exist.
* Certificate errors are likely problems with the actor, not the gateway: If you
  see an error message like `... certificate signed by unknown authority ...`,
  the most likely cause is that your actor is not configured to trust the MITM
  CA correctly.
* This CA configuration does not help the actor authenticate to the destination.
  For that, refer to our documentation on egress credential injection. 

## See also

* [API Configuration Guide](../reference/api-guide.md) — the full `systemInfo` volume
  reference.
* `demos/egress/README.md` — how tunneled egress and actor-identity
  authentication fit together.
* `cmd/atenet/internal/router/README.md` — the gateway side of the MITM leg.
