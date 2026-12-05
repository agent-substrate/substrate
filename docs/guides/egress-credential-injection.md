---
title: "Egress Credential Injection"
linkTitle: "Egress Credential Injection"
weight: 10
description: >
  Put secrets into an actor's outbound HTTPS requests without the actor ever holding them.
---

# Egress credential injection

Egress credential injection puts a secret into an actor's outbound HTTP and
HTTPS requests without the actor ever holding it. It works on requests the
egress gateway can read: cleartext HTTP that an `http` rule in the actor's
`EgressPolicy` allows, and HTTPS that an `https` rule allows. An `https` rule
has the gateway terminate the actor's TLS for the names it lists and
re-originate it (see [egress-trust-bundle.md](egress-trust-bundle.md)).

When the rule carries a `replaceHeaders` effect and the actor's request
includes a header it names, the gateway resolves the referenced credential
from a **credential provider** and replaces the header's value with it (for
example `Authorization: Bearer <token>`) before the request leaves the
cluster.

The actor never holds the secret. It sends the header with a placeholder
value, which the gateway discards, so it cannot read, snapshot, or exfiltrate
the secret, nor choose the value that leaves the cluster.

The gateway can also inject an **actor JWT** in place of a stored secret: a
token that ateapi mints for the actor making the request, which an upstream
that trusts Substrate's issuer can verify. See [Actor JWTs](#actor-jwts).


## When you need this

Actors call APIs that need bearer tokens or API keys, and those secrets must
stay out of the actor's filesystem, environment, and snapshots. Other APIs
need to know which actor is calling and accept a signed token that says so;
for those, inject an actor JWT.

Injection is supported on HTTP and HTTPS requests allowed by an `http` or
`https` rule with credential replacement effects. For HTTPS, the actor must
trust the gateway CA — see [egress-trust-bundle.md](egress-trust-bundle.md).

## How it works

```mermaid
flowchart LR
    actor["Actor"]
    gateway["Egress gateway<br/>applies the EgressPolicy"]
    provider["Credential provider"]
    store[("Secret store")]
    ateapi["ateapi"]
    upstream["Upstream API"]

    actor -->|"HTTPS request,<br/>placeholder header"| gateway
    gateway -->|"credentialUri:<br/>fetch credential<br/>for this actor"| provider
    provider -->|"authorize, then read"| store
    gateway -->|"actorJwt:<br/>mint a JWT<br/>for this actor"| ateapi
    gateway -->|"request with<br/>the credential"| upstream
```

1. The actor makes an HTTPS request, sending the header the policy names with
   a placeholder value. For a name an `https` rule lists, the gateway
   terminates the actor's TLS — the actor trusts the gateway CA through a
   projected trust bundle — and decides the decrypted request against the
   actor's `EgressPolicy`.
2. If the deciding rule has `replaceHeaders` and the request carries one of
   those headers, the gateway asks the credential provider for the credential
   that header names.
3. The provider decides whether that actor may have that credential, reads it
   from its secret store, and returns it. The provider is the **only**
   component in the path with access to secret storage — the gateway never
   reads secrets at rest.
4. The gateway replaces the placeholder with the credential and sends the
   request on to the origin over a new TLS connection.

For an actor JWT, steps 2 and 3 go to ateapi instead of a credential provider:
the gateway asks ateapi to mint a token for the actor, or reuses one it minted
earlier.

The reference k8s secret provider, `cmd/credential-provider/kubernetes-secrets`, resolves
Kubernetes Secrets and is the one [For cluster admins](#for-cluster-admins)
deploys.

## The policy

Injection is declared in the `effects` of an `http` or `https` rule. This policy allows
HTTPS to `api.example.com` on port 443, the default, and replaces the actor's
`Authorization` header with a credential:

```yaml
rules:
- https:
    hostnames: ["api.example.com"]
    effects:
      replaceHeaders:
      - header: Authorization
        prefix: "Bearer "
        credentialUri: ate-secret://k8s.io/default/ns1/example-api/token
```

The actor then sends the header with any placeholder value:

```bash
curl -H 'Authorization: placeholder' https://api.example.com/v1/items
```

This URI names the sample Secret deployed under [Enable it](#enable-it). The
install's namespace policy grants nothing, so the actor gets a 403 until a
cluster admin grants its atespace access to the `ns1` namespace.

* `header` names the request header to replace.
* `prefix` is prepended verbatim to the credential — include the separator,
  e.g. `"Bearer "` with the trailing space.
* `credentialUri` names the credential; see [Credential URIs](#credential-uris).

### Credential URIs

A credential URI has the form
`ate-secret://<provider-class>/<provider-specific-tail>`. The
host names the provider that resolves it, and the provider interprets the
path. The API requires the host to be a DNS-1123 subdomain and the path to
have at least two non-empty segments, and allows at most 1024 characters. It
rejects a port, userinfo, query, fragment, percent-encoding, `.` or `..`
segment, or trailing slash. A URI the provider refuses denies the request with
403.

* **Kubernetes Secrets** (provider class `k8s.io`) — see
  [The reference provider](#the-reference-provider).
* **Google Cloud Secret Manager** (provider class
  `secretmanager.googleapis.com`) — see its
  [README](https://github.com/agent-substrate-plugins/credprovider-gcp-secret-manager#credential-uris).

### Actor JWTs

An entry can set `actorJwt` in place of `credentialUri`. The gateway then puts
the prefix and a JWT that ateapi minted for the actor into the header. No
credential provider is involved, so this works on a gateway installed with
`--credential-provider='{"enabled":false}'`.

```yaml
rules:
- https:
    hostnames: ["api.example.com"]
    effects:
      replaceHeaders:
      - header: Authorization
        prefix: "Bearer "
        actorJwt:
          audiences: ["https://api.example.com"]
          expirationSeconds: 900
```

* `audiences` become the token's `aud` claim: 1 to 16 distinct values, each
  up to 512 characters. Use the value the upstream checks the audience
  against.
* `expirationSeconds` is the token's lifetime, from 300 to 3600 seconds, with
  no default.
* An entry sets exactly one of `credentialUri` and `actorJwt`.

The token's `sub` is `actor/<atespace>/<actor-name>`, and its `iss` is the
issuer the install gave ateapi (`ACTOR_JWT_ISSUER`). It also names the actor's
atespace, name, and UID. ateapi signs it with the install's actor JWT signing
key, which `kubectl ate admin` rotates (see the
[kubectl-ate README](../reference/kubectl-ate.md)).

The gateway reuses a token for the same actor, audiences, and lifetime until a
third of its lifetime is left, so the upstream always gets a token with at
least that much time remaining: 300 seconds for the 900-second lifetime above.
Concurrent requests that need the same token share one mint.

### (Preview) Client certificates

Preview gate: [`EgressClientCertificates`](../reference/preview-gates.md#egressclientcertificates)

An `https` rule can set `tlsEffects.clientCertificate` to have the gateway
present a client certificate when it opens TLS to the origin. Turn the gate on
after the upgrade finishes: a gateway from an earlier release sends the request
without the certificate.

```yaml
rules:
- https:
    hostnames: ["api.example.com"]
    tlsEffects:
      clientCertificate:
        actorCertificate:
          keyType: ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P256
```

* `actorCertificate`: ateapi issues a certificate for a key the gateway
  generates. It carries the actor's SPIFFE ID; see
  [`MintActorCertificate`](../reference/api-guide.md#mintactorcertificate).
  The gateway caches it per actor name and UID, and renews it before it
  expires.
* `credentialProviderBundle.credentialUri` fetches a PEM private key and
  certificate chain, leaf first, from a credential provider, as for headers.

When the same rule also injects an `actorJwt`, the token is bound to the
certificate; see [actor JWTs](actor-jwts.md#claims). Requests that present
different certificates never share a connection to the origin.

## What the gateway does

| Situation | Outcome |
|---|---|
| Request decided by an `http` or `https` rule, carries the header, provider configured, credential resolves | Header value replaced with the credential; request re-originated upstream |
| Request decided by an `http` or `https` rule, does not carry the header | Forwarded unchanged; no credential is fetched |
| Request decided by an `http` or `https` rule, carries the header, no provider configured (`--credential-provider='{"enabled":false}'`) | **500** (Envoy) or **403** (agentgateway), fail closed |
| Secret missing, or namespace not authorized for the atespace | **403**, fail closed |
| Provider unreachable or timed out | **503**, fail closed but retryable |
| Provider returns an empty credential, or one containing control characters | **503**, fail closed |
| URI names a provider class this gateway does not serve; unusable header name; unparseable URI | **500** (Envoy) or **403** (agentgateway), fail closed |
| Request decided by an `http` or `https` rule, carries the header of an `actorJwt` entry, mint succeeds | Header value replaced with the prefix and the actor's JWT, with or without a provider |
| `actorJwt` entry, the actor no longer exists | **403**, fail closed |
| `actorJwt` entry, ateapi unreachable or timed out | **503**, fail closed but retryable |
| `actorJwt` entry, any other mint failure | **500** (Envoy) or **403** (agentgateway), fail closed |
| Request decided by a rule with a client certificate, gateway started without `--client-cert-sds-uds-path` | **500**, fail closed |
| `actorCertificate`, the actor no longer exists, or was deleted and recreated since the tunnel opened | **403**, fail closed |
| `actorCertificate`, ateapi unreachable or timed out | **503**, fail closed but retryable |
| `actorCertificate`, any other mint failure | **500**, fail closed |
| `credentialProviderBundle` client certificate that is not a PEM key and chain, is outside its validity period, or has a key Envoy cannot load | **503**, fail closed |

A request that does not carry the header skips injection. On an HTTP or HTTPS
request that carries it, any failure to produce the credential, including
having no provider, denies the request rather than letting it out without
the credential.

## For cluster admins

### Enable it

**1. The gateway.** The provider is selected when the egress gateway is
deployed, with `deploy ate-system` or `deploy atenet`, for either the Envoy
or agentgateway dataplane. The selection is required: an install that wants
no injection says so with `{"enabled":false}`.

```bash
go run ./cmd/ate-setup deploy atenet --credential-provider='{"name":"k8s.io"}'
```

`--credential-provider` (or `ATE_CREDENTIAL_PROVIDER` when the flag is
absent) is a JSON object with these keys, or a JSON array of such objects to
select several providers; any other key is an error:

| Key | Value |
|---|---|
| `enabled` | Defaults to `true`. `false` turns injection off, and then no other key is allowed. An array entry can't be `false` |
| `name` | Required unless `enabled` is `false`. A DNS name: `k8s.io` for the bundled Kubernetes Secrets provider, or the name of a provider you deploy, which is the host of the `ate-secret://` URIs it serves, e.g. `vault.example.com` for `ate-secret://vault.example.com/...`. Names in an array must differ. A policy URI naming no configured provider fails closed |
| `address` | The `host:port` the gateway dials the provider at. Required for a provider you deploy; optional with `k8s.io`, where it defaults to the bundled provider's Service, `k8s-credential-provider.ate-system.svc:50051` |

For example:

```bash
--credential-provider='{"name":"k8s.io"}'
--credential-provider='{"enabled":false}'
--credential-provider='{"name":"vault.example.com","address":"vault-provider.ate-system.svc:50051"}'
--credential-provider='[{"name":"k8s.io"},{"name":"vault.example.com","address":"vault-provider.ate-system.svc:50051"}]'
```

**2. The provider.** With `k8s.io` among the providers, the install deploys the Kubernetes Secrets
provider itself, from `manifests/egress-credential-injection/`, and waits for
it alongside the gateway. The install applies:

* the provider's ServiceAccount, its Deployment and its Service in
  `ate-system`;
* a ClusterRole and ClusterRoleBinding that let it read Secrets in every
  namespace, and list and watch namespaces;
* the `k8s-credential-provider-namespace-policy` ConfigMap, only when it is
  absent (see below); and
* a NetworkPolicy that admits only the egress gateway's pods
  (`app: atenet-egress`), on the provider's gRPC port. Every other connection
  to the provider pods is dropped. The NetworkPolicy takes effect only on a
  cluster whose network plugin enforces NetworkPolicy. Elsewhere the provider's
  check of the gateway's client certificate is the only restriction.

A selection without `k8s.io`, including `{"enabled":false}`, removes a bundled
provider an earlier install left behind, NetworkPolicy included. A provider of
your own is yours to deploy, and until something serves the configured address
every matching injection rule fails closed with 503.

The provider enforces an atespace→namespace authorization policy, the
`k8s-credential-provider-namespace-policy` ConfigMap in `ate-system`. The install creates
it empty, granting nothing, and only when it is absent, so a redeploy keeps
edits. Grant each atespace the namespaces whose Secrets it may resolve:

```bash
kubectl -n ate-system edit configmap k8s-credential-provider-namespace-policy
```

```yaml
  namespace-policy.yaml: |
    policies:
    - atespace: team-a
      allowedNamespaces:
      - ns1
```

A policy can carry an `ownNamespaceSelector` (a Kubernetes label selector) in
place of `atespace` and `allowedNamespaces`. Each namespace it matches may be
read by the atespace of the same name, and by no other, which suits a platform
that creates one namespace and one atespace per tenant at run time:

```yaml
  namespace-policy.yaml: |
    policies:
    - ownNamespaceSelector:
        matchExpressions:
        - key: example.com/tenant
          operator: Exists
```

The provider watches namespaces only when a policy has one, and matches each
request against the namespace's current labels, so a namespace created,
labeled, unlabeled or deleted later is granted or refused without a restart.
A `secretSelector` narrows a selected grant as it narrows a listed one.

The provider rereads the policy when the kubelet updates the mounted ConfigMap,
which can take a minute or so; no restart is needed. If the edited policy fails
to parse, the provider logs the error and keeps enforcing the previous one;
`/statusz` on the provider shows the error and the grants in force.

After an edit, check that the provider enforces the new policy. The `/statusz`
page listens on the pod's loopback address, port 4040, so reach it through a
port-forward:

```bash
kubectl -n ate-system port-forward deployment/k8s-credential-provider 4040:4040
```

Then, from another terminal, open `http://localhost:4040/statusz`, or read the
JSON form:

```bash
curl -s 'http://localhost:4040/statusz?format=json' | jq '{policy_grant_details, policy_error}'
```

`policy_grant_details` lists the namespaces each atespace is granted, with any
`secretSelector` labels. Once it shows your edit and `policy_error` is null,
the new policy is in force.

For a first smoke test, grant your actor's atespace `ns1` as above and apply a
sample secret that the URI in the sample policy resolves to:

```bash
kubectl apply -f manifests/egress-credential-injection/sample-secret.yaml
```

**3. The actors.** Actors can now add `replaceHeaders` effects to their
`http` or `https` rules, as described under [The policy](#the-policy). An
actor with `https` rules also needs the projected egress trust bundle to do
TLS through the gateway at all (see
[egress-trust-bundle.md](egress-trust-bundle.md)). Actor JWT entries need no
provider; ateapi signs them with a key that every install creates.

### Verify

Confirm the provider is ready and its NetworkPolicy is in place:

```bash
kubectl -n ate-system rollout status deployment/k8s-credential-provider
kubectl -n ate-system get networkpolicy k8s-credential-provider
```

Then give an actor an `https` rule for `httpbin.org` that replaces a header,
have it request `https://httpbin.org/headers` with that header set to a
placeholder, and look for the credential in the echoed response.

On the Envoy dataplane, the gateway's `ext-proc` container logs why a request
was denied:

```bash
kubectl -n ate-system logs deployment/atenet-egress -c ext-proc | grep 'egress denied'
```

### Origins signed by a private CA

For an `https` rule the gateway opens its own TLS connection to the origin. It
verifies the origin's certificate and hostname against the public roots in the
gateway image, so a request to an origin signed by a private CA fails.

On the Envoy dataplane, `--egress-upstream-ca-bundle-configmap` **replaces** those
roots with a PEM bundle from a ConfigMap in `ate-system`. It takes the
ConfigMap's name and reads its `ca.crt` key, or takes `NAME/KEY` to read
another key.

```bash
# The public roots in the gateway image, read from a running install.
kubectl -n ate-system exec deployment/atenet-egress -c envoy -- \
  cat /etc/ssl/certs/ca-certificates.crt > public-roots.pem
cat public-roots.pem private-ca.pem > ca.crt
kubectl -n ate-system create configmap egress-roots --from-file=ca.crt
go run ./cmd/ate-setup deploy atenet --credential-provider='{"name":"k8s.io"}' \
  --egress-upstream-ca-bundle-configmap=egress-roots
```

The deploy checks the ConfigMap before it applies anything: the key must hold
only PEM X.509 certificates. The check is stricter than Envoy. It refuses a
certificate that Go's `crypto/x509` cannot parse, such as a root with a
negative serial number in some operating systems' bundles. On a new install
create the `ate-system` namespace and the ConfigMap first.

- The bundle replaces the public roots. Include them if actors also reach
  public origins through `https` rules.
- The public roots in the bundle are a snapshot of the gateway image. After an
  upgrade that changes the gateway's Envoy image, read them again with the
  first command above, rebuild `ca.crt` and update the ConfigMap. A stale
  bundle lacks the roots the new image added and still trusts the ones it
  removed.
- The gateway trusts the bundle for every actor and every `https` origin.
  Whoever holds a CA in it can issue a certificate the gateway accepts for any
  hostname.
- To rotate a CA, update the ConfigMap. The gateway reloads it without a
  restart once kubelet syncs the volume. Add the new CA before the origin
  switches certificates, and remove the old one afterwards.
- The deploy check does not run when the ConfigMap changes. A running gateway
  keeps the previous bundle if the new one fails to load. A gateway pod that
  starts on a bundle it cannot load fails every request under an `https` rule
  until the ConfigMap holds one it can. Envoy skips a certificate it cannot
  read, such as an indented block, without an error.
- An API may replace this setting.

### Operational notes

**Transient 503s right after (re)deploying the provider.** The gateway keeps a
long-lived gRPC channel to the provider. If the provider's Service was deleted
and recreated, the channel can sit in connect backoff for up to a couple of
minutes before re-resolving; injection fails closed with 503 (deliberately
retryable) until it reconnects.

**Actor JWTs follow the actor's name.** The gateway caches tokens by actor
name. An actor that is deleted and recreated under the same name can get its
predecessor's token until that token's refresh point, up to two thirds of its
lifetime, and that token's UID claim names the old actor.

**The reference provider caches Secrets.** It reuses each Secret it reads for
`--secret-cache-ttl` (10s by default; 0 disables the cache). A rotated value,
a label change, or a deleted Secret can take that long to take effect. The
namespace policy is checked on every fetch.

**Scope of the reference provider's RBAC.** The sample deployment grants read
on Secrets cluster-wide so the policy may name any namespace; a production
deployment should scope this to the namespaces the provider is allowed to
serve (see the note in `k8s-credential-provider.yaml`).

## For credential provider developers

### The plugin API

The provider is a plugin: any gRPC service that implements
`CredentialProvider.FetchSecret` (`api/credprovider/v1/credprovider.proto`)
can back injection. To bring your own — reading HashiCorp Vault, Google Secret
Manager, or any other secret store — implement the API under your own provider
class (the URI host, e.g. `ate-secret://vault.example.com/...`), then have a
cluster admin point the gateway at it with
`--credential-provider='{"name":"vault.example.com","address":"<host>:<port>"}'`.
A gateway can front several providers, one per class. It sends each URI to the
provider its host names, and a policy URI naming no configured class fails
closed rather than being sent to the wrong provider.

The gateway reads only the URI host, to pick the provider the URI targets. The
provider interprets the path, within the rules under
[Credential URIs](#credential-uris).

[credprovider-gcp-secret-manager](https://github.com/agent-substrate-plugins/credprovider-gcp-secret-manager) is such a provider for Google Cloud Secret Manager.

**Trust model.** The gateway dials the provider over mTLS with its own pod
identity, `spiffe://cluster.local/ns/ate-system/sa/atenet-egress`, and every
`FetchSecretRequest` carries the SPIFFE ID of the actor the gateway verified.
A provider should:

* accept only callers presenting the gateway's identity — the reference
  provider requires a client certificate chaining to the pod-identity trust
  bundle and pins that URI SAN on every connection; and
* enforce an actor-scoped authorization on the asserted actor SPIFFE ID — the
  gateway attests *which* actor is asking, but what that actor may resolve is
  the provider's decision.

**Status codes.** The gateway maps a `FetchSecret` failure onto the actor's
request: `NotFound` and `PermissionDenied` deny with 403 (retrying cannot
succeed); `Unavailable` and `DeadlineExceeded` fail closed with a retryable
503; any other code denies with 403.

### The reference provider

`cmd/credential-provider/kubernetes-secrets` is a working example to start
from. It resolves URIs of the `k8s.io` class,
`ate-secret://k8s.io/default/<namespace>/<secret>/<key>`, to Kubernetes Secret
values, and enforces a **default-deny atespace→namespace policy**, read from
the `k8s-credential-provider-namespace-policy` ConfigMap: an actor's atespace
may only resolve Secrets in namespaces explicitly granted to it.

## See also

* [egress-trust-bundle.md](egress-trust-bundle.md) — the actor-side trust
  projection needed for HTTPS injection.
* `demos/egress/README.md` — how tunneled egress, actor identity, and policy
  authorization fit together.
* `api/credprovider/v1/credprovider.proto` — the provider plugin API and
  its trust model.
* `cmd/credential-provider/kubernetes-secrets` — the reference provider.
* `internal/e2e/suites/egresscredinject` — the e2e suite, run against a
  cluster installed with `--credential-provider='{"name":"k8s.io"}'`.
