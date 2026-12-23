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
that trusts Substrate's issuer can verify. See [Actor JWTs](#actor-jwts). Or
it can exchange that JWT at an OAuth 2.0 token endpoint and inject the access
token it gets back. See [Token exchange](#token-exchange).


## When you need this

Actors call APIs that need bearer tokens or API keys, and those secrets must
stay out of the actor's filesystem, environment, and snapshots. Other APIs
need to know which actor is calling and accept a signed token that says so;
for those, inject an actor JWT. APIs that take their own OAuth access tokens,
such as Google Cloud's, can get one for the actor through token exchange.

Injection is supported on HTTP and HTTPS requests allowed by an `http` or
`https` rule with credential replacement effects (for token exchange, the
configured `tokenUrl` is always `https`). For HTTPS rules, the actor must
trust the gateway CA — see [egress-trust-bundle.md](egress-trust-bundle.md).

## How it works

```mermaid
flowchart LR
    actor["Actor"]
    gateway["Egress gateway<br/>applies the EgressPolicy"]
    provider["Credential provider"]
    store[("Secret store")]
    ateapi["ateapi"]
    sts["Token endpoint"]
    upstream["Upstream API"]

    actor -->|"HTTPS request,<br/>placeholder header"| gateway
    gateway -->|"credentialUri:<br/>fetch credential<br/>for this actor"| provider
    provider -->|"authorize, then read"| store
    gateway -->|"actorJwt:<br/>mint a JWT<br/>for this actor"| ateapi
    gateway -->|"tokenExchange:<br/>exchange that JWT"| sts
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
earlier. For a token exchange, the gateway then posts that JWT to the token
endpoint and injects the access token it returns.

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
* An entry sets exactly one of `credentialUri`, `actorJwt`
  ([Actor JWTs](#actor-jwts)), and `tokenExchange`
  ([Token exchange](#token-exchange)).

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

The token's `sub` is `actor/<atespace>/<actor-name>`, and its `iss` is the
issuer the install gave ateapi (`ACTOR_JWT_ISSUER`). It also names the actor's
atespace, name, and UID. ateapi signs it with the install's actor JWT signing
key, which `kubectl ate admin` rotates (see the
[kubectl-ate README](../reference/kubectl-ate.md)).

The gateway reuses a token for the same actor, audiences, and lifetime until a
third of its lifetime is left, so the upstream always gets a token with at
least that much time remaining: 300 seconds for the 900-second lifetime above.
Concurrent requests that need the same token share one mint.

### Token exchange

An entry can set `tokenExchange` instead. The gateway mints an actor JWT,
exchanges it at an OAuth 2.0 token exchange endpoint
([RFC 8693](https://www.rfc-editor.org/rfc/rfc8693)), and puts the prefix and
the returned token into the header. Like `actorJwt`, it needs no credential
provider.

```yaml
rules:
- https:
    hostnames: ["storage.googleapis.com"]
    effects:
      replaceHeaders:
      - header: Authorization
        prefix: "Bearer "
        tokenExchange:
          tokenUrl: https://sts.googleapis.com/v1/token
          subjectActorJwt:
            audiences:
            - https://iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/ate/providers/actors
            expirationSeconds: 3600
          audiences:
          - //iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/ate/providers/actors
          scopes: ["https://www.googleapis.com/auth/cloud-platform"]
          requestedTokenType: urn:ietf:params:oauth:token-type:access_token
```

* `tokenUrl` is the endpoint, up to 2048 characters: an `https` URL with a
  DNS hostname and no userinfo, query, or fragment. The gateway dials it
  directly on the actor's behalf, so the actor's policy does not need a rule
  allowing the token endpoint.
* `subjectActorJwt` configures the minted actor JWT sent as `subject_token`
  (`audiences` and `expirationSeconds`, with the same rules as `actorJwt`).
  Its `audiences` identify the token endpoint and are configured independently
  of the exchange request's `audiences`.
* `resources` is optional: up to 16 distinct absolute URIs without fragments
  (up to 2048 characters each), each sent as a separate `resource` form
  parameter.
* `audiences` is optional: up to 16 distinct target service names (up to 512
  characters each), each sent as a separate `audience` form parameter.
* `scopes` is optional: up to 16 distinct values, each up to 256 printable
  ASCII characters without spaces, `"`, or `\`. They go in one
  space-separated `scope` parameter.
* `requestedTokenType` is optional (up to 512 characters): the RFC 8693
  `requested_token_type` parameter, omitted from the form post when empty.
* `additionalParameters` is optional: up to 16 `{key, value}` form entries
  (`key` up to 128 characters, `value` up to 2048 characters) for non-secret
  endpoint-specific parameters such as Google Cloud STS `options`. Keys may
  repeat; reserved RFC 8693 parameter names (`grant_type`, `subject_token`,
  `subject_token_type`, `actor_token`, `actor_token_type`, `resource`,
  `audience`, `scope`, `requested_token_type`) are rejected.

The gateway posts an RFC 8693 request with
`grant_type=urn:ietf:params:oauth:grant-type:token-exchange` and
`subject_token_type=urn:ietf:params:oauth:token-type:jwt`, plus the optional
fields set in the policy. Some endpoints, such as Google Cloud STS, end the
exchanged token when the subject JWT expires, so `subjectActorJwt.expirationSeconds`
also bounds how long the exchanged token lives. The gateway sends no client
credentials and no `actor_token`, so it works only with endpoints that accept
an unauthenticated exchange. Endpoints that require client authentication
aren't supported, and neither are AWS STS and Microsoft Entra, which use their
own protocols. The gateway follows no redirects and ignores proxy environment
variables. It accepts a response only with a non-empty `access_token` of
printable ASCII, an `issued_token_type` matching `requestedTokenType` when
both are present, a `token_type` (when present) of `Bearer` (or `N_A` when a
non-access token is requested or issued), and a positive `expires_in` when
present. It verifies
the endpoint against the system roots, plus any CA an admin adds (see
[Private token endpoints](#private-token-endpoints)).

The gateway reuses an exchanged token for the same actor and `tokenExchange`
configuration until a third of its lifetime or 30 seconds remains, whichever
comes first, or for 60 seconds when the response has no `expires_in`. It
doesn't cache a token with 30 seconds or less to live.
Concurrent requests that need the same token share one exchange. A request
waits at most four seconds for all its injections, including this one, but
the exchange keeps going for up to ten, so a slow endpoint still fills the
cache for the next request.

#### Google Cloud Workload Identity Federation

Google Cloud's Security Token Service accepts an unauthenticated exchange. To
use the policy above, create a workload identity pool and an OIDC provider
that trusts the actor JWT issuer and admits only actor tokens:

```bash
gcloud iam workload-identity-pools providers create-oidc PROVIDER \
  --project=PROJECT --location=global --workload-identity-pool=POOL \
  --issuer-uri="$ISSUER" \
  --attribute-condition="assertion.sub.startsWith('actor/') && 'actor.ate.dev' in assertion" \
  --attribute-mapping="google.subject=assertion.sub.extract('actor/{actor}'),attribute.atespace=assertion['actor.ate.dev'].atespace"
```

1. `$ISSUER` is the actor JWT issuer, set by the `actorJWT.issuer` install
   setting (see [operator-install.md](operator-install.md)). Google Cloud
   reads the signing keys through the issuer's discovery document; to serve
   it publicly, see [actor-jwt-federation.md](actor-jwt-federation.md). If the
   issuer isn't publicly reachable, as the default `https://idp.<namespace>.svc`
   isn't, upload the JWK set from `<issuer>/openid/v1/jwks` instead with
   `--jwk-json-path`. An upload holds at most 8 keys and replaces the previous
   one, so upload it again after each `kubectl ate admin add-jwt-key` (before
   the new key signs anything) and after each `kubectl ate admin remove-jwt-key`.
   [actor-jwt-key-rotation.md](actor-jwt-key-rotation.md) has the rotation
   steps and the waits between them.
2. Set `subjectActorJwt.audiences` to the provider's default allowed audience,
   `https://iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL/providers/PROVIDER`,
   and `subjectActorJwt.expirationSeconds` to `3600` (STS caps the federated
   token at the subject JWT's expiry). Set the exchange's `audiences` to the
   provider's resource name without `https:`,
   `//iam.googleapis.com/projects/PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL/providers/PROVIDER`,
   and set `requestedTokenType` to
   `urn:ietf:params:oauth:token-type:access_token` (STS requires it).
3. The attribute condition admits only actor tokens. The same issuer signs
   tokens for workers acting for an actor, whose `sub` is
   `worker-for-actor/<atespace>/<name>`; the condition keeps them out of the
   pool. The mapping strips the `actor/` prefix from the `sub`,
   `actor/<atespace>/<name>`, because Google Cloud limits `google.subject` to
   127 characters. Atespace and actor names are each at most 63 characters, so
   `<atespace>/<name>` always fits.
4. Grant roles to
   `principal://iam.googleapis.com/projects/<project-number>/locations/global/workloadIdentityPools/<pool>/subject/<atespace>/<name>`
   for one actor, or to
   `principalSet://iam.googleapis.com/projects/<project-number>/locations/global/workloadIdentityPools/<pool>/attribute.atespace/<atespace>`
   for an atespace. Don't grant the whole pool. Any atespace can have the
   gateway mint its actors a JWT for any audience, so the audience doesn't
   keep other tenants out.

STS requires a scope, such as `https://www.googleapis.com/auth/cloud-platform`.
It returns a federated token, which works with services that support direct
resource access. The gateway doesn't impersonate a service account.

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
          keyType: ACTOR_CERTIFICATE_KEY_TYPE_ECDSA_P384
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
| Secret missing, or the atespace is not allowed to use it | **403**, fail closed |
| Provider unreachable or timed out | **503**, fail closed but retryable |
| Provider returns an empty credential, or one containing control characters | **503**, fail closed |
| URI names a provider class this gateway does not serve; unusable header name; unparseable URI | **500** (Envoy) or **403** (agentgateway), fail closed |
| Request decided by an `http` or `https` rule, carries the header of an `actorJwt` entry, mint succeeds | Header value replaced with the prefix and the actor's JWT, with or without a provider |
| `actorJwt` entry, the actor no longer exists | **403**, fail closed |
| `actorJwt` entry, ateapi unreachable or timed out | **503**, fail closed but retryable |
| `actorJwt` entry, any other mint failure | **500** (Envoy) or **403** (agentgateway), fail closed |
| Request decided by an `http` or `https` rule, carries the header of a `tokenExchange` entry, exchange succeeds | Header value replaced with the prefix and the exchanged token, with or without a provider |
| `tokenExchange` entry, the actor no longer exists (once neither the exchanged token nor the subject JWT is cached), or the endpoint refuses the exchange (`invalid_grant`, `invalid_target`, `unauthorized_client`, or `invalid_scope` with a 400 or 401, or any 403) | **403**, fail closed |
| `tokenExchange` entry, ateapi or the endpoint unreachable or timed out, including a TLS failure; the endpoint answers 429 or 5xx, or a 200 without a usable access token | **503**, fail closed but retryable |
| `tokenExchange` entry, any other endpoint answer, including other 4xx errors, redirects, and access tokens over 16 KiB, or any other mint failure | **500**, fail closed |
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
  namespace;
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
[egress-trust-bundle.md](egress-trust-bundle.md)). Actor JWT and token
exchange entries need no provider; ateapi signs the JWTs with a key that every
install creates.

### Private token endpoints

The gateway verifies token exchange endpoints against the system roots. For
an endpoint with a private certificate, create a `ClusterTrustBundle` named
`atenet-token-exchange-ca` holding its PEM CA certificates (on the Envoy
dataplane, or on agentgateway installed from the Helm chart):

```yaml
apiVersion: certificates.k8s.io/v1beta1
kind: ClusterTrustBundle
metadata:
  name: atenet-token-exchange-ca
spec:
  trustBundle: |
    -----BEGIN CERTIFICATE-----
    ...
    -----END CERTIFICATE-----
```

The egress gateway unconditionally mounts `atenet-token-exchange-ca` as an
optional projected volume and trusts these certificates in addition to the
system roots for every token exchange endpoint across all atespaces. When the
bundle is absent, the gateway uses the system roots alone.

The Helm chart's agentgateway install reads the same bundle. Its
`atenetEgress.tokenExchangeCABundle` values change the bundle's name and can
add a ConfigMap in the release namespace. There the certificates join
agentgateway's system roots, so every connection that uses those roots trusts
them, not only token exchange endpoints. HTTPS origins do not. The kustomize
agentgateway install does not mount the bundle.

Prefer a dedicated CA with X.509 Name Constraints scoped to your private STS
domain over a broad corporate or cluster root CA. The gateway reads the bundle
at startup, so restart `atenet-egress` (`kubectl -n ate-system rollout restart
deployment/atenet-egress`) after creating or updating it.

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

On either dataplane, `--egress-upstream-ca-bundle-configmap` **replaces** those
roots with a PEM bundle from a ConfigMap in `ate-system`. It takes the
ConfigMap's name and reads its `ca.crt` key, or takes `NAME/KEY` to read
another key.

```bash
# Envoy: read the public roots from the running container.
kubectl -n ate-system exec deployment/atenet-egress -c envoy -- \
  cat /etc/ssl/certs/ca-certificates.crt > public-roots.pem

# AgentGateway: export the file from the installed image, which has no shell or cat.
AGENTGATEWAY_IMAGE=$(kubectl -n ate-system get deployment/atenet-egress \
  -o jsonpath='{.spec.template.spec.containers[?(@.name=="agentgateway")].image}')
crane export "$AGENTGATEWAY_IMAGE" - \
  | tar -xO etc/ssl/certs/ca-certificates.crt > public-roots.pem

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
  upgrade that changes the gateway image, read them again with the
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
  keeps its previous configuration when a reload fails. At startup, malformed
  PEM prevents AgentGateway from starting; Envoy starts but cannot establish
  affected `https` connections. AgentGateway and Envoy can also skip individual
  certificates they cannot parse while loading the rest of the bundle.
- An API may replace this setting.

### Operational notes

**Transient 503s right after (re)deploying the provider.** The gateway keeps a
long-lived gRPC channel to the provider. If the provider's Service was deleted
and recreated, the channel can sit in connect backoff for up to a couple of
minutes before re-resolving; injection fails closed with 503 (deliberately
retryable) until it reconnects.

**Actor JWTs and exchanged tokens follow the actor's name.** The gateway
caches both by actor name. An actor that is deleted and recreated under the
same name can get its predecessor's token until that token's refresh point:
up to two thirds of its lifetime for an actor JWT (up to 40 minutes for a
one-hour JWT), and up to two thirds of its lifetime (60 seconds without
`expires_in`) for an exchanged token. Because a fresh exchange after the
exchanged token expires can still reuse the predecessor's cached subject JWT,
the combined stale-UID window for exchanged tokens is up to the subject JWT
cache window plus the exchanged token cache window. An actor JWT's UID claim
then names the old actor.

**The reference provider caches Secrets.** It reuses each Secret it reads for
`--secret-cache-ttl` (10s by default; 0 disables the cache). A rotated value,
a label change, or a deleted Secret can take that long to take effect. The
namespace policy is checked on every fetch.

**In `kubernetes-rbac` mode the reference provider caches access reviews.** It
reuses each decision, allow or deny, for `--sar-cache-ttl` (10s by default; 0
disables the cache). So a new grant, a revoked grant, or a new provider
RoleBinding can take that long to apply. It can take up to 4s more if a review
was already running. Each decision that is not cached costs one Kubernetes API
call, in addition to the Secret read. Both count against `--kube-api-qps` and
`--kube-api-burst` (50 and 100 by default). Raise them if the provider logs
`client rate limiter Wait returned an error`.

**Scope of the reference provider's RBAC.** The sample deployment grants read
on Secrets cluster-wide so the policy may name any namespace; a production
deployment should scope this to the namespaces the provider is allowed to
serve (see the note in `k8s-credential-provider.yaml`). `kubernetes-rbac` mode
does not need the cluster-wide binding, but the install still applies it. A
follow-up change to `ate-setup` will remove it for that mode. See
[Authorizing with Kubernetes RBAC](#preview-authorizing-with-kubernetes-rbac).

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
values. `--authz-mode` sets how it checks whether an actor's atespace may use
a Secret. Both modes deny by default.

| `--authz-mode` | Where the grants are |
|---|---|
| `namespace-policy` (default) | The `k8s-credential-provider-namespace-policy` ConfigMap, which the provider reads through `--namespace-policy-file`. An atespace may only resolve Secrets in namespaces the policy grants it. See [Enable it](#enable-it) |
| `kubernetes-rbac` (preview) | A Role and RoleBinding in the Secret's own namespace. See [Authorizing with Kubernetes RBAC](#preview-authorizing-with-kubernetes-rbac) |

#### (Preview) Authorizing with Kubernetes RBAC

Preview gate: [`CredentialProviderRBACAuthz`](../reference/preview-gates.md#credentialproviderrbacauthz)

`ate-setup` deploys the provider in `namespace-policy` mode, and each deploy
resets the Deployment's arguments. To use this mode you have to run your own
provider Deployment. Start it with `--preview=CredentialProviderRBACAuthz`
and `--authz-mode=kubernetes-rbac`, and leave out `--namespace-policy-file`.
The provider does not start with both.

For each fetch, the provider creates a `LocalSubjectAccessReview` in the
Secret's namespace, or reuses the decision from an earlier one (see
[Operational notes](#operational-notes)). It resolves the Secret only if the
API server allows the review. The review has these fields:

| Review field | Value |
|---|---|
| Groups | `ate.dev:actors:<atespace>` and `ate.dev:actors` |
| Verb | `use` |
| API group | `credprovider.ate.dev` |
| Resource | `credentials` |
| Resource name | The Secret's name |

The API server passes the review to every authorizer it runs. On a cluster
with a webhook authorizer, the webhook can allow a review, just as RBAC can.
If an authorizer fails and none of them allows or denies the review, the fetch
fails with 503 and the provider asks again on the next fetch.

`credentials.credprovider.ate.dev` is not a real API resource. It only appears
in RBAC rules. A grant allows credential injection. It does not let anyone read
the Secret through the Kubernetes API.

**Grant an atespace a Secret.** Create a Role and RoleBinding in the Secret's
namespace:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: use-gemini-api-key
  namespace: ns-a
rules:
- apiGroups: ["credprovider.ate.dev"]
  resources: ["credentials"]
  resourceNames: ["gemini-api-key"]
  verbs: ["use"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: atespace-a-use-gemini-api-key
  namespace: ns-a
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: use-gemini-api-key
subjects:
- apiGroup: rbac.authorization.k8s.io
  kind: Group
  name: ate.dev:actors:atespace-a
```

* List the Secrets in `resourceNames`. Without it, the rule covers every
  Secret in the namespace.
* Binding the group `ate.dev:actors` shares the Secret with every atespace in
  the cluster, including atespaces created later. Bind it only for a Secret
  that every tenant may use. To grant one atespace, bind
  `ate.dev:actors:<atespace>`.
* A `User` subject does nothing, because the review only names groups.

**Coming from a namespace policy.** The two modes narrow a grant in different
ways, so a policy does not always translate one to one:

| Namespace policy | `kubernetes-rbac` |
|---|---|
| `allowedNamespaces` | A Role without `resourceNames` in each namespace, bound to the atespace's group |
| `secretSelector` | No label matching. List the Secrets the selector matched in `resourceNames`, and update the Role when a Secret is added |
| Cannot grant one Secret by name | `resourceNames` |

**Who can write a grant.** Kubernetes only lets you create a Role or
RoleBinding for permissions you already have. A cluster admin has every
permission. A namespace admin does not have `use` on `credentials` until you
give it to them. This ClusterRole gives it to everyone who has the built-in
`admin` ClusterRole, in the namespaces they administer:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: k8s-credential-provider-aggregate-to-admin
  labels:
    rbac.authorization.k8s.io/aggregate-to-admin: "true"
rules:
- apiGroups: ["credprovider.ate.dev"]
  resources: ["credentials"]
  verbs: ["use"]
```

A controller that writes grants for tenants needs the same rule.

**Give the provider access.** In each namespace it serves, the provider needs
to read Secrets and create reviews:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: ClusterRole
metadata:
  name: k8s-credential-provider-namespace-access
rules:
- apiGroups: [""]
  resources: ["secrets"]
  verbs: ["get"]
- apiGroups: ["authorization.k8s.io"]
  resources: ["localsubjectaccessreviews"]
  verbs: ["create"]
```

Bind it in each namespace that opts in:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: k8s-credential-provider
  namespace: ns-a
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: ClusterRole
  name: k8s-credential-provider-namespace-access
subjects:
- kind: ServiceAccount
  name: k8s-credential-provider
  namespace: ate-system
```

In a namespace without that binding, the API server forbids the review. The
provider then denies the fetch and logs
`access review forbidden: the provider may not review access in this namespace`.
The same happens when a URI names a namespace that does not exist.

This binding limits where the provider creates reviews. It does not yet limit
which Secrets the provider can read. The install still applies the
`k8s-credential-provider-secret-reader` ClusterRoleBinding, which lets the
provider's ServiceAccount read Secrets in every namespace. A follow-up change
to `ate-setup` will remove that ClusterRoleBinding in `kubernetes-rbac` mode.

You can use a ClusterRoleBinding to the same ClusterRole instead. The provider
then serves every namespace, including system namespaces, and the tenant grant
is the only check.

**Check a grant.** Create the same review the provider creates. The command
prints `true` or `false`, and a namespace admin can run it. It needs
`--validate=false` because kubectl otherwise lists CRDs first, which a
namespace admin is not allowed to do:

```bash
kubectl create --validate=false -o jsonpath='{.status.allowed}{"\n"}' -f - <<EOF
apiVersion: authorization.k8s.io/v1
kind: LocalSubjectAccessReview
metadata:
  namespace: ns-a
spec:
  groups: ["ate.dev:actors:atespace-a", "ate.dev:actors"]
  resourceAttributes:
    namespace: ns-a
    verb: use
    group: credprovider.ate.dev
    resource: credentials
    name: gemini-api-key
EOF
```

`kubectl auth can-i` does not work for this. It cannot find `credentials` in
API discovery, so it asks about a different resource and answers `no`.

In this mode the provider's `/statusz` reports
`"authz_mode": "kubernetes-rbac"`. See [Operational notes](#operational-notes)
for how long a grant takes to apply.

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
