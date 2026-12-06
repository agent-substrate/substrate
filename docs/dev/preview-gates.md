# Implementing preview gates

See [Preview Gates](../reference/preview-gates.md) for what preview gates are,
how operators and clients enable them, and the list of available gates. This
guide covers how contributors declare, enforce, and test gates in code.

## Internal components

Substrate's own components (atelet, atenet, atecontroller) dial ate-api with
`preview.DialOptionsWithOptIn()`, so they are never blocked by the
`Ate-Preview-Allowed` (`preview.Header`) check. ate-setup does the same when it
is run with preview gates.
Process-level gates that do not change an API use only the server-side switch.

## Adding a gate

Declare the gate and its metadata in `internal/preview/preview.go`:

```go
const (
	GateExternalVolumes Gate = "ExternalVolumes"
	GateMyFeature       Gate = "MyFeature"
)

var realGates = map[Gate]GateInfo{
	...
	GateMyFeature: {
		IntroducedIn: "v1.2",
		ClientOptIn:  true,
		Description:  "Short summary of what the gate enables.",
		Docs: []DocLink{
			{Title: "My Feature", Path: "../guides/my-feature.md"},
		},
	},
}
```

Gate names must be UpperCamelCase. Set `IntroducedIn` to the minor release
(`vX.Y`) that adds the gate, and run `hack/update/codegen.sh` to regenerate
the gate list in
[`docs/reference/preview-gates.md`](../reference/preview-gates.md).

## Annotating unstable API elements

An API element is any RPC method, message, field, or enum declared in
`api/ateapi/v1/ateapi.proto`. All unstable (preview) API elements must carry a
`preview` annotation listing the feature gate(s) they belong to in
`preview.features`. Unannotated elements are treated as GA and subject to the
GA compatibility policy.

`preview.features` marks an element as unstable for readers, generated docs,
and tools. It does not enforce access at runtime. Methods and fields can also
be gated at runtime by setting `preview.require_gate`.

Mark unstable messages and enums with `(message).preview.features` and
`(enum).preview.features`:

```proto
message MyFeatureConfig {
  option (message).preview.features = "MyFeature";
  ...
}

enum MyFeatureMode {
  option (enum).preview.features = "MyFeature";
  MY_FEATURE_MODE_UNSPECIFIED = 0;
}
```

Fields inside a preview message inherit its preview status and do not need
`(field).preview` unless they declare a runtime gate or belong to another
feature.

## Gating API fields

Fields can be gated at runtime using `(field).preview.require_gate` together
with a `+k8s:ifDisabled(<Gate>)=+k8s:forbidden` declarative validation tag.
Regenerate validators with `hack/update/codegen.sh` after changing validation
tags:

```proto
  // +k8s:ifDisabled(MyFeature)=+k8s:forbidden
  // +k8s:optional
  MyFeatureConfig my_feature = 7 [ (field).preview = {
    features : "MyFeature"
    require_gate : "MyFeature"
  } ];
```

- `(field).preview.features` records which preview feature(s) the field belongs
  to.
- `(field).preview.require_gate` declares the runtime gate in proto metadata.
- `+k8s:ifDisabled(<Gate>)=+k8s:forbidden` generates the validator check that
  rejects the field when the gate is disabled for the request.

The gate state reaches the validators through `operation.Operation`. Every
`Validate*` wrapper in `cmd/ateapi/internal/apivalidation` takes `*preview.Gates`
and builds its operation with `MakeCreateOp(ctx, gates)` or
`MakeUpdateOp(ctx, gates)`, which attach the enabled gates for `ctx`.

Unchanged values are not re-validated on update, so an object created while a
gate was on stays usable after the gate is turned off.

Preview fields that remain accepted when the gate is disabled (for example,
server-written fields like `status`) set `(field).preview.features` and omit
both `require_gate` and `+k8s:ifDisabled`:

```proto
  // +k8s:optional
  MyFeatureStatus my_feature_status = 4
      [ (field).preview.features = "MyFeature" ];
```

`apitool validate` checks that every gate is declared in `internal/preview`,
and that `preview.require_gate` and `+k8s:ifDisabled` match on fields.

## Gating RPC methods

RPC methods can be gated at runtime by setting `preview.require_gate` on the
`(method)` option:

```proto
  rpc ResizeActor(ResizeActorRequest) returns (ResizeActorResponse) {
    option (method) = {
      resource : "Actor"
      preview : {
        features : "MyFeature"
        require_gate : "MyFeature"
      }
    };
  }
```

When `require_gate` is set, `ate-api-server` reads the proto option via
`controlapi.PreviewMethodGates` and rejects calls with `FAILED_PRECONDITION`
when the gate is disabled for the request. Streaming methods cannot be gated.

Preview methods that remain callable when the gate is disabled set
`preview.features` and omit `require_gate`:

```proto
  rpc GetMyResource(GetMyResourceRequest) returns (MyResource) {
    option (method) = {
      resource : "MyResource"
      preview : {features : "MyFeature"}
    };
  }
```

## Gating behavior in code

A binary builds its gates once with `preview.New(*previewFlags...)` and passes
the `*preview.Gates` to the code that checks them. In ate-api, `RPCService`,
`ServiceImpl`, `ActorWorkflow`, `WorkerWorkflow`, and `workerservice.Server`
each hold it as `gates`.

For a check made while handling a user request, use the context-aware form:

```go
if !s.gates.IsEnabledFor(ctx, preview.GateMyFeature) {
	return nil, resources.ToAPIError(field.ErrorList{field.Forbidden(
		path, "requires the MyFeature preview gate and a client that opts in to "+
			"preview features (kubectl ate --preview, or the "+preview.Header+" header)")})
}
```

Use `gates.IsEnabled(gate)` only for checks that are about the server, not the
request, e.g. whether a component should start a feature at all.

Be deliberate about what happens when a gate is turned **off** while the
feature is in use. Prefer to keep cleanup paths (delete, suspend, detach)
working regardless of the gate, so that turning it off cannot strand
resources.

## Non-API changes

Changes that do not alter the public API can still break rollback between minor
releases. Examples include sandbox runtime changes, container rootfs or image
layer formats (such as EROFS), on-node storage layouts, and snapshot formats.

Enabling `--preview` forfeits rollback guarantees (see
[Version Skew Policy](../reference/version-skew-policy.md#scope)). Gating
non-API runtime, storage, and snapshot changes behind a preview gate lets us
ship and test them without breaking rollback for clusters running with default
flags.

When implementing a non-API change behind a preview gate:

- Keep the gate off by default for at least one minor release (release N).
- Gate opting into the new behavior (for example, starting new actors or
  writing new snapshots with it).
- Soft-disable the feature on the read and restore path: if an existing
  snapshot or on-disk state already uses the new format or behavior, workers
  and `atelet` must still respect it and restore the actor even when the
  preview gate is off. Workers also advertise the capability as supported while
  soft-disabled so the scheduler can match snapshots that require it to
  eligible workers.

This ensures that once release N+1 graduates the feature to default-on, rolling
back from N+1 to N with default preview flags off can still restore snapshots
created on N+1.

## Request context and workflows

ate-api's gRPC interceptor marks a request's context as opted out unless it
sent the header. Work that a request starts but that runs on the system's
behalf must not inherit that restriction. Each exported `ActorWorkflow` and
`WorkerWorkflow` method therefore begins with:

```go
ctx = preview.ContextWithOptIn(ctx)
```

`TestWorkflowsOptInToPreview` enforces this. Contexts that never went
through the interceptor, such as background reconcilers, are not opted out.

## Testing

Test gated code both with and without the gate.

- Unit tests: pass `preview.NewForTest(t, "MyFeature")`, or with no gate names
  for all-off, to the code under test. In `controlapi`, `testGates` has the
  gates most tests run with.
- Tests that must not depend on real gates use `preview.NewForTestFake` with
  fake gate names.
- `apivalidation` tables: `assertValidate` takes `want` (gates off) and
  `wantWithPreview`, keyed by a `--preview` value such as `"ALL"`.
- Functional tests (`cmd/ateapi/internal/functionaltest`): ate-api runs with
  every gate on. A test that uses a preview feature creates its harness with
  `harness.New(t, harness.WithPreviewClient())`, whose clients send the
  header; `h.ControlWithoutPreview()` is one that does not. A test cannot turn
  a gate off.
- E2E tests: start a test of a preview feature with
  `e2e.RequirePreview(t, preview.GateMyFeature)`. It skips unless the suite
  was run with `--preview` naming that gate, which must match what the
  cluster was installed with:

  ```shell
  hack/run-e2e-kind.sh -v -args --preview=ALL
  ```

  CI runs e2e lanes with preview gates off and on where the cluster supports
  both configurations. It requires `--preview` to be passed (even as empty) so
  a lane cannot silently skip every preview test.

## Graduating or removing a gate

A preview gate graduates only in a minor release, never in a patch release.

For non-API runtime, storage, and snapshot changes, the earliest release that
may graduate a gate to GA (default-on) is N+1, after release N shipped the
soft-disabled read and restore path. Before graduating, verify that rollback
from N+1 to N works with default preview flags off: actors cold-booted and
snapshotted on N must restore on N+1, and actors cold-booted and snapshotted on
N+1 must restore on N.

If a feature cannot safely downgrade to N (for example, because bugfixes or
format changes in N+1 broke compatibility with N's restore path), do not
graduate it in N+1. Either keep the gate in preview for another minor release
so N+1 ships the fixed soft-disabled restore path and N+2 can graduate, or
introduce a new preview gate for the incompatible change.

When the feature goes GA, or is removed, keep the gate name in
`realGates` for a while so existing `--preview` values still parse, set
`GraduatedIn` to the graduating minor release (`vX.Y`) when going GA, and make
the feature always on (GA) or always off (removed). Then delete the
`preview` options, `ifDisabled` tags, `IsEnabled`/`IsEnabledFor` checks,
and `RequirePreview` calls, and run `hack/update/codegen.sh` to update
[`docs/reference/preview-gates.md`](../reference/preview-gates.md).

<!-- TODO: how do we gate a new feature in the CLI? -->
