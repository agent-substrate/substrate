# Changelog

The user-visible changes to the `substrate` chart: values, defaults, rendered objects and upgrade steps. The chart version is the release version.

## Unreleased

### Added

- The first version of the chart, as a preview for new installs only.
- `atenetEgress.headlessService`, which makes the envoy egress gateway's Service headless, so that each actor's `atunnel` picks a gateway pod by rendezvous hash. Delete the Service before you change the value on an existing release.
