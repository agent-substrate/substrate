# Governance

Feedback is welcome via PR review or on the `ate-dev@googlegroups.com` mailing
list.

Agent Substrate is an Apache-2.0 open-source project. This document describes
how decisions get made and how contributors can take on more responsibility
over time.

For build and contribution instructions and day-to-day collaboration norms
(PR workflow, communication, AI-tool disclosure), see
[CONTRIBUTING.md](CONTRIBUTING.md). For community conduct, see
[CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Roles

We distinguish four tiers. Promotion to each tier requires sustained,
high-quality contributions; "enough" is intentionally judgment-based and
decided among current Approvers.

**Default:** No formal designation. Anyone may open issues and PRs on the
project, or review other people's PRs and issues. Must follow the Code of
Conduct. Every commit in a PR must be signed off under the [Developer
Certificate of Origin](https://developercertificate.org/) (see
[CONTRIBUTING.md](CONTRIBUTING.md)).

**Contributor:** Someone who has made at least one non-trivial contribution
and is known to or vouched for by an Approver, or has accumulated enough
contributions over time. Granted `Read` access on the repository. Must follow
the Code of Conduct and sign off every commit under the [Developer Certificate
of Origin](https://developercertificate.org/) (see
[CONTRIBUTING.md](CONTRIBUTING.md)).

**Reviewer:** A contributor who has made enough contributions and is vouched
for by at least 2 Approvers. Granted `Read` access (if not already an
organization member or repository collaborator) and listed under `reviewers` in
the relevant `OWNERS` file(s): can review and comment on PRs and issues,
provide the second-person review on an Approver's own PR (outside `OWNERS` and
`.github/`), apply [non-sensitive
labels](https://github.com/agent-substrate/github-automation/blob/v1/docs/commands.md#label-and-remove-label)
via `/label` and `/remove-label`, and run PR automation commands
(`/ok-to-test`, `/retest`, `/enqueue`), but cannot independently approve PRs
for merge, hold PRs, or edit milestones.

**Approver:** A reviewer who has made sustained, high-quality contributions in
a specific area or repository and is vouched for by at least 2 existing
Approvers (including at least one Approver for that area or a root Approver).
Listed under `approvers` in the relevant `OWNERS` file(s), with `Read` access
on GitHub: can approve PRs covering that subtree (merged through the merge
queue once CI passes), approve `OWNERS` changes in their subtree, hold or
unhold PRs (`/hold`, `/hold cancel`), and label issues `ready-for-pr` via
`/label`.

Release management is largely automated; any remaining operational permissions
and formal project leadership are separate from this contributor ladder and
will be documented separately as needed.

### OWNERS Files

Repositories use `OWNERS` files to record `reviewers`, `approvers`, and
optional documentary `emeritus_approvers` and `emeritus_reviewers` entries.
See the [PR automation usage
guide](https://github.com/agent-substrate/github-automation/blob/v1/docs/using.md)
for exact approval and command rules.

Root `OWNERS` covers top-level files, `.github/`, and any directory without a
more specific `OWNERS` file. Subdirectory `OWNERS` files delegate PR approval
and subdirectory `OWNERS` updates to the approvers listed there. Every `OWNERS`
file should maintain at least 2 active approvers so `OWNERS` updates and
reviews do not stall on a single person.

### `MAINTAINERS.md`

[MAINTAINERS.md](MAINTAINERS.md) tracks the project's CNCF Maintainers list
(including required affiliation updates) separately from per-directory
`OWNERS` files. Today it includes active core Approvers as well as others
with broad project influence; scoping day-to-day review ownership from root
`OWNERS` to subdirectory `OWNERS` files leaves Maintainer status in
[MAINTAINERS.md](MAINTAINERS.md) unchanged. Adding a subdirectory `OWNERS`
approver does not automatically add them to [MAINTAINERS.md](MAINTAINERS.md)
(which requires root `OWNERS` approval); formal criteria for project-wide
Maintainers and leadership will be documented in a follow-up.

### Becoming a Contributor

Contributors are community members who have made some contributions to the
project and are known to other community members. Being a Contributor means
your PRs can automatically run CI, and do not need to have a Reviewer or
Approver kick it off.

To become a Contributor, you can either nominate yourself (via email to the
`ate-dev` mailing list) or be nominated by an existing Reviewer or Approver.

### Becoming a Reviewer

Reviewers are Contributors who have made more significant contributions to the
project and whose opinions are sought when reviewing other contributions.
Being a Reviewer means you can review PRs and issues, provide the second-person
review on an Approver's own PR (outside `OWNERS` and `.github/`), apply
[non-sensitive
labels](https://github.com/agent-substrate/github-automation/blob/v1/docs/commands.md#label-and-remove-label)
via `/label` and `/remove-label`, and run PR automation commands
(`/ok-to-test`, `/retest`, `/enqueue`), but cannot independently approve PRs
for merge or edit milestones.

To become a Reviewer, open a PR adding your handle to `reviewers` in the
relevant `OWNERS` file (or nominate yourself on the `ate-dev` mailing list),
or be nominated by an existing Reviewer or Approver. If you are not already an
organization member or `Read` collaborator on the repository, an organization
admin will grant `Read` access once the nomination is approved so slash
commands work.

### Becoming an Approver

Approvers are Reviewers who have demonstrated sound judgment and sustained
contributions in a subsystem or repository, and are trusted to approve PRs
touching that scope.

To become an Approver, open a PR moving or adding your handle under `approvers`
in the relevant `OWNERS` file (or nominate yourself on the `ate-dev` mailing
list, or be nominated by an existing Approver) with support from at least 2
existing Approvers, including at least one Approver for that scope or a root
Approver. Once a directory or plugin repository has at least 2 active
approvers, existing approvers can approve `OWNERS` PRs directly without
waiting on root approvers.

### Emeritus Status

Depending on the reason for removal or resignation, an Approver or Reviewer
may be moved to Emeritus status. Emeritus contributors are recognized for
their past contributions and may still be consulted on project matters, but do
not have voting rights, approval permissions, or slash command permissions.

Inactive Approvers and Reviewers are moved to `emeritus_approvers` or
`emeritus_reviewers` in `OWNERS`, and inactive Maintainers are moved to the
Emeritus section of [MAINTAINERS.md](MAINTAINERS.md). An Emeritus Maintainer
may be reinstated to active status in [MAINTAINERS.md](MAINTAINERS.md) by a
simple majority vote of active Maintainers, and to `OWNERS` via PR approved
by existing Approvers for that scope, provided they meet the current
requirements and can commit to ongoing participation.

## Decision Making

- **Code changes.** Every PR needs `OWNERS` coverage for all changed paths,
  two-person review, and green CI before merge. When an `OWNERS` approver
  authors a PR touching files they own outside `OWNERS` and `.github/`, another
  Reviewer or Approver listed in any `OWNERS` file in the repository can
  provide the second-person approval; changes to `OWNERS` and `.github/` paths
  always require another eligible approver. Authors should never merge their
  own PRs unreviewed, unless something critical needs to be fixed urgently
  (e.g. a build break) and no other reviewer is available.
- **Design changes.** File a GitHub issue or discussion describing the proposal
  and tag relevant Approvers. Allow at least one week for feedback.
  Significant cross-cutting changes require support from Maintainers (in
  [MAINTAINERS.md](MAINTAINERS.md)); as the project grows, more authority will
  be delegated to per-subsystem owners.
- **Disputes.** Try to resolve on the PR or issue first. If that fails, any
  participant can ask the Maintainers (in [MAINTAINERS.md](MAINTAINERS.md)) to
  decide.
- **Code-of-Conduct issues.** Reported and handled per
  [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md).

## Plugin Repositories

This section covers repositories in the
[`agent-substrate-plugins`](https://github.com/agent-substrate-plugins)
organization until shared project governance moves to a dedicated repository.

Plugin repositories implement Agent Substrate's public plugin APIs (`api/` and
`pkg/`) so vendor and community integrations can evolve independently of the
core `substrate` repository.

### Creating or Adopting a Plugin Repository

New repositories in `agent-substrate-plugins` require sponsorship from project
Maintainers (in [MAINTAINERS.md](MAINTAINERS.md)), must implement a public
Substrate plugin API, and start from
[`agent-substrate-plugins/repo-template`](https://github.com/agent-substrate-plugins/repo-template).
Each plugin repository must name at least 2 initial root `OWNERS` approvers
(including a Maintainer sponsor during bootstrap if needed so `OWNERS` updates
and two-person review do not deadlock).

### Plugin Repository Roles

Plugin repositories maintain their own `OWNERS` files (and optional repository
`MAINTAINERS.md`) independently of core `substrate`. Holding a role on a plugin
repository does not confer Maintainer status in
[MAINTAINERS.md](MAINTAINERS.md), and project Maintainers do not automatically
hold Approver or `Write` access on every plugin repository.

**Plugin Reviewer** and **Plugin Approver** follow the Reviewer and Approver
definitions above, scoped to the plugin repository. Once a plugin repository
has at least 2 root `OWNERS` approvers, they manage their own `OWNERS` file via
PR. An organization admin only needs to grant one-time `Read` access (or
organization membership) for new external contributors so slash commands work.

To cut releases on a plugin repository, active Plugin Approvers may be granted
`Write` and release tag permissions on that repository by an organization
admin (with support from existing release holders on that repository or
project Maintainers during bootstrap). The default branch remains protected by
CI and `OWNERS` review.

### Maintenance and Archival

Project Maintainers and organization admins retain administrative backstop over
repositories in `agent-substrate-plugins` for organization settings, security
response, and `OWNERS` recovery. If a plugin repository has no active
approvers for six months or falls behind supported Substrate plugin API
versions without active maintenance, project Maintainers may appoint new
approvers or archive the repository after giving notice on
`ate-dev@googlegroups.com`.

## Activity

Roles require ongoing participation. Reviewers and Approvers inactive for six
months may have their status reviewed, with allowances for known absences
(e.g., sabbatical, parental leave). Individuals who are inactive may be
designated "emeritus", which carries no formal authority but recognizes their
past contributions and allows them to return at a future date if they wish.

### Removing an Approver, Reviewer, or Contributor

Approvers may resign at any time if they feel that they will not be able to
continue fulfilling their project duties.

Approvers and Reviewers may also be removed or moved to `emeritus_approvers`
or `emeritus_reviewers` after being inactive for 6 months or more (with no
definite schedule to return to active participation), failing to fulfill their
responsibilities, violating the Code of Conduct, or other reasons.

Routine moves to emeritus in `OWNERS` happen via PR. Removal from
[MAINTAINERS.md](MAINTAINERS.md) at any time requires a 2/3 vote of the
remaining Maintainers.

## Changing this document

Open a PR. Allow at least one week for discussion. Requires approval from root
`OWNERS` to merge.
