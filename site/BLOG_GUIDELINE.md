# Blog Guidelines

These guidelines cover the main agent-substrate blog, hosted on the [project website](https://ate.dev/).

The agent-substrate project accepts **original content only**, written in **English**.

## Examples of appropriate content

The project blog welcomes:

- Announcements about new agent-substrate capabilities.
- Explanations of how to achieve an outcome using agent-substrate. For example, how egress policy works in substrate.
- Comparisons of several different software options that have a link to Kubernetes and cloud native. It is OK to link to one of these options as long as you fully disclose your conflict of interest or relationship.
- Stories about problems or incidents, and how you resolved them.
- Articles discussing how to build a cloud native platform for specific use cases.
- Post-release announcements and updates.
- Messages about important agent-substrate security vulnerabilities.
- Agent-substrate project updates.
- Tutorials and walkthroughs, with the version(s) being validated stated explicitly.
- Thought leadership around agent-substrate, sandboxing, and cloud native.
- Integrations with agent-substrate. As long as the post is not a vendor pitch, you can also write about what is on the other end of the integration.
- Blogs about agent-substrate community events.

## Examples of content that will not be accepted

The project will not publish:

- Vendor pitches.
- Articles you have already published elsewhere, even if only on your own low-traffic blog.
- Large chunks of example source code with only minimal explanation.
- Updates about an external project that works with or relies on Substrate. Put those on the external project's own blog.
- Articles about using Substrate with a specific cloud provider.
- Articles that criticise specific people, groups of people, or businesses.
- Articles that contain important technical mistakes or misleading details. For example, recommending that a security control be turned off in production clusters because it is inconvenient will get an article rejected.

## Review and publishing workflow

1. **Propose:** Every blog post goes through review first. Create an issue in [agent-substrate/blogs](https://github.com/agent-substrate/blogs) describing the proposed post.
2. **Approval:** Once the issue is approved, write the post as a Markdown file in this repository and open a pull request.
3. **Merge:** When the PR is merged, the post is picked up by the site deployment on the next release of the ate.dev site.

### Timing

A blog PR does not trigger a site rebuild, so a merged post can take an indeterminate amount of time to appear. The `main` branch receives merged PRs frequently, so this is expected to be acceptable.
