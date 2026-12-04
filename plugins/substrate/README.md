# Agent Substrate plugin

Skills that teach coding agents how to install, operate, develop, and
troubleshoot [Agent Substrate](https://ate.dev/). Host listings (Claude Code
and Codex) install the same skill set from this directory. Existing project
skills under `.agents/skills/` are packaged here; install, CLI, and actor
guidance skills live alongside them.

Codex reads `.agents/plugins/marketplace.json` and Claude Code reads
`.claude-plugin/marketplace.json`; both list the same
`substrate@agent-substrate` plugin.

```sh
# Agents that support .agents/plugins: add this repo as a marketplace, then
# install substrate@agent-substrate.

# Claude Code
claude plugin marketplace add agent-substrate/substrate
claude plugin install substrate@agent-substrate

# Codex
codex plugin marketplace add agent-substrate/substrate
codex plugin add substrate@agent-substrate
```
