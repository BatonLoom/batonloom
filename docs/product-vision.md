# Product vision

BatonLoom is an open-source, local-first, provider-agnostic terminal orchestrator for independent AI coding agents. It turns the AI tools a developer already uses into one coordinated team, and the developer stays in charge of it.

This document sets the long-term direction. It is not a feature list: each section describes the goal, and [What works today](#what-works-today) says what exists. Implementation order lives in the [roadmap](roadmap.md).

## The problem

A developer may use several AI coding tools, each with its own CLI, models, sign-in, limits, price, and strengths. One is good at architecture, another at review, and a third is cheap enough for routine work. None of them knows about the others, so the developer copies prompts and results between terminals, repeats the context, watches progress, checks limits, and decides who continues when an agent stops.

BatonLoom takes over that manual coordination. Product decisions stay with the developer.

## What the user decides

- Which CLIs, models, and existing sign-ins to use.
- Which agent orchestrates and which agents execute.
- Which agents may receive which tasks.
- Who reviews the result independently of its author.
- Which actions need human approval.
- What happens when an agent stops or reaches a limit.

Any compatible model can hold any permitted role. BatonLoom does not tie a role to a model or provider, and examples in the documentation are only examples.

BatonLoom does not require its own model, cloud account, central backend, or paid API access when a supported CLI offers a permitted way to use existing sign-in. It does not bypass provider limits, sign-in mechanisms, quotas, or terms.

## Target scenario

1. The user opens BatonLoom in an existing repository.
2. The user adds sessions with Launch or Attach and picks the CLI, model, and reasoning effort where the CLI supports them.
3. The user names one session as the orchestrator and describes the goal in plain language, including who should do what.
4. The orchestrator creates and assigns tasks within its permissions.
5. Workers receive the context they need, do the work, save checkpoints, and submit results.
6. The orchestrator arranges review, asks for fixes, and returns the outcome to the user.
7. If a worker stops, the user or the orchestrator hands the task to another permitted agent. The successor gets the last checkpoint and the actual repository changes, not the chat history.

Nobody copies messages between agents by hand.

## Priorities

1. Independent agents work together conveniently.
2. Prompts and results move without manual copying.
3. The user is free to choose models, tools, and subscriptions.
4. Work goes to the agent that suits it.
5. Development continues when the executor changes.
6. The user controls the process.

Lower token use is a consequence of passing only the necessary context. It is not the main purpose, and the project makes no savings claims without reproducible measurements. Rendering, monitoring, heartbeats, and availability checks never call a model.

## Session states

An open client is not always an available agent. An attached client that stops calling `wait` cannot be given a new model turn from outside, so the interface must not show it as ready.

| State | Meaning |
|---|---|
| Managed | BatonLoom starts each turn through a supported CLI |
| Attached | The user runs the client; it connects through MCP |
| Waiting | The client has an active wait and can receive a task now |
| Disconnected | There is no confirmed connection |
| Rate-limited | The CLI reported a limit; the reset time is shown if known |
| Unavailable | The session cannot take work; the reason is shown |

Managed and attached describe how a session is run. The other states describe whether it can take work.

## Design principles

- Rust, for Windows, Linux, and macOS.
- Terminal-first. BatonLoom is not an IDE.
- Equal keyboard and mouse support.
- Configurable CLI adapters, with no provider-specific logic in the core.
- MCP for compatible clients.
- A local daemon with durable SQLite state.
- Deterministic coordination: one owner per task, explicit permissions, and rejection of late results from a former owner.
- Isolated workspaces, checkpoints, snapshots, and Git diffs.
- Unsupported features and unknown values are shown as such.
- Every complex abstraction must solve an existing problem.

## First public alpha

The alpha has to prove one complete scenario with at least two different real AI CLIs: choose an orchestrator and a worker, state a goal in plain language, delegate, save a checkpoint, interrupt the worker, continue with another agent from the checkpoint and the real Git diff, and review the result independently, all visible in the terminal.

Everything else can wait, except security, correct task ownership, and the safety of the user's repository and data.

## BatonLoom builds BatonLoom

A long-term test of usefulness is developing BatonLoom with BatonLoom: agents handle the technical coordination, and people make the product decisions. Until that works on real tasks, it remains a goal rather than a claim. Dogfooding uses a stable build that is separate from the version under development.

## Positioning

- Bring your own agents.
- Use the tools you already have.
- Choose who orchestrates and who executes.
- Coordinate independent AI coding sessions locally.
- Continue work in another agent without transferring context by hand.

MCP, failover, checkpoints, and context management are how BatonLoom works. They are not the product by themselves, so BatonLoom should not be described only as a token-saving utility, a failover manager, an MCP server, an AI coding assistant, or a multi-provider API wrapper.

Compatibility is claimed only for client and OS combinations that have been tested. Planned features are never presented as available.

## Open source

BatonLoom is intended to be a fully open, international project. Funding may support the work, but it does not decide the design: features are added for users, not for grant applications. Public documentation is written in US English.

## What works today

Implemented and tested with local test programs: the terminal interface, configurable adapters, a local daemon with durable state, MCP delegation, and managed sessions with a queue.

Also tested with local programs: separate Git worktrees, file snapshots and diffs, permission requests, and handoff of interrupted work. Real Codex and Antigravity CLIs were checked on Windows only; see [CLI adapters](cli-adapters.md).

One chat message can also start a team: the leader plans, the workers run, and the leader checks the result. The owner tried this once with real Codex and Antigravity on Windows.

Not available yet: merging a worker's result into the project, and an overview of subscription limits.
