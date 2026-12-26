# Roadmap

The nearest goal is a useful public `v0.1.0-alpha`. The product idea is described in the [product vision](product-vision.md). Version numbers after it are provisional.

- **Committed:** in scope for the alpha.
- **Planned:** intended after the alpha. Order and dates depend on real use and feedback.
- **Exploratory:** ideas to test. They may change or be dropped.

## Committed: v0.1.0-alpha

| Stage | Result | Status |
|---|---|---|
| P0, P1, UI-01 | Documentation, local CLI and TUI, simulators, journal | Accepted |
| P2-01A, P2-01B, P2-01C | Adapter files, local daemon and MCP, managed sessions and work mode | Accepted |
| P2-02A | Durable checkpoints, submission, review, lease renewal | Accepted |
| P2-01D | Two different real CLIs. Antigravity CLI and Codex | Reply, resume, and stop checked with both on Windows; real CLIs on Linux and macOS not verified |
| P2-02B | Separate worktree for each worker, real snapshots, Git diff, and team tools inside managed sessions | Accepted with local test programs; team tools checked with real Codex and Antigravity on Windows, one task each |
| P2-03 | Stop a worker and hand the task to another with a checkpoint and diff; reject late results; recover after a crash | Checked with local test programs, and once on Windows with real CLIs: Antigravity was interrupted and Codex finished the task |
| P2-04 | Clear process view and a reproducible demo | A team starts from one chat message, tried once with real Codex and Antigravity on Windows. `batonloom demo --team` replays a handoff with scripted agents |
| P2-05 | Acceptance on Windows and Linux. macOS stays listed as not verified until it is run | In progress |
| P3 | Public release | Committed |

Basic security is required in the alpha: private local state, explicit trust for programs, no access to provider credentials, and no hidden model calls.

### Release checklist

- A clean public Git history. License: Apache-2.0.
- README, known limits, CONTRIBUTING, and a security policy: written.
- Private vulnerability reporting turned on in the GitHub settings.
- CI and binaries with checksums for each supported OS. List only the CLI and OS pairs that were tested.
- A name, domain, and package check. The fallback name is TurnWharf.
- A terminal recording that anyone can reproduce: ready, with scripted agents. `batonloom check --team` also shows the rejected late result.

## Planned: after the alpha

- Resource overview: confirmed limits, recovery time, and user budgets.
- History view: who changed what, with restore from a snapshot.
- Finer access policies and an audit view.
- More verified CLIs, stable adapter documentation, and more installation methods.
- Direct model APIs: OpenAI Chat Completions, OpenAI Responses, and Anthropic Messages. This needs a built-in agent, so it is separate from CLI support.
- Themes and layouts.

## Exploratory

- Portable session format (working name `.loom`).
- Personal agent benchmark.
- Routing recommendations from measured results.
- Parallel experiments with side-by-side comparison.
- Selective rollback of agent changes.
- System-level isolation.
- Public SDK and extensions.
- A peer team without a leader, with an explicit budget.

The reasons and limits for these ideas are in the [long-term vision](long-term-vision.md).

## Standing decisions

- The core, interface, adapters, protocol, tests, and recovery stay fully open. There is no mandatory registration, central telemetry, or paid unlock.
- BatonLoom starts official CLIs. Sign-in stays with the provider's program, and model providers set their own terms.
- The main scenario is one assigned leader. Independent sessions are supported separately.
- BatonLoom takes over its own development gradually. Use a separate stable copy for that, and keep one authoritative source of task status at any time.
- Compare with other projects using the dated [research](research/market.md). Do not publish savings or superiority claims without a reproducible measurement.
- External publications happen only by owner decision.
