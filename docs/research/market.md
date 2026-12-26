# Competitive review

Snapshot: 2026-12-25. Previous snapshot: 2026-12-23. The READMEs of Agent Manager (`ea52d7d`), CLI Subagents (`e07e87c`), and Orchestrator (`5bc35eb`) were checked again on 2026-12-26.

**Method.** All ten repositories below were cloned. "Code" means the relevant source was read; "README" means the project's own description plus a keyword search of the source. Nothing was installed or run, so no row is a statement about reliability. "Not found" means the search found nothing; it does not prove absence.

## Direct competitors

| Project (commit, date) | What it offers | Evidence and limits |
|---|---|---|
| [Agent Manager](https://github.com/wainmann/agent-manager) (`cf2ea403`, 2026-12-22) | Go TUI over 14 CLIs, existing sign-ins, MCP delegation, shared tasks with dependencies, worktrees, diff review, mouse support | Code: task claims are atomic and only the owner can finish or release. No lease or attempt number was found in the task store. File reservations are advisory. Windows needs psmux |
| [CLI Subagents](https://github.com/lunati228/CLI-Subagents) (`75aecad`, 2026-12-24) | Python. Any supported CLI starts workers in another; accounts, limits, model rules, job resume; Windows support | README and docs; about 128 test files. Failover continues the same conversation on another account, which differs from handing unfinished work to another CLI |
| [Orchestrator](https://github.com/ryderderder/orchestrator) (`5bc35eb`, 2026-08-09) | A lead agent routes work across subscriptions, follows up in the same session, and lands worktree branches | README and source search. Needs tmux; native Windows is not supported |
| [Relay](https://github.com/dbisina/relay) (`b272286`, 2026-08-12) | Cross-provider handoff with a Git commit and a signed contract; desktop app and CLI on three OSes | Code: `doHandoff` commits the snapshot before `ForceStop` and ignores the stop error; the Claude adapter kills one process. Edits made between the two steps may miss the snapshot. This is a reading of the code, not a reproduced failure |

## Adjacent projects

| Project (commit, date) | What it offers | Evidence and limits |
|---|---|---|
| [Agent of Empires](https://github.com/agent-of-empires/agent-of-empires) (`92550d2`, 2026-12-24) | Rust terminal and browser UI, persistent sessions, branches, containers | README. Windows only through WSL2 |
| [Orchestrator.inc](https://github.com/OrchestratorInc/agent-orchestrator) (`708a5ce`, 2026-12-25) | Desktop app: a main agent plans and starts a worker per worktree; CI and review tracking | README. Windows installer available |
| [hcom](https://github.com/aannoo/hcom) (`47e6d9f`, 2026-11-28) | Rust. Messages, events, and launch for 14 CLIs | README. macOS, Linux, Windows |
| [open-agent-bridge](https://github.com/kevinArgueta96/open-agent-bridge) (`0cfeb1b`, 2026-12-22) | Two-way messages between CLIs over MCP, including across machines | README |
| [Hoptell](https://github.com/EminUZUN/hoptell) (`0080094`, 2026-11-02) | Self-hosted relay that wakes idle agents | README. Windows is limited to relay and polling |
| [Agent Deck](https://github.com/asheshgoplani/agent-deck) (`e6bd377`, 2026-12-25) | Go terminal UI; sends messages between sessions and builds handoff prompts | README. Windows only through WSL |

## BatonLoom today

Status on 2026-12-26.

| Area | Status |
|---|---|
| Task ownership with attempt numbers, durable delivery, restart recovery | Tested with local test programs |
| Real AI CLIs | Codex and Antigravity checked on Windows. Competitors support more CLIs |
| Worktrees, snapshots, Git diff | Tested with local test programs and real CLIs on Windows |
| Handoff of interrupted work and rejection of late results | Tested with local test programs. One handoff from Antigravity to Codex on Windows |
| Merging results, account limits, ready-made downloads, users | Competitors are ahead |

Combining subscriptions, MCP delegation, worktrees, and a terminal UI is not unique. Do not present any of them as a first.

## Advantages worth proving

1. **Safe handoff.** Stop the old worker, capture its final changes, and reject anything it submits later. Proof: a public test that interrupts work between edits.
2. **Recovery after a crash.** Kill the daemon at each step without losing a checkpoint or creating two owners. Proof: automated failure tests.
3. **Native terminal use on Windows, Linux, and macOS without tmux.** Proof: the same scenario in CI on each OS. macOS is not tested yet. CLI Subagents also works on Windows without tmux.

None is an advantage over a competitor until the same scenario has been run against it.

## Delivering work without a permanent MCP wait

| Client | Official mechanism | Status in BatonLoom |
|---|---|---|
| Codex | [app-server](https://learn.chatgpt.com/docs/app-server): start, resume, steer, and interrupt turns; read rate limits. Default transport is stdio; WebSocket is experimental | Used over stdio, with permission requests |
| Antigravity CLI | [Headless mode](https://antigravity.google/docs/cli/headless/) with conversation resume, and an ACP server | Headless mode is used |
| Other clients | One process per turn where the CLI documents a headless mode | Implemented for test programs only |

An attached window that BatonLoom did not start still needs its own wake-up channel.

## Provider rules

Checked 2026-12-25. This is not legal advice; recheck before each release.

| Provider | Published rule |
|---|---|
| Google Antigravity | The [FAQ](https://antigravity.google/docs/faq) permits running the unmodified CLI headless from another harness. It forbids use as a raw model proxy and sharing or pooling entitlements. Users must be 18 or older |
| Anthropic | The [legal page](https://code.claude.com/docs/en/legal-and-compliance) does not let third-party developers offer Claude.ai login, route requests through plan credentials for users, or handle session tokens. Limits assume ordinary individual use. Whether a local orchestrator may start the unmodified CLI needs a separate check |
| OpenAI | app-server is documented for embedding Codex in other products. Subscription terms for this use were not checked |

BatonLoom should start the vendor's own CLI, leave sign-in to it, never read tokens, and not rotate accounts to get around limits.
