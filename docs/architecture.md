# Architecture · project 0.1

P1 implements the core, SQLite, and a local TUI with simulators. The modules below are logical. P2 decisions define the boundaries of the daemon, queue, and launch. [Format 1](cli-adapters.md) describes attaching new CLIs through configuration. A separate crate is justified when there are independent dependencies or a testable interface.

## One project, several clients

```text
      TUI         CLI         MCP stdio bridges for each client
       └───────────┴───────────────────────┘
                 private local IPC
                           │
           BatonLoom process of the current user
              ├─ commands → core → journal and queue
              ├─ observation → local views → TUI
              ├─ adapters ↔ managed CLIs and events
              └─ snapshots → isolated working directories
```

One local process serves several projects. Every command checks the user, project_id, run_id, and role. Two Codex instances in the same folder differ by session_id. Model, terminal name, and path are not identifiers. Each process has its own instance_id. Restart does not restore write permission automatically.

The interface can be closed and attached again. In background-process mode, closing the TUI leaves work running and tells the user. Stopping a command is a separate explicit action. Viewing history without active clients does not need a model.

## Modules and interfaces

| Module | What it receives and returns | What it hides and how to verify it |
|---|---|---|
| core | State, participant intent, policy, and time → decision, events, or refusal | Permissions, transitions, attempt limit, versions, and leases. Verify with a transition table and controlled clocks |
| runtime | Command from an authorized session → confirmation. Subscription from a cursor → events | Commit order, timers, scheduling, and recovery after a stop. Repeating a request returns the previous response |
| storage | Atomic write by version, reading state and journal from a position | SQLite and migrations. The same results in memory and on disk for a race between two owners |
| snapshots | Permitted tree plus base → immutable snapshot or refusal reason | Filtering, integrity checks, and recovery. Separately returns late unverified edits |
| adapters | Capabilities, addressed input, observation stream, and termination | Specific CLI protocol, processes, and PTY. The same scenarios for a simulator and a live client |
| activity | Observations → local view state, counters, journal | Rate limiting, gaps, redaction of sensitive data. No access to sending prompts |
| mcp | Tool call → permitted command or request, short response | MCP version, message format, and role capabilities. Diagnostics to stderr only |
| cli / tui | Human actions → commands. Snapshot and events → view | Input, layout, themes, terminal support. No direct DB writes and no independent provider launch |

The core does not depend on Tokio, SQLite, Ratatui, or a provider SDK. CLI, TUI, and MCP use the same permission check in the runtime. The only path for sending a message to a model goes through a permitted runtime action and an adapter. A frame update or observation cannot generate such a request. The test substitute sits at the adapter/process boundary.

## Two streams with different costs

**Observation.** A client reports an event. The adapter assigns session_id, time, local order, type, source, and data quality. Allowed: command start and end, approval, changed file name, process status, output delta, and cost if the CLI provided it. The TUI receives a local projection. Opening a card reads local history. No "how are you" requests, summarization calls, or duplicating stdout into the orchestrator chat.

**Control.** An explicit user action or a permitted task event triggers a command. Durable events for assignment, result, problem, and handoff are recorded before confirmation. There is one completion event per attempt. It can wake the leader only per policy. A new model turn from such a wake-up counts toward cost. An idle client without wake sees the event on the next poll or input.

The streams are separated by queues. Redundant progress updates are coalesced per session; old output is evicted from a bounded buffer with a visible skip marker. A result, approval request, and write refusal are never dropped. Slow rendering does not block stdout reading and does not create new tasks. Unverified output control sequences are isolated from the user's terminal, especially clipboard operations.

## Clients and modes

| Mode | Available | Limitation |
|---|---|---|
| Connected | An open CLI calls MCP tools and takes tasks | We do not promise to read its terminal, wake it, or control its process |
| Active | A confirmed hook or supported channel notifies about an event | Receiving a signal does not prove a turn started; a reply is needed |
| Managed | BatonLoom launches the client and controls input, events, lifecycle, and directory | Automatic reassignment additionally requires verified isolation |

Each adapter confirms list, send, resume, wake, events, usage, stop, approvals, and isolated_write separately by client version and OS. A capability without evidence is disabled. Structured events are preferred. PTY is used to display the original terminal when there is no structured chat. Screen contents do not prove task completion. If only MCP is attached, the panel shows the last known event and its age.

| Client | Starting point for research |
|---|---|
| [Codex](https://developers.openai.com/codex/app-server/) | app-server, native thread ID, and turn events. Do not assume control over an arbitrary Desktop tab |
| [FreeHand](https://github.com/microsoft/FreeHand) | Local help 0.1.5 shows MCP, ACP, print mode, and JSON. Compatibility with a specific model is checked separately |
| [Antigravity](https://antigravity.google/docs/cli/headless/) | Headless mode and JSON events. [Conversation import](https://antigravity.google/docs/cli/commands/resume/) may create a copy |
| [Claude Code](https://code.claude.com/docs/en/cli-reference) | JSON and resume by ID. Do not run two processes on one native session |
| [OpenCode](https://opencode.ai/docs/mcp-servers/) | stdio MCP first. Check input, resumption, and state separately |
| Others | Minimal MCP and explicit polling. If [ACP](https://agentclientprotocol.com/protocol/v1/overview) is supported, study control through it |

A future init command shows found clients, the project, the change plan, and the profile choice for each. Provide preview, backup, safe repetition, a connection check without an LLM, and removal of only its own entries. Configurations without an owner choice are not rewritten. Cross-device transfer and [A2A](https://a2a-protocol.org/latest/specification/) are deferred.

## Data and snapshots

Local SQLite on the user's disk. Tables for projects, sessions, runs, tasks, attempts, snapshots, artifacts, events, acknowledgments, and retry keys. The specific transition interface is the [protocol](protocol.md). State, response, event, and delivery queue are recorded in one transaction. Heavy data is stored outside the tables. Restart reconciles cursors and process states before new assignments.

First save and verify the contents of permitted files, then publish the object atomically, then record the reference. Collect orphaned objects after a waiting period. Do not present incomplete snapshot data as verified. A technical snapshot does not explain the meaning of edits. The agent leaves a short next step within a useful turn, without a separate LLM session.

Each writing attempt gets its own working tree. [Git worktree](https://git-scm.com/docs/git-worktree) separates directories, but some Git data is shared. Revoking a lease closes result acceptance; it does not stop file operations of the old process. Without guaranteed isolation and evidence that the writer stopped, entering blocked is mandatory. During recovery, compare the base, snapshot, and later delta. Do not change the user's original branch before acceptance.

## Permissions and compatibility

- Windows — a named pipe with an ACL for the current user. Unix — a socket in a private directory. One daemon instance through a system lock. WSL is treated as a separate environment. No open port by default.
- Follow the [MCP recommendations](https://modelcontextprotocol.io/docs/2026-07-28/tutorials/security/security_best_practices). Check the project and permissions on every operation. An ID is not a secret. An ambiguous sender does not get write permission. The owner assigns the role.
- Do not read provider key stores or cookies. Use client authorization. An agreed recipient list limits code transfer. Local coordination does not prevent sending text to the selected provider.
- Redact secrets before they reach the journal. Exclude .env, keys, private logs, and escapes from the root through symlinks and junctions. Do not copy full transcripts into the shared DB by default. External actions require an established permissions policy. An approval is bound to a specific session and action.
- Support Windows, Linux, and macOS. Targets are x64 and ARM64 with separate verification marks. Account for Unicode, spaces, CRLF, locks, and process-tree termination.
- Stack base — Rust 2024, Clap, Ratatui, Crossterm, rusqlite. Tokio, portable-pty, a VT emulator, TOML, and Lua remain candidates until need, license, and cost are checked. Plugins without permission limits are not loaded by default.

## Storage implementation clarifications

One SQLite writer behind a bounded queue, short read operations, and WAL on a local disk. [SQLite documentation](https://www.sqlite.org/wal.html#sometimes_queries_return_sqlite_busy_in_wal_mode) describes cases of SQLITE_BUSY even in this mode. Bound waiting and retry count outside the TUI thread. On an indeterminate result, first check the journal by operation key. On timeout, return an explicit error without a fake success.

Store content by digest within the project. Do not create service commits on the user's branch. Choose the specific algorithm and library when checking dependencies. Include references to large path lists and the unverified delta in the handoff package, with access checks on read. A copy edited to hide secrets is for viewing only and cannot automatically be applied as the source file.

Object publication, the DB transaction, and later delivery are three phases with recovery, without promising joint atomicity of the file system and DB. Protect an object from cleanup for the entire read and publication interval, including reuse of an old digest. Before deletion, recheck in a shared critical section that there are no references and no active users of the object. Age alone does not prove a file is free. The initial 30-minute protection interval is subject to testing. If Windows will not delete a busy file, place it in a deferred-cleanup queue and recheck the conditions before each attempt.
