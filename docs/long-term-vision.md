# Long-term vision

Status: direction set by the project founder on 2026-12-25. **Nothing on this page is a promise or a description of current features.** For what works today, see the [README](../README.md). For the order of work, see the [roadmap](roadmap.md).

BatonLoom keeps its original idea: one terminal where independent AI CLIs work as a team and an unfinished task can move safely from one to another. The directions below extend that idea. They do not change the scope of `v0.1.0-alpha`.

## Directions

### 1. Resource management

Show which subscriptions and CLIs are available, what quota is confirmed, when it recovers, and what budget the user has set. Respect the user's preferences for each model.

- Show an unknown quota as unknown. Never estimate it silently.
- Follow each provider's rules. Account rotation to get around limits is not a goal.

### 2. Agent Time Machine

Show what each agent did, where a change came from, and what the project looked like at each snapshot. Restore a snapshot or undo selected changes.

- Rollback covers files in captured snapshots. It cannot undo commands with effects outside the project.
- A restore never overwrites newer work without confirmation.

### 3. Portable sessions

An open, versioned format that carries the state of a task between independent CLIs, models, and computers. The working name is `.loom`.

- It carries the goal, checkpoint, decisions, checks, risks, and file changes. It does not need the full dialogue.
- The user sees the contents before export. Credentials are never included.
- An imported file is untrusted input: it cannot grant permissions or start a program.

### 4. Personal agent benchmark

Measure how well models perform on the user's own tasks and repositories: success, regressions, repeated fixes, time, known cost, and quality.

- Results stay on the user's computer unless the user exports them.
- Show the number of samples. A few tasks do not prove that one model is better.

### 5. Intelligent routing

Recommend who should do a task from measured results, available resources, and the user's policy.

- Use deterministic rules when they are enough. Do not spend a model call to choose a model by default.
- Explain each recommendation. The user can always override it.

### 6. Parallel experiments

Run several independent solutions of one task in isolated environments. Compare results, tests, and diffs. A person chooses.

- Show the expected number of model runs before starting.

### 7. Security and governance

Finer access policies, an audit trail, system-level isolation, and approval of sensitive actions.

- Basic security is part of the alpha, not a later addition.
- A Git worktree separates changes. It is not a security sandbox, and the documentation must say so.

### 8. Extensibility

A public SDK, stable protocols, and third-party adapters and extensions that do not depend on one AI provider.

- Publish an interface as stable only after at least two real adapters use it.

## Rules for this page

- Do not add code, tables, or abstractions for these directions until a stage needs them.
- Set priorities after the alpha from real use and feedback.
- Move a direction to the roadmap only with an owner decision and a way to verify the result.

## Architecture check

Checked against P2-02A on 2026-12-25. No irreversible decision was found that blocks a direction. Three points are cheap to handle at the right stage and harder to fix later.

| Point | Affects | Smallest change | When |
|---|---|---|---|
| Token usage from a CLI is not stored. Past turns cannot be recovered | 1, 4, 5 | Keep the usage object reported by the CLI with its turn; keep "unknown" when absent | First real CLI |
| A checkpoint does not point to real files yet | 2, 3, 6 | Record the base commit and a content hash for each real snapshot | Worktree and snapshot stage |
| Task, run, and attempt IDs are counters, unique only within one database | 3 | Add a random installation ID to exported files. Keep local IDs as they are | When export is designed |

These existing decisions already help and should stay: event history is append-only, attempts are numbered, schema versions are explicit, and adapter files carry a version.

One task has one active attempt. This is required for safe handoff and does not block parallel experiments: each variant can be its own task.
