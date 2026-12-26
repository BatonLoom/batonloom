# Coordination protocol 0.1 · project

See the [P2-01B wire contract](local-coordination.md) for the first transport subset. Session commands cannot assign or clear leadership. Operator control is separate. The queue cursor is per recipient and distinct from the run journal sequence.

Version 0.1 applies to BatonLoom commands. The CLI manifest version and the MCP version are independent. Delivery and recovery in P2 define behavior on inbox_wait cancellation, stdio shutdown, ACK loss, and an indeterminate turn outcome. The bridge being alive does not confirm that the model is ready.

Local MCP tools via tools/call. The fields below refer to arguments and structuredContent. The [handoff example](walkthrough.md) describes the expected behavior. The server sets the sender. The list of operations below describes internal capabilities; the runtime limits what a given role can do.

## Minimum set for the model

The worker gets four action groups — task (get, accept, decline an offer, submit), checkpoint (save, read a permitted fragment), message (read, send), and report (problem). The leader also gets team (participants and run) and dispatch (assign, hand off, review, cancel). The operator interface controls leader assignment and policy. The native adapter handles registration, leases, transport acknowledgments, and deduplication without an LLM request. Keep tool descriptions short and measure the cost of their actual transmission by the client.

Lifecycle commands that do not yet have a project, run, or task pass only identifiers that already exist. For reading, the access scope and cursor are enough; for modifying an existing task, a version check is mandatory. Technical lease renewals are bound to the attempt and epoch, do not change the content revision, and do not take away the agent's ability to submit a result. Receipt acknowledgment differs from acceptance of work.

## Contract

Every call is bound to a project and run. Changes require request_id and the protocol version; an existing task requires task_id and expected_revision. A worker write also requires epoch and an active lease. Leader commands require leader_epoch. Versions and epochs are integers; server time is UTC. IDs are opaque and shortened in examples. An unknown major version is rejected. Success returns the current revision, epoch, state, and data; an error returns code, retryable, and the current version when the caller has read permission.

| Tool | Input | Effect |
|---|---|---|
| session_join | invitation, client, version, capabilities | The participant gets a session_id and confirmed modes. A new process does not inherit permissions from a name alone. |
| session_list | run_id | Statuses, client, and available modes: poll, wake, spawn, resume, isolated_write, quota_signal. |
| run_start | goal, participants, policy_id | Records the user-assigned leader, recipient list, and limits. |
| task_create | goal, acceptance[], scope[], base, dependencies[] | Creates queued after checking for cycles. |
| task_assign | target, reason | The leader creates an addressed offer in offered state. |
| inbox_wait / event_ack | after_seq, timeout_ms / event_id | Request up to 20 s with retry. ACK confirms delivery. |
| offer_decline | offer_id | Only the recipient of an active offer. Withdraw the offer and return the task to queued without issuing a lease. |
| task_claim | offer_id | Only the recipient. Atomically creates an attempt, lease, and new epoch, and returns the continuation package. |
| task_renew | attempt_id | The adapter confirms the process is alive. Renewal is not progress. |
| checkpoint_save | summary, done[], pending[], decisions[], next, checks[], paths[] | The daemon checks the scope, records a snapshot, and returns a checkpoint_id. |
| task_report | kind, evidence_ref, retry_at? | Records a blocker. Model signals are verified by the adapter. |
| task_handoff | target, reason, checkpoint_id | Leader or permitted policy. After an isolation check, revokes the previous lease and creates a new offer. |
| artifact_read | artifact_id, offset, length | Read permitted fragments on request. |
| message_send | recipient, task_id, text | Conversation within the team without changing permissions. |
| task_submit / task_review | snapshot_id, checks[] / snapshot_id, verdict, notes | The decision applies only to the submitted snapshot. approve records it once; reject returns the task to queued or blocked when attempts are exhausted. |
| task_cancel / run_stop | reason | Revoke the lease, cancel the queue, stop managed processes, and keep the journal. |

## Ownership and failures

```text
queued → offered → running → review → done
            ↓          ↓        ↓
          queued    recovering  queued
                       ↓
                 offered / blocked

any unfinished status → cancelled
```

From blocked, a new offer is allowed after the cause is resolved. Cancellation revokes permissions, withdraws the offer, and moves the task to cancelled. There are no transitions from done or cancelled. Offer expiry returns the task to the queue. Only one task_claim wins the transaction. Entering recovering immediately revokes publication permission and increments epoch. The same rules apply to a voluntary handoff from running. An offer does not grant write permission. Defaults: heartbeat 15 s, lease 60 s, offer 45 s. An expired lease blocks writing even before the timer fires. Checks are performed atomically with the write.

1. Check the session, authority, and project. For an already processed request_id from the same sender, return the stored response if the content matches; otherwise return ID_REUSE. Repeating an old success does not extend the lease.
2. Check epoch, owner, deadline, revision, and whether the transition is allowed. Errors: STALE_OWNER, LEASE_EXPIRED, VERSION_CONFLICT, NOT_READY, POLICY_DENIED, SNAPSHOT_MISSING. A conflict requires re-reading the state.
3. Update the task and store the response and event in one transaction. seq grows within a run. Delivery is at least once; the recipient removes duplicates by event_id. On reconnect, take events after the last continuously acknowledged seq. If history was deleted, get a current queue snapshot.
4. If the leader is lost, only a successor designated in advance can obtain a new leader_epoch through a conditional update. Old commands lose force. With no successor, the task waits for the user.

## Continuation package

Required fields — task_id, goal, acceptance, scope, base, snapshot_id, checkpoint_id or null, done, pending, next, decisions, checks, unverified_delta, risks. Each checks entry contains a status, test identifier, and the snapshot it ran on. Files changed after a check require re-checking. By default, the summary is at most 4 KiB UTF-8 and a notification at most 512 bytes. Large lists are passed by reference with a size. Chat history is excluded. A byte limit is not a token estimate.

- Save after a meaningful step, before a risky operation, and on a handoff request. While changes are active, the adapter offers to save progress every 90 s. A technical snapshot without an explanation is marked separately.
- A snapshot stores the base commit and a list of permitted additions, edits, deletions, modes, and new files with digests. If files change during reading, repeat the capture or mark it unreliable. The user's working folder is not cleaned.
- After a stop, compare the snapshot with the current tree. Put later edits into unverified_delta, exclude secrets, and ask the successor to check them separately. If the old process cannot be stopped, only a new isolated copy of the confirmed snapshot is allowed, with a warning about unknown changes. Otherwise blocked.
- Without a checkpoint, pass the original goal, base, observed changes, and unknown steps. If there is no safe base — blocked. No invented percentages. On a conflict with the current branch — review with manual approval.
- Before a retry, check actions already performed. On an indeterminate outcome of an irreversible operation — blocked until an operator checks. Redelivering a message does not ensure one-time execution of an external command.

## Successor selection

Confirmed quota_exhausted excludes the affected resource until retry_at or an explicit check. A short rate_limited with a known deadline allows bounded waiting. A single 429, silence, or a network timeout does not prove subscription exhaustion. auth_required requires sign-in; permission_required requires an operator decision. The quota percentage may be unknown.

Filter by data permission, required tools, isolation, availability, and budget. Choose by user priority, then current load and session_id. Two sessions sharing exhausted quota are excluded together when the sharing is confirmed. The leader is eligible on equal terms. With no candidate — wait without endless retries.

## Deadlines and change of owner

- In a running process, measure deadlines with a monotonic clock. Keep UTC for journals and diagnostics. On restart, do not carry over a previous monotonic deadline and do not restore write permission from UTC time alone. First confirm the attempt state and isolation.
- If a lease has already expired when a new command is checked, record recovering, revoke the owner, increment epoch and revision, and reject the write with LEASE_EXPIRED in one transaction. The rejection must not roll back the revocation itself. The timer and the command cannot both perform the revocation. A regular renewal does not create a progress event.
- On confirmed leader loss, increment leader_epoch and remove the leader's authority even without a designated successor. A brief connection loss is not confirmation by itself. If there is no successor, control commands wait for the owner's decision.
- On submit, close the lease and record attempt_id and snapshot_id. On review, compare both with the current version and verify integrity. Only one accepted attempt per task. Repeating a previously confirmed request does not change state.

## P2-02A implemented subset

- **Background lease renewal:** The `batonloom mcp` bridge process renews active worker leases in the background using the daemon-supplied `LeasePolicy.heartbeat_interval_ms` (15 s for a 60 s lease; daemon rejects values exceeding half the lease TTL before readiness). There is no model-facing renewal tool. Renewal is bound to `(session, instance, generation)` stored in `attempt_bindings` (SQLite v5), does not increment `revision`, emits no progress event, and never counts as model activity. It keeps at most one in-flight renewal per attempt, retries transient retryable/storage errors with bounded backoff while the lease remains valid, and stops only on stdin EOF, IPC loss, connection replacement, submission/cancellation/recovery, or a permanent renewal rejection (`STALE_OWNER`, `LEASE_EXPIRED`, `POLICY_DENIED`, `NOT_FOUND`, `UNAUTHORIZED`) for that specific attempt. Model errors on other tool calls never cancel active renewals.
- **Checkpoints (`task.checkpoint`):** Workers save immutable `record_only` checkpoints (`files_captured: false`, daemon-generated `checkpoint_id` and `snapshot_id`, checks marked `self_reported: true`). Maximum canonical payload size is 4 KiB UTF-8; oversized payloads and unknown fields are rejected without truncation.
- **Submission (`task.submit`):** Workers submit only the latest checkpoint of their active attempt with a `result` up to 2 KiB UTF-8. Lease closes in the same transaction; the leader receives a durable `task_submitted` event. After submission, the worker may read only its own attempt state, verdict, and review notes via `task.get`.
- **Review (`dispatch.review`):** Leaders approve or reject by `submission_id` or `snapshot_id`. Reject requires non-empty `notes` (up to 2 KiB UTF-8) and returns the task to `queued` preserving the latest checkpoint and review notes for the next worker's continuation packet (no chat history). Approve transitions to `done` once with `files_captured: false`.
- **Recovering boundary:** Agents cannot assign a task from `recovering`; the leader can only cancel it. The operator can return it to work with a [handoff](#p2-03-implemented-subset).

## P2-03 implemented subset

The operator can move an unfinished task to another managed session, or to the next turn of the same session. Choose the agent that worked on the task, type `/handoff`, and choose who continues. BatonLoom asks for confirmation. The operator IPC method is `handoff_task`. Agents cannot start a handoff.

1. **Refusals first.** Both sessions must have their own worktrees, act in the same run, and start from the same commit. The receiving session must be idle, and its working copy must be unchanged. A refusal at this step does not disturb the running agent.
2. **Fence.** The task leaves the previous attempt before its turn is stopped. Any later checkpoint or submission from that attempt is rejected with `STALE_OWNER`.
3. **Stop.** If BatonLoom cannot confirm that the previous program stopped, no files are copied. The task stays in `recovering`, and the operator can repeat the handoff.
4. **Files.** The latest verified snapshot is copied into the receiving worktree. This covers all changes of the previous session since its base commit, not only this task. If files changed outside a confirmed turn, for example after a crash, BatonLoom asks whether to include them or leave them out. Line endings follow the Git settings of the project, as in any checkout. Ignored files and likely secrets are not copied; the next worker gets their paths.
5. **Offer.** The task returns to `queued` and is reserved for the receiving participant. On claim, the continuation packet has the goal, the latest checkpoint, and `handoff`: reason, changed files, files that were not copied, and whether the previous stop was confirmed. Chat history is not included.
6. **Start.** The TUI then sends one message that asks the receiving session to continue. This is a normal turn and uses the model. Through IPC, the message is sent only with `start: true`.

Not implemented: handoff requested by the leader, automatic choice of a successor, sessions with different base commits, and merging into a working copy that already has changes.

## Team runs from the interface

The operator can start a team from existing sessions of one project. Each session needs its own worktree, an adapter with team tools, and no other team role.

1. **New team.** Type `/team` and the goal, choose one leader and at least one worker, and confirm. BatonLoom creates the run, links the sessions, and sends the goal to the leader. IPC method: `start_team_run`.
2. **Plan.** The leader creates and assigns tasks with its team tools and ends its turn. Workers are not started yet.
3. **Start work.** Choose any member, type `/start`, and confirm. Every idle session with a waiting task gets one message. If results are waiting for review, the leader gets one message with the diffs, up to 24 KiB in total. IPC method: `start_team_work`.

The daemon never starts these turns by itself. After the operator confirms a team, the open chat calls `start_team_work` when all members are idle: for the work, the review, and one rework. A failed or stopped turn, a task that was not handed in, or a second rejection ends this, and `/start` goes on. When every task is accepted, the chat unlinks the sessions from the run. Accepted work stays in the worktree of its session; BatonLoom does not merge it into the project. A team has up to 8 sessions.
