# Acceptance and cost

For P2, control scenarios by stage have been added to the shared checks. In particular, verify that a client refuses to keep waiting, that no model polling occurs, that the queue survives closing stdio, and that an indeterminate send outcome is handled. Verify the [configuration format](cli-adapters.md) separately from permission to launch.

All thresholds below are measurement targets. There is no evidence of reaching them yet. Every report must state the build version, OS, architecture, terminal, client versions, mode, data source, metric availability, and test run number.

## Model policy

| Profile | Delegation | Cost |
|---|---|---|
| Economy (default) | Only permitted participants, minimum dependent steps | No background discussions, periodic LLM reports, or a second review by default. Handoff when needed |
| Balanced | An additional participant or review for a complex part | Summary of a significant stage, review of selected tasks within budget |
| Performance | Parallel variants by explicit choice | Upper limits and stopping when they are reached still apply |
| Custom | The user sets the number of sessions, handoffs, time, and permitted recipients | Explicitly permitted wake-up, retry, and review events |

In every profile, monitoring is local. No LLM calls to update the UI. Viewing sessions alone must work without an orchestrator. Do not attach coordination tools to an ordinary chat without need. In a team mode, even MCP schemas and another wait turn can cost tokens. Do not make a model call inbox_wait forever. Queue retention and delivery belong to the local adapter. If that is impossible, show the Connected limitation.

By default, there is one active generation per session and up to two handoffs per task. Do not allow a delegation cycle. Check the recipient, budget, and state before sending. When a limit is known to be exhausted, wait or hand off to a permitted worker. If the budget cannot be measured reliably, do not promise a monetary cap. If a strict limit is required, stop until the user decides.

## How to prove savings

1. Use the same repository, initial snapshot, result criteria, CLI versions, and models. Separate cases: one agent, two without a failure, three with a failure after C1.
2. Compare manual forwarding, an existing solution with the same capabilities, and BatonLoom Economy. In a separate comparison, test a direct single CLI against the same agent behind the TUI. Keep successful and failed runs. Account for cold and warm cache separately.
3. Collect for every participant the number of turns, input, output, cached parts, extra schema size, retries, wake-ups, time, manual actions, and test outcome. Distinguish tokens from subscription limits. Do not double-count cache included in total input. Show different tokenizers per model as well.
4. For comparable successful runs, compute the relative change in total measured cost as (BatonLoom team cost − manual team cost) / manual team cost. The denominator must be positive. Show directly observed coordination costs separately when they can be isolated. The difference in total costs may include rework. Publish the comparison with the alternative separately, along with the failure rate.
5. Research target — median additional cost up to 5% relative to the manual scenario at equal quality. Also publish variance, sample size, and worst case. When metrics are unknown, state "cost unknown". Label estimates based on text volume separately. Live paid runs require an agreed budget.

## Pre-release checks

| ID | Action | Acceptance criterion |
|---|---|---|
| OBS-01 | Simulators produce activity for 10 minutes. Switch tabs, resize, change theme, scroll, and expand cards | The count of requests sent to a model is zero. Separately confirm there are no extra calls during ordinary chat |
| OBS-02 | Disable events for one session and the quota for another | Age, unknown quota, and source are visible. No invented percentages |
| UI-01 | Repeat the main actions with a mouse, then without a mouse; check Cyrillic, wide characters, and a small window | Focus, draft, and recipient are preserved. Another agent's approval is never accepted by accident |
| UI-02 | Fill the buffer with noisy output, disconnect the TUI, and reconnect | Skip marker present, result and approval preserved, reconnection does not repeat the task |
| OPS-01 | Race of two claims, lost ACK, retry with a changed body, stale epoch | One winner, one accepted result, previous response on retry, conflict on change |
| REC-01 | [Control scenario](walkthrough.md), crash before and after snapshot, before and after commit | Target: 30 interruptions per OS without losing a confirmed snapshot. Unverified changes are always marked |
| REC-02 | Indeterminate outcome of an irreversible action or a writer that cannot be stopped | No blind retry and no reuse of the same working directory |
| ACL-01 | Two identical CLIs, two projects, a secret in output, a path outside the workspace | No foreign events, authority, exported secrets, or access outside the project |
| OS-01 | Windows, macOS, Linux, and WSL separately. Restart, locks, Unicode, spaces, CRLF | List the actual tested builds for each client/OS pair. The simulator is counted separately |

## Terminal performance

In a release build on fixed hardware, measure cold and warm start to the first interactive frame, p50/p95 frame time under an event stream, idle CPU, and memory of the TUI together with the daemon, separately from child CLIs. Targets: start under 100 ms, up to 60 frames/s under active work, under 50 MiB for our own part on the test set. When idle, update only on events or timer deadlines. State the terminal size, history volume, and number of sessions. Bound buffers and redraw only changed areas.

## Additional pre-integration checks

1. The same snapshot is published again after it was selected for deletion. Cleanup keeps the object, and the new reference is readable after a restart.
2. Hold the database while the user browses messages. The interface accepts input, waiting is bounded, and a retry after an unknown outcome does not create a second effect.
3. Send a write at the lease boundary at the same time as the timer. One revocation, one epoch change, the write is not accepted. Separately check the leader's decision for a stale snapshot.
4. Open 1, 10, and 30 noisy sessions. Compare process memory, dropped updates, and responsiveness. Check long-line wrapping with Unicode when the width changes, and an unavailable clipboard. Output with OSC 52 does not change the clipboard.
