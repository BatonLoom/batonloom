# Control scenario · handoff T-14

This is a design example, not a record of a real run. To see a handoff that runs, use `batonloom check --team`.

This is a test project. The client names and role assignment are examples. The user chooses their own team. No real provider was called. The owner permitted three specific sessions to work in the test project. Two writing processes use isolated directories. If these conditions do not hold, see the alternatives below.

**User input to Codex.** "You are the leader. Add a status filter with tests. Use FreeHand and Antigravity. If someone hits a limit, continue yourself or hand the task to an available participant."

| Step | Event | What the person sees | What the model needs |
|---|---|---|---|
| 1 | Codex gets the available session list and assigns T-14 to FreeHand | Participants and task on screen | Goal, participants, criteria |
| 2 | FreeHand accepts T-14 with epoch 1. Antigravity checks the requirements separately | Two active cards | Each gets its own short brief |
| 3 | FreeHand records C1 on S1. Then it changes a test and stops | Parser is ready, test changed later | Saving C1 is built into current work |
| 4 | The adapter confirms quota exhaustion. The core revokes write access, epoch 2 | Reason, time, and the last snapshot are visible | One blocked event to the leader if the leader must decide |
| 5 | Available Antigravity accepts the offer, epoch 3 | New worker and a late-change warning are shown | Only the continuation package and requested files |
| 6 | FreeHand sends the old result | STALE_OWNER event in the local journal | No extra model turn is needed |
| 7 | Antigravity checks the delta, finishes the filter, and submits S2 | Tests for S2 are visible | Short result and a link to S2 for Codex |
| 8 | Codex checks the criteria and accepts the result | One accepted result for T-14 | Reply to the user |

## Package the successor receives

| Field | Example value |
|---|---|
| task_id, goal | T-14, add filtering of the list by status |
| acceptance | The filter works, omitting the filter preserves the previous result, tests pass |
| scope, base | src/filter.rs, tests/filter.rs, test base B0 |
| checkpoint_id, snapshot_id | C1, S1 |
| done, decisions | The parser handles the optional parameter, response format unchanged |
| checks | Parser check passed on S1. The full suite was not run |
| pending | Wire the filter and check behavior without the parameter |
| unverified_delta, risks | D1 contains a late change to tests/filter.rs. The author did not confirm it is finished |
| next | Compare D1 with S1, then check the test for the missing parameter |

Snapshots and D1 are pseudonyms in this table. The previous chat text and full logs are not needed.

## Required alternatives

- The "take it myself" option goes through assignment by Codex, acquiring a lease, and the same package. The leader role does not bypass the write check.
- When no worker is available, the task waits. Do not cycle through the same quota resource.
- When a client is silent, distinguish missing data from quota. Check the process and the lease. If a stop is unconfirmed and there is no isolation, block writing.
- If C1 is lost, do not confirm that the parser is ready. Recover only what can be verified from the base and safe files. If the base is unavailable, ask for a decision.
- If there is no wake-up channel, show the wait on screen. Delivery to the queue does not mean the model has started responding.
- If Codex stops, the successor is chosen only from the list permitted by the owner. Without such a list, tasks are preserved and issuing new assignments is suspended.
