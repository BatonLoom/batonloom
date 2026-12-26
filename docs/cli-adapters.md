# CLI adapters · format 1

The P2 project contract. Active commands are listed in the README. The example below describes a fictional client without keys. Files in the repository do not launch anything by themselves.

## How to add your client

1. Specify the executable and how to communicate with it. For a simple program, stdin and stdout are enough. For an event stream, provide a field mapping. For an interactive program without an API, terminal mode is available.
2. Describe the available option values and their corresponding arguments. The user selects them in one form. Settings may differ between two instances of the same CLI.
3. Validate the file and inspect the launch plan without invoking the program. For a real launch, separately confirm permissions, the working directory, and trust in the specific file.
4. If the client requires its own two-way protocol, use a suitable built-in driver or an external converter that implements the same contract. The core and TUI do not change when adding a compatible client.

### JSON-stream example

```json
{
  "version": 1,
  "id": "example-cli",
  "label": "Example CLI",
  "driver": "process",
  "program": "example-cli",
  "args": [
    "run",
    "--json",
    {"option": "provider", "flag": "--provider"},
    {"option": "model", "flag": "--model"},
    {"option": "effort", "flag": "--reasoning"},
    {"option": "style", "flag": "--style"}
  ],
  "options": [
    {"id": "provider", "label": "Provider", "choices": ["local"]},
    {"id": "model", "label": "Model", "choices": ["small", "large"]},
    {"id": "effort", "label": "Reasoning", "choices": ["low", "high"]},
    {"id": "style", "label": "Style", "choices": ["brief", "full"]}
  ],
  "input": "stdin_text",
  "output": {
    "format": "jsonl",
    "event": "/type",
    "map": {"token": "delta", "final": "result", "failed": "error"},
    "text": "/data/text",
    "session": "/data/id"
  },
  "resume": {"flag": "--resume"}
}
```

When model=large and effort=high are selected, the resulting argument array is `["run","--json","--model","large","--reasoning","high"]`. An omitted option adds neither a flag nor a value. An example response on one stdout line is `{"type":"final","data":{"text":"Done","id":"demo-17"}}`. The `result` line ends the CLI response. The decision to accept the task itself remains with the BatonLoom protocol.

### Minimal text client

```json
{
  "version": 1,
  "id": "example-text",
  "label": "Example Text",
  "driver": "process",
  "program": "example-text",
  "args": ["--stdin"],
  "input": "stdin_text",
  "output": {"format": "text"}
}
```

### Interactive client

```json
{
  "version": 1,
  "id": "example-terminal",
  "label": "Example Terminal",
  "driver": "terminal",
  "program": "example-terminal",
  "args": []
}
```

In P2-01A, a terminal client can be validated and planned. PTY launch belongs to P2-01C. If there is no verified PTY for the platform, offer a manual launch and attach through MCP if the client supports it. For pure MCP without launching a child program, no launch config is required.

## Normative rules

| Field | Rule |
|---|---|
| version, id, label | Integer 1. Adapter and option identifiers follow the pattern `[a-z][a-z0-9_-]{0,63}`. The display label is 1–96 UTF-8 bytes. |
| driver | In format 1, a user file may use process and terminal. A built-in driver name cannot be overridden by a file. |
| program | One program name from PATH or an absolute path in the target OS syntax. Relative paths with a separator, control characters, command-string parsing, variable substitution, and searching in the project folder by default are forbidden. A path with spaces remains one value. validate/plan do not depend on the program existing. |
| args | Required ordered array of up to 128 elements. A string is one literal argument; an object is an option and flag pair. For a selected option, two separate arguments are added at the object's position. Each declared option is bound exactly once. Duplicate, extra, and missing bindings are rejected. |
| options | Optional list of up to 32 unique id, label, choices entries. From 1 to 256 unique strings per list. By default, nothing is selected. provider, model, and effort have designated meaning in the UI; other arbitrary parameters are available under "More". Exact match against choices. No substitution of another value on error. |
| input | process requires stdin_text or stdin_jsonl. The first form sends UTF-8 without an added newline, then EOF. The second sends one object with request_id and text fields, then LF and EOF. In both cases, one process invocation serves one turn. |
| output | process requires text or jsonl. In text, only format is allowed. In jsonl, event, map, and text are required. session is additionally allowed. Paths are non-empty JSON Pointers per RFC 6901, starting with /, with correct escaping of ~0 and ~1. No expression interpreter is needed. |
| resume | Optional object with flag for process + jsonl with a session pointer. The flag and native ID pair are appended to the end of argv only for a confirmed resume. The ID comes from a previous result of this session and is bound to the project, profile, and client. Do not accept an ID from task text. |
| team_tools | Optional, process only. `agents_mcp_config` declares that the CLI loads MCP servers from `.agents/mcp_config.json` in its working directory. Without it, team tools are unavailable for the adapter. |
| terminal | input, output, resume, and team_tools are absent. Input and output are meant for a human. Automatic key sending, success detection from the screen, and granting write permissions because the program launched are forbidden. |

The JSON file is UTF-8 up to 256 KiB. Reject unknown fields, duplicate keys at any level, wrong types, unsupported versions, and empty required strings. Do not allow control characters in settings. Flags are one key of the form `-m` or `--model-name` made of ASCII letters, digits, hyphen, and underscore, with a letter after the leading hyphens. Dynamic values and IDs do not start with a hyphen. The config has no shell, conversion scripts, secrets, global environment variables, permission switches, arbitrary network addresses, or prompt templates. The string `"$(...)"` in a literal argument remains data. Arguments such as `"-"` are allowed as literals.

## Output, errors, and limits

- text shows a response only with valid UTF-8, non-zero stdout length, and a successful exit. stderr is diagnostics with a separate limit. Do not append it to the response, history, or the next request.
- jsonl reads one UTF-8 object per line and accepts LF and CRLF. Handle splits in the middle of a character and several lines per read. The last complete record may appear before EOF without LF. Skip empty lines. A string event type is mapped through map to delta, result, or error. At least one result type is required. An unknown string type is ignored with a local counter. Invalid JSON or a missing required field in a known event is an error.
- delta is for display only. Final text comes from the single result, without re-appending deltas. When session is set, extract a non-empty string ID from result. For delta and error, the ID is optional. error, contradictory or duplicate finals, a non-zero exit, EOF without result, a timeout, or exceeding a limit preclude success. Record the fact of an indeterminate outcome if the request may already have been sent. Retry on timeout is forbidden.
- Initial driver limits are 1 MiB per line, 8 MiB of stdout per turn, and 64 KiB of diagnostic stderr tail. Read both channels in parallel. Bound waiting and cleanup, cancel the child process, and collect its status. Do not print raw control sequences. Show an error with a code and field path without dumping the config, request content, or secrets.
- Example error groups — invalid_manifest, unsupported_version, invalid_option, unsupported_capability, program_not_found, protocol_error, output_limit, timeout, cancelled, process_failed. The validate/plan exit code is 0 on success, 2 for invalid input data, and 1 for environment and read errors.

## Trust and real launches

An adapter file affects program execution with the user's permissions. Syntax validation does not prove it is safe. A file from a project is inert until manually imported. Keep accepted copies and trust decisions outside the repository in the user directory. Forbid ID collisions and silent replacement. Show the source, resolved absolute path, argv, directory, program version, and access boundaries. When the program, path, definition, or permission scope changes, request new consent. Do not automatically run even --help on an unverified file.

Launch directly with an argument array, without a shell and without auto-starting .bat/.cmd files. Do not pass task text, secrets, or history in arguments. The runtime sets the working directory. The child process environment is limited to the necessary minimum and permitted client authorization. Daemon secrets, other clients' secrets, and other sessions' invitations are not inherited. Built-in drivers may implement special protocols only within the boundaries of the shared policy.

choices describes the author's wishes. When a verified catalog exists, use the intersection with values allowed for the specific provider and model. Without a catalog, label it "from profile, compatibility unverified". The CLI sets its own default. If the client does not confirm the model actually applied, show the requested value and an unknown status. Setting effort does not mean access to the model's internal reasoning.

## Built-in driver: `antigravity` (`agy`)

Format 1 user manifests remain unchanged (`process` and `terminal` only; `"antigravity"` is a reserved driver ID and cannot be overridden by a user manifest). Alongside `process`, BatonLoom provides a built-in `antigravity` driver for managed sessions targeting the documented `agy` headless stream-JSON protocol (`--input-format stream-json --output-format stream-json`, one process per turn, prompt written as a single `{"event":"user","message":{"content":"..."}}` line on stdin followed by EOF, never via `-p` or argv).

- **Events:** Parses the nested `agy` stream-JSON format where event payloads live under the event-name key:
  - `init`: top-level `conversation_id` and nested `init.{model, cwd, tools, permission_mode}` (`model` is present only when `--model` was passed).
  - `step_update`: nested `step_update.{conversation_id, step_index, state, step_type, text_delta, duration_seconds, usage}`. When `step_type == "error_message"` (even with no text), the session displays `"Antigravity reported a temporary error and may be retrying"` until the next step or `result` arrives; BatonLoom never retries on its own.
  - `result`: nested `result.{conversation_id, status, response, error, usage, duration_seconds, num_turns, model}`. Flat `result` events without a nested `result` object are rejected as protocol errors.
  - Unknown event types and undocumented fields are skipped with counters (`ignored_unknown_events`, `ignored_unknown_fields`); documented fields are not counted as unknown.
- **Statuses & errors:** Documented statuses are `SUCCESS`, `ERROR`, `CANCELED`, `INTERRUPTED`, `INVALID`, `WAITING`, and `RUNNING`. A turn succeeds only on a single `result` with `result.status == "SUCCESS"` and exit code `0`. `CANCELED` and `INTERRUPTED` map to cancelled turns; `WAITING` fails with a clear message explaining that headless stream-json mode cannot answer permission or input prompts; `ERROR`, `INVALID`, `RUNNING`, duplicate `result`, `step_update` after `result`, EOF without `result`, and non-zero exit fail with classified errors (temporary model unavailability / `503` / capacity, not logged in / `401`, rate limit / quota / `429`, permission denied / `403`, or general failure). Numeric status codes (`401`, `403`, `429`, `503`) are matched as standalone numbers only. There is no automatic retry after `may_have_been_sent`.
- **Metadata preservation & resume:** `conversation_id` (and `init.model` when present) is persisted immediately upon `init` and survives errors, stops, output limits, and daemon restarts. `result.usage` is persisted regardless of result status. Resume appends `--conversation <conversation_id>` only from a previous turn of the same session, project, profile, and adapter.
- **Limits:** Uses a dedicated finite **64 MiB** stdout cap per turn (1 MiB per line, 64 KiB rolling stderr tail) without retaining the full streamed delta history in RAM; existing `process` adapters keep their 8 MiB default unchanged.
- **Profile options and turn limit:** Supports `model`, `effort` (`none`, `low`, `medium`, `high`, `xhigh`, `max`), `mode` (`accept-edits`, `auto`, `plan`; omitted by default), and `sandbox` (`on`/`off`; enabled by default via `--sandbox`). `--dangerously-skip-permissions` is unsupported and rejected. Turn timeout is stored on the profile (`turn_timeout_secs`, defaulting to 30 minutes, valid range 1 minute to 4 hours); existing `process` adapters remain unchanged.
- **Environment & trust:** Starts from a cleared environment and forwards only a minimal OS profile allowlist (`USERPROFILE`, `LOCALAPPDATA`, `APPDATA`, `HOMEDRIVE`, `HOMEPATH`, `PATH`, `SYSTEMROOT`, `WINDIR`, `TEMP`, `TMP` on Windows; `HOME`, `USER`, `PATH`, `TMPDIR`, `XDG_*` on Unix) without logging values, reading `~/.gemini`/login files, or leaking daemon secrets/invitations. Same P2-01C trust rules apply (canonical absolute binary path, SHA-256, working directory, scope, no `.bat`/`.cmd`/shells); binary updates require new operator confirmation. SHA-256 verification reads the executable incrementally in bounded chunks outside the daemon database writer thread, then rechecks the grant and session/turn state before launch; the full file contents are verified again before every turn.
- **Usage & compatibility status:** Raw `usage` objects from `result` are persisted per turn (`managed_turns.usage_json`) and shown without cost computation (`unknown` when absent). Verified on Windows with a release build and real `agy` 1.6.4 using model `gemini-4-hydrogen-low`: the CLI returned a response through BatonLoom, continued the conversation on the next turn, and reported persisted usage. Stopping a real turn was also checked on Windows. Real `agy` on Linux and macOS is not verified.
- **Permissions:** See [Permission requests](#permission-requests). The event format above applies only when `approvals` is `cli-rules`. Observed with `agy` 1.6.4 in that mode: it writes files outside its folder without asking, and it denies MCP tools while still reporting `SUCCESS`. BatonLoom reads `denied_actions` and adds a `[BatonLoom]` line to the reply. MCP tools work only if the user's own `agy` settings allow them, for example with `mcp(batonloom/task)`. BatonLoom does not change those settings.
- **With `approvals` set to `ask` or `deny`:** BatonLoom runs `agy acp`. It accepts model names from that mode, such as `gemini-4-hydrogen`, or the same name with a reasoning level, such as `gemini-4-hydrogen-low`. The `effort` values `none` and `max` are not available. An unknown model stops the turn before the message is sent.

## Built-in driver: `codex`

The `codex` driver runs `codex exec --json` for each managed turn and sends the prompt on stdin. `"codex"` is a reserved driver ID.

- **Options:** `model`, `effort` (any level that the installed Codex accepts), and `sandbox` (`read-only` by default, or `workspace-write`). `workspace-write` also needs a trust grant with the `workspace_write` scope.
- **Permissions:** See [Permission requests](#permission-requests). With `approvals` set to `ask`, BatonLoom runs `codex app-server`. With `deny`, it runs `codex exec` with `approval_policy="never"`, and actions that need approval are not run. BatonLoom never passes the flag that bypasses approvals and the sandbox.
- **Resume:** The next turn uses the thread ID that Codex returned, within the same session, project, and profile.
- **Team tools:** The MCP server is passed as `-c` arguments for one turn. Global Codex settings are not changed. The arguments contain the invite file path, never the secret.
- **Discovery:** BatonLoom checks `BATONLOOM_CODEX_PATH`, `PATH`, the default bun and npm folders, `~/.local/bin`, and the Microsoft Store package on Windows. It resolves bun and npm launchers to the native program. An invalid override is reported, not replaced. Checked with real bun installs on Linux and Windows and a real npm install on Windows. The Microsoft Store lookup was checked with one real installation. For Antigravity, use `BATONLOOM_AGY_PATH`. `bunx` runs from a temporary cache and is not detected; use `bun add -g @openai/codex`.
- **Compatibility status:** Checked on Windows with `codex-cli 0.180.0-alpha.5.1`: reply, resume, stop with a confirmed process tree, and one team task claimed, checkpointed, and submitted with a real diff. With `approvals` set to `ask`, one allowed and one denied command, resume, and a team task running at the same time as an Antigravity turn were also checked. Real Codex on Linux and macOS is not verified.

## Models and sign-in

After the operator trusts the program, the `agent_info` operation runs these commands in the daemon. They start no model turn. They run outside the project folder, with the same reduced environment as a turn and a 40-second limit.

| CLI | Models | Sign-in state |
|---|---|---|
| Codex | `codex debug models`: listed models and their reasoning levels | `codex login status` |
| Antigravity | `agy models` | Signed in if the list is not empty |

If a command is missing or its answer changes, the chat says that there is no list and a model name can be typed. BatonLoom does not read login files, and a part of an API key that Codex prints is removed.

## Program check

The whole program file is read for its SHA-256 when you add an agent. For a program of 16 MB or more, later checks in the same daemon read it again only if its size or times changed. Smaller programs are read before every turn. A changed program needs a new consent. This does not protect against software that can replace the program and restore its times.

## Permission requests

Codex and Antigravity have an `approvals` option: `ask` (default) or `deny`. With `deny`, actions that need permission are refused without a question. Antigravity also has `cli-rules`: it then decides by itself and can write files anywhere without asking.

With `ask`, the turn pauses when the CLI requests permission. The request appears in the chat with the session, the exact action, the folder, and the reason if the CLI gives one. Choose an answer with the arrows and Enter, or with the mouse. The letters below work after Tab or `/approvals`.

| Answer | Key | Effect |
|---|---|---|
| Allow once | `a` | Only this action |
| Allow for session | `s` | Shown only when the CLI itself offers it. The CLI decides what counts as the same action |
| Deny | `d` | The CLI is told that the action was refused |

- No answer in 10 minutes, a stopped turn, or a closed daemon means deny. Waiting does not use up the turn time limit. Closing the chat keeps the request waiting in the daemon.
- The CLI decides when to ask. BatonLoom does not see actions that the CLI allows by its own rules or settings. This is not a sandbox.
- An allowed action runs outside the CLI's usual limits, even when the trust grant is `read_only`.
- Every request and answer is stored in the local event journal, including the text of the action.
- The BatonLoom team tools of a session linked to a team participant run without a question. They only change tasks in BatonLoom.
- Codex can review requests by itself. BatonLoom turns this off for its own sessions. If Codex does not confirm it, the turn stops before the message is sent.
- Codex requests that need typed input, not a yes or no, are declined.
- Trust grants for these two CLIs must be created again after this change.
- User adapters do not support permission requests.
- Checked on Windows with real `agy` 1.6.4: one allowed and one denied file, `deny`, and a team task. Network, MCP tool, and session-wide requests were checked only with test programs or not at all.
