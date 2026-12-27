# Terminal interface

BatonLoom is a chat in your current terminal. It does not open a separate screen. When it starts, the earlier shell output moves up. After you quit, that output and the conversation are in the terminal history.

| Command | Opens |
|---|---|
| `batonloom` or `batonloom work` | The chat with your real agents. It starts the background daemon if none is running |
| `batonloom demo --team` | The same chat with three scripted agents that play a team task: a stuck worker, a handoff, and a review. No accounts or model calls. Its files are removed when you quit |
| `batonloom demo` | A chat with two local simulators, for trying the interface |

There is one conversation stream. Each message shows which agent sent it or received it. The line under the input shows who gets the next message.

## Commands

Type `/` to see the list, then choose with the arrows and Enter, or with the mouse.

| Command | Action |
|---|---|
| `/new` | Add an agent: Codex, Antigravity, or your own CLI. Shows the program, its SHA-256, the folder, and the permission before you allow it |
| `/agents` | Choose a session by label, team role, model, reasoning level, and status |
| `/label @codex-2 Backend` | Give a session a local nickname. Use `/label @codex-2` to edit it or clear the field to remove it |
| `/sessions` | Open an earlier conversation, also of a removed agent |
| `/team` | Give one goal to a leader and workers |
| `/start` | Go on with a team that stopped |
| `/handoff` | Pass an unfinished task to another agent |
| `/diff` | Show changed files. `/diff last` shows the last turn, `/diff unsaved` shows changes outside a confirmed turn |
| `/stop`, `/resume` | Stop the current turn, or continue a paused queue |
| `/approvals` | Answer waiting permission requests |
| `/history` | Print earlier messages of this agent |
| `/role` | Join or leave a team as this agent |
| `/attach` | Create an invite for a CLI that you run yourself |
| `/import` | Add your own CLI from a [manifest file](cli-adapters.md) |
| `/remove` | Stop this agent for good |
| `/retry` | Save messages again after a storage error (demo only) |
| `/settings` | Appearance, mouse, and the selected agent’s model. Use `/settings @agy` to edit another idle agent without switching chats |
| `/help` | Commands and keys |
| `/shutdown` | Stop the background daemon |
| `/quit`, `/exit` | Close the chat. The daemon and running turns continue |

`batonloom demo` without `--team` shows only the commands that work without a daemon.

### Models and sign-in

After you allow Codex or Antigravity in `/new`, BatonLoom asks that program for its models and shows them as a list. BatonLoom has no model list of its own, so a CLI update brings its new models without a BatonLoom update. For Codex, the reasoning levels also come from the chosen model. For Antigravity, select a model family first, then choose Reasoning separately. BatonLoom maps the pair to the exact variant advertised by the CLI. Saving changes only that session. File permissions stay unchanged. "Another model" accepts a typed name.

If the CLI is not signed in, `/new` shows its login command. Sign in there and choose "Check again". BatonLoom does not read or store the login. See [the commands it runs](cli-adapters.md#models-and-sign-in).

`@name` at the start of a message chooses the agent. BatonLoom sends messages by the session ID. The name is a short label for that ID: it does not move to another agent while the chat is open, and a full session ID works after `@` too.

Type `@` inside a message and choose a worker with the mouse or Tab. Esc removes the unfinished mention. A local label stays with the session and is never sent to the model. The team role appears only when assigned. Changing a label does not grant permissions or change who leads.

## Work together

Use `/new @codex` to add another agent with the same CLI. Choose its folder and settings independently. The two agents have separate session IDs and may share an account and its limits.

Try `@codex ask @codex-2 to review the parser` or `@agy ask @codex to write tests`. Confirm **Start together** to use BatonLoom's MCP tools. No `/team` command is needed. Explicit worker mentions take priority over plain names. If an explicit worker is missing or the team cannot start, the draft stays in the chat.

Agents outside a team do not know about each other. If a message to one agent names another, for example `@codex give agy this task: ...`, the chat asks once whether they should work together. After "Start together":

1. The first agent plans and gives out the tasks.
2. The named agents work, each in its own copy of the project.
3. The first agent checks the result. It can send the work back once. After a second rejection the team waits for you.

No step asks again, except permission requests, and every step uses the model of its agent. Esc stops the team. It also stops when a turn fails or a task is not handed in; `/start` goes on. The steps run only while the chat is open: after you close it, the current turn ends and the team pauses.

At the end the chat shows the folder with the files of each worker. BatonLoom does not copy them into your project.

`/team` does the same with a choice of roles.

## Keys

| Key | Action |
|---|---|
| Enter | Send, or choose the selected row |
| Alt+Enter, Ctrl+J | New line |
| Tab | Next agent, complete a command, or open a permission request |
| Up, Down | Move in a list, or go through your earlier messages |
| Esc | Close a list, or stop the working agent |
| Ctrl+C | Clear the text. Press twice to quit |

Pasting never sends a message. Holding Enter does not send a message or confirm a question.

## Mouse

While you type, the terminal keeps the mouse, so scrolling and copying work as usual. BatonLoom takes the mouse only while a list or a question is open. To click at any time, turn the mouse on in `/settings`. `--no-mouse` turns it off.

## Permission requests

A request appears in the chat above the input with the agent, the exact action, and the folder. See [Permission requests](cli-adapters.md#permission-requests).

Letters that you type into a message never answer a request. The letter shortcuts work only after Tab or `/approvals`.

## Appearance

The first start asks for one of four looks. Change it later in `/settings`.

| Look | Colors |
|---|---|
| Color, dark terminal | Accent, code, and colored backgrounds for diffs, errors, and permission requests |
| Color, light terminal | The same with light backgrounds |
| Minimal | Color only for `+` and `-`, success, and errors. No backgrounds |
| No color | None |

The choice is saved as `ui.json` in the state folder. `--theme`, `--mono`, `--ascii`, and the `NO_COLOR` variable apply to one run and are not saved. `--ascii` also replaces the symbols.

## Guarantees and limits

- Opening lists, switching agents, resizing, and reading history or diffs never call a model.
- A model is called when you send a message, or when you confirm `/team`, `/start`, or a handoff.
- Short activity lines, such as an edited file, appear only if the CLI reports them. The chat shortens them, groups repeated searches, and shows BatonLoom's own messages to a team as one line.
- Tokens and cost are shown as unknown when the CLI does not report them. BatonLoom does not calculate cost.
- A connected CLI that you run yourself cannot be started, stopped, or messaged from the chat.
- While the daemon is slow, the chat stays usable for typing and shows what it waits for. The next action starts after the current one.
- During a long turn the running time is redrawn rarely, so you can scroll up and read. New text from an agent still moves the terminal to the bottom.
- A long diff is cut in the chat, and the chat says so.
