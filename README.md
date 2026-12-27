<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset=".github/assets/logo-dark.svg">
    <img src=".github/assets/logo-light.svg" alt="BatonLoom" width="600">
  </picture>
</p>
<p align="center">One terminal chat for several AI CLI agents.</p>
<p align="center">
  <a href="LICENSE"><img alt="License: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-4fb7c4?style=flat-square"></a>
  <a href="https://github.com/BatonLoom/batonloom/actions/workflows/ci.yml"><img alt="CI" src="https://img.shields.io/github/actions/workflow/status/BatonLoom/batonloom/ci.yml?style=flat-square&branch=main&label=CI"></a>
  <img alt="Status: alpha" src="https://img.shields.io/badge/status-alpha-e0a43a?style=flat-square">
</p>
<p align="center">
  English | <a href="README.uk.md">Українська</a> | <a href="README.ru.md">Русский</a>
</p>

![A worker gets stuck, another agent takes over its files, and the leader reviews the diff](.github/assets/demo.gif)

<p align="center"><sub>Recorded with <code>batonloom demo --team</code>: scripted agents, no AI model.</sub></p>

BatonLoom puts the AI CLIs you already use into one chat. Give one agent a goal and name another: the first plans, the second does the work, and the first checks the result. If an agent gets stuck, another one continues from its files and notes.

### Installation

Check [Releases](https://github.com/BatonLoom/batonloom/releases) for binaries. Once a build is published, use the [one-command installers](docs/releases.md#installation-after-the-first-public-build) for Windows x64, Linux x64 or macOS Apple Silicon.

To build from source, use a current stable [Rust toolchain](https://rustup.rs) and a C compiler:

```bash
cargo install --locked --git https://github.com/BatonLoom/batonloom batonloom
```

Try it without an account or a model:

```bash
batonloom demo --team    # the scene above, in the chat
batonloom check --team   # the same steps as plain text
```

### Start

```bash
cd your-project
batonloom
```

1. Type `/new` and add Codex or Antigravity. BatonLoom shows the models that the CLI itself reports, and its login command if you are not signed in.
2. Add the second agent the same way.
3. Write one message:

```text
@codex give agy this task: add a dark theme to the settings page
```

Choose "Start together". After that, BatonLoom asks only for permission requests. Each agent uses its own subscription and limits.

Type `/` for all commands. `/diff` shows changed files, `/handoff` passes an unfinished task on, `/sessions` opens earlier conversations. See the [terminal guide](docs/terminal.md).

### Agents

| Agent | Status |
|---|---|
| Codex CLI | Checked on Windows |
| Antigravity CLI | Checked on Windows |
| Your own CLI | Described in a [JSON file](docs/cli-adapters.md), without changes to BatonLoom |

BatonLoom starts the official programs. It does not read their login files or tokens.

### What makes it different

**Works today**

- **Old results cannot overwrite new work.** After a handoff, a late result from the previous agent is rejected. `batonloom check --team` shows this.
- **Handoff to a different CLI.** The next agent gets the files, the checkpoint, and the task, not a copied chat. On Windows, Codex finished a task that Antigravity had started.
- **No tmux on any system.** On Windows it runs in an ordinary terminal, without WSL.
- **Looking costs nothing.** History, diffs, and activity never call a model. If a CLI does not report its cost, BatonLoom shows "unknown".
- **New models appear by themselves.** The list comes from the CLI, not from BatonLoom.

**Planned**

- Limits and recovery time of each subscription in one view.
- A history of who changed what, with restore from a snapshot.
- More tested CLIs.

The [roadmap](docs/roadmap.md) has the full list.

**Compared with similar projects**

| | BatonLoom | [Agent Manager](https://github.com/wainmann/agent-manager) | [CLI Subagents](https://github.com/lunati228/CLI-Subagents) | [Orchestrator](https://github.com/ryderderder/orchestrator) |
|---|---|---|---|---|
| Interface | One chat | Terminal dashboard | Inside another agent's CLI | tmux panes |
| Built-in CLIs | 2 | 14 | Several | Several |
| Needs tmux | No | Yes, psmux on Windows | No | Yes |
| Windows without WSL | Yes | Yes, with psmux | Yes | No |
| License | Apache-2.0 | Apache-2.0 | Apache-2.0 | MIT |

Based on their public READMEs on December 26, 2026. If you need many CLIs today, Agent Manager supports more. Details are in the [comparison](docs/research/market.md). Corrections are welcome.

### Limits of the alpha

- Real Codex and Antigravity were checked only on Windows. On Linux, BatonLoom was tested with local test programs. It has not been run on macOS.
- In a Git project, each agent works in its own copy (a worktree). BatonLoom does not merge the result into your project; it shows you the folder and the diff.
- An agent sees only committed files.
- A worktree is a separate folder, not a sandbox.
- A team moves on only while the chat is open. After you reopen it, type `/start`.

### Documentation

[Terminal guide](docs/terminal.md) · [CLI adapters](docs/cli-adapters.md) · [Architecture](docs/architecture.md) · [Protocol](docs/protocol.md) · [Product vision](docs/product-vision.md) · [Roadmap](docs/roadmap.md)

### Contributing

Read the [contributing guide](CONTRIBUTING.md) before you open a pull request. Report vulnerabilities as described in the [security policy](SECURITY.md).

### License

[Apache-2.0](LICENSE). You may use, change, and share BatonLoom, also in commercial products. If you distribute it, keep the license and the [author notice](NOTICE), and mark the files you changed.

BatonLoom is an independent project. It is not affiliated with OpenAI or Google.
