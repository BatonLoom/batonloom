# Contributing

Bug reports, tested CLI configurations, and small fixes are welcome. For a new feature, open an issue first and compare it with the [roadmap](docs/roadmap.md).

## Build and test

You need a current stable Rust toolchain, a C compiler, and Git 2.25 or later. No AI account is needed: the tests use local test programs.

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked
cargo run --locked -- check --team
```

To see the interface, run `cargo run --locked -- demo --team`.

## Rules

- Drawing, history, diffs, and activity must never call a model.
- Everything that works with the mouse must work with the keyboard, and the other way around.
- Show an unknown cost or a missing capability as unknown. Do not guess.
- Name a CLI or an operating system as supported only after a real check, and say what was checked.
- Tests must not use a paid model.
- Write code comments, interface text, and documentation in US English. README translations are the exception.
- Never commit tokens, personal logs, or private paths.

## Pull requests

Keep one topic per pull request. Describe what changed for the user, which commands you ran, on which system, and what you did not check. If an AI agent wrote the code, read and test it yourself before you send it.

By contributing, you agree that your work is published under [Apache-2.0](LICENSE). You keep the copyright to it.
