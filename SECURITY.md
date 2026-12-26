# Security policy

## Report a vulnerability

Use **Security → Report a vulnerability** in this repository. Do not open a public issue. Include the version, the operating system, and the steps. Remove tokens and private paths from logs.

Only the latest version gets fixes during the alpha.

## What BatonLoom protects

- It starts a program only after you allow it, and asks again if the program file changes.
- The daemon listens only on a local pipe or socket of the current user.
- It does not read the login files of the AI CLIs.
- Permission requests from a CLI wait for your answer. No answer means deny.

## What it does not protect

- An agent runs with your user account. A Git worktree is a separate folder, not a sandbox.
- BatonLoom cannot see actions that a CLI allows by its own settings.
- Prompts, answers, and actions are stored unencrypted in the local state folder.
- It does not protect against other software that already runs under your account.

See [Permission requests](docs/cli-adapters.md#permission-requests) for details.
