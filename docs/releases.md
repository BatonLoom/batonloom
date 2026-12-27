# Building and publishing an alpha

Every push to main runs formatting, Clippy, workspace tests and the team demo check on Linux, Windows and macOS. Normal commits and pull requests do not publish anything.

## Publish a specific version

End the subject of the **last commit** pushed to main with a marker:

```text
Improve routing and model selection [prerelease:v0.1.0-alpha.1]
```

The base version must match Cargo.toml. Use alpha.2 next, or beta.1 or rc.1 when ready. Earlier commits and message bodies are ignored. For a squash merge use the final title. Each published tag points at the tested commit. Never reuse a version.

## Build manually

Open Actions → CI → Run workflow on main. Enter the version. Leave **Publish** unchecked for artifacts only. Check it to publish after all checks pass. Pushing a matching version tag separately still creates a draft for manual review.

The package job builds a Windows x64 MSI and portable ZIP, Linux x64 and Apple Silicon macOS archives, and SHA256SUMS. The MSI upgrade version uses the first two Cargo version components and the CI run number. Packages are unsigned. Checksums detect damaged downloads and do not replace code signing.

## Installation after the first public build

Windows x64, PowerShell:

```powershell
irm https://raw.githubusercontent.com/BatonLoom/batonloom/main/install.ps1 | iex
```

The MSI adds the CLI to the user PATH. Reopen the terminal. Uninstall in Windows Settings → Apps.

Linux x64 or macOS Apple Silicon:

```sh
curl -fsSL https://raw.githubusercontent.com/BatonLoom/batonloom/main/install.sh | sh
```

Run as a normal user. The script requests sudo for installation in /usr/local/bin. To uninstall, remove /usr/local/bin/batonloom. Neither installer installs agents. Stop the old daemon with /shutdown before upgrading.
