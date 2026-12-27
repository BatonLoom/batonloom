#!/bin/sh
# Run in a subshell so a truncated download cannot start installation.
(
set -eu
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-x64 ;;
  Darwin-arm64) platform=macos-arm64 ;;
  *) echo "Supported binaries: Linux x86_64 and macOS Apple Silicon." >&2; exit 1 ;;
esac
repo=BatonLoom/batonloom
asset=batonloom-$platform.tar.gz
tmp=$(mktemp -d)
trap 'rm -f "$tmp/releases" "$tmp/sums" "$tmp/archive" "$tmp/cli"; rmdir "$tmp"' EXIT
fetch() { curl -fsSL --proto '=https' --proto-redir '=https' "$1" -o "$2"; }
fetch "https://api.github.com/repos/$repo/releases?per_page=30" "$tmp/releases"
# Only accept a version tag. Never execute API values or follow asset URLs from JSON.
tag=$(grep -Eo '"tag_name"[[:space:]]*:[[:space:]]*"v[0-9]+\.[0-9]+\.[0-9]+(-(alpha|beta|rc)\.[0-9]+)?"' "$tmp/releases" | head -1 | cut -d'"' -f4)
if [ -z "$tag" ]; then
  echo "No public build yet. See https://github.com/$repo" >&2
  exit 1
fi
base=https://github.com/$repo/releases/download/$tag
fetch "$base/SHA256SUMS" "$tmp/sums"
expected=$(awk -v file="$asset" '$2==file {print $1}' "$tmp/sums")
fetch "$base/$asset" "$tmp/archive"
if command -v sha256sum >/dev/null; then
  actual=$(sha256sum "$tmp/archive")
else
  actual=$(shasum -a 256 "$tmp/archive")
fi
[ "$expected" = "${actual%% *}" ] || { echo "Checksum mismatch" >&2; exit 1; }
tar -xOzf "$tmp/archive" batonloom > "$tmp/cli"
test -s "$tmp/cli"
bin=/usr/local/bin
if [ ! -d "$bin" ]; then sudo mkdir -p "$bin"; fi
sudo install -m 755 "$tmp/cli" "$bin/batonloom"
echo "Installed BatonLoom $tag in $bin. Try batonloom demo --team"
)
