#!/usr/bin/env bash
set -euo pipefail
mode=build
case "$GITHUB_EVENT_NAME:$GITHUB_REF" in
  workflow_dispatch:refs/heads/main)
    if [[ "$PUBLISH" == true ]]; then mode=publish; fi ;;
  push:refs/heads/main)
    title=$(git log -1 --format=%s)
    [[ "$title" == *"[prerelease"* ]] || exit 0
    marker='(^|[[:space:]])\[prerelease:([^]]+)\]$'
    [[ "$title" =~ $marker ]] || { echo 'Expected [prerelease:vX.Y.Z-alpha.N] at the end of the title'; exit 1; }
    VERSION=${BASH_REMATCH[2]}
    mode=publish ;;
  push:refs/tags/v*) VERSION=$GITHUB_REF_NAME; mode=draft ;;
  *) echo 'Run the workflow on main.'; exit 1 ;;
esac
base=$(awk -F'"' '/^version = "/ {print $2; exit}' Cargo.toml)
if [[ "$mode" == draft && "$VERSION" == "v$base" ]]; then
  :
elif [[ ! "$VERSION" =~ ^v[0-9]+\.[0-9]+\.[0-9]+-(alpha|beta|rc)\.[1-9][0-9]*$ || "$VERSION" != "v$base-"* ]]; then
  echo "Expected v$base-alpha.N, v$base-beta.N or v$base-rc.N"
  exit 1
fi
printf 'version=%s\nmode=%s\n' "$VERSION" "$mode" >> "$GITHUB_OUTPUT"
