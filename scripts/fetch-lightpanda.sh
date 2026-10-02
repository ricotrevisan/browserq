#!/usr/bin/env bash
# Fetch the pinned Lightpanda pilot binary into pilot-assets/ and verify it.
# Project-local only: nothing is installed on PATH or system-wide.
set -euo pipefail

VERSION="1.0.0"
URL="https://github.com/lightpanda-io/browser/releases/download/${VERSION}/lightpanda-x86_64-linux"
# GitHub release asset digest (api.github.com .../releases/tags/1.0.0, assets[].digest),
# re-verified locally on 2026-10-03. Upstream publishes no signed checksum file
# or build attestation for this release.
SHA256="aa5a4b8ed53d1e38b3c73f5b2647d0a84a82e6744557f45f9a9c85858aa031c3"

repo="$(cd "$(dirname "$0")/.." && pwd)"
dest="$repo/pilot-assets/lightpanda/$VERSION"
bin="$dest/lightpanda"
mkdir -p "$dest"

if [[ -f "$bin" ]] && echo "$SHA256  $bin" | sha256sum --check --status; then
  echo "lightpanda $VERSION already present and verified: $bin"
else
  tmp="$dest/lightpanda.partial"
  curl --fail --location --proto '=https' --tlsv1.2 --silent --show-error -o "$tmp" "$URL"
  if ! echo "$SHA256  $tmp" | sha256sum --check --status; then
    echo "sha256 mismatch for $URL; refusing to install" >&2
    sha256sum "$tmp" >&2
    rm -f "$tmp"
    exit 1
  fi
  chmod 0755 "$tmp"
  mv "$tmp" "$bin"
  echo "installed $bin"
fi
# Telemetry is on by default upstream; browserq always sets this for jobs too.
echo "version: $(LIGHTPANDA_DISABLE_TELEMETRY=true "$bin" version)"
