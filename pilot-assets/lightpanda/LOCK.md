# Lightpanda pilot asset lock

| field | value |
|---|---|
| version | 1.0.0 (`lightpanda version` prints `1.0.0`) |
| asset | `lightpanda-x86_64-linux` |
| source | https://github.com/lightpanda-io/browser/releases/tag/1.0.0 (official `lightpanda-io/browser` repository, release published 2026-10-02T10:12:01Z, not a prerelease) |
| size | 188268424 bytes |
| sha256 | `aa5a4b8ed53d1e38b3c73f5b2647d0a84a82e6744557f45f9a9c85858aa031c3` |
| checksum source | GitHub release asset `digest` field from the GitHub API, matched by local `sha256sum` |
| signatures / attestations | none published upstream (`/attestations/sha256:…` returns 404; no checksum file among release assets) |
| installed at | `pilot-assets/lightpanda/1.0.0/lightpanda` (gitignored; fetched by `scripts/fetch-lightpanda.sh`) |
| telemetry | upstream README: on by default, disabled with `LIGHTPANDA_DISABLE_TELEMETRY=true`; browserq sets it for every job and the real-browser test asserts it is present in the running `lightpanda` process environment |
| control port | started by agent-browser as `lightpanda serve --host 127.0.0.1 --port <random>`; loopback only, not published, no global config |

Provenance strength: this proves the bytes match what GitHub serves for that
release asset. It does not prove who built them; upstream does not publish
signatures or build attestations for this release.
