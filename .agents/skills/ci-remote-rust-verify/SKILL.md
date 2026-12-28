---
name: ci-remote-rust-verify
description: >-
  Remote GitHub Actions build, Clippy, test, and GHCR publish verification workflow
  when no local Rust toolchain is available. Use to push changes, watch CI runs,
  and extract stripped compiler/test diagnostics efficiently.
---

# Remote Rust CI & GHCR Verification

Use this workflow whenever verifying code changes in `Code-xed/aiostreams-rs`.

## 1. Commit & Push
Stage changed workspace files, commit cleanly, and push to `main`:
`git add ... && git commit -m "<type>(<scope>): <summary>" && git push origin main`

## 2. Find & Watch Run
Run the bundled watcher script or query GitHub CLI:
[watch_latest_ci.sh](./scripts/watch_latest_ci.sh)
Or run directly:
- `gh run list --repo Code-xed/aiostreams-rs --limit 3 --json databaseId,headSha,status,conclusion`
- `gh run watch <RUN_ID> --repo Code-xed/aiostreams-rs --exit-status` (always set a generous `NotificationTimeoutSeconds` such as `450` instead of polling in a loop).

## 3. Diagnose Failures Fast
If a job fails, extract diagnostics by workspace location:
- Compilation/Clippy diagnostics:
  `gh run view <RUN_ID> --repo Code-xed/aiostreams-rs --log-failed | grep -n -B 2 -A 5 'crates/' | head -n 160`
- Step summary & check annotations:
  `gh run view <RUN_ID> --repo Code-xed/aiostreams-rs --json jobs --jq '.jobs[] | {name, conclusion, steps: [.steps[] | {name, conclusion}]}'`
- Published GHCR image tags:
  `gh api /users/Code-xed/packages/container/aiostreams-rs/versions --jq '.[0:3] | .[] | {id, tags: .metadata.container.tags, updated_at}'`

Note: `Check formatting` (`cargo fmt --all -- --check`) in `.github/workflows/ci.yml` has `continue-on-error: true`, so ignore its annotation when all subsequent jobs (`check`, `clippy`, `test`, `release`, `docker-build-publish`) succeed unless a formatting cleanup commit was explicitly requested.
