---
name: aiostreams-parity-workflow
description: >-
  Upstream AIOStreams v2.39.3 parity procedure covering API response envelopes,
  auth/cookies, frontend React query contracts, builtins, and Docker smoke tests.
  Use when adding or debugging server endpoints, auth flows, or upstream compatibility.
---

# AIOStreams v2.39.3 Upstream Parity Workflow

Always verify behavior against the `v2.39.3` upstream source before designing or changing backend handlers.

## 1. Inspect Upstream Contracts First
Fetch the authoritative TypeScript server route and frontend caller from `Viren070/AIOStreams` at tag `v2.39.3`:
- Server API route:
  `gh api repos/Viren070/AIOStreams/contents/packages/server/src/routes/api/<path>?ref=v2.39.3 --jq '.content' | base64 -d`
- Frontend client/query expectations:
  `gh api repos/Viren070/AIOStreams/contents/packages/frontend/src/lib/api.ts?ref=v2.39.3 --jq '.content' | base64 -d`
  `gh api repos/Viren070/AIOStreams/contents/packages/frontend/src/app/dashboard/<page>/queries.ts?ref=v2.39.3 --jq '.content' | base64 -d`

## 2. API Envelope & Error Rules
- Standard REST responses use `{ success: true, detail?, data }` via `ApiResponse::ok` / `ok_detail`.
- All error responses (including unmapped API routes `api_not_found` and 404s) MUST return `ServerError(ApiError::...)` so `success` is **`false`**. The upstream frontend `api()` wrapper checks `if (!json.success)` to throw `APIError`.
- Exception: `/api/v1/proxy/generate` returns bare `{ "proxified_url": "..." }` (matching `useGenerateProxyLink`).

## 3. Auth, Sessions & Cookie Rules
- `AIOSTREAMS_AUTH` entries are `username:password` pairs separated by `,` or `;`. `=` is used only for `AIOSTREAMS_AUTH_PERMISSIONS` (`user=admin`).
- `is_secure_request(headers)` checks only `x-forwarded-proto: https` and `x-forwarded-ssl: on`, never `GLOBAL_CONFIG.base_url`.
- `POST /api/v1/auth/login` sets `aiostreams.session` and returns `{ username, isAdmin, permissions, source }`; the SPA navigates to `/dashboard/` by default (with trailing slash).
- Every `/api/v1/dashboard/*` route must sit behind `require_permission_api(..., Permission::Admin)`.

## 4. Docker Smoke Test Verification
Whenever adding a public or authenticated endpoint, update the `Smoke test running container (API + Web UI + Auth)` step in `.github/workflows/ci.yml` to exercise the endpoint end-to-end against both anonymous (`3000`) and auth-required (`3001`) containers.
