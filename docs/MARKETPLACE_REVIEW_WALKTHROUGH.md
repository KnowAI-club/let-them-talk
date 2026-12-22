# Self-Hosted Marketplace Review Walkthrough Endpoint

## Overview

`MissionControlDashboard` (`src/ui/dashboard.ts`) provides an optional, unauthenticated, unlisted video walkthrough endpoint so operators submitting plugins to vendor marketplaces (OpenAI Platform, Anthropic Claude Directory, Google Gemini Extensions, etc.) can serve a reviewer demo recording directly from their verified HTTPS domain without storing large binary media in Git or relying on third-party video hosts.

---

## Configuration

| Variable / Option | Default | Description |
| --- | --- | --- |
| `PAM_WALKTHROUGH_DIR` | `${PAM_DATA_DIR:-./data}/walkthrough` | Directory containing `<slug>.mp4` files (persisted on the Docker data volume `/var/lib/know-mesh/walkthrough` in production). |
| `MissionControlOptions.walkthroughDir` | — | Optional programmatic override used in tests or custom embeddings. |

---

## Endpoints

### 1. `GET` / `HEAD /walkthrough/<slug>`
- **Slug Validation**: Strictly matches `^[a-zA-Z0-9_-]{8,80}$` (prevents path traversal).
- **Responses**:
  - `200 OK` (`text/html; charset=utf-8`): Responsive dark-themed HTML5 `<video controls playsinline preload="metadata">` watch page branded dynamically from `MeshRuntimeSettings.branding.app_name` and request origin, with a direct link to `/walkthrough/<slug>.mp4`.
  - `404 Not Found` (`application/json`): Returned when `<slug>.mp4` does not exist.
- **Headers**: `X-Robots-Tag: noindex, nofollow`, `Cache-Control: no-store`.

### 2. `GET` / `HEAD /walkthrough/<slug>.mp4`
- **Processing**: Streams directly from disk via `fs.createReadStream` (never buffers the full video in RAM) and destroys the read stream on client disconnect (`req.on('close')`).
- **Byte-Range Streaming**:
  - Without `Range` header: `200 OK`, `Content-Type: video/mp4`, `Accept-Ranges: bytes`, `Content-Length: <total>`.
  - With `Range: bytes=<start>-<end>`: `206 Partial Content`, `Content-Range: bytes <start>-<end>/<total>`, `Content-Length: <chunkLen>`.
  - Invalid range: `416 Range Not Satisfiable`.
- **Headers**: `X-Robots-Tag: noindex, nofollow`, `Cache-Control: public, max-age=86400`.
