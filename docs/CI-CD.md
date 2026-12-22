# GitHub Actions CI/CD Guide

**Let Them Talk** ships with two zero-hardcode GitHub Actions workflows under `.github/workflows/` designed around its 3-submodule workspace (`packages/proto`, `packages/core`, `packages/plugins`) and Node 22 native TypeScript runtime.

---

## 1. Continuous Integration (`.github/workflows/ci.yml`)

Runs automatically on every `push` to `main`, every `pull_request` targeting `main`, and on manual `workflow_dispatch`:

1. **`test-and-package`**
   - Checks out the parent repo and all 3 submodules recursively (`submodules: recursive`).
   - Enforces Node `>= 22.18.0`, runs `npm ci`, executes all 13 integration/security/DAG tests (`npm test`), and runs the 6-agent pure-gRPC demo (`npm run demo`).
   - Stamps, validates JSON manifests, and builds all 6 marketplace `.zip` bundles (`ltt package-plugins`), uploading them as the `marketplace-plugins` workflow artifact.
2. **`docker-smoke`**
   - Generates an ephemeral `.env` via `ltt init` and validates both `docker-compose.yml` and `deploy/docker-compose.reverse-proxy.yml` (`docker compose config --quiet`).
   - Builds `Dockerfile` (respecting `.dockerignore`) and boots the container live on `127.0.0.1` to verify all 3 planes:
     - **Ingress (`:8443`):** `/healthz`, `/.well-known/oauth-protected-resource`, and unauthenticated `401` + RFC 9728 `WWW-Authenticate` header on `/ingress/claude-duet/mcp`.
     - **Mission Control UI (`:8080`):** `/privacy` and `/terms`.
     - **Pure-gRPC Spine (`:50051`):** live `ltt routes --server 127.0.0.1:50051`.

---

## 2. Continuous Delivery & Deployment (`.github/workflows/cd.yml`)

Runs on `push` to `main`, SemVer tags (`v*.*.*`), and manual `workflow_dispatch`:

1. **`verify`** — Runs `npm ci && npm test` before any publish or deploy.
2. **`publish-ghcr`** — Builds and pushes multi-arch (`linux/amd64`, `linux/arm64`) images to `ghcr.io/<owner>/<repo>` with `main`, `latest`, `sha-<short>`, and SemVer tags (`vX.Y.Z`, `X.Y`) using GitHub Actions BuildKit caching.
3. **`release-bundles`** — On `v*.*.*` tag pushes (or `workflow_dispatch`), packages all 6 marketplace `.zip` bundles + `SHA256SUMS` and automatically publishes a GitHub Release with attached archives.
4. **`deploy-production`** — Opt-in (`vars.DEPLOY_ENABLED == 'true'`), runs in the `production` GitHub Environment on `main` pushes or manual dispatch (`deploy=true`), updates the target host via SSH + Docker Compose, and runs the 6-point `ltt doctor` check against `https://${PAM_DOMAIN}`.

---

## 3. Repository Variables & Secrets

CI and GHCR publishing work **out of the box** with zero extra configuration when the repository and its submodules are public. Configure the following under **Settings → Secrets and variables → Actions** (or the `production` environment) to customize domain stamping or enable automated deploys:

| Kind | Name | Required? | Default / Purpose |
| :--- | :--- | :--- | :--- |
| Variable | `PAM_DOMAIN` | Optional | `mesh.example.com` — domain stamped into marketplace `.zip` bundles and checked by `ltt doctor` |
| Variable | `DEPLOY_ENABLED` | Optional | Set to `true` to enable the `deploy-production` job |
| Variable | `DEPLOY_RUNNER` | Optional | `"ubuntu-latest"` — override with `'["self-hosted", "linux"]'` for private-LAN/VLAN hosts without public SSH |
| Variable | `DEPLOY_APP_DIR` | Optional | `/opt/let-them-talk` — checkout directory on the target host |
| Variable | `DEPLOY_COMPOSE_FILE` | Optional | `deploy/docker-compose.reverse-proxy.yml` — compose file used during deploy |
| Variable | `DEPLOY_SSH_PORT` | Optional | `22` — SSH port on the target host |
| Secret | `DEPLOY_SSH_HOST` | For deploy | Target host IP or hostname reachable from `DEPLOY_RUNNER` |
| Secret | `DEPLOY_SSH_USER` | For deploy | SSH user with Docker Compose permissions |
| Secret | `DEPLOY_SSH_KEY` | For deploy | Private SSH key authorized on the target host |
| Secret | `DEPLOY_KNOWN_HOSTS` | Optional | Pinned `ssh-keyscan` host key entry (recommended for strict host checking) |
| Secret | `PAM_INGRESS_TOKEN` | Optional | Enables check #5 (authenticated MCP handshake) in post-deploy `ltt doctor` |
| Secret | `SUBMODULE_READ_TOKEN` | Optional | Only needed if the 3 submodule repos are forked privately |

### Deploying to a Private-LAN / VLAN Host (No Public SSH)

If your production VM only accepts SSH on a private LAN/VLAN (e.g., behind OPNsense/Proxmox with no public port 22), register a lightweight GitHub Actions self-hosted runner on that LAN, set `DEPLOY_RUNNER` to `'["self-hosted", "linux"]'`, and configure `DEPLOY_ENABLED=true` plus the SSH secrets in the `production` environment.
