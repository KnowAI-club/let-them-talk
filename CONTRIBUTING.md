# Contributing to Let Them Talk

Thank you for contributing to **Let Them Talk**! This project is structured as a parent orchestrator repository linked via Git submodules to 3 focused child repositories:

| Path | Repository | Responsibility |
| :--- | :--- | :--- |
| `/` | `KnowAI-club/let-them-talk` | CLI (`pam`), Mission Control UI, Docker/Caddy/Nginx deploy templates, end-to-end tests & docs |
| `packages/proto` | `KnowAI-club/let-them-talk-proto` | Pure-gRPC `proto3` contract, `MeshRuntimeSettings` schema, TypeScript wire constants |
| `packages/core` | `KnowAI-club/let-them-talk-core` | Control Server, SQLite 3-Tier Memory, DIFC Security, 5-Protocol Router, DAG Broker, RuntimeSettingsStore |
| `packages/plugins` | `KnowAI-club/let-them-talk-plugins` | Bidirectional Plugin Driver SDK, Cloud Streamable-MCP Ingress, OAuth 2.1, Wake Dispatcher, 6-agent catalog |

## Development Setup

```bash
git clone --recurse-submodules https://github.com/KnowAI-club/let-them-talk.git
cd know-mesh
npm ci
npm test
npm run demo
```

## Coding Rules

1. **Node 22 Native TypeScript:** Run `.ts` directly with `node --no-warnings`. Always use explicit `.ts` relative imports, `import type` for type-only imports, no `enum`, and no constructor parameter properties (`constructor(private x)`).
2. **Zero Hard-Coding:** Never hard-code domains, IPs, routing algorithms, SLAs, or secrets. Wire new knobs through `MeshRuntimeSettings` or `.env.example`.
3. **Side-by-Side Documentation:** Every new endpoint, RPC, or behavior must update its corresponding `.md` doc in the same commit.
4. **Child-First Commits:** Commit and push changes in `packages/proto`, `packages/core`, or `packages/plugins` before updating submodule pointers in the parent repo.

## CI/CD

GitHub Actions workflows live in `.github/workflows/ci.yml` (test, demo, plugin packaging, and 3-plane Docker smoke) and `.github/workflows/cd.yml` (multi-arch GHCR publish, tagged GitHub Releases, and optional production deploy). See **[docs/CI-CD.md](./docs/CI-CD.md)** for repository variables and secrets.
