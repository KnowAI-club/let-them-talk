# Runtime Settings & Hot-Swappable Routing Protocols

Let Them Talk enforces a **zero-hardcoding** architecture across the controller and all child repositories (`@let-them-talk/proto`, `@let-them-talk/core`, `@let-them-talk/plugins`). Every routing policy, SLA, memory threshold, DIFC security rule, plugin toggle, and transport timer can be updated **live without restarting** via:

1. **Mission Control UI** $\rightarrow$ **Runtime Settings & Routing Protocol** card (`GET /settings`, `PUT /settings`, `POST /settings/reset`)
2. **Pure-gRPC API** $\rightarrow$ `MemoryGovernanceService.GetRuntimeSettings`, `UpdateRuntimeSettings`, `ResetRuntimeSettings`
3. **CLI** $\rightarrow$ `pam config get`, `pam config set '<json>'`, `pam config reset`
4. **Seed File / Environment** $\rightarrow$ `PAM_SETTINGS_FILE=./config/settings.example.json` and `PAM_PLUGINS_CONFIG=./config/plugins.example.json`

All updates are atomically validated and persisted in the SQLite `mesh_settings` table (surviving container/VM restarts) and broadcast to the live audit stream as `SETTINGS` events.

---

## 1. Selectable Routing Protocols (`routing.protocol`)

Switch the active routing protocol live from the Mission Control dropdown or via CLI:

```bash
node --no-warnings ./bin/ltt.ts config set '{"routing":{"protocol":"STRICT_PRIORITY"}}'
```

| Protocol | Algorithm | Best Used When |
| :--- | :--- | :--- |
| `BANDIT_UTILITY` *(default)* | Discounted Beta-Bernoulli quality posterior $\times$ log-saturated feature affinity $\times$ Little's Law queueing delay against `pillar_sla_ms` | Autonomous 24/7 operation where agents have varying reliability and latency |
| `STRICT_PRIORITY` | Strictly follows `routing.preferred_plugins_by_pillar[pillar]` order, skipping offline/disabled/circuit-open plugins | Deterministic routing where you always want a specific primary & fallback order |
| `LOWEST_LATENCY` | Ranks eligible plugins by lowest EWMA latency / Little's Law estimated wait time | Latency-sensitive interactive workflows |
| `ROUND_ROBIN` | Cycles deterministically across eligible plugins per pillar using a per-pillar cursor | Evenly distributing quota/load across multiple subscribed agents |
| `STICKY_AFFINITY` | Pins each pillar to the last healthy plugin that succeeded until it goes offline, saturates, or trips its circuit breaker | Maximizing KV-cache / session locality on a single specialist |

---

## 2. HTTP & gRPC Endpoints

| Surface | Endpoint | Auth | Behavior |
| :--- | :--- | :--- | :--- |
| Mission Control UI | `GET /settings` | `PAM_ADMIN_TOKEN` / Cookie | Returns `{ ok, version, updated_at_ms, updated_by, settings }` |
| Mission Control UI | `PUT /settings` | `PAM_ADMIN_TOKEN` / Cookie | Deep-merges (or replaces when `merge: false`) `settings`, validates bounds, persists to SQLite, hot-reloads router/DIFC/memory/wake URLs |
| Mission Control UI | `POST /settings/reset` | `PAM_ADMIN_TOKEN` / Cookie | Resets all settings to defaults and increments version |
| Pure gRPC | `MemoryGovernanceService.GetRuntimeSettings` | gRPC Spine | Returns `RuntimeSettingsResponse { settings_json, version, updated_at_ms, updated_by }` |
| Pure gRPC | `MemoryGovernanceService.UpdateRuntimeSettings` | gRPC Spine | Accepts `{ settings_json, actor, merge }` and hot-applies |
| Pure gRPC | `MemoryGovernanceService.ResetRuntimeSettings` | gRPC Spine | Resets to defaults and returns new snapshot |

---

## 3. Configurable Domains

- **`routing`:** `protocol`, `forgetting_gamma`, `feature_affinity_factor`, `offline_utility_multiplier`, `saturated_utility_multiplier`, `allow_offline_wal_queueing`, `circuit_breaker_failure_threshold`, `circuit_breaker_cooldowns_ms`, `pillar_sla_ms`, `preferred_plugins_by_pillar`, `disabled_plugins`, `plugin_overrides` (`enabled`, `max_concurrency`, `weight_overrides`, `allowed_namespaces`, `source_integrity_ceiling`, `wake_url`).
- **`dag`:** `max_dag_nodes`, `default_max_hops`, `default_clarify_rounds`, `default_deadline_ms`, `watchdog_interval_ms`, `default_fallbacks`, `pillar_default_tools`.
- **`memory`:** `simhash_hamming_threshold`, `token_overlap_threshold`, `max_scratch_ttl_sec`, `default_scratch_ttl_sec`, `max_canonical_chars`, `max_causal_depth`, `max_query_limit`, `canonical_min_integrity`, `slot_aliases`, `blocked_injection_phrases`.
- **`security`:** `dlp_enabled`, `custom_dlp_patterns`, `default_allowed_namespaces`, `tool_policies` (`tool_id`, `effect_class`, `min_required_integrity`, `allowed_egress_conf_mask`, `allow_step_up`).
- **`transport`:** `max_control_frame_bytes`, `max_data_chunk_bytes`, `inline_cas_max_bytes`, `max_synopsis_tokens`, `heartbeat_interval_sec`, `stream_rotate_after_sec`, `default_receive_credits`, `audit_history_limit`.
- **`connectors`:** Hot-swappable platform connectors (`instagram`, `browser`, `x-twitter`, `reddit`, `youtube`, `github`, plus custom `mcp-stdio`/`mcp-http` servers) with per-agent `assigned_agents`, `read_only`/`read_write` DIFC policies, and AES-256-GCM secret references (`secret:<key>`). See [`docs/PLATFORM-CONNECTORS.md`](./PLATFORM-CONNECTORS.md).

See [`config/settings.example.json`](../config/settings.example.json) and [`config/plugins.example.json`](../config/plugins.example.json) for complete templates.
