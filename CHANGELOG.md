# Changelog

All notable changes to **Golem** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> *Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.*

---

## [1.1.0] - 2026-11-30

Major milestone closing the daily-driver UX, trust, and reliability gap with closed always-on assistants—while keeping credentials, execution, and model choice 100% self-hosted and open source.

### Added
- **AES-256-GCM OAuth Vault & Mobile PKCE Onboarding (`golem/vault.py`, `golem/webui/server.py`):**
  - Encrypted SQLite WAL token store with declarative S256 PKCE connectors for **Google Workspace**, **Spotify**, and **Figma**.
  - Single-use mobile connect cards served via WebUI (`/oauth/connect/<token>`, `/oauth/callback/<provider>`).
  - `VaultAuthenticatedClient` injecting `Authorization: Bearer` headers at call time with automatic secret redaction on errors.
- **Crash-Safe Approval Gate & Mutator → Verifier Proof Hook (`golem/approvals.py`, `golem/state.py`, `app.py`, `golem/bluebubbles_transport.py`):**
  - Persistent SQLite WAL `approvals` table with daemon-restart rehydration (`rehydrate_pending()`) and zero-polling `asyncio.Future` waiters (0 idle LLM tokens while parked).
  - Native approval/rejection across **Slack Block Kit buttons**, **Slack emoji reactions** (`👍`/`❌`), and **BlueBubbles iMessage Tapbacks** (Like/Dislike).
  - `execute_gated_mutation()` workflow hook that executes approved side effects, runs a read-only verifier, and stages verification proof artifacts into the outbox.
- **Multi-Principal Identity & Household Isolation (`golem/principals.py`, `golem/ingress.py`, `golem/session.py`):**
  - Deterministic principal resolution across Slack user IDs, BlueBubbles iMessage handles, and email addresses bound via `contextvars` (`CURRENT_PRINCIPAL`).
  - Per-principal Chrome profile propagation (`GOLEM_PRINCIPAL_CHROME_PROFILES`) and `GOLEM_PRINCIPAL_ID` injection into backstage Hands workers, while preserving zero-config single-operator defaults via `USER_NAME`.
- **Unified Provider-Agnostic LLM Client & Gemini 4 Support (`golem/llm_client.py`):**
  - Consolidated REST transport for The Mouth, The Eyes, and The Nose behind a single `LLMClient` with pluggable `GeminiAdapter` and `OpenAICompatibleAdapter` (OpenAI, OpenRouter, Ollama, vLLM, LiteLLM, FrugaLLM).
  - Isolated Gemini 4 payload normalization (`reasoning_effort` → `thinkingConfig.thinkingLevel`, legacy parameter sanitization, `maxOutputTokens`, Interactions API / `previous_interaction_id`, and ordered model failover).
- **Fleet Outage Tiers, Recovery Alerts & Linear Hygiene (`golem/nose.py`, `golem/bus.py`, `golem/linear_bridge.py`):**
  - Per-node two-tier outage state machine distinguishing sleeping workstations from always-on servers.
  - State-aware **All Clear** recovery alerts with formatted outage durations once anomalies resolve.
  - Linear workspace quota sentinel with automatic archiving of settled tickets, plus direct issue lookup (`get_issue`) and cross-workspace keyword search (`search_issues`) in `check_linear_task_status`.
- **Ingress Circuit Breaker, Cancellation Salvage & Output Polish (`golem/ingress.py`, `golem/normalizer.py`, `golem/memory/peripheral.py`):**
  - Tool-chaining circuit breaker preventing runaway agent loops.
  - Mid-turn cancellation with partial transcript salvage so interrupted runs retain useful output.
  - LaTeX-to-Unicode normalizer for clean math rendering in Slack and iMessage.
  - 2-tier peripheral vision memory compilation and WebUI planned/queued subtask status tracking.
- **Test Coverage:** Added 10+ unit and regression suites covering OAuth vault & PKCE, principals & approvals, LLM client & Gemini 4, outage tiers, All Clear recovery, Linear quota & bridge, cancellation salvage, circuit breaker, runner reaping, and LaTeX normalizer.

### Changed
- Unified Mouth, Eyes, and Nose REST calls onto `golem.llm_client.generate_content`, removing duplicated per-organ HTTP logic.
- Updated `.env.example`, `SETUP.md`, and `MODEL_PRICING_PER_1M` for Gemini 4 fleet presets (`gemini-4-hydrogen`, `gemini-4-neon`, `gemini-3.5-flash-lite`) alongside multi-provider cost accounting (OpenAI, Claude, local `$0`).
- Added `cryptography>=42.0.0` dependency to `pyproject.toml` for AES-256-GCM encryption.

### Security
- OAuth access tokens, refresh tokens, and PKCE verifiers are encrypted at rest with AES-256-GCM (master key resolved from `GOLEM_VAULT_MASTER_KEY`, macOS Keychain, or a `0600` local keyfile) and never enter LLM prompts, wiki files, task metadata, or logs.
- Enforced per-`(principal_id, provider_id)` `asyncio.Lock` with double-checked refresh locking to prevent concurrent token-revocation races.
- Enforced principal ownership on all pending approvals (`principal_mismatch` blocks cross-principal resolution in shared channels and group chats).

### Fixed
- Hardened runner and Antigravity driver with process-group reaping, leader-exit pipe-deadlock defense, and clean stream teardown (`golem/runner.py`, `golem/drivers/antigravity.py`).
- Resolved API key precedence between `OPENAI_API_KEY` and generic `LLM_API_KEY` for OpenAI-compatible backends, preserved exception class names in Mouth error reporting, and hardened transcript salvage against non-string mock attributes.

---

## [1.0.0] - 2026-10-26

Initial open-source release of **Golem: Autonomous Fleet Chief of Staff**.

### Added
- **Tripartite Sensory Architecture:** Decoupled Front-of-House Mouth (liaison), Backstage Hands (non-blocking 3.0s yield execution via Herdr PTY mesh), Eyes (SHA-256 buffer-delta task observer), and Nose (24/7 fleet health sentinel) wired over `ShoulderTapEventBus`.
- **Cross-Machine Fleet Execution:** Distributed PTY coordination across local workstations, homelab servers, GPU compute boxes, and cloud VPS nodes with pluggable worker harnesses (`agy`, Claude Code, Codex, OpenCode).
- **Dual Native Transports:** Slack Socket Mode (non-verbal reacji lifecycle, thread continuity, file exfiltration) and BlueBubbles iMessage (Private API tapbacks, typing indicators, speaker normalization, multi-speaker coalescing).
- **Dual-Tier Memory & Operational Learning:** Linear short-term task/subtask orchestration paired with Git-backed Wiki long-term memory and `/learn` skill crystallization.
- **WebUI Observability Dashboard & Token Economics:** Real-time SSE/WebSocket sensory telemetry dashboard, prompt cache preservation, and cost tracking.
- **Open-Source Packaging & CI/CD:** Apache-2.0 licensing, `golem` CLI entrypoint, `SETUP.md` / `CONTRIBUTING.md`, GitHub Actions CI matrix (Python 3.11–3.13), secret scanning, and E2E test suites.

[Unreleased]: https://github.com/chorned/golem/compare/v1.1.0...HEAD
[1.1.0]: https://github.com/chorned/golem/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/chorned/golem/releases/tag/v1.0.0
