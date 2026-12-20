# Changelog

All notable changes to **Golem** are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

> *Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.*

---

## [Unreleased]

Complete removal of the legacy Herdr PTY multiplexer layer, standardizing all local and delegated workers on **Agent Client Protocol (ACP)**, **native Git worktrees**, and **pure SSH/Tailscale** fleet orchestration.

### Added
- **Hermes ACP Driver & Engine Resolution (`golem/drivers/hermes.py`, `golem/acp_client.py`, `golem/config.py`):**
  - Added `HermesDriver(AcpAgentDriver)` registered under `hermes` and `hermes-worker` (plus `opencode-dev` alias), supporting `HERMES_ACP_CMD`, `HERMES_BIN`, and `HERMES_MODEL` overrides.
- **Native Git Worktree Isolation & Zero-Herdr ACP Delegation (`golem/delegation.py`):**
  - Added `create_git_worktree()` and `remove_git_worktree()` provisioning isolated branches under `.golem/worktrees/` directly via `git worktree add/remove`.
  - Rewrote `WorkerDelegator.handoff()` to execute delegated workers (`agy`, `opencode`, `hermes`, `claude_code`) over `AcpAgentDriver` and stream structured `AgentEvent` deltas directly into the WebUI `hand_buffer`.
- **Pure SSH/Tailscale Fleet Manager & Extracted Runtime Utilities (`golem/fleet.py`, `golem/invariants.py`, `golem/process_utils.py`):**
  - Added `FleetManager` for 5-node topology resolution, OS-aware SSH/local `/bearings` probes (including Tailscale logged-out detection), concurrent fleet `agy` audits (`/update`), Windows `cmd.exe /c` command wrapping, and executive update report formatting with zero external multiplexer dependencies.
  - Extracted preflight node invariants (`get_preflight_node_invariants`) into `golem/invariants.py` and process-group reaping / pipe-deadlock teardown (`reap_process_tree`, `async_reap_process_tree`, `read_stream_with_teardown`, `ExecutionHandle`) into `golem/process_utils.py`.
- **Test Coverage:** Added `tests/test_hermes_acp_and_worktree_delegation.py`, `tests/test_fleet_manager_ssh.py`, `tests/test_cho1130_mcp_tool_hardening.py`, and `tests/test_cho1132_mouth_mcp_contract_and_handlers.py`, and updated active regression suites to target the pure ACP/SSH runtime and hardened `golem-mouth` MCP tool contract.

### Changed
- **Mouth ACP MCP Tool Contract Signatures (`golem/mouth_acp.py`, `CHO-1129`):**
  - Embedded exact parameter signatures (with `?` optionality markers, nested object fields, and enum literals) for all 13 `golem-mouth` MCP tools directly into `_ACP_LIAISON_MCP_CONTRACT` and prohibited calling built-in `read_file` on MCP schema JSONs, while keeping generated workspace rule files strictly under the 22,000-byte truncation ceiling.
- **Direct ACP & Session Lifecycle (`app.py`, `golem/router.py`, `golem/session.py`, `golem/ingress.py`, `golem/buffer.py`):**
  - Removed eager per-thread `DualPaneHarness` provisioning, legacy `app.py` PTY relay loops, and `herdr pane read` / `send-keys` subprocess calls.
  - Updated `RunnerBufferObserver` and transcript salvage to read directly from WebUI active Hand buffers and `/tmp/golem_tasks/`.
  - Updated `golem/webui/server.py` (`POST /api/hands/{pane_id}/kill`, `/steer`, `/input`), `golem/webui/simulator.py`, and `dashboard.html` so WebUI Hands run purely on structured `hand_buffer` / `hand_spawn` / `hand_settle` SSE streams and cancel active ACP sessions / local PIDs directly.
  - Updated `scripts/safe_update.sh`, `pyproject.toml`, `setup.py`, `README.md`, `SETUP.md`, `.env.example`, and `AGENTS.md` to reflect the zero-Herdr ACP + SSH/Tailscale architecture.

### Removed
- Deleted 14 legacy Herdr runtime modules (`golem/herdr_client.py`, `golem/herdr_tools.py`, `golem/herdr_fleet.py`, `golem/harness.py`, `golem/runner.py`, `golem/mesh.py`, `golem/agent_core.py`, `golem/supervisor.py`, `golem/telemetry_observer.py`, `golem/execution/{harness,mesh,runner}.py`, `golem/webui/pane_mirror.py`, `golem/webui/hand_discovery.py`) and 19 obsolete Herdr-only test files.

### Security
- Added strict `..` path-traversal rejection on delegated worker working directories in `WorkerDelegator.handoff()`.

### Fixed
- **Hardened All 13 `golem-mouth` Tool Handlers, MCP Boundary & Linear Plan Normalization (`golem/ingress.py`, `golem/linear_bridge.py`, `golem/mouth_mcp.py`, `CHO-1129`):**
  - Added defensive argument validation, guessed-alias fallbacks (`title`/`description`, `issue_key`/`ticket_key`/`id`, `subtask_keys`/`keys`, `parent_key`/`parent_issue_key`, `rel_path`/`path`, `summary`/`comment`), single-string/comma-separated `issue_keys` & `subtask_issue_ids` coercion, and `bridge is None` guards across all 4 Linear tools (`plan_task_with_subtasks`, `check_linear_task_status`, `settle_linear_subtasks`, `approve_linear_task`).
  - Added `normalize_plan_subtasks()` and pre-GraphQL argument validation in `LinearBridge.create_plan_with_subtasks()` to normalize dict subtasks, single-string/single-dict subtasks, and reject malformed inputs cleanly.
  - Hardened `IngressGateway._execute_tool_call()`, standalone `execute_tool()`, the REST branch in `_run_mouth_turn()`, and `LoopbackMouthMCPServer` to return uniform structured `ERROR` payloads (`status="ERROR"`, `is_error=True`, `error`, `error_type`) with HTTP `200` + `isError=True` (never HTTP `500` on invalid/malformed tool arguments or handler exceptions, and HTTP `400` on malformed `Content-Length`).
  - Fixed `approve_linear_task` (both MCP and REST paths) to mutate cached thread/session parent and subtask states to `Completed` only after `LinearBridge.approve_and_complete_tree()` succeeds.

---

## [1.2.0] - 2026-12-15

Major architecture and control-plane release migrating Golem's sensory organs and backstage Hands onto opt-in Agent Client Protocol (`agy acp`) with cross-pool quota failover, and upgrading the Observability WebUI into an interactive Activity View cockpit with live approvals, Hand steering, and 1 fps Chrome CDP browser takeover.

### Added
- **Agent Client Protocol (`agy acp`) Runtime & Cross-Pool Quota Failover (`golem/acp_client.py`, `golem/drivers/acp.py`, `golem/llm_client.py`):**
  - Shared asynchronous JSON-RPC 2.0 ACP client supporting persistent subprocess pools (`GOLEM_ACP_POOL_SIZE`), process-per-session isolation, and opt-in ACP routing across Hands (`GOLEM_ENGINE=acp` / `GOLEM_HANDS_DRIVER=acp`), Mouth, Eyes, and Nose (`LLM_BACKEND=acp`, `MOUTH_BACKEND=acp`, `EYES_BACKEND=acp`, `NOSE_BACKEND=acp`).
  - Process-wide cross-pool quota-exhaustion registry with automatic reset-countdown parsing and ordered model failover across subscription pools.
  - `AcpAgentDriver` streaming typed `AgentEvent` updates and wiring ACP `session/request_permission` directly into the SQLite `ApprovalGate`.
- **Locked-Down Mouth ACP Workspace & Loopback MCP Server (`golem/mouth_acp.py`, `golem/mouth_mcp.py`, `golem/mcp_stdio_proxy.py`):**
  - Dedicated Mouth liaison workspace (`~/.golem/mouth-workspace`) compiling `AGENTS.md`, `GEMINI.md`, and overflow `.agents/rules/wiki-tier1-*.md` chunks strictly under 22 KB per file (with relative symlink deduplication when small) to prevent rule truncation and duplicate token billing.
  - Bearer-authenticated loopback HTTP MCP server (`127.0.0.1:0`, plus optional stdio proxy) exposing all 13 Mouth tools with single-shot `check_eyes`, read-only hop caps, active-Hand re-entrancy guards, and non-blocking `3.0s` yield with `ShoulderTapEventBus` completion wake-ups.
- **Interactive Activity View WebUI Cockpit (`golem/webui/server.py`, `golem/webui/templates/dashboard.html`, `golem/webui/templates/wiki.html`):**
  - Multi-zone cockpit preserving the handcrafted Stoneforge Tactile Textile / Felt Appliqué aesthetic, braided rainbow SVG yarn routing, zero external CDN dependencies, and custom top-right links (`webui_links.txt` + `/wiki`), plus a harmonized `/wiki` theme.
  - **Dashboard Approvals Deck (`golem/state.py`, `golem/approvals.py`):** Auto-expanding `ApprovalGate` cards with live 1Hz TTL countdowns, payload inspection, `+ Stage Gate` drawer, one-click Approve/Reject waking parked `asyncio.Future` waiters (`GET/POST /api/approvals`, `POST /api/approvals/{id}/resolve`), and real-time `approval_requested` / `approval_resolved` SSE events.
  - **Mid-Flight Hand Steering & Lifecycle Controls:** Inline `Steer` / `PTY` / `y` drawer and pause/resume controls wired to `POST /api/hands/{pane_id}/steer` (feeding `SessionHandle.pending_steering_notes`), `/input`, `/pause` & `/resume` (`SIGSTOP`/`SIGCONT`), `POST /api/hands/clear_settled`, and `POST /api/nose/sniff`.
  - **1 FPS Chrome CDP Live Browser Mirror & Human 2FA Takeover (`golem/webui/cdp_mirror.py`, `golem/webui/simulator.py`):** Lightweight `aiohttp` CDP mirror polling `/json/list` and `Page.captureScreenshot` at 1 fps only while watched, SHA-256 pixel delta hash-gating, safe `http(s)` navigation guardrails, opt-in crosshair human takeover (`click`, `type`, `key`, `navigate`, `reload`), and a live `sim:fleet-browser` viewport in `HandSimulator`.
  - **SQLite Activity & Proof Artifact Ledger:** Collapsible drawer (`GET /api/activity`) inspecting recent tasks, approval audit history, and verification proof artifacts.
- **Test Coverage:** Added `tests/test_webui_activity_view.py`, `tests/mock_acp_server.py`, and ACP E2E suites covering Hands, Mouth MCP, mid-turn Slack continuity, and cutover/fallback behavior.

### Changed
- Aligned default Gemini 4 and ACP model IDs across `.env.example`, `SETUP.md`, and organ configurations, and extended fleet update timeouts for remote Herdr and AGY refreshes.
- Reorganized the WebUI layout into a stitched Cockpit Vitals & View-Mode Ribbon, auto-expanding Governance Deck, Hands + Browser Workbench, 3-column Sensory Triad (`Eye`, `Nose`, `Mouth`), and SQLite Activity Ledger drawer.

### Security
- Hardened the Mouth ACP workspace and isolated sensory `--gemini-dir` with deny/exclude rules and fail-closed `session/request_permission` blocking built-in shell, file-write, and direct file-read/search tools so the liaison operates strictly through `golem-mouth` MCP tools.
- Enforced principal ownership checks (`403 principal_mismatch`) on WebUI approval resolutions and strict `http(s)` scheme validation on browser takeover navigation.

### Fixed
- Fixed live `agy-*` / `hand_*` cards freezing on an idle runner shell prompt (`LIVE PANE r1`) by disabling `PaneMirror` for headless stream-driven Hands, auto-detaching idle mirrors when structured agent stream events arrive, and arbitrating `LIVE STREAM` vs `LIVE PANE` snapshots in the dashboard.
- Repaired Windows `herdr server` socket refresh and process detachment (`Win32_Process.Create`) and hardened `/update` telemetry table formatting (`golem/herdr_fleet.py`, `scripts/safe_update.sh`).
- Cleared Slack assistant status indicators cleanly on ACP background Hand cancellation or error, and removed invalid `--model` CLI flag propagation in ACP subprocess launches.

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

[Unreleased]: https://github.com/chorned/golem/compare/v1.2.0...HEAD
[1.2.0]: https://github.com/chorned/golem/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/chorned/golem/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/chorned/golem/releases/tag/v1.0.0
