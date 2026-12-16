# Conversational Setup & Agent Onboarding Guide

> **"Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale."**

This guide is designed for an operator collaborating with an AI coding assistant (such as **Antigravity / AGY**, **Claude Code**, or **Codex**) to configure and deploy Golem from scratch.

When an AI assistant is asked to "help set up Golem", the agent should follow this document interactively, verifying prerequisites and conducting the interview one section at a time.

---

## Step 1: Verify Hard Prerequisites

Before starting the setup interview, the assistant must verify two core system prerequisites:

1. **Python 3.11+ Runtime**:
   ```bash
   python3 --version
   ```
   *Requirement*: Python version must be 3.11, 3.12, or 3.13.

2. **ACP Worker CLI & Git**:
   ```bash
   which agy opencode hermes git
   ```
   *Requirement*: `git` (for isolated worktrees and `~/.golem/wiki/`) plus at least one supported ACP worker CLI (`agy`, `opencode`, `hermes`, or `claude`). No external PTY multiplexer daemon is required.

3. **Virtual Environment Setup**:
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -e ".[dev]"
   ```

---

## Step 2: Interactive Setup Interview (Ask One Section at a Time)

The assistant should conduct the following conversational interview with the operator, asking questions section by section and never overwhelming the user with a single massive form.

### 1. Operator Identity
- **Ask the Operator:**
  > *"What do you want Golem to call you?"*
- **Action:**
  - Record response as `USER_NAME` (e.g., `Carl`, `Alice`).
  - Auto-detect operator home directory from environment: `USER_HOME=$HOME` (e.g., `/Users/hermes`).

### 2. Fleet Machines (Minimum 1 Local Anchor)
Golem requires at least one primary anchor machine (`localhost`). Additional fleet nodes are reached directly over SSH / Tailscale via `FleetManager`.
- **Ask the Operator:**
  > *"What's the name of your primary machine?"*
  *(The assistant can suggest names by running `hostname` or checking `tailscale status`)*
  - Record response as `MACHINE_0` (e.g., `localhost` or machine name).
- **Ask for Additional Fleet Nodes:**
  > *"Do you have a second machine on your SSH/Tailscale network? If so, what's its name? (Or say 'none' if you only have one machine)"*
  - If the user provides a machine, record as `MACHINE_1`, and ask for `MACHINE_2`, `MACHINE_3`, etc., until the user responds with `'none'` or indicates they are done.
  - *Note*: Emphasize to the operator that only `MACHINE_0` is required.

### 3. Per-Agent Model Selection & `/v1/` Endpoint
Explain the 4 organs briefly to the operator:
- **The Mouth (Liaison):** Front-of-house conversational agent in Pane 1 communicating with you.
- **The Hands (Worker):** Backstage runner executing code, commands, and tasks in Pane 2.
- **The Eyes (Observer):** Non-blocking observer monitoring Pane 2 terminal buffers.
- **The Nose (Sentinel):** 24/7 background watchdog monitoring system health and logs.

Ask the operator for their model choices and endpoint preferences:
- **API Key & Endpoint:**
  - `LLM_API_KEY`: The API key for your chosen provider (not required when running zero-PAYG `acp` backend via `agy acp`).
  - `LLM_BASE_URL` *(optional)*: Any OpenAI-compatible `/v1/` endpoint (e.g., OpenRouter, OpenAI, Ollama, LiteLLM, vLLM). Leave blank to use native Google Gemini or `acp`.
  - `LLM_BACKEND` / `MOUTH_BACKEND` / `EYES_BACKEND` / `NOSE_BACKEND` *(default: `gemini`)*: Set to `acp` to route Mouth, Eyes, Nose, and single-shot helpers over a shared warm `agy acp` client using AGY Credits / AI Ultra quota.
  - `GOLEM_ENGINE` / `GOLEM_HANDS_DRIVER` *(default: `antigravity`)*: Set to `acp` for Backstage Hands with `ApprovalGate` permission gating and cross-pool quota failover (`*_FALLBACK_MODELS`, e.g., `claude-sonnet-5-5-high,claude-opus-5-5-high`).
- **Model Assignments:**
  - `MOUTH_MODEL`: Conversational liaison model (e.g., `gemini-4-hydrogen`, `gpt-4o`, `claude-sonnet-5-5`, or local `ollama/qwen2.5`).
  - `MOUTH_REASONING_EFFORT` *(optional)*: Generic reasoning depth (`none | low | medium | high | xhigh`) translated per provider adapter.
  - `EYES_MODEL` & `NOSE_MODEL`: Lightweight, cost-efficient observer models (e.g., `gemini-3.5-flash-lite`, `gemini-4-hydrogen-low` under ACP, `gpt-4o-mini`, or local small models).
  - `GOLEM_DEFAULT_HAND_WORKER`: Backstage execution worker (`agy` by default; `claude_code`, `codex`, or `opencode` supported).
  - `HANDS_MODEL`: Execution model used by the backstage runner (e.g., `gemini-4-neon` or `gemini-4-hydrogen-high`).
  - `HANDS_FALLBACK_MODELS` / `MOUTH_FALLBACK_MODELS` / `EYES_FALLBACK_MODELS` / `NOSE_FALLBACK_MODELS` / `ACP_FALLBACK_MODELS`: Ordered comma-separated cross-pool failover chains (e.g., `claude-sonnet-5-5-high,claude-opus-5-5-high`).
  - `ESCALATION_MODEL` *(optional)*: Heavy coding/architecture escalation model (e.g., `gemini-4-neon`, `gemini-4-carbon`, or `claude-opus`).

### Optional: Zero-PAYG Agent Client Protocol (`agy acp`) Preset
To run Mouth, Eyes, Nose, and Hands via local `agy acp` (AGY Credits / AI Ultra quota with shared cross-pool fallback and SQLite `ApprovalGate` permissions), set:

```bash
GOLEM_ENGINE=acp
GOLEM_HANDS_DRIVER=acp
LLM_BACKEND=acp
MOUTH_BACKEND=acp
EYES_BACKEND=acp
NOSE_BACKEND=acp
MOUTH_MODEL=gemini-4-hydrogen
EYES_MODEL=gemini-4-hydrogen-low
NOSE_MODEL=gemini-4-hydrogen-low
HANDS_MODEL=gemini-4-neon
MOUTH_FALLBACK_MODELS=claude-sonnet-5-5-high,claude-opus-5-5-high
EYES_FALLBACK_MODELS=claude-sonnet-5-5-high
NOSE_FALLBACK_MODELS=claude-sonnet-5-5-high
HANDS_FALLBACK_MODELS=claude-sonnet-5-5-high,claude-opus-5-5-high
ACP_FALLBACK_MODELS=claude-sonnet-5-5-high,claude-opus-5-5-high
```
Rollback at any time takes 1 line per layer (`GOLEM_ENGINE=antigravity`, `LLM_BACKEND=gemini`, `MOUTH_BACKEND=gemini`) plus a daemon restart.

### 4. Slack / BlueBubbles Credentials
Ask the operator how they wish to communicate with Golem:
- **For Slack (Recommended):**
  - `SLACK_APP_TOKEN`: Socket Mode app-level token (`xapp-...`).
  - `SLACK_BOT_TOKEN`: Bot User OAuth token (`xoxb-...`).
  - `SLACK_SIGNING_SECRET`: App signing secret.
  - `DEFAULT_SLACK_CHANNEL`: Default channel ID for proactive briefings.
- **For BlueBubbles / iMessage (Optional):**
  - `BLUEBUBBLES_URL`, `BLUEBUBBLES_PASSWORD`, `BLUEBUBBLES_ALLOWED_HANDLES`.

---

## Step 3: Generate `.env` & Run Gateway (Optional Service)

Once the interview is complete, the assistant writes the `.env` configuration file.

### 1. Write `.env`
Create `.env` at the project root based on the answers gathered during the interview:

```bash
# Operator Identity
USER_NAME="<OPERATOR_NAME>"
USER_HOME="<OPERATOR_HOME>"

# Fleet Topology
MACHINE_0="<PRIMARY_MACHINE>"
# MACHINE_1="<OPTIONAL_SECOND_MACHINE>"

# Sensory Plane Models & Endpoint
LLM_API_KEY="<YOUR_API_KEY>"
LLM_BASE_URL="<OPTIONAL_V1_ENDPOINT_OR_BLANK>"
MOUTH_MODEL="<CHOSEN_MOUTH_MODEL>"
EYES_MODEL="<CHOSEN_EYES_MODEL>"
NOSE_MODEL="<CHOSEN_NOSE_MODEL>"
GOLEM_DEFAULT_HAND_WORKER="agy"
HANDS_MODEL="<CHOSEN_HANDS_MODEL>"

# Slack Integration
SLACK_APP_TOKEN="<YOUR_SLACK_APP_TOKEN>"
SLACK_BOT_TOKEN="<YOUR_SLACK_BOT_TOKEN>"
SLACK_SIGNING_SECRET="<YOUR_SLACK_SIGNING_SECRET>"
DEFAULT_SLACK_CHANNEL="<YOUR_DEFAULT_CHANNEL_ID>"

# Runtime Settings
GOLEM_ENABLE_WEBUI=0
GOLEM_LOG_LEVEL=INFO
```

### 2. Running Golem

Running Golem directly in a terminal or a `tmux` session is often the simplest way to get started:

```bash
# Inside your virtual environment:
golem --webUI
# Or:
python3 app.py --webUI
```

### 3. Optional Background Service (systemd / launchd)

If you prefer to run Golem as an always-on background operating system service:

#### On Linux (systemd)
Create a user service file at `~/.config/systemd/user/golem.service`:
```ini
[Unit]
Description=Golem Autonomous Fleet Chief of Staff
After=network.target

[Service]
Type=simple
WorkingDirectory=%h/golem
ExecStart=%h/golem/.venv/bin/golem --webUI
Restart=always
RestartSec=5

[Install]
WantedBy=default.target
```
Start and enable the service:
```bash
systemctl --user daemon-reload
systemctl --user enable --now golem
```

#### On macOS (`launchd`)
> [!NOTE]
> `com.user.golem.plist` is a template file. Make sure to edit the working directory, Python virtual environment path, and your actual environment tokens (Slack tokens, API keys) before loading.

```bash
mkdir -p ~/Library/LaunchAgents
sed -e "s|/Users/hermes|$HOME|g" \
    com.user.golem.plist > ~/Library/LaunchAgents/com.user.golem.plist

# Load and start the background daemon
launchctl unload ~/Library/LaunchAgents/com.user.golem.plist 2>/dev/null || true
launchctl load -w ~/Library/LaunchAgents/com.user.golem.plist
```

To verify the daemon is running:
```bash
launchctl list | grep golem
```

---

## Step 4: Blank-Slate Institutional Wiki (`~/.golem/wiki/`)

On first boot, Golem automatically creates a clean, git-backed institutional memory repository at `~/.golem/wiki/` (or the path set by `GOLEM_WIKI_DIR`):

- **Clean Slate Guarantee:** The wiki starts empty without hardcoded legacy machines or credentials.
- **Autonomous Learning:** Whenever you teach Golem something new in Slack with `/learn [notes]` or during conversation, Golem commits codified runbooks (`runbooks/`), node rules (`context/rules/`), and logbook entries (`logbook/`) directly to this repository.
- **Git Backed:** Every memory mutation is committed with a clear git commit hash and message, supporting rollbacks and auditing.

---

## Troubleshooting & Verification

To verify that Golem is properly configured:

```bash
# Run hygiene and configuration validation suite
python3 -m unittest tests/test_ci_and_repo_hygiene.py

# Verify sensory bus and wiki engine
python3 -m unittest tests/test_wiki_engine.py tests/test_memory_tiers.py
```
