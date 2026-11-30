# CLAUDE.md — Claude Code Pointer

> **"Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh."**

Claude Code auto-reads this file. All canonical operational rules, architecture contracts, and guardrails live in [`AGENTS.md`](AGENTS.md) so there is a single source of truth across coding agents.

## Where to Look
- **First-time setup / missing `.env`:** Follow the interactive onboarding interview in [`SETUP.md`](SETUP.md) one section at a time.
- **Operating contract & architecture:** Read [`AGENTS.md`](AGENTS.md) and [`README.md`](README.md).
- **Contributing & compatibility shims:** Read [`CONTRIBUTING.md`](CONTRIBUTING.md).

## Quick Verification Commands
```bash
python3 -m unittest discover tests
python3 -m unittest tests/test_ci_and_repo_hygiene.py
python3 -m unittest discover tests/e2e
```
