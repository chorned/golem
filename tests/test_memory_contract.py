import pytest
import asyncio
from pathlib import Path
from golem.memory.peripheral import compile_peripheral_vision, clear_peripheral_vision_cache
from golem.mouth import DISPATCH_TASK_TOOL_DECLARATION, CONSULT_MEMORY_TOOL_DECLARATION, MOUTH_TOOLS
from golem.ingress import _execute_backstage_task, IngressGateway


def test_dispatch_task_schema_functional_primitives():
    params = DISPATCH_TASK_TOOL_DECLARATION["parameters"]
    assert "command" in params["properties"]
    assert "cwd" in params["properties"]
    assert "target_node" in params["properties"]
    assert "command" in params["required"] or "command" in params["properties"]
    assert params["properties"]["target_node"]["enum"] == ["hermes", "desktop-pc", "oci-machine", "personal-laptop"]


def test_consult_memory_schema_registered():
    assert CONSULT_MEMORY_TOOL_DECLARATION in MOUTH_TOOLS
    params = CONSULT_MEMORY_TOOL_DECLARATION["parameters"]
    assert "path" in params["properties"]
    assert "path" in params["required"]


def test_peripheral_vision_rendering(tmp_path: Path):
    flow_dir = tmp_path / "runbooks" / "flows"
    flow_dir.mkdir(parents=True)
    test_runbook = flow_dir / "test_flow.md"
    test_runbook.write_text("---\ntitle: Test Flow\nsummary: Handles test workflows\n---\n# Body")

    rendered = compile_peripheral_vision(wiki_root=tmp_path)
    assert "runbooks/flows/test_flow.md" in rendered
    assert "Test Flow" in rendered
    assert "Handles test workflows" in rendered


def test_tiered_peripheral_vision(tmp_path: Path):
    """Verify Tier 1 files (context/*) get both an index line and full <wiki_page> body,
    while Tier 2 files (runbooks/*, skills/*) appear in <peripheral_vision_index> with title
    and summary, but do NOT have a <wiki_page> full body in the rendered output."""
    # Tier 1 file: context/rules/hermes.md
    rule_dir = tmp_path / "context" / "rules"
    rule_dir.mkdir(parents=True)
    hermes_rule = rule_dir / "hermes.md"
    hermes_rule.write_text("---\ntitle: Hermes Node Rules\nsummary: Rules for hermes host\n---\n# Hermes Node Rules\nStrict local execution rules.")

    # Tier 2 files: runbooks/flows/test_flow.md and skills/spotify.md
    flow_dir = tmp_path / "runbooks" / "flows"
    flow_dir.mkdir(parents=True)
    flow_file = flow_dir / "test_flow.md"
    flow_file.write_text("---\ntitle: Test Flow\nsummary: Handles test workflows\n---\n# Test Flow Body\nPrivate flow execution details.")

    skill_dir = tmp_path / "skills"
    skill_dir.mkdir(parents=True)
    skill_file = skill_dir / "spotify.md"
    skill_file.write_text("---\ntitle: Spotify Skill\nsummary: Controls music playback\n---\n# Spotify Skill Body\nAPI tokens and controls.")

    rendered = compile_peripheral_vision(wiki_root=tmp_path)

    # Structure checks
    assert "<peripheral_vision_knowledge>" in rendered
    assert "</peripheral_vision_knowledge>" in rendered
    assert "<peripheral_vision_index>" in rendered
    assert "</peripheral_vision_index>" in rendered

    # Tier 1 verification: both index line and full <wiki_page> body
    assert "context/rules/hermes.md" in rendered
    assert "Hermes Node Rules" in rendered
    assert '<wiki_page path="context/rules/hermes.md">' in rendered
    assert "Strict local execution rules." in rendered

    # Tier 2 verification: appears in index with title and summary
    assert "runbooks/flows/test_flow.md" in rendered
    assert "Test Flow" in rendered
    assert "Handles test workflows" in rendered

    assert "skills/spotify.md" in rendered
    assert "Spotify Skill" in rendered
    assert "Controls music playback" in rendered

    # Tier 2 verification: must NOT have <wiki_page> full body in rendered output
    assert '<wiki_page path="runbooks/flows/test_flow.md">' not in rendered
    assert '<wiki_page path="skills/spotify.md">' not in rendered
    assert "Private flow execution details." not in rendered
    assert "API tokens and controls." not in rendered


@pytest.mark.asyncio
async def test_ingress_rejects_fictional_precedent_path():
    result = await _execute_backstage_task(
        task_description="Restart container",
        precedent_status="VERIFIED_RUNBOOK",
        precedent_source="runbooks/flows/fictional_nonexistent_file.md",
        target_node="hermes"
    )
    assert result.get("status") == "CONTRACT_VIOLATION"
    assert "does not exist in ~/.golem/wiki/" in result.get("error", "")


@pytest.mark.asyncio
async def test_ingress_accepts_valid_novel_exploration():
    # Verification that valid novel explorations pass contract gating
    result = await _execute_backstage_task(
        task_description="Run unique diagnostic",
        precedent_status="NOVEL_EXPLORATION",
        precedent_source="First time testing this hardware interface on Linux",
        target_node="hermes",
        dry_run=True  # Ensure harness doesn't execute raw commands in tests
    )
    assert result.get("status") != "CONTRACT_VIOLATION"


@pytest.mark.asyncio
async def test_ingress_rejects_short_novel_rationale():
    result = await _execute_backstage_task(
        task_description="Run novel command",
        precedent_status="NOVEL_EXPLORATION",
        precedent_source="short",
        target_node="hermes",
        dry_run=True,
    )
    assert result.get("status") == "CONTRACT_VIOLATION"
    assert "requires a descriptive rationale" in result.get("error", "")


@pytest.mark.asyncio
async def test_consult_memory_execution(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    test_file = tmp_path / "runbooks" / "flows" / "oauth_refresh.md"
    test_file.parent.mkdir(parents=True, exist_ok=True)
    test_file.write_text("# OAuth Refresh Flow\nStep 1: Check token")

    gateway = IngressGateway()
    monkeypatch.setattr("golem.wiki.DEFAULT_WIKI_DIR", tmp_path)
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(tmp_path))

    res = await gateway._execute_consult_memory("runbooks/flows/oauth_refresh.md")
    assert res.get("status") == "SUCCESS"
    assert "OAuth Refresh Flow" in res.get("content", "")

    # Test non-existent path
    res_not_found = await gateway._execute_consult_memory("runbooks/flows/ghost.md")
    assert res_not_found.get("status") == "NOT_FOUND"


@pytest.mark.asyncio
async def test_peripheral_vision_dynamic_update_gate(tmp_path: Path):
    flow_dir = tmp_path / "runbooks" / "flows"
    flow_dir.mkdir(parents=True, exist_ok=True)
    probe_file = flow_dir / "temp_test.md"
    probe_file.write_text("---\ntitle: Temp Probe\nsummary: Dynamic update probe\n---\n# Body")

    rendered = compile_peripheral_vision(wiki_root=tmp_path)
    assert "Temp Probe" in rendered
    assert "runbooks/flows/temp_test.md" in rendered

    # Remove temporary file cleanly
    probe_file.unlink()
    rendered_after = compile_peripheral_vision(wiki_root=tmp_path)
    assert "Temp Probe" not in rendered_after


@pytest.mark.asyncio
async def test_post_flight_settlement_reflection(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from golem.memory.reflection import record_task_settlement_async
    monkeypatch.setattr("golem.wiki.DEFAULT_WIKI_DIR", tmp_path)
    monkeypatch.setenv("GOLEM_WIKI_DIR", str(tmp_path))

    from golem.wiki import GolemWiki
    wiki = GolemWiki(wiki_dir=str(tmp_path))

    await record_task_settlement_async(
        task_id="task_test_99",
        task_description="Configure wireguard interface on remote VPS",
        target_node="oci-machine",
        exit_code=0,
        output_tail="Wireguard interface wg0 active and healthy",
        precedent_source="First time setting up Wireguard tunnel on ARM VPS",
        precedent_status="NOVEL_EXPLORATION",
    )

    # Check logbook entry
    log_files = list(tmp_path.glob("logbook/*.md"))
    assert len(log_files) >= 1
    log_content = log_files[0].read_text()
    assert "task_test_99" in log_content
    assert "oci-machine" in log_content

    # Check proposed novel flow
    proposals = wiki.list_pending_updates()
    assert len(proposals) >= 1
