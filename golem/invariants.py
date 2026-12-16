#!/usr/bin/env python3
"""
golem/invariants.py — Pre-flight node invariants, capabilities, and wiki precedent loader.

Injects node-specific operational rules (`context/rules/<node>.md`), fleet capabilities
(`context/capabilities.md`), topology (`context/topology.md`), and cited wiki runbooks
into backstage Hand prompts before execution.

Golem is the open-source evolution of First Mate, powered by ACP and SSH/Tailscale.
"""

from __future__ import annotations

import logging
import os
from pathlib import Path
from typing import Any, Optional, Union

logger = logging.getLogger("Golem.Invariants")


def get_preflight_node_invariants(
    target_node: str = "localhost",
    precedent_source: Optional[str] = None,
    wiki_dir: Optional[Union[str, Path]] = None,
    wiki: Optional[Any] = None,
) -> str:
    """
    Retrieve pre-flight node facts, capabilities, topology, and cited precedent from wiki:
    Checks context/rules/<target_node>.md, context/capabilities.md, context/topology.md,
    and any verified wiki file referenced in precedent_source.
    """
    invariants = []
    try:
        from golem.wiki import DEFAULT_WIKI_DIR, GolemWiki

        effective_dir = wiki_dir
        if effective_dir is None:
            if str(DEFAULT_WIKI_DIR) != os.path.expanduser("~/.golem/wiki") and not os.environ.get("GOLEM_WIKI_DIR"):
                effective_dir = DEFAULT_WIKI_DIR
        wiki = wiki or GolemWiki(wiki_dir=effective_dir)
        node_name = (target_node or "localhost").strip().lower()
        if node_name == "localhost":
            node_name = "hermes"

        node_rule_path = f"context/rules/{node_name}.md"
        if wiki.exists(node_rule_path):
            content = wiki.read(node_rule_path).strip()
            if content:
                invariants.append(f"--- Node Invariants ({node_name}) ---\n{content}")

        if wiki.exists("context/capabilities.md"):
            cap_content = wiki.read("context/capabilities.md").strip()
            if cap_content:
                invariants.append(f"--- Fleet Capabilities & Affordances ---\n{cap_content}")

        if wiki.exists("context/topology.md"):
            topo_content = wiki.read("context/topology.md").strip()
            if topo_content:
                invariants.append(f"--- Fleet Topology ---\n{topo_content}")

        if precedent_source and isinstance(precedent_source, str):
            clean_prec = precedent_source.strip()
            if (
                clean_prec
                and clean_prec.lower() != "none"
                and not clean_prec.startswith("/")
                and ".." not in clean_prec
                and ("\n" not in clean_prec)
                and (clean_prec.endswith(".md") or "/" in clean_prec)
                and wiki.exists(clean_prec)
            ):
                prec_content = (wiki.read(clean_prec) or "").strip()
                if prec_content and clean_prec not in (node_rule_path, "context/capabilities.md", "context/topology.md"):
                    invariants.append(f"--- Cited Operational Precedent ({clean_prec}) ---\n{prec_content}")
    except Exception as exc:
        logger.debug("Error reading preflight node invariants: %s", exc)

    return "\n\n".join(invariants)


__all__ = ["get_preflight_node_invariants"]
