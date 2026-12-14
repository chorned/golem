#!/usr/bin/env python3
"""
golem/llm_client.py
Provider-Agnostic Sensory LLM Client with Pluggable Gemini & OpenAI-Compatible Adapters.

Consolidates REST API execution for The Mouth, The Eyes, and The Nose behind a
single transport boundary while isolating Gemini 4 payload normalization
(thinkingConfig.thinkingLevel, maxOutputTokens, parameter sanitization) inside
GeminiAdapter so OpenAI, Anthropic, OpenRouter, Ollama, and vLLM endpoints work cleanly.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import copy
import json
import logging
import os
import re
from typing import Any, Dict, List, Optional, Tuple

from golem.config import (
    get_eyes_model,
    get_llm_api_key,
    get_llm_base_url,
    get_mouth_fallback_models,
    get_mouth_model,
    get_nose_model,
    get_organ_fallback_models,
    get_reasoning_effort,
    get_workhorse_model,
)

logger = logging.getLogger("Golem.LLMClient")

GEMINI_API_URL = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"
GEMINI_INTERACTIONS_URL = "https://generativelanguage.googleapis.com/v1beta/interactions"

_EFFORT_SUFFIX_RE = re.compile(r"-(low|medium|high|xhigh)$", re.IGNORECASE)
_VALID_EFFORTS = frozenset({"none", "low", "medium", "high", "xhigh"})
_OPENAI_COMPATIBLE_BACKENDS = frozenset({
    "openai",
    "openai-compatible",
    "openrouter",
    "groq",
    "ollama",
    "deepseek",
    "vllm",
    "litellm",
})
_GEMINI4_STRIP_KEYS = (
    "temperature",
    "top_p",
    "topP",
    "top_k",
    "topK",
    "thinking_budget",
    "thinkingBudget",
    "thinking_level",
    "thinkingLevel",
)


def _normalize_effort(raw_effort: Optional[str]) -> Optional[str]:
    """Normalize generic reasoning effort strings (mapping legacy 'minimal' -> 'low')."""
    if not raw_effort:
        return None
    val = str(raw_effort).strip().lower()
    if not val:
        return None
    if val == "minimal":
        return "low"
    if val in _VALID_EFFORTS:
        return val
    return None


def parse_model_and_effort(
    model: Optional[str],
    explicit_effort: Optional[str] = None,
) -> Tuple[str, Optional[str]]:
    """
    Strip -(low|medium|high|xhigh) suffix from model identifier and resolve reasoning effort.
    Explicit effort overrides any model suffix.
    """
    raw_model = (model or "").strip()
    suffix_effort: Optional[str] = None
    match = _EFFORT_SUFFIX_RE.search(raw_model)
    if match:
        suffix_effort = _normalize_effort(match.group(1))
        clean_model = raw_model[:match.start()].strip()
    else:
        clean_model = raw_model

    eff = _normalize_effort(explicit_effort) or suffix_effort
    return clean_model, eff


def is_gemini_4_model(model: Optional[str]) -> bool:
    """Return True if the target model identifier belongs to the Gemini 4 family."""
    return "gemini-4" in (model or "").strip().lower()


def estimate_static_prefix_tokens(
    system_instruction: str,
    tools_declaration: Optional[List[Dict[str, Any]]] = None,
) -> int:
    """
    Deterministic heuristic token estimate (~4 chars/token) for static prefix bytes
    (system instruction + deterministically serialized tools declaration).
    """
    sys_bytes = system_instruction or ""
    tools_bytes = json.dumps(tools_declaration, sort_keys=True, separators=(",", ":")) if tools_declaration else ""
    total_chars = len(sys_bytes) + len(tools_bytes)
    return total_chars // 4


def sanitize_gemini_payload(
    payload: Dict[str, Any],
    model: str,
    reasoning_effort: Optional[str] = None,
    max_output_tokens: int = 65536,
    previous_interaction_id: Optional[str] = None,
) -> Dict[str, Any]:
    """
    Normalize a Gemini REST request payload.
    For Gemini 4 models only:
      - Strips unsupported legacy sampling/thinking fields (temperature, top_p, top_k, thinking_budget).
      - Maps generic reasoning_effort (low|medium|high|xhigh) -> generationConfig.thinkingConfig.thinkingLevel.
      - Replaces legacy 'minimal' with 'low'.
      - Ensures generationConfig.maxOutputTokens defaults to 65536.
      - Attaches previous_interaction_id when provided.
    Non-Gemini-4 models preserve caller generationConfig untouched.
    """
    clean_payload = copy.deepcopy(payload) if isinstance(payload, dict) else {}
    clean_model, effective_effort = parse_model_and_effort(model, explicit_effort=reasoning_effort)

    if not is_gemini_4_model(clean_model):
        return clean_payload

    for k in _GEMINI4_STRIP_KEYS:
        clean_payload.pop(k, None)

    raw_gen_cfg = clean_payload.get("generationConfig")
    gen_cfg: Dict[str, Any] = dict(raw_gen_cfg) if isinstance(raw_gen_cfg, dict) else {}
    for k in _GEMINI4_STRIP_KEYS:
        gen_cfg.pop(k, None)

    cur_max_out = gen_cfg.get("maxOutputTokens")
    if not isinstance(cur_max_out, int) or cur_max_out <= 0:
        gen_cfg["maxOutputTokens"] = int(max_output_tokens)

    existing_tc = gen_cfg.get("thinkingConfig")
    tc_dict: Dict[str, Any] = dict(existing_tc) if isinstance(existing_tc, dict) else {}
    tc_dict.pop("thinkingBudget", None)
    tc_dict.pop("thinking_budget", None)
    existing_level = _normalize_effort(tc_dict.pop("thinking_level", None) or tc_dict.get("thinkingLevel"))

    if effective_effort is None:
        if existing_level is not None:
            effective_effort = existing_level
        elif "hydrogen" in clean_model.lower():
            effective_effort = "medium"
        else:
            effective_effort = "high"

    if effective_effort == "none":
        tc_dict.pop("thinkingLevel", None)
        if tc_dict:
            gen_cfg["thinkingConfig"] = tc_dict
        else:
            gen_cfg.pop("thinkingConfig", None)
    else:
        tc_dict["thinkingLevel"] = effective_effort
        gen_cfg["thinkingConfig"] = tc_dict

    clean_payload["generationConfig"] = gen_cfg

    if previous_interaction_id and str(previous_interaction_id).strip():
        clean_payload["previous_interaction_id"] = str(previous_interaction_id).strip()

    return clean_payload


def _resolve_organ_model(organ: str, explicit_model: Optional[str] = None) -> str:
    """Resolve model for organ ('mouth', 'eyes', 'nose', 'escalation') from .env/config."""
    if explicit_model and explicit_model.strip():
        return explicit_model.strip()
    org = (organ or "mouth").strip().lower()
    if org == "eyes":
        return get_eyes_model() or get_mouth_model() or get_workhorse_model()
    if org == "nose":
        return get_nose_model() or get_eyes_model() or get_mouth_model() or get_workhorse_model()
    return get_mouth_model() or get_workhorse_model()


def _resolve_organ_backend(organ: str) -> str:
    """
    Resolve backend identifier for a specific organ (defaults to 'gemini').
    Checks os.environ first, then g_config._get_file_env().
    Eyes and Nose do not inherit MOUTH_BACKEND so Mouth can cut over to 'acp'
    independently while LLM_BACKEND='acp' switches all sensory organs at once.
    """
    org_clean = (organ or "mouth").strip().lower()
    org_upper = org_clean.upper()
    if org_clean == "mouth":
        candidates = [
            "GOLEM_MOUTH_BACKEND",
            "MOUTH_BACKEND",
            "GOLEM_LLM_BACKEND",
            "LLM_BACKEND",
        ]
    elif org_clean in ("eyes", "nose"):
        candidates = [
            f"GOLEM_{org_upper}_BACKEND",
            f"{org_upper}_BACKEND",
            "GOLEM_LLM_BACKEND",
            "LLM_BACKEND",
        ]
    else:
        candidates = [
            f"GOLEM_{org_upper}_BACKEND",
            f"{org_upper}_BACKEND",
            "GOLEM_LLM_BACKEND",
            "LLM_BACKEND",
            "GOLEM_MOUTH_BACKEND",
            "MOUTH_BACKEND",
        ]

    for var in candidates:
        val = (os.environ.get(var) or "").strip().lower()
        if val:
            return val

    try:
        from golem.config import _get_file_env
        file_env = _get_file_env()
        for var in candidates:
            val = (file_env.get(var) or "").strip().lower()
            if val:
                return val
    except Exception:
        pass
    return "gemini"


def _resolve_openai_key(organ: str, explicit_key: Optional[str] = None) -> str:
    if explicit_key and explicit_key.strip():
        return explicit_key.strip()
    org_upper = (organ or "mouth").strip().upper()
    for var in (
        f"{org_upper}_API_KEY",
        f"GOLEM_{org_upper}_API_KEY",
        "MOUTH_API_KEY",
        "OPENAI_API_KEY",
        "LLM_API_KEY",
    ):
        val = (os.environ.get(var) or "").strip()
        if val and not val.startswith("your_"):
            return val
    return get_llm_api_key()


def _resolve_openai_base_url(organ: str, explicit_base_url: Optional[str] = None) -> str:
    if explicit_base_url and explicit_base_url.strip():
        return explicit_base_url.strip()
    configured = get_llm_base_url(organ)
    if configured:
        return configured
    org_upper = (organ or "mouth").strip().upper()
    for var in (f"{org_upper}_BASE_URL", "MOUTH_BASE_URL", "OPENAI_BASE_URL"):
        val = (os.environ.get(var) or "").strip()
        if val:
            return val
    return "https://api.openai.com/v1"


class GeminiAdapter:
    """Native Google Gemini REST adapter with Gemini 4 payload normalization and ordered failover."""

    async def generate(
        self,
        payload: Dict[str, Any],
        *,
        model: str,
        api_key: str,
        reasoning_effort: Optional[str] = None,
        timeout_seconds: float = 60.0,
        enable_fallbacks: bool = True,
        fallback_models: Optional[List[str]] = None,
        previous_interaction_id: Optional[str] = None,
        use_interactions_api: bool = False,
    ) -> Optional[Dict[str, Any]]:
        import asyncio
        import aiohttp

        primary = (model or "").strip()
        models_to_try: List[str] = [primary] if primary else []
        if enable_fallbacks:
            configured_primary = (get_mouth_model() or "").strip()
            if configured_primary and configured_primary not in models_to_try:
                models_to_try.append(configured_primary)
            fb_list = fallback_models if fallback_models is not None else get_mouth_fallback_models()
            for fb in fb_list:
                if fb and fb not in models_to_try:
                    models_to_try.append(fb)

        if not models_to_try:
            return {
                "_error": True,
                "status": 400,
                "code": 400,
                "error_type": "MissingModel",
                "raw_error": "No Gemini model configured",
                "message": "No Gemini model configured",
            }

        timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        headers = {
            "Content-Type": "application/json",
            "x-goog-api-key": api_key,
        }
        user_project = (
            os.environ.get("GOOGLE_CLOUD_PROJECT")
            or os.environ.get("GCP_PROJECT")
            or os.environ.get("VERTEX_PROJECT")
        )
        if user_project:
            headers["x-goog-user-project"] = user_project.strip()

        last_error_res: Optional[Dict[str, Any]] = None
        for attempt_idx, current_model in enumerate(models_to_try):
            clean_api_model, _ = parse_model_and_effort(current_model, explicit_effort=reasoning_effort)
            effective_payload = sanitize_gemini_payload(
                payload=payload,
                model=current_model,
                reasoning_effort=reasoning_effort,
                previous_interaction_id=previous_interaction_id,
            )

            if use_interactions_api:
                url = GEMINI_INTERACTIONS_URL
                effective_payload.setdefault("model", clean_api_model)
            else:
                url = GEMINI_API_URL.format(model=clean_api_model)

            if "?key=" in url or "&key=" in url:
                raise ValueError(
                    "Security violation: Gemini API keys must not be passed via URL query parameters; "
                    "use 'x-goog-api-key' header."
                )

            try:
                async with aiohttp.ClientSession(timeout=timeout) as http_session:
                    async with http_session.post(url, json=effective_payload, headers=headers) as resp:
                        if resp.status == 200:
                            return await resp.json()
                        err_text = await resp.text()
                        logger.warning(
                            "Gemini API (%s) returned status %s: %s",
                            clean_api_model,
                            resp.status,
                            err_text,
                        )
                        last_error_res = {
                            "_error": True,
                            "status": resp.status,
                            "code": resp.status,
                            "error_type": f"HTTP_{resp.status}",
                            "raw_error": err_text,
                            "message": err_text,
                        }
                        is_retryable = (
                            resp.status == 429
                            or resp.status >= 500
                            or resp.status == 404
                            or "quota" in err_text.lower()
                            or "resource_exhausted" in err_text.lower()
                        )
                        if is_retryable and attempt_idx < len(models_to_try) - 1:
                            logger.info(
                                "Retrying Gemini call with fallback model '%s' due to HTTP %s",
                                models_to_try[attempt_idx + 1],
                                resp.status,
                            )
                            continue
                        return last_error_res
            except (asyncio.TimeoutError, aiohttp.ClientError, Exception) as exc:
                if isinstance(exc, asyncio.TimeoutError):
                    err_msg = f"Gemini API call timed out after {timeout_seconds}s"
                else:
                    err_msg = str(exc) or type(exc).__name__
                logger.warning("Gemini API call (%s) failed: %s", current_model, err_msg)
                last_error_res = {
                    "_error": True,
                    "status": 500,
                    "code": 500,
                    "error_type": type(exc).__name__,
                    "raw_error": err_msg,
                    "message": err_msg,
                }
                if attempt_idx < len(models_to_try) - 1:
                    logger.info(
                        "Retrying Gemini call with fallback model '%s' after error: %s",
                        models_to_try[attempt_idx + 1],
                        err_msg,
                    )
                    continue
                return last_error_res

        return last_error_res


class OpenAICompatibleAdapter:
    """OpenAI-compatible /v1/chat/completions adapter for OpenAI, OpenRouter, Ollama, vLLM, and LiteLLM."""

    @staticmethod
    def _translate_payload(
        payload: Dict[str, Any],
        model: str,
        reasoning_effort: Optional[str] = None,
    ) -> Dict[str, Any]:
        messages: List[Dict[str, Any]] = []
        sys_inst = payload.get("systemInstruction", {})
        if isinstance(sys_inst, dict):
            sys_parts = sys_inst.get("parts") if isinstance(sys_inst.get("parts"), list) else []
            sys_text = "".join(
                str(p.get("text") or "")
                for p in sys_parts
                if isinstance(p, dict) and "text" in p and p.get("text")
            ).strip()
            if sys_text:
                messages.append({"role": "system", "content": sys_text})

        for c in (payload.get("contents") if isinstance(payload.get("contents"), list) else []):
            if not isinstance(c, dict):
                continue
            gemini_role = c.get("role", "user")
            role = "assistant" if gemini_role == "model" else "user"
            parts = c.get("parts") if isinstance(c.get("parts"), list) else []
            for p in parts:
                if not isinstance(p, dict):
                    continue
                if "functionCall" in p:
                    fn = p["functionCall"]
                    messages.append({
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [{
                            "id": f"call_{fn.get('name', 'fn')}",
                            "type": "function",
                            "function": {
                                "name": fn.get("name", ""),
                                "arguments": json.dumps(fn.get("args", {})),
                            },
                        }],
                    })
                elif "functionResponse" in p:
                    fn_resp = p["functionResponse"]
                    messages.append({
                        "role": "tool",
                        "tool_call_id": f"call_{fn_resp.get('name', 'fn')}",
                        "content": json.dumps(fn_resp.get("response", {})),
                    })
                elif "text" in p and p["text"]:
                    messages.append({"role": role, "content": p["text"]})

        tools: List[Dict[str, Any]] = []
        raw_tools = payload.get("tools", [])
        if isinstance(raw_tools, list):
            for t in raw_tools:
                if isinstance(t, dict) and "functionDeclarations" in t:
                    for decl in t["functionDeclarations"]:
                        if isinstance(decl, dict):
                            tools.append({
                                "type": "function",
                                "function": {
                                    "name": decl.get("name", ""),
                                    "description": decl.get("description", ""),
                                    "parameters": decl.get("parameters", {}),
                                },
                            })

        openai_payload: Dict[str, Any] = {
            "model": model,
            "messages": messages,
        }
        if tools:
            openai_payload["tools"] = tools

        tool_cfg = (payload.get("toolConfig") or {}).get("functionCallingConfig", {})
        mode = str(tool_cfg.get("mode", "")).upper()
        if mode == "NONE":
            openai_payload["tool_choice"] = "none"
        elif mode == "AUTO" and tools:
            openai_payload["tool_choice"] = "auto"

        gen_cfg = payload.get("generationConfig", {})
        if isinstance(gen_cfg, dict):
            if "temperature" in gen_cfg:
                openai_payload["temperature"] = gen_cfg["temperature"]
            if "maxOutputTokens" in gen_cfg:
                openai_payload["max_tokens"] = gen_cfg["maxOutputTokens"]
            if gen_cfg.get("responseMimeType") == "application/json":
                openai_payload["response_format"] = {"type": "json_object"}

        eff = _normalize_effort(reasoning_effort)
        if eff and eff != "none":
            openai_payload["reasoning_effort"] = eff

        return openai_payload

    @staticmethod
    def _translate_response(data: Dict[str, Any]) -> Dict[str, Any]:
        choices = data.get("choices", [])
        out: Dict[str, Any]
        if not choices:
            out = {"candidates": []}
        else:
            first_choice = choices[0]
            msg = first_choice.get("message", {}) if isinstance(first_choice, dict) else {}
            tool_calls = msg.get("tool_calls", []) if isinstance(msg, dict) else []
            if tool_calls:
                parts: List[Dict[str, Any]] = []
                for tc in tool_calls:
                    fn_obj = tc.get("function", {}) if isinstance(tc, dict) else {}
                    fn_name = fn_obj.get("name", "")
                    raw_args = fn_obj.get("arguments", "{}")
                    try:
                        fn_args = json.loads(raw_args) if isinstance(raw_args, str) else raw_args
                    except Exception:
                        fn_args = {"raw": raw_args}
                    parts.append({"functionCall": {"name": fn_name, "args": fn_args}})
                out = {
                    "candidates": [{
                        "content": {"role": "model", "parts": parts},
                        "finishReason": first_choice.get("finish_reason", "tool_calls"),
                    }]
                }
            else:
                content_text = (msg.get("content") if isinstance(msg, dict) else "") or ""
                out = {
                    "candidates": [{
                        "content": {
                            "role": "model",
                            "parts": [{"text": content_text}],
                        },
                        "finishReason": first_choice.get("finish_reason", "stop"),
                    }]
                }

        usage = data.get("usage")
        if isinstance(usage, dict):
            p_tok = int(usage.get("prompt_tokens", 0) or 0)
            c_tok = int(usage.get("completion_tokens", 0) or 0)
            details = usage.get("prompt_tokens_details") or {}
            cached_tok = int((details.get("cached_tokens") if isinstance(details, dict) else 0) or 0)
            out["usageMetadata"] = {
                "promptTokenCount": p_tok,
                "candidatesTokenCount": c_tok,
                "cachedContentTokenCount": cached_tok,
            }
        return out

    async def generate(
        self,
        payload: Dict[str, Any],
        *,
        model: Optional[str] = None,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        organ: str = "mouth",
        reasoning_effort: Optional[str] = None,
        timeout_seconds: float = 30.0,
    ) -> Optional[Dict[str, Any]]:
        import aiohttp

        key = _resolve_openai_key(organ, api_key)
        url_base = _resolve_openai_base_url(organ, base_url)
        endpoint = f"{url_base.rstrip('/')}/chat/completions"
        model_name = (model or _resolve_organ_model(organ) or "gpt-4o-mini").strip()

        openai_payload = self._translate_payload(
            payload=payload,
            model=model_name,
            reasoning_effort=reasoning_effort,
        )

        headers = {"Content-Type": "application/json"}
        if key:
            headers["Authorization"] = f"Bearer {key}"

        timeout = aiohttp.ClientTimeout(total=timeout_seconds)
        try:
            async with aiohttp.ClientSession(timeout=timeout) as http_session:
                async with http_session.post(endpoint, json=openai_payload, headers=headers) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        return self._translate_response(data if isinstance(data, dict) else {})
                    err_text = await resp.text()
                    logger.warning("OpenAI-compatible API returned status %s: %s", resp.status, err_text)
                    return {
                        "_error": True,
                        "status": resp.status,
                        "code": resp.status,
                        "error_type": f"HTTP_{resp.status}",
                        "raw_error": err_text,
                        "message": err_text,
                    }
        except Exception as exc:
            logger.warning("OpenAI-compatible API call failed: %s", exc)
            return {
                "_error": True,
                "status": 500,
                "code": 500,
                "error_type": type(exc).__name__,
                "raw_error": str(exc),
                "message": str(exc),
            }


_EPHEMERAL_ACP_DENY_RULES = [
    "command(*)",
    "run_command(*)",
    "bash(*)",
    "write_file(*)",
    "edit_file(*)",
    "delete_file(*)",
    "read_file(*)",
]
_EPHEMERAL_ACP_EXCLUDE_TOOLS = [
    "run_command",
    "command",
    "bash",
    "write_file",
    "edit_file",
    "delete_file",
    "read_file",
]
_PREPARED_EPHEMERAL_WS: set[str] = set()


def get_acp_ephemeral_workspace_dir() -> str:
    """Resolve zero-tool ephemeral ACP workspace directory for Eyes, Nose, and single-shot helpers."""
    raw = (os.environ.get("GOLEM_ACP_EPHEMERAL_WORKSPACE_DIR") or "").strip()
    return raw or os.path.expanduser("~/.golem/acp-ephemeral-workspace")


def _ensure_ephemeral_acp_workspace(workspace_dir: Optional[str] = None) -> str:
    """Create locked-down zero-tool ACP settings in the ephemeral workspace if missing."""
    from pathlib import Path

    ws = Path(workspace_dir or get_acp_ephemeral_workspace_dir()).expanduser()
    ws_key = str(ws)
    settings_rel_paths = (".gemini/settings.json", ".gemini/antigravity-cli/settings.json")
    if ws_key in _PREPARED_EPHEMERAL_WS and all((ws / r).is_file() for r in settings_rel_paths):
        return ws_key

    ws.mkdir(parents=True, exist_ok=True)
    settings_payload = {
        "permissions": {
            "allow": [],
            "deny": list(_EPHEMERAL_ACP_DENY_RULES),
        },
        "tools": {
            "exclude": list(_EPHEMERAL_ACP_EXCLUDE_TOOLS),
        },
    }
    encoded = json.dumps(settings_payload, indent=2) + "\n"
    for rel in settings_rel_paths:
        p = ws / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        if not p.is_file():
            p.write_text(encoded, encoding="utf-8")
    _PREPARED_EPHEMERAL_WS.add(ws_key)
    return ws_key


def _extract_parts_text(parts: Any) -> str:
    if not isinstance(parts, list):
        return ""
    chunks: List[str] = []
    for p in parts:
        if not isinstance(p, dict):
            continue
        if "text" in p and p.get("text"):
            chunks.append(str(p["text"]))
        elif "functionCall" in p and isinstance(p["functionCall"], dict):
            fc = p["functionCall"]
            chunks.append(f"[FunctionCall {fc.get('name', '')}: {json.dumps(fc.get('args', {}), default=str)}]")
        elif "functionResponse" in p and isinstance(p["functionResponse"], dict):
            fr = p["functionResponse"]
            chunks.append(f"[FunctionResponse {fr.get('name', '')}: {json.dumps(fr.get('response', {}), default=str)}]")
    return "\n".join(chunks).strip()


def _translate_payload_for_acp(payload: Dict[str, Any]) -> Tuple[str, bool]:
    """Convert a Gemini REST generateContent payload into an ephemeral ACP prompt string."""
    sections: List[str] = []

    sys_inst = payload.get("systemInstruction")
    if isinstance(sys_inst, dict):
        sys_txt = _extract_parts_text(sys_inst.get("parts"))
        if sys_txt:
            sections.append(f"[System Instruction]\n{sys_txt}")

    contents = payload.get("contents")
    if isinstance(contents, list):
        turn_lines: List[str] = []
        for entry in contents:
            if not isinstance(entry, dict):
                continue
            role = str(entry.get("role") or "user").strip().lower()
            label = "Assistant" if role == "model" else "User"
            txt = _extract_parts_text(entry.get("parts"))
            if txt:
                if len(contents) == 1 and label == "User":
                    turn_lines.append(txt)
                else:
                    turn_lines.append(f"[{label}]\n{txt}")
        if turn_lines:
            sections.append("\n\n".join(turn_lines))

    raw_tools = payload.get("tools") or []
    tool_cfg = (payload.get("toolConfig") or {}).get("functionCallingConfig") or {}
    tool_mode = str(tool_cfg.get("mode") or "AUTO").upper()
    has_tools = False
    if raw_tools and tool_mode != "NONE":
        decls: List[Dict[str, Any]] = []
        for item in raw_tools:
            if isinstance(item, dict) and "functionDeclarations" in item:
                decls.extend(d for d in (item.get("functionDeclarations") or []) if isinstance(d, dict))
            elif isinstance(item, dict) and item.get("name"):
                decls.append(item)
        if decls:
            has_tools = True
            tool_desc = json.dumps(decls, indent=2, default=str)
            sections.append(
                "[Available Function Declarations (Single-Shot JSON Selection)]\n"
                "If a function should be invoked instead of replying with prose, respond ONLY with JSON "
                'of the exact shape {"functionCall": {"name": "<name>", "args": {<args>}}}.\n'
                f"{tool_desc}"
            )

    gen_cfg = payload.get("generationConfig") or {}
    if isinstance(gen_cfg, dict) and gen_cfg.get("responseMimeType") == "application/json":
        sections.append("[Response Format]\nReturn strictly valid raw JSON only, with no surrounding markdown.")

    return "\n\n".join(s for s in sections if s).strip(), has_tools


def _parse_acp_response_parts(text: str, has_tools: bool) -> List[Dict[str, Any]]:
    clean = (text or "").strip()
    if has_tools and clean:
        candidate = clean
        if candidate.startswith("```"):
            candidate = re.sub(r"^```(?:json)?\s*", "", candidate)
            candidate = re.sub(r"\s*```$", "", candidate)
        try:
            parsed = json.loads(candidate)
            if isinstance(parsed, dict) and isinstance(parsed.get("functionCall"), dict):
                fc = parsed["functionCall"]
                return [{"functionCall": {"name": str(fc.get("name") or ""), "args": dict(fc.get("args") or {})}}]
        except Exception:
            pass
    return [{"text": clean}]


class AcpAdapter:
    """
    Ephemereal zero-tool ACP adapter via shared AcpClient for Eyes, Nose,
    and single-shot Mouth synthesis helpers (email briefings, Linear ticket nudges).
    Shares the process-wide `_EXHAUSTED_MODELS` registry with Hands & Mouth.
    """

    def __init__(
        self,
        acp_client: Optional[Any] = None,
        acp_cmd: Optional[Any] = None,
        workspace_dir: Optional[str] = None,
    ) -> None:
        self._acp_client = acp_client
        self.acp_cmd = acp_cmd
        self.workspace_dir = workspace_dir

    async def generate(
        self,
        payload: Dict[str, Any],
        *,
        model: Optional[str] = None,
        organ: str = "mouth",
        timeout_seconds: float = 60.0,
        enable_fallbacks: bool = True,
        fallback_models: Optional[List[str]] = None,
    ) -> Dict[str, Any]:
        from golem.acp_client import (
            AcpError,
            AcpQuotaError,
            AcpRpcError,
            get_shared_acp_client,
            is_model_exhausted,
            is_quota_error,
            mark_model_exhausted,
            select_healthy_model,
        )

        primary = (model or _resolve_organ_model(organ) or "").strip()
        fb_raw = (
            list(fallback_models)
            if fallback_models is not None
            else (get_organ_fallback_models(organ) if enable_fallbacks else [])
        )
        ordered: List[str] = []
        for cand in [primary, *(fb_raw if enable_fallbacks else [])]:
            c = (cand or "").strip()
            if c and c not in ordered:
                ordered.append(c)

        if enable_fallbacks and ordered:
            healthy_first, healthy_rest = select_healthy_model(ordered[0], ordered[1:])
            candidates = [m for m in [healthy_first, *healthy_rest] if m]
        else:
            candidates = ordered or [primary]

        if not candidates or all(not c for c in candidates):
            return {
                "_error": True,
                "status": 400,
                "code": 400,
                "error_type": "MissingModel",
                "raw_error": f"No ACP model configured for organ '{organ}'",
                "message": f"No ACP model configured for organ '{organ}'",
            }

        client = self._acp_client or get_shared_acp_client()
        cwd = _ensure_ephemeral_acp_workspace(self.workspace_dir)
        prompt_text, has_tools = _translate_payload_for_acp(payload if isinstance(payload, dict) else {})

        async def _deny_all(_params: Dict[str, Any]) -> str:
            return "reject_once"

        last_err: Optional[Dict[str, Any]] = None
        for idx, cand_model in enumerate(candidates):
            if enable_fallbacks and is_model_exhausted(cand_model) and idx < len(candidates) - 1:
                continue

            sid: Optional[str] = None
            try:
                sid = await client.new_session(
                    cwd=cwd,
                    mcp_servers=[],
                    model=cand_model or None,
                    permission_handler=_deny_all,
                    dedicated=False,
                    engine="acp",
                    cmd_override=self.acp_cmd,
                    strip_linear_key=True,
                )
                result = await client.prompt_once(sid, prompt_text, timeout=timeout_seconds)
                text = str(result.get("text") or "").strip()
                if not text:
                    last_err = {
                        "_error": True,
                        "status": 502,
                        "code": 502,
                        "error_type": "EmptyAcpResponse",
                        "raw_error": f"ACP returned empty response on model '{cand_model}'",
                        "message": f"ACP returned empty response on model '{cand_model}'",
                    }
                    continue

                usage = result.get("usage") if isinstance(result.get("usage"), dict) else {}
                parts = _parse_acp_response_parts(text, has_tools=has_tools)
                return {
                    "candidates": [
                        {
                            "content": {"role": "model", "parts": parts},
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": int(usage.get("inputTokens", 0) or 0),
                        "candidatesTokenCount": int(usage.get("outputTokens", 0) or 0),
                        "cachedContentTokenCount": int(usage.get("cachedReadTokens", 0) or 0),
                    },
                    "modelVersion": cand_model,
                }
            except AcpQuotaError as exc:
                msg = str(exc)
                mark_model_exhausted(cand_model, msg)
                logger.warning("ACP quota exhausted on '%s' for organ '%s': %s", cand_model, organ, msg)
                last_err = {
                    "_error": True,
                    "status": 429,
                    "code": 429,
                    "error_type": "AcpQuotaError",
                    "raw_error": msg,
                    "message": msg,
                }
                if not enable_fallbacks:
                    return last_err
                continue
            except AcpRpcError as exc:
                msg = str(exc)
                is_q = is_quota_error(msg)
                if is_q:
                    mark_model_exhausted(cand_model, msg)
                status_code = 429 if is_q else 502
                last_err = {
                    "_error": True,
                    "status": status_code,
                    "code": status_code,
                    "error_type": "AcpQuotaError" if is_q else "AcpRpcError",
                    "raw_error": msg,
                    "message": msg,
                }
                if is_q and enable_fallbacks and idx < len(candidates) - 1:
                    logger.warning("ACP quota failover (%s -> %s): %s", cand_model, candidates[idx + 1], msg)
                    continue
                return last_err
            except (AcpError, Exception) as exc:
                msg = str(exc) or type(exc).__name__
                is_q = is_quota_error(msg)
                if is_q:
                    mark_model_exhausted(cand_model, msg)
                status_code = 429 if is_q else 500
                last_err = {
                    "_error": True,
                    "status": status_code,
                    "code": status_code,
                    "error_type": type(exc).__name__,
                    "raw_error": msg,
                    "message": msg,
                }
                if is_q and enable_fallbacks and idx < len(candidates) - 1:
                    logger.warning("ACP quota failover (%s -> %s): %s", cand_model, candidates[idx + 1], msg)
                    continue
                return last_err
            finally:
                if sid is not None:
                    try:
                        await client.close_session(sid)
                    except Exception:
                        pass

        return last_err or {
            "_error": True,
            "status": 503,
            "code": 503,
            "error_type": "AcpExhausted",
            "raw_error": f"All ACP candidate models failed for organ '{organ}'",
            "message": f"All ACP candidate models failed for organ '{organ}'",
        }


class LLMClient:
    """Unified sensory LLM router dispatching cleanly to GeminiAdapter, OpenAICompatibleAdapter, or AcpAdapter."""

    def __init__(
        self,
        gemini_adapter: Optional[GeminiAdapter] = None,
        openai_adapter: Optional[OpenAICompatibleAdapter] = None,
        acp_adapter: Optional[AcpAdapter] = None,
    ) -> None:
        self.gemini_adapter = gemini_adapter or GeminiAdapter()
        self.openai_adapter = openai_adapter or OpenAICompatibleAdapter()
        self.acp_adapter = acp_adapter or AcpAdapter()

    async def generate(
        self,
        organ: str,
        payload: Dict[str, Any],
        *,
        model: Optional[str] = None,
        api_key: Optional[str] = None,
        base_url: Optional[str] = None,
        reasoning_effort: Optional[str] = None,
        timeout_seconds: float = 60.0,
        enable_fallbacks: bool = True,
        fallback_models: Optional[List[str]] = None,
        previous_interaction_id: Optional[str] = None,
        use_interactions_api: bool = False,
    ) -> Optional[Dict[str, Any]]:
        resolved_base_url = base_url.strip() if isinstance(base_url, str) and base_url.strip() else get_llm_base_url(organ)
        backend = _resolve_organ_backend(organ)
        effective_effort = reasoning_effort if reasoning_effort is not None else (get_reasoning_effort(organ) or None)
        resolved_model = _resolve_organ_model(organ, model)

        if backend == "acp" and not (isinstance(base_url, str) and base_url.strip()):
            return await self.acp_adapter.generate(
                payload=payload,
                model=resolved_model,
                organ=organ,
                timeout_seconds=timeout_seconds,
                enable_fallbacks=enable_fallbacks,
                fallback_models=fallback_models,
            )

        if resolved_base_url or backend in _OPENAI_COMPATIBLE_BACKENDS:
            return await self.openai_adapter.generate(
                payload=payload,
                model=resolved_model,
                api_key=api_key,
                base_url=resolved_base_url or None,
                organ=organ,
                reasoning_effort=effective_effort,
                timeout_seconds=timeout_seconds,
            )

        resolved_key = (api_key or "").strip() or get_llm_api_key()
        if not resolved_key:
            return None

        return await self.gemini_adapter.generate(
            payload=payload,
            model=resolved_model,
            api_key=resolved_key,
            reasoning_effort=effective_effort,
            timeout_seconds=timeout_seconds,
            enable_fallbacks=enable_fallbacks,
            fallback_models=fallback_models,
            previous_interaction_id=previous_interaction_id,
            use_interactions_api=use_interactions_api,
        )


_DEFAULT_LLM_CLIENT: Optional[LLMClient] = None


def get_default_llm_client() -> LLMClient:
    """Return process-wide singleton LLMClient."""
    global _DEFAULT_LLM_CLIENT
    if _DEFAULT_LLM_CLIENT is None:
        _DEFAULT_LLM_CLIENT = LLMClient()
    return _DEFAULT_LLM_CLIENT


async def generate_content(
    organ: str,
    payload: Dict[str, Any],
    *,
    model: Optional[str] = None,
    api_key: Optional[str] = None,
    base_url: Optional[str] = None,
    reasoning_effort: Optional[str] = None,
    timeout_seconds: float = 60.0,
    enable_fallbacks: bool = True,
    fallback_models: Optional[List[str]] = None,
    previous_interaction_id: Optional[str] = None,
    use_interactions_api: bool = False,
) -> Optional[Dict[str, Any]]:
    """Convenience entrypoint delegating to default LLMClient."""
    return await get_default_llm_client().generate(
        organ=organ,
        payload=payload,
        model=model,
        api_key=api_key,
        base_url=base_url,
        reasoning_effort=reasoning_effort,
        timeout_seconds=timeout_seconds,
        enable_fallbacks=enable_fallbacks,
        fallback_models=fallback_models,
        previous_interaction_id=previous_interaction_id,
        use_interactions_api=use_interactions_api,
    )
