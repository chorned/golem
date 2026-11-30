#!/usr/bin/env python3
"""
golem/principals.py
Lightweight Multi-Principal Resolution & Household Isolation Context.

Deterministically resolves inbound events (Slack user IDs, BlueBubbles iMessage
handles, inbound email addresses, or explicit principal IDs) into a canonical
PrincipalContext without hardcoding operator names in core logic.
Single-operator open-source deployments work out-of-the-box via USER_NAME.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import json
import os
import re
from contextlib import contextmanager
from contextvars import ContextVar, Token
from dataclasses import dataclass
from email.utils import parseaddr
from pathlib import Path
from typing import Any, Dict, Iterable, Iterator, List, Optional, Tuple

import yaml

from golem.config import get_user_name


@dataclass(frozen=True)
class PrincipalContext:
    """Immutable identity and scoped resource descriptor for a human operator."""

    principal_id: str
    display_name: str
    slack_user_ids: Tuple[str, ...] = ()
    imessage_handles: Tuple[str, ...] = ()
    emails: Tuple[str, ...] = ()
    chrome_profile_dir: str = ""
    is_default: bool = False


CURRENT_PRINCIPAL: ContextVar[Optional[PrincipalContext]] = ContextVar(
    "golem_current_principal",
    default=None,
)


def _slugify_principal_id(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", (name or "").strip().lower()).strip("_")
    return slug or "default"


def _normalize_handle(raw: str) -> str:
    """Normalize iMessage/SMS handles, emails, or E.164 numbers for deterministic matching."""
    val = (raw or "").strip()
    if not val:
        return ""
    for prefix in ("imessage;-;", "sms;-;", "any;-;", "imessage;+;", "sms;+;"):
        if val.lower().startswith(prefix):
            val = val[len(prefix):].strip()
            break
    if ";+;" in val or ";-;" in val:
        val = val.split(";")[-1].strip()
    if "@" in val:
        _, parsed = parseaddr(val)
        return (parsed or val).strip().lower()
    digits = re.sub(r"\D", "", val)
    if len(digits) >= 7:
        return digits[-10:] if len(digits) > 10 and digits.startswith("1") and len(digits) == 11 else digits
    return val.lower()


def _normalize_email(raw: str) -> str:
    val = (raw or "").strip()
    if not val:
        return ""
    _, addr = parseaddr(val)
    return (addr or val).strip().lower()


def _as_tuple(value: Any) -> Tuple[str, ...]:
    if value is None:
        return ()
    if isinstance(value, str):
        items = [part.strip() for part in re.split(r"[,;]", value) if part.strip()]
        return tuple(items)
    if isinstance(value, Iterable):
        return tuple(str(x).strip() for x in value if str(x).strip())
    return ()


def _parse_kv_mapping(raw: str) -> Dict[str, str]:
    """Parse JSON dict or comma/semicolon 'key=val' / 'key:val' pairs."""
    text = (raw or "").strip()
    if not text:
        return {}
    if text.startswith("{"):
        try:
            parsed = json.loads(text)
            if isinstance(parsed, dict):
                return {str(k).strip(): str(v).strip() for k, v in parsed.items() if str(k).strip()}
        except Exception:
            pass
    out: Dict[str, str] = {}
    for entry in re.split(r"[,;]", text):
        part = entry.strip()
        if not part:
            continue
        if "=" in part:
            k, v = part.split("=", 1)
            if k.strip():
                out[k.strip()] = v.strip()
        elif ":" in part:
            k, v = part.split(":", 1)
            if k.strip():
                out[k.strip()] = v.strip()
    return out


def _read_env_or_dotenv(var_name: str, default: str = "") -> str:
    if var_name in os.environ:
        return (os.environ.get(var_name) or "").strip()
    try:
        from golem.config import _get_file_env
        file_env = _get_file_env()
        val = file_env.get(var_name)
        if val is not None:
            return str(val).strip()
    except Exception:
        pass
    return default


def _parse_principals_config(raw: str) -> Dict[str, Dict[str, Any]]:
    """Parse GOLEM_PRINCIPALS (JSON, YAML string, YAML file path, or CSV 'id:Name')."""
    text = (raw or "").strip()
    if not text:
        return {}

    loaded: Any = None
    if text.endswith((".yml", ".yaml")) and Path(text).expanduser().is_file():
        try:
            loaded = yaml.safe_load(Path(text).expanduser().read_text(encoding="utf-8"))
        except Exception:
            loaded = None
    elif text.startswith(("{", "[")):
        try:
            loaded = json.loads(text)
        except Exception:
            try:
                loaded = yaml.safe_load(text)
            except Exception:
                loaded = None
    elif "\n" in text:
        try:
            loaded = yaml.safe_load(text)
        except Exception:
            loaded = None

    result: Dict[str, Dict[str, Any]] = {}
    if isinstance(loaded, dict):
        for pid, spec in loaded.items():
            pid_clean = _slugify_principal_id(str(pid))
            if isinstance(spec, dict):
                result[pid_clean] = dict(spec)
            elif isinstance(spec, str):
                result[pid_clean] = {"display_name": spec.strip()}
        return result

    if isinstance(loaded, list):
        for entry in loaded:
            if isinstance(entry, dict):
                raw_pid = entry.get("principal_id") or entry.get("id") or entry.get("display_name") or ""
                pid_clean = _slugify_principal_id(str(raw_pid))
                if pid_clean:
                    result[pid_clean] = dict(entry)
        return result

    # Simple string format: "alice:Alice,bob:Bob" or "alice,bob"
    for item in re.split(r"[,;]", text):
        chunk = item.strip()
        if not chunk:
            continue
        if "=" in chunk:
            pid, name = chunk.split("=", 1)
        elif ":" in chunk:
            pid, name = chunk.split(":", 1)
        else:
            pid, name = chunk, chunk.title()
        pid_clean = _slugify_principal_id(pid)
        result[pid_clean] = {"display_name": name.strip() or pid_clean}
    return result


class PrincipalRegistry:
    """Resolves human identities across Slack, BlueBubbles iMessage, email, and handoffs."""

    def __init__(
        self,
        principals: Optional[List[PrincipalContext]] = None,
        default_display_name: Optional[str] = None,
    ) -> None:
        self._default_name = (default_display_name or get_user_name() or "Operator").strip()
        self._by_id: Dict[str, PrincipalContext] = {}
        self._by_slack: Dict[str, PrincipalContext] = {}
        self._by_imessage: Dict[str, PrincipalContext] = {}
        self._by_email: Dict[str, PrincipalContext] = {}
        self._by_name: Dict[str, PrincipalContext] = {}

        default_ctx = PrincipalContext(
            principal_id="default",
            display_name=self._default_name,
            is_default=True,
        )
        self.default_principal: PrincipalContext = default_ctx

        for ctx in (principals or []):
            self.register(ctx)

        if not self._by_id:
            self.register(default_ctx)
        elif "default" not in self._by_id:
            self._by_id["default"] = self.default_principal

    def register(self, ctx: PrincipalContext) -> None:
        pid = (ctx.principal_id or "default").strip().lower()
        normalized = PrincipalContext(
            principal_id=pid,
            display_name=(ctx.display_name or pid).strip(),
            slack_user_ids=tuple(s.strip() for s in ctx.slack_user_ids if s.strip()),
            imessage_handles=tuple(h.strip() for h in ctx.imessage_handles if h.strip()),
            emails=tuple(_normalize_email(e) for e in ctx.emails if _normalize_email(e)),
            chrome_profile_dir=(ctx.chrome_profile_dir or "").strip(),
            is_default=ctx.is_default,
        )
        self._by_id[pid] = normalized
        self._by_name[normalized.display_name.lower()] = normalized
        for sid in normalized.slack_user_ids:
            self._by_slack[sid] = normalized
        for handle in normalized.imessage_handles:
            norm_h = _normalize_handle(handle)
            if norm_h:
                self._by_imessage[norm_h] = normalized
            if "@" in handle:
                self._by_email[_normalize_email(handle)] = normalized
        for addr in normalized.emails:
            self._by_email[addr] = normalized
            norm_h = _normalize_handle(addr)
            if norm_h and norm_h not in self._by_imessage:
                self._by_imessage[norm_h] = normalized

    @classmethod
    def from_env(cls) -> "PrincipalRegistry":
        raw_principals = _read_env_or_dotenv("GOLEM_PRINCIPALS", "")
        raw_speaker_map = _read_env_or_dotenv("IMESSAGE_SPEAKER_MAP", "")
        raw_chrome_profiles = _read_env_or_dotenv("GOLEM_PRINCIPAL_CHROME_PROFILES", "")
        default_chrome = _read_env_or_dotenv("GOLEM_CHROME_PROFILE_DIR", "")
        default_name = get_user_name()

        parsed_specs = _parse_principals_config(raw_principals)
        speaker_map = _parse_kv_mapping(raw_speaker_map)
        chrome_map = _parse_kv_mapping(raw_chrome_profiles)

        # Merge IMESSAGE_SPEAKER_MAP handles into matching principals or create entries
        for handle, speaker_name in speaker_map.items():
            if not handle or not speaker_name:
                continue
            target_pid: Optional[str] = None
            for pid, spec in parsed_specs.items():
                disp = str(spec.get("display_name") or "").strip().lower()
                if disp == speaker_name.strip().lower() or pid == _slugify_principal_id(speaker_name):
                    target_pid = pid
                    break
            if target_pid is None:
                target_pid = _slugify_principal_id(speaker_name)
                parsed_specs.setdefault(target_pid, {"display_name": speaker_name.strip()})
            handles = list(_as_tuple(parsed_specs[target_pid].get("imessage_handles")))
            if handle not in handles:
                handles.append(handle)
            parsed_specs[target_pid]["imessage_handles"] = handles

        # Apply GOLEM_PRINCIPAL_CHROME_PROFILES overrides
        for pid_key, profile_path in chrome_map.items():
            norm_pid = _slugify_principal_id(pid_key)
            if norm_pid in parsed_specs:
                parsed_specs[norm_pid]["chrome_profile_dir"] = profile_path
            else:
                parsed_specs[norm_pid] = {
                    "display_name": pid_key.strip().title(),
                    "chrome_profile_dir": profile_path,
                }

        contexts: List[PrincipalContext] = []
        for pid, spec in parsed_specs.items():
            disp = str(spec.get("display_name") or pid.title()).strip()
            contexts.append(
                PrincipalContext(
                    principal_id=pid,
                    display_name=disp,
                    slack_user_ids=_as_tuple(spec.get("slack_user_ids") or spec.get("slack_ids")),
                    imessage_handles=_as_tuple(spec.get("imessage_handles") or spec.get("handles")),
                    emails=_as_tuple(spec.get("emails") or spec.get("email")),
                    chrome_profile_dir=str(spec.get("chrome_profile_dir") or default_chrome).strip(),
                    is_default=(pid == "default"),
                )
            )

        reg = cls(principals=contexts, default_display_name=default_name)
        if default_chrome and not reg.default_principal.chrome_profile_dir:
            reg.default_principal = PrincipalContext(
                principal_id=reg.default_principal.principal_id,
                display_name=reg.default_principal.display_name,
                chrome_profile_dir=default_chrome,
                is_default=True,
            )
            if "default" in reg._by_id and reg._by_id["default"].is_default:
                reg._by_id["default"] = reg.default_principal
        return reg

    def list_principals(self) -> List[PrincipalContext]:
        return list(self._by_id.values())

    def get(self, principal_id: Optional[str]) -> Optional[PrincipalContext]:
        if not principal_id:
            return None
        return self._by_id.get(principal_id.strip().lower())

    def resolve(
        self,
        *,
        slack_user_id: Optional[str] = None,
        imessage_handle: Optional[str] = None,
        email: Optional[str] = None,
        explicit_principal_id: Optional[str] = None,
        speaker_name: Optional[str] = None,
    ) -> PrincipalContext:
        if explicit_principal_id:
            hit = self._by_id.get(explicit_principal_id.strip().lower())
            if hit is not None:
                return hit

        if slack_user_id:
            sid = slack_user_id.strip()
            if sid in self._by_slack:
                return self._by_slack[sid]

        if imessage_handle:
            norm_h = _normalize_handle(imessage_handle)
            if norm_h and norm_h in self._by_imessage:
                return self._by_imessage[norm_h]
            if "@" in imessage_handle:
                norm_e = _normalize_email(imessage_handle)
                if norm_e in self._by_email:
                    return self._by_email[norm_e]

        if email:
            norm_e = _normalize_email(email)
            if norm_e and norm_e in self._by_email:
                return self._by_email[norm_e]

        if speaker_name:
            name_low = speaker_name.strip().lower()
            if name_low in self._by_id:
                return self._by_id[name_low]
            if name_low in self._by_name:
                return self._by_name[name_low]

        return self.default_principal


_REGISTRY_CACHE_KEY: Optional[Tuple[str, str, str, str, str]] = None
_REGISTRY_CACHE: Optional[PrincipalRegistry] = None


def get_default_principal_registry(force_reload: bool = False) -> PrincipalRegistry:
    """Return PrincipalRegistry synchronized with current env/.env settings."""
    global _REGISTRY_CACHE_KEY, _REGISTRY_CACHE
    key = (
        _read_env_or_dotenv("GOLEM_PRINCIPALS", ""),
        _read_env_or_dotenv("IMESSAGE_SPEAKER_MAP", ""),
        _read_env_or_dotenv("GOLEM_PRINCIPAL_CHROME_PROFILES", ""),
        _read_env_or_dotenv("GOLEM_CHROME_PROFILE_DIR", ""),
        get_user_name(),
    )
    if force_reload or _REGISTRY_CACHE is None or _REGISTRY_CACHE_KEY != key:
        _REGISTRY_CACHE = PrincipalRegistry.from_env()
        _REGISTRY_CACHE_KEY = key
    return _REGISTRY_CACHE


def resolve_principal(
    *,
    slack_user_id: Optional[str] = None,
    imessage_handle: Optional[str] = None,
    email: Optional[str] = None,
    explicit_principal_id: Optional[str] = None,
    speaker_name: Optional[str] = None,
) -> PrincipalContext:
    """Convenience entrypoint delegating to default PrincipalRegistry."""
    return get_default_principal_registry().resolve(
        slack_user_id=slack_user_id,
        imessage_handle=imessage_handle,
        email=email,
        explicit_principal_id=explicit_principal_id,
        speaker_name=speaker_name,
    )


def get_current_principal() -> PrincipalContext:
    """Return active task/turn PrincipalContext, falling back to default operator."""
    current = CURRENT_PRINCIPAL.get()
    if current is not None:
        return current
    return get_default_principal_registry().default_principal


def set_current_principal(ctx: Optional[PrincipalContext]) -> Token[Optional[PrincipalContext]]:
    """Bind active PrincipalContext for current asyncio execution context."""
    return CURRENT_PRINCIPAL.set(ctx)


def reset_current_principal(token: Token[Optional[PrincipalContext]]) -> None:
    """Restore previous PrincipalContext binding."""
    CURRENT_PRINCIPAL.reset(token)


@contextmanager
def principal_scope(ctx: Optional[PrincipalContext]) -> Iterator[PrincipalContext]:
    """Context manager scoping CURRENT_PRINCIPAL across synchronous calls or setup blocks."""
    effective = ctx or get_default_principal_registry().default_principal
    token = CURRENT_PRINCIPAL.set(effective)
    try:
        yield effective
    finally:
        CURRENT_PRINCIPAL.reset(token)


def resolve_chrome_profile_dir(principal_id: Optional[str] = None) -> str:
    """Return configured Chrome --user-data-dir for principal_id (or empty string if unset)."""
    reg = get_default_principal_registry()
    if principal_id:
        ctx = reg.get(principal_id)
        if ctx and ctx.chrome_profile_dir:
            return ctx.chrome_profile_dir
    current = CURRENT_PRINCIPAL.get()
    if current and current.chrome_profile_dir:
        return current.chrome_profile_dir
    return reg.default_principal.chrome_profile_dir
