#!/usr/bin/env python3
"""
golem/vault.py
AES-256-GCM Encrypted SQLite WAL OAuth Vault, Per-Principal Refresh Mutex,
Declarative Provider Registry, Mobile PKCE Connect Sessions & Secret-Injecting Client.

Zero OAuth tokens, refresh tokens, or PKCE code_verifiers ever enter LLM prompts,
SQLite task metadata, wiki files, or log output. Master encryption keys resolve from
env (GOLEM_VAULT_MASTER_KEY), macOS Keychain, or a local 0600 keyfile under ~/.golem/state/.

Golem is the open-source evolution of First Mate, powered by Herdr's distributed PTY mesh.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import inspect
import json
import logging
import os
import re
import secrets
import sqlite3
import subprocess
import sys
import time
import urllib.parse
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, Iterator, List, Optional, Tuple

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from golem.state import DEFAULT_STATE_DIR

logger = logging.getLogger("Golem.OAuthVault")

_KEYCHAIN_SERVICE = "golem_oauth_vault_master_key"
_KEYCHAIN_ACCOUNT = "golem"


class VaultError(Exception):
    """Base error for OAuth vault operations (never contains raw tokens)."""

    def __init__(self, message: str, *, status_code: int = 400, reason: str = "vault_error") -> None:
        super().__init__(message)
        self.status_code = status_code
        self.reason = reason


@dataclass(frozen=True)
class OAuthProviderSpec:
    """Declarative OAuth2 + PKCE connector specification."""

    provider_id: str
    display_name: str
    auth_url: str
    token_url: str
    scopes: Tuple[str, ...]
    client_id_env: str
    client_secret_env: str = ""
    pkce: bool = True
    single_active_token: bool = True
    extra_auth_params: Dict[str, str] = field(default_factory=dict)
    default_client_secret_file: str = ""


DEFAULT_OAUTH_PROVIDERS: Dict[str, OAuthProviderSpec] = {
    "google_workspace": OAuthProviderSpec(
        provider_id="google_workspace",
        display_name="Google Workspace",
        auth_url="https://accounts.google.com/o/oauth2/v2/auth",
        token_url="https://oauth2.googleapis.com/token",
        scopes=(
            "https://www.googleapis.com/auth/gmail.readonly",
            "https://www.googleapis.com/auth/gmail.send",
            "https://www.googleapis.com/auth/calendar",
            "https://www.googleapis.com/auth/drive.readonly",
            "https://www.googleapis.com/auth/documents.readonly",
            "https://www.googleapis.com/auth/spreadsheets.readonly",
        ),
        client_id_env="GOOGLE_OAUTH_CLIENT_ID",
        client_secret_env="GOOGLE_OAUTH_CLIENT_SECRET",
        pkce=True,
        single_active_token=False,
        extra_auth_params={"access_type": "offline", "prompt": "consent"},
        default_client_secret_file="~/.golem/google_client_secret.json",
    ),
    "spotify": OAuthProviderSpec(
        provider_id="spotify",
        display_name="Spotify",
        auth_url="https://accounts.spotify.com/authorize",
        token_url="https://accounts.spotify.com/api/token",
        scopes=(
            "playlist-modify-public",
            "playlist-modify-private",
            "playlist-read-private",
            "ugc-image-upload",
        ),
        client_id_env="SPOTIFY_CLIENT_ID",
        client_secret_env="SPOTIFY_CLIENT_SECRET",
        pkce=True,
        single_active_token=True,
        extra_auth_params={},
    ),
    "figma": OAuthProviderSpec(
        provider_id="figma",
        display_name="Figma",
        auth_url="https://www.figma.com/oauth",
        token_url="https://api.figma.com/v1/oauth/token",
        scopes=("file_read",),
        client_id_env="FIGMA_CLIENT_ID",
        client_secret_env="FIGMA_CLIENT_SECRET",
        pkce=True,
        single_active_token=True,
        extra_auth_params={},
    ),
}


def redact_secrets(text: str, secret_values: Iterable[Optional[str]]) -> str:
    """Replace any provided token values or Bearer headers in text before logging/returning errors."""
    out = str(text or "")
    for val in secret_values:
        s = (val or "").strip()
        if s and len(s) >= 4:
            out = out.replace(s, "[REDACTED_OAUTH_TOKEN]")
    out = re.sub(r"(Bearer\s+)[A-Za-z0-9._\-+/=]{8,}", r"\1[REDACTED_OAUTH_TOKEN]", out, flags=re.IGNORECASE)
    return out


def _normalize_key_material(raw: str) -> bytes:
    val = (raw or "").strip()
    if len(val) == 64 and re.fullmatch(r"[0-9a-fA-F]+", val):
        return bytes.fromhex(val)
    try:
        padded = val + "=" * (-len(val) % 4)
        decoded = base64.urlsafe_b64decode(padded.encode("ascii"))
        if len(decoded) == 32:
            return decoded
    except Exception:
        pass
    return hashlib.sha256(val.encode("utf-8")).digest()


def _resolve_master_key(key_file_path: Path) -> bytes:
    """
    Resolve 32-byte AES-256-GCM master key:
      1. GOLEM_VAULT_MASTER_KEY env var
      2. macOS Keychain (darwin) when running normally
      3. Persistent 0600 local keyfile adjacent to vault.db
    """
    env_key = (os.environ.get("GOLEM_VAULT_MASTER_KEY") or "").strip()
    if env_key:
        return _normalize_key_material(env_key)

    if key_file_path.exists():
        raw_txt = key_file_path.read_text(encoding="utf-8").strip()
        if raw_txt:
            return _normalize_key_material(raw_txt)

    if sys.platform == "darwin" and os.environ.get("GOLEM_DISABLE_KEYCHAIN") != "1":
        try:
            proc = subprocess.run(
                ["security", "find-generic-password", "-a", _KEYCHAIN_ACCOUNT, "-s", _KEYCHAIN_SERVICE, "-w"],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                return _normalize_key_material(proc.stdout.strip())
        except Exception:
            pass

    key_bytes = secrets.token_bytes(32)
    b64_key = base64.urlsafe_b64encode(key_bytes).decode("ascii")
    if sys.platform == "darwin" and os.environ.get("GOLEM_DISABLE_KEYCHAIN") != "1":
        try:
            proc = subprocess.run(
                [
                    "security",
                    "add-generic-password",
                    "-U",
                    "-a",
                    _KEYCHAIN_ACCOUNT,
                    "-s",
                    _KEYCHAIN_SERVICE,
                    "-w",
                    b64_key,
                ],
                capture_output=True,
                text=True,
                timeout=3,
            )
            if proc.returncode == 0:
                return key_bytes
        except Exception:
            pass

    key_file_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        os.chmod(key_file_path.parent, 0o700)
    except OSError:
        pass
    fd = os.open(str(key_file_path), os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        fh.write(b64_key)
    try:
        os.chmod(key_file_path, 0o600)
    except OSError:
        pass
    return key_bytes


def get_default_vault_db_path() -> Path:
    override = (os.environ.get("GOLEM_VAULT_DB_PATH") or "").strip()
    if override:
        return Path(override).expanduser().resolve()
    state_dir = (os.environ.get("GOLEM_STATE_DIR") or DEFAULT_STATE_DIR).strip() or DEFAULT_STATE_DIR
    return Path(state_dir).expanduser().resolve() / "vault.db"


async def _default_http_post(
    url: str,
    *,
    data: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout_seconds: float = 20.0,
) -> Tuple[int, Dict[str, Any], str]:
    import aiohttp

    timeout = aiohttp.ClientTimeout(total=timeout_seconds)
    req_headers = {"Accept": "application/json", **(headers or {})}
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.post(url, data=data, headers=req_headers) as resp:
            raw_text = await resp.text()
            try:
                parsed = json.loads(raw_text) if raw_text else {}
            except Exception:
                parsed = {}
            return resp.status, (parsed if isinstance(parsed, dict) else {}), raw_text


class OAuthVault:
    """
    AES-256-GCM encrypted SQLite WAL token store + per-(principal_id, provider_id)
    refresh mutex + single-use S256 PKCE mobile onboarding manager.
    """

    def __init__(
        self,
        db_path: Optional[Path] = None,
        master_key: Optional[bytes] = None,
        providers: Optional[Dict[str, OAuthProviderSpec]] = None,
    ) -> None:
        self.db_path = Path(db_path) if db_path else get_default_vault_db_path()
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.db_path.parent, 0o700)
        except OSError:
            pass

        if master_key is not None:
            if len(master_key) != 32:
                raise ValueError("AES-256-GCM master_key must be exactly 32 bytes")
            self._master_key = master_key
        else:
            self._master_key = _resolve_master_key(self.db_path.parent / ".vault_key")

        self._aesgcm = AESGCM(self._master_key)
        self._providers: Dict[str, OAuthProviderSpec] = dict(DEFAULT_OAUTH_PROVIDERS)
        if providers:
            self._providers.update(providers)
        self._refresh_locks: Dict[Tuple[str, str], asyncio.Lock] = {}
        self._init_db()

    def register_provider(self, spec: OAuthProviderSpec) -> None:
        self._providers[spec.provider_id.strip().lower()] = spec

    def get_provider(self, provider_id: str) -> Optional[OAuthProviderSpec]:
        return self._providers.get((provider_id or "").strip().lower())

    def list_providers(self) -> List[OAuthProviderSpec]:
        return list(self._providers.values())

    @contextmanager
    def _get_connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.db_path), timeout=15.0)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _ensure_permissions(self) -> None:
        try:
            os.chmod(self.db_path.parent, 0o700)
            if self.db_path.exists():
                os.chmod(self.db_path, 0o600)
            for suffix in ("-wal", "-shm"):
                side = Path(f"{self.db_path}{suffix}")
                if side.exists():
                    os.chmod(side, 0o600)
        except OSError:
            pass

    def _init_db(self) -> None:
        with self._get_connection() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS oauth_tokens (
                    principal_id TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    ciphertext BLOB NOT NULL,
                    nonce BLOB NOT NULL,
                    expires_at REAL,
                    scopes TEXT,
                    updated_at REAL NOT NULL,
                    PRIMARY KEY (principal_id, provider_id)
                );

                CREATE TABLE IF NOT EXISTS pkce_connect_sessions (
                    connect_token TEXT PRIMARY KEY,
                    state TEXT UNIQUE NOT NULL,
                    principal_id TEXT NOT NULL,
                    provider_id TEXT NOT NULL,
                    code_verifier_ct BLOB NOT NULL,
                    code_verifier_nonce BLOB NOT NULL,
                    redirect_uri TEXT NOT NULL,
                    expires_at REAL NOT NULL,
                    consumed INTEGER NOT NULL DEFAULT 0,
                    created_at REAL NOT NULL
                );
                """
            )
        self._ensure_permissions()

    def _encrypt(self, plaintext_bytes: bytes, aad: bytes) -> Tuple[bytes, bytes]:
        nonce = os.urandom(12)
        ct = self._aesgcm.encrypt(nonce, plaintext_bytes, aad)
        return ct, nonce

    def _decrypt(self, ciphertext: bytes, nonce: bytes, aad: bytes) -> bytes:
        return self._aesgcm.decrypt(nonce, ciphertext, aad)

    @staticmethod
    def _norm_principal(principal_id: Optional[str]) -> str:
        return (principal_id or "default").strip().lower() or "default"

    @staticmethod
    def _norm_provider(provider_id: str) -> str:
        return (provider_id or "").strip().lower()

    def _resolve_client_credentials(self, spec: OAuthProviderSpec) -> Tuple[str, str]:
        cid = (os.environ.get(spec.client_id_env) or "").strip()
        csec = (os.environ.get(spec.client_secret_env) or "").strip() if spec.client_secret_env else ""
        if (not cid or not csec) and spec.default_client_secret_file:
            sec_path = Path(spec.default_client_secret_file).expanduser()
            if sec_path.is_file():
                try:
                    raw = json.loads(sec_path.read_text(encoding="utf-8"))
                    cfg = raw.get("installed") or raw.get("web") or raw
                    cid = cid or str(cfg.get("client_id") or "").strip()
                    csec = csec or str(cfg.get("client_secret") or "").strip()
                except Exception:
                    pass
        if not cid and spec.provider_id == "spotify":
            for cand in ("~/.golem/spotify_config.json", "~/.spotify_golem.json"):
                legacy_sp = Path(cand).expanduser()
                if legacy_sp.is_file():
                    try:
                        cfg = json.loads(legacy_sp.read_text(encoding="utf-8"))
                        cid = cid or str(cfg.get("client_id") or "").strip()
                        csec = csec or str(cfg.get("client_secret") or "").strip()
                        if cid:
                            break
                    except Exception:
                        pass
        return cid, csec

    def store_tokens(
        self,
        principal_id: str,
        provider_id: str,
        *,
        access_token: str,
        refresh_token: Optional[str] = None,
        expires_at: Optional[float] = None,
        expires_in: Optional[int] = None,
        scopes: Optional[Iterable[str]] = None,
        extra: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """Encrypt and persist tokens for (principal_id, provider_id). Never returns raw tokens."""
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        if not prov:
            raise VaultError("provider_id is required", status_code=400, reason="missing_provider")

        now = time.time()
        eff_expires_at = expires_at
        if eff_expires_at is None and expires_in is not None:
            eff_expires_at = now + float(expires_in)

        existing = self.get_token_record(pid, prov)
        eff_refresh = refresh_token if refresh_token is not None else (existing or {}).get("refresh_token")
        scopes_list = [str(s).strip() for s in (scopes or (existing or {}).get("scopes") or []) if str(s).strip()]

        payload = {
            "access_token": access_token,
            "refresh_token": eff_refresh,
            "expires_at": eff_expires_at,
            "scopes": scopes_list,
            "extra": dict(extra or (existing or {}).get("extra") or {}),
            "updated_at": now,
        }
        aad = f"{pid}:{prov}".encode("utf-8")
        ct, nonce = self._encrypt(json.dumps(payload).encode("utf-8"), aad)

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO oauth_tokens (principal_id, provider_id, ciphertext, nonce, expires_at, scopes, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(principal_id, provider_id) DO UPDATE SET
                    ciphertext=excluded.ciphertext,
                    nonce=excluded.nonce,
                    expires_at=excluded.expires_at,
                    scopes=excluded.scopes,
                    updated_at=excluded.updated_at;
                """,
                (pid, prov, ct, nonce, eff_expires_at, " ".join(scopes_list), now),
            )
        self._ensure_permissions()

        return {
            "principal_id": pid,
            "provider_id": prov,
            "expires_at": eff_expires_at,
            "scopes": scopes_list,
            "has_refresh_token": bool(eff_refresh),
            "updated_at": now,
        }

    def get_token_record(self, principal_id: str, provider_id: str) -> Optional[Dict[str, Any]]:
        """Decrypt and return internal token dictionary for trusted runtime/transport callers."""
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT ciphertext, nonce FROM oauth_tokens WHERE principal_id = ? AND provider_id = ?;",
                (pid, prov),
            ).fetchone()
        if row is None:
            return None
        aad = f"{pid}:{prov}".encode("utf-8")
        plaintext = self._decrypt(bytes(row["ciphertext"]), bytes(row["nonce"]), aad)
        data = json.loads(plaintext.decode("utf-8"))
        return data if isinstance(data, dict) else None

    def get_token_status(self, principal_id: str, provider_id: str) -> Dict[str, Any]:
        """Return non-secret connection status for (principal_id, provider_id)."""
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT expires_at, scopes, updated_at FROM oauth_tokens WHERE principal_id = ? AND provider_id = ?;",
                (pid, prov),
            ).fetchone()
        if row is None:
            return {
                "connected": False,
                "principal_id": pid,
                "provider_id": prov,
            }
        exp = float(row["expires_at"]) if row["expires_at"] is not None else None
        return {
            "connected": True,
            "principal_id": pid,
            "provider_id": prov,
            "expires_at": exp,
            "expired": (exp is not None and exp <= time.time()),
            "scopes": [s for s in str(row["scopes"] or "").split() if s],
            "updated_at": float(row["updated_at"]),
        }

    def delete_tokens(self, principal_id: str, provider_id: str) -> bool:
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        with self._get_connection() as conn:
            cur = conn.execute(
                "DELETE FROM oauth_tokens WHERE principal_id = ? AND provider_id = ?;",
                (pid, prov),
            )
            return cur.rowcount > 0

    def _get_refresh_lock(self, principal_id: str, provider_id: str) -> asyncio.Lock:
        key = (self._norm_principal(principal_id), self._norm_provider(provider_id))
        lock = self._refresh_locks.get(key)
        if lock is None:
            lock = asyncio.Lock()
            self._refresh_locks[key] = lock
        return lock

    async def get_valid_access_token(
        self,
        principal_id: str,
        provider_id: str,
        *,
        http_post: Optional[Callable[..., Any]] = None,
        leeway_seconds: float = 60.0,
    ) -> str:
        """
        Return a valid access token for (principal_id, provider_id).
        Serializes refreshes behind a per-(principal_id, provider_id) asyncio.Lock with
        double-checked locking so single-active-token providers never hit concurrent revocation races.
        """
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        now = time.time()

        rec = self.get_token_record(pid, prov)
        if rec and rec.get("access_token"):
            exp = rec.get("expires_at")
            if exp is None or float(exp) > now + leeway_seconds:
                return str(rec["access_token"])

        lock = self._get_refresh_lock(pid, prov)
        async with lock:
            # Double-check after acquiring lock: another coroutine may have just rotated it
            rec = self.get_token_record(pid, prov)
            if rec is None:
                raise VaultError(
                    f"No OAuth credentials stored for principal='{pid}' provider='{prov}'",
                    status_code=404,
                    reason="not_connected",
                )
            now = time.time()
            exp = rec.get("expires_at")
            if rec.get("access_token") and (exp is None or float(exp) > now + leeway_seconds):
                return str(rec["access_token"])

            refresh_token = rec.get("refresh_token")
            if not refresh_token:
                raise VaultError(
                    f"OAuth token expired and no refresh_token is stored for principal='{pid}' provider='{prov}'",
                    status_code=401,
                    reason="missing_refresh_token",
                )

            spec = self.get_provider(prov)
            if spec is None:
                raise VaultError(f"Unknown OAuth provider '{prov}'", status_code=400, reason="unknown_provider")

            client_id, client_secret = self._resolve_client_credentials(spec)
            form: Dict[str, str] = {
                "grant_type": "refresh_token",
                "refresh_token": str(refresh_token),
            }
            if client_id:
                form["client_id"] = client_id
            if client_secret:
                form["client_secret"] = client_secret

            poster = http_post or _default_http_post
            post_res = poster(spec.token_url, data=form)
            status, body, raw_text = await post_res if inspect.isawaitable(post_res) else post_res

            if int(status) != 200 or not isinstance(body, dict) or not body.get("access_token"):
                safe_msg = redact_secrets(
                    f"Token refresh failed for provider='{prov}' principal='{pid}' (HTTP {status}): {raw_text[:200]}",
                    [str(refresh_token), str(rec.get("access_token") or ""), client_secret],
                )
                raise VaultError(safe_msg, status_code=int(status) or 502, reason="refresh_failed")

            new_access = str(body["access_token"])
            new_refresh = str(body["refresh_token"]) if body.get("refresh_token") else str(refresh_token)
            expires_in = body.get("expires_in")
            new_exp = time.time() + float(expires_in) if expires_in is not None else (time.time() + 3600.0)
            raw_scope = body.get("scope")
            scopes = str(raw_scope).split() if raw_scope else rec.get("scopes")

            self.store_tokens(
                pid,
                prov,
                access_token=new_access,
                refresh_token=new_refresh,
                expires_at=new_exp,
                scopes=scopes,
            )
            return new_access

    # ------------------------------------------------------------------
    # Single-use S256 PKCE Mobile Connect Cards (:8765 WebUI)
    # ------------------------------------------------------------------

    @staticmethod
    def _default_public_base_url() -> str:
        url = (
            os.environ.get("GOLEM_WEBUI_PUBLIC_URL")
            or os.environ.get("GOLEM_WEBUI_URL")
            or f"http://127.0.0.1:{os.environ.get('GOLEM_WEBUI_PORT', '8765')}"
        )
        return url.rstrip("/")

    def create_connect_session(
        self,
        principal_id: str,
        provider_id: str,
        *,
        base_url: Optional[str] = None,
        redirect_uri: Optional[str] = None,
        ttl_seconds: float = 600.0,
    ) -> Dict[str, Any]:
        """Create a short-lived, single-use S256 PKCE onboarding session."""
        pid = self._norm_principal(principal_id)
        prov = self._norm_provider(provider_id)
        spec = self.get_provider(prov)
        if spec is None:
            raise VaultError(f"Unknown OAuth provider '{prov}'", status_code=400, reason="unknown_provider")

        now = time.time()
        connect_token = secrets.token_urlsafe(32)
        state = secrets.token_urlsafe(24)
        code_verifier = secrets.token_urlsafe(64)
        eff_base = (base_url or self._default_public_base_url()).rstrip("/")
        eff_redirect = (redirect_uri or f"{eff_base}/oauth/callback/{prov}").strip()
        expires_at = now + float(ttl_seconds)

        aad = f"{pid}:{prov}:pkce:{state}".encode("utf-8")
        ct, nonce = self._encrypt(code_verifier.encode("utf-8"), aad)

        with self._get_connection() as conn:
            conn.execute(
                """
                INSERT INTO pkce_connect_sessions (
                    connect_token, state, principal_id, provider_id,
                    code_verifier_ct, code_verifier_nonce, redirect_uri,
                    expires_at, consumed, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?);
                """,
                (connect_token, state, pid, prov, ct, nonce, eff_redirect, expires_at, now),
            )
        self._ensure_permissions()

        return {
            "connect_url": f"{eff_base}/oauth/connect/{connect_token}",
            "connect_token": connect_token,
            "provider_id": prov,
            "provider_name": spec.display_name,
            "principal_id": pid,
            "scopes": list(spec.scopes),
            "redirect_uri": eff_redirect,
            "expires_at": expires_at,
        }

    def inspect_connect_session(self, connect_token: str) -> Tuple[str, Optional[Dict[str, Any]]]:
        """Validate a connect_token without returning secrets. Returns (status_tag, sanitized_meta)."""
        tok = (connect_token or "").strip()
        if not tok:
            return "not_found", None
        with self._get_connection() as conn:
            row = conn.execute(
                """
                SELECT principal_id, provider_id, redirect_uri, expires_at, consumed, created_at
                FROM pkce_connect_sessions
                WHERE connect_token = ?;
                """,
                (tok,),
            ).fetchone()
        if row is None:
            return "not_found", None
        if int(row["consumed"] or 0) != 0:
            return "consumed", None
        if float(row["expires_at"]) <= time.time():
            return "expired", None

        prov = str(row["provider_id"])
        spec = self.get_provider(prov)
        return "ok", {
            "principal_id": str(row["principal_id"]),
            "provider_id": prov,
            "provider_name": spec.display_name if spec else prov,
            "scopes": list(spec.scopes) if spec else [],
            "redirect_uri": str(row["redirect_uri"]),
            "expires_at": float(row["expires_at"]),
        }

    def build_authorize_redirect(self, connect_token: str) -> str:
        """Build provider OAuth2 authorization URL with S256 PKCE code_challenge."""
        tok = (connect_token or "").strip()
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM pkce_connect_sessions WHERE connect_token = ?;",
                (tok,),
            ).fetchone()
        if row is None:
            raise VaultError("Connect session not found", status_code=404, reason="not_found")
        if int(row["consumed"] or 0) != 0:
            raise VaultError("Connect link already used", status_code=410, reason="consumed")
        if float(row["expires_at"]) <= time.time():
            raise VaultError("Connect link expired", status_code=410, reason="expired")

        pid = str(row["principal_id"])
        prov = str(row["provider_id"])
        state = str(row["state"])
        spec = self.get_provider(prov)
        if spec is None:
            raise VaultError(f"Unknown OAuth provider '{prov}'", status_code=400, reason="unknown_provider")

        aad = f"{pid}:{prov}:pkce:{state}".encode("utf-8")
        verifier = self._decrypt(
            bytes(row["code_verifier_ct"]),
            bytes(row["code_verifier_nonce"]),
            aad,
        ).decode("utf-8")

        digest = hashlib.sha256(verifier.encode("ascii")).digest()
        code_challenge = base64.urlsafe_b64encode(digest).rstrip(b"=").decode("ascii")

        client_id, _ = self._resolve_client_credentials(spec)
        if not client_id:
            client_id = (os.environ.get(f"{prov.upper()}_CLIENT_ID") or f"golem-{prov}-client").strip()

        params: Dict[str, str] = {
            "response_type": "code",
            "client_id": client_id,
            "redirect_uri": str(row["redirect_uri"]),
            "state": state,
            "scope": " ".join(spec.scopes),
        }
        if spec.pkce:
            params["code_challenge"] = code_challenge
            params["code_challenge_method"] = "S256"
        params.update(spec.extra_auth_params)

        sep = "&" if "?" in spec.auth_url else "?"
        return f"{spec.auth_url}{sep}{urllib.parse.urlencode(params)}"

    async def complete_callback(
        self,
        provider_id: str,
        *,
        state: str,
        code: str,
        http_post: Optional[Callable[..., Any]] = None,
    ) -> Dict[str, Any]:
        """
        Atomically consume a single-use PKCE session and exchange auth code for tokens.
        Rejects replayed or expired states cleanly. Never returns raw token strings.
        """
        prov = self._norm_provider(provider_id)
        st = (state or "").strip()
        auth_code = (code or "").strip()
        if not st or not auth_code:
            raise VaultError("Missing OAuth state or code parameter", status_code=400, reason="missing_params")

        now = time.time()
        with self._get_connection() as conn:
            row = conn.execute(
                "SELECT * FROM pkce_connect_sessions WHERE state = ? AND provider_id = ?;",
                (st, prov),
            ).fetchone()
            if row is None:
                raise VaultError("Invalid or unknown OAuth state", status_code=404, reason="not_found")
            if int(row["consumed"] or 0) != 0:
                raise VaultError("OAuth connect session has already been consumed", status_code=410, reason="consumed")
            if float(row["expires_at"]) <= now:
                raise VaultError("OAuth connect session has expired", status_code=410, reason="expired")
            cur = conn.execute(
                "UPDATE pkce_connect_sessions SET consumed = 1 WHERE state = ? AND consumed = 0;",
                (st,),
            )
            if cur.rowcount != 1:
                raise VaultError("OAuth connect session already consumed", status_code=410, reason="consumed")

        pid = str(row["principal_id"])
        spec = self.get_provider(prov)
        if spec is None:
            raise VaultError(f"Unknown OAuth provider '{prov}'", status_code=400, reason="unknown_provider")

        aad = f"{pid}:{prov}:pkce:{st}".encode("utf-8")
        verifier = self._decrypt(
            bytes(row["code_verifier_ct"]),
            bytes(row["code_verifier_nonce"]),
            aad,
        ).decode("utf-8")

        client_id, client_secret = self._resolve_client_credentials(spec)
        form: Dict[str, str] = {
            "grant_type": "authorization_code",
            "code": auth_code,
            "redirect_uri": str(row["redirect_uri"]),
            "code_verifier": verifier,
        }
        if client_id:
            form["client_id"] = client_id
        if client_secret:
            form["client_secret"] = client_secret

        poster = http_post or _default_http_post
        post_res = poster(spec.token_url, data=form)
        status, body, raw_text = await post_res if inspect.isawaitable(post_res) else post_res

        if int(status) != 200 or not isinstance(body, dict) or not body.get("access_token"):
            safe_msg = redact_secrets(
                f"OAuth code exchange failed for '{prov}' (HTTP {status}): {raw_text[:200]}",
                [client_secret, verifier, auth_code],
            )
            raise VaultError(safe_msg, status_code=int(status) or 502, reason="exchange_failed")

        access_tok = str(body["access_token"])
        refresh_tok = str(body["refresh_token"]) if body.get("refresh_token") else None
        expires_in = body.get("expires_in")
        exp_ts = time.time() + float(expires_in) if expires_in is not None else (time.time() + 3600.0)
        raw_scope = body.get("scope")
        scopes = str(raw_scope).split() if raw_scope else list(spec.scopes)

        stored_meta = self.store_tokens(
            pid,
            prov,
            access_token=access_tok,
            refresh_token=refresh_tok,
            expires_at=exp_ts,
            scopes=scopes,
        )
        return {
            "ok": True,
            "principal_id": stored_meta["principal_id"],
            "provider_id": stored_meta["provider_id"],
            "provider_name": spec.display_name,
            "scopes": stored_meta["scopes"],
            "expires_at": stored_meta["expires_at"],
            "has_refresh_token": stored_meta["has_refresh_token"],
        }


class VaultAuthenticatedClient:
    """
    Credential-injecting HTTP client wrapper for Hands and scripts.
    Injects Authorization: Bearer <token> at call time without exposing tokens in logs or exceptions.
    """

    def __init__(self, vault: Optional[OAuthVault] = None) -> None:
        self.vault = vault or get_default_oauth_vault()

    async def request(
        self,
        principal_id: str,
        provider_id: str,
        method: str,
        url: str,
        *,
        headers: Optional[Dict[str, str]] = None,
        json_body: Optional[Any] = None,
        data: Optional[Any] = None,
        params: Optional[Dict[str, Any]] = None,
        timeout_seconds: float = 30.0,
        http_request: Optional[Callable[..., Any]] = None,
        http_post: Optional[Callable[..., Any]] = None,
    ) -> Dict[str, Any]:
        import aiohttp

        token = await self.vault.get_valid_access_token(
            principal_id,
            provider_id,
            http_post=http_post,
        )
        req_headers = dict(headers or {})
        req_headers["Authorization"] = f"Bearer {token}"

        try:
            if http_request is not None:
                res = http_request(
                    method=method.upper(),
                    url=url,
                    headers=req_headers,
                    json=json_body,
                    data=data,
                    params=params,
                )
                status, body_text, parsed = await res if inspect.isawaitable(res) else res
                return {"status": int(status), "text": str(body_text or ""), "json": parsed}

            timeout = aiohttp.ClientTimeout(total=timeout_seconds)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.request(
                    method.upper(),
                    url,
                    headers=req_headers,
                    json=json_body,
                    data=data,
                    params=params,
                ) as resp:
                    body_text = await resp.text()
                    try:
                        parsed = json.loads(body_text) if body_text else None
                    except Exception:
                        parsed = None
                    return {"status": resp.status, "text": body_text, "json": parsed}
        except Exception as exc:
            safe_err = redact_secrets(str(exc), [token])
            raise RuntimeError(f"VaultAuthenticatedClient error ({provider_id}): {safe_err}") from None


_DEFAULT_OAUTH_VAULT: Optional[OAuthVault] = None


def get_default_oauth_vault(db_path: Optional[Path] = None) -> OAuthVault:
    """Return process-wide singleton OAuthVault (or fresh instance when db_path overridden)."""
    global _DEFAULT_OAUTH_VAULT
    if db_path is not None:
        return OAuthVault(db_path=db_path)
    if _DEFAULT_OAUTH_VAULT is None:
        _DEFAULT_OAUTH_VAULT = OAuthVault()
    return _DEFAULT_OAUTH_VAULT
