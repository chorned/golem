#!/usr/bin/env python3
"""
High-value behavioral tests for CHO-849:
- AES-256-GCM encrypted SQLite WAL OAuth vault, 0600 permissions, & principal isolation
- Per-(principal_id, provider_id) asyncio.Lock refresh mutex with double-checked locking
- WebUI (:8765) single-use S256 PKCE mobile Connect Cards, callback exchange, & replay 410s
- VaultAuthenticatedClient bearer injection & secret redaction on errors
- Google Workspace & Spotify reference integration + legacy fallback
"""

import asyncio
import base64
import hashlib
import importlib.util
import json
import os
import sqlite3
import stat
import sys
import tempfile
import time
import urllib.parse
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401 - activates offline stubs outside .venv
import golem.vault as vault_mod
from golem.webui.server import WebUIServer


def _load_module_from_path(name: str, rel_path: str):
    path = ROOT_DIR / rel_path
    spec = importlib.util.spec_from_file_location(name, str(path))
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


class _FakeWebRequest:
    def __init__(self, match_info: dict = None, query: dict = None):
        self.match_info = dict(match_info or {})
        self.query = dict(query or {})


class _FakeTokenResponse:
    def __init__(self, status: int, body: dict):
        self.status = status
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def text(self):
        return json.dumps(self._body)


class _RecordingTokenSession:
    def __init__(self, captured: list, response_body: dict):
        self._captured = captured
        self._response_body = response_body

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def post(self, url, *, data=None, headers=None, **kwargs):
        self._captured.append({"url": url, "data": dict(data or {}), "headers": dict(headers or {})})
        return _FakeTokenResponse(200, self._response_body)


class TestOAuthVaultAndPKCE(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)
        os.environ["GOLEM_DISABLE_KEYCHAIN"] = "1"
        os.environ.pop("GOLEM_VAULT_MASTER_KEY", None)
        os.environ.pop("GOLEM_PRINCIPAL_ID", None)
        vault_mod._DEFAULT_OAUTH_VAULT = None

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._saved_env)
        vault_mod._DEFAULT_OAUTH_VAULT = None

    def test_aes256_gcm_encryption_at_rest_file_perms_and_principal_isolation(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            state_dir = Path(tmpdir) / "state"
            db_path = state_dir / "vault.db"
            vault = vault_mod.OAuthVault(db_path=db_path)

            secret_alpha_access = "alpha-access-secret-998877"
            secret_alpha_refresh = "alpha-refresh-secret-665544"
            secret_beta_access = "beta-access-secret-112233"

            meta_a = vault.store_tokens(
                "alpha",
                "spotify",
                access_token=secret_alpha_access,
                refresh_token=secret_alpha_refresh,
                expires_in=3600,
                scopes=["playlist-read-private"],
            )
            vault.store_tokens(
                "beta",
                "spotify",
                access_token=secret_beta_access,
                expires_in=3600,
            )

            # store_tokens never leaks raw tokens
            meta_json = json.dumps(meta_a)
            self.assertNotIn(secret_alpha_access, meta_json)
            self.assertNotIn(secret_alpha_refresh, meta_json)

            # Enforce 0700 state dir and 0600 vault.db + .vault_key permissions
            self.assertEqual(stat.S_IMODE(state_dir.stat().st_mode), 0o700)
            self.assertEqual(stat.S_IMODE(db_path.stat().st_mode), 0o600)
            key_file = state_dir / ".vault_key"
            self.assertTrue(key_file.is_file())
            self.assertEqual(stat.S_IMODE(key_file.stat().st_mode), 0o600)

            # Raw SQLite file (+ WAL if present) contains ZERO plaintext secrets
            for p in [db_path, Path(f"{db_path}-wal")]:
                if p.exists():
                    raw_bytes = p.read_bytes()
                    self.assertNotIn(secret_alpha_access.encode(), raw_bytes)
                    self.assertNotIn(secret_alpha_refresh.encode(), raw_bytes)
                    self.assertNotIn(secret_beta_access.encode(), raw_bytes)

            # Principal isolation & AAD integrity binding
            rec_a = vault.get_token_record("alpha", "spotify")
            rec_b = vault.get_token_record("beta", "spotify")
            self.assertEqual(rec_a["access_token"], secret_alpha_access)
            self.assertEqual(rec_b["access_token"], secret_beta_access)
            self.assertIsNone(vault.get_token_record("gamma", "spotify"))

            # Copying alpha's encrypted blob into beta's row fails AES-GCM AAD verification
            conn = sqlite3.connect(str(db_path))
            alpha_ct, alpha_nonce = conn.execute(
                "SELECT ciphertext, nonce FROM oauth_tokens WHERE principal_id='alpha' AND provider_id='spotify'"
            ).fetchone()
            conn.execute(
                "UPDATE oauth_tokens SET ciphertext=?, nonce=? WHERE principal_id='beta' AND provider_id='spotify'",
                (alpha_ct, alpha_nonce),
            )
            conn.commit()
            conn.close()
            with self.assertRaises(Exception):
                vault.get_token_record("beta", "spotify")

    def test_concurrent_refresh_mutex_executes_single_refresh(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            vault = vault_mod.OAuthVault(db_path=Path(tmpdir) / "vault.db")
            vault.store_tokens(
                "alpha",
                "spotify",
                access_token="expired-access-token",
                refresh_token="single-use-refresh-001",
                expires_at=time.time() - 60.0,
            )

            refresh_calls = []

            async def slow_refresh_post(url, *, data=None, headers=None):
                refresh_calls.append({"url": url, "data": dict(data or {})})
                await asyncio.sleep(0.03)
                return (
                    200,
                    {
                        "access_token": "fresh-rotated-access-777",
                        "refresh_token": "fresh-rotated-refresh-888",
                        "expires_in": 3600,
                    },
                    "{}",
                )

            async def _hammer():
                return await asyncio.gather(
                    *(
                        vault.get_valid_access_token("alpha", "spotify", http_post=slow_refresh_post)
                        for _ in range(8)
                    )
                )

            results = asyncio.run(_hammer())
            self.assertEqual(len(refresh_calls), 1)
            self.assertEqual(refresh_calls[0]["data"]["refresh_token"], "single-use-refresh-001")
            self.assertEqual(results, ["fresh-rotated-access-777"] * 8)
            self.assertEqual(
                vault.get_token_record("alpha", "spotify")["refresh_token"],
                "fresh-rotated-refresh-888",
            )

    def test_webui_pkce_connect_card_callback_and_replay_protection(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            vault = vault_mod.OAuthVault(db_path=Path(tmpdir) / "vault.db")
            os.environ["SPOTIFY_CLIENT_ID"] = "sp-client-id-123"
            os.environ["SPOTIFY_CLIENT_SECRET"] = "sp-client-sec-456"

            server = WebUIServer(host="127.0.0.1", port=8765)
            server.oauth_vault = vault
            raw_routes = (
                server.app.router.routes()
                if callable(server.app.router.routes)
                else server.app.router.routes
            )
            routes = {
                (r.method, r.resource.canonical) if hasattr(r, "resource") else (r[0], r[1])
                for r in raw_routes
            }
            self.assertIn(("GET", "/oauth/connect/{token}"), routes)
            self.assertIn(("GET", "/oauth/callback/{provider}"), routes)

            sess = vault.create_connect_session("alpha", "spotify", base_url="http://127.0.0.1:8765")
            self.assertNotIn("code_verifier", json.dumps(sess))
            connect_token = sess["connect_token"]

            # Unknown token returns 404
            resp_404 = asyncio.run(server.handle_oauth_connect(_FakeWebRequest({"token": "nonexistent-tok"})))
            self.assertEqual(resp_404.status, 404)

            # Connect card renders dark-mode HTML with Continue button
            card_resp = asyncio.run(server.handle_oauth_connect(_FakeWebRequest({"token": connect_token})))
            self.assertEqual(card_resp.status, 200)
            self.assertIn("Connect Spotify", card_resp.text)
            self.assertIn(f"/oauth/connect/{connect_token}?go=1", card_resp.text)

            # ?go=1 returns 302 redirect with S256 PKCE code_challenge
            redir_resp = asyncio.run(
                server.handle_oauth_connect(_FakeWebRequest({"token": connect_token}, {"go": "1"}))
            )
            self.assertEqual(redir_resp.status, 302)
            location = redir_resp.headers["Location"]
            parsed = urllib.parse.urlparse(location)
            qs = urllib.parse.parse_qs(parsed.query)
            self.assertEqual(qs["code_challenge_method"], ["S256"])
            challenge = qs["code_challenge"][0]
            state = qs["state"][0]

            # Complete callback with mocked OAuth token endpoint
            captured_exchanges = []
            tok_resp_body = {
                "access_token": "pkce-final-access-secret-55",
                "refresh_token": "pkce-final-refresh-secret-66",
                "expires_in": 3600,
                "scope": "playlist-modify-private",
            }
            with patch(
                "aiohttp.ClientSession",
                side_effect=lambda *a, **kw: _RecordingTokenSession(captured_exchanges, tok_resp_body),
            ):
                cb_resp = asyncio.run(
                    server.handle_oauth_callback(
                        _FakeWebRequest({"provider": "spotify"}, {"state": state, "code": "auth-code-xyz"})
                    )
                )

            self.assertEqual(cb_resp.status, 200)
            self.assertIn("Connected to Spotify", cb_resp.text)
            self.assertNotIn("pkce-final-access-secret-55", cb_resp.text)
            self.assertNotIn("pkce-final-refresh-secret-66", cb_resp.text)

            # Verify code_verifier matches S256 challenge sent in Step 2
            self.assertEqual(len(captured_exchanges), 1)
            sent_verifier = captured_exchanges[0]["data"]["code_verifier"]
            expected_chal = (
                base64.urlsafe_b64encode(hashlib.sha256(sent_verifier.encode("ascii")).digest())
                .rstrip(b"=")
                .decode("ascii")
            )
            self.assertEqual(challenge, expected_chal)

            # Token is encrypted & retrievable for alpha
            self.assertEqual(vault.get_token_record("alpha", "spotify")["access_token"], "pkce-final-access-secret-55")

            # Replaying either the connect card OR callback state returns HTTP 410 Gone
            replay_card = asyncio.run(server.handle_oauth_connect(_FakeWebRequest({"token": connect_token})))
            replay_cb = asyncio.run(
                server.handle_oauth_callback(
                    _FakeWebRequest({"provider": "spotify"}, {"state": state, "code": "auth-code-xyz"})
                )
            )
            self.assertEqual(replay_card.status, 410)
            self.assertEqual(replay_cb.status, 410)

    def test_vault_authenticated_client_injection_and_secret_redaction(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            vault = vault_mod.OAuthVault(db_path=Path(tmpdir) / "vault.db")
            bearer = "figma-secret-bearer-token-4433"
            vault.store_tokens("alpha", "figma", access_token=bearer, expires_in=3600)
            client = vault_mod.VaultAuthenticatedClient(vault=vault)

            captured_req = {}

            async def fake_http_req(*, method, url, headers, **kwargs):
                captured_req.update({"method": method, "url": url, "headers": headers})
                return (200, json.dumps({"handle": "alpha"}), {"handle": "alpha"})

            res = asyncio.run(client.request("alpha", "figma", "GET", "https://api.figma.com/v1/me", http_request=fake_http_req))
            self.assertEqual(res["status"], 200)
            self.assertEqual(captured_req["headers"]["Authorization"], f"Bearer {bearer}")

            async def failing_http_req(*, method, url, headers, **kwargs):
                raise RuntimeError(f"Upstream rejected Authorization: Bearer {bearer} ({bearer})")

            with self.assertRaises(RuntimeError) as ctx:
                asyncio.run(client.request("alpha", "figma", "GET", "https://api.figma.com/v1/me", http_request=failing_http_req))
            self.assertNotIn(bearer, str(ctx.exception))
            self.assertIn("[REDACTED_OAUTH_TOKEN]", str(ctx.exception))

    def test_google_workspace_and_spotify_vault_integration_and_legacy_fallback(self):
        gw_script = ROOT_DIR / "skills/google-workspace/scripts/google_api.py"
        sp_script = ROOT_DIR / "skills/spotify-playlist/scripts/spotify_playlist.py"
        if not gw_script.is_file() or not sp_script.is_file():
            self.skipTest("Local gitignored skills/ scripts not present in this checkout")

        with tempfile.TemporaryDirectory() as tmpdir:
            vault_db = Path(tmpdir) / "vault.db"
            os.environ["GOLEM_VAULT_DB_PATH"] = str(vault_db)
            vault = vault_mod.get_default_oauth_vault()
            vault.store_tokens(
                "alpha",
                "google_workspace",
                access_token="gw-vault-access-101",
                refresh_token="gw-vault-refresh-202",
                expires_in=3600,
                scopes=["https://www.googleapis.com/auth/gmail.readonly"],
            )
            vault.store_tokens(
                "alpha",
                "spotify",
                access_token="sp-vault-access-303",
                refresh_token="sp-vault-refresh-404",
                expires_in=3600,
            )

            gapi = _load_module_from_path("test_google_api_mod", "skills/google-workspace/scripts/google_api.py")
            sp_mod = _load_module_from_path("test_spotify_mod", "skills/spotify-playlist/scripts/spotify_playlist.py")

            # 1. With GOLEM_PRINCIPAL_ID unset -> Google falls back cleanly to legacy TOKEN_PATH
            os.environ.pop("GOLEM_PRINCIPAL_ID", None)
            self.assertIsNone(gapi._load_vault_token_dict())

            # 2. With GOLEM_PRINCIPAL_ID=alpha -> Google & Spotify load decrypted tokens from OAuthVault
            os.environ["GOLEM_PRINCIPAL_ID"] = "alpha"
            gw_loaded = gapi._load_vault_token_dict()
            self.assertIsNotNone(gw_loaded)
            self.assertEqual(gw_loaded["token"], "gw-vault-access-101")
            self.assertEqual(gw_loaded["refresh_token"], "gw-vault-refresh-202")

            sp_client = sp_mod.SpotifyClient({"client_id": "cid", "client_secret": "csec", "refresh_token": "legacy-ref"})
            tok, err = sp_client.get_user_token()
            self.assertIsNone(err)
            self.assertEqual(tok, "sp-vault-access-303")


if __name__ == "__main__":
    unittest.main()
