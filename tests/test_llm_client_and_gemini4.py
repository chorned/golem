#!/usr/bin/env python3
"""
High-value behavioral tests for CHO-844 & CHO-847:
- Gemini 4 payload normalization & model suffix stripping
- Provider-agnostic OpenAI-compatible routing across Mouth, Eyes, and Nose
- Multi-provider token cost economics (Gemini 4, Flash-Lite, OpenAI, Claude, local $0)
- AntigravityDriver cross-pool quota failover (gemini-4-neon -> claude-sonnet-5-5-high)
- Config neutrality (no hardcoded model bans)
- Deterministic static Mouth prefix sizing for implicit caching
"""

import asyncio
import json
import os
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

ROOT_DIR = Path(__file__).resolve().parent.parent
if str(ROOT_DIR) not in sys.path:
    sys.path.insert(0, str(ROOT_DIR))

import tests  # noqa: F401 - ensures offline stubs activate outside .venv
import golem.config as config
import golem.drivers.antigravity as antigravity_mod
import golem.eyes as eyes_mod
import golem.ingress as ingress
import golem.llm_client as llm_client
import golem.mouth as mouth
import golem.nose as nose_mod
from golem.drivers.antigravity import AntigravityDriver, FinishEvent, StatusUpdateEvent


class _FakeHTTPResponse:
    def __init__(self, status: int, body: dict):
        self.status = status
        self._body = body

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    async def json(self):
        return self._body

    async def text(self):
        return json.dumps(self._body)


class _RecordingHTTPSession:
    def __init__(self, captured: list, response_factory):
        self._captured = captured
        self._response_factory = response_factory

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        return False

    def post(self, url, *, json=None, headers=None, **kwargs):
        self._captured.append({
            "url": url,
            "json": json,
            "headers": dict(headers or {}),
        })
        return self._response_factory(url, json, headers)


class TestLLMClientAndGemini4(unittest.TestCase):
    def setUp(self):
        self._saved_env = dict(os.environ)

    def tearDown(self):
        os.environ.clear()
        os.environ.update(self._saved_env)

    def test_gemini4_payload_sanitization_and_http_normalization(self):
        raw_payload = {
            "temperature": 0.8,
            "topP": 0.9,
            "contents": [{"role": "user", "parts": [{"text": "Status report?"}]}],
            "generationConfig": {
                "temperature": 0.7,
                "top_p": 0.95,
                "top_k": 40,
                "thinking_budget": 2048,
                "thinkingConfig": {"thinkingBudget": 1024, "thinkingLevel": "MINIMAL"},
            },
        }

        sanitized_xhigh = llm_client.sanitize_gemini_payload(
            raw_payload,
            model="gemini-4-hydrogen-xhigh",
            previous_interaction_id="int_abc123",
        )
        gen_cfg = sanitized_xhigh["generationConfig"]
        for forbidden in ("temperature", "top_p", "topP", "top_k", "topK", "thinking_budget", "thinkingBudget"):
            self.assertNotIn(forbidden, gen_cfg)
            self.assertNotIn(forbidden, sanitized_xhigh)
        self.assertEqual(gen_cfg["maxOutputTokens"], 65536)
        self.assertEqual(gen_cfg["thinkingConfig"], {"thinkingLevel": "xhigh"})
        self.assertEqual(sanitized_xhigh["previous_interaction_id"], "int_abc123")

        # Legacy minimal normalization + default efforts
        sanitized_min = llm_client.sanitize_gemini_payload(
            {"contents": []},
            model="gemini-4-neon",
            reasoning_effort="minimal",
        )
        self.assertEqual(sanitized_min["generationConfig"]["thinkingConfig"]["thinkingLevel"], "low")

        sanitized_neon = llm_client.sanitize_gemini_payload({"contents": []}, model="gemini-4-neon")
        self.assertEqual(sanitized_neon["generationConfig"]["thinkingConfig"]["thinkingLevel"], "high")

        # Non-Gemini-4 models preserve legacy generationConfig untouched
        flash_lite_payload = llm_client.sanitize_gemini_payload(
            raw_payload,
            model="gemini-3.5-flash-lite",
        )
        self.assertEqual(flash_lite_payload["generationConfig"]["temperature"], 0.7)
        self.assertEqual(flash_lite_payload["generationConfig"]["thinking_budget"], 2048)

        # End-to-end GeminiAdapter HTTP call strips -xhigh from URL & uses x-goog-api-key header
        captured = []

        def fake_client_session(*args, **kwargs):
            return _RecordingHTTPSession(
                captured,
                lambda url, body, headers: _FakeHTTPResponse(
                    200,
                    {"candidates": [{"content": {"parts": [{"text": "All clear."}]}}]},
                ),
            )

        with patch("aiohttp.ClientSession", side_effect=fake_client_session):
            res = asyncio.run(
                llm_client.GeminiAdapter().generate(
                    raw_payload,
                    model="gemini-4-hydrogen-xhigh",
                    api_key="test-gemini-key",
                    enable_fallbacks=False,
                )
            )

        self.assertEqual(len(captured), 1)
        self.assertEqual(
            captured[0]["url"],
            "https://generativelanguage.googleapis.com/v1beta/models/gemini-4-hydrogen:generateContent",
        )
        self.assertEqual(captured[0]["headers"].get("x-goog-api-key"), "test-gemini-key")
        self.assertEqual(captured[0]["json"]["generationConfig"]["maxOutputTokens"], 65536)
        self.assertEqual(
            captured[0]["json"]["generationConfig"]["thinkingConfig"]["thinkingLevel"],
            "xhigh",
        )
        self.assertEqual(res["candidates"][0]["content"]["parts"][0]["text"], "All clear.")

    def test_provider_agnostic_openai_routing_across_all_four_entry_points(self):
        os.environ["LLM_BASE_URL"] = "http://127.0.0.1:61721/v1"
        os.environ["LLM_API_KEY"] = "test-local-key"
        os.environ["MOUTH_MODEL"] = "gpt-4o"
        os.environ["EYES_MODEL"] = "ollama/qwen2.5"
        os.environ["NOSE_MODEL"] = "claude-sonnet"
        for var in (
            "MOUTH_REASONING_EFFORT",
            "EYES_REASONING_EFFORT",
            "NOSE_REASONING_EFFORT",
            "LLM_REASONING_EFFORT",
            "GEMINI_API_KEY",
            "FIRSTMATE_TEST_MODE",
            "GOLEM_TEST_MODE",
        ):
            os.environ.pop(var, None)

        captured = []

        def response_factory(url, body, headers):
            model_name = (body or {}).get("model", "")
            if model_name == "ollama/qwen2.5":
                content_str = json.dumps({"state": "RUNNING", "blocker_type": None, "blocker_url": None, "blocker_prompt": None, "summary": "Still building"})
            elif model_name == "claude-sonnet":
                content_str = json.dumps({"smells_off": False, "severity": "low", "category": "other", "summary": "Healthy", "affected_nodes": [], "recommended_action": ""})
            else:
                content_str = "Executive status: ready."
            return _FakeHTTPResponse(
                200,
                {
                    "choices": [{"message": {"role": "assistant", "content": content_str}, "finish_reason": "stop"}],
                    "usage": {
                        "prompt_tokens": 120,
                        "completion_tokens": 30,
                        "prompt_tokens_details": {"cached_tokens": 40},
                    },
                },
            )

        with patch("golem.config._get_file_env", return_value={}), patch(
            "aiohttp.ClientSession",
            side_effect=lambda *a, **kw: _RecordingHTTPSession(captured, response_factory),
        ):
            raw_res = asyncio.run(
                mouth.call_gemini_api(
                    {"contents": [{"role": "user", "parts": [{"text": "Ping"}]}]},
                )
            )
            mouth_reply = asyncio.run(
                mouth.generate_mouth_response(
                    "Give me a status summary",
                    status_info={"status": "idle"},
                )
            )
            eyes_res = asyncio.run(
                eyes_mod.EyesTaskObserver()._call_gemini_classification(
                    clean_buffer="cargo build --release",
                )
            )
            nose_res = asyncio.run(
                nose_mod.NoseSentinel()._call_gemini_evaluation(
                    error_logs=["Docker OK, 0 errors"],
                    deltas=[],
                )
            )

            # Verify reasoning_effort is included when explicitly configured
            os.environ["MOUTH_REASONING_EFFORT"] = "medium"
            asyncio.run(
                mouth.call_gemini_api(
                    {"contents": [{"role": "user", "parts": [{"text": "With effort"}]}]},
                )
            )

        self.assertGreaterEqual(len(captured), 5)
        for req in captured:
            self.assertEqual(req["url"], "http://127.0.0.1:61721/v1/chat/completions")
            self.assertEqual(req["headers"].get("Authorization"), "Bearer test-local-key")

        # First 4 calls had no reasoning_effort set -> must omit field so Ollama/strict endpoints don't reject
        for idx in range(4):
            self.assertNotIn("reasoning_effort", captured[idx]["json"])
        self.assertEqual(captured[-1]["json"].get("reasoning_effort"), "medium")

        # Models per organ
        self.assertEqual(captured[0]["json"]["model"], "gpt-4o")
        self.assertEqual(captured[1]["json"]["model"], "gpt-4o")
        self.assertEqual(captured[2]["json"]["model"], "ollama/qwen2.5")
        self.assertEqual(captured[3]["json"]["model"], "claude-sonnet")

        # OpenAI usage -> Gemini usageMetadata translation
        self.assertEqual(
            raw_res["usageMetadata"],
            {"promptTokenCount": 120, "candidatesTokenCount": 30, "cachedContentTokenCount": 40},
        )
        self.assertEqual(mouth_reply, "Executive status: ready.")
        self.assertEqual(eyes_res["state"], "RUNNING")
        self.assertFalse(nose_res.smells_off)

    def test_multi_provider_token_cost_economics(self):
        self.assertAlmostEqual(
            mouth.calculate_token_cost("gemini-4-hydrogen", prompt_tokens=1_000_000, candidates_tokens=1_000_000),
            9.00,
            places=6,
        )
        self.assertAlmostEqual(
            mouth.calculate_token_cost(
                "gemini-4-neon",
                prompt_tokens=1_000_000,
                candidates_tokens=1_000_000,
                cached_tokens=500_000,
            ),
            1.50 + 0.075 + 15.00,
            places=6,
        )
        self.assertAlmostEqual(
            mouth.calculate_token_cost("gemini-4-argon", prompt_tokens=1_000_000, candidates_tokens=1_000_000),
            24.00,
            places=6,
        )
        self.assertAlmostEqual(
            mouth.calculate_token_cost("gemini-3.5-flash-lite", prompt_tokens=1_000_000, candidates_tokens=1_000_000),
            0.375,
            places=6,
        )
        self.assertGreater(
            mouth.calculate_token_cost("gpt-4o", prompt_tokens=100_000, candidates_tokens=50_000),
            0.0,
        )
        self.assertGreater(
            mouth.calculate_token_cost("claude-sonnet", prompt_tokens=100_000, candidates_tokens=50_000),
            0.0,
        )
        self.assertEqual(
            mouth.calculate_token_cost("ollama/qwen2.5", prompt_tokens=500_000, candidates_tokens=100_000),
            0.0,
        )
        self.assertEqual(
            mouth.calculate_token_cost("totally-unknown-local-model", prompt_tokens=500_000, candidates_tokens=100_000),
            0.0,
        )

    def test_antigravity_cross_pool_quota_failover_preserves_conversation(self):
        os.environ["ANTIGRAVITY_MODEL"] = "gemini-4-neon"
        os.environ["ANTIGRAVITY_FALLBACK_MODELS"] = "claude-sonnet-5-5-high"

        antigravity_mod.clear_exhausted_models()
        driver = AntigravityDriver(
            cwd="/tmp",
            model="gemini-4-neon",
            fallback_models=["claude-sonnet-5-5-high"],
        )
        driver.conversation_id = "conv-preserve-99"
        seen_models_at_stream = []

        async def fake_stream_turn_impl(prompt: str):
            seen_models_at_stream.append((driver.model, driver.conversation_id))
            if len(seen_models_at_stream) == 1:
                yield FinishEvent(
                    response="",
                    status="ERROR",
                    error="HTTP 429 RESOURCE_EXHAUSTED: quota exceeded on gemini-4-neon",
                    conversation_id="conv-preserve-99",
                )
            else:
                yield FinishEvent(
                    response="Completed via Claude fallback.",
                    status="COMPLETED",
                    conversation_id="conv-preserve-99",
                )

        async def _noop_terminate():
            return None

        async def _collect():
            return [ev async for ev in driver.send_prompt("Run integration fix")]

        try:
            with patch.object(driver, "_stream_turn_impl", side_effect=fake_stream_turn_impl), patch.object(
                driver, "terminate_session", side_effect=_noop_terminate
            ):
                events = asyncio.run(_collect())
        finally:
            antigravity_mod.clear_exhausted_models()

        self.assertEqual(seen_models_at_stream[0], ("gemini-4-neon", "conv-preserve-99"))
        self.assertEqual(seen_models_at_stream[1], ("claude-sonnet-5-5-high", "conv-preserve-99"))
        self.assertEqual(driver.model, "claude-sonnet-5-5-high")
        self.assertEqual(driver.conversation_id, "conv-preserve-99")
        self.assertTrue(any(isinstance(ev, StatusUpdateEvent) and ev.status == "model_fallback" for ev in events))
        final_events = [ev for ev in events if isinstance(ev, FinishEvent)]
        self.assertEqual(len(final_events), 1)
        self.assertEqual(final_events[0].response, "Completed via Claude fallback.")
        self.assertEqual(driver.extra_args, ["--conversation", "conv-preserve-99"])

    def test_config_model_neutrality_without_hardcoded_bans(self):
        os.environ["ARCHITECT_MODEL"] = "gemini-4-argon"
        os.environ["ESCALATION_MODEL"] = "gemini-4-argon"
        os.environ["MOUTH_MODEL"] = "anthropic/claude-sonnet-5-5"

        self.assertEqual(config.get_architect_model(), "gemini-4-argon")
        self.assertEqual(config.get_escalation_model(), "gemini-4-argon")

        routed_default = ingress.route_mouth_turn_model("Hello, how is everything today?")
        self.assertEqual(routed_default, "anthropic/claude-sonnet-5-5")

        routed_explicit = ingress.route_mouth_turn_model("Deploy now", explicit_model="gemini-4-argon")
        self.assertEqual(routed_explicit, "gemini-4-argon")

    def test_static_mouth_prefix_determinism_and_token_estimate(self):
        sys_a = mouth.build_mouth_system_instruction()
        sys_b = mouth.build_mouth_system_instruction()
        tools_a = mouth.get_mouth_tools_declaration()
        tools_b = mouth.get_mouth_tools_declaration()

        self.assertEqual(sys_a, sys_b)
        self.assertEqual(
            json.dumps(tools_a, sort_keys=True),
            json.dumps(tools_b, sort_keys=True),
        )
        est_a = llm_client.estimate_static_prefix_tokens(sys_a, tools_a)
        est_b = llm_client.estimate_static_prefix_tokens(sys_b, tools_b)
        self.assertGreater(est_a, 0)
        self.assertEqual(est_a, est_b)


if __name__ == "__main__":
    unittest.main()
