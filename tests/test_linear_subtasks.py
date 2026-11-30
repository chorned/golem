import asyncio
import pytest
from unittest.mock import AsyncMock, patch, MagicMock
from golem.linear_bridge import LinearBridge, LinearBridgeError
from golem.mouth import (
    PLAN_TASK_WITH_SUBTASKS_DECLARATION,
    CHECK_LINEAR_TASK_STATUS_DECLARATION,
    APPROVE_LINEAR_TASK_DECLARATION,
    DISPATCH_TASK_TOOL_DECLARATION,
    MOUTH_TOOLS,
    BASE_SYSTEM_INSTRUCTION,
)
from golem.ingress import IngressGateway, _execute_backstage_task
from golem.runner import TaskHandle, RunnerExecutor


@pytest.fixture
def bridge():
    return LinearBridge(api_key="mock_key", project_slug="golem-brain-109337da0931")


@pytest.mark.asyncio
async def test_create_plan_with_subtasks(bridge):
    mock_states = {"in progress": "st-in-prog", "planned": "st-planned"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    parent_resp = {"issueCreate": {"issue": {"id": "p-1", "identifier": "CHO-100", "url": "http://p", "title": "Podcast"}}}
    child_resp_1 = {"issueCreate": {"issue": {"id": "c-1", "identifier": "CHO-101", "url": "http://c1", "title": "Ep 1"}}}
    child_resp_2 = {"issueCreate": {"issue": {"id": "c-2", "identifier": "CHO-102", "url": "http://c2", "title": "Ep 2"}}}

    with patch.object(bridge, "execute_query", AsyncMock(side_effect=[parent_resp, child_resp_1, child_resp_2])):
        res = await bridge.create_plan_with_subtasks(
            parent_title="Podcast",
            parent_description="Scope",
            subtasks=["Ep 1 outline", "Ep 2 outline"],
        )
        assert res["parent"]["identifier"] == "CHO-100"
        assert len(res["subtasks"]) == 2
        assert res["subtasks"][0]["identifier"] == "CHO-101"


@pytest.mark.asyncio
async def test_create_plan_with_subtasks_reuses_existing_parent_and_sets_assignee(bridge):
    mock_states = {"in progress": "st-in-prog", "planned": "st-planned"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states
    bridge._viewer_id_cache = "hermes-viewer-123"

    existing_issue_resp = {
        "issue": {
            "id": "p-existing",
            "identifier": "CHO-207",
            "url": "http://p/cho-207",
            "title": "Existing Deliverable",
            "description": "Original description",
        }
    }
    update_resp = {
        "issueUpdate": {
            "success": True,
            "issue": {
                "id": "p-existing",
                "identifier": "CHO-207",
                "url": "http://p/cho-207",
                "title": "Existing Deliverable",
            },
        }
    }
    child_resp_1 = {"issueCreate": {"issue": {"id": "c-1", "identifier": "CHO-208", "url": "http://c1", "title": "Milestone 1"}}}
    child_resp_2 = {"issueCreate": {"issue": {"id": "c-2", "identifier": "CHO-209", "url": "http://c2", "title": "Milestone 2"}}}

    mock_exec = AsyncMock(side_effect=[existing_issue_resp, update_resp, child_resp_1, child_resp_2])
    with patch.object(bridge, "execute_query", mock_exec):
        res = await bridge.create_plan_with_subtasks(
            parent_title="Existing Deliverable",
            parent_description="Updated scope with details",
            subtasks=["Subtask 1", "Subtask 2"],
            parent_key="CHO-207",
        )
        assert res["parent"]["identifier"] == "CHO-207"
        assert res["parent"]["id"] == "p-existing"
        assert len(res["subtasks"]) == 2
        assert res["subtasks"][0]["identifier"] == "CHO-208"

        assert mock_exec.call_count == 4
        call1 = mock_exec.call_args_list[0]
        assert "GetExistingParent" in call1[0][0]
        assert call1[0][1] == {"key": "CHO-207"}

        call2 = mock_exec.call_args_list[1]
        assert "UpdateParent" in call2[0][0]
        assert call2[0][1]["id"] == "p-existing"
        update_input = call2[0][1]["input"]
        assert update_input["stateId"] == "st-in-prog"
        assert update_input["assigneeId"] == "hermes-viewer-123"
        assert update_input["description"] == "Updated scope with details"

        call3 = mock_exec.call_args_list[2]
        assert "CreateSubtask" in call3[0][0]
        assert call3[0][1]["input"]["parentId"] == "p-existing"
        assert call3[0][1]["input"]["assigneeId"] == "hermes-viewer-123"


@pytest.mark.asyncio
async def test_settle_subtask_transitions_parent_when_all_done(bridge):
    mock_states = {"claimed fixed": "st-cf", "in progress": "st-prog"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    tree_resp = {
        "issue": {
            "parent": {
                "id": "p-1",
                "identifier": "CHO-100",
                "title": "Podcast",
                "children": {
                    "nodes": [
                        {"id": "c-1", "identifier": "CHO-101", "state": {"name": "Claimed Fixed"}},
                        {"id": "c-2", "identifier": "CHO-102", "state": {"name": "Claimed Fixed"}},
                    ]
                },
            }
        }
    }

    with patch.object(bridge, "execute_query", AsyncMock(side_effect=[
        {"commentCreate": {"success": True}},  # Subtask comment
        {"issueUpdate": {"success": True}},    # Subtask update
        tree_resp,                             # Query tree
        {"commentCreate": {"success": True}},  # Parent comment
        {"issueUpdate": {"success": True}},    # Parent update
    ])):
        res = await bridge.settle_subtask_and_evaluate_parent("c-1", "Done")
        assert res["parent_settled"] is True
        assert res["parent_key"] == "CHO-100"


@pytest.mark.asyncio
async def test_settle_subtask_keeps_parent_in_progress_when_siblings_pending(bridge):
    mock_states = {"claimed fixed": "st-cf", "in progress": "st-prog"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    tree_resp = {
        "issue": {
            "parent": {
                "id": "p-1",
                "identifier": "CHO-100",
                "title": "Podcast",
                "children": {
                    "nodes": [
                        {"id": "c-1", "identifier": "CHO-101", "state": {"name": "Claimed Fixed"}},
                        {"id": "c-2", "identifier": "CHO-102", "state": {"name": "In Progress"}},
                    ]
                },
            }
        }
    }

    with patch.object(bridge, "execute_query", AsyncMock(side_effect=[
        {"commentCreate": {"success": True}},  # Subtask comment
        {"issueUpdate": {"success": True}},    # Subtask update
        tree_resp,                             # Query tree
    ])):
        res = await bridge.settle_subtask_and_evaluate_parent("c-1", "Done")
        assert res["parent_settled"] is False
        assert res["parent_key"] == "CHO-100"


@pytest.mark.asyncio
async def test_approve_and_complete_tree(bridge):
    mock_states = {"completed": "st-done"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    tree_resp = {
        "issue": {
            "id": "p-1",
            "children": {
                "nodes": [{"id": "c-1"}, {"id": "c-2"}],
            },
        }
    }

    with patch.object(bridge, "_resolve_issue_id", AsyncMock(return_value="p-1")), \
         patch.object(bridge, "execute_query", AsyncMock(side_effect=[
             tree_resp,
             {"commentCreate": {"success": True}}, {"issueUpdate": {"success": True}},  # Parent
             {"commentCreate": {"success": True}}, {"issueUpdate": {"success": True}},  # Child 1
             {"commentCreate": {"success": True}}, {"issueUpdate": {"success": True}},  # Child 2
         ])):
        success = await bridge.approve_and_complete_tree("CHO-100", "Carl approved")
        assert success is True


def test_headers_validation():
    b_no_key = LinearBridge(api_key="")
    b_no_key.api_key = ""
    with pytest.raises(LinearBridgeError, match="LINEAR_API_KEY is not configured"):
        b_no_key._headers()


def test_credential_resolution_fallback():
    with patch.dict("os.environ", {}, clear=True):
        b = LinearBridge()
        if not b.api_key:
            pytest.skip("No LINEAR_API_KEY available on disk for fallback resolution")
        assert b.api_key.startswith("lin_api_")
        assert b.project_slug == "golem-brain-109337da0931"
        assert b.default_team_key == "CHO"
        headers = b._headers()
        assert headers["Authorization"] == b.api_key


def test_tool_declarations_and_mouth_registration():
    # 1. PLAN_TASK_WITH_SUBTASKS_DECLARATION
    p_params = PLAN_TASK_WITH_SUBTASKS_DECLARATION["parameters"]
    assert "parent_title" in p_params["properties"]
    assert "parent_description" in p_params["properties"]
    assert "subtasks" in p_params["properties"]
    assert p_params["required"] == ["parent_title", "parent_description", "subtasks"]

    # 2. CHECK_LINEAR_TASK_STATUS_DECLARATION
    assert "query" in CHECK_LINEAR_TASK_STATUS_DECLARATION["parameters"]["properties"]

    # 3. APPROVE_LINEAR_TASK_DECLARATION
    a_params = APPROVE_LINEAR_TASK_DECLARATION["parameters"]
    assert "issue_key" in a_params["properties"]
    assert "signoff_comment" in a_params["properties"]
    assert a_params.get("required", []) in ([], ["issue_key"])

    # 4. DISPATCH_TASK_TOOL_DECLARATION contains command
    d_params = DISPATCH_TASK_TOOL_DECLARATION["parameters"]["properties"]
    assert "command" in d_params

    # 5. Registered in MOUTH_TOOLS
    assert CHECK_LINEAR_TASK_STATUS_DECLARATION in MOUTH_TOOLS
    assert APPROVE_LINEAR_TASK_DECLARATION in MOUTH_TOOLS

    # 6. Operational mandate present in system instructions
    assert "OPERATIONAL MANDATE" in BASE_SYSTEM_INSTRUCTION
    assert "BIAS TOWARD ACTION" in BASE_SYSTEM_INSTRUCTION


@pytest.mark.asyncio
async def test_ingress_plan_task_with_subtasks_tool_call():
    gateway = IngressGateway()
    client = MagicMock()
    client.post_chat_message = AsyncMock()
    client.add_reaction = AsyncMock()

    mock_plan = {
        "parent": {"id": "p-1", "identifier": "CHO-100", "url": "https://linear.app/issue/CHO-100", "title": "Build Podcast"},
        "subtasks": [
            {"id": "c-1", "identifier": "CHO-101", "title": "[1/2] Episode 1", "url": "https://linear.app/issue/CHO-101"},
            {"id": "c-2", "identifier": "CHO-102", "title": "[2/2] Episode 2", "url": "https://linear.app/issue/CHO-102"},
        ]
    }

    gemini_turn1 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "plan_task_with_subtasks",
                                "args": {
                                    "parent_title": "Build Podcast",
                                    "parent_description": "Podcast curriculum",
                                    "subtasks": ["Episode 1", "Episode 2"],
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    gemini_turn2 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": "*Plan Created:* Created parent issue `CHO-100` with 2 subtasks in Planned."
                        }
                    ]
                }
            }
        ]
    }

    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.create_plan_with_subtasks", new_callable=AsyncMock) as mock_create:
        mock_gemini.side_effect = [gemini_turn1, gemini_turn2]
        mock_create.return_value = mock_plan

        event = {"channel": "C123", "ts": "100.1", "thread_ts": "100.1", "text": "Plan podcast series"}
        await gateway.handle_message(event, client)

        mock_create.assert_called_once_with(
            "Build Podcast",
            "Thread: `C123:100.1`\nPodcast curriculum",
            ["Episode 1", "Episode 2"]
        )


@pytest.mark.asyncio
async def test_ingress_check_linear_task_status_tool_call():
    gateway = IngressGateway()
    client = MagicMock()
    client.post_chat_message = AsyncMock()
    client.add_reaction = AsyncMock()

    mock_tree = [
        {
            "identifier": "CHO-100",
            "title": "Podcast",
            "state": {"name": "In Progress"},
            "children": {
                "nodes": [
                    {"identifier": "CHO-101", "title": "Ep 1", "state": {"name": "Claimed Fixed"}},
                    {"identifier": "CHO-102", "title": "Ep 2", "state": {"name": "In Progress"}},
                ]
            }
        }
    ]

    gemini_turn1 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "check_linear_task_status",
                                "args": {},
                            }
                        }
                    ]
                }
            }
        ]
    }

    gemini_turn2 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"text": "CHO-100: Ep 1 is Claimed Fixed, Ep 2 is In Progress."}
                    ]
                }
            }
        ]
    }

    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.get_project_task_tree", new_callable=AsyncMock) as mock_get:
        mock_gemini.side_effect = [gemini_turn1, gemini_turn2]
        mock_get.return_value = mock_tree

        event = {"channel": "C123", "ts": "100.2", "thread_ts": "100.2", "text": "How are the podcast episodes coming along?"}
        await gateway.handle_message(event, client)

        mock_get.assert_called_once()


@pytest.mark.asyncio
async def test_ingress_approve_linear_task_tool_call():
    gateway = IngressGateway()
    client = MagicMock()
    client.post_chat_message = AsyncMock()
    client.add_reaction = AsyncMock()

    gemini_turn1 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "approve_linear_task",
                                "args": {
                                    "issue_key": "CHO-100",
                                    "signoff_comment": "Approved by Carl.",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    gemini_turn2 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"text": "✅ *Completed:* `CHO-100` and all subtasks transitioned to Completed."}
                    ]
                }
            }
        ]
    }

    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.approve_and_complete_tree", new_callable=AsyncMock) as mock_approve:
        mock_gemini.side_effect = [gemini_turn1, gemini_turn2]
        mock_approve.return_value = True

        event = {"channel": "C123", "ts": "100.3", "thread_ts": "100.3", "text": "looks good, mark it complete"}
        await gateway.handle_message(event, client)

        mock_approve.assert_called_once_with("CHO-100", "Approved by Carl.")


@pytest.mark.asyncio
async def test_backstage_dispatch_binds_subtask_and_settles():
    with patch("golem.linear_bridge.LinearBridge.update_issue_state", new_callable=AsyncMock) as mock_update, \
         patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock) as mock_settle:
        mock_update.return_value = True
        mock_settle.return_value = {"parent_settled": False, "parent_key": "CHO-100"}

        result = await _execute_backstage_task(
            task_description="Render episode 1 audio",
            precedent_status="NOVEL_EXPLORATION",
            precedent_source="First time generating this podcast track",
            target_node="localhost",
            subtask_issue_id="c-1",
            dry_run=True,
        )

        assert result.get("status") == "SUCCESS"
        assert result.get("subtask_issue_id") == "c-1"


@pytest.mark.asyncio
async def test_runner_settle_command_triggers_subtask_settlement():
    executor = RunnerExecutor()
    try:
        th = TaskHandle(
            status="completed",
            pane="runner",
            opaque_coordinate="w1:p2",
            command="python3 generate_ep1.py",
            linear_issue_id="c-101",
            stdout="Episode 1 successfully generated.",
        )

        with patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", new_callable=AsyncMock) as mock_settle:
            mock_settle.return_value = {"parent_settled": True, "parent_key": "CHO-100"}

            await executor.settle_command(pane="runner", returncode=0, task_handle=th)
            # Give asyncio background task a brief tick to run
            await asyncio.sleep(0.05)

            mock_settle.assert_called_once()
            call_args = mock_settle.call_args[1]
            assert call_args["subtask_id"] == "c-101"
    finally:
        await executor.async_close()
        assert "Episode 1 successfully generated." in call_args["settlement_receipt"]
        assert "**Exit Code:** `0`" in call_args["settlement_receipt"]


@pytest.mark.asyncio
async def test_ingress_chains_plan_and_dispatches_subtasks_sequentially():
    """Verify that after plan_task_with_subtasks, Golem chains to dispatch multiple Hand agents in sequence."""
    gateway = IngressGateway()
    client = MagicMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "123.456"})
    client.chat_update = AsyncMock(return_value={"ok": True, "ts": "123.456"})
    client.reactions_add = AsyncMock(return_value={"ok": True})
    client.reactions_remove = AsyncMock(return_value={"ok": True})

    mock_plan = {
        "parent": {
            "id": "p-154",
            "identifier": "CHO-154",
            "url": "https://linear.app/issue/CHO-154",
            "title": "Validate audiobookshelf podcasts and episode durations",
        },
        "subtasks": [
            {
                "id": "c-155",
                "identifier": "CHO-155",
                "title": "Hand 1: Validate podcast series",
                "url": "https://linear.app/issue/CHO-155",
            },
            {
                "id": "c-156",
                "identifier": "CHO-156",
                "title": "Hand 2: Extract episode durations",
                "url": "https://linear.app/issue/CHO-156",
            },
        ],
    }

    # Turn 1: Model plans compound work with subtasks
    turn1_plan = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "plan_task_with_subtasks",
                                "args": {
                                    "parent_title": "Validate audiobookshelf podcasts and episode durations",
                                    "parent_description": "Validate podcasts and episode lengths",
                                    "subtasks": [
                                        "Hand 1: Validate podcast series",
                                        "Hand 2: Extract episode durations",
                                    ],
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    # Turn 2: Model chains to dispatch Hand 1
    turn2_dispatch_hand1 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "dispatch_task",
                                "args": {
                                    "task_description": "Validate podcast series on Audiobookshelf",
                                    "target_node": "oci-machine",
                                    "subtask_issue_id": "CHO-155",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    # Turn 3: Model chains to dispatch Hand 2
    turn3_dispatch_hand2 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "dispatch_task",
                                "args": {
                                    "task_description": "Extract episode durations on Audiobookshelf",
                                    "target_node": "oci-machine",
                                    "subtask_issue_id": "CHO-156",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    # Turn 4: Step 2 synthesis generates final briefing
    turn4_synthesis = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": "*Podcast Inventory Report:*\n• Hand 1 (`CHO-155`): Found 3 podcasts (`Huberman Lab`, `Hardcore History`, `Lex Fridman`).\n• Hand 2 (`CHO-156`): 42 episodes verified, average duration 2h 15m."
                        }
                    ]
                }
            }
        ]
    }

    dispatched_tasks = []

    async def mock_backstage(task_desc, target_node, target_cwd, **kwargs):
        sub_id = kwargs.get("subtask_issue_id")
        dispatched_tasks.append({"task_desc": task_desc, "target_node": target_node, "subtask_id": sub_id})
        return {
            "status": "SUCCESS",
            "duration_seconds": 1.2,
            "output_tail": f"Finished {task_desc} for {sub_id}",
            "subtask_issue_id": sub_id,
        }

    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.create_plan_with_subtasks", new_callable=AsyncMock) as mock_create, \
         patch.object(gateway, "_execute_backstage_task", side_effect=mock_backstage), \
         patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):

        mock_gemini.side_effect = [turn1_plan, turn2_dispatch_hand1, turn3_dispatch_hand2, turn4_synthesis]
        mock_create.return_value = mock_plan

        event = {
            "channel": "C_SLACK",
            "ts": "100.999",
            "thread_ts": "100.999",
            "text": "Can you validate which podcasts are on our audiobookshelf? also the length of each episode we have\nPlease use two separate hand agents, one for each task, and make sure you leverage Linear to track progress",
        }
        await gateway.handle_message(event, client)

        # 1. Verify plan was created
        mock_create.assert_called_once()

        # 2. Verify BOTH hand agents were dispatched backstage
        assert len(dispatched_tasks) == 2
        assert dispatched_tasks[0]["subtask_id"] == "CHO-155"
        assert dispatched_tasks[0]["target_node"] == "oci-machine"
        assert dispatched_tasks[1]["subtask_id"] == "CHO-156"
        assert dispatched_tasks[1]["target_node"] == "oci-machine"

        # 3. Verify executive briefing was posted with both hand outcomes
        posted_calls = client.chat_postMessage.call_args_list
        assert len(posted_calls) >= 1
        combined_posted = " ".join(str(c) for c in posted_calls)
        assert "Podcast Inventory Report" in combined_posted
        assert "CHO-155" in combined_posted
        assert "CHO-156" in combined_posted


def test_resolve_key_from_plan_cache_variations():
    from golem.linear_bridge import resolve_key_from_plan_cache

    plan = {
        "parent": {"id": "p-1", "identifier": "CHO-200", "title": "Main Project"},
        "subtasks": [
            {"id": "c-1", "identifier": "CHO-201", "title": "[1/3] Database Schema"},
            {"id": "c-2", "identifier": "CHO-202", "title": "[2/3] API Endpoints"},
            {"id": "c-3", "identifier": "CHO-203", "title": "[3/3] Frontend Views"},
        ],
    }

    # 1. want_parent with empty key_or_index
    assert resolve_key_from_plan_cache(plan, want_parent=True) == "CHO-200"
    assert resolve_key_from_plan_cache(plan, key_or_index="", want_parent=True) == "CHO-200"
    assert resolve_key_from_plan_cache(plan, key_or_index=None, want_parent=True) == "CHO-200"

    # 2. Integer index resolution
    assert resolve_key_from_plan_cache(plan, key_or_index=1) == "CHO-201"
    assert resolve_key_from_plan_cache(plan, key_or_index="1") == "CHO-201"
    assert resolve_key_from_plan_cache(plan, key_or_index=2) == "CHO-202"
    assert resolve_key_from_plan_cache(plan, key_or_index="3") == "CHO-203"

    # 3. Bracketed index tag resolution
    assert resolve_key_from_plan_cache(plan, key_or_index="[1/3]") == "CHO-201"
    assert resolve_key_from_plan_cache(plan, key_or_index="[2/3]") == "CHO-202"

    # 4. Title prefix and substring matching
    assert resolve_key_from_plan_cache(plan, key_or_index="Database Schema") == "CHO-201"
    assert resolve_key_from_plan_cache(plan, key_or_index="API Endpoints") == "CHO-202"
    assert resolve_key_from_plan_cache(plan, key_or_index="Frontend") == "CHO-203"

    # 5. Direct issue key passthrough
    assert resolve_key_from_plan_cache(plan, key_or_index="CHO-999") == "CHO-999"
    assert resolve_key_from_plan_cache(None, key_or_index="CHO-123") == "CHO-123"

    # 6. Static method on LinearBridge
    assert LinearBridge.resolve_key_from_plan_cache(plan, key_or_index=2) == "CHO-202"


@pytest.mark.asyncio
async def test_linear_bridge_http_session_reuse():
    b = LinearBridge(api_key="lin_api_test")
    session1 = await b._get_http_session()
    session2 = await b._get_http_session()
    assert session1 is session2
    assert not session1.closed

    await b.close()
    assert session1.closed
    assert b._http_session is None


@pytest.mark.asyncio
async def test_settle_subtask_with_kwargs_and_exit_code_zero(bridge):
    mock_states = {"claimed fixed": "st-cf", "in progress": "st-prog"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    tree_resp = {
        "issue": {
            "parent": {
                "id": "p-1",
                "identifier": "CHO-100",
                "title": "Podcast",
                "children": {
                    "nodes": [
                        {"id": "c-1", "identifier": "CHO-101", "state": {"name": "Claimed Fixed"}},
                    ]
                },
            }
        }
    }

    mock_exec = AsyncMock(side_effect=[
        {"commentCreate": {"success": True}},  # Subtask comment receipt
        {"issueUpdate": {"success": True}},    # Subtask transition
        tree_resp,                             # Query tree
        {"commentCreate": {"success": True}},  # Parent comment
        {"issueUpdate": {"success": True}},    # Parent transition
    ])
    with patch.object(bridge, "execute_query", mock_exec):
        res = await bridge.settle_subtask_and_evaluate_parent(
            subtask_issue_id="c-1",
            exit_code=0,
            output_tail="Success tail logs",
            pane_coordinate="hand_CHO-101",
        )
        assert res["parent_settled"] is True
        assert res["parent_key"] == "CHO-100"
        assert mock_exec.call_count == 5
        # Verify receipt payload in commentCreate
        comment_call = mock_exec.call_args_list[0]
        body = comment_call[0][1]["input"]["body"]
        assert "hand_CHO-101" in body
        assert "Success tail logs" in body


@pytest.mark.asyncio
async def test_settle_subtask_short_circuits_on_nonzero_exit_code(bridge):
    mock_exec = AsyncMock()
    with patch.object(bridge, "execute_query", mock_exec):
        res = await bridge.settle_subtask_and_evaluate_parent(
            subtask_issue_id="c-1",
            exit_code=1,
            output_tail="Error: command timed out",
            pane_coordinate="hand_c1",
        )
        assert res["subtask_settled"] is False
        assert res["parent_claimed_fixed"] is False
        assert res["exit_code"] == 1
        assert mock_exec.call_count == 0


@pytest.mark.asyncio
async def test_get_assigned_issues_excludes_claimed_fixed_and_attaches_sorted_subtasks(bridge):
    bridge._viewer_id_cache = "viewer-hermes"

    mock_resp = {
        "issues": {
            "nodes": [
                {
                    "id": "p-1",
                    "identifier": "CHO-214",
                    "title": "Validate audiobookshelf podcasts",
                    "description": "Project scope",
                    "url": "http://linear/cho-214",
                    "state": {"id": "s-1", "name": "In Progress", "type": "started"},
                    "project": {"id": "prj-1", "name": "Golem Brain"},
                    "team": {"id": "tm-1", "key": "CHO", "name": "Core"},
                    "assignee": {"id": "viewer-hermes", "name": "Hermes", "email": "hermes.horned@gmail.com"},
                    "children": {
                        "nodes": [
                            {
                                "id": "c-2",
                                "identifier": "CHO-216",
                                "title": "[2/2] Extract episode durations",
                                "description": "Extract runtimes",
                                "state": {"id": "s-un", "name": "Planned", "type": "unstarted"},
                            },
                            {
                                "id": "c-1",
                                "identifier": "CHO-215",
                                "title": "[1/2] Inventory podcast series",
                                "description": "Query ABS API",
                                "state": {"id": "s-cf", "name": "Claimed Fixed", "type": "started"},
                            },
                        ]
                    },
                },
                {
                    "id": "p-2",
                    "identifier": "CHO-200",
                    "title": "Old Finished Project",
                    "description": "Already completed",
                    "url": "http://linear/cho-200",
                    "state": {"id": "s-2", "name": "Claimed Fixed", "type": "started"},
                    "project": {"id": "prj-1", "name": "Golem Brain"},
                    "team": {"id": "tm-1", "key": "CHO", "name": "Core"},
                    "assignee": {"id": "viewer-hermes", "name": "Hermes", "email": "hermes.horned@gmail.com"},
                    "children": {"nodes": []},
                },
            ]
        }
    }

    with patch.object(bridge, "execute_query", AsyncMock(return_value=mock_resp)):
        issues = await bridge.get_assigned_issues(non_done_only=True)
        # CHO-200 in Claimed Fixed must be excluded
        assert len(issues) == 1
        assert issues[0]["identifier"] == "CHO-214"

        # Subtasks must be sorted by [k/N] title tag: [1/2] then [2/2]
        subs = issues[0]["subtasks"]
        assert len(subs) == 2
        assert subs[0]["identifier"] == "CHO-215"
        assert subs[0]["settled"] is True
        assert subs[1]["identifier"] == "CHO-216"
        assert subs[1]["settled"] is False


@pytest.mark.asyncio
async def test_create_plan_with_subtasks_links_related_issue_key(bridge):
    """Verify follow-up tickets (e.g. CHO-229) are formally linked to the original task (e.g. CHO-197) via issueRelationCreate."""
    mock_states = {"in progress": "st-in-prog", "planned": "st-planned"}
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = mock_states

    parent_resp = {
        "issueCreate": {
            "issue": {
                "id": "31122e99-d94a-4fb0-a302-4007847d0506",
                "identifier": "CHO-229",
                "url": "https://linear.app/chorned/issue/CHO-229",
                "title": "TikTok-2-HEB: Purge Synthetic SKU Fallback",
            }
        }
    }
    child_resp_1 = {
        "issueCreate": {
            "issue": {
                "id": "c-230",
                "identifier": "CHO-230",
                "url": "https://linear.app/chorned/issue/CHO-230",
                "title": "[1/1] Purge synthetic SKU fallback",
            }
        }
    }
    resolve_orig_resp = {
        "issue": {
            "id": "127d6835-06ed-49d4-b866-3ed941b57a4a",
        }
    }
    relation_resp = {
        "issueRelationCreate": {
            "success": True,
            "issueRelation": {"id": "rel-1", "type": "related"},
        }
    }

    mock_exec = AsyncMock(side_effect=[parent_resp, child_resp_1, resolve_orig_resp, relation_resp])
    with patch.object(bridge, "execute_query", mock_exec):
        res = await bridge.create_plan_with_subtasks(
            parent_title="TikTok-2-HEB: Purge Synthetic SKU Fallback",
            parent_description="Remove synthetic fallback and wire live GraphQL",
            subtasks=["Purge synthetic SKU fallback"],
            related_issue_key="CHO-197",
        )
        assert res["parent"]["identifier"] == "CHO-229"
        assert res["parent"]["related_issue_key"] == "CHO-197"
        assert len(res["subtasks"]) == 1

        # Verify CreateParent included Follow-up to: CHO-197
        create_parent_call = mock_exec.call_args_list[0]
        assert "Follow-up to: CHO-197" in create_parent_call[0][1]["input"]["description"]

        # Verify LinkIssues mutation was executed with CHO-229 UUID and CHO-197 UUID
        link_call = mock_exec.call_args_list[3]
        assert "issueRelationCreate" in link_call[0][0]
        assert link_call[0][1]["input"] == {
            "issueId": "31122e99-d94a-4fb0-a302-4007847d0506",
            "relatedIssueId": "127d6835-06ed-49d4-b866-3ed941b57a4a",
            "type": "related",
        }


@pytest.mark.asyncio
async def test_ingress_plan_task_with_subtasks_auto_links_prior_thread_issue():
    """Verify that creating a new follow-up plan in a thread already bound to CHO-197 automatically passes related_issue_key='CHO-197'."""
    from golem.ingress import _THREAD_PLAN_CACHE
    gateway = IngressGateway()
    client = MagicMock()
    client.post_chat_message = AsyncMock()
    client.add_reaction = AsyncMock()

    thread_ref = "C_HEB:200.1"
    _THREAD_PLAN_CACHE[thread_ref] = {
        "parent": {
            "id": "127d6835-06ed-49d4-b866-3ed941b57a4a",
            "identifier": "CHO-197",
            "title": "TikTok-2-HEB Skill",
            "state": "Claimed Fixed",
        },
        "subtasks": [],
        "comments": [],
    }

    mock_plan = {
        "parent": {
            "id": "31122e99-d94a-4fb0-a302-4007847d0506",
            "identifier": "CHO-229",
            "url": "https://linear.app/chorned/issue/CHO-229",
            "title": "TikTok-2-HEB: Purge Synthetic SKU Fallback",
            "related_issue_key": "CHO-197",
        },
        "subtasks": [
            {
                "id": "c-230",
                "identifier": "CHO-230",
                "title": "[1/1] Purge synthetic SKU fallback",
                "url": "https://linear.app/chorned/issue/CHO-230",
            }
        ],
    }

    gemini_turn1 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "plan_task_with_subtasks",
                                "args": {
                                    "parent_title": "TikTok-2-HEB: Purge Synthetic SKU Fallback",
                                    "parent_description": "Wire live H-E-B GraphQL",
                                    "subtasks": ["Purge synthetic SKU fallback"],
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }
    gemini_turn2 = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": "*Follow-Up Plan Created:* Linked `CHO-229` to `CHO-197`."
                        }
                    ]
                }
            }
        ]
    }

    try:
        with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
             patch("golem.linear_bridge.LinearBridge.create_plan_with_subtasks", new_callable=AsyncMock) as mock_create:
            mock_gemini.side_effect = [gemini_turn1, gemini_turn2]
            mock_create.return_value = mock_plan

            event = {"channel": "C_HEB", "ts": "200.5", "thread_ts": "200.1", "text": "Create a follow-up plan to purge the synthetic SKU fallback"}
            await gateway.handle_message(event, client)

            mock_create.assert_called_once_with(
                "TikTok-2-HEB: Purge Synthetic SKU Fallback",
                "Thread: `C_HEB:200.1`\nWire live H-E-B GraphQL",
                ["Purge synthetic SKU fallback"],
                related_issue_key="CHO-197",
            )
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


def test_iron_law_of_external_integrations_and_related_issue_declaration():
    """Verify The Iron Law of External Integrations and related_issue_key are enforced in Mouth and Hand declarations."""
    assert "related_issue_key" in PLAN_TASK_WITH_SUBTASKS_DECLARATION["parameters"]["properties"]
    assert "THE IRON LAW OF EXTERNAL INTEGRATIONS (NO SILENT MOCKS)" in BASE_SYSTEM_INSTRUCTION
    assert "Never Hallucinate Fallbacks for Live APIs" in BASE_SYSTEM_INSTRUCTION
    assert "Fail Loudly at the Boundary" in BASE_SYSTEM_INSTRUCTION
    assert "Never Redefine Deliverables" in BASE_SYSTEM_INSTRUCTION
    assert "LINEAR FOLLOW-UP ISSUE LINKING" in BASE_SYSTEM_INSTRUCTION


@pytest.mark.asyncio
async def test_ensure_thread_issue_backticks_and_find_thread_fallback(bridge):
    """Verify ensure_thread_issue writes Thread: `{thread_ref}` inside backticks and find_thread_issue falls back for legacy linkified refs."""
    from golem.linear_bridge import _THREAD_ISSUE_CACHE
    _THREAD_ISSUE_CACHE.clear()
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = {"in progress": "st-ip"}

    # 1. ensure_thread_issue writes Thread: `{thread_ref}` inside backticks
    mock_create = AsyncMock(return_value={"id": "iss-1", "identifier": "CHO-1", "title": "Task"})
    with patch.object(bridge, "find_thread_issue", AsyncMock(return_value=None)), \
         patch.object(bridge, "create_task_issue", mock_create):
        res = await bridge.ensure_thread_issue("iMessage;-;k.horned@gmail.com:iMessage;-;k.horned@gmail.com", "Task", "Description")
        assert res["identifier"] == "CHO-1"
        created_body = mock_create.call_args[0][1]
        assert created_body.startswith("Thread: `iMessage;-;k.horned@gmail.com:iMessage;-;k.horned@gmail.com`")

    # 2. find_thread_issue falls back for legacy linkified refs
    _THREAD_ISSUE_CACHE.clear()
    linkified_node = {
        "id": "iss-legacy",
        "identifier": "CHO-LEGACY",
        "title": "Legacy Project",
        "state": {"name": "In Progress", "type": "started"},
    }

    async def mock_exec(query_str, vars_dict):
        ref_arg = vars_dict.get("ref", "")
        if "mailto:" in ref_arg:
            return {"project": {"issues": {"nodes": [linkified_node]}}}
        return {"project": {"issues": {"nodes": []}}}

    with patch.object(bridge, "execute_query", side_effect=mock_exec):
        found = await bridge.find_thread_issue("iMessage;-;k.horned@gmail.com:iMessage;-;k.horned@gmail.com")
        assert found is not None
        assert found["identifier"] == "CHO-LEGACY"


@pytest.mark.asyncio
async def test_thread_issue_cache_excludes_closed_hand_tickets(bridge):
    """Verify closed [Hand] tickets never pollute _THREAD_ISSUE_CACHE, while true parent tickets are cached."""
    from golem.linear_bridge import _THREAD_ISSUE_CACHE
    _THREAD_ISSUE_CACHE.clear()
    bridge._project_id_cache = "proj-1"
    bridge._team_id_cache = "team-1"
    bridge._state_cache = {"in progress": "st-ip"}

    thread_ref = "C_TEST:123.456"

    # 1. Closed/canceled [Hand] ticket is never returned or cached
    closed_hand_node = {
        "id": "hand-1",
        "identifier": "CHO-HAND1",
        "title": "[Hand] pytest tests",
        "state": {"name": "Done", "type": "completed"},
    }
    with patch.object(bridge, "execute_query", AsyncMock(return_value={"project": {"issues": {"nodes": [closed_hand_node]}}})):
        found = await bridge.find_thread_issue(thread_ref)
        assert found is None
        assert thread_ref not in _THREAD_ISSUE_CACHE

    # 2. True parent ticket is cached
    parent_node = {
        "id": "parent-1",
        "identifier": "CHO-PARENT",
        "title": "Deliverable Alpha",
        "state": {"name": "In Progress", "type": "started"},
    }
    with patch.object(bridge, "execute_query", AsyncMock(return_value={"project": {"issues": {"nodes": [parent_node]}}})):
        found_parent = await bridge.find_thread_issue(thread_ref)
        assert found_parent is not None
        assert found_parent["identifier"] == "CHO-PARENT"
        assert _THREAD_ISSUE_CACHE.get(thread_ref) == parent_node

    # 3. ensure_thread_issue with [Hand] title never caches in _THREAD_ISSUE_CACHE
    _THREAD_ISSUE_CACHE.clear()
    with patch.object(bridge, "find_thread_issue", AsyncMock(return_value=None)), \
         patch.object(bridge, "find_open_hand_issue", AsyncMock(return_value=None)), \
         patch.object(bridge, "create_task_issue", AsyncMock(return_value={"id": "hand-2", "identifier": "CHO-HAND2", "title": "[Hand] run"})):
        await bridge.ensure_thread_issue("C_HAND:1.1", "[Hand] run", "Desc")
        assert "C_HAND:1.1" not in _THREAD_ISSUE_CACHE


@pytest.mark.asyncio
async def test_get_assigned_issues_filters_out_hand_tickets(bridge):
    """Verify get_assigned_issues filters out [Hand] tickets even when assigned to Hermes."""
    bridge._viewer_id_cache = "hermes-123"

    mock_nodes = [
        {
            "id": "h-1",
            "identifier": "CHO-225",
            "title": "[Hand] python scripts/test.py",
            "state": {"name": "In Progress", "type": "started"},
            "assignee": {"id": "hermes-123", "name": "Hermes", "email": "hermes.horned@gmail.com"},
        },
        {
            "id": "p-1",
            "identifier": "CHO-197",
            "title": "TikTok-2-HEB Integration",
            "state": {"name": "In Progress", "type": "started"},
            "assignee": {"id": "hermes-123", "name": "Hermes", "email": "hermes.horned@gmail.com"},
        },
    ]

    with patch.object(bridge, "execute_query", AsyncMock(return_value={"issues": {"nodes": mock_nodes}})):
        assigned = await bridge.get_assigned_issues()
        idents = [i["identifier"] for i in assigned]
        assert "CHO-197" in idents
        assert "CHO-225" not in idents


@pytest.mark.asyncio
async def test_settle_hand_issue_transitions_completed_and_canceled(bridge):
    """Verify settle_hand_issue transitions [Hand] tickets to completed on SUCCESS and canceled on failure/blocker."""
    from golem.linear_bridge import _THREAD_ISSUE_CACHE
    _THREAD_ISSUE_CACHE.clear()

    thread_ref = "C_SETTLE:1.1"
    _THREAD_ISSUE_CACHE[thread_ref] = {
        "id": "hand-settle-1",
        "identifier": "CHO-S1",
        "title": "[Hand] test task",
    }

    # SUCCESS -> completed
    with patch.object(bridge, "update_issue_state", AsyncMock(return_value=True)) as mock_update:
        res = await bridge.settle_hand_issue("hand-settle-1", status="SUCCESS", thread_ref=thread_ref)
        assert res is True
        mock_update.assert_awaited_once_with("hand-settle-1", "completed")
        # Ensure evicted from cache
        assert thread_ref not in _THREAD_ISSUE_CACHE

    # Failure / CANCELED -> canceled
    _THREAD_ISSUE_CACHE[thread_ref] = {
        "id": "hand-settle-2",
        "identifier": "CHO-S2",
        "title": "[Hand] failing task",
    }
    with patch.object(bridge, "update_issue_state", AsyncMock(return_value=True)) as mock_update:
        res2 = await bridge.settle_hand_issue("hand-settle-2", status="FAILED", thread_ref=thread_ref)
        assert res2 is True
        mock_update.assert_awaited_once_with("hand-settle-2", "canceled")
        assert thread_ref not in _THREAD_ISSUE_CACHE


@pytest.mark.asyncio
async def test_get_project_task_tree_discovers_golem_projects_and_augments_active_children(bridge):
    """Verify get_project_task_tree discovers projects named Golem and surfaces active child issues under settled parents."""
    bridge._project_id_cache = "proj-brain"
    bridge._team_id_cache = "team-cho"
    bridge._state_cache = {"started": "state-started", "completed": "state-completed"}

    async def mock_query(query_str, variables=None):
        if "ListProjects" in query_str:
            return {
                "projects": {
                    "nodes": [
                        {"id": "proj-brain", "name": "Golem_Brain", "slugId": "golem-brain-slug"},
                        {"id": "proj-golem", "name": "Golem", "slugId": "golem-main-slug"},
                    ]
                }
            }
        if "GetTree" in query_str:
            pid = (variables or {}).get("projectId")
            if pid == "proj-brain":
                return {
                    "project": {
                        "issues": {
                            "nodes": [
                                {
                                    "id": "h-1",
                                    "identifier": "CHO-H1",
                                    "title": "[Hand] Internal task",
                                    "state": {"name": "Canceled", "type": "canceled"},
                                    "children": {"nodes": []},
                                }
                            ]
                        }
                    }
                }
            elif pid == "proj-golem":
                return {
                    "project": {
                        "issues": {
                            "nodes": [
                                {
                                    "id": "p-207",
                                    "identifier": "CHO-207",
                                    "title": "Project GOAT-GOTY",
                                    "state": {"name": "Claimed Fixed", "type": "started"},
                                    "children": {
                                        "nodes": [
                                            {
                                                "id": "c-233",
                                                "identifier": "CHO-233",
                                                "title": "Issue when running Oni",
                                                "state": {"name": "In Progress", "type": "started"},
                                            }
                                        ]
                                    },
                                }
                            ]
                        }
                    }
                }
        return {}

    with patch.object(bridge, "execute_query", AsyncMock(side_effect=mock_query)), \
         patch.object(bridge, "get_assigned_issues", AsyncMock(return_value=[])):
        trees = await bridge.get_project_task_tree(limit=10)
        idents = [t["identifier"] for t in trees]
        assert "CHO-207" in idents
        assert idents[0] == "CHO-207"

        cho_207 = next(t for t in trees if t["identifier"] == "CHO-207")
        children = [c["identifier"] for c in cho_207["children"]["nodes"]]
        assert "CHO-233" in children


@pytest.mark.asyncio
async def test_single_sweep_dispatch_task_reconciles_all_planned_subtasks():
    """
    Regression test for CHO-615 / CHO-616..619 single-sweep desync:
    When Turn 1 creates a plan with 4 subtasks (CHO-616, CHO-617, CHO-619, CHO-618) and
    Turn 2 executes the entire master spec in a single dispatch_task call before emitting
    the final Executive Briefing, all 4 subtasks must be settled to Claimed Fixed in Linear.
    """
    from golem.ingress import _THREAD_PLAN_CACHE

    gateway = IngressGateway()
    client = MagicMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "615.1"})
    client.chat_update = AsyncMock(return_value={"ok": True, "ts": "615.1"})
    client.reactions_add = AsyncMock(return_value={"ok": True})
    client.reactions_remove = AsyncMock(return_value={"ok": True})

    thread_ref = "C_ATHANOR:615.0"
    mock_plan = {
        "parent": {
            "id": "p-615",
            "identifier": "CHO-615",
            "url": "https://linear.app/chorned/issue/CHO-615",
            "title": "Athanor Extension: Canvas Hit-Masks, 360 Spin Engine, Interaction & Content Polish",
            "state": "In Progress",
        },
        "subtasks": [
            {"id": "c-616", "identifier": "CHO-616", "title": "[1/4] Canvas Interaction & Hit-Masks", "state": "Todo"},
            {"id": "c-617", "identifier": "CHO-617", "title": "[2/4] 360 Continuous Rotation Engine", "state": "Todo"},
            {"id": "c-619", "identifier": "CHO-619", "title": "[3/4] External Link Isolation & Step 3 Lore", "state": "Todo"},
            {"id": "c-618", "identifier": "CHO-618", "title": "[4/4] Deep Lore Drawer & Thumbnail Lightbox", "state": "Todo"},
        ],
    }

    # Turn 1: Plan creation + pause for approval
    t1_plan_call = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "plan_task_with_subtasks",
                                "args": {
                                    "parent_title": mock_plan["parent"]["title"],
                                    "parent_description": "Master spec for Athanor polish",
                                    "subtasks": [s["title"] for s in mock_plan["subtasks"]],
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }
    t1_plan_reply = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"text": "Created plan `CHO-615` with 4 subtasks (`CHO-616`, `CHO-617`, `CHO-619`, `CHO-618`). Ready to proceed?"}
                    ]
                }
            }
        ]
    }

    # Turn 2: Single-sweep dispatch_task followed by final Executive Briefing on Hop 2
    t2_single_dispatch = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "dispatch_task",
                                "args": {
                                    "task_description": "Implement all four milestones of the Athanor master spec and run Vitest.",
                                    "target_node": "hermes",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }
    t2_final_briefing = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "text": (
                                "All requirements from the master task have been implemented and committed to main (54887ea) on hermes.\n"
                                "Tracked in Linear under [CHO-615](https://linear.app/chorned/issue/CHO-615):\n"
                                "1. Canvas Interaction (CHO-616)\n"
                                "2. Full 360 Continuous Rotation (CHO-617)\n"
                                "3. External Link Isolation & Step 3 Labels (CHO-619)\n"
                                "4. Deep Lore Drawer & Overview Thumbnail Polish (CHO-618)"
                            )
                        }
                    ]
                }
            }
        ]
    }

    settled_subtasks = []

    async def mock_settle(subtask_id=None, settlement_receipt=None, **kwargs):
        eff = subtask_id or kwargs.get("subtask_issue_id")
        settled_subtasks.append(eff)
        is_last = len(settled_subtasks) >= 4
        return {"parent_settled": is_last, "parent_key": "CHO-615", "subtask_settled": True}

    async def mock_backstage(task_desc, target_node, target_cwd, **kwargs):
        sub_id = kwargs.get("subtask_issue_id")
        if sub_id:
            await mock_settle(subtask_id=sub_id)
        return {
            "status": "SUCCESS",
            "duration_seconds": 2.1,
            "output_tail": "Completed CHO-616, CHO-617, CHO-619, CHO-618 in commit 54887ea",
            "subtask_issue_id": sub_id,
        }

    try:
        with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
             patch("golem.linear_bridge.LinearBridge.create_plan_with_subtasks", new_callable=AsyncMock, return_value=mock_plan), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", side_effect=mock_settle), \
             patch.object(gateway, "_execute_backstage_task", side_effect=mock_backstage), \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):

            mock_gemini.side_effect = [
                t1_plan_call,
                t1_plan_reply,
                t2_single_dispatch,
                t2_final_briefing,
            ]

            await gateway.handle_message(
                {"channel": "C_ATHANOR", "ts": "615.0", "thread_ts": "615.0", "text": "Plan the Athanor polish"},
                client,
            )
            await gateway.handle_message(
                {"channel": "C_ATHANOR", "ts": "615.2", "thread_ts": "615.0", "text": "Green light, run the whole spec"},
                client,
            )

            assert settled_subtasks == ["CHO-616", "CHO-617", "CHO-619", "CHO-618"]
            cached = _THREAD_PLAN_CACHE.get(thread_ref)
            assert cached is not None
            assert all(st.get("settled") is True for st in cached["subtasks"])
            assert cached["parent"]["state"] == "Claimed Fixed"
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


@pytest.mark.asyncio
async def test_ingress_settle_linear_subtasks_tool_call():
    """Verify The Mouth can explicitly call settle_linear_subtasks to move completed subtasks to Claimed Fixed."""
    from golem.ingress import _THREAD_PLAN_CACHE
    from golem.mouth import SETTLE_LINEAR_SUBTASKS_DECLARATION

    assert SETTLE_LINEAR_SUBTASKS_DECLARATION in MOUTH_TOOLS

    gateway = IngressGateway()
    client = MagicMock()
    client.chat_postMessage = AsyncMock(return_value={"ok": True, "ts": "633.1"})
    client.reactions_add = AsyncMock(return_value={"ok": True})
    client.reactions_remove = AsyncMock(return_value={"ok": True})

    thread_ref = "C_GOAT:633.0"
    _THREAD_PLAN_CACHE[thread_ref] = {
        "parent": {"id": "p-633", "identifier": "CHO-633", "title": "GoatGOTY", "state": "In Progress"},
        "subtasks": [
            {"id": "c-634", "identifier": "CHO-634", "title": "[1/4] Audit", "state": "Todo"},
            {"id": "c-635", "identifier": "CHO-635", "title": "[2/4] UI", "state": "Claimed Fixed", "settled": True},
            {"id": "c-637", "identifier": "CHO-637", "title": "[3/4] BSL", "state": "Todo"},
            {"id": "c-636", "identifier": "CHO-636", "title": "[4/4] Deploy", "state": "Todo"},
        ],
    }

    turn1_settle = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "settle_linear_subtasks",
                                "args": {
                                    "issue_keys": ["CHO-634", "CHO-637", "CHO-636"],
                                    "completion_summary": "All GoatGOTY subtasks implemented and deployed to horned.se/goatgoty.",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }
    turn2_reply = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {"text": "Transitioned `CHO-634`, `CHO-637`, `CHO-636`, and parent `CHO-633` to `Claimed Fixed`."}
                    ]
                }
            }
        ]
    }

    settled_keys = []

    async def mock_settle(subtask_id=None, **kwargs):
        settled_keys.append(subtask_id)
        return {"parent_settled": len(settled_keys) == 3, "parent_key": "CHO-633", "subtask_settled": True}

    try:
        with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock, side_effect=[turn1_settle, turn2_reply]), \
             patch("golem.linear_bridge.LinearBridge.settle_subtask_and_evaluate_parent", side_effect=mock_settle), \
             patch("golem.ingress.set_assistant_status", new_callable=AsyncMock):
            await gateway.handle_message(
                {"channel": "C_GOAT", "ts": "633.2", "thread_ts": "633.0", "text": "Update the Linear subtasks"},
                client,
            )
            assert settled_keys == ["CHO-634", "CHO-637", "CHO-636"]
            cached = _THREAD_PLAN_CACHE[thread_ref]
            assert all(st.get("settled") is True for st in cached["subtasks"])
            assert cached["parent"]["state"] == "Claimed Fixed"
    finally:
        _THREAD_PLAN_CACHE.pop(thread_ref, None)


@pytest.mark.asyncio
async def test_nose_nudge_evaluation_auto_settles_claimed_fixed_via_tool_call():
    """
    Verify synthesize_linear_ticket_nudge uses native tool calling (settle_linear_subtasks)
    to move completed subtasks to Claimed Fixed and suppress stale stall nudges when
    the agent sees the work was already completed.
    """
    import os
    from golem.mouth import synthesize_linear_ticket_nudge

    ticket = {
        "identifier": "CHO-633",
        "title": "GoatGOTY: Retail Main Menu Default",
        "state": {"name": "In Progress"},
        "subtasks": [
            {"identifier": "CHO-634", "title": "[1/4] Audit", "state": {"name": "Todo"}, "settled": False},
            {"identifier": "CHO-635", "title": "[2/4] UI", "state": {"name": "Claimed Fixed"}, "settled": True},
            {"identifier": "CHO-637", "title": "[3/4] BSL", "state": {"name": "Todo"}, "settled": False},
            {"identifier": "CHO-636", "title": "[4/4] Deploy", "state": {"name": "Todo"}, "settled": False},
        ],
    }
    telemetry = {
        "is_in_flight": False,
        "is_queued_in_batch": False,
        "last_mouth_briefing": "Deployed GoatGOTY retail main menu, custom mission & loadout selector to horned.se/goatgoty.",
        "recent_git_commits": "a1b2c3d Deploy GoatGOTY retail main menu and BSL loadout injector",
    }

    mock_bridge = MagicMock()
    mock_bridge.settle_subtask_and_evaluate_parent = AsyncMock(
        return_value={"parent_settled": True, "parent_key": "CHO-633", "subtask_settled": True}
    )

    llm_tool_response = {
        "candidates": [
            {
                "content": {
                    "parts": [
                        {
                            "functionCall": {
                                "name": "settle_linear_subtasks",
                                "args": {
                                    "issue_keys": ["CHO-634", "CHO-637", "CHO-636"],
                                    "completion_summary": "Verified deployed in last_mouth_briefing and recent_git_commits.",
                                },
                            }
                        }
                    ]
                }
            }
        ]
    }

    with patch.dict(os.environ, {"FIRSTMATE_TEST_MODE": "0", "GOLEM_TEST_MODE": "0"}), \
         patch("golem.mouth.get_gemini_api_key", return_value="fake-key"), \
         patch("golem.mouth.call_gemini_api", new_callable=AsyncMock, return_value=llm_tool_response):
        nudge_text = await synthesize_linear_ticket_nudge(
            ticket,
            runtime_telemetry=telemetry,
            linear_bridge=mock_bridge,
        )
        assert nudge_text == ""
        assert mock_bridge.settle_subtask_and_evaluate_parent.await_count == 3
        assert telemetry.get("auto_settled_keys") == ["CHO-634", "CHO-637", "CHO-636"]
        assert telemetry.get("parent_settled") is True


@pytest.mark.asyncio
async def test_execute_tool_call_check_linear_task_status_routing():
    """Verify _execute_tool_call routes identifier/UUID -> get_issue, keyword -> search_issues, empty -> get_project_task_tree."""
    gateway = IngressGateway()
    mock_bridge = MagicMock()
    mock_bridge.get_issue = AsyncMock(
        return_value={
            "ok": True,
            "id": "11111111-2222-3333-4444-555555555555",
            "identifier": "CHO-520",
            "title": "Single Issue Lookup",
            "description": "Detailed body",
            "url": "https://linear.app/cho/issue/CHO-520",
            "state": {"name": "In Progress", "type": "started"},
            "team": {"key": "CHO", "name": "Chief Ops"},
            "project": {"id": "p-1", "name": "OtherProject"},
            "labels": ["ops"],
            "parent": None,
            "subtasks": [],
            "comments": [],
        }
    )
    mock_bridge.search_issues = AsyncMock(
        return_value=[
            {
                "id": "id-2",
                "identifier": "ENG-88",
                "title": "Podcast search match",
                "description": "Matches keyword",
                "url": "https://linear.app/eng/issue/ENG-88",
                "state": {"name": "Todo", "type": "unstarted"},
                "team": {"key": "ENG", "name": "Engineering"},
                "project": {"id": "p-2", "name": "Media"},
                "assignee": {"name": "Hermes", "email": "hermes.horned@gmail.com"},
                "labels": ["audio"],
                "parent": None,
            }
        ]
    )
    mock_bridge.get_project_task_tree = AsyncMock(
        return_value=[
            {
                "identifier": "CHO-100",
                "title": "Golem Brain Task",
                "state": {"name": "In Progress"},
                "children": {"nodes": []},
            }
        ]
    )
    gateway.linear_bridge = mock_bridge

    # 1. Identifier -> get_issue
    res_id = await gateway._execute_tool_call("check_linear_task_status", {"query": "CHO-520"})
    assert res_id["status"] == "SUCCESS"
    assert res_id["mode"] == "issue"
    assert res_id["issue"]["identifier"] == "CHO-520"
    mock_bridge.get_issue.assert_awaited_once_with("CHO-520")

    # 2. UUID -> get_issue
    issue_uuid = "11111111-2222-3333-4444-555555555555"
    mock_bridge.get_issue.reset_mock()
    res_uuid = await gateway._execute_tool_call("check_linear_task_status", {"query": issue_uuid})
    assert res_uuid["status"] == "SUCCESS"
    assert res_uuid["mode"] == "issue"
    mock_bridge.get_issue.assert_awaited_once_with(issue_uuid)

    # 3. NOT_FOUND from get_issue
    mock_bridge.get_issue.reset_mock()
    mock_bridge.get_issue.return_value = {
        "ok": False,
        "error": "NOT_FOUND",
        "message": "Linear issue 'CHO-9999' was not found.",
        "identifier": "CHO-9999",
    }
    res_missing = await gateway._execute_tool_call("check_linear_task_status", {"query": "CHO-9999"})
    assert res_missing["status"] == "NOT_FOUND"
    assert res_missing["error"] == "NOT_FOUND"
    assert "CHO-9999" in res_missing["message"]

    # 4. Free-text keyword -> search_issues
    res_kw = await gateway._execute_tool_call("check_linear_task_status", {"query": "podcast pipeline"})
    assert res_kw["status"] == "SUCCESS"
    assert res_kw["mode"] == "search"
    assert len(res_kw["tasks"]) == 1
    assert res_kw["tasks"][0]["identifier"] == "ENG-88"
    assert res_kw["tasks"][0]["project"] == "Media"
    mock_bridge.search_issues.assert_awaited_once_with("podcast pipeline", limit=10)

    # 5. Empty query -> get_project_task_tree(limit=10)
    res_empty = await gateway._execute_tool_call("check_linear_task_status", {})
    assert res_empty["status"] == "SUCCESS"
    assert len(res_empty["tasks"]) == 1
    assert res_empty["tasks"][0]["parent_key"] == "CHO-100"
    mock_bridge.get_project_task_tree.assert_awaited_once_with(limit=10)


@pytest.mark.asyncio
async def test_run_mouth_turn_check_linear_task_status_routes_identifier_and_keyword():
    """Verify _run_mouth_turn routes query='CHO-520' -> get_issue and query='podcast' -> search_issues."""
    gateway = IngressGateway()
    client = MagicMock()
    client.post_chat_message = AsyncMock()
    client.add_reaction = AsyncMock()

    mock_issue = {
        "ok": True,
        "id": "uuid-520",
        "identifier": "CHO-520",
        "title": "Cross-project issue",
        "description": "Issue description text",
        "url": "https://linear.app/cho/issue/CHO-520",
        "state": {"name": "Todo", "type": "unstarted"},
        "team": {"key": "CHO", "name": "Chief Ops"},
        "project": {"id": "p-9", "name": "ExternalProject"},
        "assignee": {"name": "Carl", "email": "k.horned@gmail.com"},
        "labels": ["urgent"],
        "parent": {"id": "p-0", "identifier": "CHO-500", "title": "Epic"},
        "subtasks": [{"id": "s-1", "identifier": "CHO-521", "title": "Sub 1", "state": {"name": "Done", "type": "completed"}, "url": ""}],
        "comments": [{"id": "c-1", "author": "Carl", "createdAt": "2026-11-26T00:00:00Z", "body": "Latest comment"}],
    }

    gemini_turn1_issue = {
        "candidates": [{"content": {"parts": [{"functionCall": {"name": "check_linear_task_status", "args": {"query": "CHO-520"}}}]}}]
    }
    gemini_turn2_issue = {
        "candidates": [{"content": {"parts": [{"text": "CHO-520 is in Todo under ExternalProject."}]}}]
    }

    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.get_issue", new_callable=AsyncMock) as mock_get_issue, \
         patch("golem.linear_bridge.LinearBridge.get_project_task_tree", new_callable=AsyncMock) as mock_tree:
        mock_gemini.side_effect = [gemini_turn1_issue, gemini_turn2_issue]
        mock_get_issue.return_value = mock_issue

        event = {"channel": "C123", "ts": "200.1", "thread_ts": "200.1", "text": "What is CHO-520?"}
        await gateway.handle_message(event, client)

        mock_get_issue.assert_awaited_once_with("CHO-520")
        mock_tree.assert_not_awaited()
        # Verify the compacted functionResponse sent back to Gemini preserved the issue fields
        turn2_payload = mock_gemini.call_args_list[1].args[0] if mock_gemini.call_args_list[1].args else mock_gemini.call_args_list[1].kwargs["payload"]
        fn_resp_parts = [
            p["functionResponse"]["response"]
            for msg in turn2_payload["contents"]
            for p in msg.get("parts", [])
            if isinstance(p, dict) and "functionResponse" in p
        ]
        assert fn_resp_parts, "Expected functionResponse in turn 2 contents"
        fn_content = fn_resp_parts[-1].get("content", fn_resp_parts[-1])
        assert fn_content["issue"]["identifier"] == "CHO-520"
        assert fn_content["issue"]["description"] == "Issue description text"
        assert fn_content["issue"]["comments"][0]["body"] == "Latest comment"

    # Now verify keyword search routing in _run_mouth_turn
    gemini_turn1_kw = {
        "candidates": [{"content": {"parts": [{"functionCall": {"name": "check_linear_task_status", "args": {"query": "podcast"}}}]}}]
    }
    gemini_turn2_kw = {
        "candidates": [{"content": {"parts": [{"text": "Found 1 podcast issue: ENG-88."}]}}]
    }
    with patch("golem.gateway.ingress.call_gemini_api", new_callable=AsyncMock) as mock_gemini, \
         patch("golem.linear_bridge.LinearBridge.search_issues", new_callable=AsyncMock) as mock_search, \
         patch("golem.linear_bridge.LinearBridge.get_project_task_tree", new_callable=AsyncMock) as mock_tree:
        mock_gemini.side_effect = [gemini_turn1_kw, gemini_turn2_kw]
        mock_search.return_value = [
            {
                "id": "id-88",
                "identifier": "ENG-88",
                "title": "Podcast workflow",
                "state": {"name": "In Progress", "type": "started"},
                "url": "https://linear.app/eng/issue/ENG-88",
            }
        ]
        event = {"channel": "C123", "ts": "200.2", "thread_ts": "200.2", "text": "Find podcast tickets"}
        await gateway.handle_message(event, client)

        mock_search.assert_awaited_once_with("podcast", limit=10)
        mock_tree.assert_not_awaited()







