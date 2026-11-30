#!/usr/bin/env python3
"""
tests/test_linear_bridge.py
Unit tests for LinearBridge query & batch-archiving methods for active Done/Canceled issues
and workspace active-issue quota tracking against Linear's free-tier limits.
"""

import unittest
from unittest.mock import AsyncMock, MagicMock, patch
from typing import Dict, Any, List

from golem.linear_bridge import (
    LinearBridge,
    LinearBridgeError,
    archive_issue,
    get_done_and_canceled_issues,
    archive_done_and_canceled_issues,
    get_active_issue_count,
    get_workspace_quota_status,
)


class TestLinearBridgeArchiving(unittest.IsolatedAsyncioTestCase):
    """Test single and batch archiving methods on LinearBridge."""

    def setUp(self) -> None:
        self.bridge = LinearBridge(api_key="lin_api_mock_test_key_12345")

    async def test_archive_issue_success_with_uuid(self) -> None:
        mock_response = {
            "issueArchive": {
                "success": True,
                "entity": {
                    "id": "11111111-2222-3333-4444-555555555555",
                    "identifier": "CHO-101",
                    "archivedAt": "2026-10-23T10:00:00Z",
                },
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_response)

        res = await self.bridge.archive_issue("11111111-2222-3333-4444-555555555555")
        self.assertTrue(res)
        self.bridge.execute_query.assert_called_once()
        args, kwargs = self.bridge.execute_query.call_args
        self.assertIn("mutation ArchiveIssue", args[0])
        self.assertEqual(args[1], {"id": "11111111-2222-3333-4444-555555555555"})

    async def test_archive_issue_success_with_identifier(self) -> None:
        # First query resolves identifier to UUID, second performs archive
        self.bridge.execute_query = AsyncMock(
            side_effect=[
                {"issue": {"id": "resolved-uuid-101"}},
                {
                    "issueArchive": {
                        "success": True,
                        "entity": {"id": "resolved-uuid-101", "identifier": "CHO-101"},
                    }
                },
            ]
        )

        res = await self.bridge.archive_issue("CHO-101")
        self.assertTrue(res)
        self.assertEqual(self.bridge.execute_query.call_count, 2)
        # Check second call args
        second_call = self.bridge.execute_query.call_args_list[1]
        self.assertEqual(second_call[0][1], {"id": "resolved-uuid-101"})

    async def test_archive_issue_with_trash_flag(self) -> None:
        mock_response = {
            "issueArchive": {
                "success": True,
                "entity": {"id": "11111111-2222-3333-4444-555555555555"},
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_response)

        res = await self.bridge.archive_issue("11111111-2222-3333-4444-555555555555", trash=True)
        self.assertTrue(res)
        args, _ = self.bridge.execute_query.call_args
        self.assertEqual(args[1], {"id": "11111111-2222-3333-4444-555555555555", "trash": True})

    async def test_archive_issue_failure_response(self) -> None:
        mock_response = {"issueArchive": {"success": False}}
        self.bridge.execute_query = AsyncMock(return_value=mock_response)

        res = await self.bridge.archive_issue("11111111-2222-3333-4444-555555555555")
        self.assertFalse(res)

    async def test_archive_issue_graph_ql_error_handling(self) -> None:
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("GraphQL error: Entity not found")
        )
        with self.assertRaises(LinearBridgeError) as ctx:
            await self.bridge.archive_issue("11111111-2222-3333-4444-555555555555")
        self.assertIn("Entity not found", str(ctx.exception))

    async def test_archive_issue_missing_api_key(self) -> None:
        empty_bridge = LinearBridge(api_key="")
        with self.assertRaises(LinearBridgeError) as ctx:
            await empty_bridge.archive_issue("11111111-2222-3333-4444-555555555555")
        self.assertIn("LINEAR_API_KEY is not configured", str(ctx.exception))


class TestLinearBridgeArchivableQueries(unittest.IsolatedAsyncioTestCase):
    """Test querying and hierarchy-aware filtering of archivable Done/Canceled issues."""

    def setUp(self) -> None:
        self.bridge = LinearBridge(api_key="lin_api_mock_test_key_12345")

    async def test_get_archivable_candidates_pagination_and_settlement_filtering(self) -> None:
        # Mock 2 pages of issues:
        # Page 1:
        # - CHO-1: Subtask of CHO-2, state=Done (completed) -> Eligible
        # - CHO-2: Parent of CHO-1 (Done) and CHO-3 (Done), state=Done -> Eligible (all children settled)
        # - CHO-4: Parent of CHO-5 (Todo), state=Done -> SKIPPED (child CHO-5 is active)
        # Page 2:
        # - CHO-6: Standalone ticket, state=Canceled -> Eligible
        page1 = {
            "issues": {
                "pageInfo": {"hasNextPage": True, "endCursor": "cursor-page-1"},
                "nodes": [
                    {
                        "id": "id-cho-1",
                        "identifier": "CHO-1",
                        "title": "Subtask 1",
                        "state": {"name": "Done", "type": "completed"},
                        "parent": {"id": "id-cho-2", "identifier": "CHO-2"},
                        "children": {"nodes": []},
                    },
                    {
                        "id": "id-cho-2",
                        "identifier": "CHO-2",
                        "title": "Settled Parent",
                        "state": {"name": "Done", "type": "completed"},
                        "parent": None,
                        "children": {
                            "nodes": [
                                {
                                    "id": "id-cho-1",
                                    "identifier": "CHO-1",
                                    "state": {"name": "Done", "type": "completed"},
                                    "archivedAt": None,
                                },
                                {
                                    "id": "id-cho-3",
                                    "identifier": "CHO-3",
                                    "state": {"name": "Done", "type": "completed"},
                                    "archivedAt": "2026-10-20T00:00:00Z",
                                },
                            ]
                        },
                    },
                    {
                        "id": "id-cho-4",
                        "identifier": "CHO-4",
                        "title": "Unsettled Parent",
                        "state": {"name": "Done", "type": "completed"},
                        "parent": None,
                        "children": {
                            "nodes": [
                                {
                                    "id": "id-cho-5",
                                    "identifier": "CHO-5",
                                    "title": "Active Child",
                                    "state": {"name": "Todo", "type": "unstarted"},
                                    "archivedAt": None,
                                }
                            ]
                        },
                    },
                ],
            }
        }
        page2 = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": [
                    {
                        "id": "id-cho-6",
                        "identifier": "CHO-6",
                        "title": "Standalone Canceled",
                        "state": {"name": "Canceled", "type": "canceled"},
                        "parent": None,
                        "children": {"nodes": []},
                    }
                ],
            }
        }

        self.bridge.execute_query = AsyncMock(side_effect=[page1, page2])

        candidates = await self.bridge.get_archivable_candidates(team_key="CHO")
        self.assertEqual(self.bridge.execute_query.call_count, 2)

        # 4 total matched across both pages
        self.assertEqual(len(candidates["all_matched"]), 4)

        # CHO-4 should be skipped because of child CHO-5 in Todo
        skipped = candidates["skipped_parents"]
        self.assertEqual(len(skipped), 1)
        self.assertEqual(skipped[0]["identifier"], "CHO-4")
        self.assertEqual(skipped[0]["unsettled_children_count"], 1)
        self.assertEqual(skipped[0]["unsettled_children"][0]["identifier"], "CHO-5")

        # Eligible issues should be CHO-1 (subtask), CHO-6 (standalone), CHO-2 (settled parent)
        eligible = candidates["eligible"]
        self.assertEqual(len(eligible), 3)

        # Ordering check: subtask first, standalone next, settled parent last
        self.assertEqual(eligible[0]["identifier"], "CHO-1")  # subtask (has parent, no children)
        self.assertEqual(eligible[1]["identifier"], "CHO-6")  # standalone (no parent, no children)
        self.assertEqual(eligible[2]["identifier"], "CHO-2")  # settled parent (has children)

    async def test_get_done_and_canceled_issues_convenience(self) -> None:
        mock_candidates = {
            "eligible": [{"identifier": "CHO-1"}, {"identifier": "CHO-2"}],
            "skipped_parents": [{"identifier": "CHO-3"}],
            "all_matched": [{"identifier": "CHO-1"}, {"identifier": "CHO-2"}, {"identifier": "CHO-3"}],
        }
        self.bridge.get_archivable_candidates = AsyncMock(return_value=mock_candidates)

        # only_eligible=True
        res_eligible = await self.bridge.get_done_and_canceled_issues(only_eligible=True)
        self.assertEqual(len(res_eligible), 2)
        self.assertEqual([x["identifier"] for x in res_eligible], ["CHO-1", "CHO-2"])

        # only_eligible=False
        res_all = await self.bridge.get_done_and_canceled_issues(only_eligible=False)
        self.assertEqual(len(res_all), 3)
        self.assertEqual([x["identifier"] for x in res_all], ["CHO-1", "CHO-2", "CHO-3"])

    async def test_get_archivable_candidates_network_error_fails_loudly(self) -> None:
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("Linear GraphQL API 502 Bad Gateway")
        )
        with self.assertRaises(LinearBridgeError) as ctx:
            await self.bridge.get_archivable_candidates(team_key="CHO")
        self.assertIn("502 Bad Gateway", str(ctx.exception))


class TestLinearBridgeBatchArchiving(unittest.IsolatedAsyncioTestCase):
    """Test batch archiving helper execution, dry runs, and error isolation."""

    def setUp(self) -> None:
        self.bridge = LinearBridge(api_key="lin_api_mock_test_key_12345")

    async def test_archive_done_and_canceled_issues_dry_run(self) -> None:
        mock_candidates = {
            "eligible": [
                {"id": "id-1", "identifier": "CHO-1"},
                {"id": "id-2", "identifier": "CHO-2"},
            ],
            "skipped_parents": [{"id": "id-3", "identifier": "CHO-3"}],
            "all_matched": [
                {"id": "id-1", "identifier": "CHO-1"},
                {"id": "id-2", "identifier": "CHO-2"},
                {"id": "id-3", "identifier": "CHO-3"},
            ],
        }
        self.bridge.get_archivable_candidates = AsyncMock(return_value=mock_candidates)
        self.bridge.archive_issue = AsyncMock()

        summary = await self.bridge.archive_done_and_canceled_issues(dry_run=True)
        self.assertTrue(summary["dry_run"])
        self.assertEqual(summary["archived_count"], 2)
        self.assertEqual(summary["archived_identifiers"], ["CHO-1", "CHO-2"])
        self.assertEqual(summary["archived_ids"], ["id-1", "id-2"])
        self.assertEqual(len(summary["skipped_parents"]), 1)
        self.assertEqual(summary["errors"], [])
        self.bridge.archive_issue.assert_not_called()

    async def test_archive_done_and_canceled_issues_live_with_partial_failure(self) -> None:
        mock_candidates = {
            "eligible": [
                {"id": "id-1", "identifier": "CHO-1"},
                {"id": "id-2", "identifier": "CHO-2"},
                {"id": "id-3", "identifier": "CHO-3"},
            ],
            "skipped_parents": [],
            "all_matched": [
                {"id": "id-1", "identifier": "CHO-1"},
                {"id": "id-2", "identifier": "CHO-2"},
                {"id": "id-3", "identifier": "CHO-3"},
            ],
        }
        self.bridge.get_archivable_candidates = AsyncMock(return_value=mock_candidates)

        # id-1 succeeds, id-2 returns False, id-3 raises exception
        self.bridge.archive_issue = AsyncMock(
            side_effect=[True, False, LinearBridgeError("Network connection reset")]
        )

        summary = await self.bridge.archive_done_and_canceled_issues(dry_run=False)
        self.assertFalse(summary["dry_run"])
        self.assertEqual(summary["archived_count"], 1)
        self.assertEqual(summary["archived_identifiers"], ["CHO-1"])
        self.assertEqual(summary["archived_ids"], ["id-1"])
        self.assertEqual(len(summary["errors"]), 2)

        err_ids = [e["id"] for e in summary["errors"]]
        self.assertIn("id-2", err_ids)
        self.assertIn("id-3", err_ids)

    async def test_archive_done_and_canceled_issues_with_limit(self) -> None:
        mock_candidates = {
            "eligible": [
                {"id": "id-1", "identifier": "CHO-1"},
                {"id": "id-2", "identifier": "CHO-2"},
                {"id": "id-3", "identifier": "CHO-3"},
            ],
            "skipped_parents": [],
            "all_matched": [],
        }
        self.bridge.get_archivable_candidates = AsyncMock(return_value=mock_candidates)
        self.bridge.archive_issue = AsyncMock(return_value=True)

        summary = await self.bridge.archive_done_and_canceled_issues(dry_run=False, limit=2)
        self.assertEqual(summary["archived_count"], 2)
        self.assertEqual(summary["archived_identifiers"], ["CHO-1", "CHO-2"])
        self.assertEqual(self.bridge.archive_issue.call_count, 2)

    async def test_archive_done_and_canceled_issues_parent_child_safety(self) -> None:
        """
        Verify that batch archiving honors parent/child safety:
        Unsettled parents are skipped and NEVER passed to archive_issue,
        while settled subtasks and standalone issues are archived.
        """
        page = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": [
                    {
                        "id": "11111111-1111-1111-1111-111111111111",
                        "identifier": "CHO-101",
                        "title": "Subtask Done",
                        "state": {"name": "Done", "type": "completed"},
                        "parent": {"id": "22222222-2222-2222-2222-222222222222", "identifier": "CHO-100"},
                        "children": {"nodes": []},
                    },
                    {
                        "id": "22222222-2222-2222-2222-222222222222",
                        "identifier": "CHO-100",
                        "title": "Parent with Active Child",
                        "state": {"name": "Done", "type": "completed"},
                        "parent": None,
                        "children": {
                            "nodes": [
                                {
                                    "id": "11111111-1111-1111-1111-111111111111",
                                    "identifier": "CHO-101",
                                    "state": {"name": "Done", "type": "completed"},
                                    "archivedAt": None,
                                },
                                {
                                    "id": "33333333-3333-3333-3333-333333333333",
                                    "identifier": "CHO-102",
                                    "state": {"name": "In Progress", "type": "started"},
                                    "archivedAt": None,
                                },
                            ]
                        },
                    },
                ],
            }
        }
        self.bridge.execute_query = AsyncMock(
            side_effect=[
                page,  # get_archivable_candidates
                {"issueArchive": {"success": True, "entity": {"id": "11111111-1111-1111-1111-111111111111"}}},  # archive CHO-101
            ]
        )

        summary = await self.bridge.archive_done_and_canceled_issues(dry_run=False)

        # CHO-101 was archived
        self.assertEqual(summary["archived_count"], 1)
        self.assertEqual(summary["archived_identifiers"], ["CHO-101"])

        # CHO-100 was skipped due to unsettled child CHO-102
        self.assertEqual(len(summary["skipped_parents"]), 1)
        skipped = summary["skipped_parents"][0]
        self.assertEqual(skipped["identifier"], "CHO-100")
        self.assertEqual(skipped["unsettled_children_count"], 1)
        self.assertEqual(skipped["unsettled_children"][0]["identifier"], "CHO-102")

        # Confirm id-parent was NEVER passed to archive_issue mutation
        archive_calls = [
            call for call in self.bridge.execute_query.call_args_list
            if "mutation ArchiveIssue" in call[0][0]
        ]
        self.assertEqual(len(archive_calls), 1)
        self.assertEqual(archive_calls[0][0][1]["id"], "11111111-1111-1111-1111-111111111111")


class TestLinearBridgeWorkspaceQuotaStatus(unittest.IsolatedAsyncioTestCase):
    """Test active issue counting and 250 free-tier quota ceiling evaluation."""

    def setUp(self) -> None:
        self.bridge = LinearBridge(api_key="lin_api_mock_test_key_12345")

    async def test_get_active_issue_count_fast_path(self) -> None:
        mock_teams = {
            "teams": {
                "nodes": [
                    {"id": "team-1", "key": "CHO", "name": "Chorned", "issueCount": 162},
                    {"id": "team-2", "key": "DEV", "name": "Developers", "issueCount": 18},
                ]
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_teams)

        # Workspace-wide sum
        total_count = await self.bridge.get_active_issue_count()
        self.assertEqual(total_count, 180)

        # Filtered by team
        cho_count = await self.bridge.get_active_issue_count(team_key="CHO")
        self.assertEqual(cho_count, 162)

    async def test_get_active_issue_count_fallback_on_fast_path_error(self) -> None:
        # Fast path fails, falls back to paginating issues
        fallback_page = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": [{"id": "1"}, {"id": "2"}, {"id": "3"}],
            }
        }
        self.bridge.execute_query = AsyncMock(side_effect=[Exception("Query error"), fallback_page])

        count = await self.bridge.get_active_issue_count()
        self.assertEqual(count, 3)

    async def test_get_workspace_quota_status_under_threshold(self) -> None:
        # Mock active issues list: 10 issues total, 6 Done, 1 Canceled, 3 Todo
        nodes = []
        for i in range(6):
            nodes.append({
                "id": f"done-{i}",
                "identifier": f"CHO-{i}",
                "state": {"name": "Done", "type": "completed"},
                "project": {"name": "Golem_Brain"},
            })
        nodes.append({
            "id": "canc-1",
            "identifier": "CHO-10",
            "state": {"name": "Canceled", "type": "canceled"},
            "project": {"name": "Golem_Brain"},
        })
        for i in range(3):
            nodes.append({
                "id": f"todo-{i}",
                "identifier": f"CHO-{20+i}",
                "state": {"name": "Todo", "type": "unstarted"},
                "project": {"name": "Vibe Coding Ideas"},
            })

        mock_data = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": nodes,
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_data)

        status = await self.bridge.get_workspace_quota_status(threshold=200, limit=250)
        self.assertEqual(status["active_count"], 10)
        self.assertEqual(status["limit"], 250)
        self.assertEqual(status["threshold"], 200)
        self.assertEqual(status["headroom"], 240)
        self.assertFalse(status["is_near_limit"])
        self.assertFalse(status["is_at_limit"])
        self.assertEqual(status["archivable_count"], 7)  # 6 Done + 1 Canceled
        self.assertEqual(status["breakdown_by_state"]["Done"], 6)
        self.assertEqual(status["breakdown_by_state"]["Todo"], 3)
        self.assertEqual(status["breakdown_by_state_type"]["completed"], 6)
        self.assertEqual(status["breakdown_by_project"]["Golem_Brain"], 7)
        self.assertEqual(status["breakdown_by_project"]["Vibe Coding Ideas"], 3)

    async def test_get_workspace_quota_status_near_and_at_limit(self) -> None:
        # Near limit: 205 issues
        nodes_near = [
            {
                "id": f"id-{i}",
                "identifier": f"CHO-{i}",
                "state": {"name": "In Progress", "type": "started"},
                "project": None,
            }
            for i in range(205)
        ]
        mock_data_near = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": nodes_near,
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_data_near)

        status = await self.bridge.get_workspace_quota_status(threshold=200, limit=250)
        self.assertEqual(status["active_count"], 205)
        self.assertEqual(status["headroom"], 45)
        self.assertTrue(status["is_near_limit"])
        self.assertFalse(status["is_at_limit"])
        self.assertEqual(status["breakdown_by_project"]["No Project"], 205)

        # At limit: 250 issues
        nodes_at = nodes_near + [
            {
                "id": f"id-extra-{i}",
                "identifier": f"CHO-extra-{i}",
                "state": {"name": "Done", "type": "completed"},
                "project": None,
            }
            for i in range(45)
        ]
        mock_data_at = {
            "issues": {
                "pageInfo": {"hasNextPage": False, "endCursor": None},
                "nodes": nodes_at,
            }
        }
        self.bridge.execute_query = AsyncMock(return_value=mock_data_at)

        status_at = await self.bridge.get_workspace_quota_status(threshold=200, limit=250)
        self.assertEqual(status_at["active_count"], 250)
        self.assertEqual(status_at["headroom"], 0)
        self.assertTrue(status_at["is_near_limit"])
        self.assertTrue(status_at["is_at_limit"])

    async def test_get_workspace_quota_status_custom_thresholds(self) -> None:
        """Verify get_workspace_quota_status respects custom threshold and limit values."""
        nodes = [
            {"id": f"id-{i}", "identifier": f"CHO-{i}", "state": {"name": "In Progress", "type": "started"}, "project": None}
            for i in range(120)
        ]
        self.bridge.execute_query = AsyncMock(
            return_value={"issues": {"pageInfo": {"hasNextPage": False}, "nodes": nodes}}
        )

        status = await self.bridge.get_workspace_quota_status(threshold=100, limit=150)
        self.assertEqual(status["active_count"], 120)
        self.assertEqual(status["threshold"], 100)
        self.assertEqual(status["limit"], 150)
        self.assertEqual(status["headroom"], 30)
        self.assertTrue(status["is_near_limit"])
        self.assertFalse(status["is_at_limit"])


class TestLinearBridgeModuleConvenienceWrappers(unittest.IsolatedAsyncioTestCase):
    """Test top-level convenience functions invoking LinearBridge instance methods."""

    async def test_module_wrappers_delegate_to_bridge(self) -> None:
        mock_bridge = MagicMock(spec=LinearBridge)
        mock_bridge.archive_issue = AsyncMock(return_value=True)
        mock_bridge.get_done_and_canceled_issues = AsyncMock(return_value=[{"id": "1"}])
        mock_bridge.archive_done_and_canceled_issues = AsyncMock(return_value={"archived_count": 1})
        mock_bridge.get_active_issue_count = AsyncMock(return_value=162)
        mock_bridge.get_workspace_quota_status = AsyncMock(return_value={"active_count": 162})

        # Test archive_issue wrapper
        res1 = await archive_issue("CHO-1", trash=True, bridge=mock_bridge)
        self.assertTrue(res1)
        mock_bridge.archive_issue.assert_called_once_with("CHO-1", trash=True)

        # Test get_done_and_canceled_issues wrapper
        res2 = await get_done_and_canceled_issues(team_key="CHO", only_eligible=False, bridge=mock_bridge)
        self.assertEqual(res2, [{"id": "1"}])
        mock_bridge.get_done_and_canceled_issues.assert_called_once_with(team_key="CHO", only_eligible=False)

        # Test archive_done_and_canceled_issues wrapper
        res3 = await archive_done_and_canceled_issues(team_key="CHO", dry_run=True, limit=10, bridge=mock_bridge)
        self.assertEqual(res3, {"archived_count": 1})
        mock_bridge.archive_done_and_canceled_issues.assert_called_once_with(team_key="CHO", dry_run=True, limit=10)

        # Test get_active_issue_count wrapper
        res4 = await get_active_issue_count(team_key="CHO", bridge=mock_bridge)
        self.assertEqual(res4, 162)
        mock_bridge.get_active_issue_count.assert_called_once_with(team_key="CHO")

        # Test get_workspace_quota_status wrapper
        res5 = await get_workspace_quota_status(threshold=180, limit=250, team_key="CHO", bridge=mock_bridge)
        self.assertEqual(res5, {"active_count": 162})
        mock_bridge.get_workspace_quota_status.assert_called_once_with(threshold=180, limit=250, team_key="CHO")


class TestLinearBridgeGetAndSearchIssues(unittest.IsolatedAsyncioTestCase):
    """Test LinearBridge.get_issue() and LinearBridge.search_issues()."""

    def setUp(self) -> None:
        self.bridge = LinearBridge(api_key="lin_api_mock_test_key_12345")

    async def test_get_issue_by_identifier_full_details(self) -> None:
        mock_node = {
            "id": "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee",
            "identifier": "CHO-520",
            "title": "Audit cross-project Linear lookup",
            "description": "Full issue specification here.",
            "url": "https://linear.app/cho/issue/CHO-520",
            "createdAt": "2026-11-01T10:00:00Z",
            "updatedAt": "2026-11-26T12:00:00Z",
            "priority": 2,
            "state": {"id": "st-1", "name": "In Progress", "type": "started"},
            "team": {"id": "tm-1", "key": "CHO", "name": "Chief Ops"},
            "project": {"id": "pr-1", "name": "OtherProject"},
            "assignee": {"id": "u-1", "name": "Hermes", "displayName": "Hermes", "email": "hermes.horned@gmail.com"},
            "labels": {"nodes": [{"id": "l-1", "name": "backend", "color": "#fff"}, {"id": "l-2", "name": "p1", "color": "#f00"}]},
            "parent": {"id": "p-1", "identifier": "CHO-500", "title": "Parent Epic"},
            "children": {
                "nodes": [
                    {
                        "id": "c-1",
                        "identifier": "CHO-521",
                        "title": "Subtask 1",
                        "url": "https://linear.app/cho/issue/CHO-521",
                        "state": {"id": "st-2", "name": "Done", "type": "completed"},
                    }
                ]
            },
            "comments": {
                "nodes": [
                    {
                        "id": "cm-1",
                        "body": "Initial context note.",
                        "createdAt": "2026-11-20T09:00:00Z",
                        "user": {"name": "Carl", "displayName": "Carl"},
                    }
                ]
            },
        }
        self.bridge.execute_query = AsyncMock(return_value={"issue": mock_node})

        res = await self.bridge.get_issue("cho-520")
        self.assertTrue(res["ok"])
        self.assertEqual(res["id"], "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee")
        self.assertEqual(res["identifier"], "CHO-520")
        self.assertEqual(res["title"], "Audit cross-project Linear lookup")
        self.assertEqual(res["description"], "Full issue specification here.")
        self.assertEqual(res["url"], "https://linear.app/cho/issue/CHO-520")
        self.assertEqual(res["createdAt"], "2026-11-01T10:00:00Z")
        self.assertEqual(res["updatedAt"], "2026-11-26T12:00:00Z")
        self.assertEqual(res["priority"], 2)
        self.assertEqual(res["state"], {"name": "In Progress", "type": "started"})
        self.assertEqual(res["team"], {"key": "CHO", "name": "Chief Ops"})
        self.assertEqual(res["project"], {"id": "pr-1", "name": "OtherProject"})
        self.assertEqual(res["assignee"], {"name": "Hermes", "email": "hermes.horned@gmail.com"})
        self.assertEqual(res["labels"], ["backend", "p1"])
        self.assertEqual(res["parent"], {"id": "p-1", "identifier": "CHO-500", "title": "Parent Epic"})
        self.assertEqual(len(res["subtasks"]), 1)
        self.assertEqual(res["subtasks"][0]["identifier"], "CHO-521")
        self.assertEqual(res["subtasks"][0]["state"], {"name": "Done", "type": "completed"})
        self.assertEqual(res["children"], res["subtasks"])
        self.assertEqual(len(res["comments"]), 1)
        self.assertEqual(res["comments"][0]["author"], "Carl")
        self.assertEqual(res["comments"][0]["body"], "Initial context note.")

        args, _ = self.bridge.execute_query.call_args
        self.assertEqual(args[1]["id"], "CHO-520")
        self.assertEqual(args[1]["commentLimit"], 10)

    async def test_get_issue_by_uuid_preserves_case(self) -> None:
        issue_uuid = "11111111-2222-3333-4444-555555555555"
        self.bridge.execute_query = AsyncMock(
            return_value={
                "issue": {
                    "id": issue_uuid,
                    "identifier": "ENG-42",
                    "title": "UUID lookup",
                    "state": {"name": "Todo", "type": "unstarted"},
                }
            }
        )
        res = await self.bridge.get_issue(issue_uuid)
        self.assertTrue(res["ok"])
        self.assertEqual(res["id"], issue_uuid)
        self.assertEqual(res["identifier"], "ENG-42")
        args, _ = self.bridge.execute_query.call_args
        self.assertEqual(args[1]["id"], issue_uuid)

    async def test_get_issue_comments_limit(self) -> None:
        comments = [
            {"id": f"cm-{i}", "body": f"Comment {i}", "createdAt": f"2026-11-2{i}T00:00:00Z", "user": {"name": "Carl"}}
            for i in range(5)
        ]
        self.bridge.execute_query = AsyncMock(
            return_value={
                "issue": {
                    "id": "id-1",
                    "identifier": "CHO-520",
                    "title": "With comments",
                    "state": {"name": "Todo", "type": "unstarted"},
                    "comments": {"nodes": comments},
                }
            }
        )
        res = await self.bridge.get_issue("CHO-520", max_comments=2)
        self.assertTrue(res["ok"])
        self.assertEqual(len(res["comments"]), 2)
        self.assertEqual([c["id"] for c in res["comments"]], ["cm-3", "cm-4"])
        args, _ = self.bridge.execute_query.call_args
        self.assertEqual(args[1]["commentLimit"], 2)

        res_zero = await self.bridge.get_issue("CHO-520", max_comments=0)
        self.assertTrue(res_zero["ok"])
        self.assertEqual(res_zero["comments"], [])

    async def test_get_issue_not_found_variants(self) -> None:
        # 1. Empty string does not hit API
        self.bridge.execute_query = AsyncMock()
        res_empty = await self.bridge.get_issue("   ")
        self.assertFalse(res_empty["ok"])
        self.assertEqual(res_empty["error"], "NOT_FOUND")
        self.bridge.execute_query.assert_not_called()

        # 2. Null issue payload
        self.bridge.execute_query = AsyncMock(return_value={"issue": None})
        res_null = await self.bridge.get_issue("CHO-99999")
        self.assertFalse(res_null["ok"])
        self.assertEqual(res_null["error"], "NOT_FOUND")
        self.assertEqual(res_null["identifier"], "CHO-99999")

        # 3. GraphQL Entity not found error
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("Linear GraphQL error: [{'message': 'Entity not found: Issue'}]")
        )
        res_gql = await self.bridge.get_issue("CHO-88888")
        self.assertFalse(res_gql["ok"])
        self.assertEqual(res_gql["error"], "NOT_FOUND")

    async def test_get_issue_api_errors_propagate_loudly(self) -> None:
        # HTTP 500 error must NOT be converted to NOT_FOUND
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("HTTP 500 from Linear API: Internal Server Error")
        )
        with self.assertRaises(LinearBridgeError):
            await self.bridge.get_issue("CHO-520")

        # Auth GraphQL error must NOT be converted to NOT_FOUND
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("Linear GraphQL error: [{'message': 'Authentication required - entity not found'}]")
        )
        with self.assertRaises(LinearBridgeError):
            await self.bridge.get_issue("CHO-520")

    async def test_search_issues_matching_results(self) -> None:
        self.bridge.execute_query = AsyncMock(
            return_value={
                "searchIssues": {
                    "nodes": [
                        {
                            "id": "id-1",
                            "identifier": "CHO-520",
                            "title": "Podcast pipeline audit",
                            "description": "Verify long format audio",
                            "url": "https://linear.app/cho/issue/CHO-520",
                            "updatedAt": "2026-11-25T10:00:00Z",
                            "priority": 3,
                            "state": {"name": "In Progress", "type": "started"},
                            "team": {"key": "CHO", "name": "Chief Ops"},
                            "project": {"id": "p-1", "name": "Media"},
                            "assignee": {"name": "Hermes", "email": "hermes.horned@gmail.com"},
                            "labels": {"nodes": [{"name": "audio"}]},
                            "parent": None,
                        }
                    ]
                }
            }
        )
        results = await self.bridge.search_issues("podcast", limit=5)
        self.assertEqual(len(results), 1)
        self.assertEqual(results[0]["identifier"], "CHO-520")
        self.assertEqual(results[0]["project"], {"id": "p-1", "name": "Media"})
        self.assertEqual(results[0]["labels"], ["audio"])
        args, _ = self.bridge.execute_query.call_args
        self.assertEqual(args[1], {"term": "podcast", "first": 5})

    async def test_search_issues_empty_and_blank(self) -> None:
        self.bridge.execute_query = AsyncMock()
        self.assertEqual(await self.bridge.search_issues("   "), [])
        self.bridge.execute_query.assert_not_called()

        self.bridge.execute_query = AsyncMock(return_value={"searchIssues": {"nodes": []}})
        self.assertEqual(await self.bridge.search_issues("nonexistent-topic"), [])

    async def test_search_issues_schema_fallback_and_api_error(self) -> None:
        # Schema fallback triggers ONLY when searchIssues is an unknown field
        self.bridge.execute_query = AsyncMock(
            side_effect=[
                LinearBridgeError('Linear GraphQL error: [{"message": "Cannot query field \\"searchIssues\\" on type \\"Query\\"."}]'),
                {
                    "issues": {
                        "nodes": [
                            {
                                "id": "id-2",
                                "identifier": "ENG-77",
                                "title": "Fallback match",
                                "state": {"name": "Todo", "type": "unstarted"},
                            }
                        ]
                    }
                },
            ]
        )
        res = await self.bridge.search_issues("fallback", limit=3)
        self.assertEqual(len(res), 1)
        self.assertEqual(res[0]["identifier"], "ENG-77")
        self.assertEqual(self.bridge.execute_query.await_count, 2)

        # Real API / HTTP errors propagate loudly without fallback
        self.bridge.execute_query = AsyncMock(
            side_effect=LinearBridgeError("HTTP 401 from Linear API: Unauthorized")
        )
        with self.assertRaises(LinearBridgeError):
            await self.bridge.search_issues("podcast")


if __name__ == "__main__":
    unittest.main()
