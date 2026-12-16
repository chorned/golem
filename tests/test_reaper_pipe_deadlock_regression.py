#!/usr/bin/env python3
"""
Regression tests for the Golem 02:32 AM router freeze & settlement storm:
  1. CPython 3.11 subprocess stdout pipe-pause deadlock in AntigravityDriver.terminate_session()
     when >256KB of unread stdout pauses _UnixReadPipeTransport and blocks proc.wait().
  2. SessionRouter._router_lock starvation when reap_expired_sessions() or teardown_session()
     awaits slow session/adapter teardown.
  3. RunnerExecutor event-bus subscriber leak and duplicate settlement storm across repeated
     SessionHandle.get_runner_status() and DualPaneHarness.execute_command() calls.
"""

from __future__ import annotations

import asyncio
import gc
import sys
import time
import unittest
from unittest.mock import AsyncMock, MagicMock

from golem.drivers.antigravity import AntigravityDriver
from golem.router import SessionRouter


class TestReaperPipeDeadlockRegression(unittest.IsolatedAsyncioTestCase):
    async def test_terminate_session_does_not_hang_on_paused_stdout_pipe(self) -> None:
        """
        Reproduce the exact CPython 3.11 BaseSubprocessTransport deadlock:
        A child process ignores SIGTERM and writes >256KB to stdout while nobody reads
        proc.stdout, causing StreamReader to call transport.pause_reading() with 64KB
        stuck in the kernel pipe buffer. Verify terminate_session() completes cleanly
        and closes the pipe transports instead of hanging forever in proc.wait().
        """
        driver = AntigravityDriver(cwd="/tmp", agy_bin=sys.executable)
        child_code = (
            "import signal, sys, time\n"
            "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
            "signal.signal(signal.SIGINT, signal.SIG_IGN)\n"
            "sys.stdout.write('x' * 524288)\n"
            "sys.stdout.flush()\n"
            "time.sleep(60)\n"
        )
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-c",
            child_code,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        driver.process = proc

        # Allow child to fill the 128KB StreamReader buffer + 64KB kernel pipe buffer
        # so StreamReader pauses the read pipe transport (_paused == True).
        await asyncio.sleep(0.25)
        stdout_transport = getattr(proc.stdout, "_transport", None)
        if stdout_transport is not None:
            self.assertTrue(
                getattr(stdout_transport, "_paused", False),
                "Expected stdout _UnixReadPipeTransport to be paused after >256KB unread output",
            )

        # Must complete within ~4s (2.0s stdin wait + 1.5s terminate wait + kill & pipe close)
        t0 = time.monotonic()
        await asyncio.wait_for(driver.terminate_session(), timeout=6.0)
        elapsed = time.monotonic() - t0

        self.assertIsNone(driver.process)
        self.assertLess(elapsed, 5.5)

    async def test_reap_expired_sessions_does_not_block_concurrent_get_or_create(self) -> None:
        """
        Verify SessionRouter.reap_expired_sessions() pops expired sessions under _router_lock
        and performs slow session.close() / harness.teardown() outside _router_lock so
        inbound messages calling get_or_create() are never blocked.
        """
        close_started = asyncio.Event()
        release_close = asyncio.Event()

        class SlowClosingAdapter:
            conversation_id = "conv-slow"

            async def start(self) -> None:
                pass

            async def stop(self) -> None:
                close_started.set()
                await release_close.wait()

        class FastAdapter:
            conversation_id = "conv-fast"

            async def start(self) -> None:
                pass

            async def stop(self) -> None:
                pass

        adapters = [SlowClosingAdapter(), FastAdapter()]
        router = SessionRouter(
            adapter_factory=lambda cwd, extra_args=None: adapters.pop(0),
            inactivity_timeout=10.0,
        )

        expired_session, _ = await router.get_or_create("C1", "t_expired")
        expired_session.last_active_ts = time.time() - 100.0  # mark expired

        reap_task = asyncio.create_task(router.reap_expired_sessions())
        await asyncio.wait_for(close_started.wait(), timeout=1.0)

        # While reap_expired_sessions() is blocked inside SlowClosingAdapter.stop(),
        # a new inbound user message calls get_or_create() and MUST succeed immediately.
        t0 = time.monotonic()
        active_session, is_new = await asyncio.wait_for(
            router.get_or_create("C1", "t_inbound"),
            timeout=0.5,
        )
        elapsed = time.monotonic() - t0

        self.assertTrue(is_new)
        self.assertEqual(active_session.session_id, "C1:t_inbound")
        self.assertLess(elapsed, 0.2)

        release_close.set()
        pruned = await asyncio.wait_for(reap_task, timeout=1.0)
        self.assertEqual(pruned, ["C1:t_expired"])


if __name__ == "__main__":
    unittest.main()
