import asyncio
import json
import os
import signal
import subprocess
import time
import unittest

from golem.drivers.antigravity import AntigravityDriver
from golem.runner import (
    RunnerExecutor,
    async_reap_process_tree,
    read_stream_with_teardown,
    reap_process_tree,
)


def _pid_exists(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        # Check if zombie
        stat_path = f"/proc/{pid}/stat"
        if os.path.exists(stat_path):
            with open(stat_path, "r", encoding="utf-8") as f:
                stat_text = f.read()
            # Format: pid (comm) state ...
            after_comm = stat_text.rsplit(")", 1)[-1].split()
            if after_comm and after_comm[0] == "Z":
                return False
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


class TestRunnerProcessTeardown(unittest.IsolatedAsyncioTestCase):
    """
    Component 1 Verification:
    - Process group launch (start_new_session=True / os.setsid)
    - Explicit process group teardown (reap_process_tree / async_reap_process_tree)
    - Pipe deadlock defense when a child process inherits stdout/stderr
    - Stream idle timeout when a child hangs silently with zero bytes emitted
    """

    async def test_background_child_holding_stdout_does_not_deadlock(self):
        """
        Spec 4.1: Spawn a command that backgrounds a process holding stdout:
        `bash -c "sleep 100 >&1 & exit 0"` (plus echoing child PID for verification).
        Verify that the stream reader does not deadlock, reaps the background sleep,
        and exits within <2 seconds.
        """
        start = time.monotonic()
        proc = await asyncio.create_subprocess_exec(
            "bash",
            "-c",
            "sleep 100 >&1 & echo $!; exit 0",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )

        stdout_bytes, stderr_bytes = await asyncio.wait_for(
            read_stream_with_teardown(proc, timeout=10.0, idle_timeout=5.0),
            timeout=2.0,
        )
        elapsed = time.monotonic() - start

        self.assertLess(elapsed, 2.0, f"Stream reader took {elapsed:.2f}s (expected < 2.0s)")

        child_pid_str = stdout_bytes.decode("utf-8", errors="replace").strip().splitlines()[0]
        child_pid = int(child_pid_str)

        # Allow brief kernel cleanup window after SIGTERM/SIGKILL to process group
        await asyncio.sleep(0.05)
        self.assertFalse(
            _pid_exists(child_pid),
            f"Lingering background child sleep (PID {child_pid}) was not reaped!",
        )

    def test_sync_reap_process_tree_kills_entire_process_group(self):
        """Verify synchronous reap_process_tree terminates leader and backgrounded children."""
        proc = subprocess.Popen(
            ["bash", "-c", "sleep 100 & echo $!; wait"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        assert proc.stdout is not None
        child_pid_line = proc.stdout.readline().decode("utf-8").strip()
        child_pid = int(child_pid_line)

        self.assertTrue(_pid_exists(child_pid))
        reap_process_tree(proc, timeout=1.0)
        time.sleep(0.05)

        self.assertIsNotNone(proc.poll())
        self.assertFalse(
            _pid_exists(child_pid),
            f"Child process {child_pid} survived reap_process_tree()",
        )

    async def test_stream_idle_timeout_reaps_silent_hanging_process(self):
        """
        Spec Component 1.3: Verify stream idle timeout triggers when zero bytes are emitted
        and no heartbeat occurs within idle_timeout, reaping the process group instead of hanging.
        """
        start = time.monotonic()
        proc = await asyncio.create_subprocess_exec(
            "bash",
            "-c",
            "sleep 100 >&1 & echo $!; sleep 100",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )

        with self.assertRaises(asyncio.TimeoutError):
            await asyncio.wait_for(
                read_stream_with_teardown(proc, timeout=30.0, idle_timeout=0.35),
                timeout=2.0,
            )
        elapsed = time.monotonic() - start

        self.assertLess(elapsed, 2.0)
        self.assertIsNotNone(proc.returncode)

    async def test_antigravity_driver_stream_does_not_deadlock_on_orphan_stdout_holder(self):
        """
        Verify AntigravityDriver._stream_turn_impl exits in <2s and reaps background children
        when the agy process spawns a background child holding stdout open and then exits.
        """
        driver = AntigravityDriver(cwd="/tmp")
        payload = json.dumps({
            "event": "step_update",
            "step_update": {
                "step_type": "agent_response",
                "text_delta": "Remote mount fixed on desktop-pc",
            },
        })
        proc = await asyncio.create_subprocess_exec(
            "bash",
            "-c",
            f"read -r _line; echo '{payload}'; sleep 100 >&1 & exit 0",
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            start_new_session=True,
        )
        driver.process = proc

        start = time.monotonic()
        events = []
        async for ev in driver._stream_turn_impl("fix mount"):
            events.append(ev)
        elapsed = time.monotonic() - start

        self.assertLess(elapsed, 2.0, f"AntigravityDriver deadlocked for {elapsed:.2f}s")
        finish_events = [e for e in events if getattr(e, "event_type", None) == "finish"]
        self.assertEqual(len(finish_events), 1)
        self.assertEqual(finish_events[0].status, "SUCCESS")
        self.assertIn("Remote mount fixed on desktop-pc", finish_events[0].response)


if __name__ == "__main__":
    unittest.main()
