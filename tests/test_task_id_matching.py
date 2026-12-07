"""
MeshWeaver - Task ID Demultiplexing & Correlation Tests
Week 3: Reliable Task ID Generation, Response Matching, and Demultiplexing

Validates:
1. End-to-end Task ID preservation (client -> wire -> worker -> wire -> client).
2. Concurrent task execution (5+ tasks over a single AsyncUDPClient instance).
3. Out-of-order response handling (fast task completing before slow task).
4. Calling coroutine cancellation and automatic pending-task cleanup.
5. Unknown / late Task ID handling (safely dropped without listener disruption).
6. Legacy response compatibility:
   - Permitted when exactly one task is pending.
   - Rejected / dropped when multiple tasks are pending.
7. Malformed payload error resilience (listener remains operational).
8. Individual task timeout handling and cleanup.
9. Concurrently dispatched tasks with mixed success and failure outcomes.
10. Send failure cleanup (pending table kept consistent).
"""

from __future__ import annotations

import asyncio
import os
import socket
import pickle
import subprocess
import sys
import time
import unittest
from typing import Any, Dict, List

# Ensure project root is available in sys.path
PROJECT_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from serializer import (
    RESULT_MAGIC_PREFIX,
    deserialize_result,
    deserialize_task,
    serialize_result,
    serialize_task,
)
from udp_client import AsyncUDPClient, TaskResult


# Sample worker functions
def add_numbers(x: int, y: int) -> int:
    return x + y


def slow_task(duration: float, value: Any) -> Any:
    time.sleep(duration)
    return value


def faulty_task(err_msg: str) -> None:
    raise RuntimeError(err_msg)


def division_error_task(a: int) -> float:
    return a / 0


class CustomTransientError(Exception):
    retryable = True


def transient_error_task() -> None:
    raise CustomTransientError("Temporary network unreachable")


class CustomDeterministicError(Exception):
    pass


def deterministic_error_task() -> None:
    raise CustomDeterministicError("Invalid account ID")


class TestTaskIDSerializationUnit(unittest.TestCase):
    """Unit tests for Task ID embedding in serializer.py."""

    def test_serialize_and_deserialize_task_with_task_id(self):
        """Verifies task_id is serialized and retrieved when with_task_id=True."""
        custom_id = "test_custom_id_12345"
        payload = serialize_task(add_numbers, args=(3, 7), task_id=custom_id)
        func, args, kwargs, task_id = deserialize_task(payload, with_task_id=True)
        self.assertEqual(task_id, custom_id)
        self.assertEqual(func(*args, **kwargs), 10)

    def test_deserialize_task_backward_compatibility(self):
        """Verifies deserialize_task returns 3-tuple (func, args, kwargs) by default."""
        payload = serialize_task(add_numbers, args=(2, 3), task_id="abc")
        res = deserialize_task(payload)
        self.assertEqual(len(res), 3)
        func, args, kwargs = res
        self.assertEqual(func(*args, **kwargs), 5)

    def test_serialize_and_deserialize_result_with_task_id(self):
        """Verifies task_id is embedded in result payload and deserialized."""
        custom_id = "result_id_999"
        payload = serialize_result("success_value", status="ok", task_id=custom_id)
        status, value, task_id = deserialize_result(payload, with_task_id=True)
        self.assertEqual(status, "ok")
        self.assertEqual(value, "success_value")
        self.assertEqual(task_id, custom_id)

    def test_deserialize_result_backward_compatibility(self):
        """Verifies deserialize_result returns 2-tuple (status, value) by default."""
        payload = serialize_result(42, status="ok", task_id="tid_xyz")
        res = deserialize_result(payload)
        self.assertEqual(len(res), 2)
        status, value = res
        self.assertEqual(status, "ok")
        self.assertEqual(value, 42)


class TestTaskIDDemuxIntegration(unittest.IsolatedAsyncioTestCase):
    """
    Integration tests verifying response demultiplexing, out-of-order handling,
    and concurrency safety against an actual independent Python worker process.
    """

    @classmethod
    def setUpClass(cls):
        """Spawn an independent worker node running node.py on an ephemeral port."""
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.bind(("127.0.0.1", 0))
            cls.worker_port = s.getsockname()[1]

        env = os.environ.copy()
        python_paths = [PROJECT_ROOT, os.path.join(PROJECT_ROOT, "tests")]
        if "PYTHONPATH" in env:
            python_paths.append(env["PYTHONPATH"])
        env["PYTHONPATH"] = os.pathsep.join(python_paths)

        cls.worker_proc = subprocess.Popen(
            [
                sys.executable,
                "-u",
                os.path.join(PROJECT_ROOT, "node.py"),
                "--host",
                "127.0.0.1",
                "--port",
                str(cls.worker_port),
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )
        time.sleep(0.6)

    @classmethod
    def tearDownClass(cls):
        """Clean up the worker subprocess."""
        if cls.worker_proc and cls.worker_proc.poll() is None:
            cls.worker_proc.terminate()
            try:
                cls.worker_proc.wait(timeout=3.0)
            except subprocess.TimeoutExpired:
                cls.worker_proc.kill()

    async def asyncSetUp(self):
        self.client = AsyncUDPClient("127.0.0.1", self.worker_port, timeout=4.0)
        self.client.start()

    async def asyncTearDown(self):
        self.client.close()

    async def test_task_id_preservation_end_to_end(self):
        """Verifies Task ID is preserved from dispatch to result receipt."""
        custom_id = "test_e2e_id_alpha"
        sent_id = await self.client.send_task(add_numbers, args=(12, 13), task_id=custom_id)
        self.assertEqual(sent_id, custom_id)

        status, value = await self.client.receive_task_result(task_id=custom_id)
        self.assertEqual(status, "ok")
        self.assertEqual(value, 25)
        # Verify pending table is completely empty after completion
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_concurrent_tasks_five_or_more(self):
        """
        Safeguard 4: Five or more concurrent tasks must be supported on the same
        client instance without competing socket readers or response cross-talk.
        """
        task_count = 6
        task_ids = [f"concurrent_task_{i}" for i in range(task_count)]
        expected_results = {task_ids[i]: (i * 10, i * 20, (i * 10) + (i * 20)) for i in range(task_count)}

        async def execute_task_coro(tid: str) -> None:
            a, b, expected = expected_results[tid]
            await self.client.send_task(add_numbers, args=(a, b), task_id=tid)
            status, value = await self.client.receive_task_result(task_id=tid)
            self.assertEqual(status, "ok")
            self.assertEqual(value, expected)

        # Run all 6 tasks concurrently
        await asyncio.gather(*(execute_task_coro(tid) for tid in task_ids))

        # Confirms all records cleaned up
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_out_of_order_responses(self):
        """
        Verifies that out-of-order responses are correctly demultiplexed:
        Task A (slow: 0.25s) and Task B (fast: 0.05s) dispatched concurrently.
        Task B returns first, but each task receives its own matching result.
        """
        completion_order: List[str] = []

        async def run_slow():
            tid = "task_slow_01"
            await self.client.send_task(slow_task, args=(0.25, "SLOW_RESULT"), task_id=tid)
            status, val = await self.client.receive_task_result(task_id=tid)
            completion_order.append(val)
            return val

        async def run_fast():
            await asyncio.sleep(0.02)  # Ensure slow task is sent first
            tid = "task_fast_02"
            await self.client.send_task(slow_task, args=(0.04, "FAST_RESULT"), task_id=tid)
            status, val = await self.client.receive_task_result(task_id=tid)
            completion_order.append(val)
            return val

        res_slow, res_fast = await asyncio.gather(run_slow(), run_fast())
        self.assertEqual(res_slow, "SLOW_RESULT")
        self.assertEqual(res_fast, "FAST_RESULT")
        # FAST_RESULT should have completed before SLOW_RESULT
        self.assertEqual(completion_order, ["FAST_RESULT", "SLOW_RESULT"])
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_coroutine_cancellation_cleans_up_pending_task(self):
        """
        Safeguard 3: When a calling coroutine is cancelled while awaiting a result,
        its entry in _pending_tasks must be cleanly removed.
        """
        tid = "task_to_be_cancelled"
        await self.client.send_task(slow_task, args=(1.0, "SHOULD_NOT_ARRIVE"), task_id=tid)
        self.assertIn(tid, self.client._pending_tasks)

        coro_task = asyncio.create_task(self.client.receive_task_result(task_id=tid))
        await asyncio.sleep(0.05)
        coro_task.cancel()

        with self.assertRaises(asyncio.CancelledError):
            await coro_task

        # Verify task is cleaned up despite cancellation
        self.assertNotIn(tid, self.client._pending_tasks)

    async def test_unknown_task_id_does_not_crash_listener(self):
        """
        Safeguards 1 & 6: Incoming responses with an unknown / unmapped task_id
        must be dropped safely without crashing the background listener.
        """
        # Inject an unsolicited response packet directly into the client's socket using an independent sender
        bogus_payload = serialize_result("unexpected_value", status="ok", task_id="bogus_unknown_tid_999")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(bogus_payload, self.client.sock.getsockname())
        await asyncio.sleep(0.05)

        # Confirm client listener is still active and can process normal tasks
        tid = "task_after_bogus"
        await self.client.send_task(add_numbers, args=(10, 15), task_id=tid)
        status, val = await self.client.receive_task_result(task_id=tid)
        self.assertEqual(status, "ok")
        self.assertEqual(val, 25)

    async def test_legacy_response_single_pending_task(self):
        """
        Safeguard 2: When exactly ONE task is pending, a legacy response without a Task ID
        is accepted via fallback matching.
        """
        loop = asyncio.get_running_loop()
        tid = "single_pending_legacy_test"

        # Register a pending task locally
        fut = loop.create_future()
        self.client._pending_tasks[tid] = fut
        self.client._ensure_listener()

        # Send an un-tagged legacy response packet to client socket
        legacy_payload = serialize_result("legacy_val_ok", status="ok", task_id=None)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(legacy_payload, self.client.sock.getsockname())

        status, val = await self.client.receive_task_result(task_id=tid, timeout=1.0)
        self.assertEqual(status, "ok")
        self.assertEqual(val, "legacy_val_ok")

    async def test_legacy_response_dropped_when_multiple_pending(self):
        """
        Safeguard 2: When MULTIPLE tasks are pending, an un-tagged legacy response
        must be dropped to prevent cross-talk and corruption.
        """
        loop = asyncio.get_running_loop()
        fut1 = loop.create_future()
        fut2 = loop.create_future()
        self.client._pending_tasks["task_A"] = fut1
        self.client._pending_tasks["task_B"] = fut2
        self.client._ensure_listener()

        # Send un-tagged response
        legacy_payload = serialize_result("ambiguous_val", status="ok", task_id=None)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(legacy_payload, self.client.sock.getsockname())
        await asyncio.sleep(0.05)

        # Neither future should be resolved by the ambiguous packet
        self.assertFalse(fut1.done())
        self.assertFalse(fut2.done())

        # Clean up
        self.client._pending_tasks.clear()

    async def test_timeout_cleans_up_pending_task(self):
        """
        Safeguard 3: When a task times out, it raises TimeoutError and is
        promptly removed from the pending tasks registry.
        """
        tid = "task_that_times_out"
        # Send task that takes 0.3s on server but timeout is 0.05s on client
        await self.client.send_task(slow_task, args=(0.3, "LATE"), task_id=tid)
        self.assertIn(tid, self.client._pending_tasks)

        with self.assertRaises(TimeoutError):
            await self.client.receive_task_result(task_id=tid, timeout=0.05)

        # Confirms removal from pending registry
        self.assertNotIn(tid, self.client._pending_tasks)

        # Give worker process time to finish the delayed execution before client closes
        await asyncio.sleep(0.35)

    async def test_independent_error_handling_in_concurrency(self):
        """
        Verifies that when one concurrent task fails with an exception,
        it does not affect another concurrently running successful task.
        """
        async def run_good():
            tid = "task_success"
            await self.client.send_task(add_numbers, args=(100, 200), task_id=tid)
            return await self.client.receive_task_result(task_id=tid)

        async def run_bad():
            tid = "task_failure"
            await self.client.send_task(faulty_task, args=("Critical database failure",), task_id=tid)
            return await self.client.receive_task_result(task_id=tid)

        res_good, res_bad = await asyncio.gather(run_good(), run_bad())
        self.assertEqual(res_good[0], "ok")
        self.assertEqual(res_good[1], 300)

        self.assertEqual(res_bad[0], "error")
        self.assertIn("Critical database failure", str(res_bad[1]))
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_success_response_metadata_propagation(self):
        """Verifies successful response metadata propagation with with_metadata=True."""
        tid = "task_meta_succ_01"
        await self.client.send_task(add_numbers, args=(10, 25), task_id=tid)
        res = await self.client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertIsInstance(res, TaskResult)
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.value, 35)
        self.assertEqual(res.task_id, tid)
        self.assertFalse(res.retryable)
        self.assertIsNone(res.error_type)

        # Verify 5-tuple unpacking works seamlessly
        status, val, task_id, retryable, error_type = res
        self.assertEqual(status, "ok")
        self.assertEqual(val, 35)
        self.assertEqual(task_id, tid)
        self.assertFalse(retryable)
        self.assertIsNone(error_type)

    async def test_application_error_metadata_propagation_retryable_false(self):
        """Verifies ZeroDivisionError propagates with error_type and retryable=False."""
        tid = "task_meta_div_02"
        await self.client.send_task(division_error_task, args=(10,), task_id=tid)
        res = await self.client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertIsInstance(res, TaskResult)
        self.assertEqual(res.status, "error")
        self.assertEqual(res.task_id, tid)
        self.assertEqual(res.error_type, "ZeroDivisionError")
        self.assertFalse(res.retryable)
        self.assertIn("ZeroDivisionError: division by zero", str(res.value))

    async def test_application_error_custom_deterministic_retryable_false(self):
        """Verifies custom exceptions without retryable flag propagate retryable=False."""
        tid = "task_meta_det_03"
        await self.client.send_task(deterministic_error_task, task_id=tid)
        res = await self.client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertEqual(res.status, "error")
        self.assertEqual(res.task_id, tid)
        self.assertEqual(res.error_type, "CustomDeterministicError")
        self.assertFalse(res.retryable)
        self.assertIn("CustomDeterministicError: Invalid account ID", str(res.value))

    async def test_application_error_metadata_propagation_retryable_true(self):
        """Verifies custom exceptions with retryable=True propagate retryable=True."""
        tid = "task_meta_trans_04"
        await self.client.send_task(transient_error_task, task_id=tid)
        res = await self.client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertIsInstance(res, TaskResult)
        self.assertEqual(res.status, "error")
        self.assertEqual(res.task_id, tid)
        self.assertEqual(res.error_type, "CustomTransientError")
        self.assertTrue(res.retryable)
        self.assertIn("CustomTransientError: Temporary network unreachable", str(res.value))

    async def test_legacy_response_envelope_without_metadata_compatibility(self):
        """Verifies backward compatibility when receiving older response envelopes without metadata."""
        tid = "legacy_meta_tid_05"
        fut = asyncio.get_running_loop().create_future()
        self.client._pending_tasks[tid] = fut
        self.client._ensure_listener()

        # Construct raw legacy envelope lacking retryable/error_type keys
        legacy_dict = {
            "type": "result",
            "status": "ok",
            "value": pickle.dumps("legacy_result_value"),
            "task_id": tid,
        }
        legacy_bytes = RESULT_MAGIC_PREFIX + pickle.dumps(legacy_dict)

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(legacy_bytes, self.client.sock.getsockname())

        res = await self.client.receive_task_result(task_id=tid, with_metadata=True)
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.value, "legacy_result_value")
        self.assertEqual(res.task_id, tid)
        self.assertFalse(res.retryable)
        self.assertIsNone(res.error_type)

    async def test_default_receive_task_result_returns_2tuple(self):
        """Verifies receive_task_result returns strictly a 2-tuple when with_metadata=False."""
        tid = "task_2tuple_compat_06"
        await self.client.send_task(transient_error_task, task_id=tid)
        res = await self.client.receive_task_result(task_id=tid)

        self.assertIsInstance(res, tuple)
        self.assertEqual(len(res), 2)
        status, value = res
        self.assertEqual(status, "error")
        self.assertIn("CustomTransientError", str(value))

    async def test_concurrent_tasks_metadata_demultiplexing(self):
        """Verifies concurrent tasks correctly receive their own distinct metadata without cross-talk."""
        tids = [f"concurrent_meta_{i}" for i in range(4)]

        # Dispatch 4 heterogeneous tasks
        await self.client.send_task(add_numbers, args=(1, 2), task_id=tids[0])
        await self.client.send_task(transient_error_task, task_id=tids[1])
        await self.client.send_task(division_error_task, args=(5,), task_id=tids[2])
        await self.client.send_task(add_numbers, args=(10, 20), task_id=tids[3])

        # Receive all concurrently with with_metadata=True
        results = await asyncio.gather(
            *[self.client.receive_task_result(task_id=tid, with_metadata=True) for tid in tids]
        )

        # Task 0: add_numbers -> ok, 3
        self.assertEqual(results[0].status, "ok")
        self.assertEqual(results[0].value, 3)
        self.assertEqual(results[0].task_id, tids[0])
        self.assertFalse(results[0].retryable)
        self.assertIsNone(results[0].error_type)

        # Task 1: transient_error_task -> error, retryable=True
        self.assertEqual(results[1].status, "error")
        self.assertEqual(results[1].task_id, tids[1])
        self.assertTrue(results[1].retryable)
        self.assertEqual(results[1].error_type, "CustomTransientError")

        # Task 2: division_error_task -> error, retryable=False
        self.assertEqual(results[2].status, "error")
        self.assertEqual(results[2].task_id, tids[2])
        self.assertFalse(results[2].retryable)
        self.assertEqual(results[2].error_type, "ZeroDivisionError")

        # Task 3: add_numbers -> ok, 30
        self.assertEqual(results[3].status, "ok")
        self.assertEqual(results[3].value, 30)
        self.assertEqual(results[3].task_id, tids[3])
        self.assertFalse(results[3].retryable)
        self.assertIsNone(results[3].error_type)

        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_duplicate_pending_task_id_rejected_without_sending_datagram(self):
        """
        Submitting a second concurrent request with an already-pending task_id
        must raise ValueError without sending a UDP datagram or overwriting the
        first caller's pending Future.
        """
        from unittest.mock import patch

        tid = "dup_pending_tid_01"
        await self.client.send_task(slow_task, args=(0.15, "FIRST_OK"), task_id=tid)
        original_fut = self.client._pending_tasks[tid]

        loop = asyncio.get_running_loop()
        with patch.object(loop, "sock_sendto", wraps=loop.sock_sendto) as mock_sendto:
            with self.assertRaises(ValueError) as ctx:
                await self.client.send_task(add_numbers, args=(1, 2), task_id=tid)
            self.assertIn("already pending", str(ctx.exception))
            mock_sendto.assert_not_called()

        # Original Future must remain intact and resolve normally
        self.assertIs(self.client._pending_tasks.get(tid), original_fut)
        status, value = await self.client.receive_task_result(task_id=tid)
        self.assertEqual(status, "ok")
        self.assertEqual(value, "FIRST_OK")
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_cleanup_only_removes_own_future(self):
        """
        Cleanup in receive_task_result() must only remove the exact Future
        registered for that request, never another request's Future.
        """
        tid = "cleanup_identity_tid_01"
        loop = asyncio.get_running_loop()
        fut1 = loop.create_future()
        fut2 = loop.create_future()

        self.client._pending_tasks[tid] = fut1
        waiter_task = asyncio.create_task(
            self.client.receive_task_result(task_id=tid, timeout=1.0)
        )
        await asyncio.sleep(0.02)

        # Simulate another Future now occupying the same key before waiter_task's finally runs
        self.client._pending_tasks[tid] = fut2
        waiter_task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter_task

        # fut2 must still be present and untouched
        self.assertIs(self.client._pending_tasks.get(tid), fut2)
        self.client._pending_tasks.pop(tid, None)

    async def test_connection_reset_with_multiple_pending_tasks_preserves_unrelated_futures(self):
        """
        A ConnectionResetError in _listen_loop() when multiple tasks are pending
        must NOT fail or clear unrelated pending Futures; healthy tasks must still
        receive their responses while unreachable tasks time out cleanly.
        """
        from unittest.mock import patch

        loop = asyncio.get_running_loop()
        real_sock_recvfrom = loop.sock_recvfrom
        injected = False

        async def recv_with_single_reset(sock, bufsize):
            nonlocal injected
            if not injected:
                injected = True
                raise ConnectionResetError("Simulated ICMP port unreachable")
            return await real_sock_recvfrom(sock, bufsize)

        tid_unanswered = "tid_reset_unanswered"
        tid_healthy = "tid_reset_healthy"
        self.client._pending_tasks[tid_unanswered] = loop.create_future()

        with patch.object(loop, "sock_recvfrom", side_effect=recv_with_single_reset):
            await self.client.send_task(add_numbers, args=(15, 20), task_id=tid_healthy)

            healthy_res = await self.client.receive_task_result(
                task_id=tid_healthy, timeout=2.0, with_metadata=True
            )
            self.assertEqual(healthy_res.status, "ok")
            self.assertEqual(healthy_res.value, 35)
            self.assertEqual(healthy_res.task_id, tid_healthy)

            # Unanswered task was preserved until its own timeout expired
            self.assertIn(tid_unanswered, self.client._pending_tasks)
            with self.assertRaises(TimeoutError):
                await self.client.receive_task_result(task_id=tid_unanswered, timeout=0.05)

        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_connection_reset_with_single_pending_task_fails_fast(self):
        """
        When exactly one task is pending, ConnectionResetError fails that sole
        Future immediately and cleans up _pending_tasks without leaking.
        """
        from unittest.mock import patch

        loop = asyncio.get_running_loop()
        tid = "tid_single_reset_fast_fail"
        self.client._pending_tasks[tid] = loop.create_future()

        with patch.object(
            loop,
            "sock_recvfrom",
            side_effect=ConnectionResetError("Simulated single-peer port unreachable"),
        ):
            with self.assertRaises(ConnectionResetError):
                await self.client.receive_task_result(task_id=tid, timeout=2.0)

        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_transient_oserror_in_listener_preserves_pending_tasks(self):
        """
        A transient OSError in _listen_loop() logs and recovers without dropping
        pending task Futures.
        """
        from unittest.mock import patch

        loop = asyncio.get_running_loop()
        real_sock_recvfrom = loop.sock_recvfrom
        injected = False

        async def recv_with_single_oserror(sock, bufsize):
            nonlocal injected
            if not injected:
                injected = True
                raise OSError("Simulated transient socket error")
            return await real_sock_recvfrom(sock, bufsize)

        tid = "tid_transient_oserror"
        with patch.object(loop, "sock_recvfrom", side_effect=recv_with_single_oserror):
            await self.client.send_task(add_numbers, args=(9, 11), task_id=tid)
            res = await self.client.receive_task_result(
                task_id=tid, timeout=2.0, with_metadata=True
            )

        self.assertEqual(res.status, "ok")
        self.assertEqual(res.value, 20)
        self.assertEqual(res.task_id, tid)
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_listener_continues_working_after_single_task_connection_reset(self):
        """
        After a single-task ConnectionResetError fails one request, _listen_loop()
        must stay alive so subsequent tasks on the same AsyncUDPClient succeed.
        """
        from unittest.mock import patch

        loop = asyncio.get_running_loop()
        real_sock_recvfrom = loop.sock_recvfrom
        injected = False

        async def recv_reset_once(sock, bufsize):
            nonlocal injected
            if not injected:
                injected = True
                raise ConnectionResetError("Simulated transient ICMP port unreachable")
            return await real_sock_recvfrom(sock, bufsize)

        tid_failed = "tid_reset_then_recover_1"
        tid_recovered = "tid_reset_then_recover_2"
        self.client._pending_tasks[tid_failed] = loop.create_future()

        with patch.object(loop, "sock_recvfrom", side_effect=recv_reset_once):
            with self.assertRaises(ConnectionResetError):
                await self.client.receive_task_result(task_id=tid_failed, timeout=2.0)

            self.assertEqual(len(self.client._pending_tasks), 0)

            await self.client.send_task(add_numbers, args=(7, 8), task_id=tid_recovered)
            res = await self.client.receive_task_result(
                task_id=tid_recovered, timeout=2.0, with_metadata=True
            )

        self.assertEqual(res.status, "ok")
        self.assertEqual(res.value, 15)
        self.assertEqual(res.task_id, tid_recovered)
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_send_failure_cleans_up_only_failed_task_and_preserves_concurrent_future(self):
        """
        If sock_sendto fails for a new task while another task is pending,
        only the failed task's Future is removed and the existing task completes.
        """
        from unittest.mock import patch

        tid_existing = "tid_send_fail_existing"
        tid_broken = "tid_send_fail_broken"

        await self.client.send_task(slow_task, args=(0.12, "EXISTING_OK"), task_id=tid_existing)
        existing_fut = self.client._pending_tasks[tid_existing]

        loop = asyncio.get_running_loop()
        with patch.object(loop, "sock_sendto", side_effect=OSError("Simulated send failure")):
            with self.assertRaises(OSError):
                await self.client.send_task(add_numbers, args=(1, 2), task_id=tid_broken)

        self.assertNotIn(tid_broken, self.client._pending_tasks)
        self.assertIs(self.client._pending_tasks.get(tid_existing), existing_fut)

        res = await self.client.receive_task_result(
            task_id=tid_existing, timeout=2.0, with_metadata=True
        )
        self.assertEqual(res.status, "ok")
        self.assertEqual(res.value, "EXISTING_OK")
        self.assertEqual(len(self.client._pending_tasks), 0)

    async def test_close_fails_all_pending_futures_and_clears_state(self):
        """
        Calling close() while multiple tasks are pending must fail all unresolved
        Futures with ConnectionResetError, cancel the listener, and clear _pending_tasks.
        """
        loop = asyncio.get_running_loop()
        fut1 = loop.create_future()
        fut2 = loop.create_future()
        self.client._pending_tasks["tid_close_1"] = fut1
        self.client._pending_tasks["tid_close_2"] = fut2
        self.client._ensure_listener()

        self.client.close()

        self.assertTrue(fut1.done())
        self.assertTrue(fut2.done())
        self.assertIsInstance(fut1.exception(), ConnectionResetError)
        self.assertIsInstance(fut2.exception(), ConnectionResetError)
        self.assertEqual(len(self.client._pending_tasks), 0)
        self.assertIsNone(self.client.sock)
        self.assertFalse(self.client._is_open)


if __name__ == "__main__":
    unittest.main()
