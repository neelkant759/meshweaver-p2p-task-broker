"""
Tests for MeshWeaver task serialization and remote execution.
Covers Module 3 (serializer.py) and Module 4 (executor.py).

Test classes:
  TestSerializer          – unit tests for serializer.py
  TestExecutorLocal       – unit tests for executor.py (no network)
  TestTaskSocketIntegration – end-to-end: client serializes → server executes
                             → client receives result
"""

from __future__ import annotations

import asyncio
import pickle
import socket
import unittest

from executor import execute_task, run_task_locally
from serializer import (
    MAX_PAYLOAD_BYTES,
    RESULT_MAGIC_PREFIX,
    TASK_MAGIC_PREFIX,
    deserialize_result,
    deserialize_task,
    is_result_payload,
    is_task_payload,
    serialize_result,
    serialize_task,
)
from udp_client import AsyncUDPClient
from udp_server import run_server


# ---------------------------------------------------------------------------
# Helper functions used by multiple tests
# ---------------------------------------------------------------------------

def add(x, y):
    """Simple addition – used to test serialization of named functions."""
    return x + y


def multiply(x, y):
    return x * y


def greet(name: str, greeting: str = "Hello") -> str:
    return f"{greeting}, {name}!"


def raise_value_error():
    raise ValueError("Intentional test error")


def raise_zero_division():
    return 1 / 0


def raise_type_error():
    return "string" + 42


def raise_runtime_error():
    raise RuntimeError("Worker runtime error")


class CustomUnknownError(Exception):
    """Unknown custom exception without retryable attribute."""
    pass


def raise_custom_unknown():
    raise CustomUnknownError("Unknown domain error")


class CustomTransientError(Exception):
    """Custom exception explicitly declaring retryable = True."""
    retryable = True


def raise_custom_transient():
    raise CustomTransientError("Database lock acquisition timeout")


def echo_large_payload(data: str) -> str:
    return data


def generate_oversized_result() -> str:
    return "X" * (MAX_PAYLOAD_BYTES + 10_000)


def raise_oversized_deterministic_error() -> None:
    raise ValueError("E" * (MAX_PAYLOAD_BYTES + 20_000))


def raise_oversized_retryable_error() -> None:
    raise CustomTransientError("T" * (MAX_PAYLOAD_BYTES + 20_000))


# ---------------------------------------------------------------------------
# Module 3: Serializer unit tests
# ---------------------------------------------------------------------------

class TestSerializer(unittest.TestCase):
    """Unit tests for serializer.py – no network required."""

    # --- serialize_task ---

    def test_serialize_simple_function(self):
        """Serializes a simple named function; result must be bytes with magic prefix."""
        payload = serialize_task(add, args=(10, 20))
        self.assertIsInstance(payload, bytes)
        self.assertTrue(payload.startswith(TASK_MAGIC_PREFIX))

    def test_serialize_lambda(self):
        """Serializes a lambda (not supported by standard pickle, requires cloudpickle)."""
        fn = lambda x: x * x
        payload = serialize_task(fn, args=(5,))
        self.assertIsInstance(payload, bytes)
        self.assertTrue(payload.startswith(TASK_MAGIC_PREFIX))

    def test_serialize_positional_args_preserved(self):
        """Positional arguments survive a serialize → deserialize round-trip."""
        payload = serialize_task(add, args=(7, 13))
        func, args, kwargs = deserialize_task(payload)
        self.assertEqual(args, (7, 13))
        self.assertEqual(func(*args, **kwargs), 20)

    def test_serialize_keyword_args_preserved(self):
        """Keyword arguments survive a serialize → deserialize round-trip."""
        payload = serialize_task(greet, args=("Alice",), kwargs={"greeting": "Hi"})
        func, args, kwargs = deserialize_task(payload)
        self.assertEqual(kwargs, {"greeting": "Hi"})
        self.assertEqual(func(*args, **kwargs), "Hi, Alice!")

    def test_serialize_no_args(self):
        """Function with no arguments serializes and executes correctly."""
        fn = lambda: 42
        payload = serialize_task(fn)
        func, args, kwargs = deserialize_task(payload)
        self.assertEqual(func(*args, **kwargs), 42)

    def test_serialize_non_callable_raises_type_error(self):
        """Passing a non-callable to serialize_task raises TypeError."""
        with self.assertRaises(TypeError):
            serialize_task(42)

    # --- deserialize_task ---

    def test_deserialize_returns_callable(self):
        """Deserialized function object must be callable."""
        payload = serialize_task(add, args=(1, 2))
        func, args, kwargs = deserialize_task(payload)
        self.assertTrue(callable(func))

    def test_deserialize_missing_magic_prefix_raises_value_error(self):
        """Payload without TASK_MAGIC_PREFIX raises ValueError."""
        with self.assertRaises(ValueError):
            deserialize_task(b"garbage bytes without prefix")

    def test_deserialize_corrupted_payload_raises_runtime_error(self):
        """Payload with correct prefix but corrupted body raises RuntimeError."""
        bad_payload = TASK_MAGIC_PREFIX + b"\x00\x01\x02\x03corrupted"
        with self.assertRaises(RuntimeError):
            deserialize_task(bad_payload)

    def test_deserialize_wrong_type_raises_value_error(self):
        """Passing a string instead of bytes to deserialize_task raises ValueError."""
        with self.assertRaises(ValueError):
            deserialize_task("not bytes")

    # --- serialize_result / deserialize_result ---

    def test_serialize_result_integer(self):
        """Serializes an integer result; can be deserialized back."""
        payload = serialize_result(30, status="ok")
        status, value = deserialize_result(payload)
        self.assertEqual(status, "ok")
        self.assertEqual(value, 30)

    def test_serialize_result_string(self):
        """Serializes a string result correctly."""
        payload = serialize_result("hello world", status="ok")
        status, value = deserialize_result(payload)
        self.assertEqual(status, "ok")
        self.assertEqual(value, "hello world")

    def test_serialize_result_error_status(self):
        """Serializes an error result with status 'error'."""
        payload = serialize_result("Something went wrong", status="error")
        status, value = deserialize_result(payload)
        self.assertEqual(status, "error")
        self.assertEqual(value, "Something went wrong")

    def test_serialize_result_invalid_status_raises_value_error(self):
        """Passing an invalid status string raises ValueError."""
        with self.assertRaises(ValueError):
            serialize_result(42, status="unknown")

    def test_deserialize_result_missing_prefix_raises_value_error(self):
        """Result payload without magic prefix raises ValueError."""
        with self.assertRaises(ValueError):
            deserialize_result(b"no prefix here")

    def test_serialize_result_with_error_metadata(self):
        """Serializes error result with explicit error_type and retryable=False."""
        tb_str = "ZeroDivisionError: division by zero\nTraceback (most recent call last):\n  ..."
        payload = serialize_result(
            tb_str,
            status="error",
            task_id="task_err_001",
            error_type="ZeroDivisionError",
            retryable=False,
        )
        status, value, task_id, retryable, error_type = deserialize_result(
            payload, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(value, tb_str)
        self.assertEqual(task_id, "task_err_001")
        self.assertFalse(retryable)
        self.assertEqual(error_type, "ZeroDivisionError")

    def test_serialize_result_with_retryable_true(self):
        """Serializes error result with retryable=True for transient errors."""
        payload = serialize_result(
            "Database connection failed",
            status="error",
            task_id="task_transient_002",
            error_type="TransientDatabaseError",
            retryable=True,
        )
        status, value, task_id, retryable, error_type = deserialize_result(
            payload, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(value, "Database connection failed")
        self.assertEqual(task_id, "task_transient_002")
        self.assertTrue(retryable)
        self.assertEqual(error_type, "TransientDatabaseError")

    def test_deserialize_result_default_metadata_values(self):
        """When not specified, error_type defaults to None and retryable to False."""
        payload = serialize_result(42, status="ok")
        status, value, task_id, retryable, error_type = deserialize_result(
            payload, with_metadata=True
        )
        self.assertEqual(status, "ok")
        self.assertEqual(value, 42)
        self.assertIsNone(task_id)
        self.assertFalse(retryable)
        self.assertIsNone(error_type)

    def test_deserialize_result_backward_compatible_with_older_envelopes(self):
        """Older result envelopes without error_type or retryable keys deserialize cleanly."""
        legacy_dict = {
            "type": "result",
            "status": "error",
            "value": pickle.dumps("Legacy error string"),
            "task_id": "legacy_task_999",
        }
        legacy_payload = RESULT_MAGIC_PREFIX + pickle.dumps(legacy_dict)

        # 1. Default 2-tuple return
        status, value = deserialize_result(legacy_payload)
        self.assertEqual(status, "error")
        self.assertEqual(value, "Legacy error string")

        # 2. with_task_id=True 3-tuple return
        status, value, task_id = deserialize_result(legacy_payload, with_task_id=True)
        self.assertEqual(status, "error")
        self.assertEqual(value, "Legacy error string")
        self.assertEqual(task_id, "legacy_task_999")

        # 3. with_metadata=True 5-tuple return with safe defaults
        status, value, task_id, retryable, error_type = deserialize_result(
            legacy_payload, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(value, "Legacy error string")
        self.assertEqual(task_id, "legacy_task_999")
        self.assertFalse(retryable)
        self.assertIsNone(error_type)

    def test_deserialize_result_with_task_id_preservation(self):
        """with_task_id=True preserves the exact 3-tuple return format."""
        payload = serialize_result(100, status="ok", task_id="task_xyz")
        res = deserialize_result(payload, with_task_id=True)
        self.assertEqual(len(res), 3)
        self.assertEqual(res, ("ok", 100, "task_xyz"))

    def test_deserialize_result_default_returns_2tuple_even_with_metadata_present(self):
        """Default deserialization returns strictly a 2-tuple, ignoring envelope metadata."""
        payload = serialize_result(
            "Crash info",
            status="error",
            task_id="task_meta_test",
            error_type="TypeError",
            retryable=False,
        )
        res = deserialize_result(payload)
        self.assertEqual(len(res), 2)
        self.assertEqual(res, ("error", "Crash info"))

    def test_traceback_string_preservation_in_value(self):
        """Multi-line traceback with quotes and unicode is preserved exactly in value."""
        traceback_content = (
            'Traceback (most recent call last):\n'
            '  File "module.py", line 42, in my_func\n'
            '    raise ValueError("Value \'abc\' is invalid: αβγ")\n'
            'ValueError: Value \'abc\' is invalid: αβγ\n'
        )
        payload = serialize_result(
            traceback_content,
            status="error",
            task_id="task_tb_01",
            error_type="ValueError",
            retryable=False,
        )
        # Verify via default deserializer
        status1, value1 = deserialize_result(payload)
        self.assertEqual(status1, "error")
        self.assertEqual(value1, traceback_content)

        # Verify via metadata deserializer
        status2, value2, task_id2, retryable2, error_type2 = deserialize_result(
            payload, with_metadata=True
        )
        self.assertEqual(status2, "error")
        self.assertEqual(value2, traceback_content)
        self.assertEqual(task_id2, "task_tb_01")
        self.assertFalse(retryable2)
        self.assertEqual(error_type2, "ValueError")

    # --- is_task_payload / is_result_payload helpers ---

    def test_is_task_payload_true(self):
        payload = serialize_task(add, args=(1, 2))
        self.assertTrue(is_task_payload(payload))

    def test_is_task_payload_false_for_plain_text(self):
        self.assertFalse(is_task_payload(b"PING"))

    def test_is_result_payload_true(self):
        payload = serialize_result(99, status="ok")
        self.assertTrue(is_result_payload(payload))

    def test_is_result_payload_false_for_plain_text(self):
        self.assertFalse(is_result_payload(b"PONG"))


# ---------------------------------------------------------------------------
# Module 4: Executor unit tests (no network)
# ---------------------------------------------------------------------------

class TestExecutorLocal(unittest.TestCase):
    """Unit tests for executor.py using run_task_locally() – no UDP involved."""

    def test_addition(self):
        """Locally executes addition(10, 20) and expects 30."""
        status, result = run_task_locally(add, args=(10, 20))
        self.assertEqual(status, "ok")
        self.assertEqual(result, 30)

    def test_multiplication(self):
        """Locally executes multiplication(6, 7) and expects 42."""
        status, result = run_task_locally(multiply, args=(6, 7))
        self.assertEqual(status, "ok")
        self.assertEqual(result, 42)

    def test_multiple_arguments(self):
        """Locally executes a function with both positional and keyword args."""
        status, result = run_task_locally(greet, args=("Bob",), kwargs={"greeting": "Hey"})
        self.assertEqual(status, "ok")
        self.assertEqual(result, "Hey, Bob!")

    def test_string_returning_function(self):
        """Locally executes a function that returns a string."""
        status, result = run_task_locally(greet, args=("Alice",))
        self.assertEqual(status, "ok")
        self.assertEqual(result, "Hello, Alice!")

    def test_lambda_execution(self):
        """Locally executes a lambda expression."""
        fn = lambda a, b: a ** b
        status, result = run_task_locally(fn, args=(2, 10))
        self.assertEqual(status, "ok")
        self.assertEqual(result, 1024)

    def test_execution_error_returns_error_status(self):
        """When a function raises, run_task_locally returns status='error'."""
        status, result = run_task_locally(raise_value_error)
        self.assertEqual(status, "error")
        self.assertIn("ValueError", result)
        self.assertIn("Intentional test error", result)

    def test_execute_task_via_payload(self):
        """Full serialize → execute_task() pipeline returns a valid result payload."""
        payload = serialize_task(add, args=(100, 200))
        result_bytes = execute_task(payload)
        self.assertTrue(is_result_payload(result_bytes))
        status, value = deserialize_result(result_bytes)
        self.assertEqual(status, "ok")
        self.assertEqual(value, 300)

    def test_execute_task_bad_payload_returns_error(self):
        """execute_task() with corrupt payload returns an error result payload."""
        result_bytes = execute_task(b"corrupted payload bytes")
        self.assertTrue(is_result_payload(result_bytes))
        status, value = deserialize_result(result_bytes)
        self.assertEqual(status, "error")

    def test_execute_task_function_raises_returns_error(self):
        """execute_task() where the function raises returns an error result payload."""
        payload = serialize_task(raise_value_error)
        result_bytes = execute_task(payload)
        status, value = deserialize_result(result_bytes)
        self.assertEqual(status, "error")
        self.assertIn("ValueError", value)

    def test_execute_task_zero_division_error_classification(self):
        """ZeroDivisionError is classified with error_type='ZeroDivisionError' and retryable=False."""
        payload = serialize_task(raise_zero_division, task_id="task_zdiv_101")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_zdiv_101")
        self.assertEqual(error_type, "ZeroDivisionError")
        self.assertFalse(retryable)
        self.assertIn("ZeroDivisionError: division by zero", value)

    def test_execute_task_value_error_classification(self):
        """ValueError is classified with error_type='ValueError' and retryable=False."""
        payload = serialize_task(raise_value_error, task_id="task_val_102")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_val_102")
        self.assertEqual(error_type, "ValueError")
        self.assertFalse(retryable)
        self.assertIn("ValueError: Intentional test error", value)

    def test_execute_task_type_error_classification(self):
        """TypeError is classified with error_type='TypeError' and retryable=False."""
        payload = serialize_task(raise_type_error, task_id="task_type_103")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_type_103")
        self.assertEqual(error_type, "TypeError")
        self.assertFalse(retryable)

    def test_execute_task_unknown_custom_exception_classification(self):
        """Unknown custom exceptions without retryable attribute default to retryable=False."""
        payload = serialize_task(raise_custom_unknown, task_id="task_custom_104")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_custom_104")
        self.assertEqual(error_type, "CustomUnknownError")
        self.assertFalse(retryable)
        self.assertIn("CustomUnknownError: Unknown domain error", value)

    def test_execute_task_runtime_error_classification(self):
        """RuntimeError originating inside user code is classified as retryable=False."""
        payload = serialize_task(raise_runtime_error, task_id="task_runtime_105")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_runtime_105")
        self.assertEqual(error_type, "RuntimeError")
        self.assertFalse(retryable)
        self.assertIn("RuntimeError: Worker runtime error", value)

    def test_execute_task_custom_exception_with_retryable_true(self):
        """Custom exception explicitly setting retryable=True returns retryable=True."""
        payload = serialize_task(raise_custom_transient, task_id="task_transient_106")
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, "task_transient_106")
        self.assertEqual(error_type, "CustomTransientError")
        self.assertTrue(retryable)
        self.assertIn("CustomTransientError: Database lock acquisition timeout", value)

    def test_execute_task_preserves_full_traceback_and_task_id(self):
        """execute_task preserves the exact formatted multi-line traceback string and task_id."""
        tid = "task_traceback_validation_99"
        payload = serialize_task(raise_value_error, task_id=tid)
        result_bytes = execute_task(payload)
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(task_id, tid)
        self.assertIn("[Executor] Task execution raised an exception in 'raise_value_error':", value)
        self.assertIn("Traceback (most recent call last):", value)
        self.assertIn("ValueError: Intentional test error", value)

    def test_execute_task_bad_payload_metadata_defaults(self):
        """Deserialization errors from bad payloads produce error results with safe default metadata."""
        result_bytes = execute_task(b"corrupted raw data")
        status, value, task_id, retryable, error_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertIsNone(task_id)
        self.assertFalse(retryable)
        self.assertIsNone(error_type)
        self.assertIn("Task deserialization failed", value)


# ---------------------------------------------------------------------------
# Integration test: client → server → result (over local UDP socket)
# ---------------------------------------------------------------------------

class TestTaskSocketIntegration(unittest.IsolatedAsyncioTestCase):
    """
    End-to-end integration: the client serializes a function, transmits it
    to the live UDP server task, the server executes it via execute_task(),
    and the client receives and deserializes the result.
    """

    async def asyncSetUp(self):
        """Spin up a live server on an ephemeral port for each test."""
        # Find a free port
        tmp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tmp.bind(("127.0.0.1", 0))
        self.port = tmp.getsockname()[1]
        tmp.close()

        self.server_task = asyncio.create_task(run_server("127.0.0.1", self.port))
        await asyncio.sleep(0.05)

    async def asyncTearDown(self):
        self.server_task.cancel()
        try:
            await self.server_task
        except asyncio.CancelledError:
            pass

    async def test_remote_addition_via_socket(self):
        """
        Real UDP round-trip: client sends add(10, 20) → server executes → result = 30.
        This is an actual socket-based integration test, not a mock.
        """
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            await client.send_task(add, args=(10, 20))
            status, value = await client.receive_task_result()

        self.assertEqual(status, "ok")
        self.assertEqual(value, 30)

    async def test_remote_multiplication_via_socket(self):
        """Real UDP round-trip: client sends multiply(6, 7) → server → result = 42."""
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            await client.send_task(multiply, args=(6, 7))
            status, value = await client.receive_task_result()

        self.assertEqual(status, "ok")
        self.assertEqual(value, 42)

    async def test_remote_lambda_via_socket(self):
        """Real UDP round-trip: client sends a lambda → server → correct result."""
        fn = lambda x: x * x
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            await client.send_task(fn, args=(9,))
            status, value = await client.receive_task_result()

        self.assertEqual(status, "ok")
        self.assertEqual(value, 81)

    async def test_remote_function_error_propagated(self):
        """Real UDP round-trip: function that raises; server returns error status."""
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            await client.send_task(raise_value_error)
            status, value = await client.receive_task_result()

        self.assertEqual(status, "error")
        self.assertIn("ValueError", value)

    async def test_ping_pong_still_works_alongside_tasks(self):
        """PING-PONG health check is preserved after task routing was added to server."""
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            success = await client.ping()

        self.assertTrue(success)


class TestLargePayloadAndLimits(unittest.IsolatedAsyncioTestCase):
    """
    Regression tests verifying UDP receive buffer alignment (BUFFER_SIZE = 65535)
    and consistent MAX_PAYLOAD_BYTES enforcement for both task requests and results.
    """

    async def asyncSetUp(self):
        tmp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tmp.bind(("127.0.0.1", 0))
        self.port = tmp.getsockname()[1]
        tmp.close()

        self.server_task = asyncio.create_task(run_server("127.0.0.1", self.port))
        await asyncio.sleep(0.05)

    async def asyncTearDown(self):
        self.server_task.cancel()
        try:
            await self.server_task
        except asyncio.CancelledError:
            pass

    def test_serialize_task_larger_than_4096_bytes(self):
        """Task request > 4096 bytes serializes and deserializes cleanly."""
        large_arg = "A" * 12_000
        payload = serialize_task(echo_large_payload, args=(large_arg,), task_id="task_large_req")
        self.assertGreater(len(payload), 4096)
        self.assertLessEqual(len(payload), MAX_PAYLOAD_BYTES)

        func, args, kwargs, tid = deserialize_task(payload, with_task_id=True)
        self.assertEqual(tid, "task_large_req")
        self.assertEqual(func(*args, **kwargs), large_arg)

    def test_serialize_result_larger_than_4096_bytes(self):
        """Result > 4096 bytes serializes and deserializes cleanly with metadata."""
        large_res = "B" * 12_000
        payload = serialize_result(
            large_res,
            status="ok",
            task_id="task_large_res",
            error_type=None,
            retryable=False,
        )
        self.assertGreater(len(payload), 4096)
        self.assertLessEqual(len(payload), MAX_PAYLOAD_BYTES)

        status, value, tid, retryable, err_type = deserialize_result(
            payload, with_metadata=True
        )
        self.assertEqual(status, "ok")
        self.assertEqual(value, large_res)
        self.assertEqual(tid, "task_large_res")
        self.assertFalse(retryable)
        self.assertIsNone(err_type)

    def test_oversized_task_request_raises_value_error(self):
        """Task request exceeding MAX_PAYLOAD_BYTES raises ValueError."""
        oversized_arg = "C" * (MAX_PAYLOAD_BYTES + 1_000)
        with self.assertRaises(ValueError):
            serialize_task(echo_large_payload, args=(oversized_arg,), task_id="task_too_big")

    def test_oversized_result_raises_value_error(self):
        """Result exceeding MAX_PAYLOAD_BYTES raises ValueError instead of overflowing UDP."""
        oversized_res = "D" * (MAX_PAYLOAD_BYTES + 1_000)
        with self.assertRaises(ValueError):
            serialize_result(oversized_res, status="ok", task_id="task_res_too_big")

    async def test_e2e_udp_large_payload_above_4096_bytes(self):
        """End-to-end UDP round-trip with request and response > 4096 bytes."""
        large_text = "MESHWEAVER_" * 1_500  # ~16.5 KB, well above 4096 and below 60_000
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=3.0
        ) as client:
            tid = await client.send_task(
                echo_large_payload, args=(large_text,), task_id="task_e2e_large_01"
            )
            res = await client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertEqual(res.status, "ok")
        self.assertEqual(res.task_id, "task_e2e_large_01")
        self.assertEqual(res.value, large_text)

    async def test_e2e_udp_large_signed_payload_with_hmac(self):
        """End-to-end UDP round-trip > 4096 bytes with HMAC-SHA256 signatures enforced."""
        tmp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        tmp.bind(("127.0.0.1", 0))
        sec_port = tmp.getsockname()[1]
        tmp.close()

        secret = "meshweaver-large-payload-secret"
        sec_server = asyncio.create_task(
            run_server("127.0.0.1", sec_port, secret_key=secret, enforce_signatures=True)
        )
        await asyncio.sleep(0.05)

        try:
            large_text = "SIGNED_" * 2_000  # ~14 KB + 37-byte HMAC header
            async with AsyncUDPClient(
                server_host="127.0.0.1",
                server_port=sec_port,
                timeout=3.0,
                secret_key=secret,
                enforce_signatures=True,
            ) as client:
                tid = await client.send_task(
                    echo_large_payload, args=(large_text,), task_id="task_e2e_signed_large"
                )
                res = await client.receive_task_result(task_id=tid, with_metadata=True)

            self.assertEqual(res.status, "ok")
            self.assertEqual(res.task_id, "task_e2e_signed_large")
            self.assertEqual(res.value, large_text)
        finally:
            sec_server.cancel()
            try:
                await sec_server
            except asyncio.CancelledError:
                pass

    async def test_e2e_udp_oversized_request_rejected_cleanly(self):
        """AsyncUDPClient.send_task rejects oversized request with ValueError."""
        oversized_text = "Z" * (MAX_PAYLOAD_BYTES + 1_000)
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=2.0
        ) as client:
            with self.assertRaises(ValueError):
                await client.send_task(
                    echo_large_payload, args=(oversized_text,), task_id="task_oversized_req"
                )
            self.assertEqual(len(client._pending_tasks), 0)

    async def test_e2e_udp_oversized_result_returns_error_without_truncation(self):
        """Worker returning an oversized result returns a clear error instead of silently truncating."""
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=3.0
        ) as client:
            tid = await client.send_task(
                generate_oversized_result, task_id="task_oversized_res"
            )
            res = await client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertEqual(res.status, "error")
        self.assertEqual(res.task_id, "task_oversized_res")
        self.assertEqual(res.error_type, "ValueError")
        self.assertFalse(res.retryable)
        self.assertIn("UDP transmission limit", str(res.value))

    def test_execute_task_oversized_traceback_non_retryable_preserves_metadata(self):
        """Oversized exception traceback is safely shortened while preserving task_id, error_type, and retryable=False."""
        task_bytes = serialize_task(
            raise_oversized_deterministic_error, task_id="task_big_tb_det"
        )
        result_bytes = execute_task(task_bytes)
        self.assertLessEqual(len(result_bytes), MAX_PAYLOAD_BYTES)

        status, value, tid, retryable, err_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(tid, "task_big_tb_det")
        self.assertEqual(err_type, "ValueError")
        self.assertFalse(retryable)
        self.assertIn("traceback truncated to fit UDP payload limit", value)

    def test_execute_task_oversized_traceback_retryable_preserves_metadata(self):
        """Oversized retryable exception traceback preserves retryable=True, error_type, and task_id."""
        task_bytes = serialize_task(
            raise_oversized_retryable_error, task_id="task_big_tb_retry"
        )
        result_bytes = execute_task(task_bytes)
        self.assertLessEqual(len(result_bytes), MAX_PAYLOAD_BYTES)

        status, value, tid, retryable, err_type = deserialize_result(
            result_bytes, with_metadata=True
        )
        self.assertEqual(status, "error")
        self.assertEqual(tid, "task_big_tb_retry")
        self.assertEqual(err_type, "CustomTransientError")
        self.assertTrue(retryable)
        self.assertIn("traceback truncated to fit UDP payload limit", value)

    async def test_e2e_udp_oversized_traceback_returns_valid_error_response(self):
        """Live UDP worker returns valid error response when user exception traceback exceeds MAX_PAYLOAD_BYTES."""
        async with AsyncUDPClient(
            server_host="127.0.0.1", server_port=self.port, timeout=3.0
        ) as client:
            tid = await client.send_task(
                raise_oversized_retryable_error, task_id="task_e2e_big_tb"
            )
            res = await client.receive_task_result(task_id=tid, with_metadata=True)

        self.assertEqual(res.status, "error")
        self.assertEqual(res.task_id, "task_e2e_big_tb")
        self.assertEqual(res.error_type, "CustomTransientError")
        self.assertTrue(res.retryable)
        self.assertIn("traceback truncated to fit UDP payload limit", str(res.value))


if __name__ == "__main__":
    unittest.main()
