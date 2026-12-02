"""
MeshWeaver - Asynchronous UDP Server
Module 1 of Week 1: Core Networking Layer

This module implements an asynchronous UDP server using Python's built-in
`socket` and `asyncio` modules. It binds to a configured IP and port,
continuously listens for incoming datagrams, handles PING-PONG health checks,
and gracefully recovers from communication anomalies and shutdown signals.

Week 1 Module 3/4 extension:
  The server now also recognises MeshWeaver task payloads (identified by the
  TASK_MAGIC_PREFIX from serializer.py). When a task packet is received it is
  forwarded to executor.execute_task() and the result bytes are sent back to
  the requesting peer. Plain PING-PONG health checks are fully preserved.
"""

from __future__ import annotations

import asyncio
import errno
import socket
import sys
from typing import Tuple

from executor import execute_task
from serializer import (
    deserialize_result,
    is_task_payload,
    peek_task_id,
    serialize_result,
)
from dht import DHTNode, is_dht_payload
from gossip import GossipEngine, is_gossip_payload
from task_registry import TaskExecutionRegistry, TaskState
from security import (
    InvalidSignatureError,
    MAC_SIZE_BYTES,
    SIGNED_TASK_MAGIC,
    is_signed_payload,
    sign_payload,
    verify_and_unpack_payload,
)

# Default Server Configuration
DEFAULT_HOST: str = "127.0.0.1"
DEFAULT_PORT: int = 8000
BUFFER_SIZE: int = 65535


def _safe_peek_task_id(raw_data: bytes) -> Optional[str]:
    """
    Safely extract task_id from an unsigned or signed task datagram using
    peek_task_id() without deserializing the callable function bytecode.
    Returns None if malformed or unparseable.
    """
    if not isinstance(raw_data, (bytes, bytearray)):
        return None

    candidate: bytes
    if is_task_payload(raw_data):
        candidate = raw_data
    elif raw_data.startswith(SIGNED_TASK_MAGIC) and len(raw_data) > len(SIGNED_TASK_MAGIC) + MAC_SIZE_BYTES:
        candidate = raw_data[len(SIGNED_TASK_MAGIC) + MAC_SIZE_BYTES :]
    else:
        return None

    tid = peek_task_id(candidate)
    if isinstance(tid, str) and tid:
        return tid
    return None


def _build_security_error_response(
    message: str,
    raw_data: bytes,
    error_type: str,
    secret_key: Optional[bytes | str] = None,
) -> bytes:
    """
    Construct a security rejection result envelope preserving task_id where
    safely extractable, staying within MAX_PAYLOAD_BYTES, and signing if configured.
    """
    task_id = _safe_peek_task_id(raw_data)
    try:
        err_resp = serialize_result(
            message,
            status="error",
            task_id=task_id,
            error_type=error_type,
            retryable=False,
        )
    except ValueError:
        err_resp = serialize_result(
            message,
            status="error",
            task_id=None,
            error_type=error_type,
            retryable=False,
        )

    if secret_key:
        err_resp = sign_payload(err_resp, secret_key, is_result=True)
    return err_resp


def create_udp_socket(host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> socket.socket:
    """
    Creates, configures, and binds a non-blocking IPv4 UDP socket.

    Args:
        host: IP address to bind (defaults to 127.0.0.1).
        port: Port number to listen on (defaults to 8000).

    Returns:
        socket.socket: Bound non-blocking UDP socket.

    Raises:
        OSError: If port is occupied or socket creation fails.
    """
    # Create an IPv4 (AF_INET) datagram (SOCK_DGRAM) socket
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        # Enable non-blocking mode for asynchronous event loop integration
        sock.setblocking(False)
        # Bind the socket to the target address and port
        sock.bind((host, port))
        return sock
    except OSError as err:
        sock.close()
        # Check for address already in use (EADDRINUSE / WSAEADDRINUSE)
        if err.errno == errno.EADDRINUSE or getattr(err, "winerror", None) == 10048:
            print(f"\n[Error] Port {port} is already in use by another application.")
            print("Please terminate the occupying process or select a different port.")
        else:
            print(f"\n[Error] Failed to create and bind socket: {err}")
        raise


async def handle_message(
    loop: asyncio.AbstractEventLoop,
    sock: socket.socket,
    data: bytes,
    addr: Tuple[str, int],
    dht_node: DHTNode | None = None,
    gossip_engine: GossipEngine | None = None,
    task_registry: TaskExecutionRegistry | None = None,
    secret_key: Optional[bytes | str] = None,
    enforce_signatures: bool = False,
) -> None:
    """
    Processes a received datagram and dispatches the appropriate response.

    Handles five classes of incoming message:
      1. MeshWeaver DHT discovery message (starts with MWDHT:):
         Processes Kademlia peer discovery and returns DHT responses.
      2. MeshWeaver Gossip message (starts with MWGOSSIP:):
         Processes periodic telemetry (CPU/RAM) and gossip neighbor discovery.
      3. MeshWeaver task payload (binary, identified by TASK_MAGIC_PREFIX or MWSTK:):
         Verifies cryptographic signature if present or enforced; executes with duplicate protection.
      4. Plain-text "PING" -> responds "PONG" (health-check).
      5. Any other text -> responds with an error message.

    Args:
        loop: The active asyncio event loop.
        sock: The active non-blocking UDP socket.
        data: Raw received payload bytes.
        addr: Tuple of (client_ip, client_port).
        dht_node: Optional active DHTNode controller instance for peer discovery.
        gossip_engine: Optional active GossipEngine instance for telemetry synchronization.
        task_registry: Optional active TaskExecutionRegistry for deduplication and result caching.
        secret_key: Optional HMAC-SHA256 secret key for task authentication and verification.
        enforce_signatures: Whether to reject unsigned task payloads strictly.
    """
    is_request_signed = False

    # --- Route 0: Cryptographic Signature Verification ---
    if is_signed_payload(data):
        if secret_key:
            try:
                data = verify_and_unpack_payload(data, secret_key)
                is_request_signed = True
            except InvalidSignatureError as sig_err:
                print(f"[Server Security Error] Invalid signature from {addr}: {sig_err}")
                err_resp = _build_security_error_response(
                    f"Security Error: {sig_err}",
                    data,
                    error_type="InvalidSignatureError",
                    secret_key=secret_key,
                )
                try:
                    await loop.sock_sendto(sock, err_resp, addr)
                except OSError:
                    pass
                return
        else:
            print(f"[Server Security Error] Received signed task from {addr} but server has no secret_key configured.")
            err_resp = _build_security_error_response(
                "Security Error: Server has no secret_key to verify signature",
                data,
                error_type="SecurityError",
                secret_key=None,
            )
            try:
                await loop.sock_sendto(sock, err_resp, addr)
            except OSError:
                pass
            return
    elif enforce_signatures and is_task_payload(data):
        print(f"[Server Security Error] Rejected unsigned task payload from {addr} (signatures enforced).")
        # Send an unsigned error-only rejection so clients without secret_key receive
        # a clear MissingSignatureError rather than dropping an unverifiable signed packet.
        err_resp = _build_security_error_response(
            "Security Error: Cryptographic signature required",
            data,
            error_type="MissingSignatureError",
            secret_key=None,
        )
        try:
            await loop.sock_sendto(sock, err_resp, addr)
        except OSError:
            pass
        return

    # --- Route 1: Kademlia DHT Discovery Message ---
    if is_dht_payload(data):
        if dht_node:
            resp_bytes = dht_node.handle_dht_message(data, addr)
            if resp_bytes:
                try:
                    await loop.sock_sendto(sock, resp_bytes, addr)
                except OSError as send_err:
                    print(f"[Server] Failed to send DHT response to {addr}: {send_err}")
        return

    # --- Route 2: Gossip Telemetry Heartbeat ---
    if is_gossip_payload(data):
        if gossip_engine:
            gossip_engine.handle_gossip(data, addr)
        return

    # --- Route 3: MeshWeaver task packet (binary, starts with TASK_MAGIC_PREFIX) ---
    if is_task_payload(data):
        print(f"[Server] Received task payload from {addr} ({len(data)} bytes)")

        async def _execute_and_send(task_data: bytes, target_addr: Tuple[str, int]) -> None:
            nonlocal task_registry, secret_key, is_request_signed
            task_id = peek_task_id(
                task_data,
                allow_legacy_pickle=(is_request_signed or not enforce_signatures),
            )

            def _prepare_outgoing(resp_data: bytes) -> bytes:
                if secret_key and (is_request_signed or enforce_signatures):
                    return sign_payload(resp_data, secret_key, is_result=True)
                return resp_data

            # Fallback for untracked / legacy tasks without task_id or without registry
            if not task_id or task_registry is None:
                try:
                    result_bytes = await asyncio.to_thread(execute_task, task_data)
                    out_bytes = _prepare_outgoing(result_bytes)
                    await loop.sock_sendto(sock, out_bytes, target_addr)
                    print(f"[Server] Sent legacy task result to {target_addr} ({len(out_bytes)} bytes)")
                except OSError as send_err:
                    print(f"[Server] Failed to send legacy task result to {target_addr}: {send_err}")
                return

            # Consult registry for duplicate detection
            state, cached_bytes, waiter_fut = task_registry.register_or_wait(task_id, loop=loop)

            # Case 1: Result is already computed and cached (COMPLETED or FAILED)
            if state in (TaskState.COMPLETED, TaskState.FAILED) and cached_bytes is not None:
                print(f"[Server] Duplicate Task [{task_id}] detected in state {state.value}. Returning cached result.")
                try:
                    out_bytes = _prepare_outgoing(cached_bytes)
                    await loop.sock_sendto(sock, out_bytes, target_addr)
                except OSError as send_err:
                    print(f"[Server] Failed to send cached result for [{task_id}] to {target_addr}: {send_err}")
                return

            # Case 2: Task is currently RUNNING; await the active execution without re-invoking
            if waiter_fut is not None:
                print(f"[Server] Concurrent duplicate Task [{task_id}] is currently RUNNING. Waiting for in-flight execution...")
                try:
                    result_bytes = await waiter_fut
                    out_bytes = _prepare_outgoing(result_bytes)
                    await loop.sock_sendto(sock, out_bytes, target_addr)
                    print(f"[Server] Sent in-flight result for [{task_id}] to {target_addr} ({len(out_bytes)} bytes)")
                except Exception as wait_err:
                    print(f"[Server] Error waiting for in-flight task [{task_id}]: {wait_err}")
                return

            # Case 3: Newly registered task; this coroutine owns the execution
            try:
                result_bytes = await asyncio.to_thread(execute_task, task_data)
                try:
                    status, _ = deserialize_result(result_bytes)
                except Exception:
                    status = "ok"

                if status == "ok":
                    task_registry.complete_task(task_id, result_bytes)
                else:
                    task_registry.fail_task(task_id, result_bytes)

                out_bytes = _prepare_outgoing(result_bytes)
                await loop.sock_sendto(sock, out_bytes, target_addr)
                print(f"[Server] Sent task [{task_id}] result to {target_addr} ({len(out_bytes)} bytes)")
            except Exception as exec_err:
                error_bytes = serialize_result(str(exec_err), status="error", task_id=task_id)
                task_registry.fail_task(task_id, error_bytes)
                try:
                    out_bytes = _prepare_outgoing(error_bytes)
                    await loop.sock_sendto(sock, out_bytes, target_addr)
                except OSError as send_err:
                    print(f"[Server] Failed to send error result for [{task_id}] to {target_addr}: {send_err}")

        loop.create_task(_execute_and_send(data, addr))
        return

    # --- Route 2 & 3: Plain-text messages ---
    try:
        # Decode received bytes to string
        message = data.decode("utf-8").strip()
    except UnicodeDecodeError:
        print(f"Received malformed non-UTF8 payload from {addr}")
        error_response = b"ERROR: Invalid payload encoding (expected UTF-8)"
        try:
            await loop.sock_sendto(sock, error_response, addr)
        except OSError as send_err:
            print(f"Failed to send error response to {addr}: {send_err}")
        return

    print(f"Received from {addr}: {message}")

    # Process message logic
    if message == "PING":
        response = b"PONG"
        try:
            await loop.sock_sendto(sock, response, addr)
            print("Sent response: PONG")
        except OSError as send_err:
            print(f"Failed to send PONG to {addr}: {send_err}")
    else:
        # Handle unexpected message
        response = f"ERROR: Unexpected message '{message}'. Expected 'PING'.".encode("utf-8")
        try:
            await loop.sock_sendto(sock, response, addr)
            print(f"Sent response: ERROR (Unexpected message)")
        except OSError as send_err:
            print(f"Failed to send response to {addr}: {send_err}")


async def run_server(
    host: str = DEFAULT_HOST,
    port: int = DEFAULT_PORT,
    dht_node: DHTNode | None = None,
    gossip_engine: GossipEngine | None = None,
    task_registry: TaskExecutionRegistry | None = None,
    secret_key: Optional[bytes | str] = None,
    enforce_signatures: bool = False,
) -> None:
    """
    Runs the asynchronous UDP server event loop.

    Continuously listens for incoming datagrams using `loop.sock_recvfrom`
    and dispatches them for processing without blocking the event loop.

    Args:
        host: IP address to bind.
        port: Port number to bind.
        dht_node: Optional active DHTNode controller instance.
        gossip_engine: Optional active GossipEngine instance.
        task_registry: Optional active TaskExecutionRegistry for task deduplication.
        secret_key: Optional HMAC-SHA256 secret key for task authentication and verification.
        enforce_signatures: Whether to reject unsigned task payloads strictly.
    """
    if task_registry is None:
        task_registry = TaskExecutionRegistry()

    sock: socket.socket | None = None
    try:
        sock = create_udp_socket(host, port)
    except OSError:
        sys.exit(1)

    loop = asyncio.get_running_loop()

    print("\nMeshWeaver UDP Server Started")
    print(f"Server IP: {host}")
    print(f"Server Port: {port}")
    if dht_node:
        print(f"DHT Node ID: {dht_node.node_id.to_hex()}")
    if gossip_engine:
        print(f"Gossip Engine active (Interval: {gossip_engine.interval}s)")
        gossip_engine.start(loop=loop, sock=sock)
    if secret_key:
        print(f"Security: HMAC-SHA256 Cryptographic Signatures Enabled (Enforce: {enforce_signatures})")
    print("Waiting for incoming messages...\n", flush=True)

    try:
        while True:
            try:
                # Asynchronously wait for incoming datagram
                data, addr = await loop.sock_recvfrom(sock, BUFFER_SIZE)
                if not data or not addr:
                    continue
                await handle_message(
                    loop,
                    sock,
                    data,
                    addr,
                    dht_node=dht_node,
                    gossip_engine=gossip_engine,
                    task_registry=task_registry,
                    secret_key=secret_key,
                    enforce_signatures=enforce_signatures,
                )
            except asyncio.CancelledError:
                # Raised when the server task is cancelled during shutdown
                break
            except OSError as sock_err:
                # Handle unexpected socket error during reception
                print(f"[Warning] Socket communication error: {sock_err}")
                await asyncio.sleep(0.05)
    finally:
        if gossip_engine:
            gossip_engine.stop()
        if sock:
            sock.close()
            print("\nSocket successfully closed.")


def main() -> None:
    """Main application entry point."""
    try:
        asyncio.run(run_server(DEFAULT_HOST, DEFAULT_PORT))
    except KeyboardInterrupt:
        print("\nMeshWeaver UDP Server stopped cleanly.")


if __name__ == "__main__":
    main()
