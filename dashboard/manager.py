"""
MeshWeaver Dashboard Manager
Bridges synchronous HTTP handlers with MeshWeaver's asyncio P2P runtime
(DHTNode, GossipEngine, TaskExecutionRegistry, udp_server, and TaskRouter).
"""

from __future__ import annotations

import asyncio
from collections import deque
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import math
import socket
import threading
import time
from typing import Any, Callable, Deque, Dict, List, Optional, Tuple
import uuid

from dht import DHTNode
from gossip import GossipEngine
from router import NoPeerAvailableError, TaskRouter, validate_retry_policy
from task_registry import TaskExecutionRegistry
from udp_server import run_server


# ---------------------------------------------------------------------------
# Allowlisted Predefined Tasks (Top-level picklable callables only)
# ---------------------------------------------------------------------------

class TransientDashboardTaskError(Exception):
    """Simulated transient failure explicitly marked retryable=True."""
    retryable = True


def task_add_numbers(a: float, b: float) -> float:
    """Add two numbers remotely."""
    return a + b


def task_fibonacci(n: int) -> int:
    """Compute the n-th Fibonacci number iteratively."""
    a, b = 0, 1
    for _ in range(n):
        a, b = b, a + b
    return a


def task_prime_count(limit: int) -> int:
    """Count prime numbers up to `limit`."""
    if limit < 2:
        return 0
    sieve = [True] * (limit + 1)
    sieve[0] = sieve[1] = False
    for p in range(2, int(math.isqrt(limit)) + 1):
        if sieve[p]:
            sieve[p * p : limit + 1 : p] = [False] * len(range(p * p, limit + 1, p))
    return sum(1 for is_p in sieve if is_p)


def task_sha256_rounds(text: str, rounds: int = 100) -> str:
    """Compute iterative SHA-256 digest of text."""
    data = text.encode("utf-8")
    for _ in range(rounds):
        data = hashlib.sha256(data).digest()
    return data.hex()


def task_simulated_transient_error(message: str = "Temporary worker lock contention") -> None:
    """Raise a retryable=True error to test TaskRouter reassignment."""
    raise TransientDashboardTaskError(message)


def task_simulated_deterministic_error(message: str = "Invalid business input") -> None:
    """Raise a non-retryable ValueError to test fast-fail error classification."""
    raise ValueError(message)


def _validate_add_args(params: Dict[str, Any]) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
    a = params.get("a", 0)
    b = params.get("b", 0)
    if isinstance(a, bool) or not isinstance(a, (int, float)):
        raise ValueError("Parameter 'a' must be a number.")
    if isinstance(b, bool) or not isinstance(b, (int, float)):
        raise ValueError("Parameter 'b' must be a number.")
    if not (math.isfinite(a) and math.isfinite(b)):
        raise ValueError("Parameters 'a' and 'b' must be finite numbers.")
    return (a, b), {}


def _validate_fibonacci_args(params: Dict[str, Any]) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
    n = params.get("n", 10)
    if isinstance(n, bool) or not isinstance(n, int):
        raise ValueError("Parameter 'n' must be an integer.")
    if not (0 <= n <= 40):
        raise ValueError("Parameter 'n' must be between 0 and 40.")
    return (n,), {}


def _validate_prime_count_args(params: Dict[str, Any]) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
    limit = params.get("limit", 1000)
    if isinstance(limit, bool) or not isinstance(limit, int):
        raise ValueError("Parameter 'limit' must be an integer.")
    if not (2 <= limit <= 100_000):
        raise ValueError("Parameter 'limit' must be between 2 and 100000.")
    return (limit,), {}


def _validate_sha256_args(params: Dict[str, Any]) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
    text = params.get("text", "meshweaver")
    rounds = params.get("rounds", 100)
    if not isinstance(text, str) or len(text) > 2000:
        raise ValueError("Parameter 'text' must be a string up to 2000 characters.")
    if isinstance(rounds, bool) or not isinstance(rounds, int) or not (1 <= rounds <= 5000):
        raise ValueError("Parameter 'rounds' must be an integer between 1 and 5000.")
    return (text, rounds), {}


def _validate_error_msg_args(params: Dict[str, Any]) -> Tuple[Tuple[Any, ...], Dict[str, Any]]:
    message = params.get("message", "Simulated dashboard test error")
    if not isinstance(message, str) or not message.strip() or len(message) > 300:
        raise ValueError("Parameter 'message' must be a non-empty string up to 300 characters.")
    return (message,), {}


TASK_CATALOG: Dict[str, Dict[str, Any]] = {
    "add_numbers": {
        "name": "add_numbers",
        "description": "Add two numbers remotely (a + b).",
        "default_params": {"a": 15, "b": 27},
        "func": task_add_numbers,
        "validator": _validate_add_args,
    },
    "fibonacci": {
        "name": "fibonacci",
        "description": "Compute the n-th Fibonacci number (0 <= n <= 40).",
        "default_params": {"n": 20},
        "func": task_fibonacci,
        "validator": _validate_fibonacci_args,
    },
    "prime_count": {
        "name": "prime_count",
        "description": "Count prime numbers up to limit (2 <= limit <= 100000).",
        "default_params": {"limit": 5000},
        "func": task_prime_count,
        "validator": _validate_prime_count_args,
    },
    "sha256_rounds": {
        "name": "sha256_rounds",
        "description": "Run iterative SHA-256 hashing on input text.",
        "default_params": {"text": "meshweaver-p2p", "rounds": 250},
        "func": task_sha256_rounds,
        "validator": _validate_sha256_args,
    },
    "simulated_transient_error": {
        "name": "simulated_transient_error",
        "description": "Raise a retryable=True error to test TaskRouter reassignment.",
        "default_params": {"message": "Temporary lock contention"},
        "func": task_simulated_transient_error,
        "validator": _validate_error_msg_args,
    },
    "simulated_deterministic_error": {
        "name": "simulated_deterministic_error",
        "description": "Raise a non-retryable ValueError to test fast-fail classification.",
        "default_params": {"message": "Deterministic domain error"},
        "func": task_simulated_deterministic_error,
        "validator": _validate_error_msg_args,
    },
}


# ---------------------------------------------------------------------------
# Managed Node State
# ---------------------------------------------------------------------------

@dataclass
class ManagedNode:
    node_id: str
    host: str
    port: int
    role: str
    dht_node: DHTNode
    gossip_engine: GossipEngine
    task_registry: TaskExecutionRegistry
    server_task: Optional[asyncio.Task] = None
    status: str = "running"
    started_at: float = 0.0
    enforce_signatures: bool = False
    has_secret_key: bool = False

    def to_summary(self) -> Dict[str, Any]:
        metrics = self.gossip_engine.monitor.get_metrics()
        return {
            "node_id": self.node_id,
            "host": self.host,
            "port": self.port,
            "role": self.role,
            "status": self.status,
            "dht_peers_count": self.dht_node.routing_table.total_peers(),
            "tasks_tracked": self.task_registry.total_records(),
            "cpu_percent": metrics.cpu_percent,
            "ram_percent": metrics.ram_percent,
            "ram_used_mb": metrics.ram_used_mb,
            "ram_total_mb": metrics.ram_total_mb,
            "enforce_signatures": self.enforce_signatures,
            "has_secret_key": self.has_secret_key,
        }


def _find_free_udp_port(host: str = "127.0.0.1") -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind((host, 0))
        return int(s.getsockname()[1])


def _is_udp_port_available(host: str, port: int) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind((host, port))
        return True
    except OSError:
        return False
    finally:
        sock.close()


class DashboardManager:
    """
    Thread-safe controller owning MeshWeaver's background asyncio event loop,
    coordinator node, managed local worker nodes, task history, and logs.
    """

    def __init__(
        self,
        coordinator_host: str = "127.0.0.1",
        coordinator_port: int = 0,
        gossip_interval: float = 2.0,
    ) -> None:
        self.coordinator_host = coordinator_host
        self.coordinator_port = coordinator_port
        self.gossip_interval = gossip_interval

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._loop_thread: Optional[threading.Thread] = None
        self._started = threading.Event()
        self._state_lock = threading.Lock()

        self._nodes: Dict[str, ManagedNode] = {}
        self._coordinator: Optional[ManagedNode] = None
        self._router: Optional[TaskRouter] = None

        self._running_tasks: Dict[str, Dict[str, Any]] = {}
        self._task_history: Deque[Dict[str, Any]] = deque(maxlen=200)
        self._logs: Deque[Dict[str, Any]] = deque(maxlen=300)
        self._telemetry_history: Deque[Dict[str, Any]] = deque(maxlen=450)

        self._total_submitted = 0
        self._total_completed = 0
        self._total_failed = 0

    def _add_log(self, level: str, source: str, message: str) -> None:
        entry = {
            "timestamp": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "level": level,
            "source": source,
            "message": message,
        }
        with self._state_lock:
            self._logs.appendleft(entry)

    def start(self) -> None:
        """Start the background asyncio loop and the local coordinator node."""
        if self._loop_thread and self._loop_thread.is_alive():
            return

        self._started.clear()
        self._loop_thread = threading.Thread(
            target=self._run_event_loop,
            name="MeshWeaverDashboardLoop",
            daemon=True,
        )
        self._loop_thread.start()
        if not self._started.wait(timeout=5.0):
            raise RuntimeError("Failed to start MeshWeaver dashboard asyncio loop.")

        self._run_coro(self._init_coordinator())
        self._add_log("INFO", "Dashboard", "MeshWeaver Dashboard runtime initialized.")

    def stop(self) -> None:
        """Gracefully stop all managed nodes, coordinator, and background loop."""
        if not self._loop or self._loop.is_closed():
            return

        try:
            self._run_coro(self._shutdown_all_nodes(), timeout=5.0)
        except Exception:
            pass

        self._loop.call_soon_threadsafe(self._loop.stop)
        if self._loop_thread and self._loop_thread.is_alive():
            self._loop_thread.join(timeout=3.0)
        self._loop = None
        self._loop_thread = None

    def _run_event_loop(self) -> None:
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        self._loop = loop
        self._started.set()
        try:
            loop.run_forever()
        finally:
            pending = asyncio.all_tasks(loop)
            for t in pending:
                t.cancel()
            if pending:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            loop.close()

    def _run_coro(self, coro: Any, timeout: float = 15.0) -> Any:
        if not self._loop or self._loop.is_closed():
            raise RuntimeError("Dashboard asyncio loop is not running.")
        fut = asyncio.run_coroutine_threadsafe(coro, self._loop)
        return fut.result(timeout=timeout)

    async def _init_coordinator(self) -> None:
        port = self.coordinator_port if self.coordinator_port > 0 else _find_free_udp_port(self.coordinator_host)
        if not _is_udp_port_available(self.coordinator_host, port):
            raise OSError(f"Coordinator UDP port {port} is already in use.")

        dht_node = DHTNode(host=self.coordinator_host, port=port)
        gossip_engine = GossipEngine(dht_node=dht_node, interval=self.gossip_interval)
        task_registry = TaskExecutionRegistry()

        server_task = asyncio.create_task(
            run_server(
                host=self.coordinator_host,
                port=port,
                dht_node=dht_node,
                gossip_engine=gossip_engine,
                task_registry=task_registry,
            )
        )
        await asyncio.sleep(0.08)
        if server_task.done():
            gossip_engine.stop()
            raise ValueError(f"UDP port {chosen_port} failed to bind (port may already be in use).")

        coord = ManagedNode(
            node_id=dht_node.node_id.to_hex(),
            host=self.coordinator_host,
            port=port,
            role="coordinator",
            dht_node=dht_node,
            gossip_engine=gossip_engine,
            task_registry=task_registry,
            server_task=server_task,
            status="running",
            started_at=time.monotonic(),
        )
        with self._state_lock:
            self._coordinator = coord
            self._nodes[coord.node_id] = coord
            self._router = TaskRouter(
                gossip_engine=gossip_engine,
                stale_threshold=30.0,
                fallback_to_local=False,
                max_retries=1,
            )

        self._add_log(
            "INFO",
            "Coordinator",
            f"Coordinator online at {self.coordinator_host}:{port} ({coord.node_id[:12]}...)",
        )

    async def _shutdown_all_nodes(self) -> None:
        with self._state_lock:
            nodes = list(self._nodes.values())
        for node in nodes:
            if node.status == "running":
                await self._stop_node_async(node)

    async def _stop_node_async(self, node: ManagedNode) -> None:
        node.gossip_engine.stop()
        if node.server_task and not node.server_task.done():
            node.server_task.cancel()
            await asyncio.gather(node.server_task, return_exceptions=True)
        node.status = "stopped"

    # -----------------------------------------------------------------------
    # Public Thread-Safe API (Called from HTTP Thread)
    # -----------------------------------------------------------------------

    def start_node(
        self,
        host: str = "127.0.0.1",
        port: int = 0,
        bootstrap: Optional[str] = None,
        secret_key: Optional[str] = None,
        enforce_signatures: bool = False,
    ) -> Dict[str, Any]:
        if not isinstance(host, str) or host.strip() not in ("127.0.0.1", "localhost"):
            raise ValueError("Local dashboard nodes must bind to '127.0.0.1' or 'localhost'.")
        clean_host = "127.0.0.1" if host.strip() == "localhost" else host.strip()

        if isinstance(port, bool) or not isinstance(port, int) or not (0 <= port <= 65535):
            raise ValueError("Port must be an integer between 0 and 65535.")

        if bootstrap is not None:
            if not isinstance(bootstrap, str) or ":" not in bootstrap:
                raise ValueError("Bootstrap must be formatted as 'IP:PORT'.")
            b_host, b_port_str = bootstrap.strip().split(":", 1)
            if not b_host or not b_port_str.isdigit() or not (1 <= int(b_port_str) <= 65535):
                raise ValueError("Bootstrap must contain a valid IP and port (1..65535).")

        if secret_key is not None and (not isinstance(secret_key, str) or not secret_key.strip()):
            raise ValueError("secret_key must be a non-empty string if provided.")

        return self._run_coro(
            self._start_node_async(
                host=clean_host,
                port=port,
                bootstrap=bootstrap,
                secret_key=secret_key,
                enforce_signatures=bool(enforce_signatures),
            )
        )

    async def _start_node_async(
        self,
        host: str,
        port: int,
        bootstrap: Optional[str],
        secret_key: Optional[str],
        enforce_signatures: bool,
    ) -> Dict[str, Any]:
        chosen_port = port if port > 0 else _find_free_udp_port(host)
        if not _is_udp_port_available(host, chosen_port):
            self._add_log("WARNING", "NodeManager", f"Port conflict on {host}:{chosen_port}.")
            raise ValueError(f"UDP port {chosen_port} is already in use.")

        dht_node = DHTNode(host=host, port=chosen_port)
        gossip_engine = GossipEngine(dht_node=dht_node, interval=self.gossip_interval)
        task_registry = TaskExecutionRegistry()

        server_task = asyncio.create_task(
            run_server(
                host=host,
                port=chosen_port,
                dht_node=dht_node,
                gossip_engine=gossip_engine,
                task_registry=task_registry,
                secret_key=secret_key,
                enforce_signatures=enforce_signatures,
            )
        )
        await asyncio.sleep(0.08)
        if server_task.done():
            gossip_engine.stop()
            raise ValueError(f"UDP port {chosen_port} failed to bind (port may already be in use).")

        node = ManagedNode(
            node_id=dht_node.node_id.to_hex(),
            host=host,
            port=chosen_port,
            role="worker",
            dht_node=dht_node,
            gossip_engine=gossip_engine,
            task_registry=task_registry,
            server_task=server_task,
            status="running",
            started_at=time.monotonic(),
            enforce_signatures=enforce_signatures,
            has_secret_key=bool(secret_key),
        )

        with self._state_lock:
            self._nodes[node.node_id] = node
            coord = self._coordinator

        # Bootstrap into specified peer or local coordinator so DHT + Gossip sync immediately
        target_bootstrap = bootstrap
        if not target_bootstrap and coord and coord.status == "running":
            target_bootstrap = f"{coord.host}:{coord.port}"

        if target_bootstrap:
            b_ip, b_port_str = target_bootstrap.strip().split(":", 1)
            ok = await dht_node.bootstrap(b_ip, int(b_port_str), timeout=2.0)
            if ok:
                await gossip_engine.send_gossip_tick()
                if coord and coord.status == "running":
                    await coord.gossip_engine.send_gossip_tick()
                self._add_log(
                    "INFO",
                    "NodeManager",
                    f"Worker {node.node_id[:10]}.. started on {host}:{chosen_port} and bootstrapped to {target_bootstrap}.",
                )
            else:
                self._add_log(
                    "WARNING",
                    "NodeManager",
                    f"Worker {node.node_id[:10]}.. started on {host}:{chosen_port}, but bootstrap to {target_bootstrap} timed out.",
                )
        else:
            self._add_log(
                "INFO",
                "NodeManager",
                f"Worker {node.node_id[:10]}.. started standalone on {host}:{chosen_port}.",
            )

        return node.to_summary()

    def stop_node(self, node_id: str) -> Dict[str, Any]:
        if not isinstance(node_id, str) or not node_id.strip():
            raise ValueError("node_id must be a non-empty string.")
        clean_id = node_id.strip()

        with self._state_lock:
            node = self._nodes.get(clean_id)
            if node is None:
                raise KeyError(f"Node {clean_id!r} not found.")
            if node.role == "coordinator":
                raise ValueError("Cannot stop the dashboard coordinator node while dashboard is running.")
            if node.status != "running":
                return node.to_summary()

        self._run_coro(self._stop_node_async(node))
        self._add_log("INFO", "NodeManager", f"Stopped worker node {clean_id[:10]}.. ({node.host}:{node.port}).")
        return node.to_summary()

    def get_overview(self) -> Dict[str, Any]:
        with self._state_lock:
            total_nodes = len(self._nodes)
            active_nodes = sum(1 for n in self._nodes.values() if n.status == "running")
            active_workers = sum(
                1 for n in self._nodes.values() if n.status == "running" and n.role == "worker"
            )
            coord = self._coordinator
            router = self._router
            discovered_peers = coord.dht_node.routing_table.total_peers() if coord else 0
            telemetry_peers = len(coord.gossip_engine.peer_telemetry) if coord else 0
            running_count = len(self._running_tasks)
            total_submitted = self._total_submitted
            total_completed = self._total_completed
            total_failed = self._total_failed

        total_finished = total_completed + total_failed
        success_rate: Optional[float] = (
            round((total_completed / total_finished) * 100.0, 1) if total_finished > 0 else None
        )

        # Compute overall system health from real coordinator, worker, telemetry, and task states
        stale_threshold = router.stale_threshold if router else 30.0
        now_wall = time.time()
        stale_peer_count = 0
        if coord:
            for rec in coord.gossip_engine.peer_telemetry.values():
                if (now_wall - rec.last_updated) > stale_threshold:
                    stale_peer_count += 1

        health_state = "Healthy"
        health_reasons: List[str] = []

        if not coord or coord.status != "running":
            health_state = "Critical"
            health_reasons.append("Coordinator node is offline.")
        else:
            if active_workers == 0:
                health_state = "Warning"
                health_reasons.append("No active worker nodes running.")
            if stale_peer_count > 0:
                health_state = "Warning"
                health_reasons.append(f"{stale_peer_count} peer(s) have stale telemetry (>{stale_threshold:.0f}s).")
            if total_finished >= 3 and total_completed == 0:
                health_state = "Critical"
                health_reasons.append("All executed tasks have failed.")
            elif total_finished >= 2 and (total_failed / total_finished) >= 0.5:
                if health_state != "Critical":
                    health_state = "Warning"
                health_reasons.append(f"High task failure rate ({total_failed}/{total_finished} failed).")

        if not health_reasons:
            health_reasons.append("Coordinator online, active workers connected, and telemetry fresh.")

        return {
            "total_nodes": total_nodes,
            "active_nodes": active_nodes,
            "active_workers": active_workers,
            "discovered_peers": discovered_peers,
            "telemetry_peers": telemetry_peers,
            "running_tasks": running_count,
            "total_submitted_tasks": total_submitted,
            "completed_tasks": total_completed,
            "failed_tasks": total_failed,
            "success_rate": success_rate,
            "health": {
                "state": health_state,
                "reasons": health_reasons,
                "stale_peers": stale_peer_count,
            },
            "coordinator": coord.to_summary() if coord else None,
        }

    def get_nodes_and_peers(self) -> Dict[str, Any]:
        with self._state_lock:
            managed = [n.to_summary() for n in self._nodes.values()]
            coord = self._coordinator
            router = self._router

        stale_threshold = router.stale_threshold if router else 30.0
        dht_peers: List[Dict[str, Any]] = []
        if coord:
            now_wall = time.time()
            for p in coord.dht_node.routing_table.all_peers():
                telem = coord.gossip_engine.peer_telemetry.get(p.node_id)
                ref_ts = telem.last_updated if telem else p.last_seen
                age_s = round(max(0.0, now_wall - ref_ts), 1)
                last_seen_utc = datetime.fromtimestamp(ref_ts, tz=timezone.utc).strftime("%H:%M:%S UTC")
                dht_peers.append(
                    {
                        "node_id": p.node_id,
                        "ip": p.ip,
                        "port": p.port,
                        "last_seen_age_s": age_s,
                        "last_seen_utc": last_seen_utc,
                        "is_stale": age_s > stale_threshold,
                        "cpu_percent": telem.metrics.cpu_percent if telem else None,
                        "ram_percent": telem.metrics.ram_percent if telem else None,
                        "ram_free_mb": telem.metrics.ram_free_mb if telem else None,
                    }
                )

        return {
            "managed_nodes": managed,
            "dht_peers": dht_peers,
        }

    def get_telemetry(self) -> Dict[str, Any]:
        with self._state_lock:
            coord = self._coordinator
            router = self._router

        if not coord:
            return {
                "local": None,
                "peers": [],
                "history": [],
                "stale_threshold": 30.0,
                "updated_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
            }

        local_metrics = coord.gossip_engine.monitor.get_metrics()
        now_wall = time.time()
        stale_threshold = getattr(router, "stale_threshold", 30.0) if router else 30.0
        peers_list: List[Dict[str, Any]] = []
        for nid, rec in coord.gossip_engine.peer_telemetry.items():
            age_s = round(max(0.0, now_wall - rec.last_updated), 1)
            peers_list.append(
                {
                    "node_id": nid,
                    "endpoint": f"{rec.peer.ip}:{rec.peer.port}",
                    "cpu_percent": rec.metrics.cpu_percent,
                    "ram_percent": rec.metrics.ram_percent,
                    "ram_used_mb": rec.metrics.ram_used_mb,
                    "ram_free_mb": rec.metrics.ram_free_mb,
                    "ram_total_mb": rec.metrics.ram_total_mb,
                    "age_seconds": age_s,
                    "is_stale": age_s > stale_threshold,
                }
            )

        sample = {
            "ts": round(now_wall, 3),
            "time": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "local_cpu": local_metrics.cpu_percent,
            "local_ram": local_metrics.ram_percent,
            "peer_avg_cpu": round(
                sum(p["cpu_percent"] for p in peers_list) / len(peers_list), 2
            )
            if peers_list
            else None,
            "peer_avg_ram": round(
                sum(p["ram_percent"] for p in peers_list) / len(peers_list), 2
            )
            if peers_list
            else None,
        }
        with self._state_lock:
            self._telemetry_history.append(sample)
            history = list(self._telemetry_history)

        return {
            "local": local_metrics.to_dict(),
            "peers": peers_list,
            "history": history,
            "stale_threshold": stale_threshold,
            "updated_utc": datetime.now(timezone.utc).strftime("%H:%M:%S UTC"),
        }

    def get_task_catalog(self) -> List[Dict[str, Any]]:
        return [
            {
                "name": entry["name"],
                "description": entry["description"],
                "default_params": entry["default_params"],
            }
            for entry in TASK_CATALOG.values()
        ]

    def submit_task(
        self,
        task_name: str,
        params: Optional[Dict[str, Any]] = None,
        timeout: float = 5.0,
        max_retries: int = 1,
        retry_on_remote_error: Any = False,
        fallback_to_local: bool = False,
    ) -> Dict[str, Any]:
        if not isinstance(task_name, str) or task_name not in TASK_CATALOG:
            raise ValueError(f"Unknown or unapproved task: {task_name!r}.")

        if params is None:
            params = {}
        if not isinstance(params, dict):
            raise ValueError("Task 'params' must be a JSON object.")

        if isinstance(timeout, bool) or not isinstance(timeout, (int, float)) or not (0.1 <= float(timeout) <= 30.0):
            raise ValueError("timeout must be a number between 0.1 and 30.0 seconds.")
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or not (0 <= max_retries <= 10):
            raise ValueError("max_retries must be an integer between 0 and 10.")
        if not isinstance(fallback_to_local, bool):
            raise ValueError("fallback_to_local must be a boolean.")
        validate_retry_policy(retry_on_remote_error)

        spec = TASK_CATALOG[task_name]
        args, kwargs = spec["validator"](params)
        func: Callable = spec["func"]
        task_id = f"task_{uuid.uuid4().hex[:12]}"

        running_entry = {
            "task_id": task_id,
            "task_name": task_name,
            "params": params,
            "status": "running",
            "started_at": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            "executed_by": None,
            "target_node_id": None,
            "round_trip_ms": None,
            "attempts": 0,
            "retries": 0,
            "result": None,
        }
        with self._state_lock:
            self._total_submitted += 1
            self._running_tasks[task_id] = running_entry
            router = self._router

        if router is None:
            raise RuntimeError("TaskRouter is not initialized.")

        self._add_log("INFO", "TaskRouter", f"Dispatching [{task_id}] ({task_name})...")
        return self._run_coro(
            self._dispatch_and_record(
                router=router,
                func=func,
                args=args,
                kwargs=kwargs,
                task_id=task_id,
                task_name=task_name,
                params=params,
                timeout=float(timeout),
                max_retries=max_retries,
                retry_on_remote_error=retry_on_remote_error,
                fallback_to_local=fallback_to_local,
            ),
            timeout=float(timeout) * (max_retries + 2) + 5.0,
        )

    async def _dispatch_and_record(
        self,
        *,
        router: TaskRouter,
        func: Callable,
        args: Tuple[Any, ...],
        kwargs: Dict[str, Any],
        task_id: str,
        task_name: str,
        params: Dict[str, Any],
        timeout: float,
        max_retries: int,
        retry_on_remote_error: Any,
        fallback_to_local: bool,
    ) -> Dict[str, Any]:
        orig_fallback = router.fallback_to_local
        router.fallback_to_local = fallback_to_local
        try:
            # Refresh gossip before routing if coordinator has peers
            with self._state_lock:
                coord = self._coordinator
            if coord:
                await coord.gossip_engine.send_gossip_tick()

            resp = await router.dispatch_task(
                func,
                args=args,
                kwargs=kwargs,
                task_id=task_id,
                timeout=timeout,
                max_retries=max_retries,
                retry_on_remote_error=retry_on_remote_error,
            )
            record = {
                "task_id": resp.task_id,
                "task_name": task_name,
                "params": params,
                "status": resp.status,
                "result": resp.result if isinstance(resp.result, (str, int, float, bool)) else repr(resp.result),
                "executed_by": resp.executed_by,
                "target_node_id": resp.target_node_id,
                "round_trip_ms": resp.round_trip_ms,
                "attempts": resp.attempts,
                "retries": resp.retries,
                "completed_at": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            }
            with self._state_lock:
                self._running_tasks.pop(task_id, None)
                self._task_history.appendleft(record)
                if resp.status == "ok":
                    self._total_completed += 1
                else:
                    self._total_failed += 1

            log_lvl = "INFO" if resp.status == "ok" else "ERROR"
            self._add_log(
                log_lvl,
                "TaskRouter",
                f"Task [{task_id}] finished status={resp.status!r} by={resp.executed_by} "
                f"(attempts={resp.attempts}, retries={resp.retries}, {resp.round_trip_ms}ms)",
            )
            return record
        except (NoPeerAvailableError, TimeoutError, ConnectionResetError, OSError, RuntimeError) as exc:
            record = {
                "task_id": task_id,
                "task_name": task_name,
                "params": params,
                "status": "error",
                "result": f"{type(exc).__name__}: {exc}",
                "executed_by": "none",
                "target_node_id": None,
                "round_trip_ms": 0.0,
                "attempts": 0,
                "retries": 0,
                "completed_at": datetime.now(timezone.utc).strftime("%H:%M:%S"),
            }
            with self._state_lock:
                self._running_tasks.pop(task_id, None)
                self._task_history.appendleft(record)
                self._total_failed += 1

            self._add_log("ERROR", "TaskRouter", f"Task [{task_id}] failed: {type(exc).__name__}: {exc}")
            return record
        finally:
            router.fallback_to_local = orig_fallback

    def get_tasks(self) -> Dict[str, Any]:
        with self._state_lock:
            return {
                "running": list(self._running_tasks.values()),
                "history": list(self._task_history),
            }

    def get_logs(self) -> List[Dict[str, Any]]:
        with self._state_lock:
            return list(self._logs)
