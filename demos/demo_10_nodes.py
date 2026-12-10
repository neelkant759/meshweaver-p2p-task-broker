"""
MeshWeaver Demo 2: 10-Node Dynamic Mesh Discovery, Gossip, Routing & Recovery

Demonstrates:
1. Spawning 10 independent MeshWeaver nodes on unique ephemeral UDP ports
   with a configurable bind host (no hardcoded topology).
2. Single-entry bootstrapping: Node 0 acts as the seed node; Nodes 1..9 join dynamically.
3. Recursive Kademlia DHT peer discovery & epidemic Gossip CPU/RAM telemetry exchange.
4. Intelligent TaskRouter dispatch of a complex closure task across the 10-node mesh.
5. Worker failure simulation, automatic task reassignment, cross-task peer quarantine,
   and gossip-driven peer recovery upon worker restart.
6. Clean coordinated shutdown of all 10 nodes.

Usage (from project root):
    python demos/demo_10_nodes.py
"""

from __future__ import annotations

import argparse
import asyncio
import os
import socket
import sys
import time
from typing import List

# Ensure project root is in sys.path
sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from dht import DHTNode, NodeID
from gossip import GossipEngine
from router import TaskRouter
from task_registry import TaskExecutionRegistry
from udp_server import run_server


def resolve_default_host() -> str:
    """Resolve local host address dynamically without hardcoding an IP literal."""
    return socket.gethostbyname("localhost")


def find_free_ports(bind_host: str, count: int) -> List[int]:
    """Allocate distinct available UDP ports on the given bind host."""
    ports: List[int] = []
    sockets: List[socket.socket] = []
    for _ in range(count):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind((bind_host, 0))
        ports.append(s.getsockname()[1])
        sockets.append(s)
    for s in sockets:
        s.close()
    return ports


async def wait_until(predicate, timeout: float = 5.0, poll_interval: float = 0.05) -> bool:
    """Poll `predicate()` until True or `timeout` seconds elapse."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(poll_interval)
    return bool(predicate())


def build_analytics_task(factor: int):
    """Return a closure task to validate Cloudpickle serialization across the 10-node mesh."""
    def compute(values: List[int]) -> dict:
        scaled = [v * factor for v in values]
        return {
            "count": len(scaled),
            "sum": sum(scaled),
            "pid": os.getpid(),
        }
    return compute


async def run_10_nodes_demo(bind_host: str | None = None) -> None:
    host = bind_host or resolve_default_host()
    node_count = 10
    ports = find_free_ports(host, node_count)

    print("=" * 75)
    print(f"   MeshWeaver 10-Node Integration: DHT, Gossip, Routing & Auto-Recovery")
    print("=" * 75)

    nodes: List[DHTNode] = []
    gossips: List[GossipEngine] = []
    registries: List[TaskExecutionRegistry] = []
    servers: List[asyncio.Task] = []

    # 1. Initialize and start 10 full MeshWeaver nodes
    for i in range(node_count):
        dht = DHTNode(
            node_id=NodeID.from_string(f"mesh_node_cluster_{i}"),
            host=host,
            port=ports[i],
        )
        gossip = GossipEngine(dht_node=dht, interval=0.35, fanout=4)
        registry = TaskExecutionRegistry()
        nodes.append(dht)
        gossips.append(gossip)
        registries.append(registry)
        task = asyncio.create_task(
            run_server(
                host,
                ports[i],
                dht_node=dht,
                gossip_engine=gossip,
                task_registry=registry,
            )
        )
        servers.append(task)

    await asyncio.sleep(0.15)
    print(f"[+] All {node_count} nodes initialized on {host}:{ports[0]}..{ports[-1]}")

    try:
        # 2. Sequential dynamic joining via Node 0
        print("\n[*] Nodes 1 through 9 joining dynamic mesh via Node 0...")
        for i in range(1, node_count):
            boot_ok = await nodes[i].bootstrap(host, ports[0], timeout=2.0)
            status_symbol = "[+]" if boot_ok else "[-]"
            print(f"    {status_symbol} Node {i} ({ports[i]}) joined -> Discovered {nodes[i].routing_table.total_peers()} peer(s)")

        # 3. Wait for Gossip CPU/RAM telemetry convergence across all 9 workers on Node 0
        converged = await wait_until(
            lambda: len(gossips[0].peer_telemetry) >= node_count - 1,
            timeout=5.0,
        )
        print(
            f"\n[*] Gossip Telemetry Convergence at Node 0: "
            f"{len(gossips[0].peer_telemetry)}/{node_count - 1} workers tracked (converged={converged})"
        )

        # 4. Dispatch a complex closure task via TaskRouter
        router = TaskRouter(
            gossip_engine=gossips[0],
            stale_threshold=30.0,
            max_retries=2,
            failure_threshold=1,
            unhealthy_cooldown=15.0,
        )
        closure_fn = build_analytics_task(factor=3)
        res1 = await router.dispatch_task(closure_fn, args=([1, 2, 3, 4],), timeout=2.0)
        assert res1.status == "ok" and res1.result["sum"] == 30
        print(
            f"[+] Task 1 ({res1.task_id}) executed by {res1.executed_by} "
            f"in {res1.round_trip_ms:.2f}ms -> {res1.result}"
        )

        # 5. Simulate failure of the currently selected best worker
        failed_peer, _ = router.select_target_peer()
        failed_idx = ports.index(failed_peer.port)
        print(f"\n[*] Simulating failure of Worker {failed_idx} ({failed_peer.ip}:{failed_peer.port})...")
        servers[failed_idx].cancel()
        await asyncio.gather(servers[failed_idx], return_exceptions=True)

        # Next dispatch hits failed worker -> reassigns -> quarantines failed worker
        res2 = await router.dispatch_task(
            build_analytics_task(factor=5),
            args=([2, 4],),
            timeout=0.5,
            max_retries=2,
        )
        assert res2.status == "ok" and res2.result["sum"] == 30
        assert res2.retries >= 1
        assert failed_peer.node_id.lower() in router.get_unhealthy_peers()
        print(
            f"[+] Task 2 ({res2.task_id}) automatically reassigned (retries={res2.retries}) "
            f"to healthy worker {res2.executed_by}; failed peer quarantined."
        )

        # Subsequent dispatch skips quarantined worker immediately (0 retries)
        res3 = await router.dispatch_task(
            build_analytics_task(factor=2),
            args=([5, 5],),
            timeout=0.5,
            max_retries=2,
        )
        assert res3.status == "ok" and res3.retries == 0
        print(f"[+] Task 3 ({res3.task_id}) bypassed quarantined peer directly (retries=0) -> {res3.executed_by}")

        # 6. Restart failed worker and verify gossip-driven recovery
        print(f"\n[*] Restarting Worker {failed_idx} on {host}:{ports[failed_idx]}...")
        failure_ts = router._peer_failures[failed_peer.node_id.lower()].last_failed_at
        servers[failed_idx] = asyncio.create_task(
            run_server(
                host,
                ports[failed_idx],
                dht_node=nodes[failed_idx],
                gossip_engine=gossips[failed_idx],
                task_registry=registries[failed_idx],
            )
        )
        recovered = await wait_until(
            lambda: (
                failed_peer.node_id.lower() in gossips[0].peer_telemetry
                and gossips[0].peer_telemetry[failed_peer.node_id.lower()].last_updated > failure_ts
            ),
            timeout=4.0,
        )
        assert recovered, "Restarted worker failed to send fresh gossip heartbeat."
        assert failed_peer.node_id.lower() not in router.get_unhealthy_peers()
        print(f"[+] Worker {failed_idx} recovered automatically via fresh Gossip heartbeat!")

    finally:
        print("\n[*] Terminating all 10 demonstration nodes...")
        for s in servers:
            if not s.done():
                s.cancel()
        await asyncio.gather(*servers, return_exceptions=True)
        print("[+] All 10 node sockets and background tasks closed cleanly.")


def main() -> None:
    parser = argparse.ArgumentParser(description="MeshWeaver 10-Node Integration Demo")
    parser.add_argument("--host", default=None, help="Bind host (defaults to resolved localhost)")
    args = parser.parse_args()
    try:
        asyncio.run(run_10_nodes_demo(bind_host=args.host))
    except KeyboardInterrupt:
        print("\nDemo interrupted by user.")


if __name__ == "__main__":
    main()
