"""
MeshWeaver Regression & 10-Node Integration Tests:
1. Cross-task peer failure quarantine, cooldown expiry, and gossip-driven recovery in TaskRouter.
2. GossipEngine stale telemetry pruning.
3. Full 10-node live cluster integration: dynamic bootstrap, DHT + Gossip convergence,
   remote closure execution, worker failover, quarantine bypass, recovery, and clean shutdown.
"""

from __future__ import annotations

import asyncio
import socket
import time
import unittest
from typing import List

from dht import DHTNode, NodeID, Peer
from gossip import GossipEngine, NodeResourceMetrics, PeerTelemetry
from router import NoPeerAvailableError, TaskRouter
from task_registry import TaskExecutionRegistry
from udp_server import run_server


def _find_free_ports(host: str, count: int) -> List[int]:
    ports: List[int] = []
    socks: List[socket.socket] = []
    for _ in range(count):
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.bind((host, 0))
        ports.append(s.getsockname()[1])
        socks.append(s)
    for s in socks:
        s.close()
    return ports


async def _wait_until(predicate, timeout: float = 5.0, interval: float = 0.05) -> bool:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return bool(predicate())


def _sample_metrics(cpu: float, free_ram: float, ts: float) -> NodeResourceMetrics:
    return NodeResourceMetrics(
        cpu_percent=cpu,
        ram_total_mb=8192.0,
        ram_used_mb=8192.0 - free_ram,
        ram_free_mb=free_ram,
        ram_percent=round(100.0 * (8192.0 - free_ram) / 8192.0, 2),
        timestamp=ts,
    )


class TestPeerHealthAndQuarantineUnit(unittest.TestCase):
    """Deterministic unit tests for TaskRouter peer health tracking and Gossip pruning."""

    def setUp(self) -> None:
        self.dht = DHTNode(node_id=NodeID.from_string("router_coord"), host="127.0.0.1", port=0)
        self.gossip = GossipEngine(dht_node=self.dht)
        self.now = 1000.0
        self.peer_a_id = NodeID.from_string("worker_a").to_hex()
        self.peer_b_id = NodeID.from_string("worker_b").to_hex()
        self.gossip.peer_telemetry[self.peer_a_id] = PeerTelemetry(
            peer=Peer(node_id=self.peer_a_id, ip="127.0.0.1", port=9001, last_seen=self.now),
            metrics=_sample_metrics(cpu=10.0, free_ram=4096.0, ts=self.now),
            last_updated=self.now,
        )
        self.gossip.peer_telemetry[self.peer_b_id] = PeerTelemetry(
            peer=Peer(node_id=self.peer_b_id, ip="127.0.0.1", port=9002, last_seen=self.now),
            metrics=_sample_metrics(cpu=30.0, free_ram=4096.0, ts=self.now),
            last_updated=self.now,
        )

    def test_quarantine_skips_failed_peer_and_recovers_on_gossip_heartbeat(self) -> None:
        router = TaskRouter(self.gossip, failure_threshold=1, unhealthy_cooldown=15.0)

        selected, _ = router.select_target_peer(now=self.now)
        self.assertEqual(selected.node_id, self.peer_a_id)

        # Peer A fails at t=1001.0 -> quarantined until t=1016.0
        router.record_peer_failure(self.peer_a_id, now=self.now + 1.0)
        self.assertIn(self.peer_a_id, router.get_unhealthy_peers(now=self.now + 2.0))

        # Subsequent selection immediately bypasses Peer A and selects Peer B
        next_selected, _ = router.select_target_peer(now=self.now + 2.0)
        self.assertEqual(next_selected.node_id, self.peer_b_id)

        # Newer gossip heartbeat arrives for Peer A at t=1003.0 -> auto-recovers
        self.gossip.peer_telemetry[self.peer_a_id].last_updated = self.now + 3.0
        recovered_selected, _ = router.select_target_peer(now=self.now + 3.5)
        self.assertEqual(recovered_selected.node_id, self.peer_a_id)
        self.assertEqual(router.get_unhealthy_peers(now=self.now + 3.5), [])

    def test_quarantine_expires_after_unhealthy_cooldown(self) -> None:
        router = TaskRouter(self.gossip, failure_threshold=1, unhealthy_cooldown=10.0)
        router.record_peer_failure(self.peer_a_id, now=self.now)
        self.assertEqual(router.select_target_peer(now=self.now + 5.0)[0].node_id, self.peer_b_id)

        # At t=1010.0 cooldown has elapsed -> Peer A eligible again
        self.assertEqual(router.select_target_peer(now=self.now + 10.0)[0].node_id, self.peer_a_id)

    def test_failure_threshold_and_success_reset(self) -> None:
        router = TaskRouter(self.gossip, failure_threshold=2, unhealthy_cooldown=10.0)
        router.record_peer_failure(self.peer_a_id, now=self.now)
        self.assertEqual(router.get_unhealthy_peers(now=self.now + 1.0), [])

        router.record_peer_success(self.peer_a_id)
        router.record_peer_failure(self.peer_a_id, now=self.now + 2.0)
        self.assertEqual(router.get_unhealthy_peers(now=self.now + 2.5), [])

        router.record_peer_failure(self.peer_a_id, now=self.now + 3.0)
        self.assertIn(self.peer_a_id, router.get_unhealthy_peers(now=self.now + 3.5))

    def test_all_peers_quarantined_raises_no_peer_available(self) -> None:
        router = TaskRouter(self.gossip, failure_threshold=1, unhealthy_cooldown=10.0)
        router.record_peer_failure(self.peer_a_id, now=self.now)
        router.record_peer_failure(self.peer_b_id, now=self.now)
        with self.assertRaises(NoPeerAvailableError):
            router.select_target_peer(now=self.now + 1.0)

    def test_invalid_health_config_raises_value_error(self) -> None:
        with self.assertRaises(ValueError):
            TaskRouter(self.gossip, failure_threshold=0)
        with self.assertRaises(ValueError):
            TaskRouter(self.gossip, unhealthy_cooldown=-1.0)

    def test_gossip_prune_stale_telemetry(self) -> None:
        self.gossip.peer_telemetry[self.peer_a_id].last_updated = self.now - 50.0
        pruned = self.gossip.prune_stale_telemetry(max_age=30.0, now=self.now)
        self.assertEqual(pruned, 1)
        self.assertNotIn(self.peer_a_id, self.gossip.peer_telemetry)
        self.assertIn(self.peer_b_id, self.gossip.peer_telemetry)


class TestTenNodeClusterIntegration(unittest.IsolatedAsyncioTestCase):
    """End-to-end 10-node live cluster test covering discovery, gossip, routing, failover, and recovery."""

    async def test_ten_node_cluster_discovery_gossip_routing_failover_and_recovery(self) -> None:
        host = socket.gethostbyname("localhost")
        node_count = 10
        ports = _find_free_ports(host, node_count)

        nodes: List[DHTNode] = []
        gossips: List[GossipEngine] = []
        registries: List[TaskExecutionRegistry] = []
        servers: List[asyncio.Task] = []

        for i in range(node_count):
            dht = DHTNode(node_id=NodeID.from_string(f"test_cluster_10_{i}"), host=host, port=ports[i])
            gossip = GossipEngine(dht_node=dht, interval=0.3, fanout=4)
            registry = TaskExecutionRegistry()
            nodes.append(dht)
            gossips.append(gossip)
            registries.append(registry)
            servers.append(
                asyncio.create_task(
                    run_server(host, ports[i], dht_node=dht, gossip_engine=gossip, task_registry=registry)
                )
            )

        try:
            await asyncio.sleep(0.15)
            for i in range(1, node_count):
                ok = await nodes[i].bootstrap(host, ports[0], timeout=2.0)
                self.assertTrue(ok, f"Node {i} failed to bootstrap via seed node.")

            converged = await _wait_until(
                lambda: len(gossips[0].peer_telemetry) >= node_count - 1,
                timeout=5.0,
            )
            self.assertTrue(converged, "Gossip telemetry did not converge across all 9 workers.")

            router = TaskRouter(
                gossip_engine=gossips[0],
                stale_threshold=30.0,
                max_retries=2,
                failure_threshold=1,
                unhealthy_cooldown=15.0,
            )

            def make_closure(mult: int):
                def calc(vals: List[int]) -> int:
                    return sum(v * mult for v in vals)
                return calc

            # 1. Normal remote dispatch
            res1 = await router.dispatch_task(make_closure(3), args=([1, 2, 3],), timeout=2.0)
            self.assertEqual(res1.status, "ok")
            self.assertEqual(res1.result, 18)

            # 2. Stop the currently selected best worker and verify reassignment + quarantine
            target_peer, _ = router.select_target_peer()
            failed_idx = ports.index(target_peer.port)
            servers[failed_idx].cancel()
            await asyncio.gather(servers[failed_idx], return_exceptions=True)

            res2 = await router.dispatch_task(make_closure(4), args=([2, 3],), timeout=0.5, max_retries=2)
            self.assertEqual(res2.status, "ok")
            self.assertEqual(res2.result, 20)
            self.assertGreaterEqual(res2.retries, 1)
            self.assertNotEqual(res2.target_node_id, target_peer.node_id)
            self.assertIn(target_peer.node_id.lower(), router.get_unhealthy_peers())

            # 3. Next task bypasses quarantined peer immediately (0 retries)
            res3 = await router.dispatch_task(make_closure(2), args=([5, 5],), timeout=0.5, max_retries=2)
            self.assertEqual(res3.status, "ok")
            self.assertEqual(res3.result, 20)
            self.assertEqual(res3.retries, 0)

            # 4. Restart failed worker and verify gossip-driven recovery clears quarantine
            failure_ts = router._peer_failures[target_peer.node_id.lower()].last_failed_at
            servers[failed_idx] = asyncio.create_task(
                run_server(
                    host,
                    ports[failed_idx],
                    dht_node=nodes[failed_idx],
                    gossip_engine=gossips[failed_idx],
                    task_registry=registries[failed_idx],
                )
            )
            recovered = await _wait_until(
                lambda: (
                    target_peer.node_id.lower() in gossips[0].peer_telemetry
                    and gossips[0].peer_telemetry[target_peer.node_id.lower()].last_updated > failure_ts
                ),
                timeout=4.0,
            )
            self.assertTrue(recovered, "Restarted worker did not recover via gossip heartbeat.")
            self.assertNotIn(target_peer.node_id.lower(), router.get_unhealthy_peers())
        finally:
            for s in servers:
                if not s.done():
                    s.cancel()
            await asyncio.gather(*servers, return_exceptions=True)


if __name__ == "__main__":
    unittest.main()
