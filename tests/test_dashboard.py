"""
MeshWeaver Interactive Web Dashboard Test Suite
Tests HTTP static serving, CSRF/same-origin protections, node lifecycle management,
DHT/Gossip telemetry APIs, allowlisted task submission via TaskRouter, and error handling.
"""

from __future__ import annotations

import json
import socket
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from dashboard.app import create_dashboard_server


class TestMeshWeaverDashboard(unittest.TestCase):
    """End-to-end integration tests for the MeshWeaver HTTP Dashboard."""

    def setUp(self) -> None:
        self.server, self.manager = create_dashboard_server(
            http_host="127.0.0.1",
            http_port=0,
            coordinator_port=0,
        )
        self.port = self.server.server_address[1]
        self.base_url = f"http://127.0.0.1:{self.port}"
        self.http_thread = threading.Thread(
            target=self.server.serve_forever,
            daemon=True,
        )
        self.http_thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.manager.stop()
        if self.http_thread.is_alive():
            self.http_thread.join(timeout=2.0)

    def _get(self, path: str) -> tuple[int, str]:
        with urlopen(f"{self.base_url}{path}", timeout=5.0) as resp:
            return resp.status, resp.read().decode("utf-8")

    def _post_json(
        self,
        path: str,
        payload: dict,
        headers: dict | None = None,
    ) -> tuple[int, dict]:
        req_headers = {
            "Content-Type": "application/json",
            "X-MeshWeaver-Dashboard": "1",
        }
        if headers is not None:
            req_headers = headers
        req = Request(
            f"{self.base_url}{path}",
            data=json.dumps(payload).encode("utf-8"),
            headers=req_headers,
            method="POST",
        )
        try:
            with urlopen(req, timeout=10.0) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as err:
            try:
                return err.code, json.loads(err.read().decode("utf-8"))
            finally:
                err.close()

    def test_static_assets_and_traversal_protection(self) -> None:
        status, html = self._get("/")
        self.assertEqual(status, 200)
        self.assertIn("MeshWeaver Dashboard", html)
        for required_id in (
            "stat-success-rate",
            "health-state-label",
            "capabilities-tbody",
            "task-search-input",
            "completed-tasks-tbody",
            "failed-tasks-tbody",
            "metric-local-cpu",
            "metric-local-ram",
            "telemetry-stale-banner",
            "telemetry-range-note",
            "telemetry-last-updated",
            "data-telemetry-range=\"60\"",
            "data-telemetry-range=\"300\"",
            "data-telemetry-range=\"900\"",
            "theme-toggle-btn",
        ):
            self.assertIn(required_id, html)

        status_js, js = self._get("/static/app.js")
        self.assertEqual(status_js, 200)
        self.assertIn("X-MeshWeaver-Dashboard", js)
        self.assertIn("CAPABILITIES", js)
        self.assertIn("mw-dashboard-theme", js)

        status_css, css = self._get("/static/styles.css")
        self.assertEqual(status_css, 200)
        self.assertIn(".logs-box", css)
        self.assertIn("[data-bs-theme=\"light\"]", css)
        self.assertIn("@media (max-width: 991.98px)", css)
        self.assertIn("@media (max-width: 575.98px)", css)

        with self.assertRaises(HTTPError) as ctx:
            self._get("/static/../../app.py")
        ctx.exception.close()
        self.assertIn(ctx.exception.code, (403, 404))

    def test_overview_telemetry_and_catalog_endpoints(self) -> None:
        status, ov_raw = self._get("/api/overview")
        self.assertEqual(status, 200)
        ov = json.loads(ov_raw)
        self.assertEqual(ov["total_nodes"], 1)
        self.assertEqual(ov["active_nodes"], 1)
        self.assertIsNone(ov["success_rate"])
        self.assertEqual(ov["health"]["state"], "Warning")
        self.assertIsNotNone(ov["coordinator"])

        status_t, tel_raw = self._get("/api/telemetry")
        self.assertEqual(status_t, 200)
        tel = json.loads(tel_raw)
        self.assertIsNotNone(tel["local"])
        self.assertGreater(tel["local"]["ram_total_mb"], 0.0)
        self.assertGreaterEqual(tel["local"]["cpu_percent"], 0.0)
        self.assertIn("updated_utc", tel)
        self.assertIn("stale_threshold", tel)
        self.assertGreaterEqual(len(tel["history"]), 1)
        self.assertIn("ts", tel["history"][0])

        status_c, cat_raw = self._get("/api/tasks/catalog")
        self.assertEqual(status_c, 200)
        names = [t["name"] for t in json.loads(cat_raw)["tasks"]]
        self.assertIn("add_numbers", names)
        self.assertIn("fibonacci", names)

    def test_node_start_stop_port_conflict_and_secret_redaction(self) -> None:
        # Start a worker with a secret_key and verify key is never exposed
        status, data = self._post_json(
            "/api/nodes/start",
            {"host": "127.0.0.1", "port": 0, "secret_key": "super-secret-value"},
        )
        self.assertEqual(status, 201)
        node = data["node"]
        self.assertEqual(node["role"], "worker")
        self.assertEqual(node["status"], "running")
        self.assertTrue(node["has_secret_key"])
        self.assertNotIn("secret_key", node)
        self.assertNotIn("super-secret-value", json.dumps(data))

        # Verify DHT discovery saw the worker with freshness metadata
        _, nodes_raw = self._get("/api/nodes")
        nodes_data = json.loads(nodes_raw)
        self.assertGreaterEqual(len(nodes_data["dht_peers"]), 1)
        peer_entry = nodes_data["dht_peers"][0]
        self.assertIn("last_seen_utc", peer_entry)
        self.assertFalse(peer_entry["is_stale"])

        # Overview health transitions to Healthy once a worker is active
        _, ov_raw = self._get("/api/overview")
        ov = json.loads(ov_raw)
        self.assertEqual(ov["health"]["state"], "Healthy")

        # Port conflict returns 409 without crashing dashboard
        busy_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        busy_sock.bind(("127.0.0.1", 0))
        busy_port = busy_sock.getsockname()[1]
        try:
            c_status, c_data = self._post_json(
                "/api/nodes/start",
                {"host": "127.0.0.1", "port": busy_port},
            )
            self.assertEqual(c_status, 409)
            self.assertIn("already in use", c_data["error"])
        finally:
            busy_sock.close()

        # Stop worker gracefully
        s_status, s_data = self._post_json(
            "/api/nodes/stop", {"node_id": node["node_id"]}
        )
        self.assertEqual(s_status, 200)
        self.assertEqual(s_data["node"]["status"], "stopped")

        # Stopping unknown node returns 404
        u_status, _ = self._post_json("/api/nodes/stop", {"node_id": "nonexistent"})
        self.assertEqual(u_status, 404)

    def test_task_submission_history_and_validation(self) -> None:
        # Start a worker node so TaskRouter has a live peer
        start_code, start_resp = self._post_json(
            "/api/nodes/start", {"host": "127.0.0.1", "port": 0}
        )
        self.assertEqual(start_code, 201)
        worker_port = start_resp["node"]["port"]

        # 1. Valid allowlisted task execution
        t_code, t_resp = self._post_json(
            "/api/tasks/submit",
            {
                "task_name": "add_numbers",
                "params": {"a": 19, "b": 23},
                "max_retries": 1,
                "retry_on_remote_error": False,
            },
        )
        self.assertEqual(t_code, 200)
        rec = t_resp["task"]
        self.assertEqual(rec["status"], "ok")
        self.assertEqual(rec["result"], 42)
        self.assertEqual(rec["executed_by"], f"127.0.0.1:{worker_port}")

        # 2. Deterministic error task
        e_code, e_resp = self._post_json(
            "/api/tasks/submit",
            {
                "task_name": "simulated_deterministic_error",
                "params": {"message": "bad domain value"},
                "retry_on_remote_error": "retryable",
                "max_retries": 1,
            },
        )
        self.assertEqual(e_code, 200)
        self.assertEqual(e_resp["task"]["status"], "error")
        self.assertIn("ValueError", str(e_resp["task"]["result"]))

        # 3. Verify history and overview counters
        _, tasks_raw = self._get("/api/tasks")
        tasks_data = json.loads(tasks_raw)
        self.assertEqual(len(tasks_data["running"]), 0)
        self.assertEqual(len(tasks_data["history"]), 2)

        _, ov_raw = self._get("/api/overview")
        ov = json.loads(ov_raw)
        self.assertEqual(ov["total_submitted_tasks"], 2)
        self.assertEqual(ov["completed_tasks"], 1)
        self.assertEqual(ov["failed_tasks"], 1)
        self.assertEqual(ov["success_rate"], 50.0)
        self.assertEqual(ov["health"]["state"], "Warning")
        self.assertEqual(ov["failed_tasks"], 1)

        # 4. Reject unknown/arbitrary task names & invalid policy
        bad_code, _ = self._post_json(
            "/api/tasks/submit",
            {"task_name": "__import__('os').system('echo pwned')", "params": {}},
        )
        self.assertEqual(bad_code, 400)

        pol_code, _ = self._post_json(
            "/api/tasks/submit",
            {"task_name": "add_numbers", "params": {"a": 1, "b": 2}, "retry_on_remote_error": 1},
        )
        self.assertEqual(pol_code, 400)

    def test_csrf_same_origin_and_localhost_bind_enforcement(self) -> None:
        # Missing CSRF header -> 403
        code_no_hdr, _ = self._post_json(
            "/api/nodes/start",
            {"port": 0},
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(code_no_hdr, 403)

        # Foreign Origin -> 403
        code_origin, _ = self._post_json(
            "/api/nodes/start",
            {"port": 0},
            headers={
                "Content-Type": "application/json",
                "X-MeshWeaver-Dashboard": "1",
                "Origin": "http://evil.example:9999",
            },
        )
        self.assertEqual(code_origin, 403)

        # Non-localhost HTTP bind rejected
        with self.assertRaises(ValueError):
            create_dashboard_server(http_host="0.0.0.0", http_port=0)


if __name__ == "__main__":
    unittest.main()
