"""
MeshWeaver Interactive Web Dashboard Server
Serves the local Bootstrap 5 + Chart.js UI and JSON REST API on 127.0.0.1
using Python's standard-library ThreadingHTTPServer.
"""

from __future__ import annotations

import argparse
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import sys
from typing import Any, Dict, Optional, Tuple
from urllib.parse import urlparse

from dashboard.manager import DashboardManager

STATIC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "static")
DEFAULT_HTTP_HOST = "127.0.0.1"
DEFAULT_HTTP_PORT = 8080
MAX_JSON_BODY_BYTES = 16_384

MIME_TYPES: Dict[str, str] = {
    ".html": "text/html; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".js": "application/javascript; charset=utf-8",
    ".json": "application/json; charset=utf-8",
}


class MeshWeaverHTTPServer(ThreadingHTTPServer):
    """ThreadingHTTPServer holding a reference to the shared DashboardManager."""

    daemon_threads = True
    allow_reuse_address = True

    def __init__(
        self,
        server_address: Tuple[str, int],
        RequestHandlerClass: type[BaseHTTPRequestHandler],
        manager: DashboardManager,
    ) -> None:
        self.manager: DashboardManager = manager
        super().__init__(server_address, RequestHandlerClass)


class DashboardRequestHandler(BaseHTTPRequestHandler):
    """HTTP handler for static dashboard assets and JSON REST API endpoints."""

    server: MeshWeaverHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        # Suppress noisy default stderr request logging; DashboardManager logs operational events
        return

    def _send_json(self, status: int, payload: Any) -> None:
        body = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(body)

    def _send_static(self, rel_path: str) -> None:
        safe_rel = os.path.normpath(rel_path).lstrip("\\/")
        full_path = os.path.abspath(os.path.join(STATIC_DIR, safe_rel))
        if not full_path.startswith(os.path.abspath(STATIC_DIR) + os.sep) and full_path != os.path.abspath(
            os.path.join(STATIC_DIR, "index.html")
        ):
            self._send_json(HTTPStatus.FORBIDDEN, {"error": "Forbidden path."})
            return

        if not os.path.isfile(full_path):
            self._send_json(HTTPStatus.NOT_FOUND, {"error": "Resource not found."})
            return

        _, ext = os.path.splitext(full_path)
        content_type = MIME_TYPES.get(ext.lower(), "application/octet-stream")
        with open(full_path, "rb") as f:
            data = f.read()

        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(data)))
        self.send_header("X-Content-Type-Options", "nosniff")
        self.end_headers()
        self.wfile.write(data)

    def _verify_same_origin_and_csrf(self) -> Optional[str]:
        """
        Enforce same-origin and custom-header CSRF protection for state-changing POST requests.
        Returns an error string if rejected, else None.
        """
        csrf_hdr = self.headers.get("X-MeshWeaver-Dashboard")
        if csrf_hdr != "1":
            return "Missing or invalid X-MeshWeaver-Dashboard header."

        bound_port = self.server.server_address[1]
        allowed_hosts = {
            f"127.0.0.1:{bound_port}",
            f"localhost:{bound_port}",
        }

        origin = self.headers.get("Origin")
        if origin:
            parsed = urlparse(origin)
            if parsed.scheme not in ("http", "https") or parsed.netloc not in allowed_hosts:
                return f"Cross-origin request rejected ({origin})."

        referer = self.headers.get("Referer")
        if referer:
            parsed_ref = urlparse(referer)
            if parsed_ref.netloc not in allowed_hosts:
                return "Cross-origin referer rejected."

        return None

    def _read_json_body(self) -> Dict[str, Any]:
        content_length_raw = self.headers.get("Content-Length", "0")
        if not content_length_raw.isdigit():
            raise ValueError("Invalid Content-Length header.")
        length = int(content_length_raw)
        if length > MAX_JSON_BODY_BYTES:
            raise ValueError(f"Request body exceeds {MAX_JSON_BODY_BYTES} bytes.")
        if length == 0:
            return {}

        raw = self.rfile.read(length)
        try:
            data = json.loads(raw.decode("utf-8"))
        except Exception as exc:
            raise ValueError(f"Invalid JSON payload: {exc}") from exc
        if not isinstance(data, dict):
            raise ValueError("JSON request body must be an object.")
        return data

    def do_GET(self) -> None:
        path = urlparse(self.path).path
        mgr = self.server.manager

        if path == "/" or path == "/index.html":
            self._send_static("index.html")
            return
        if path.startswith("/static/"):
            self._send_static(path[len("/static/") :])
            return
        if path == "/api/overview":
            self._send_json(HTTPStatus.OK, mgr.get_overview())
            return
        if path == "/api/nodes":
            self._send_json(HTTPStatus.OK, mgr.get_nodes_and_peers())
            return
        if path == "/api/telemetry":
            self._send_json(HTTPStatus.OK, mgr.get_telemetry())
            return
        if path == "/api/tasks/catalog":
            self._send_json(HTTPStatus.OK, {"tasks": mgr.get_task_catalog()})
            return
        if path == "/api/tasks":
            self._send_json(HTTPStatus.OK, mgr.get_tasks())
            return
        if path == "/api/logs":
            self._send_json(HTTPStatus.OK, {"logs": mgr.get_logs()})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {path}"})

    def do_POST(self) -> None:
        csrf_err = self._verify_same_origin_and_csrf()
        if csrf_err:
            self._send_json(HTTPStatus.FORBIDDEN, {"error": csrf_err})
            return

        path = urlparse(self.path).path
        mgr = self.server.manager

        try:
            body = self._read_json_body()
        except ValueError as err:
            self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(err)})
            return

        if path == "/api/nodes/start":
            try:
                node_info = mgr.start_node(
                    host=body.get("host", "127.0.0.1"),
                    port=body.get("port", 0),
                    bootstrap=body.get("bootstrap"),
                    secret_key=body.get("secret_key"),
                    enforce_signatures=body.get("enforce_signatures", False),
                )
                self._send_json(HTTPStatus.CREATED, {"node": node_info})
            except ValueError as err:
                msg = str(err)
                status = HTTPStatus.CONFLICT if "already in use" in msg else HTTPStatus.BAD_REQUEST
                self._send_json(status, {"error": msg})
            except Exception as err:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(err)})
            return

        if path == "/api/nodes/stop":
            try:
                node_info = mgr.stop_node(body.get("node_id", ""))
                self._send_json(HTTPStatus.OK, {"node": node_info})
            except KeyError as err:
                self._send_json(HTTPStatus.NOT_FOUND, {"error": str(err)})
            except ValueError as err:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(err)})
            except Exception as err:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(err)})
            return

        if path == "/api/tasks/submit":
            try:
                record = mgr.submit_task(
                    task_name=body.get("task_name", ""),
                    params=body.get("params"),
                    timeout=body.get("timeout", 5.0),
                    max_retries=body.get("max_retries", 1),
                    retry_on_remote_error=body.get("retry_on_remote_error", False),
                    fallback_to_local=body.get("fallback_to_local", False),
                )
                self._send_json(HTTPStatus.OK, {"task": record})
            except ValueError as err:
                self._send_json(HTTPStatus.BAD_REQUEST, {"error": str(err)})
            except Exception as err:
                self._send_json(HTTPStatus.INTERNAL_SERVER_ERROR, {"error": str(err)})
            return

        self._send_json(HTTPStatus.NOT_FOUND, {"error": f"Unknown endpoint: {path}"})


def create_dashboard_server(
    http_host: str = DEFAULT_HTTP_HOST,
    http_port: int = DEFAULT_HTTP_PORT,
    coordinator_port: int = 0,
) -> Tuple[MeshWeaverHTTPServer, DashboardManager]:
    """Create and start DashboardManager and its bound MeshWeaverHTTPServer."""
    if http_host not in ("127.0.0.1", "localhost"):
        raise ValueError("Dashboard HTTP server must bind strictly to 127.0.0.1 or localhost.")

    manager = DashboardManager(coordinator_host="127.0.0.1", coordinator_port=coordinator_port)
    manager.start()
    try:
        server = MeshWeaverHTTPServer((http_host, http_port), DashboardRequestHandler, manager)
    except Exception:
        manager.stop()
        raise
    return server, manager


def main() -> None:
    parser = argparse.ArgumentParser(description="MeshWeaver Interactive Web Dashboard")
    parser.add_argument("--port", type=int, default=DEFAULT_HTTP_PORT, help="Local HTTP port (default: 8080)")
    parser.add_argument("--coord-port", type=int, default=0, help="Coordinator UDP port (default: ephemeral)")
    args = parser.parse_args()

    try:
        server, manager = create_dashboard_server(
            http_host=DEFAULT_HTTP_HOST,
            http_port=args.port,
            coordinator_port=args.coord_port,
        )
    except OSError as err:
        print(f"[Dashboard Error] Cannot bind HTTP server on 127.0.0.1:{args.port}: {err}")
        sys.exit(1)

    actual_port = server.server_address[1]
    print("=" * 64)
    print("  MeshWeaver Interactive Web Dashboard Online")
    print(f"  Open in browser: http://127.0.0.1:{actual_port}/")
    print("=" * 64)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n[*] Shutting down MeshWeaver Dashboard...")
    finally:
        server.shutdown()
        server.server_close()
        manager.stop()
        print("[+] Dashboard stopped cleanly.")


if __name__ == "__main__":
    main()
