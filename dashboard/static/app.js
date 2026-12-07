(() => {
  "use strict";

  const CSRF_HEADER = { "X-MeshWeaver-Dashboard": "1" };
  let catalogMap = {};
  let telemetryChart = null;
  let refreshTimer = null;

  function showAlert(message, variant = "danger") {
    const el = document.getElementById("alert-banner");
    el.className = `alert alert-${variant} mb-3`;
    el.textContent = message;
    el.classList.remove("d-none");
    setTimeout(() => el.classList.add("d-none"), 6000);
  }

  function makeCell(text, className = "") {
    const td = document.createElement("td");
    if (className) td.className = className;
    td.textContent = text;
    return td;
  }

  function makeBadge(text, color) {
    const span = document.createElement("span");
    span.className = `badge bg-${color}`;
    span.textContent = text;
    return span;
  }

  async function apiGet(url) {
    const resp = await fetch(url, { cache: "no-store" });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || `Request failed (${resp.status})`);
    return data;
  }

  async function apiPost(url, body) {
    const resp = await fetch(url, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        ...CSRF_HEADER,
      },
      body: JSON.stringify(body),
    });
    const data = await resp.json();
    if (!resp.ok) throw new Error(data.error || `Request failed (${resp.status})`);
    return data;
  }

  function renderOverview(data) {
    document.getElementById("stat-total-nodes").textContent = String(data.total_nodes ?? 0);
    document.getElementById("stat-active-nodes").textContent = String(data.active_nodes ?? 0);
    document.getElementById("stat-dht-peers").textContent = String(data.discovered_peers ?? 0);
    document.getElementById("stat-submitted-tasks").textContent = String(data.total_submitted_tasks ?? 0);
    document.getElementById("stat-completed-tasks").textContent = String(data.completed_tasks ?? 0);
    document.getElementById("stat-failed-tasks").textContent = String(data.failed_tasks ?? 0);

    const coord = data.coordinator;
    const coordEl = document.getElementById("coord-endpoint");
    coordEl.textContent = coord
      ? `Coordinator: ${coord.host}:${coord.port} (${coord.node_id.slice(0, 10)}..)`
      : "Coordinator: offline";
  }

  function renderNodes(data) {
    const managedTbody = document.getElementById("managed-nodes-tbody");
    managedTbody.replaceChildren();
    const managed = data.managed_nodes || [];

    if (managed.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No managed nodes.", "text-muted small");
      td.colSpan = 6;
      tr.appendChild(td);
      managedTbody.appendChild(tr);
    } else {
      for (const n of managed) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(`${n.node_id.slice(0, 10)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${n.host}:${n.port}`, "font-monospace small"));
        tr.appendChild(makeCell(n.role, "small"));

        const statusTd = document.createElement("td");
        statusTd.appendChild(makeBadge(n.status, n.status === "running" ? "success" : "secondary"));
        tr.appendChild(statusTd);

        tr.appendChild(makeCell(`${n.cpu_percent.toFixed(1)}% / ${n.ram_percent.toFixed(1)}%`, "small"));

        const actionTd = document.createElement("td");
        if (n.role !== "coordinator" && n.status === "running") {
          const btn = document.createElement("button");
          btn.className = "btn btn-outline-danger btn-sm py-0 px-2";
          btn.textContent = "Stop";
          btn.addEventListener("click", () => handleStopNode(n.node_id));
          actionTd.appendChild(btn);
        } else {
          actionTd.textContent = "--";
          actionTd.className = "text-muted small";
        }
        tr.appendChild(actionTd);
        managedTbody.appendChild(tr);
      }
    }

    const peersTbody = document.getElementById("dht-peers-tbody");
    peersTbody.replaceChildren();
    const peers = data.dht_peers || [];
    if (peers.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No DHT peers discovered yet. Start a worker node to join the mesh.", "text-muted small");
      td.colSpan = 5;
      tr.appendChild(td);
      peersTbody.appendChild(tr);
    } else {
      for (const p of peers) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(`${p.node_id.slice(0, 12)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${p.ip}:${p.port}`, "font-monospace small"));
        tr.appendChild(makeCell(p.cpu_percent !== null ? `${p.cpu_percent.toFixed(1)}%` : "--", "small"));
        tr.appendChild(makeCell(p.ram_free_mb !== null ? `${p.ram_free_mb.toFixed(0)} MB` : "--", "small"));
        tr.appendChild(makeCell(`${p.last_seen_age_s}s ago`, "small text-muted"));
        peersTbody.appendChild(tr);
      }
    }
  }

  function renderTelemetry(data) {
    const local = data.local;
    const summaryEl = document.getElementById("telemetry-summary");
    if (local) {
      summaryEl.textContent = `Local CPU: ${local.cpu_percent.toFixed(1)}% | RAM: ${local.ram_used_mb.toFixed(0)} / ${local.ram_total_mb.toFixed(0)} MB (${local.ram_percent.toFixed(1)}%)`;
    }

    const gossipTbody = document.getElementById("gossip-peers-tbody");
    gossipTbody.replaceChildren();
    const peers = data.peers || [];
    if (peers.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No remote gossip telemetry received yet.", "text-muted small");
      td.colSpan = 5;
      tr.appendChild(td);
      gossipTbody.appendChild(tr);
    } else {
      for (const p of peers) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(p.endpoint, "font-monospace small"));
        tr.appendChild(makeCell(`${p.node_id.slice(0, 10)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${p.cpu_percent.toFixed(1)}%`, "small"));
        tr.appendChild(makeCell(`${p.ram_used_mb.toFixed(0)} / ${p.ram_total_mb.toFixed(0)} MB`, "small"));
        tr.appendChild(makeCell(`${p.age_seconds}s`, "small text-muted"));
        gossipTbody.appendChild(tr);
      }
    }

    const history = data.history || [];
    const labels = history.map((h) => h.time);
    const localCpu = history.map((h) => h.local_cpu);
    const localRam = history.map((h) => h.local_ram);
    const peerCpu = history.map((h) => h.peer_avg_cpu);

    if (typeof Chart !== "undefined") {
      const ctx = document.getElementById("cpu-ram-chart").getContext("2d");
      if (!telemetryChart) {
        telemetryChart = new Chart(ctx, {
          type: "line",
          data: {
            labels,
            datasets: [
              { label: "Local CPU %", data: localCpu, borderColor: "#0d6efd", tension: 0.25 },
              { label: "Local RAM %", data: localRam, borderColor: "#198754", tension: 0.25 },
              { label: "Remote Peer Avg CPU %", data: peerCpu, borderColor: "#fd7e14", borderDash: [4, 4], tension: 0.25 },
            ],
          },
          options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: false,
            scales: { y: { min: 0, max: 100 } },
          },
        });
      } else {
        telemetryChart.data.labels = labels;
        telemetryChart.data.datasets[0].data = localCpu;
        telemetryChart.data.datasets[1].data = localRam;
        telemetryChart.data.datasets[2].data = peerCpu;
        telemetryChart.update();
      }
    }
  }

  function renderTasks(data) {
    const running = data.running || [];
    const history = data.history || [];

    document.getElementById("running-tasks-badge").textContent = `${running.length} running`;

    const runTbody = document.getElementById("running-tasks-tbody");
    runTbody.replaceChildren();
    if (running.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No tasks currently running.", "text-muted small");
      td.colSpan = 4;
      tr.appendChild(td);
      runTbody.appendChild(tr);
    } else {
      for (const t of running) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(t.task_id, "font-monospace small"));
        tr.appendChild(makeCell(t.task_name, "small"));
        const st = document.createElement("td");
        st.appendChild(makeBadge("running", "warning"));
        tr.appendChild(st);
        tr.appendChild(makeCell(t.started_at, "small text-muted"));
        runTbody.appendChild(tr);
      }
    }

    const histTbody = document.getElementById("task-history-tbody");
    histTbody.replaceChildren();
    if (history.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No tasks executed yet.", "text-muted small");
      td.colSpan = 6;
      tr.appendChild(td);
      histTbody.appendChild(tr);
    } else {
      for (const t of history) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(t.task_id, "font-monospace small"));
        tr.appendChild(makeCell(t.task_name, "small"));
        const st = document.createElement("td");
        st.appendChild(makeBadge(t.status, t.status === "ok" ? "success" : "danger"));
        tr.appendChild(st);
        tr.appendChild(makeCell(t.executed_by || "--", "font-monospace small"));
        tr.appendChild(makeCell(`${t.round_trip_ms}ms / ${t.retries} retries`, "small"));
        const resStr = String(t.result ?? "");
        tr.appendChild(makeCell(resStr.length > 240 ? `${resStr.slice(0, 240)}...` : resStr, "result-cell font-monospace"));
        histTbody.appendChild(tr);
      }
    }
  }

  function renderLogs(data) {
    const container = document.getElementById("logs-container");
    container.replaceChildren();
    const logs = data.logs || [];
    for (const entry of logs) {
      const div = document.createElement("div");
      div.className = "log-line";
      div.textContent = `[${entry.timestamp}] [${entry.level}] [${entry.source}] ${entry.message}`;
      container.appendChild(div);
    }
  }

  async function refreshAll() {
    try {
      const [overview, nodes, telemetry, tasks, logs] = await Promise.all([
        apiGet("/api/overview"),
        apiGet("/api/nodes"),
        apiGet("/api/telemetry"),
        apiGet("/api/tasks"),
        apiGet("/api/logs"),
      ]);
      renderOverview(overview);
      renderNodes(nodes);
      renderTelemetry(telemetry);
      renderTasks(tasks);
      renderLogs(logs);
    } catch (err) {
      showAlert(`Refresh failed: ${err.message}`);
    }
  }

  async function loadCatalog() {
    try {
      const data = await apiGet("/api/tasks/catalog");
      const select = document.getElementById("task-select");
      select.replaceChildren();
      for (const item of data.tasks || []) {
        catalogMap[item.name] = item;
        const opt = document.createElement("option");
        opt.value = item.name;
        opt.textContent = item.name;
        select.appendChild(opt);
      }
      updateSelectedTaskDefaults();
    } catch (err) {
      showAlert(`Failed to load task catalog: ${err.message}`);
    }
  }

  function updateSelectedTaskDefaults() {
    const name = document.getElementById("task-select").value;
    const item = catalogMap[name];
    if (!item) return;
    document.getElementById("task-description").textContent = item.description;
    document.getElementById("task-params-input").value = JSON.stringify(item.default_params, null, 2);
  }

  async function handleStopNode(nodeId) {
    try {
      await apiPost("/api/nodes/stop", { node_id: nodeId });
      showAlert("Worker node stopped.", "info");
      await refreshAll();
    } catch (err) {
      showAlert(err.message);
    }
  }

  document.getElementById("task-select").addEventListener("change", updateSelectedTaskDefaults);
  document.getElementById("refresh-now-btn").addEventListener("click", refreshAll);

  document.getElementById("auto-refresh-toggle").addEventListener("change", (ev) => {
    if (ev.target.checked) {
      refreshTimer = setInterval(refreshAll, 2000);
    } else if (refreshTimer) {
      clearInterval(refreshTimer);
      refreshTimer = null;
    }
  });

  document.getElementById("start-node-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const port = Number(document.getElementById("node-port-input").value || 0);
    const bootstrapRaw = document.getElementById("node-bootstrap-input").value.trim();
    try {
      await apiPost("/api/nodes/start", {
        host: "127.0.0.1",
        port,
        bootstrap: bootstrapRaw || null,
      });
      showAlert("Worker node started and joined mesh.", "success");
      await refreshAll();
    } catch (err) {
      showAlert(err.message);
    }
  });

  document.getElementById("submit-task-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    const taskName = document.getElementById("task-select").value;
    const rawParams = document.getElementById("task-params-input").value.trim();
    const policyRaw = document.getElementById("task-retry-policy").value;
    const maxRetries = Number(document.getElementById("task-max-retries").value || 0);
    const timeout = Number(document.getElementById("task-timeout").value || 5.0);
    const fallbackLocal = document.getElementById("task-fallback-local").checked;

    let params;
    try {
      params = rawParams ? JSON.parse(rawParams) : {};
    } catch (parseErr) {
      showAlert(`Invalid JSON parameters: ${parseErr.message}`);
      return;
    }

    let retryPolicy = false;
    if (policyRaw === "true") retryPolicy = true;
    else if (policyRaw === "false") retryPolicy = false;
    else retryPolicy = policyRaw;

    const btn = document.getElementById("submit-task-btn");
    btn.disabled = true;
    try {
      const resp = await apiPost("/api/tasks/submit", {
        task_name: taskName,
        params,
        timeout,
        max_retries: maxRetries,
        retry_on_remote_error: retryPolicy,
        fallback_to_local: fallbackLocal,
      });
      const rec = resp.task;
      showAlert(
        `Task ${rec.task_id} completed with status=${rec.status} (${rec.round_trip_ms}ms).`,
        rec.status === "ok" ? "success" : "warning"
      );
      await refreshAll();
    } catch (err) {
      showAlert(err.message);
    } finally {
      btn.disabled = false;
    }
  });

  (async () => {
    await loadCatalog();
    await refreshAll();
    refreshTimer = setInterval(refreshAll, 2000);
  })();
})();
