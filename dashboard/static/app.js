(() => {
  "use strict";

  const CSRF_HEADER = { "X-MeshWeaver-Dashboard": "1" };
  const THEME_STORAGE_KEY = "mw-dashboard-theme";
  let catalogMap = {};
  let telemetryChart = null;
  let refreshTimer = null;
  let isRefreshing = false;
  let isStartingNode = false;
  let isSubmittingTask = false;
  const stoppingNodes = new Set();
  let currentTaskFilter = "all";
  let lastTasksSnapshot = { running: [], history: [] };
  let selectedTelemetryRangeSec = 60;
  let lastTelemetrySnapshot = null;

  const CAPABILITIES = [
    { name: "UDP Communication", impl: "Implemented", verify: "Tested", notes: "AsyncUDPServer & AsyncUDPClient (tests/test_udp.py)" },
    { name: "Task Serialization", impl: "Implemented", verify: "Tested", notes: "Cloudpickle + HDR\\x01 + MAX_PAYLOAD_BYTES (tests/test_serializer.py)" },
    { name: "Remote Execution", impl: "Implemented", verify: "Tested", notes: "execute_task() + safe traceback truncation (tests/test_serializer.py)" },
    { name: "Kademlia DHT", impl: "Implemented", verify: "Tested", notes: "160-bit NodeID, KBucket, RoutingTable, bootstrap (tests/test_dht.py)" },
    { name: "Gossip Protocol", impl: "Implemented", verify: "Tested", notes: "CPU/RAM ResourceMonitor & heartbeats (tests/test_gossip.py)" },
    { name: "Intelligent Task Routing", impl: "Implemented", verify: "Tested", notes: "Multi-metric ranking & remote dispatch (tests/test_router*.py)" },
    { name: "Task Registry", impl: "Implemented", verify: "Tested", notes: "Duplicate suppression & monotonic TTL (tests/test_task_registry.py)" },
    { name: "Retry and Reassignment", impl: "Implemented", verify: "Tested", notes: "Tri-state policy & transport reassignment (tests/test_router_retry.py)" },
    { name: "HMAC Security", impl: "Implemented", verify: "Tested", notes: "HMAC-SHA256 datagram signing & verification (tests/test_security.py)" },
    { name: "TLS Security", impl: "Implemented", verify: "Tested", notes: "SSL/TLS TCP stream context & verification (tests/test_security.py)" },
    { name: "Interactive Dashboard", impl: "Implemented", verify: "Tested", notes: "Local HTTP API & UI tested (tests/test_dashboard.py); multi-host LAN: Not yet verified" },
  ];

  function showAlert(message, variant = "danger") {
    const toastContainer = document.getElementById("toast-container");
    if (toastContainer && typeof bootstrap !== "undefined" && bootstrap.Toast) {
      const titleMap = {
        success: "Success",
        warning: "Warning",
        info: "Info",
        danger: "Error",
      };
      const dotMap = {
        success: "dot-healthy",
        warning: "dot-warning",
        info: "dot-muted",
        danger: "dot-critical",
      };

      const toastEl = document.createElement("div");
      toastEl.className = "toast mw-toast";
      toastEl.setAttribute("role", "status");
      toastEl.setAttribute("aria-live", "polite");

      const header = document.createElement("div");
      header.className = "toast-header bg-transparent border-bottom border-secondary-subtle text-light";
      const dot = document.createElement("span");
      dot.className = `status-dot me-2 ${dotMap[variant] || "dot-muted"}`;
      const strong = document.createElement("strong");
      strong.className = "me-auto small";
      strong.textContent = titleMap[variant] || "Notice";
      const closeBtn = document.createElement("button");
      closeBtn.type = "button";
      closeBtn.className = "btn-close btn-close-white";
      closeBtn.setAttribute("data-bs-dismiss", "toast");
      closeBtn.setAttribute("aria-label", "Close");

      header.appendChild(dot);
      header.appendChild(strong);
      header.appendChild(closeBtn);

      const body = document.createElement("div");
      body.className = "toast-body small";
      body.textContent = message;

      toastEl.appendChild(header);
      toastEl.appendChild(body);
      toastContainer.appendChild(toastEl);

      const toast = new bootstrap.Toast(toastEl, { delay: 4500 });
      toastEl.addEventListener("hidden.bs.toast", () => toastEl.remove());
      toast.show();
      return;
    }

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

  function formatTaskResult(val) {
    if (val === null || val === undefined) return "--";
    let formatted;
    if (typeof val === "object") {
      try {
        formatted = JSON.stringify(val, null, 2);
      } catch (_) {
        formatted = String(val);
      }
    } else {
      formatted = String(val);
    }
    return formatted.length > 280 ? `${formatted.slice(0, 280)}...` : formatted;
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

  function renderCapabilities() {
    const tbody = document.getElementById("capabilities-tbody");
    tbody.replaceChildren();
    for (const cap of CAPABILITIES) {
      const tr = document.createElement("tr");
      tr.appendChild(makeCell(cap.name, "fw-medium small"));

      const implTd = document.createElement("td");
      implTd.appendChild(makeBadge(cap.impl, "primary"));
      tr.appendChild(implTd);

      const verTd = document.createElement("td");
      verTd.appendChild(makeBadge(cap.verify, cap.verify === "Tested" ? "success" : "secondary"));
      if (cap.name === "Interactive Dashboard") {
        verTd.appendChild(document.createTextNode(" "));
        verTd.appendChild(makeBadge("Not yet verified (LAN)", "warning text-dark"));
      }
      tr.appendChild(verTd);

      tr.appendChild(makeCell(cap.notes, "small mw-muted-text"));
      tbody.appendChild(tr);
    }
  }

  function renderHealth(health) {
    const state = health?.state || "Warning";
    const reasons = health?.reasons || ["Status unavailable"];
    const colorMap = { Healthy: "success", Warning: "warning", Critical: "danger" };
    const dotMap = { Healthy: "dot-healthy", Warning: "dot-warning", Critical: "dot-critical" };
    const color = colorMap[state] || "secondary";

    const navBadge = document.getElementById("health-nav-badge");
    navBadge.className = `badge bg-${color}${state === "Warning" ? " text-dark" : ""}`;
    navBadge.textContent = `Health: ${state}`;

    const dot = document.getElementById("health-dot");
    dot.className = `status-dot ${dotMap[state] || "dot-muted"}`;

    const label = document.getElementById("health-state-label");
    label.className = `badge bg-${color}${state === "Warning" ? " text-dark" : ""}`;
    label.textContent = state;

    document.getElementById("health-reasons").textContent = reasons.join(" ");
  }

  function renderOverview(data) {
    document.getElementById("stat-total-nodes").textContent = String(data.total_nodes ?? 0);
    document.getElementById("stat-active-nodes").textContent = String(data.active_nodes ?? 0);
    document.getElementById("stat-dht-peers").textContent = String(data.discovered_peers ?? 0);
    document.getElementById("stat-submitted-tasks").textContent = String(data.total_submitted_tasks ?? 0);
    document.getElementById("stat-completed-tasks").textContent = String(data.completed_tasks ?? 0);
    document.getElementById("stat-failed-tasks").textContent = String(data.failed_tasks ?? 0);

    const rateEl = document.getElementById("stat-success-rate");
    rateEl.textContent = data.success_rate !== null && data.success_rate !== undefined
      ? `${data.success_rate.toFixed(1)}%`
      : "--";

    renderHealth(data.health);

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
      const td = makeCell("No managed nodes.", "mw-muted-text small");
      td.colSpan = 6;
      tr.appendChild(td);
      managedTbody.appendChild(tr);
    } else {
      for (const n of managed) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(`${n.node_id.slice(0, 10)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${n.host}:${n.port}`, "font-monospace small"));

        const roleTd = document.createElement("td");
        roleTd.appendChild(makeBadge(n.role, n.role === "coordinator" ? "info text-dark" : "secondary"));
        tr.appendChild(roleTd);

        const statusTd = document.createElement("td");
        const dot = document.createElement("span");
        dot.className = `status-dot me-1 ${n.status === "running" ? "dot-healthy" : "dot-muted"}`;
        statusTd.appendChild(dot);
        statusTd.appendChild(makeBadge(n.status, n.status === "running" ? "success" : "secondary"));
        tr.appendChild(statusTd);

        tr.appendChild(makeCell(`${n.cpu_percent.toFixed(1)}% / ${n.ram_percent.toFixed(1)}%`, "font-monospace small"));

        const actionTd = document.createElement("td");
        if (n.role !== "coordinator" && n.status === "running") {
          const btn = document.createElement("button");
          btn.type = "button";
          const isStopping = stoppingNodes.has(n.node_id);
          btn.className = "btn btn-outline-danger btn-sm py-0 px-2 d-inline-flex align-items-center gap-1";
          btn.disabled = isStopping;
          btn.setAttribute("aria-label", `Stop worker ${n.node_id}`);
          if (isStopping) {
            const sp = document.createElement("span");
            sp.className = "spinner-border spinner-border-sm";
            sp.setAttribute("aria-hidden", "true");
            btn.appendChild(sp);
            btn.appendChild(document.createTextNode("Stopping..."));
          } else {
            btn.textContent = "Stop";
          }
          btn.addEventListener("click", () => handleStopNode(n.node_id, btn));
          actionTd.appendChild(btn);
        } else {
          actionTd.textContent = "--";
          actionTd.className = "mw-muted-text small";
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
      const td = makeCell("No DHT peers discovered yet. Start a worker node to join the mesh.", "mw-muted-text small");
      td.colSpan = 5;
      tr.appendChild(td);
      peersTbody.appendChild(tr);
    } else {
      for (const p of peers) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(`${p.node_id.slice(0, 12)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${p.ip}:${p.port}`, "font-monospace small"));

        const freshTd = document.createElement("td");
        freshTd.appendChild(makeBadge(p.is_stale ? "Stale" : "Fresh", p.is_stale ? "warning text-dark" : "success"));
        tr.appendChild(freshTd);

        const cpuText = p.cpu_percent !== null ? `${p.cpu_percent.toFixed(1)}%` : "--";
        const ramText = p.ram_free_mb !== null ? `${p.ram_free_mb.toFixed(0)} MB` : "--";
        tr.appendChild(makeCell(`${cpuText} / ${ramText}`, "font-monospace small"));

        const seenLabel = p.last_seen_utc ? `${p.last_seen_utc} (${p.last_seen_age_s}s)` : `${p.last_seen_age_s}s ago`;
        tr.appendChild(makeCell(seenLabel, "small mw-muted-text"));
        peersTbody.appendChild(tr);
      }
    }
  }

  function formatSpanLabel(seconds) {
    if (seconds < 60) return `${Math.round(seconds)}s`;
    const mins = Math.floor(seconds / 60);
    const rem = Math.round(seconds % 60);
    return rem > 0 ? `${mins}m ${rem}s` : `${mins}m`;
  }

  function filterTelemetryHistory(history, rangeSec) {
    if (!Array.isArray(history) || history.length === 0) {
      return { filtered: [], spanSec: 0 };
    }
    const latestTs = history[history.length - 1].ts;
    if (typeof latestTs === "number") {
      const cutoff = latestTs - rangeSec;
      const filtered = history.filter((h) => typeof h.ts !== "number" || h.ts >= cutoff);
      const firstTs = filtered.length > 0 && typeof filtered[0].ts === "number" ? filtered[0].ts : latestTs;
      return { filtered, spanSec: Math.max(0, latestTs - firstTs) };
    }
    // Fallback if numeric ts is unavailable: slice by approximate 2s sample count
    const approxCount = Math.max(1, Math.floor(rangeSec / 2));
    const filtered = history.slice(-approxCount);
    return { filtered, spanSec: Math.max(0, (filtered.length - 1) * 2) };
  }

  function renderTelemetry(data) {
    lastTelemetrySnapshot = data;
    const local = data.local;
    const peers = data.peers || [];
    const staleThreshold = typeof data.stale_threshold === "number" ? data.stale_threshold : 30.0;

    const summaryEl = document.getElementById("telemetry-summary");
    const lastUpdatedEl = document.getElementById("telemetry-last-updated");
    if (lastUpdatedEl) {
      lastUpdatedEl.textContent = data.updated_utc ? `Last: ${data.updated_utc}` : "Last: --";
    }

    const localCpuEl = document.getElementById("metric-local-cpu");
    const localRamEl = document.getElementById("metric-local-ram");
    const localRamDetailEl = document.getElementById("metric-local-ram-detail");
    const peerCpuEl = document.getElementById("metric-peer-cpu");
    const peerRamEl = document.getElementById("metric-peer-ram");
    const peerCountEl = document.getElementById("metric-peer-count");

    if (local) {
      summaryEl.textContent = `Local CPU: ${local.cpu_percent.toFixed(1)}% | RAM: ${local.ram_used_mb.toFixed(0)} / ${local.ram_total_mb.toFixed(0)} MB (${local.ram_percent.toFixed(1)}%)`;
      if (localCpuEl) localCpuEl.textContent = `${local.cpu_percent.toFixed(1)}%`;
      if (localRamEl) localRamEl.textContent = `${local.ram_percent.toFixed(1)}%`;
      if (localRamDetailEl) localRamDetailEl.textContent = `${local.ram_used_mb.toFixed(0)} / ${local.ram_total_mb.toFixed(0)} MB`;
    } else {
      summaryEl.textContent = "Coordinator offline — local telemetry unavailable.";
      if (localCpuEl) localCpuEl.textContent = "--";
      if (localRamEl) localRamEl.textContent = "--";
      if (localRamDetailEl) localRamDetailEl.textContent = "-- / -- MB";
    }

    if (peers.length > 0) {
      const avgPeerCpu = peers.reduce((acc, p) => acc + p.cpu_percent, 0) / peers.length;
      const avgPeerRam = peers.reduce((acc, p) => acc + p.ram_percent, 0) / peers.length;
      if (peerCpuEl) peerCpuEl.textContent = `${avgPeerCpu.toFixed(1)}%`;
      if (peerRamEl) peerRamEl.textContent = `${avgPeerRam.toFixed(1)}%`;
      if (peerCountEl) peerCountEl.textContent = `${peers.length} peer${peers.length === 1 ? "" : "s"}`;
    } else {
      if (peerCpuEl) peerCpuEl.textContent = "--";
      if (peerRamEl) peerRamEl.textContent = "--";
      if (peerCountEl) peerCountEl.textContent = "No remote peers";
    }

    const stalePeers = peers.filter((p) => p.is_stale || p.age_seconds > staleThreshold);
    const staleBanner = document.getElementById("telemetry-stale-banner");
    if (staleBanner) {
      if (stalePeers.length > 0) {
        staleBanner.textContent = `Stale telemetry warning: ${stalePeers.length} peer(s) have not reported within ${staleThreshold}s.`;
        staleBanner.classList.remove("d-none");
      } else {
        staleBanner.classList.add("d-none");
      }
    }

    const gossipTbody = document.getElementById("gossip-peers-tbody");
    gossipTbody.replaceChildren();
    if (peers.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No remote gossip telemetry received yet.", "mw-muted-text small");
      td.colSpan = 5;
      tr.appendChild(td);
      gossipTbody.appendChild(tr);
    } else {
      for (const p of peers) {
        const isStale = Boolean(p.is_stale || p.age_seconds > staleThreshold);
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(p.endpoint, "font-monospace small"));
        tr.appendChild(makeCell(`${p.node_id.slice(0, 10)}..`, "font-monospace small"));
        tr.appendChild(makeCell(`${p.cpu_percent.toFixed(1)}%`, "font-monospace small"));
        tr.appendChild(makeCell(`${p.ram_used_mb.toFixed(0)} / ${p.ram_total_mb.toFixed(0)} MB`, "font-monospace small"));

        const ageTd = document.createElement("td");
        ageTd.className = "small";
        ageTd.appendChild(document.createTextNode(`${p.age_seconds}s `));
        if (isStale) {
          ageTd.appendChild(makeBadge("Stale", "warning text-dark"));
        }
        tr.appendChild(ageTd);
        gossipTbody.appendChild(tr);
      }
    }

    const rawHistory = data.history || [];
    const { filtered, spanSec } = filterTelemetryHistory(rawHistory, selectedTelemetryRangeSec);

    const rangeNoteEl = document.getElementById("telemetry-range-note");
    if (rangeNoteEl) {
      const targetLabel = formatSpanLabel(selectedTelemetryRangeSec);
      if (filtered.length === 0) {
        rangeNoteEl.textContent = `No telemetry samples collected yet for the ${targetLabel} window.`;
      } else if (spanSec < selectedTelemetryRangeSec * 0.8) {
        rangeNoteEl.textContent = `Showing ${filtered.length} live sample(s) covering ${formatSpanLabel(spanSec)} of ${targetLabel} window (history builds live; no synthetic data).`;
      } else {
        rangeNoteEl.textContent = `Showing ${filtered.length} samples across ${targetLabel} window.`;
      }
    }

    const labels = filtered.map((h) => h.time);
    const localCpu = filtered.map((h) => h.local_cpu);
    const localRam = filtered.map((h) => h.local_ram);
    const peerCpu = filtered.map((h) => h.peer_avg_cpu);
    const peerRam = filtered.map((h) => h.peer_avg_ram);

    if (typeof Chart !== "undefined") {
      const ctx = document.getElementById("cpu-ram-chart").getContext("2d");
      if (!telemetryChart) {
        telemetryChart = new Chart(ctx, {
          type: "line",
          data: {
            labels,
            datasets: [
              {
                label: "Local CPU %",
                data: localCpu,
                borderColor: "#38bdf8",
                backgroundColor: "rgba(56, 189, 248, 0.12)",
                fill: true,
                borderWidth: 2.2,
                pointRadius: 1.5,
                pointHoverRadius: 4,
                spanGaps: false,
                tension: 0.25,
              },
              {
                label: "Local RAM %",
                data: localRam,
                borderColor: "#10b981",
                backgroundColor: "rgba(16, 185, 129, 0.1)",
                fill: true,
                borderWidth: 2.2,
                pointRadius: 1.5,
                pointHoverRadius: 4,
                spanGaps: false,
                tension: 0.25,
              },
              {
                label: "Remote Peer Avg CPU %",
                data: peerCpu,
                borderColor: "#f59e0b",
                borderDash: [6, 4],
                borderWidth: 2,
                pointRadius: 1.5,
                pointHoverRadius: 4,
                spanGaps: false,
                tension: 0.25,
              },
              {
                label: "Remote Peer Avg RAM %",
                data: peerRam,
                borderColor: "#a78bfa",
                borderDash: [3, 3],
                borderWidth: 2,
                pointRadius: 1.5,
                pointHoverRadius: 4,
                spanGaps: false,
                tension: 0.25,
              },
            ],
          },
          options: {
            responsive: true,
            maintainAspectRatio: false,
            animation: { duration: 150 },
            interaction: { mode: "index", intersect: false },
            plugins: {
              legend: {
                position: "bottom",
                labels: {
                  color: "#cbd5e1",
                  usePointStyle: true,
                  boxWidth: 8,
                  padding: 12,
                  font: { size: 11 },
                },
              },
              tooltip: {
                backgroundColor: "#0f172a",
                titleColor: "#f1f5f9",
                bodyColor: "#cbd5e1",
                borderColor: "rgba(148, 163, 184, 0.28)",
                borderWidth: 1,
                callbacks: {
                  label: (ctxItem) => {
                    const v = ctxItem.parsed.y;
                    return v === null || v === undefined
                      ? `${ctxItem.dataset.label}: --`
                      : `${ctxItem.dataset.label}: ${v.toFixed(1)}%`;
                  },
                },
              },
            },
            scales: {
              x: {
                title: { display: true, text: "UTC Time", color: "#64748b", font: { size: 10 } },
                ticks: { color: "#94a3b8", maxRotation: 0, autoSkip: true, maxTicksLimit: 8, font: { size: 10 } },
                grid: { color: "rgba(148, 163, 184, 0.08)" },
              },
              y: {
                min: 0,
                max: 100,
                title: { display: true, text: "Usage (%)", color: "#64748b", font: { size: 10 } },
                ticks: { color: "#94a3b8", callback: (v) => `${v}%`, font: { size: 10 } },
                grid: { color: "rgba(148, 163, 184, 0.12)" },
              },
            },
          },
        });
      } else {
        telemetryChart.data.labels = labels;
        telemetryChart.data.datasets[0].data = localCpu;
        telemetryChart.data.datasets[1].data = localRam;
        telemetryChart.data.datasets[2].data = peerCpu;
        telemetryChart.data.datasets[3].data = peerRam;
        telemetryChart.update("none");
      }
    }
  }

  function renderHistoryRows(tbody, items, emptyMessage) {
    tbody.replaceChildren();
    if (items.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell(emptyMessage, "mw-muted-text small");
      td.colSpan = 5;
      tr.appendChild(td);
      tbody.appendChild(tr);
      return;
    }

    for (const t of items) {
      const tr = document.createElement("tr");
      tr.appendChild(makeCell(t.task_id, "font-monospace small"));
      tr.appendChild(makeCell(t.task_name, "small fw-medium"));
      tr.appendChild(makeCell(t.executed_by || "--", "font-monospace small"));
      tr.appendChild(makeCell(`${t.round_trip_ms}ms / ${t.retries} retries`, "font-monospace small"));
      tr.appendChild(
        makeCell(
          formatTaskResult(t.result),
          `result-cell font-monospace${t.status === "error" ? " mw-text-danger" : ""}`
        )
      );
      tbody.appendChild(tr);
    }
  }

  function renderTasks(data) {
    lastTasksSnapshot = data;
    const running = data.running || [];
    const history = data.history || [];
    const query = (document.getElementById("task-search-input").value || "").trim().toLowerCase();

    document.getElementById("running-tasks-badge").textContent = `${running.length} running`;

    const matchesQuery = (t) => {
      if (!query) return true;
      return (
        String(t.task_id || "").toLowerCase().includes(query) ||
        String(t.task_name || "").toLowerCase().includes(query) ||
        String(t.executed_by || "").toLowerCase().includes(query) ||
        String(t.result || "").toLowerCase().includes(query)
      );
    };

    const runTbody = document.getElementById("running-tasks-tbody");
    runTbody.replaceChildren();
    const filteredRunning = running.filter(matchesQuery);
    if (filteredRunning.length === 0) {
      const tr = document.createElement("tr");
      const td = makeCell("No tasks currently running.", "mw-muted-text small");
      td.colSpan = 4;
      tr.appendChild(td);
      runTbody.appendChild(tr);
    } else {
      for (const t of filteredRunning) {
        const tr = document.createElement("tr");
        tr.appendChild(makeCell(t.task_id, "font-monospace small"));
        tr.appendChild(makeCell(t.task_name, "small fw-medium"));
        const st = document.createElement("td");
        st.appendChild(makeBadge("running", "warning text-dark"));
        tr.appendChild(st);
        tr.appendChild(makeCell(t.started_at, "small mw-muted-text font-monospace"));
        runTbody.appendChild(tr);
      }
    }

    const completedItems = history.filter((t) => t.status === "ok" && matchesQuery(t));
    const failedItems = history.filter((t) => t.status !== "ok" && matchesQuery(t));

    document.getElementById("completed-tasks-panel").classList.toggle(
      "d-none",
      currentTaskFilter === "error"
    );
    document.getElementById("failed-tasks-panel").classList.toggle(
      "d-none",
      currentTaskFilter === "ok"
    );

    renderHistoryRows(
      document.getElementById("completed-tasks-tbody"),
      completedItems,
      "No completed tasks matching filter."
    );
    renderHistoryRows(
      document.getElementById("failed-tasks-tbody"),
      failedItems,
      "No failed tasks matching filter."
    );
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

  async function refreshAll(manual = false) {
    if (isRefreshing) return;
    isRefreshing = true;

    const refreshBtn = document.getElementById("refresh-now-btn");
    const refreshSpinner = document.getElementById("refresh-spinner");
    if (manual && refreshBtn && refreshSpinner) {
      refreshBtn.disabled = true;
      refreshSpinner.classList.remove("d-none");
    }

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

      const updatedEl = document.getElementById("last-updated-label");
      if (updatedEl) {
        const now = new Date();
        updatedEl.textContent = `Updated: ${now.toTimeString().slice(0, 8)}`;
      }
    } catch (err) {
      showAlert(`Refresh failed: ${err.message}`, "danger");
    } finally {
      isRefreshing = false;
      if (manual && refreshBtn && refreshSpinner) {
        refreshBtn.disabled = false;
        refreshSpinner.classList.add("d-none");
      }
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
      showAlert(`Failed to load task catalog: ${err.message}`, "danger");
    }
  }

  function updateSelectedTaskDefaults() {
    const name = document.getElementById("task-select").value;
    const item = catalogMap[name];
    if (!item) return;
    document.getElementById("task-description").textContent = item.description;
    document.getElementById("task-params-input").value = JSON.stringify(item.default_params, null, 2);
  }

  async function handleStopNode(nodeId, btn) {
    if (stoppingNodes.has(nodeId)) return;
    stoppingNodes.add(nodeId);
    if (btn) {
      btn.disabled = true;
      btn.replaceChildren();
      const sp = document.createElement("span");
      sp.className = "spinner-border spinner-border-sm";
      sp.setAttribute("aria-hidden", "true");
      btn.appendChild(sp);
      btn.appendChild(document.createTextNode("Stopping..."));
    }

    try {
      await apiPost("/api/nodes/stop", { node_id: nodeId });
      showAlert(`Worker node ${nodeId.slice(0, 10)}.. stopped.`, "info");
      await refreshAll();
    } catch (err) {
      showAlert(err.message, "danger");
    } finally {
      stoppingNodes.delete(nodeId);
    }
  }

  document.getElementById("task-select").addEventListener("change", updateSelectedTaskDefaults);
  document.getElementById("refresh-now-btn").addEventListener("click", () => refreshAll(true));
  document.getElementById("task-search-input").addEventListener("input", () => renderTasks(lastTasksSnapshot));

  function updateChartTheme(theme) {
    if (!telemetryChart) return;
    const isLight = theme === "light";
    const textColor = isLight ? "#334155" : "#cbd5e1";
    const tickColor = isLight ? "#475569" : "#94a3b8";
    const gridColor = isLight ? "rgba(15, 23, 42, 0.08)" : "rgba(148, 163, 184, 0.08)";
    const yGridColor = isLight ? "rgba(15, 23, 42, 0.12)" : "rgba(148, 163, 184, 0.12)";

    telemetryChart.options.plugins.legend.labels.color = textColor;
    telemetryChart.options.plugins.tooltip.backgroundColor = isLight ? "#ffffff" : "#0f172a";
    telemetryChart.options.plugins.tooltip.titleColor = isLight ? "#0f172a" : "#f1f5f9";
    telemetryChart.options.plugins.tooltip.bodyColor = isLight ? "#334155" : "#cbd5e1";
    telemetryChart.options.plugins.tooltip.borderColor = isLight ? "rgba(15, 23, 42, 0.2)" : "rgba(148, 163, 184, 0.28)";
    telemetryChart.options.scales.x.ticks.color = tickColor;
    telemetryChart.options.scales.x.title.color = tickColor;
    telemetryChart.options.scales.x.grid.color = gridColor;
    telemetryChart.options.scales.y.ticks.color = tickColor;
    telemetryChart.options.scales.y.title.color = tickColor;
    telemetryChart.options.scales.y.grid.color = yGridColor;
    telemetryChart.update("none");
  }

  function applyTheme(theme) {
    const normalized = theme === "light" ? "light" : "dark";
    document.documentElement.setAttribute("data-bs-theme", normalized);

    const btn = document.getElementById("theme-toggle-btn");
    const icon = document.getElementById("theme-toggle-icon");
    const label = document.getElementById("theme-toggle-label");
    if (btn && icon && label) {
      const isLight = normalized === "light";
      btn.setAttribute("aria-pressed", String(isLight));
      icon.textContent = isLight ? "☾" : "☀";
      label.textContent = isLight ? "Dark" : "Light";
    }

    try {
      localStorage.setItem(THEME_STORAGE_KEY, normalized);
    } catch (_) {
      // Ignore storage errors in restricted browser modes
    }
    updateChartTheme(normalized);
  }

  const themeToggleBtn = document.getElementById("theme-toggle-btn");
  if (themeToggleBtn) {
    themeToggleBtn.addEventListener("click", () => {
      const current = document.documentElement.getAttribute("data-bs-theme") || "dark";
      applyTheme(current === "light" ? "dark" : "light");
    });
  }

  document.querySelectorAll("[data-task-filter]").forEach((btn) => {
    btn.addEventListener("click", () => {
      currentTaskFilter = btn.getAttribute("data-task-filter") || "all";
      document.querySelectorAll("[data-task-filter]").forEach((b) => b.classList.remove("active"));
      btn.classList.add("active");
      renderTasks(lastTasksSnapshot);
    });
  });

  document.querySelectorAll("[data-telemetry-range]").forEach((btn) => {
    btn.addEventListener("click", () => {
      const rangeVal = Number(btn.getAttribute("data-telemetry-range") || 60);
      selectedTelemetryRangeSec = rangeVal;
      document.querySelectorAll("[data-telemetry-range]").forEach((b) => {
        b.classList.remove("active");
        b.setAttribute("aria-pressed", "false");
      });
      btn.classList.add("active");
      btn.setAttribute("aria-pressed", "true");
      if (lastTelemetrySnapshot) {
        renderTelemetry(lastTelemetrySnapshot);
      }
    });
  });

  document.getElementById("auto-refresh-toggle").addEventListener("change", (ev) => {
    if (ev.target.checked) {
      if (!refreshTimer) refreshTimer = setInterval(() => refreshAll(false), 2000);
    } else if (refreshTimer) {
      clearInterval(refreshTimer);
      refreshTimer = null;
    }
  });

  document.getElementById("start-node-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    if (isStartingNode) return;

    const port = Number(document.getElementById("node-port-input").value || 0);
    const bootstrapRaw = document.getElementById("node-bootstrap-input").value.trim();

    const btn = document.getElementById("start-node-btn");
    const spinner = document.getElementById("start-node-spinner");
    const label = document.getElementById("start-node-btn-label");

    isStartingNode = true;
    btn.disabled = true;
    spinner.classList.remove("d-none");
    label.textContent = "Starting...";

    try {
      const resp = await apiPost("/api/nodes/start", {
        host: "127.0.0.1",
        port,
        bootstrap: bootstrapRaw || null,
      });
      const startedPort = resp?.node?.port;
      showAlert(
        startedPort ? `Worker node started on port ${startedPort} and joined mesh.` : "Worker node started and joined mesh.",
        "success"
      );
      await refreshAll();
    } catch (err) {
      showAlert(err.message, "danger");
    } finally {
      isStartingNode = false;
      btn.disabled = false;
      spinner.classList.add("d-none");
      label.textContent = "Start Worker";
    }
  });

  document.getElementById("submit-task-form").addEventListener("submit", async (ev) => {
    ev.preventDefault();
    if (isSubmittingTask) return;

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
      showAlert(`Invalid JSON parameters: ${parseErr.message}`, "danger");
      return;
    }

    let retryPolicy = false;
    if (policyRaw === "true") retryPolicy = true;
    else if (policyRaw === "false") retryPolicy = false;
    else retryPolicy = policyRaw;

    const btn = document.getElementById("submit-task-btn");
    const spinner = document.getElementById("submit-task-spinner");
    const label = document.getElementById("submit-task-btn-label");

    isSubmittingTask = true;
    btn.disabled = true;
    spinner.classList.remove("d-none");
    label.textContent = "Executing...";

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
      showAlert(err.message, "danger");
    } finally {
      isSubmittingTask = false;
      btn.disabled = false;
      spinner.classList.add("d-none");
      label.textContent = "Dispatch via TaskRouter";
    }
  });

  (async () => {
    let savedTheme = "dark";
    try {
      savedTheme = localStorage.getItem(THEME_STORAGE_KEY) || "dark";
    } catch (_) {
      savedTheme = "dark";
    }
    applyTheme(savedTheme);
    renderCapabilities();
    await loadCatalog();
    await refreshAll();
    updateChartTheme(document.documentElement.getAttribute("data-bs-theme") || "dark");
    if (document.getElementById("auto-refresh-toggle").checked && !refreshTimer) {
      refreshTimer = setInterval(() => refreshAll(false), 2000);
    }
  })();
})();
