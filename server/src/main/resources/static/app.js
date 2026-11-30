(() => {
  const STORAGE_KEY = "chronos_session_api_key";
  let apiKey = sessionStorage.getItem(STORAGE_KEY) || "";

  const authForm = document.getElementById("auth-form");
  const apiKeyInput = document.getElementById("api-key-input");
  const statusBanner = document.getElementById("status-banner");
  const statusFilter = document.getElementById("status-filter");

  if (apiKey && apiKeyInput) apiKeyInput.value = apiKey;

  function showBanner(msg, type = "info") {
    statusBanner.textContent = msg;
    statusBanner.className = `banner banner-${type}`;
  }
  function hideBanner() {
    statusBanner.className = "banner hidden";
  }

  function escapeHtml(str) {
    return String(str ?? "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // Uses X-API-Key so requests work identically locally AND behind `gcloud run services proxy`
  // (where the Cloud Run proxy sets `Authorization: Bearer <GCP_ID_TOKEN>`).
  async function apiRequest(method, path, body = null) {
    if (!apiKey) throw new Error("Please enter your Chronos X-API-Key in the top-right bar first.");
    const headers = { "X-API-Key": apiKey };
    const opts = { method, headers };
    if (body !== null) {
      headers["Content-Type"] = "application/json";
      opts.body = JSON.stringify(body);
    }
    const res = await fetch(path, opts);
    if (!res.ok) {
      let detail = `${res.status} ${res.statusText}`;
      try {
        const errBody = await res.json();
        if (errBody.message) detail = `${errBody.code}: ${errBody.message}`;
      } catch (_) {}
      throw new Error(detail);
    }
    return res.json();
  }

  const apiGet = (path) => apiRequest("GET", path);
  const apiPost = (path, body) => apiRequest("POST", path, body);

  async function pollWorkflowUntilDone(workflowId, { onProgress, onDone, onTimeout } = {}) {
    // Poll up to 90s (120 * 750ms) to comfortably cover Cloud Run cold starts + durable timers
    for (let i = 0; i < 120; i++) {
      await new Promise((r) => setTimeout(r, 750));
      try {
        const wf = await apiGet(`/api/v1/workflows/${encodeURIComponent(workflowId)}`);
        if (wf.status !== "RUNNING") {
          if (onDone) await onDone(wf);
          return wf;
        }
        if (onProgress) await onProgress(wf, i);
      } catch (_) {}
    }
    if (onTimeout) await onTimeout();
    return null;
  }

  function syncAccountSelectors(accounts) {
    const fromSel = document.getElementById("tx-from");
    const toSel = document.getElementById("tx-to");
    if (!fromSel || !toSel) return;

    const prevFrom = fromSel.value;
    const prevTo = toSel.value;

    if (!accounts.length) {
      const emptyOpt = `<option value="">Create at least 2 accounts first</option>`;
      fromSel.innerHTML = emptyOpt;
      toSel.innerHTML = emptyOpt;
      return;
    }

    const opts = accounts.map(a =>
      `<option value="${escapeHtml(a.accountId)}">${escapeHtml(a.accountId)} — ${escapeHtml(a.ownerName)} ($${(a.balanceCents / 100).toFixed(2)})</option>`
    ).join("");
    fromSel.innerHTML = opts;
    toSel.innerHTML = opts;

    const ids = accounts.map(a => a.accountId);
    fromSel.value = ids.includes(prevFrom) ? prevFrom : ids[0];
    if (ids.includes(prevTo) && prevTo !== fromSel.value) {
      toSel.value = prevTo;
    } else if (ids.length > 1) {
      toSel.value = ids.find(id => id !== fromSel.value) || ids[1];
    } else {
      toSel.value = ids[0];
    }
  }

  async function loadWorkflows() {
    const container = document.getElementById("workflows-content");
    container.innerHTML = `<div class="state-box">Loading workflow executions...</div>`;
    try {
      const status = statusFilter.value;
      const qs = status ? `?status=${encodeURIComponent(status)}&limit=50` : "?limit=50";
      const rows = await apiGet(`/api/v1/workflows${qs}`);
      if (!rows.length) {
        container.innerHTML = `<div class="state-box">No workflow executions found for this filter.</div>`;
        return;
      }
      const trs = rows.map(w => `
        <tr class="clickable" tabindex="0" data-wf="${escapeHtml(w.workflowId)}" data-run="${escapeHtml(w.runId)}">
          <td><code>${escapeHtml(w.workflowId)}</code></td>
          <td>${escapeHtml(w.workflowType)}</td>
          <td><span class="badge badge-${escapeHtml(w.status)}">${escapeHtml(w.status)}</span></td>
          <td>#${w.shardId}</td>
          <td>${w.nextEventId - 1}</td>
        </tr>
      `).join("");
      container.innerHTML = `
        <table>
          <thead><tr><th>Workflow ID</th><th>Type</th><th>Status</th><th>Shard</th><th>Events</th></tr></thead>
          <tbody>${trs}</tbody>
        </table>
      `;
      container.querySelectorAll("tr.clickable").forEach(tr => {
        const open = () => loadHistory(tr.dataset.wf, tr.dataset.run);
        tr.addEventListener("click", open);
        tr.addEventListener("keydown", e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); open(); } });
      });
    } catch (err) {
      showBanner(err.message, "error");
      container.innerHTML = `<div class="state-box">Failed to load workflows.</div>`;
    }
  }

  async function loadHistory(workflowId, runId) {
    const title = document.getElementById("history-title");
    const container = document.getElementById("history-content");
    title.textContent = `Event History — ${workflowId}`;
    container.innerHTML = `<div class="state-box">Loading event history...</div>`;
    try {
      const hist = await apiGet(`/api/v1/workflows/${encodeURIComponent(workflowId)}/history?runId=${encodeURIComponent(runId)}`);
      if (!hist.events.length) {
        container.innerHTML = `<div class="state-box">No history events recorded.</div>`;
        return;
      }
      container.innerHTML = hist.events.map(ev => `
        <div class="event-item">
          <div><strong>#${ev.eventId} ${escapeHtml(ev.eventType)}</strong> <span class="subtitle">${escapeHtml(ev.createdAt)}</span></div>
          <pre>${escapeHtml(JSON.stringify(ev.payload, null, 2))}</pre>
        </div>
      `).join("");
    } catch (err) {
      showBanner(err.message, "error");
      container.innerHTML = `<div class="state-box">Could not load history.</div>`;
    }
  }

  async function loadLedger() {
    const accEl = document.getElementById("accounts-content");
    const txEl = document.getElementById("transfers-content");
    const sumEl = document.getElementById("ledger-summary");
    accEl.innerHTML = `<div class="state-box">Loading accounts...</div>`;
    txEl.innerHTML = `<div class="state-box">Loading transfers...</div>`;
    try {
      const [accounts, transfers] = await Promise.all([
        apiGet("/api/v1/ledger/accounts"),
        apiGet("/api/v1/ledger/transfers?limit=50")
      ]);
      syncAccountSelectors(accounts);
      const totalCents = accounts.reduce((acc, a) => acc + a.balanceCents, 0);
      sumEl.innerHTML = `
        <div class="metric-box"><div class="metric-label">Total Accounts</div><div class="metric-value">${accounts.length}</div></div>
        <div class="metric-box"><div class="metric-label">Total Balance (Conservation Check)</div><div class="metric-value">$${(totalCents / 100).toFixed(2)}</div></div>
        <div class="metric-box"><div class="metric-label">Recorded Transfers</div><div class="metric-value">${transfers.length}</div></div>
      `;
      accEl.innerHTML = accounts.length ? `
        <table>
          <thead><tr><th>Account</th><th>Owner</th><th>Balance</th><th>Ver</th></tr></thead>
          <tbody>${accounts.map(a => `
            <tr><td><code>${escapeHtml(a.accountId)}</code></td><td>${escapeHtml(a.ownerName)}</td><td>$${(a.balanceCents / 100).toFixed(2)}</td><td>${a.version}</td></tr>
          `).join("")}</tbody>
        </table>
      ` : `<div class="state-box">No ledger accounts yet. Use "Create Account" above to add one.</div>`;

      txEl.innerHTML = transfers.length ? `
        <table>
          <thead><tr><th>Transfer</th><th>Route</th><th>Amount</th><th>Status</th><th>Details</th></tr></thead>
          <tbody>${transfers.map(t => `
            <tr>
              <td><code>${escapeHtml(t.transferId)}</code></td>
              <td>${escapeHtml(t.fromAccountId)} &rarr; ${escapeHtml(t.toAccountId)}</td>
              <td>$${(t.amountCents / 100).toFixed(2)}</td>
              <td><span class="badge badge-${escapeHtml(t.status)}">${escapeHtml(t.status)}</span></td>
              <td class="subtitle">${escapeHtml(t.failureReason || "")}</td>
            </tr>
          `).join("")}</tbody>
        </table>
      ` : `<div class="state-box">No ledger transfers yet. Use "Start Money-Transfer Saga" above to trigger one.</div>`;
    } catch (err) {
      showBanner(err.message, "error");
      accEl.innerHTML = `<div class="state-box">Failed to load ledger.</div>`;
      txEl.innerHTML = "";
    }
  }

  async function loadA2A() {
    const el = document.getElementById("a2a-content");
    el.innerHTML = `<div class="state-box">Loading A2A tasks...</div>`;
    try {
      const tasks = await apiGet("/api/v1/a2a/tasks?limit=100");
      el.innerHTML = tasks.length ? `
        <table>
          <thead><tr><th>Task ID</th><th>Workflow</th><th>Agent</th><th>Step</th><th>Status</th></tr></thead>
          <tbody>${tasks.map(t => `
            <tr>
              <td><code>${escapeHtml(t.taskId)}</code></td>
              <td><code>${escapeHtml(t.workflowId)}</code></td>
              <td>${escapeHtml(t.agentName)}</td>
              <td>${escapeHtml(t.stepName)}</td>
              <td><span class="badge badge-${escapeHtml(t.status)}">${escapeHtml(t.status)}</span></td>
            </tr>
          `).join("")}</tbody>
        </table>
      ` : `<div class="state-box">No A2A multi-agent checkpoints yet. Launch a pipeline above.</div>`;
    } catch (err) {
      showBanner(err.message, "error");
      el.innerHTML = `<div class="state-box">Failed to load A2A tasks.</div>`;
    }
  }

  // Interactive Form: Create Ledger Account
  document.getElementById("create-account-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const accountId = document.getElementById("acc-id").value.trim();
    const ownerName = document.getElementById("acc-owner").value.trim();
    const dollars = parseFloat(document.getElementById("acc-balance").value);
    if (!accountId || !ownerName || Number.isNaN(dollars) || dollars < 0) {
      showBanner("Please enter a valid Account ID, Owner Name, and non-negative balance.", "error");
      return;
    }
    try {
      showBanner(`Creating account '${accountId}'...`, "info");
      await apiPost("/api/v1/ledger/accounts", {
        accountId,
        ownerName,
        currency: "USD",
        initialBalanceCents: Math.round(dollars * 100),
      });
      showBanner(`Account '${accountId}' ready ($${dollars.toFixed(2)}).`, "success");
      await loadLedger();
    } catch (err) {
      showBanner(err.message, "error");
    }
  });

  // Interactive Form: Start Money-Transfer Saga
  document.getElementById("send-transfer-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const fromAccountId = document.getElementById("tx-from").value.trim();
    const toAccountId = document.getElementById("tx-to").value.trim();
    const dollars = parseFloat(document.getElementById("tx-amount").value);
    const delayS = parseFloat(document.getElementById("tx-delay").value) || 0;
    const simulateFail = document.getElementById("tx-simulate-fail").checked;

    if (!fromAccountId || !toAccountId || fromAccountId === toAccountId || Number.isNaN(dollars) || dollars <= 0) {
      showBanner("Enter two distinct account IDs and a positive transfer amount.", "error");
      return;
    }
    const suffix = Date.now();
    const workflowId = `ui-saga-${simulateFail ? "comp" : "ok"}-${suffix}`;
    const transferId = `tx-ui-${suffix}`;
    try {
      showBanner(`Starting Money-Transfer Saga '${workflowId}'...`, "info");
      await apiPost("/api/v1/workflows", {
        workflowId,
        workflowType: "MoneyTransferSagaWorkflow",
        taskQueue: "ledger-saga-queue",
        input: {
          transfer_id: transferId,
          from_account_id: fromAccountId,
          to_account_id: toAccountId,
          amount_cents: Math.round(dollars * 100),
          settlement_delay_s: delayS,
          simulate_credit_failure: simulateFail,
        },
      });
      await loadLedger();
      pollWorkflowUntilDone(workflowId, {
        onProgress: async (wf, tick) => {
          showBanner(`Saga '${workflowId}' RUNNING (${wf.nextEventId - 1} events recorded)...`, "info");
          if (tick % 4 === 0) await loadLedger();
        },
        onDone: async (wf) => {
          const outcome = wf.result?.status || wf.status;
          const reason = wf.result?.reason || wf.error?.errorMessage || "";
          const suffixMsg = reason ? ` — ${reason}` : "";
          const level = outcome === "COMPLETED" ? "success" : (outcome === "COMPENSATED" ? "info" : "error");
          showBanner(`Saga '${workflowId}' finished: ${outcome}${suffixMsg}`, level);
          await loadLedger();
        },
        onTimeout: async () => {
          showBanner(`Saga '${workflowId}' is still running on the worker. Click 'Refresh Ledger' shortly.`, "info");
          await loadLedger();
        },
      });
    } catch (err) {
      showBanner(err.message, "error");
    }
  });

  // Interactive Form: Launch A2A Multi-Agent Workflow
  document.getElementById("start-a2a-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    const goal = document.getElementById("a2a-goal").value.trim();
    const specialists = Array.from(document.querySelectorAll('input[name="a2a-specialist"]:checked')).map(el => el.value);
    if (!goal || !specialists.length) {
      showBanner("Enter a goal and select at least one specialist agent.", "error");
      return;
    }
    const workflowId = `ui-a2a-${Date.now()}`;
    try {
      showBanner(`Launching A2A workflow '${workflowId}'...`, "info");
      await apiPost("/api/v1/workflows", {
        workflowId,
        workflowType: "DurableMultiAgentWorkflow",
        taskQueue: "a2a-runner-queue",
        input: { goal, specialists },
      });
      pollWorkflowUntilDone(workflowId, {
        onProgress: async (wf, tick) => {
          showBanner(`A2A workflow '${workflowId}' RUNNING (${wf.nextEventId - 1} events)...`, "info");
          if (tick % 4 === 0) await loadA2A();
        },
        onDone: async (wf) => {
          showBanner(`A2A workflow '${workflowId}' finished (${wf.status}).`, wf.status === "COMPLETED" ? "success" : "error");
          await loadA2A();
        },
      });
    } catch (err) {
      showBanner(err.message, "error");
    }
  });

  // Tabs
  const tabs = document.querySelectorAll(".tab");
  tabs.forEach(tab => {
    tab.addEventListener("click", () => {
      tabs.forEach(t => {
        t.classList.remove("active");
        t.setAttribute("aria-selected", "false");
        document.getElementById(t.getAttribute("aria-controls")).classList.add("hidden");
      });
      tab.classList.add("active");
      tab.setAttribute("aria-selected", "true");
      document.getElementById(tab.getAttribute("aria-controls")).classList.remove("hidden");
      if (apiKey) {
        if (tab.id === "tab-workflows") loadWorkflows();
        if (tab.id === "tab-ledger") loadLedger();
        if (tab.id === "tab-a2a") loadA2A();
      }
    });
  });

  if (authForm) {
    authForm.addEventListener("submit", e => {
      e.preventDefault();
      if (!apiKeyInput) return;
      apiKey = apiKeyInput.value.trim();
      sessionStorage.setItem(STORAGE_KEY, apiKey);
      showBanner("Connected with session X-API-Key.", "success");
      loadWorkflows();
    });
  }

  document.getElementById("refresh-workflows").addEventListener("click", loadWorkflows);
  statusFilter.addEventListener("change", loadWorkflows);
  document.getElementById("refresh-ledger").addEventListener("click", loadLedger);
  document.getElementById("refresh-a2a").addEventListener("click", loadA2A);

  if (apiKey) loadWorkflows();
})();
