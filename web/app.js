const form = document.getElementById("deploy-form");
const repoInput = document.getElementById("repo-url");
const deployBtn = document.getElementById("deploy-btn");
const formError = document.getElementById("form-error");
const healthPill = document.getElementById("health-pill");

const activePanel = document.getElementById("active-panel");
const statusBadge = document.getElementById("status-badge");
const domainLink = document.getElementById("domain-link");
const deploymentIdEl = document.getElementById("deployment-id");
const logViewer = document.getElementById("log-viewer");
const clearLogsBtn = document.getElementById("clear-logs-btn");

const historyPanel = document.getElementById("history-panel");
const historyList = document.getElementById("history-list");

let currentSource = null;
let selectedId = null;
const deployments = [];

async function checkHealth() {
  try {
    const res = await fetch("/health");
    if (res.ok) {
      healthPill.textContent = "backend online";
      healthPill.className = "pill pill-live";
      return;
    }
  } catch (_) {}
  healthPill.textContent = "backend offline";
  healthPill.className = "pill pill-failed";
}

function setStatusBadge(status) {
  statusBadge.textContent = status;
  statusBadge.className = `pill pill-${status}`;
}

function updateDeploymentRecord(id, patch) {
  const item = deployments.find((d) => d.deployment_id === id);
  if (item) {
    Object.assign(item, patch);
    renderHistory();
  }
}

function renderHistory() {
  if (deployments.length === 0) {
    historyPanel.classList.add("hidden");
    return;
  }
  historyPanel.classList.remove("hidden");
  historyList.innerHTML = "";

  for (const d of deployments) {
    const li = document.createElement("li");
    li.className = "history-item" + (d.deployment_id === selectedId ? " selected" : "");
    li.innerHTML = `
      <div>
        <strong>${escapeHtml(d.domain)}</strong>
        <span class="muted"> · ${escapeHtml(d.deployment_id.slice(0, 8))}</span>
      </div>
      <span class="pill pill-${escapeHtml(d.status)}">${escapeHtml(d.status)}</span>
    `;
    li.addEventListener("click", () => selectDeployment(d));
    historyList.appendChild(li);
  }
}

function appendLogLine(ev) {
  const shouldScroll =
    logViewer.scrollHeight - logViewer.scrollTop - logViewer.clientHeight < 40;

  const row = document.createElement("div");
  row.className = "log-line";

  const time = ev.timestamp
    ? new Date(ev.timestamp).toLocaleTimeString([], { hour12: false })
    : "";

  const phase = ev.phase || ev.type || "log";
  const isErr = Boolean(ev.error) || ev.status === "failed";
  const text = ev.error
    ? `${ev.message ? ev.message + " — " : ""}${ev.error}`
    : (ev.message || `status: ${ev.status}`);

  const phaseClass = isErr
    ? "log-phase-error"
    : phase === "build"
    ? "log-phase-build"
    : phase === "cutover"
    ? "log-phase-cutover"
    : "";

  row.innerHTML = `
    <span class="log-time">${escapeHtml(time)}</span>
    <span class="log-phase ${phaseClass}">[${escapeHtml(phase)}]</span>
    <span class="log-msg ${isErr ? "log-msg-error" : ""}">${escapeHtml(text)}</span>
  `;
  logViewer.appendChild(row);

  if (shouldScroll) {
    logViewer.scrollTop = logViewer.scrollHeight;
  }
}

function selectDeployment(dep) {
  if (currentSource) {
    currentSource.close();
    currentSource = null;
  }

  selectedId = dep.deployment_id;
  activePanel.classList.remove("hidden");
  deploymentIdEl.textContent = dep.deployment_id;
  setStatusBadge(dep.status);
  updateDomainLink(dep.domain, dep.status === "live");
  logViewer.innerHTML = "";
  renderHistory();

  const source = new EventSource(`/deployments/${encodeURIComponent(dep.deployment_id)}/logs`);
  currentSource = source;

  source.addEventListener("log", (e) => {
    appendLogLine(JSON.parse(e.data));
  });

  source.addEventListener("status", (e) => {
    const ev = JSON.parse(e.data);
    if (ev.status) {
      setStatusBadge(ev.status);
      updateDeploymentRecord(dep.deployment_id, { status: ev.status });
      updateDomainLink(ev.domain || dep.domain, ev.status === "live");
    }
    appendLogLine(ev);
  });

  source.addEventListener("done", (e) => {
    const ev = JSON.parse(e.data);
    const finalStatus = ev.status || "stopped";
    setStatusBadge(finalStatus);
    updateDeploymentRecord(dep.deployment_id, { status: finalStatus });
    updateDomainLink(ev.domain || dep.domain, finalStatus === "live");
    appendLogLine({
      phase: "done",
      status: finalStatus,
      message: finalStatus === "live" ? `Live at http://${ev.domain || dep.domain}` : `Finished (${finalStatus})`,
      error: ev.error,
      timestamp: ev.timestamp,
    });
    source.close();
    if (currentSource === source) {
      currentSource = null;
    }
  });

  source.onerror = () => {
    if (source.readyState === EventSource.CLOSED) {
      return;
    }
    appendLogLine({
      phase: "sse",
      message: "Connection interrupted, attempting to reconnect...",
      timestamp: new Date().toISOString(),
    });
  };
}

function updateDomainLink(domain, isLive) {
  if (!domain) {
    domainLink.classList.add("hidden");
    return;
  }
  domainLink.href = `http://${domain}`;
  domainLink.textContent = isLive ? `http://${domain} ↗` : domain;
  domainLink.classList.remove("hidden");
}

form.addEventListener("submit", async (e) => {
  e.preventDefault();
  formError.classList.add("hidden");
  const repoUrl = repoInput.value.trim();
  if (!repoUrl) return;

  deployBtn.disabled = true;
  try {
    const res = await fetch("/deploy", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ repo_url: repoUrl }),
    });
    const data = await res.json();
    if (!res.ok) {
      formError.textContent = data.error || `Request failed (${res.status})`;
      formError.classList.remove("hidden");
      return;
    }
    deployments.unshift(data);
    selectDeployment(data);
  } catch (err) {
    formError.textContent = `Network error: ${err.message}`;
    formError.classList.remove("hidden");
  } finally {
    deployBtn.disabled = false;
  }
});

clearLogsBtn.addEventListener("click", () => {
  logViewer.innerHTML = "";
});

document.querySelectorAll("[data-sample]").forEach((btn) => {
  btn.addEventListener("click", () => {
    repoInput.value = btn.getAttribute("data-sample");
    repoInput.focus();
  });
});

function escapeHtml(str) {
  return String(str ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");
}

checkHealth();
