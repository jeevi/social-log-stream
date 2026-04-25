const fmtCompact = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });
const fmtRate = new Intl.NumberFormat("en", { minimumFractionDigits: 3, maximumFractionDigits: 3 });
const sparkState = {
  events: Array.from({ length: 20 }, (_, i) => Math.max(1, i)),
  latency: Array.from({ length: 20 }, () => 0),
};
const sectionMeta = {
  overview: { title: "Overview", subtitle: "Real-time health and key metrics" },
  ingestion: { title: "Ingestion & Producers", subtitle: "Producer activity and intake endpoints" },
  streams: { title: "Streams & Processing", subtitle: "Pipeline and processing status" },
  timelines: { title: "Timelines & Feeds", subtitle: "Timeline and profile query surfaces" },
  moderation: { title: "Moderation", subtitle: "Moderation queue and enforcement flow" },
  state: { title: "State & Queries", subtitle: "Backend state stores and query adapters" },
  observability: { title: "Observability", subtitle: "Metrics, alerts, and runtime telemetry" },
};
let prevFailedRate = 0;

function levelToClass(level) {
  if (level === "bad") return "bad";
  if (level === "warn") return "warn";
  return "good";
}

function gateCell(cell, passed) {
  cell.textContent = passed ? "Passed" : "Failed";
  cell.className = passed ? "good" : "bad";
}

function trendPct(current, previous) {
  if (!Number.isFinite(previous) || previous <= 0) {
    return current > 0 ? 100 : 0;
  }
  return ((current - previous) / previous) * 100;
}

function pushHistory(key, value) {
  const arr = sparkState[key];
  arr.push(Number(value) || 0);
  if (arr.length > 20) arr.shift();
}

function toSparkPoints(values, width = 300, height = 100, pad = 8) {
  const min = Math.min(...values);
  const max = Math.max(...values);
  const range = Math.max(1, max - min);
  const xStep = width / (values.length - 1 || 1);
  return values
    .map((v, i) => {
      const x = i * xStep;
      const normalized = (v - min) / range;
      const y = height - pad - normalized * (height - pad * 2);
      return `${x.toFixed(1)},${y.toFixed(1)}`;
    })
    .join(" ");
}

function renderSparks() {
  const eventsLine = document.getElementById("eventsSpark");
  const latencyLine = document.getElementById("latencySpark");
  if (eventsLine) {
    eventsLine.setAttribute("points", toSparkPoints(sparkState.events));
  }
  if (latencyLine) {
    latencyLine.setAttribute("points", toSparkPoints(sparkState.latency));
  }
}

function activateSection(section) {
  const key = sectionMeta[section] ? section : "overview";
  document.querySelectorAll(".sidebar nav a").forEach((link) => {
    link.classList.toggle("active", link.dataset.section === key);
  });
  document.querySelectorAll(".section-panel").forEach((panel) => {
    panel.classList.toggle("hidden", panel.dataset.panel !== key);
  });
  const meta = sectionMeta[key];
  document.getElementById("sectionTitle").textContent = meta.title;
  document.getElementById("sectionSubtitle").textContent = meta.subtitle;
}

function initNavigation() {
  const links = document.querySelectorAll(".sidebar nav a[data-section]");
  links.forEach((link) => {
    link.addEventListener("click", (event) => {
      event.preventDefault();
      const section = link.dataset.section || "overview";
      activateSection(section);
      window.location.hash = section;
    });
  });
  const initial = (window.location.hash || "").replace("#", "") || "overview";
  activateSection(initial);
}

async function tick() {
  try {
    const response = await fetch("/api/v1/dashboard/overview", { cache: "no-store" });
    if (!response.ok) {
      throw new Error(`overview request failed: ${response.status}`);
    }
    const payload = await response.json();
    const summary = payload.summary || {};
    const gates = payload.gates || {};
    const alerts = payload.active_alerts || [];

    document.getElementById("eventsIngested").textContent = `${fmtCompact.format(summary.events_ingested || 0)} /sec`;
    document.getElementById("consumerLag").textContent = fmtCompact.format(summary.consumer_lag_total || 0);
    const failedRate = Number(summary.failed_events_per_sec || 0);
    document.getElementById("failedEvents").textContent = fmtRate.format(failedRate);
    const failedDelta = trendPct(failedRate, prevFailedRate);
    const failedDeltaNode = document.getElementById("failedEventsDelta");
    if (failedDeltaNode) {
      failedDeltaNode.textContent = `${failedDelta >= 0 ? "+" : ""}${failedDelta.toFixed(1)}%`;
      failedDeltaNode.className = `delta ${failedRate > 0 ? "bad" : "good"}`;
    }
    prevFailedRate = failedRate;
    document.getElementById("latency").textContent = `${summary.latency_p95_ms || 0} ms`;
    document.getElementById("servicesChip").textContent = `Services ${summary.active_services || 0}/${summary.services_expected || 0}`;
    pushHistory("events", summary.events_ingested || 0);
    pushHistory("latency", summary.latency_p95_ms || 0);
    renderSparks();
    if (summary.last_updated_unix_ms) {
      const d = new Date(summary.last_updated_unix_ms);
      document.getElementById("lastUpdated").textContent = d.toLocaleTimeString();
    }

    gateCell(document.getElementById("gateContract"), Boolean(gates.contract_compatibility));
    gateCell(document.getElementById("gateReplay"), Boolean(gates.replay_safety));
    gateCell(document.getElementById("gateSchema"), Boolean(gates.schema_governance));
    gateCell(document.getElementById("gateSecurity"), Boolean(gates.security_baseline));
    gateCell(document.getElementById("gateObs"), Boolean(gates.observability_coverage));

    const alertsList = document.getElementById("activeAlerts");
    alertsList.innerHTML = "";
    for (const alert of alerts) {
      const li = document.createElement("li");
      const dot = document.createElement("span");
      dot.className = `dot ${levelToClass(alert.level)}`;
      li.appendChild(dot);
      li.append(document.createTextNode(alert.message || "Alert"));
      alertsList.appendChild(li);
    }
  } catch (error) {
    document.getElementById("activeAlerts").innerHTML = "<li><span class=\"dot bad\"></span>Dashboard data unavailable</li>";
  }
}

initNavigation();
tick();
setInterval(tick, 3000);
