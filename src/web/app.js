// Dispatch dashboard. Vanilla JS over EventSource; no framework.
//
// State is one Map of jobs. The `snapshot` event replaces it wholesale (so a
// reconnect resyncs with no replay logic); each `job` event sets one entry.
// Table rows are keyed by job id and updated in place so nothing flickers.
// All job-supplied strings go through textContent, never innerHTML.

const TERMINAL = new Set(["succeeded", "failed", "cancelled"]);

const jobs = new Map(); // id -> job
const rows = new Map(); // id -> <tr>
const startedAt = new Map(); // id -> ms when first seen running (client-side)
let workers = [];

const $ = (sel) => document.querySelector(sel);
const tbody = $("#jobs tbody");
const emptyEl = $("#empty");
const template = $("#row-template");
const connEl = $("#conn");
const countsEl = $("#job-counts");
const workersEl = $("#workers");
const errorEl = $("#submit-error");
const drawer = $("#drawer");
const drawerTitle = $("#drawer-title");
const drawerMeta = $("#drawer-meta");
const drawerLog = $("#drawer-log");

// ---- live connection -------------------------------------------------------

const source = new EventSource("/events");
source.onopen = () => setConn("ok", "live");
source.onerror = () => setConn("bad", "reconnecting…");

source.addEventListener("snapshot", (e) => {
  const data = JSON.parse(e.data);
  jobs.clear();
  rows.clear();
  startedAt.clear();
  tbody.replaceChildren();
  workers = data.workers;
  // The snapshot lists newest first; appending keeps that order.
  for (const job of data.jobs) upsert(job, { append: true });
  renderAll();
});

source.addEventListener("job", (e) => {
  upsert(JSON.parse(e.data));
  renderAll();
});

// Sent when a worker connects or disconnects.
source.addEventListener("workers", (e) => {
  workers = JSON.parse(e.data);
  renderWorkers();
});

function setConn(state, text) {
  connEl.className = `conn ${state}`;
  connEl.textContent = text;
}

// ---- jobs table -------------------------------------------------------------

function upsert(job, { append = false } = {}) {
  const prev = jobs.get(job.id);
  jobs.set(job.id, job);

  if (job.status === "running" && !startedAt.has(job.id)) {
    // Seen it transition ourselves: now. Already running in a snapshot: best guess.
    startedAt.set(job.id, prev ? Date.now() : job.updatedAt);
  }
  if (job.status === "queued") startedAt.delete(job.id); // requeued for retry

  let tr = rows.get(job.id);
  if (!tr) {
    tr = template.content.firstElementChild.cloneNode(true);
    tr.dataset.id = job.id;
    tr.addEventListener("click", (ev) => {
      if (!ev.target.closest("button")) openDrawer(job.id);
    });
    tr.querySelector(".cancel").addEventListener("click", () => cancel(job.id));
    rows.set(job.id, tr);
    if (append) tbody.append(tr);
    else tbody.prepend(tr);
  }
  renderRow(tr, job);
  if (drawerId === job.id) renderDrawerMeta(job);
}

function renderRow(tr, job) {
  const pct = Math.round((job.progress ?? 0) * 100);
  const pill = tr.querySelector(".pill");
  pill.textContent = job.status;
  pill.className = `pill ${job.status}`;
  tr.querySelector(".type").textContent = job.type;
  tr.querySelector(".bar").className = `bar ${job.status}`;
  tr.querySelector(".fill").style.width = `${pct}%`;
  tr.querySelector(".pct").textContent = `${pct}%`;
  tr.querySelector(".message").textContent = messageFor(job);
  tr.querySelector(".worker").textContent = job.workerId ?? "";
  tr.querySelector(".attempts").textContent = `${job.attempts}/${job.maxAttempts}`;
  tr.querySelector(".cancel").hidden = TERMINAL.has(job.status);
  tr.classList.toggle("terminal", TERMINAL.has(job.status));
  tr.classList.toggle("selected", drawerId === job.id);
  renderElapsed(tr, job);
}

function messageFor(job) {
  if (job.status === "failed") return job.error ?? "";
  if (job.status === "queued" && job.error) return `retry after: ${job.error}`;
  return job.message ?? "";
}

function renderElapsed(tr, job) {
  const cell = tr.querySelector(".elapsed");
  const now = Date.now();
  if (job.status === "queued") {
    cell.textContent = job.runAfter > now ? `in ${fmt(job.runAfter - now)}` : `waited ${fmt(now - (job.queuedAt ?? job.createdAt))}`;
  } else if (job.status === "running") {
    cell.textContent = fmt(now - (startedAt.get(job.id) ?? job.updatedAt));
  } else if (startedAt.has(job.id)) {
    cell.textContent = fmt(job.updatedAt - startedAt.get(job.id));
  } else {
    cell.textContent = "";
  }
}

function fmt(ms) {
  if (ms < 0) ms = 0;
  if (ms < 60_000) return `${(ms / 1000).toFixed(1)}s`;
  const m = Math.floor(ms / 60_000);
  const s = Math.floor((ms % 60_000) / 1000);
  return `${m}:${String(s).padStart(2, "0")}`;
}

// Move the elapsed clocks once a second without touching anything else.
setInterval(() => {
  for (const [id, tr] of rows) {
    const job = jobs.get(id);
    if (job && !TERMINAL.has(job.status)) renderElapsed(tr, job);
  }
}, 1000);

function renderAll() {
  renderWorkers();
  renderCounts();
  emptyEl.hidden = jobs.size > 0;
}

function renderCounts() {
  const counts = {};
  for (const job of jobs.values()) counts[job.status] = (counts[job.status] ?? 0) + 1;
  countsEl.textContent = Object.entries(counts)
    .map(([status, n]) => `${n} ${status}`)
    .join(" · ");
}

// ---- workers panel ----------------------------------------------------------

function renderWorkers() {
  // Nothing streams worker changes; derive busy slots from running jobs.
  const busy = new Map();
  for (const job of jobs.values()) {
    if (job.status === "running" && job.workerId) busy.set(job.workerId, (busy.get(job.workerId) ?? 0) + 1);
  }
  if (workers.length === 0) {
    const none = document.createElement("span");
    none.className = "muted";
    none.textContent = "No workers connected. Start one with: bun run worker";
    workersEl.replaceChildren(none);
    return;
  }
  workersEl.replaceChildren(
    ...workers.map((w) => {
      const n = busy.get(w.id) ?? 0;
      const el = document.createElement("div");
      el.className = "worker";
      const name = document.createElement("span");
      name.className = "name mono";
      name.textContent = `${w.id}  ${n}/${w.slots} busy`;
      const slots = document.createElement("span");
      slots.className = "slots";
      for (let i = 0; i < w.slots; i++) {
        const s = document.createElement("span");
        s.className = i < n ? "slot busy" : "slot";
        slots.append(s);
      }
      el.append(name, slots);
      return el;
    }),
  );
}

// ---- commands ---------------------------------------------------------------

$("#submit-form").addEventListener("submit", async (ev) => {
  ev.preventDefault();
  const fd = new FormData(ev.target);
  const num = (k) => Number(fd.get(k));
  const count = Math.min(200, Math.max(1, num("count") || 1));
  const body = {
    type: fd.get("type"),
    queue: fd.get("queue") || "default",
    priority: num("priority") || 0,
    payload: { steps: num("steps") || 5, stepMs: num("stepMs") || 0, failRate: num("failRate") || 0 },
  };
  errorEl.textContent = "";
  for (let i = 0; i < count; i++) {
    const res = await fetch("/jobs", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(body),
    });
    if (!res.ok) {
      const err = await res.json().catch(() => ({}));
      errorEl.textContent = err.error ?? `HTTP ${res.status}`;
      break;
    }
  }
});

async function cancel(id) {
  const res = await fetch(`/jobs/${encodeURIComponent(id)}/cancel`, { method: "POST" });
  if (!res.ok) {
    const err = await res.json().catch(() => ({}));
    errorEl.textContent = err.error ?? `cancel failed: HTTP ${res.status}`;
  }
}

// ---- drawer -----------------------------------------------------------------

let drawerId = null;
let drawerSource = null;

function openDrawer(id) {
  closeDrawer({ keepOpen: true });
  drawerId = id;
  drawer.hidden = false;
  drawerLog.textContent = "";
  const job = jobs.get(id);
  if (job) renderDrawerMeta(job);
  rows.get(id)?.classList.add("selected");

  drawerSource = new EventSource(`/jobs/${encodeURIComponent(id)}/events`);
  drawerSource.addEventListener("snapshot", (e) => {
    const data = JSON.parse(e.data);
    renderDrawerMeta(data.job);
    drawerLog.textContent = data.logs.length ? data.logs.join("\n") + "\n" : "";
    drawerLog.scrollTop = drawerLog.scrollHeight;
  });
  drawerSource.addEventListener("log", (e) => {
    const data = JSON.parse(e.data);
    drawerLog.textContent += `${new Date(data.at).toLocaleTimeString()}  ${data.line}\n`;
    drawerLog.scrollTop = drawerLog.scrollHeight;
  });
  drawerSource.addEventListener("job", (e) => renderDrawerMeta(JSON.parse(e.data)));
}

function closeDrawer({ keepOpen = false } = {}) {
  // Always close the per-job stream, or every click leaks a subscriber.
  drawerSource?.close();
  drawerSource = null;
  if (drawerId) rows.get(drawerId)?.classList.remove("selected");
  drawerId = null;
  if (!keepOpen) drawer.hidden = true;
}

$("#drawer-close").addEventListener("click", () => closeDrawer());
document.addEventListener("keydown", (e) => {
  if (e.key === "Escape" && !drawer.hidden) closeDrawer();
});

function renderDrawerMeta(job) {
  drawerTitle.textContent = `${job.type} · ${job.id}`;
  const fields = [
    ["status", job.status],
    ["queue", job.queue],
    ["priority", String(job.priority)],
    ["attempts", `${job.attempts}/${job.maxAttempts}`],
    ["worker", job.workerId ?? "—"],
    ["progress", `${Math.round(job.progress * 100)}%${job.message ? ` — ${job.message}` : ""}`],
    ["created", new Date(job.createdAt).toLocaleString()],
    ["payload", JSON.stringify(job.payload)],
  ];
  if (job.result != null) fields.push(["result", JSON.stringify(job.result)]);
  if (job.error) fields.push(["error", job.error]);
  drawerMeta.replaceChildren(
    ...fields.flatMap(([k, v]) => {
      const dt = document.createElement("dt");
      dt.textContent = k;
      const dd = document.createElement("dd");
      dd.textContent = v;
      if (k === "status") dd.className = `pill ${v}`;
      return [dt, dd];
    }),
  );
}
