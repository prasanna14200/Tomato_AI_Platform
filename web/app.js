"use strict";
const $ = (id) => document.getElementById(id);
const show = (id, value) => { $(id).textContent = value; };
let nextCursor = null;
window.addEventListener("pageshow", () => { $("key").value = ""; });
window.addEventListener("pagehide", () => { $("key").value = ""; });

async function request(path, options = {}) {
  const response = await fetch(path, { cache: "no-store", ...options });
  const body = await response.json().catch(() => null);
  return { response, body };
}

function safeError(response, body) {
  const message = body?.error?.message;
  return typeof message === "string" ? message : `Request failed (HTTP ${response.status}).`;
}

function authHeaders() {
  const key = $("key").value.trim();
  if (!key) throw new Error("Enter a team API key in the playground first.");
  return { Authorization: `Bearer ${key}` };
}

async function health() {
  try {
    const { response, body } = await request("/health/ready");
    show("health", response.ok && body?.status === "ready" ? "Bootstrap ready" : "Unavailable");
    show("health-detail", "Does not check provider or auth readiness");
  } catch { show("health", "Unreachable"); }
}

async function providers() {
  try {
    const { response, body } = await request("/api/eval/providers");
    if (!response.ok || !Array.isArray(body?.providers)) {
      show("providers", "Provider discovery unavailable. Evaluation hooks may be disabled.");
      show("provider-count", "Unknown");
      return;
    }
    show("providers", body.providers.length ? `Registered: ${body.providers.join(", ")}` : "No providers registered.");
    show("provider-count", String(body.providers.length) + " registered");
  } catch { show("providers", "Provider discovery could not be reached."); }
}

async function createEvaluationRun() {
  show("evaluation-status", "Creating…");
  try {
    const dataset = JSON.parse($("evaluation-dataset").value);
    const payload = {
      dataset,
      concurrency: 1,
      cache_mode: "unknown"
    };
    const { response, body } = await request("/api/eval/runs", {
      method: "POST",
      headers: { ...authHeaders(), "Content-Type": "application/json" },
      body: JSON.stringify(payload)
    });
    show("evaluation-status", `HTTP ${response.status}`);
    show("evaluation-result", JSON.stringify(body, null, 2));
  } catch (error) {
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be created.");
  }
}

async function getEvaluationRun() {
  show("evaluation-status", "Loading…");
  const runId = $("evaluation-run-id").value.trim();
  try {
    const { response, body } = await request(`/api/eval/runs/${encodeURIComponent(runId)}`, {
      headers: authHeaders()
    });
    show("evaluation-status", `HTTP ${response.status}`);
    show("evaluation-result", JSON.stringify(body, null, 2));
  } catch (error) {
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be loaded.");
  }
}

async function cancelEvaluationRun() {
  show("evaluation-status", "Cancelling…");
  const runId = $("evaluation-run-id").value.trim();
  try {
    const { response, body } = await request(
      `/api/eval/runs/${encodeURIComponent(runId)}/cancel`,
      { method: "POST", headers: authHeaders() }
    );
    show("evaluation-status", `HTTP ${response.status}`);
    show("evaluation-result", JSON.stringify(body, null, 2));
  } catch (error) {
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be cancelled.");
  }
}

$("chat-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  show("chat-status", "Sending…");
  show("chat-result", "Waiting for the gateway.");
  const payload = { model: $("model").value.trim(), messages: [{ role: "user", content: $("prompt").value }], stream: false };
  try {
    const headers = { ...authHeaders(), "Content-Type": "application/json" };
    const { response, body } = await request("/v1/chat/completions", {
      method: "POST", headers, body: JSON.stringify(payload)
    });
    show("chat-status", `HTTP ${response.status}`);
    show("chat-result", response.ok ? JSON.stringify(body, null, 2) : safeError(response, body));
  } catch (error) { show("chat-status", "Unavailable"); show("chat-result", error.message || "The gateway could not be reached."); }
});

async function loadTrace(cursor = null) {
  show("trace-status", "Loading…");
  $("more-traces").classList.add("hidden");
  try {
    const id = encodeURIComponent($("trace-id").value.trim());
    const query = new URLSearchParams({ limit: "20" });
    if (cursor) query.set("cursor", cursor);
    const { response, body } = await request(`/v1/traces/${id}?${query}`, { headers: authHeaders() });
    show("trace-status", `HTTP ${response.status}`);
    if (!response.ok) { show("trace-result", safeError(response, body)); return; }
    const events = Array.isArray(body?.events) ? body.events : [];
    show("trace-result", cursor ? `${$("trace-result").textContent}\n${JSON.stringify(events, null, 2)}` : JSON.stringify(events, null, 2));
    nextCursor = body?.has_more ? body.next_cursor : null;
    $("more-traces").classList.toggle("hidden", !nextCursor);
  } catch (error) { show("trace-status", "Unavailable"); show("trace-result", error.message || "Trace could not be loaded."); }
}
$("trace-form").addEventListener("submit", (event) => { event.preventDefault(); nextCursor = null; loadTrace(); });
$("more-traces").addEventListener("click", () => { if (nextCursor) loadTrace(nextCursor); });
$("refresh-providers").addEventListener("click", providers);
$("create-evaluation").addEventListener("click", createEvaluationRun);
$("get-evaluation").addEventListener("click", getEvaluationRun);
$("cancel-evaluation").addEventListener("click", cancelEvaluationRun);
health();
providers();
