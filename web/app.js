"use strict";

const $ = (id) => document.getElementById(id);
const show = (id, value) => { $(id).textContent = value; };
const models = new Map();
let activePrompt = null;
let nextCursor = null;
let evaluationAvailable = false;
let keyRefreshTimer = null;
let authGeneration = 0;

function authHeaders(key = $("key").value.trim()) {
  if (!key) throw new Error("Enter a team API key issued by a trusted operator.");
  return { Authorization: `Bearer ${key}` };
}

function isCurrentAuthGeneration(generation) {
  return generation === authGeneration;
}

async function request(path, options = {}) {
  const response = await fetch(path, {
    cache: "no-store",
    ...options,
  });
  const body = await response.json().catch(() => null);
  return { response, body };
}

function safeError(response, body) {
  if (response.status === 401) return "Team API key is missing, invalid, or unavailable.";
  if (response.status === 403) return body?.error?.message || "This team is not authorized for this operation.";
  if (response.status === 429) return "Gateway rate limit reached. Retry after the server-provided interval.";
  if (response.status === 504) return "The gateway request exceeded its execution deadline.";
  const message = body?.error?.message;
  return typeof message === "string" ? message : `Request failed (HTTP ${response.status}).`;
}

function updateControls() {
  const hasTeamKey = Boolean($("key").value.trim());
  const hasRunId = Boolean($("evaluation-run-id").value.trim());
  $("send-chat").disabled = !hasTeamKey;
  $("create-evaluation").disabled = !evaluationAvailable || !hasTeamKey;
  $("evaluation-dataset").disabled = !evaluationAvailable;
  $("evaluation-run-id").disabled = !evaluationAvailable;
  $("get-evaluation").disabled = !evaluationAvailable || !hasTeamKey || !hasRunId;
  $("cancel-evaluation").disabled = !evaluationAvailable || !hasTeamKey || !hasRunId;
}

function clearAuthenticatedViews() {
  models.clear();
  activePrompt = null;
  evaluationAvailable = false;
  nextCursor = null;
  show("provider-count", "Unknown");
  show("provider-status", "Enter a team key");
  show("providers", "Enter a team key to load registered models.");
  show("configuration-status", "Unknown");
  show("configuration-detail", "Enter a team key");
  show("configuration-result", "Enter a team key to load your team configuration.");
  show("usage-status", "Enter a team key to load accounting status.");
  show("usage-result", "No usage data loaded.");
  show("chat-status", "Waiting for request");
  show("chat-result", "No request sent.");
  show("chat-metadata", "Request, trace, provider and token details appear after a successful response.");
  show("routing-detail", "Successful playground calls show executor evidence when available.");
  $("trace-id").value = "";
  show("trace-status", "Waiting for ID");
  show("trace-result", "No trace loaded.");
  $("more-traces").classList.add("hidden");
  $("evaluation-run-id").value = "";
  show("evaluation-status", "Waiting for request");
  show("evaluation-result", "No evaluation request sent.");
  show("refund-status", "Waiting for request");
  show("refund-result", "No demonstration run.");
  show("evaluation-feature-status", "Unavailable");
  $("evaluation-feature-status").classList.add("pending");
  $("model-options").replaceChildren(new Option("Automatic routing", "auto"));
  updateControls();
}

window.addEventListener("pageshow", () => {
  authGeneration += 1;
  $("key").value = "";
  clearAuthenticatedViews();
});
window.addEventListener("pagehide", () => {
  authGeneration += 1;
  $("key").value = "";
  clearAuthenticatedViews();
});

async function health() {
  try {
    const { response, body } = await request("/health/ready");
    const ready = response.ok && body?.status === "ready";
    show("health", ready ? "Bootstrap ready" : "Unavailable");
    show("health-detail", ready ? "Provider and auth readiness are not included" : safeError(response, body));
  } catch {
    show("health", "Unreachable");
    show("health-detail", "Gateway health endpoint could not be reached.");
  }
}

function targetLabel(target) {
  return `${target.provider}/${target.model}`;
}

function traceIsComplete(body, events) {
  if (body?.has_more || !events.some((event) => event.event_type === "request_finished")) {
    return false;
  }
  const startedAttempts = new Set();
  const completedAttempts = new Set();
  for (const event of events) {
    if (event.event_type === "actual_attempt" && typeof event.attempt_id === "string") {
      if (event.outcome === "started") {
        startedAttempts.add(event.attempt_id);
      } else {
        completedAttempts.add(event.attempt_id);
      }
    }
  }
  return Array.from(startedAttempts).every((attemptId) => completedAttempts.has(attemptId));
}

async function loadProviders(generation = authGeneration) {
  if (!isCurrentAuthGeneration(generation)) return;
  const key = $("key").value.trim();
  show("provider-status", "Loading authenticated configuration…");
  try {
    const { response, body } = await request("/api/dashboard/providers", {
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    if (!response.ok) {
      show("provider-count", "Unavailable");
      show("provider-status", safeError(response, body));
      show("providers", safeError(response, body));
      evaluationAvailable = false;
      updateControls();
      return;
    }
    const available = Array.isArray(body?.models) ? body.models : [];
    models.clear();
    for (const model of available) {
      if (
        typeof model.provider === "string"
        && typeof model.model === "string"
        && model.registered
        && model.configured
      ) {
        models.set(model.model, model);
      }
    }
    const options = [new Option("Automatic routing", "auto")];
    for (const model of models.values()) options.push(new Option(targetLabel(model), model.model));
    $("model-options").replaceChildren(...options);
    evaluationAvailable = body?.evaluation_hooks_enabled === true && models.size > 0;
    show("provider-count", `${models.size} registered model${models.size === 1 ? "" : "s"}`);
    show(
      "provider-status",
      body?.provider_mode === "deterministic_test"
        ? "Deterministic test providers · external calls disabled"
        : body?.live_health_checked === false
          ? "Configuration loaded · live provider health not verified"
          : "Configuration loaded",
    );
    show("providers", JSON.stringify(body, null, 2));
    show("evaluation-feature-status", evaluationAvailable ? "Hooks enabled" : "Unavailable");
    $("evaluation-feature-status").classList.toggle("pending", !evaluationAvailable);
    if (!evaluationAvailable) {
      show("evaluation-result", "Evaluation hooks or registered models are unavailable.");
    }
    updateControls();
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("provider-count", "Unavailable");
    show("provider-status", error.message || "Provider discovery unavailable.");
    show("providers", error.message || "Provider discovery unavailable.");
    evaluationAvailable = false;
    updateControls();
  }
}

async function loadConfiguration(generation = authGeneration) {
  if (!isCurrentAuthGeneration(generation)) return;
  const key = $("key").value.trim();
  show("configuration-status", "Loading…");
  try {
    const { response, body } = await request("/api/dashboard/configuration", {
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    if (!response.ok) {
      show("configuration-status", "Unavailable");
      show("configuration-detail", safeError(response, body));
      show("configuration-result", safeError(response, body));
      activePrompt = null;
      return;
    }
    activePrompt = body?.prompt?.registered
      ? { prompt_id: body.prompt.prompt_id, version: body.prompt.version }
      : null;
    show("configuration-status", body?.status === "configured" ? "Configured" : body?.status);
    show("configuration-detail", body?.snapshot_version
      ? `Snapshot ${body.snapshot_version} · accounting ${body.accounting_enforcement}`
      : "No active control-plane snapshot");
    show("configuration-result", JSON.stringify(body, null, 2));
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("configuration-status", "Unavailable");
    show("configuration-detail", error.message || "Configuration unavailable.");
    show("configuration-result", error.message || "Configuration unavailable.");
  }
}

async function loadUsage(generation = authGeneration) {
  if (!isCurrentAuthGeneration(generation)) return;
  const key = $("key").value.trim();
  show("usage-status", "Loading authenticated accounting summary…");
  try {
    const { response, body } = await request("/api/dashboard/usage", {
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    if (!response.ok) {
      show("usage-status", safeError(response, body));
      show("usage-result", safeError(response, body));
      return;
    }
    const status = body?.status || "unavailable";
    const message = status === "available"
      ? "Modeled accounting evidence available; not an invoice."
      : status === "disabled"
        ? "Accounting enforcement is disabled."
        : status === "not_provisioned"
          ? "No budget ledger is provisioned for this team."
          : "Accounting summary unavailable.";
    show("usage-status", message);
    show("usage-result", JSON.stringify(body, null, 2));
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("usage-status", error.message || "Accounting summary unavailable.");
    show("usage-result", error.message || "Accounting summary unavailable.");
  }
}

async function refreshAuthenticatedViews(generation = authGeneration) {
  await Promise.all([
    loadProviders(generation),
    loadConfiguration(generation),
    loadUsage(generation),
  ]);
}

function inputChanged() {
  authGeneration += 1;
  const generation = authGeneration;
  updateControls();
  clearTimeout(keyRefreshTimer);
  clearAuthenticatedViews();
  if (!$("key").value.trim()) {
    return;
  }
  keyRefreshTimer = setTimeout(() => refreshAuthenticatedViews(generation), 400);
}

function validateChatInput() {
  const model = $("model").value.trim();
  const prompt = $("prompt").value.trim();
  if (!model || model.length > 128 || (model !== "auto" && !models.has(model))) {
    throw new Error("Choose auto or a model returned by authenticated provider discovery.");
  }
  if (!prompt || prompt.length > 8000) {
    throw new Error("Enter a prompt between 1 and 8,000 characters.");
  }
  return { model, prompt };
}

async function loadTrace({
  cursor = null,
  append = false,
  retryUntilStored = false,
  generation = authGeneration,
  key = $("key").value.trim(),
} = {}) {
  if (!isCurrentAuthGeneration(generation)) return;
  const traceId = $("trace-id").value.trim();
  if (!traceId) return;
  show("trace-status", "Loading tenant-scoped trace…");
  $("more-traces").classList.add("hidden");
  const pageSize = retryUntilStored ? "50" : "20";
  let attempt = 0;
  while (true) {
    try {
      let pageCursor = cursor;
      let pageBody = null;
      const events = [];
      let retry = false;
      for (let pageIndex = 0; pageIndex < (retryUntilStored ? 10 : 1); pageIndex += 1) {
        const query = new URLSearchParams({ limit: pageSize });
        if (pageCursor) query.set("cursor", pageCursor);
        const { response, body } = await request(
          `/v1/traces/${encodeURIComponent(traceId)}?${query}`,
          { headers: authHeaders(key) },
        );
        if (!isCurrentAuthGeneration(generation)) return;
        if (response.status === 404 && retryUntilStored && attempt < 8) {
          retry = true;
          break;
        }
        if (!response.ok) {
          show("trace-status", `HTTP ${response.status}`);
          show("trace-result", safeError(response, body));
          return;
        }
        const pageEvents = Array.isArray(body?.events) ? body.events : [];
        events.push(...pageEvents);
        pageBody = body;
        if (!body?.has_more || typeof body.next_cursor !== "string") break;
        pageCursor = body.next_cursor;
      }
      if (retry) {
        attempt += 1;
        await new Promise((resolve) => setTimeout(resolve, 300));
        continue;
      }
      const complete = traceIsComplete(pageBody, events);
      if (retryUntilStored && !complete && attempt < 8) {
        attempt += 1;
        await new Promise((resolve) => setTimeout(resolve, 300));
        continue;
      }
      show(
        "trace-status",
        `HTTP 200${retryUntilStored && !complete ? " · trace may be incomplete" : ""}`,
      );
      const current = append ? `${$("trace-result").textContent}\n` : "";
      show("trace-result", `${current}${JSON.stringify(events, null, 2)}`);
      nextCursor = pageBody?.has_more ? pageBody.next_cursor : null;
      $("more-traces").classList.toggle("hidden", !nextCursor);
      return;
    } catch (error) {
      show("trace-status", "Unavailable");
      show("trace-result", error.message || "Trace could not be loaded.");
      return;
    }
  }
}

async function sendChat(event) {
  event.preventDefault();
  const generation = authGeneration;
  const key = $("key").value.trim();
  let input;
  try {
    authHeaders(key);
    input = validateChatInput();
  } catch (error) {
    show("chat-status", "Input required");
    show("chat-result", error.message);
    return;
  }
  show("chat-status", "Sending authenticated request…");
  show("chat-result", "Waiting for the gateway.");
  show("chat-metadata", "Request in progress.");
  $("send-chat").disabled = true;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), 35_000);
  const started = performance.now();
  try {
    const { response, body } = await request("/v1/chat/completions", {
      method: "POST",
      headers: { ...authHeaders(key), "Content-Type": "application/json" },
      body: JSON.stringify({
        model: input.model,
        messages: [{ role: "user", content: input.prompt }],
        stream: false,
      }),
      signal: controller.signal,
    });
    if (!isCurrentAuthGeneration(generation)) return;
    const elapsed = Math.round(performance.now() - started);
    show("chat-status", `HTTP ${response.status} · ${elapsed} ms`);
    if (!response.ok) {
      show("chat-result", safeError(response, body));
      show("chat-metadata", `Gateway error · ${response.status}`);
      return;
    }
    show("chat-result", JSON.stringify(body, null, 2));
    const requestId = response.headers.get("X-Request-ID");
    const traceId = response.headers.get("X-Trace-ID");
    const promptId = response.headers.get("X-Prompt-ID");
    const promptVersion = response.headers.get("X-Prompt-Version");
    const provider = response.headers.get("X-Tomato-Provider");
    let routeAttempts = [];
    try {
      routeAttempts = JSON.parse(response.headers.get("X-Tomato-Route-Attempts") || "[]");
    } catch {
      routeAttempts = [];
    }
    const metadata = {
      provider: provider || "not supplied by this execution path",
      latency_ms: elapsed,
      usage: body?.usage ?? "not reported",
      request_id: requestId || "not supplied",
      trace_id: traceId || "not supplied",
      prompt: promptId ? `${promptId}:${promptVersion || "unknown"}` : "no bound prompt reported",
      route_attempts: routeAttempts,
    };
    show("chat-metadata", JSON.stringify(metadata, null, 2));
    show(
      "routing-detail",
      routeAttempts.length
        ? `Actual executor attempts for this request:\n${JSON.stringify(routeAttempts, null, 2)}`
        : "This execution path returned no executor attempt evidence.",
    );
    if (traceId) {
      $("trace-id").value = traceId;
      await loadTrace({ retryUntilStored: true, generation, key });
    } else {
      show("trace-status", "No trace ID returned by this request.");
    }
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    const message = error?.name === "AbortError"
      ? "Request timed out in the dashboard after 35 seconds; gateway execution may have its own outcome."
      : error.message || "The gateway could not be reached.";
    show("chat-status", error?.name === "AbortError" ? "Timed out" : "Unavailable");
    show("chat-result", message);
    show("chat-metadata", "No trusted response metadata received.");
  } finally {
    clearTimeout(timer);
    updateControls();
  }
}

function setEvaluationResult(response, body) {
  show("evaluation-status", `HTTP ${response.status}${body?.status ? ` · ${body.status}` : ""}`);
  show("evaluation-result", response.ok
    ? JSON.stringify(body, null, 2)
    : safeError(response, body));
}

async function getEvaluationRun() {
  const generation = authGeneration;
  const key = $("key").value.trim();
  const runId = $("evaluation-run-id").value.trim();
  if (!runId) {
    show("evaluation-status", "Run ID required");
    show("evaluation-result", "Enter a run ID before retrieving an evaluation.");
    return;
  }
  show("evaluation-status", "Loading run…");
  try {
    const { response, body } = await request(`/api/eval/runs/${encodeURIComponent(runId)}`, {
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    setEvaluationResult(response, body);
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be loaded.");
  }
}

async function pollEvaluationRun(runId, generation, key) {
  const deadline = Date.now() + 30_000;
  while (Date.now() < deadline) {
    if (!isCurrentAuthGeneration(generation)) return;
    await new Promise((resolve) => setTimeout(resolve, 800));
    const { response, body } = await request(`/api/eval/runs/${encodeURIComponent(runId)}`, {
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    if (response.ok) {
      setEvaluationResult(response, body);
      if (body?.status !== "running") return;
    } else if (response.status !== 404) {
      setEvaluationResult(response, body);
      return;
    }
  }
  show("evaluation-status", "Still running");
  show("evaluation-result", "Run accepted. Retrieve it again later to see persisted case results.");
}

async function createEvaluationRun() {
  const generation = authGeneration;
  const key = $("key").value.trim();
  if (!evaluationAvailable) {
    show("evaluation-status", "Unavailable");
    show("evaluation-result", "Evaluation hooks or registered models are unavailable.");
    return;
  }
  let dataset;
  try {
    dataset = JSON.parse($("evaluation-dataset").value);
    if (!dataset || dataset.schema_version !== 1 || !Array.isArray(dataset.cases)) {
      throw new Error("Dataset must have schema_version 1 and a cases array.");
    }
    authHeaders(key);
  } catch (error) {
    show("evaluation-status", "Invalid input");
    show("evaluation-result", error.message || "Enter a valid evaluation dataset JSON object.");
    return;
  }
  const model = $("model").value.trim();
  const payload = { dataset, concurrency: 1, cache_mode: "evaluation_bypass" };
  if (model !== "auto") {
    const target = models.get(model);
    if (!target) {
      show("evaluation-status", "Invalid model");
      show("evaluation-result", "Choose auto or a model returned by authenticated provider discovery.");
      return;
    }
    if (dataset.cases.some((item) => (
      item?.request?.model !== "auto" && item?.request?.model !== model
    ))) {
      show("evaluation-status", "Model mismatch");
      show(
        "evaluation-result",
        "Use auto or make every evaluation case match the selected model.",
      );
      return;
    }
    payload.dataset = {
      ...dataset,
      cases: dataset.cases.map((item) => ({
        ...item,
        request: { ...item.request, model },
      })),
    };
    payload.requested_target = { provider: target.provider, model };
  }
  if (activePrompt) payload.requested_prompt = activePrompt;
  show("evaluation-status", "Creating run…");
  $("create-evaluation").disabled = true;
  try {
    const { response, body } = await request("/api/eval/runs", {
      method: "POST",
      headers: { ...authHeaders(key), "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    setEvaluationResult(response, body);
    if (response.status === 202 && typeof body?.run_id === "string") {
      $("evaluation-run-id").value = body.run_id;
      updateControls();
      await pollEvaluationRun(body.run_id, generation, key);
    } else if (response.status === 403) {
      show("evaluation-result", "Evaluation hooks are enabled, but this team may not be provisioned for evaluation.");
    }
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be created.");
  } finally {
    updateControls();
  }
}

async function cancelEvaluationRun() {
  const generation = authGeneration;
  const key = $("key").value.trim();
  const runId = $("evaluation-run-id").value.trim();
  if (!runId) return;
  show("evaluation-status", "Cancelling locally owned run…");
  try {
    const { response, body } = await request(
      `/api/eval/runs/${encodeURIComponent(runId)}/cancel`,
      { method: "POST", headers: authHeaders(key) },
    );
    if (!isCurrentAuthGeneration(generation)) return;
    setEvaluationResult(response, body);
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("evaluation-status", "Unavailable");
    show("evaluation-result", error.message || "Evaluation run could not be cancelled.");
  }
}

async function runRefundDemo() {
  const generation = authGeneration;
  const key = $("key").value.trim();
  show("refund-status", "Running fixed synthetic demonstration…");
  $("run-refund-demo").disabled = true;
  try {
    const { response, body } = await request("/api/refunds/demo", {
      method: "POST",
      headers: authHeaders(key),
    });
    if (!isCurrentAuthGeneration(generation)) return;
    show("refund-status", `HTTP ${response.status}`);
    show("refund-result", response.ok
      ? JSON.stringify(body, null, 2)
      : safeError(response, body));
    if (response.ok && body?.trace_id) {
      if (body.trace_submitted === true) {
        $("trace-id").value = body.trace_id;
        await loadTrace({ retryUntilStored: true, generation, key });
      } else {
        show("refund-status", "HTTP 200 — persistent trace storage is not configured");
      }
    }
  } catch (error) {
    if (!isCurrentAuthGeneration(generation)) return;
    show("refund-status", "Unavailable");
    show("refund-result", error.message || "Synthetic refund demonstration unavailable.");
  } finally {
    $("run-refund-demo").disabled = false;
  }
}

$("chat-form").addEventListener("submit", sendChat);
$("trace-form").addEventListener("submit", (event) => {
  event.preventDefault();
  nextCursor = null;
  loadTrace();
});
$("more-traces").addEventListener("click", () => {
  if (nextCursor) loadTrace({ cursor: nextCursor, append: true });
});
$("refresh-providers").addEventListener("click", loadProviders);
$("refresh-configuration").addEventListener("click", loadConfiguration);
$("refresh-usage").addEventListener("click", loadUsage);
$("create-evaluation").addEventListener("click", createEvaluationRun);
$("get-evaluation").addEventListener("click", getEvaluationRun);
$("cancel-evaluation").addEventListener("click", cancelEvaluationRun);
$("run-refund-demo").addEventListener("click", runRefundDemo);
$("key").addEventListener("input", inputChanged);
$("evaluation-run-id").addEventListener("input", updateControls);
updateControls();
health();
