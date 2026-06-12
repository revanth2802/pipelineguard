const $ = (selector) => document.querySelector(selector);
let activeBatch = null;
let activeReport = null;
let activeSource = "payments-events";

const goodButton = $("#goodButton");
const badButton = $("#badButton");
const uploadButton = $("#uploadButton");
const batchFile = $("#batchFile");
const sourceFormat = $("#sourceFormat");
const scanButton = $("#scanButton");
const issueButton = $("#issueButton");
const repairButton = $("#repairButton");
const activity = $("#activity");
const workflowState = $("#workflowState");
const eventLog = $("#eventLog");
const jobList = $("#jobList");

const stageDetails = {
  ingest: {
    number: "01",
    title: "Ingest batch",
    description: "Accepts file uploads, Stripe webhooks, or Airbyte-synced payment records while preserving the original payload.",
    system: "FastAPI ingestion adapter",
    output: "Canonical payment events",
  },
  store: {
    number: "02",
    title: "Store events",
    description: "Persists original payloads and canonical contract fields so every decision remains auditable.",
    system: "ClickHouse Cloud",
    output: "Immutable source batch",
  },
  scan: {
    number: "03",
    title: "Contract scan",
    description: "Runs deterministic checks for required identifiers, data types, currency format, timestamps, and duplicate rates.",
    system: "PipelineGuard rule engine",
    output: "Structured failure evidence",
  },
  reason: {
    number: "04",
    title: "Map downstream impact",
    description: "Claude receives only grounded scan evidence and maps failures to billing, reconciliation, analytics, and ownership risks.",
    system: "Claude Sonnet",
    output: "Impact analysis",
  },
  policy: {
    number: "05",
    title: "Gate repairs",
    description: "Deterministic predicates decide whether a proposed cast, normalization, dedupe, or quarantine action is executable.",
    system: "Repair safety policy",
    output: "Bounded repair plan",
  },
  repair: {
    number: "06",
    title: "Repair and isolate",
    description: "A Render background worker applies approved transformations and writes separate released and quarantine batches.",
    system: "pipelineguard-worker",
    output: "Released + quarantine batches",
  },
  verify: {
    number: "07",
    title: "Verify output",
    description: "The repaired output runs through the full contract again before it can be marked safe for downstream use.",
    system: "Contract rescan",
    output: "Verified release status",
  },
  action: {
    number: "08",
    title: "Open engineering issue",
    description: "Composio creates a GitHub issue containing exact evidence, quarantined risk, and the upstream validation fix.",
    system: "Composio + GitHub",
    output: "Upstream producer issue",
  },
};

const stageLabels = {
  ingest: "Ingesting",
  store: "Writing",
  scan: "Checking",
  reason: "Reasoning",
  policy: "Gating",
  repair: "Executing",
  verify: "Rescanning",
  action: "Creating",
};

function logEvent(message, type = "") {
  const row = document.createElement("p");
  row.className = type;
  const time = document.createElement("time");
  time.textContent = new Date().toLocaleTimeString([], { hour12: false });
  const text = document.createElement("span");
  text.textContent = message;
  row.append(time, text);
  eventLog.appendChild(row);
  eventLog.scrollTop = eventLog.scrollHeight;
}

function setWorkflowState(label, state = "") {
  workflowState.className = `workflow-state ${state}`;
  workflowState.innerHTML = `<i></i> ${label}`;
}

function setStage(stage, status, detail) {
  const node = document.querySelector(`[data-stage="${stage}"]`);
  if (!node) return;
  node.classList.remove("active", "done", "failed");
  if (status) node.classList.add(status);
  node.querySelector("em").textContent =
    detail || (status === "active" ? stageLabels[stage] : status === "done" ? "Complete" : "Waiting");
  if (node.classList.contains("selected")) showStageDetail(stage);
}

function switchView(view) {
  document.querySelectorAll(".app-view").forEach((element) => {
    element.classList.toggle("active", element.dataset.view === view);
  });
  document.querySelectorAll(".nav-item").forEach((button) => {
    button.classList.toggle("active", button.dataset.targetView === view);
  });
  window.scrollTo({ top: 0, behavior: "smooth" });
  if (view === "jobs") refreshJobs();
}

function showStageDetail(stage) {
  const detail = stageDetails[stage];
  const node = document.querySelector(`[data-stage="${stage}"]`);
  document.querySelectorAll(".workflow-node").forEach((item) => item.classList.remove("selected"));
  node.classList.add("selected");
  $("#stageDetailNumber").textContent = detail.number;
  $("#stageDetailTitle").textContent = detail.title;
  $("#stageDetailStatus").textContent = node.querySelector("em").textContent;
  $("#stageDetailDescription").textContent = detail.description;
  $("#stageDetailInput").textContent = activeBatch || "No batch selected";
  $("#stageDetailSystem").textContent = detail.system;
  $("#stageDetailOutput").textContent = detail.output;
}

function resetWorkflow() {
  document.querySelectorAll(".workflow-node").forEach((node) => {
    node.classList.remove("active", "done", "failed");
    node.querySelector("em").textContent = "Waiting";
  });
  eventLog.innerHTML = "";
  setWorkflowState("Waiting for batch");
  logEvent("Workflow reset. Waiting for a source batch.");
}

function setLoading(message, isLoading = true) {
  activity.classList.toggle("loading", isLoading);
  activity.querySelector("span:last-child").textContent = message;
  [goodButton, badButton, uploadButton, scanButton].forEach((button) => {
    button.disabled = isLoading || (button === scanButton && !activeBatch);
  });
}

function toast(message) {
  const element = $("#toast");
  element.textContent = message;
  element.classList.add("show");
  window.setTimeout(() => element.classList.remove("show"), 2600);
}

async function api(path, options = {}) {
  const response = await fetch(path, options);
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.detail || "Request failed");
  return data;
}

async function waitForJob(job, onUpdate) {
  let current = job;
  while (current.status === "queued" || current.status === "running") {
    if (onUpdate) onUpdate(current);
    await new Promise((resolve) => window.setTimeout(resolve, 900));
    current = await api(`/api/jobs/${current.id}`);
  }
  if (onUpdate) onUpdate(current);
  if (current.status === "failed") throw new Error(current.error || "Background job failed");
  refreshJobs();
  return current.result;
}

function renderJobRow(job) {
  return `
    <div class="job-row" data-job-id="${job.id}">
      <div>
        <strong>${job.job_type.replaceAll("_", " ")}</strong>
        <small>${job.id.slice(0, 8)} · ${new Date(job.created_at).toLocaleString()}</small>
      </div>
      <span class="job-status ${job.status}">${job.status}</span>
    </div>`;
}

function inspectJob(job) {
  $("#jobDetailStatus").className = `job-status ${job.status}`;
  $("#jobDetailStatus").textContent = job.status;
  $("#jobDetail").innerHTML = `
    <div><dt>Job id</dt><dd>${job.id}</dd></div>
    <div><dt>Type</dt><dd>${job.job_type}</dd></div>
    <div><dt>Batch</dt><dd>${job.batch_id || "latest report"}</dd></div>
    <div><dt>Created</dt><dd>${new Date(job.created_at).toLocaleString()}</dd></div>
    <div><dt>Updated</dt><dd>${new Date(job.updated_at).toLocaleString()}</dd></div>`;
  $("#jobResult").textContent = JSON.stringify(
    job.error ? { error: job.error } : job.result,
    null,
    2,
  );
}

async function refreshJobs() {
  try {
    const jobs = await api("/api/jobs?limit=30");
    $("#jobCount").textContent = `${jobs.length} job${jobs.length === 1 ? "" : "s"}`;
    jobList.innerHTML = jobs.length
      ? jobs.map(renderJobRow).join("")
      : '<div class="empty-state">No jobs have been queued.</div>';
    jobList.querySelectorAll(".job-row").forEach((row) => {
      row.addEventListener("click", () => {
        const job = jobs.find((item) => item.id === row.dataset.jobId);
        inspectJob(job);
      });
    });
  } catch (error) {
    jobList.innerHTML = `<div class="empty-state">${error.message}</div>`;
  }
}

function parseCsvLine(line) {
  const values = [];
  let value = "";
  let quoted = false;
  for (let index = 0; index < line.length; index += 1) {
    const character = line[index];
    if (character === '"' && line[index + 1] === '"') {
      value += '"';
      index += 1;
    } else if (character === '"') {
      quoted = !quoted;
    } else if (character === "," && !quoted) {
      values.push(value);
      value = "";
    } else {
      value += character;
    }
  }
  values.push(value);
  return values;
}

function parseBatchFile(file, text) {
  const extension = file.name.split(".").pop().toLowerCase();
  if (extension === "csv") {
    const lines = text.split(/\r?\n/).filter((line) => line.trim());
    if (lines.length < 2) throw new Error("CSV must contain a header and at least one record");
    const headers = parseCsvLine(lines[0]).map((header) => header.trim());
    return lines.slice(1).map((line) => {
      const values = parseCsvLine(line);
      return Object.fromEntries(headers.map((header, index) => {
        const value = values[index] ?? "";
        return [header, value === "" || value.toLowerCase() === "null" ? null : value];
      }));
    });
  }

  if (extension === "jsonl" || extension === "ndjson") {
    return text.split(/\r?\n/).filter((line) => line.trim()).map((line) => JSON.parse(line));
  }

  const parsed = JSON.parse(text);
  if (Array.isArray(parsed)) return parsed;
  if (Array.isArray(parsed.records)) return parsed.records;
  if (Array.isArray(parsed.data)) return parsed.data;
  return [parsed];
}

async function ingestRealBatch(file) {
  resetWorkflow();
  setWorkflowState("Real ingestion running", "running");
  setStage("ingest", "active", "Parsing source");
  logEvent(`Reading ${file.name} (${file.size.toLocaleString()} bytes) from the operator.`);
  setLoading(`Parsing and ingesting ${file.name}...`);
  try {
    const records = parseBatchFile(file, await file.text());
    logEvent(`${records.length.toLocaleString()} source records parsed; original payloads preserved.`);
    const batch = await api("/api/ingest", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        source_name: file.name.replace(/\.[^.]+$/, ""),
        source_format: sourceFormat.value,
        records,
      }),
    });
    activeBatch = batch.batch_id;
    activeSource = batch.source_name;
    setStage("ingest", "done", `${batch.records.toLocaleString()} real rows`);
    setStage("store", "done", "ClickHouse");
    logEvent(`Real batch ${batch.batch_id} persisted to ClickHouse.`, "success");
    setWorkflowState("Real batch ready", "complete");
    setLoading(`${batch.records.toLocaleString()} real records ingested from ${file.name}`, false);
    scanButton.disabled = false;
    toast("Real source batch ready");
  } catch (error) {
    setStage("ingest", "failed", "Rejected");
    setWorkflowState("Ingestion rejected");
    logEvent(error.message, "error");
    setLoading(error.message, false);
  }
}

async function seedBatch(scenario) {
  const label = scenario === "good" ? "healthy" : "drifted";
  resetWorkflow();
  setWorkflowState("Pipeline running", "running");
  setStage("ingest", "active", "Receiving");
  logEvent(`Source accepted: ${label} payments-events scenario.`);
  setLoading(`Airbyte is ingesting a ${label} payments batch...`);
  try {
    const batch = await api(`/api/seed/${scenario}`, { method: "POST" });
    activeBatch = batch.batch_id;
    activeSource = batch.source_name;
    setStage("ingest", "done", `${batch.records.toLocaleString()} rows`);
    logEvent(`${batch.records.toLocaleString()} events ingested into batch ${batch.batch_id}.`, "success");
    setStage("store", "active", "Persisting");
    await new Promise((resolve) => window.setTimeout(resolve, 350));
    setStage("store", "done", "ClickHouse");
    logEvent("Raw batch persisted to ClickHouse.", "success");
    setWorkflowState("Batch ready", "complete");
    setLoading(`${batch.records.toLocaleString()} records ingested · ${batch.batch_id}`, false);
    scanButton.disabled = false;
    toast(`${scenario === "good" ? "Healthy" : "Drifted"} batch ready`);
  } catch (error) {
    setStage("ingest", "failed", "Failed");
    setWorkflowState("Pipeline failed");
    logEvent(error.message, "error");
    setLoading(error.message, false);
  }
}

function renderIssue(issue, index) {
  const title = issue.issue.replaceAll("_", " ");
  return `
    <div class="issue-item">
      <span class="issue-index">0${index + 1}</span>
      <div>
        <div class="issue-title">${title}</div>
        <div class="issue-meta">
          <span>field <code>${issue.field}</code></span>
          <span>${issue.failure_count.toLocaleString()} records</span>
          <span>${issue.failure_rate.toFixed(1)}% failed</span>
          <span>actual <code>${issue.actual}</code></span>
        </div>
      </div>
      <span class="severity ${issue.severity.toLowerCase()}">${issue.severity}</span>
    </div>`;
}

function renderDecision(decision) {
  const labels = {
    safe_auto_fix: "AUTO-FIX",
    quarantine: "QUARANTINE",
    upstream_fix: "QUARANTINE + UPSTREAM",
    human_approval: "HUMAN REVIEW",
  };
  return `
    <div class="decision-item">
      <div>
        <span class="decision-field">${decision.field}</span>
        <strong>${decision.action.replaceAll("_", " ")}</strong>
        <p>${decision.reason}</p>
        <code>${decision.safety_check}</code>
      </div>
      <span class="decision-badge ${decision.disposition}">${labels[decision.disposition]}</span>
    </div>`;
}

function renderReport(report) {
  activeReport = report;
  const passed = report.status === "PASSED";
  $("#results").classList.remove("hidden");
  $("#verdictCard").classList.toggle("passed", passed);
  $("#statusPill").textContent = report.status;
  $("#verdictStatus").textContent = report.status;
  $("#verdictSummary").textContent = passed
    ? "This batch matches the expected data contract."
    : "Data drift requires engineering attention.";
  $("#risk").textContent = report.severity;
  $("#recordsScanned").textContent = report.records_scanned.toLocaleString();
  $("#failedRecords").textContent = report.failed_records.toLocaleString();
  $("#failureRate").textContent = `${report.failure_rate.toFixed(1)}% failure rate`;
  $("#issueCount").textContent = report.issues.length;
  $("#agentMode").textContent = report.analysis.generated_by === "ai" ? "AI + Rules" : "Rules";
  $("#countBadge").textContent = `${report.issues.length} issue${report.issues.length === 1 ? "" : "s"}`;
  $("#timestamp").textContent = new Date(report.created_at).toLocaleString();
  $("#analysisSummary").textContent = report.analysis.summary;
  $("#impactText").textContent = report.analysis.downstream_impact;
  $("#fixText").textContent = report.analysis.suggested_fix;
  $("#issueList").innerHTML = report.issues.length
    ? report.issues.map(renderIssue).join("")
    : '<div class="empty-state">All deterministic contract checks passed.</div>';
  const plan = report.repair_plan;
  $("#repairSummary").textContent = plan?.summary || "No repair action is required.";
  $("#repairCount").textContent = `${plan?.decisions.length || 0} actions`;
  $("#decisionList").innerHTML = plan?.decisions.length
    ? plan.decisions.map(renderDecision).join("")
    : '<div class="empty-state">No repair plan needed.</div>';
  $("#patchCode").textContent = plan?.generated_patch || "# No patch required";
  repairButton.disabled = passed || !plan?.decisions.length;
  $("#repairMessage").textContent = passed
    ? "Healthy batches are never mutated."
    : "Only actions that pass deterministic safety checks will execute.";
  $("#repairResult").classList.add("hidden");
  issueButton.disabled = passed;
  $("#issueResult").textContent = passed ? "No issue needed for a healthy batch." : "";
  $("#results").scrollIntoView({ behavior: "smooth", block: "start" });
}

async function applyRepairs() {
  if (!activeReport) return;
  repairButton.disabled = true;
  setWorkflowState("Repair running", "running");
  setStage("repair", "active", "Transforming");
  logEvent("Executing only repairs approved by deterministic safety predicates.");
  $("#repairMessage").textContent = "Applying approved transforms and isolating unsafe records...";
  try {
    const queuedRepair = await api("/api/jobs/repair", { method: "POST" });
    logEvent(`Render repair job ${queuedRepair.id.slice(0, 8)} queued in ClickHouse.`);
    const result = await waitForJob(queuedRepair, (job) => {
      setStage("repair", "active", job.status);
    });
    setStage("repair", "done", `${result.auto_repaired_records.toLocaleString()} fixed`);
    logEvent(`${result.auto_repaired_records.toLocaleString()} records auto-repaired.`, "success");
    logEvent(`${result.quarantined_records.toLocaleString()} unsafe records written to quarantine.`, "warning");
    setStage("verify", "active", "Rescanning");
    await new Promise((resolve) => window.setTimeout(resolve, 350));
    setStage("verify", result.after_status === "PASSED" ? "done" : "failed", result.after_status);
    logEvent(`Released batch rescan: ${result.after_status}, ${result.after_issues} remaining issues.`, result.after_status === "PASSED" ? "success" : "error");
    setStage("action", "active", "Opening issue");
    logEvent("Composio is sending the grounded failure report to GitHub.");
    $("#repairResult").classList.remove("hidden");
    $("#repairStatus").textContent = result.after_status;
    $("#autoRepairedRecords").textContent = result.auto_repaired_records.toLocaleString();
    $("#releasedRecords").textContent = result.released_records.toLocaleString();
    $("#quarantinedRecords").textContent = result.quarantined_records.toLocaleString();
    $("#castValues").textContent = result.cast_values.toLocaleString();
    $("#normalizedValues").textContent = result.normalized_values.toLocaleString();
    $("#dedupedRecords").textContent = result.deduplicated_records.toLocaleString();
    $("#remainingIssues").textContent = result.after_issues.toLocaleString();
    $("#releasedBatch").textContent = result.repaired_batch_id;
    $("#quarantineBatch").textContent = result.quarantine_batch_id;
    $("#outcomeRepaired").textContent = result.auto_repaired_records.toLocaleString();
    $("#outcomeQuarantined").textContent = result.quarantined_records.toLocaleString();
    $("#repairMessage").textContent =
      `${result.auto_repaired_records.toLocaleString()} records safely repaired; ` +
      `${result.quarantined_records.toLocaleString()} isolated for upstream correction.`;
    const queuedIssue = await api("/api/jobs/create-issue", { method: "POST" });
    logEvent(`Render GitHub action job ${queuedIssue.id.slice(0, 8)} queued.`);
    const issue = await waitForJob(queuedIssue, (job) => {
      setStage("action", "active", job.status);
    });
    const githubOutcome = $("#githubOutcome");
    if (issue.status === "created") {
      setStage("action", "done", "Issue created");
      logEvent("GitHub issue created for the upstream producer.", "success");
      githubOutcome.innerHTML = issue.url
        ? `<i>✓</i><span>Created <a href="${issue.url}" target="_blank" rel="noreferrer">GitHub issue</a> for upstream producer</span>`
        : "<i>✓</i><span>Created GitHub issue for upstream producer</span>";
      $("#issueResult").textContent = "Upstream issue created automatically after repair.";
    } else {
      setStage("action", "done", "Issue generated");
      logEvent("GitHub issue content generated; live action returned preview mode.", "warning");
      githubOutcome.innerHTML = "<i>↗</i><span>Generated GitHub issue for upstream producer</span>";
      $("#issueResult").textContent = issue.message;
    }
    setWorkflowState("Control loop complete", "complete");
    toast(result.after_status === "PASSED" ? "Repair verified: contract passed" : "Repair needs review");
    $("#repairResult").scrollIntoView({ behavior: "smooth", block: "center" });
  } catch (error) {
    const activeNode = document.querySelector(".workflow-node.active");
    if (activeNode) {
      activeNode.classList.remove("active");
      activeNode.classList.add("failed");
      activeNode.querySelector("em").textContent = "Failed";
    }
    setWorkflowState("Pipeline failed");
    logEvent(error.message, "error");
    $("#repairMessage").textContent = error.message;
    repairButton.disabled = false;
  }
}

async function runScan() {
  if (!activeBatch) return;
  switchView("execution");
  setWorkflowState("Investigation running", "running");
  setStage("scan", "active", "6 checks");
  logEvent("Deterministic scanner checking schema, nulls, formats, timestamps, and duplicates.");
  setLoading("Checking schema, formats, null rates, and duplicate behavior...");
  try {
    const queuedScan = await api(
      `/api/jobs/scan?batch_id=${encodeURIComponent(activeBatch)}&source_name=${encodeURIComponent(activeSource)}`,
      {
      method: "POST",
      },
    );
    logEvent(`Render scan job ${queuedScan.id.slice(0, 8)} queued in ClickHouse.`);
    window.setTimeout(() => {
      if (document.querySelector('[data-stage="scan"]').classList.contains("active")) {
        setStage("scan", "done", "Facts found");
        setStage("reason", "active", "Claude");
        logEvent("Hard failures identified. Structured evidence sent to Claude.");
      }
    }, 900);
    const report = await waitForJob(queuedScan, (job) => {
      if (job.status === "running") {
        setStage("scan", "active", "Worker running");
      }
    });
    setStage("scan", "done", `${report.issues.length} issues`);
    setStage("reason", "done", report.analysis.generated_by === "ai" ? "Claude" : "Fallback");
    logEvent(`Impact analysis completed by ${report.analysis.generated_by === "ai" ? "Claude" : "deterministic fallback"}.`, "success");
    setStage("policy", "done", `${report.repair_plan?.decisions.length || 0} decisions`);
    logEvent(`${report.repair_plan?.decisions.length || 0} repair decisions passed through the safety policy.`, "success");
    setWorkflowState(report.status === "PASSED" ? "Contract passed" : "Action required", report.status === "PASSED" ? "complete" : "running");
    renderReport(report);
    setLoading(
      `${report.status} · ${report.issues.length} contract issues · analysis complete`,
      false,
    );
    toast(report.status === "PASSED" ? "Contract passed" : "Contract drift detected");
  } catch (error) {
    setStage("scan", "failed", "Failed");
    setStage("reason", "", "Waiting");
    setWorkflowState("Investigation failed");
    logEvent(error.message, "error");
    setLoading(error.message, false);
  }
}

async function createIssue() {
  issueButton.disabled = true;
  setWorkflowState("Engineering action", "running");
  setStage("action", "active", "Opening issue");
  logEvent("Composio is creating the GitHub issue from scan evidence.");
  $("#issueResult").textContent = "Composio is preparing the GitHub action...";
  try {
    const queuedIssue = await api("/api/jobs/create-issue", { method: "POST" });
    const result = await waitForJob(queuedIssue, (job) => {
      setStage("action", "active", job.status);
    });
    if (result.url) {
      setStage("action", "done", "Issue created");
      setWorkflowState("Issue created", "complete");
      logEvent("GitHub issue created successfully.", "success");
      $("#issueResult").innerHTML = `Created via ${result.provider} · <a href="${result.url}" target="_blank" rel="noreferrer">Open issue ↗</a>`;
      const outcome = $("#githubOutcome");
      if (outcome) outcome.innerHTML = `<i>✓</i><span>Created GitHub issue for upstream producer</span>`;
    } else {
      setStage("action", "done", "Preview ready");
      setWorkflowState("Issue generated", "complete");
      logEvent(result.message, "warning");
      $("#issueResult").textContent = result.message;
    }
    toast(result.status === "created" ? "GitHub issue created" : "Issue preview generated");
  } catch (error) {
    setStage("action", "failed", "Failed");
    setWorkflowState("Action failed");
    logEvent(error.message, "error");
    $("#issueResult").textContent = error.message;
  } finally {
    issueButton.disabled = false;
  }
}

async function loadIntegrations() {
  try {
    const integrations = await api("/api/integrations");
    Object.entries(integrations).forEach(([key, value]) => {
      const card = document.querySelector(`[data-key="${key}"]`);
      if (!card) return;
      card.classList.toggle("connected", value.connected);
      card.querySelector("i").textContent =
        key === "openui" ? "Prompt" : (value.connected ? "Live" : "Ready");
    });
  } catch (_) {
    // The workflow remains usable even if status discovery fails.
  }
}

goodButton.addEventListener("click", () => seedBatch("good"));
badButton.addEventListener("click", () => seedBatch("bad"));
uploadButton.addEventListener("click", () => batchFile.click());
batchFile.addEventListener("change", () => {
  const [file] = batchFile.files;
  if (file) ingestRealBatch(file);
  batchFile.value = "";
});
scanButton.addEventListener("click", runScan);
issueButton.addEventListener("click", createIssue);
repairButton.addEventListener("click", applyRepairs);
$("#clearLogButton").addEventListener("click", () => {
  eventLog.innerHTML = "";
  logEvent("Event log cleared.");
});
document.querySelectorAll(".nav-item").forEach((button) => {
  button.addEventListener("click", () => switchView(button.dataset.targetView));
});
document.querySelectorAll(".workflow-node").forEach((node) => {
  const openDetail = () => showStageDetail(node.dataset.stage);
  node.addEventListener("click", openDetail);
  node.addEventListener("keydown", (event) => {
    if (event.key === "Enter" || event.key === " ") openDetail();
  });
});
$("#refreshJobsButton").addEventListener("click", refreshJobs);
showStageDetail("ingest");
loadIntegrations();
