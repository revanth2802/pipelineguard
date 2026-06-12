import csv
from io import StringIO
import json
import os
from pathlib import Path
import time
from typing import Any

import httpx
import pandas as pd
import streamlit as st


st.set_page_config(
    page_title="PipelineGuard",
    page_icon="PG",
    layout="wide",
    initial_sidebar_state="expanded",
)


def api_url() -> str:
    explicit_url = os.getenv("PIPELINEGUARD_API_URL")
    if explicit_url:
        return explicit_url.rstrip("/")
    host = os.getenv("PIPELINEGUARD_API_HOST", "127.0.0.1")
    port = os.getenv("PIPELINEGUARD_API_PORT", "8000")
    return f"http://{host}:{port}"


API_URL = api_url()


def api(method: str, path: str, **kwargs: Any) -> dict | list:
    response = httpx.request(method, f"{API_URL}{path}", timeout=180, **kwargs)
    if not response.is_success:
        try:
            detail = response.json().get("detail", response.text)
        except ValueError:
            detail = response.text
        raise RuntimeError(str(detail))
    return response.json()


def optional_api(path: str, fallback: Any) -> Any:
    try:
        return api("GET", path)
    except Exception:
        return fallback


def wait_for_job(job: dict, status_box=None, timeout_seconds: int = 150) -> dict:
    current = job
    started_at = time.monotonic()
    message = status_box.empty() if status_box else None
    progress = status_box.progress(5) if status_box else None
    phase_labels = {
        "queued": ("Waiting for an available worker", 5),
        "investigating": ("Inspecting contract failures and business impact", 30),
        "containing": ("Applying approved repairs and isolating unsafe records", 60),
        "escalating": ("Creating the upstream engineering escalation", 85),
        "completed": ("Finalizing the audit record", 95),
    }
    while current["status"] in {"queued", "running"}:
        if time.monotonic() - started_at > timeout_seconds:
            raise RuntimeError(
                "The agent exceeded its execution deadline. The job remains "
                "available in Agent runs for inspection."
            )
        phase = current.get("payload", {}).get("phase", current["status"])
        label, percentage = phase_labels.get(
            phase,
            ("Running guarded control-plane actions", 20),
        )
        if message:
            message.markdown(
                f"**{label}**  \nAgent run `{current['id'][:8]}`"
            )
        if progress:
            progress.progress(percentage)
        time.sleep(1)
        current = api("GET", f"/api/jobs/{current['id']}")
    if progress:
        progress.progress(100)
    if current["status"] == "failed":
        raise RuntimeError(current["error"])
    return current["result"]


def parse_upload(uploaded_file) -> list[dict]:
    content = uploaded_file.getvalue().decode("utf-8")
    extension = uploaded_file.name.rsplit(".", 1)[-1].lower()
    if extension == "csv":
        return list(csv.DictReader(StringIO(content)))
    if extension in {"jsonl", "ndjson"}:
        return [json.loads(line) for line in content.splitlines() if line.strip()]
    parsed = json.loads(content)
    if isinstance(parsed, list):
        return parsed
    for key in ("records", "data"):
        if isinstance(parsed.get(key), list):
            return parsed[key]
    return [parsed]


def init_state() -> None:
    defaults = {
        "batch": None,
        "report": None,
        "repair": None,
        "issue": None,
        "agent_run": None,
    }
    for key, value in defaults.items():
        st.session_state.setdefault(key, value)


def badge(label: str, tone: str = "neutral") -> str:
    return f'<span class="pg-badge {tone}">{label}</span>'


def section_header(title: str, description: str = "") -> None:
    st.markdown(f'<h2 class="pg-section-title">{title}</h2>', unsafe_allow_html=True)
    if description:
        st.markdown(
            f'<p class="pg-section-copy">{description}</p>',
            unsafe_allow_html=True,
        )


def render_sidebar() -> str:
    st.sidebar.markdown(
        """
        <div class="pg-brand">
          <div class="pg-brand-mark">PG</div>
          <div><strong>PipelineGuard</strong><small>Reliability control plane</small></div>
        </div>
        """,
        unsafe_allow_html=True,
    )
    page = st.sidebar.radio(
        "Workspace",
        ["Overview", "Pipelines", "Incidents", "Agent runs", "Integrations"],
        label_visibility="collapsed",
    )
    st.sidebar.divider()
    try:
        health = api("GET", "/health")
        st.sidebar.markdown(
            f"""
            <div class="pg-system-card">
              <div><span class="pg-live-dot"></span> Control plane online</div>
              <small>{health['storage']} connected</small>
            </div>
            """,
            unsafe_allow_html=True,
        )
    except Exception as exc:
        st.sidebar.error(f"API unavailable: {exc}")
    st.sidebar.markdown(
        """
        <div class="pg-agent-policy">
          <small>AUTONOMY POLICY</small>
          <strong>Guarded execution</strong>
          <p>Safe transforms run automatically. Unknown identifiers are always quarantined.</p>
        </div>
        """,
        unsafe_allow_html=True,
    )
    return page


def current_report() -> dict | None:
    if st.session_state.report:
        return st.session_state.report
    report = optional_api("/api/reports/latest", None)
    if report:
        st.session_state.report = report
    return report


def run_agent(batch: dict) -> None:
    with st.status(
        "PipelineGuard is investigating and containing the incident",
        expanded=True,
    ) as status:
        status.write("Reading the immutable batch and contract evidence.")
        job = api(
            "POST",
            "/api/jobs/resolve",
            params={
                "batch_id": batch["batch_id"],
                "source_name": batch["source_name"],
            },
        )
        result = wait_for_job(job, status)
        st.session_state.agent_run = result
        st.session_state.report = result["report"]
        st.session_state.repair = result.get("repair")
        st.session_state.issue = result.get("issue")
        for event in result["activity"]:
            status.write(f"**{event['action']}**: {event['detail']}")
        status.update(
            label="Agent run completed and evidence was preserved",
            state="complete",
        )
    st.rerun()


def metric_card(label: str, value: str, detail: str, tone: str = "") -> None:
    st.markdown(
        f"""
        <div class="pg-metric {tone}">
          <small>{label}</small>
          <strong>{value}</strong>
          <span>{detail}</span>
        </div>
        """,
        unsafe_allow_html=True,
    )


def overview_page() -> None:
    report = current_report()
    repair = st.session_state.repair
    jobs = optional_api("/api/jobs?limit=20", [])
    batch = st.session_state.batch

    left, right = st.columns([3, 1])
    with left:
        st.markdown(
            '<p class="pg-eyebrow">OPERATIONS OVERVIEW</p>',
            unsafe_allow_html=True,
        )
        st.title("Data reliability, under control")
        st.caption(
            "Monitor production pipelines, investigate contract failures, "
            "and contain unsafe data before downstream systems receive it."
        )
    with right:
        if batch and st.button(
            "Investigate and contain",
            type="primary",
            width="stretch",
        ):
            run_agent(batch)
        elif not batch:
            st.info("Connect or ingest a pipeline batch to activate the agent.")

    metric_columns = st.columns(4)
    failed = report["failed_records"] if report else 0
    quarantined = repair["quarantined_records"] if repair else 0
    completed = sum(job["status"] == "completed" for job in jobs)
    metrics = [
        ("Pipeline health", "Healthy" if not report or report["status"] == "PASSED" else "At risk",
         "Latest contract evaluation", "good" if not report or report["status"] == "PASSED" else "danger"),
        ("Records protected", f"{failed:,}", "Blocked from silent corruption", ""),
        ("Unsafe isolated", f"{quarantined:,}", "Quarantine audit trail", ""),
        ("Agent runs", f"{completed:,}", "Completed control-plane jobs", ""),
    ]
    for column, values in zip(metric_columns, metrics):
        with column:
            metric_card(*values)

    st.markdown("<br>", unsafe_allow_html=True)
    incident_column, activity_column = st.columns([1.55, 1])
    with incident_column:
        section_header(
            "Active incidents",
            "Contract violations currently affecting production data.",
        )
        if report and report["status"] == "FAILED":
            st.markdown(
                f"""
                <div class="pg-incident-card">
                  <div class="pg-incident-top">
                    <div>{badge(report['severity'], 'danger')}
                    {badge('Contained' if repair else 'Open', 'good' if repair else 'warning')}</div>
                    <small>{report['created_at'][:19].replace('T', ' ')}</small>
                  </div>
                  <h3>{report['source_name']} contract drift</h3>
                  <p>{report['analysis']['summary']}</p>
                  <div class="pg-incident-stats">
                    <span><strong>{report['failed_records']:,}</strong> affected</span>
                    <span><strong>{report['failure_rate']:.1f}%</strong> failure rate</span>
                    <span><strong>{len(report['issues'])}</strong> violations</span>
                  </div>
                </div>
                """,
                unsafe_allow_html=True,
            )
        else:
            st.success("No open incidents. The latest evaluated batch is healthy.")

        section_header("Pipeline inventory")
        inventory = pd.DataFrame(
            [
                {
                    "Pipeline": report["source_name"] if report else "payments-events",
                    "Source": "Airbyte / Stripe",
                    "Destination": "ClickHouse",
                    "Contract": "payments-v1",
                    "Status": (
                        "Contained"
                        if repair
                        else "At risk"
                        if report and report["status"] == "FAILED"
                        else "Healthy"
                    ),
                }
            ]
        )
        st.dataframe(inventory, hide_index=True, width="stretch")

    with activity_column:
        section_header(
            "Agent activity",
            "Decisions and actions executed under the active safety policy.",
        )
        run = st.session_state.agent_run
        if run:
            for event in run["activity"]:
                status_class = "failed" if event["status"] == "failed" else "complete"
                st.markdown(
                    f"""
                    <div class="pg-activity">
                      <span class="{status_class}"></span>
                      <div><strong>{event['action']}</strong><p>{event['detail']}</p></div>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )
        else:
            st.markdown(
                """
                <div class="pg-empty">
                  <strong>No agent run in this session</strong>
                  <p>PipelineGuard will document every investigation, decision,
                  mutation, quarantine, verification, and escalation here.</p>
                </div>
                """,
                unsafe_allow_html=True,
            )


def pipelines_page() -> None:
    st.markdown('<p class="pg-eyebrow">PIPELINES</p>', unsafe_allow_html=True)
    st.title("Production data pipelines")
    st.caption("Connect a source, preserve its raw payload, and assign a contract.")

    tab_inventory, tab_ingest = st.tabs(["Inventory", "Ingest batch"])
    with tab_inventory:
        report = current_report()
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "Name": report["source_name"] if report else "payments-events",
                        "Source": "Stripe checkout",
                        "Ingestion": "Airbyte",
                        "Warehouse": "ClickHouse",
                        "Contract": "payments-v1",
                        "Owner": "Payments Platform",
                        "Last evaluation": report["created_at"] if report else "Not evaluated",
                        "Health": report["status"] if report else "Ready",
                    }
                ]
            ),
            hide_index=True,
            width="stretch",
        )
        st.info(f"Stripe webhook endpoint: `{API_URL}/api/webhooks/stripe`")

    with tab_ingest:
        left, right = st.columns([2, 1])
        with left:
            uploaded = st.file_uploader(
                "Upload production export",
                type=["json", "jsonl", "ndjson", "csv"],
            )
        with right:
            source_format = st.selectbox("Adapter", ["auto", "stripe", "generic"])

        if uploaded and st.button(
            "Ingest and preserve batch",
            type="primary",
            width="stretch",
        ):
            records = parse_upload(uploaded)
            batch = api(
                "POST",
                "/api/ingest",
                json={
                    "source_name": uploaded.name.rsplit(".", 1)[0],
                    "source_format": source_format,
                    "records": records,
                },
            )
            st.session_state.batch = batch
            st.session_state.report = None
            st.session_state.repair = None
            st.session_state.agent_run = None
            st.success(
                f"Preserved {batch['records']:,} records in batch "
                f"`{batch['batch_id']}`."
            )

        with st.expander("Demo incident generator"):
            st.caption(
                "Use the showcase incident for the strongest judge-facing demo."
            )
            showcase, drifted, healthy = st.columns(3)
            if showcase.button(
                "Create showcase incident",
                type="primary",
                width="stretch",
            ):
                st.session_state.batch = api("POST", "/api/seed/showcase")
                st.session_state.report = None
                st.session_state.repair = None
                st.session_state.agent_run = None
                st.rerun()
            if healthy.button("Create healthy batch", width="stretch"):
                st.session_state.batch = api("POST", "/api/seed/good")
                st.session_state.report = None
                st.rerun()
            if drifted.button(
                "Create simple drift",
                width="stretch",
            ):
                st.session_state.batch = api("POST", "/api/seed/bad")
                st.session_state.report = None
                st.session_state.repair = None
                st.session_state.agent_run = None
                st.rerun()

            jsonl_path = Path("data/demo/checkout_release_regression.jsonl")
            csv_path = Path("data/demo/checkout_release_regression.csv")
            manifest_path = Path(
                "data/demo/checkout_release_regression_manifest.json"
            )
            if jsonl_path.exists() and csv_path.exists() and manifest_path.exists():
                jsonl_download, csv_download, manifest_download = st.columns(3)
                jsonl_download.download_button(
                    "Download JSONL",
                    jsonl_path.read_bytes(),
                    file_name=jsonl_path.name,
                    mime="application/x-ndjson",
                    width="stretch",
                )
                csv_download.download_button(
                    "Download CSV",
                    csv_path.read_bytes(),
                    file_name=csv_path.name,
                    mime="text/csv",
                    width="stretch",
                )
                manifest_download.download_button(
                    "Download manifest",
                    manifest_path.read_bytes(),
                    file_name=manifest_path.name,
                    mime="application/json",
                    width="stretch",
                )

        if st.session_state.batch:
            batch = st.session_state.batch
            st.markdown(
                f"""
                <div class="pg-batch-ready">
                  <div>{badge('Ready', 'good')} <strong>{batch['source_name']}</strong></div>
                  <p>{batch['records']:,} immutable source records · {batch['batch_id']}</p>
                </div>
                """,
                unsafe_allow_html=True,
            )
            if st.button(
                "Run PipelineGuard agent",
                type="primary",
                width="stretch",
            ):
                run_agent(batch)


def incident_detail(report: dict) -> None:
    repair = st.session_state.repair
    issue = st.session_state.issue
    header_left, header_right = st.columns([3, 1])
    with header_left:
        st.markdown(
            f"{badge(report['severity'], 'danger')} "
            f"{badge('Contained' if repair else 'Open', 'good' if repair else 'warning')}",
            unsafe_allow_html=True,
        )
        st.title(f"{report['source_name']} contract drift")
        st.caption(f"Incident {report['id'][:8]} · Batch {report['batch_id']}")
    with header_right:
        if issue and issue.get("url"):
            st.link_button(
                "Open GitHub escalation",
                issue["url"],
                width="stretch",
            )

    columns = st.columns(4)
    values = [
        ("Severity", report["severity"]),
        ("Affected records", f"{report['failed_records']:,}"),
        ("Failure rate", f"{report['failure_rate']:.1f}%"),
        ("Downstream", "Blocked" if repair else "Protected"),
    ]
    for column, (label, value) in zip(columns, values):
        column.metric(label, value)

    summary_tab, evidence_tab, actions_tab, patch_tab = st.tabs(
        ["Summary", "Evidence", "Agent decisions", "Generated patch"]
    )
    with summary_tab:
        st.subheader("What happened")
        st.write(report["analysis"]["summary"])
        st.subheader("Business impact")
        st.warning(report["analysis"]["downstream_impact"])
        st.subheader("Recommended producer fix")
        st.info(report["analysis"]["suggested_fix"])
        st.caption(f"Analysis source: {report['analysis']['generated_by']}")

    with evidence_tab:
        st.dataframe(
            pd.DataFrame(
                [
                    {
                        "Field": issue_item["field"],
                        "Violation": issue_item["issue"],
                        "Expected": issue_item["expected"],
                        "Observed": issue_item["actual"],
                        "Affected": issue_item["failure_count"],
                        "Rate": f"{issue_item['failure_rate']:.1f}%",
                        "Severity": issue_item["severity"],
                    }
                    for issue_item in report["issues"]
                ]
            ),
            hide_index=True,
            width="stretch",
        )
        selected = st.selectbox(
            "Failed record evidence",
            range(len(report["issues"])),
            format_func=lambda index: report["issues"][index]["field"],
        )
        if selected is not None:
            st.json(report["issues"][selected]["samples"])

    with actions_tab:
        for decision in report["repair_plan"]["decisions"]:
            tone = "good" if decision["executable"] else "warning"
            st.markdown(
                f"""
                <div class="pg-decision">
                  <div>{badge(decision['disposition'].replace('_', ' ').title(), tone)}
                  <strong>{decision['field']}</strong></div>
                  <h4>{decision['action'].replace('_', ' ').title()}</h4>
                  <p>{decision['reason']}</p>
                  <small>Safety proof: {decision['safety_check']}</small>
                </div>
                """,
                unsafe_allow_html=True,
            )
        if repair:
            st.success(
                f"Agent released {repair['released_records']:,} verified records and "
                f"isolated {repair['quarantined_records']:,} unsafe records."
            )

    with patch_tab:
        st.code(report["repair_plan"]["generated_patch"], language="python")


def incidents_page() -> None:
    st.markdown('<p class="pg-eyebrow">INCIDENTS</p>', unsafe_allow_html=True)
    report = current_report()
    if not report:
        st.title("No incidents recorded")
        st.info("Evaluate a pipeline batch to create an incident record.")
        return
    incident_detail(report)


def agent_runs_page() -> None:
    st.markdown('<p class="pg-eyebrow">AGENT OPERATIONS</p>', unsafe_allow_html=True)
    st.title("Autonomous run history")
    st.caption(
        "Every action is grounded in contract evidence and retained for audit."
    )
    jobs = optional_api("/api/jobs?limit=50", [])
    if not jobs:
        st.info("No agent jobs have run.")
        return
    st.dataframe(
        pd.DataFrame(
            [
                {
                    "Run": job["id"][:8],
                    "Capability": job["job_type"].replace("_", " ").title(),
                    "Status": job["status"].title(),
                    "Batch": job["batch_id"],
                    "Started": job["created_at"],
                    "Updated": job["updated_at"],
                }
                for job in jobs
            ]
        ),
        hide_index=True,
        width="stretch",
    )
    selected_id = st.selectbox(
        "Run audit",
        [job["id"] for job in jobs],
        format_func=lambda job_id: next(
            f"{job['job_type'].title()} · {job_id[:8]} · {job['status']}"
            for job in jobs
            if job["id"] == job_id
        ),
    )
    selected = next(job for job in jobs if job["id"] == selected_id)
    if selected["job_type"] == "resolve" and selected["result"].get("activity"):
        for event in selected["result"]["activity"]:
            st.markdown(
                f"**{event['action']}**  \n{event['detail']}"
            )
    with st.expander("Raw audit payload"):
        st.json(selected)


def integrations_page() -> None:
    st.markdown('<p class="pg-eyebrow">ADMINISTRATION</p>', unsafe_allow_html=True)
    st.title("Integrations and runtime")
    integrations = api("GET", "/api/integrations")
    columns = st.columns(3)
    for index, (name, details) in enumerate(integrations.items()):
        with columns[index % 3]:
            connected = details["connected"]
            st.markdown(
                f"""
                <div class="pg-integration">
                  <div>{badge('Connected' if connected else 'Ready',
                  'good' if connected else 'neutral')}</div>
                  <h3>{name.title()}</h3>
                  <p>{details['role']}</p>
                </div>
                """,
                unsafe_allow_html=True,
            )

    section_header("Runtime topology")
    st.code(
        """Streamlit console -> FastAPI control plane -> ClickHouse
                                      |
                                      +-> Claude investigation
                                      +-> guarded repair engine
                                      +-> Composio / GitHub escalation

Render worker claims autonomous jobs
Render cron evaluates the latest production batch"""
    )


st.markdown(
    """
    <style>
    :root { --pg-green:#68e8b5; --pg-panel:#101816; --pg-border:#24332f; }
    .stApp { background:#080d0c; color:#edf5f2; }
    [data-testid="stHeader"] { background:#080d0c; }
    [data-testid="stSidebar"] { background:#0d1513; border-right:1px solid #1d2a27; }
    [data-testid="stSidebar"] > div:first-child { padding-top:1.2rem; }
    .block-container { max-width:1500px; padding-top:2.5rem; padding-bottom:4rem; }
    h1 { letter-spacing:-.035em; font-weight:700 !important; }
    .pg-brand { display:flex; gap:12px; align-items:center; margin:0 0 28px 4px; }
    .pg-brand-mark { width:34px; height:34px; border-radius:9px; display:grid;
      place-items:center; background:#68e8b5; color:#07100e; font-weight:800; }
    .pg-brand strong { display:block; font-size:17px; }
    .pg-brand small { display:block; color:#80918c; margin-top:2px; }
    .pg-system-card,.pg-agent-policy { padding:16px; border:1px solid var(--pg-border);
      border-radius:10px; background:#111c19; margin:12px 4px; }
    .pg-system-card small,.pg-agent-policy p { color:#8ea09a; }
    .pg-live-dot { display:inline-block; width:8px; height:8px; border-radius:50%;
      background:var(--pg-green); margin-right:8px; box-shadow:0 0 12px #68e8b5; }
    .pg-agent-policy small,.pg-eyebrow { color:var(--pg-green); font:11px monospace;
      letter-spacing:.12em; }
    .pg-agent-policy strong { display:block; margin-top:7px; }
    .pg-agent-policy p { font-size:12px; line-height:1.5; margin-bottom:0; }
    .pg-metric { min-height:126px; padding:18px; border:1px solid var(--pg-border);
      border-radius:12px; background:var(--pg-panel); }
    .pg-metric small { display:block; color:#8fa29c; }
    .pg-metric strong { display:block; font-size:27px; margin:14px 0 5px; }
    .pg-metric span { color:#758781; font-size:12px; }
    .pg-metric.good strong { color:var(--pg-green); }
    .pg-metric.danger strong { color:#ff7a85; }
    .pg-section-title { font-size:19px; margin:24px 0 2px; }
    .pg-section-copy { color:#83958f; font-size:13px; margin:0 0 14px; }
    .pg-badge { display:inline-block; padding:4px 8px; border-radius:99px;
      background:#1b2522; color:#a8b6b1; font:10px monospace; text-transform:uppercase; }
    .pg-badge.good { background:#12372a; color:#78efbb; }
    .pg-badge.warning { background:#3b3017; color:#ffd36d; }
    .pg-badge.danger { background:#421e24; color:#ff9099; }
    .pg-incident-card,.pg-empty,.pg-batch-ready,.pg-decision,.pg-integration {
      border:1px solid var(--pg-border); border-radius:12px; background:var(--pg-panel);
      padding:18px; margin-bottom:12px; }
    .pg-incident-top { display:flex; justify-content:space-between; }
    .pg-incident-top small { color:#71827d; }
    .pg-incident-card h3 { margin:18px 0 8px; }
    .pg-incident-card p,.pg-empty p,.pg-decision p,.pg-integration p {
      color:#8fa09b; line-height:1.55; }
    .pg-incident-stats { display:flex; gap:28px; border-top:1px solid #24332f;
      margin-top:18px; padding-top:14px; color:#84958f; font-size:12px; }
    .pg-incident-stats strong { color:#eff7f4; margin-right:4px; }
    .pg-activity { display:flex; gap:12px; margin:0 0 12px; padding:14px;
      border-left:1px solid #2c3d38; background:#0d1412; }
    .pg-activity > span { width:9px; height:9px; margin-top:5px; border-radius:50%; }
    .pg-activity > span.complete { background:var(--pg-green); }
    .pg-activity > span.failed { background:#ff7480; }
    .pg-activity strong { font-size:13px; }
    .pg-activity p { color:#82938d; font-size:12px; margin:4px 0 0; line-height:1.45; }
    .pg-batch-ready p { margin-bottom:0; color:#84958f; }
    .pg-decision h4 { margin:12px 0 0; }
    .pg-decision small { color:#6f817b; }
    .pg-integration { min-height:145px; }
    .pg-integration h3 { margin:18px 0 4px; }
    [data-testid="stMetric"] { border:1px solid var(--pg-border); border-radius:10px;
      padding:14px; background:var(--pg-panel); }
    [data-testid="stDataFrame"] { border:1px solid var(--pg-border); border-radius:10px; }
    .stButton > button[kind="primary"] { background:#68e8b5; color:#07100e;
      border:none; font-weight:700; }
    </style>
    """,
    unsafe_allow_html=True,
)


init_state()
selected_page = render_sidebar()
if selected_page == "Overview":
    overview_page()
elif selected_page == "Pipelines":
    pipelines_page()
elif selected_page == "Incidents":
    incidents_page()
elif selected_page == "Agent runs":
    agent_runs_page()
else:
    integrations_page()
