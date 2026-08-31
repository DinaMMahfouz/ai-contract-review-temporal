"""HTTP front end for the Temporal pipelines.

Holds no business logic: every endpoint translates one HTTP call into one
Temporal client operation, and the workflow decides what it means. Also serves
the review console at / so the human-in-the-loop step doesn't need curl.

Run:  python -m uvicorn main:app --reload --port 5000
"""

import os
import uuid
from fastapi import FastAPI, HTTPException
from fastapi.responses import HTMLResponse
from pydantic import BaseModel
from dotenv import load_dotenv
# handle.describe().status is temporalio.client.WorkflowExecutionStatus
# (members RUNNING/COMPLETED/...), not the protobuf enum in
# temporalio.api.enums.v1, whose members are WORKFLOW_EXECUTION_STATUS_*.
from temporalio.client import Client, WorkflowExecutionStatus as WES

load_dotenv()

TEMPORAL_HOST=os.environ['TEMPORAL_HOST']
TEMPORAL_NAMESPACE=os.environ['TEMPORAL_NAMESPACE']
TEMPORAL_PDF_PROCESSING_TASK_QUEUE=os.environ['TEMPORAL_PDF_PROCESSING_TASK_QUEUE']
# Must equal TEMPORAL_TASK_QUEUE in ai-contract-review/.env. If it doesn't,
# start_workflow succeeds and the run waits forever with no worker polling.
TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE=os.environ['TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE']

app = FastAPI(title='PDF Extraction Client App')

class ProcessPDFRequest(BaseModel):
    s3_path: str
    
class ProcessPDFStartRequest(BaseModel):
    workflow_id: str

class ProcessPDFExecuteRequest(BaseModel):
    workflow_id: str
    result: dict
    
class StartReviewRequest(BaseModel):
    s3_paths: list[str]
    max_revisions: int = 2

class AssignRequest(BaseModel):
    name: str

class ReviseRequest(BaseModel):
    feedback: str


async def get_temporal_client()->Client:
 return await Client.connect(TEMPORAL_HOST, namespace=TEMPORAL_NAMESPACE)

@app.get("/health")
async def health():
 return {"status": "ok"}

@app.post("/process_pdf/execute", response_model=ProcessPDFExecuteRequest)
async def process_pdf(request: ProcessPDFRequest):
    workflow_id = f'pdf-pipeline-{uuid.uuid4()}'
    client = await get_temporal_client()
    results=await client.execute_workflow(
        "PDFPipelineWorkflow",
        args=[{"s3_path":request.s3_path}],
        id=workflow_id,
        task_queue=TEMPORAL_PDF_PROCESSING_TASK_QUEUE,
        result_type=dict,
    )
    return ProcessPDFExecuteRequest(workflow_id=workflow_id, result=results)


@app.post("/process_pdf/start", response_model=ProcessPDFStartRequest)
async def start_process_pdf(request: ProcessPDFRequest):
    workflow_id = f'pdf-pipeline-{uuid.uuid4()}'
    client = await get_temporal_client()
    results=await client.start_workflow(
        "PDFPipelineWorkflow",
        args=[{"s3_path":request.s3_path}],
        id=workflow_id,
        task_queue=TEMPORAL_PDF_PROCESSING_TASK_QUEUE,
        result_type=dict,
    )
    return ProcessPDFStartRequest(workflow_id=workflow_id)

@app.get("/process_pdf/status/{workflow_id}")
async def process_pdf_status(workflow_id: str):
    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)
    desc= await handle.describe()
    workflow_status=desc.status
    return {"workflow_id":workflow_id, "status":workflow_status}


@app.post("/contract-review/start")
async def start_contract_review(request: StartReviewRequest):
    
    workflow_id = f"contract-review-{uuid.uuid4()}"

    client = await get_temporal_client()

    await client.start_workflow(
        "ContractReviewWorkflow",
        args=[{
            "s3_paths": request.s3_paths,
            "max_revisions": request.max_revisions
        }],
        id=workflow_id,
        task_queue=TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE,
    )

    return {"workflow_id": workflow_id}


@app.get("/contract-review/{workflow_id}/status")
async def get_review_status(workflow_id: str):

    """Temporal execution status + brief workflow state (Query)."""
    
    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)
    desc = await handle.describe()

    workflow_state = None
    if desc.status == WES.RUNNING:
        try:
            workflow_state = await handle.query("get_status", result_type=dict)
        except Exception as e:
            workflow_state = {"error": str(e)}
    
    return {
        "workflow_id": workflow_id,
        "execution_status": desc.status.name,
        "workflow_state": workflow_state,
    }

@app.get("/contract-review/{workflow_id}/report")
async def get_review_report(workflow_id: str):

    """Temporal execution report + brief workflow state (Query)."""
    
    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)
    desc = await handle.describe()

    workflow_report = None
    if desc.status == WES.RUNNING:
        try:
            workflow_report = await handle.query("get_report", result_type=dict)
        except Exception as e:
            workflow_report = {"error": str(e)}
    elif desc.status == WES.COMPLETED:
        # Queries only work while running; a finished workflow has a result.
        try:
            result = await handle.result()
            workflow_report = result.get("report") if isinstance(result, dict) else result
        except Exception as e:
            workflow_report = {"error": str(e)}
    
    return {
        "workflow_id": workflow_id,
        "execution_report": desc.status.name,
        "workflow_report": workflow_report,
    }

# Signal: fire-and-forget. Accepted whenever the workflow is running.
@app.post("/contract-review/{workflow_id}/assign")
async def assign_reviewer(workflow_id: str, request: AssignRequest):

    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)

    await handle.signal(
        "assign_reviewer", request.name
    )

    return {"status": "ok", 
            "message": f"Reviewer '{request.name}' assigned."}


# Update: validated workflow-side, and this call waits for the handler.
# A validator rejection raises here and writes nothing to event history.
@app.post("/contract-review/{workflow_id}/revise")
async def submit_revise(workflow_id: str, request: ReviseRequest):

    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)

    result = await handle.execute_update(
        "submit_decision", args=[
            "revise", request.feedback
        ]
    )

    return {"ok": True, "message": result}


@app.get("/contract-review/{workflow_id}/approve")
async def submit_approve(workflow_id: str):

    client = await get_temporal_client()
    handle = client.get_workflow_handle(workflow_id)

    result = await handle.execute_update(
        "submit_decision", args=[
            "approve", ""
        ]
    )

    return {"ok": True, "message": result}


REVIEW_PAGE = r"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Contract Review</title>
<style>
  :root {
    --bg:#fbfbfa; --panel:#fff; --ink:#1a1a18; --muted:#6b6b66;
    --line:#e3e3df; --accent:#2f6f4e; --warn:#8a4b2a; --radius:8px;
  }
  @media (prefers-color-scheme: dark) {
    :root { --bg:#161614; --panel:#1e1e1c; --ink:#eceae5; --muted:#9a9a92;
            --line:#32322e; --accent:#6fb28c; --warn:#d1926a; }
  }
  * { box-sizing:border-box; }
  body { margin:0; background:var(--bg); color:var(--ink);
         font:15px/1.55 ui-sans-serif,system-ui,-apple-system,Segoe UI,sans-serif; }
  .wrap { max-width:820px; margin:0 auto; padding:32px 20px 64px; }
  h1 { font-size:19px; margin:0 0 2px; letter-spacing:-.01em; }
  .sub { color:var(--muted); font-size:13px; margin-bottom:24px; }
  .panel { background:var(--panel); border:1px solid var(--line);
           border-radius:var(--radius); padding:18px; margin-bottom:16px; }
  label { display:block; font-size:12px; text-transform:uppercase;
          letter-spacing:.06em; color:var(--muted); margin-bottom:6px; }
  input, textarea {
    width:100%; padding:9px 11px; background:var(--bg); color:var(--ink);
    border:1px solid var(--line); border-radius:6px; font:inherit; font-size:14px;
  }
  textarea { min-height:88px; resize:vertical; }
  input:focus, textarea:focus { outline:2px solid var(--accent); outline-offset:-1px; }
  .row { display:flex; gap:8px; flex-wrap:wrap; margin-top:12px; align-items:center; }
  button {
    padding:9px 16px; border-radius:6px; border:1px solid var(--line);
    background:var(--panel); color:var(--ink); font:inherit; font-size:14px; cursor:pointer;
  }
  button:hover:not(:disabled) { border-color:var(--muted); }
  button:disabled { opacity:.45; cursor:not-allowed; }
  button.primary { background:var(--accent); border-color:var(--accent); color:#fff; }
  .pill { display:inline-block; padding:2px 9px; border-radius:99px; font-size:12px;
          border:1px solid var(--line); color:var(--muted); }
  .pill.live { color:var(--accent); border-color:var(--accent); }
  .pill.warn { color:var(--warn); border-color:var(--warn); }
  .dot { width:7px; height:7px; border-radius:99px; background:var(--accent);
         display:inline-block; margin-right:6px; vertical-align:middle; }
  .dot.on { animation:pulse 1.4s ease-in-out infinite; }
  .dot.off { background:var(--muted); animation:none; }
  @keyframes pulse { 0%,100% { opacity:1 } 50% { opacity:.25 } }
  @media (prefers-reduced-motion: reduce) { .dot.on { animation:none } }
  .meta { font-size:12px; color:var(--muted); margin-left:auto; }
  .steps { display:flex; gap:6px; flex-wrap:wrap; margin-top:12px; }
  .step { font-size:11px; padding:3px 9px; border-radius:99px;
          border:1px solid var(--line); color:var(--muted); }
  .step.done { color:var(--accent); border-color:var(--accent); }
  .step.now { color:var(--ink); border-color:var(--ink); font-weight:600; }
  .field { margin-bottom:18px; }
  .field:last-child { margin-bottom:0; }
  .field h3 { font-size:12px; text-transform:uppercase; letter-spacing:.06em;
              color:var(--muted); margin:0 0 5px; font-weight:600; }
  .field p { margin:0; white-space:pre-wrap; }
  .msg { font-size:13px; margin-top:10px; min-height:18px; }
  .msg.err { color:var(--warn); }
  .empty { color:var(--muted); font-size:14px; }
  .fails { margin-top:10px; font-size:13px; color:var(--warn); white-space:pre-wrap; }
</style>
</head>
<body>
<div class="wrap">
  <h1>Contract review</h1>
  <div class="sub">Watch the run, then approve the report or send it back with feedback. <span class="port">build 2</span></div>

  <div class="panel">
    <label for="wid">Workflow ID</label>
    <input id="wid" placeholder="contract-review-..." spellcheck="false">
    <div class="row">
      <button id="load" class="primary">Load</button>
      <span id="state" class="pill">not loaded</span>
      <span class="meta">
        <span id="dot" class="dot off"></span><span id="live">idle</span>
      </span>
    </div>
    <div id="steps" class="steps" hidden></div>
    <div id="fails" class="fails" hidden></div>
    <div id="loadMsg" class="msg"></div>
  </div>

  <div class="panel" id="reportPanel" hidden>
    <div id="report"></div>
  </div>

  <div class="panel" id="actionPanel" hidden>
    <label for="reviewer">Reviewer name (optional)</label>
    <input id="reviewer" placeholder="Dina">
    <div class="row"><button id="assign">Assign reviewer</button></div>

    <div style="height:18px"></div>

    <label for="feedback">Revision feedback</label>
    <textarea id="feedback" placeholder="What should change in the report?"></textarea>
    <div class="row">
      <button id="approve" class="primary">Approve</button>
      <button id="revise">Request revision</button>
    </div>
    <div id="actionMsg" class="msg"></div>
  </div>
</div>

<script>
const $ = id => document.getElementById(id);
const wid = () => $('wid').value.trim();

const POLL_MS = 3000;
const MAX_ERRORS = 3;
const STEPS = ['processing','extracting','analyzing','awaiting-review','revising','completed'];
// The workflow spells its statuses with hyphens; tolerate either form.
const norm = s => String(s || '').replace(/_/g, '-');
const isAwaiting = s => norm(s) === 'awaiting-review';

let timer = null;
let errorCount = 0;
let lastState = null;
let lastReportJSON = null;

function say(el, text, isErr) {
  el.textContent = text || '';
  el.className = (el.id === 'fails' ? 'fails' : 'msg') + (isErr ? ' err' : '');
}

async function call(path, opts) {
  const res = await fetch(path, opts);
  let body;
  try { body = await res.json(); } catch { body = { detail: await res.text() }; }
  if (!res.ok) throw new Error(body.detail || JSON.stringify(body));
  return body;
}

function setLive(on, note) {
  $('dot').className = 'dot ' + (on ? 'on' : 'off');
  $('live').textContent = note;
}

function renderSteps(inner) {
  const box = $('steps');
  if (!inner) { box.hidden = true; return; }
  const base = norm(inner).startsWith('revising') ? 'revising' : norm(inner);
  const at = STEPS.indexOf(base);
  box.innerHTML = '';
  STEPS.forEach((s, i) => {
    const el = document.createElement('span');
    el.textContent = s.replace(/_/g, ' ');
    el.className = 'step' + (at < 0 ? '' : i < at ? ' done' : i === at ? ' now' : '');
    box.appendChild(el);
  });
  box.hidden = false;
}

function renderReport(report) {
  const json = JSON.stringify(report || null);
  if (json === lastReportJSON) return;      // avoid pointless repaints while polling
  lastReportJSON = json;

  const panel = $('reportPanel'), out = $('report');
  out.innerHTML = '';
  if (!report || typeof report !== 'object' || !Object.keys(report).length) {
    const d = document.createElement('div');
    d.className = 'empty';
    d.textContent = 'No report yet - it appears once synthesis finishes.';
    out.appendChild(d);
    panel.hidden = false;
    return;
  }
  for (const [k, v] of Object.entries(report)) {
    const field = document.createElement('div'); field.className = 'field';
    const h = document.createElement('h3'); h.textContent = k.replace(/_/g, ' ');
    const p = document.createElement('p');
    p.textContent = typeof v === 'string' ? v : JSON.stringify(v, null, 2);
    field.append(h, p); out.appendChild(field);
  }
  panel.hidden = false;
}

async function refresh(quiet) {
  const id = wid();
  if (!id) { if (!quiet) say($('loadMsg'), 'Enter a workflow ID first.', true); return; }

  try {
    const st = await call(`/contract-review/${encodeURIComponent(id)}/status`);
    errorCount = 0;

    const ws = st.workflow_state || {};
    const inner = ws.status || st.execution_status;
    const running = st.execution_status === 'RUNNING';

    const pill = $('state');
    pill.textContent = ws.status ? `${inner} (${st.execution_status})` : inner;
    pill.className = 'pill' + (isAwaiting(inner) ? ' live' : running ? '' : ' warn');
    renderSteps(ws.status);

    if (Array.isArray(ws.failures) && ws.failures.length) {
      say($('fails'), 'Failed PDFs:\n' + ws.failures.join('\n'), true);
      $('fails').hidden = false;
    } else { $('fails').hidden = true; }

    if (inner !== lastState) {
      lastState = inner;
      const rep = await call(`/contract-review/${encodeURIComponent(id)}/report`);
      // get_report returns a wrapper: {status, report, approved_by, sources}.
      const wrap = rep.workflow_report;
      const body = wrap && typeof wrap === 'object' && 'report' in wrap ? wrap.report : wrap;
      renderReport(body);
    }

    // approve/revise are updates: the workflow validator only accepts them in
    // awaiting-review. assign is a signal, valid any time the run is alive.
    const canDecide = isAwaiting(inner);
    $('actionPanel').hidden = false;
    ['approve','revise'].forEach(b => $(b).disabled = !canDecide);
    $('assign').disabled = !running;

    // Always say WHY the buttons are off - a silent grey button is unreadable.
    let why = '';
    if (ws.error) {
      why = 'Status query failed: ' + ws.error;
    } else if (!running) {
      why = `Run has finished (${st.execution_status}) - no decisions can be sent.`;
    } else if (!canDecide) {
      why = `Workflow is "${inner}" - Approve and Request revision unlock at ` +
            `"awaiting-review". Waiting...`;
    }
    say($('loadMsg'), why, !!ws.error);

    $('live').textContent = 'updated ' + new Date().toLocaleTimeString();
    if (running) { start(); } else { stop('finished - ' + st.execution_status); }
  } catch (e) {
    errorCount++;
    say($('loadMsg'), e.message, true);
    if (errorCount >= MAX_ERRORS) stop('stopped after ' + MAX_ERRORS + ' errors');
  }
}

function start() {
  if (timer) return;
  $('dot').className = 'dot on';
  timer = setInterval(() => refresh(true), POLL_MS);
}

function stop(note) {
  if (timer) { clearInterval(timer); timer = null; }
  setLive(false, note || 'idle');
}

$('load').onclick = () => { lastState = null; errorCount = 0; refresh(false); };
$('wid').addEventListener('keydown', e => { if (e.key === 'Enter') $('load').click(); });

// Stop polling when the tab is hidden; resume on return.
document.addEventListener('visibilitychange', () => {
  if (document.hidden) stop('paused'); else if (wid()) refresh(true);
});

async function act(fn, msg) {
  const box = $('actionMsg');
  say(box, 'Working...');
  try {
    const out = await fn();
    say(box, out.message || msg);
    lastState = null;
    setTimeout(() => refresh(true), 400);
  } catch (e) { say(box, e.message, true); }
}

$('assign').onclick = () => {
  const name = $('reviewer').value.trim();
  if (!name) return say($('actionMsg'), 'Enter a reviewer name.', true);
  act(() => call(`/contract-review/${encodeURIComponent(wid())}/assign`, {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ name })
  }), 'Reviewer assigned.');
};

$('approve').onclick = () =>
  act(() => call(`/contract-review/${encodeURIComponent(wid())}/approve`), 'Approved.');

$('revise').onclick = () => {
  const feedback = $('feedback').value.trim();
  if (!feedback) return say($('actionMsg'), 'Feedback is required for a revision.', true);
  act(() => call(`/contract-review/${encodeURIComponent(wid())}/revise`, {
    method:'POST', headers:{'Content-Type':'application/json'},
    body: JSON.stringify({ feedback })
  }), 'Revision requested.');
};

const preset = new URLSearchParams(location.search).get('id');
if (preset) { $('wid').value = preset; refresh(false); }
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def review_console():
    """Minimal human-in-the-loop console: read the report, approve or revise."""
    # no-store: this page changes while you iterate, and a cached copy
    # silently keeps running old JavaScript against a fixed backend.
    return HTMLResponse(
        REVIEW_PAGE,
        headers={
            "Cache-Control": "no-store, no-cache, must-revalidate",
            "Pragma": "no-cache",
        },
    )
