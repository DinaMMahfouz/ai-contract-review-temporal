# AI Contract Review — a Temporal pipeline

Batch-reviews contract PDFs with an LLM and pauses for a human before finishing.

Given a list of PDFs in S3-compatible storage, the pipeline extracts each one,
summarises it, synthesises a single cross-contract risk report, then **stops and
waits** for a reviewer to approve it or send it back with feedback. The wait can
last days and survives worker restarts.

Built to learn [Temporal](https://temporal.io) durable execution: fan-out/fan-in
with child workflows, activity retries and heartbeats, and human-in-the-loop via
signals, queries and updates.

---

## Architecture

```
Browser ──► FastAPI ──► Temporal server ◄── Worker ──► Ollama (or OpenRouter)
  :5000      :5000          :7233                └───► S3 (iDrive e2)
```

The worker **polls** the Temporal server; nothing calls it directly. That is why
the API can restart mid-run without losing work — and why a mismatched task
queue name leaves a workflow queued forever with no error anywhere.

### One run

| Stage | `status` | What happens |
|---|---|---|
| 1 | `extracting` | One `PDFSummaryWorkflow` child per PDF, all started together |
| 2 | — | Each child: `extract_pdf_text` → `call_llm` (summary) |
| 3 | — | Fan-in with `return_exceptions=True`; failed PDFs are skipped |
| 4 | `analyzing` | One `call_llm` synthesises all summaries into a risk report |
| 5 | `awaiting-review` | Workflow sleeps on `wait_condition`, up to 3 days |
| 6 | `revising` | On feedback, re-prompts with the current report; loops up to `max_revisions` |
| 7 | `completed` | Returns report, sources and approver |

### Layout

```
ai-contract-review/
  worker.py           Registers workflows + activities, polls the task queue
  parent_workflow.py  ContractReviewWorkflow — fan-out, synthesis, review loop
  child_workflow.py   PDFSummaryWorkflow — one PDF → {summary, key_risks}
  activities.py       extract_pdf_text, call_llm — everything with side effects
  prompts.py          Summary, synthesis and revision prompt templates
  s3_check.py         Standalone diagnostic for storage credentials and paths

apps/pdf-extraction-01/
  client-app/main.py  FastAPI: REST API + the review console served at /
```

---

## Prerequisites

- **Python 3.11 or 3.12.** Not 3.13+ — `temporalio` and PyMuPDF ship compiled
  wheels that lag new CPython releases.
- **Temporal CLI** — `temporal server start-dev`
- **An LLM endpoint** — [Ollama](https://ollama.com) locally, or any
  OpenAI-compatible API
- **S3-compatible storage** with your PDFs

---

## Setup

```bash
git clone <your-repo-url>
cd Workspace/ai-contract-review

python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS / Linux

pip install -r requirements.txt
```

Copy `env.example.contract-review` to `ai-contract-review/.env` and
`env.example.client-app` to `apps/pdf-extraction-01/client-app/.env`, then fill
both in.

**The task queue name must match across the two files** —
`TEMPORAL_TASK_QUEUE` and `TEMPORAL_CONTRACT_REVIEW_TASK_QUEUE`. If they differ,
runs start and then hang silently.

Verify storage before running anything else:

```bash
python s3_check.py
```

It separates the three failure modes that all present as `403`: dead
credentials, a key that can't read the bucket, and an object path that doesn't
exist.

---

## Running

Four terminals.

```bash
# 1. Temporal server — UI at http://localhost:8233
temporal server start-dev

# 2. Local model
ollama serve
ollama pull llama3.2:latest

# 3. Worker
cd ai-contract-review && python worker.py

# 4. API + console — http://localhost:5000
cd apps/pdf-extraction-01/client-app && python -m uvicorn main:app --reload --port 5000
```

Start a review:

```bash
curl -X POST http://localhost:5000/contract-review/start \
  -H "Content-Type: application/json" \
  -d '{"s3_paths":["s3://your-bucket/contract-a.pdf","s3://your-bucket/contract-b.pdf"],"max_revisions":2}'
```

PowerShell — `curl` is an alias for `Invoke-WebRequest` and takes different
flags, so use `curl.exe` or the native cmdlet:

```powershell
$body = @{
  s3_paths     = @("s3://your-bucket/contract-a.pdf","s3://your-bucket/contract-b.pdf")
  max_revisions = 2
} | ConvertTo-Json

$r = Invoke-RestMethod -Uri "http://localhost:5000/contract-review/start" `
       -Method Post -ContentType "application/json" -Body $body

Start-Process "http://localhost:5000/?id=$($r.workflow_id)"
```

Then open the console, wait for `awaiting-review`, read the report, and approve
or request a revision.

---

## API

| Method | Path | Temporal mechanism | Purpose |
|---|---|---|---|
| `POST` | `/contract-review/start` | start workflow | Begin a review |
| `GET` | `/contract-review/{id}/status` | query `get_status` | Stage, PDFs done, reviewer |
| `GET` | `/contract-review/{id}/report` | query `get_report` | Full report |
| `POST` | `/contract-review/{id}/assign` | signal `assign_reviewer` | Record the reviewer |
| `POST` | `/contract-review/{id}/revise` | update `submit_decision` | Send feedback, trigger a rewrite |
| `GET` | `/contract-review/{id}/approve` | update `submit_decision` | Approve and finish |
| `GET` | `/` | — | Review console |

Queries are read-only and write nothing to history. Signals are fire-and-forget.
Updates are validated and the caller waits for the result — a rejected
validation leaves no trace in the workflow's history.

---

## Timeouts and retries

| Call | Start-to-close | Heartbeat | Attempts |
|---|---:|---:|---:|
| `extract_pdf_text` | 5 min | 2 min | 3 |
| `call_llm` (summary) | 5 min | 3 min | 3 |
| `call_llm` (synthesis / revision) | 3 min | 3 min | 4 |
| human review | 3 days | — | — |

`call_llm` streams its response and heartbeats on every chunk. Without that, a
local model generating for longer than the heartbeat timeout is killed
mid-generation and retried — failing identically each time.

Configuration errors are marked non-retryable (`S3PermanentError`,
`LLMPermanentError`, `KeyError`, `TypeError`, …), so a bad key fails on attempt
one instead of burning three and a minute of backoff.

---

## Troubleshooting

**Workflow starts, then nothing happens.** Task queue names don't match between
the two `.env` files. The worker terminal is the tell — it stays silent.

**`Nondeterminism error` on an existing run.** You changed workflow code while a
run was in flight. Temporal replays history against current code, so renaming a
child workflow ID or adding a timeout breaks runs that started before the
change. Terminate them; new runs are fine.

**`Failed converting field X on dataclass Y`.** The LLM returned a different
shape than the dataclass declares — typically a list where a `str` is expected.
Coerce it before constructing the output (`_as_text` in `child_workflow.py`). A
payload already written to history can't be fixed by a code change; terminate
and re-run.

**`403` from storage on every attempt.** Run `s3_check.py`. Note that S3 returns
`403` rather than `404` for a missing object when the key lacks `ListBucket`, so
a `403` does not confirm a credentials problem.

**`Workflow task duration exceeded 5 seconds`.** Something blocking is running
on the worker's event loop. Activities that block (`boto3`, PyMuPDF, the OpenAI
client) must be sync `def` and run via `activity_executor`, not `async def`.

**Console buttons greyed out or stale.** The page is served `no-store`, but hard
reload (Ctrl+F5) if in doubt. Approve and Request revision only unlock at
`awaiting-review`.

---

## Known limitations

- `_report` and `ContractReviewOutput.report` are annotated `str` but hold a
  dict. The child workflow's stricter typing is what caught the equivalent bug.
- The synthesis report isn't schema-checked. JSON mode guarantees valid JSON,
  not the three expected keys.
- `submit_decision`'s validator doesn't check that the workflow is in
  `awaiting-review`. A decision sent earlier is recorded and then discarded when
  the review loop resets it. The console's button gating currently compensates.
- `approved_by` is whoever was assigned last, not necessarily who approved.
- `verify=False` on the S3 client works around a TLS-inspecting proxy. Replace
  with a proper CA bundle before using this against anything real.

---

## License

Personal learning project. No license granted.
