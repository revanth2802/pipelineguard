# PipelineGuard

**AI Data Reliability Control Plane**

PipelineGuard detects silent data pipeline failures, safely repairs fixable
records, quarantines unsafe data, maps downstream impact, and creates engineering
fixes before corrupted data reaches production systems.

## Demo Flow

1. Use the 5,000-record checkout release regression in `data/demo`, or upload
   a real JSON, NDJSON, CSV, or Stripe event export.
2. PipelineGuard retains the original payload in ClickHouse and maps it to the
   canonical payments contract.
3. Scan the batch. For the rehearsal incident, PipelineGuard finds:
   - `payment_provider_id` missing in 24.1% of records
   - `amount` emitted as a string in 34% of records
   - lowercase currency values in 16% of records
   - identical duplicate events in 6.4% of records
4. Review the grounded impact analysis and classified repair plan.
5. Apply guarded repairs:
   - cast numeric string amounts
   - normalize three-letter currencies
   - remove proven identical duplicate events
   - quarantine records with missing identifiers
6. PipelineGuard rescans the released batch and proves the contract passes.
7. PipelineGuard creates the upstream engineering issue through Composio.

The final control-plane result is:

- Auto-repaired 1,128 records
- Quarantined 482 unsafe records
- Blocked the bad source batch from downstream sync
- Created or generated a GitHub issue for the upstream producer
- Generated an executable validation patch

The local demo works without credentials. Connected integrations replace the
fallbacks automatically when their environment variables are present.

### Showcase dataset

The strongest presentation path is **Pipelines → Ingest batch → Demo incident
generator → Create showcase incident**. The same deterministic dataset is
available for direct upload:

- `data/demo/checkout_release_regression.jsonl`
- `data/demo/checkout_release_regression.csv`
- `data/demo/checkout_release_regression_manifest.json`

It models a checkout-service release that caused amount type drift, lowercase
currencies, missing provider and customer identifiers, and replayed events.
The manifest contains the exact expected scan and repair outcomes.

## Sponsor Stack

| Tool | Real responsibility |
| --- | --- |
| Airbyte | Triggers source-to-destination ingestion before a scan |
| ClickHouse | Stores batches and scan reports for quality analytics |
| Langfuse | Traces the deterministic scan and AI investigation |
| Composio | Executes the authenticated GitHub issue action |
| Render | Runs separate Streamlit UI, FastAPI, worker, and cron services |
| Streamlit | Native interactive control-plane dashboard |

## Run Locally

Python 3.12 is recommended.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
uvicorn app.main:app --reload
```

In a second terminal:

```bash
source .venv/bin/activate
streamlit run streamlit_app.py
```

Open `http://localhost:8501`. API documentation is at
`http://localhost:8000/docs`.

## Connect Sponsor Credentials

Set only the services available to your team in `.env`.

```dotenv
CLICKHOUSE_HOST=your-host.clickhouse.cloud
CLICKHOUSE_USER=default
CLICKHOUSE_PASSWORD=...

LANGFUSE_PUBLIC_KEY=pk-lf-...
LANGFUSE_SECRET_KEY=sk-lf-...

COMPOSIO_API_KEY=...
COMPOSIO_USER_ID=pipelineguard-demo
GITHUB_OWNER=your-org
GITHUB_REPO=your-repo

AIRBYTE_API_TOKEN=...
AIRBYTE_CONNECTION_ID=...

ANTHROPIC_API_KEY=sk-ant-...
ANTHROPIC_MODEL=claude-sonnet-4-6
```

| Service | What to obtain | Required variables |
| --- | --- | --- |
| ClickHouse Cloud | Host, database user, password | `CLICKHOUSE_HOST`, `CLICKHOUSE_USER`, `CLICKHOUSE_PASSWORD` |
| Airbyte Cloud | API token and connection id | `AIRBYTE_API_TOKEN`, `AIRBYTE_CONNECTION_ID` |
| Langfuse Cloud | Project public and secret keys | `LANGFUSE_PUBLIC_KEY`, `LANGFUSE_SECRET_KEY` |
| Composio | Project API key plus connected GitHub account | `COMPOSIO_API_KEY`, `COMPOSIO_USER_ID` |
| GitHub | Repository selected during Composio OAuth | `GITHUB_OWNER`, `GITHUB_REPO` |
| Anthropic | Claude API key for impact and repair classification | `ANTHROPIC_API_KEY` |
| OpenAI | Optional fallback model provider | `OPENAI_API_KEY` |
| Render | Render account; secrets are entered in the service settings | All runtime variables above |

For Composio, connect the GitHub account for the same entity id used by
`COMPOSIO_USER_ID`. Give it issue write access to `GITHUB_OWNER/GITHUB_REPO`.

For Airbyte, configure the connection to sync the checkout event source into
your ClickHouse destination. The demo endpoint triggers that connection, then
uses the seeded batch immediately so presentation timing stays deterministic.

## API

| Method | Endpoint | Purpose |
| --- | --- | --- |
| `GET` | `/health` | Service and storage health |
| `POST` | `/api/seed/good` | Ingest a valid 2,000-record batch |
| `POST` | `/api/seed/bad` | Ingest a drifted 2,000-record batch |
| `POST` | `/api/ingest` | Ingest real generic or Stripe event records |
| `POST` | `/api/webhooks/stripe` | Receive a live Stripe event payload |
| `POST` | `/api/scan` | Run rules and impact analysis |
| `POST` | `/api/repair` | Execute safe repairs, quarantine, and rescan |
| `GET` | `/api/reports/latest` | Return the latest report |
| `POST` | `/api/create-issue` | Create or preview the GitHub issue |

## Contract Checks

The facts do not come from the model:

- `payment_provider_id` and `customer_id` must be present.
- `amount` must be numeric.
- `currency` must match `^[A-Z]{3}$`.
- `timestamp` must be valid ISO-8601.
- duplicate event rate must remain at or below 1%.

### Real input shapes

Generic JSON/CSV records can use:

```json
{
  "event_id": "payment_123",
  "event_name": "payment.completed",
  "customer_id": "cus_123",
  "payment_provider_id": "pi_123",
  "amount": 4200,
  "currency": "USD",
  "timestamp": "2026-06-12T12:00:00Z"
}
```

Common aliases such as `id`, `type`, `customer`, `payment_intent`, `created`,
and `created_at` are accepted. Stripe Events API payloads are detected from
their `data.object` shape. The complete original record is retained as
`raw_payload` for auditability.

If AI analysis fails, PipelineGuard returns a deterministic impact report, so
the demo never loses its core result.

## Repair Safety Model

The LLM never receives permission to mutate arbitrary production data. The
scanner supplies structured evidence and the agent classifies the response.
Before execution, each action must pass a hard policy:

- Numeric string casts run only when every failing value is an integer literal.
- Currency normalization runs only for three-letter alphabetic codes.
- Dedupe runs only when repeated event ids have identical complete payloads.
- Missing customer or payment provider identifiers are never inferred.
- Every released batch is rescanned before it can be marked repaired.

The repair endpoint writes separate released and quarantine batches. This makes
the action auditable and prevents unsafe records from silently disappearing.

## Test

```bash
pytest
```

## Deploy to Render

Push the repository and create a Blueprint from `render.yaml`. The Blueprint
creates four operational services:

- `pipelineguard-ui`: public Streamlit control-plane dashboard.
- `pipelineguard-api`: FastAPI job API and Stripe webhook.
- `pipelineguard-worker`: claims queued scan, repair, and GitHub jobs from
  ClickHouse so long-running Claude work never blocks the web process.
- `pipelineguard-scheduled-scan`: enqueues a scan of the latest batch every
  30 minutes.

The API and worker share job state through ClickHouse. The Streamlit dashboard's
**Render jobs** view shows queued, running, completed, and failed jobs with their
full result payloads. Add sponsor credentials to the Blueprint environment
group when Render prompts for secret values.
