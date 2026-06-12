# PipelineGuard OpenUI Prompt

Use this prompt in W&B OpenUI to iterate the PipelineGuard dashboard:

```text
Build a dark, production-grade infrastructure control-plane dashboard named
"PipelineGuard — AI Data Reliability Control Plane".

The primary workflow is:
1. Inject a broken payments data batch.
2. Run deterministic contract and anomaly checks.
3. Show an AI-classified repair plan.
4. Apply only policy-gated safe repairs.
5. Quarantine unsafe records and block the source batch from downstream sync.
6. Verify the repaired output with a second contract scan.
7. Create a GitHub issue for the upstream producer.

The main outcome panel must emphasize:
- Auto-repaired 1,128 records
- Quarantined 482 unsafe records
- Blocked bad batch from downstream sync
- Created GitHub issue for upstream producer
- Generated validation patch

Include:
- contract verdict and risk
- deterministic issue evidence
- safe-auto-fix, quarantine, upstream-fix, and human-review badges
- downstream billing and analytics impact
- generated Python validation patch
- before/after repair metrics
- integration status for Airbyte, ClickHouse, Langfuse, Composio, Render,
  and OpenUI

Use a near-black green-tinted background, mint reliability accents, red failure
states, amber quarantine states, compact monospace metadata, subtle borders,
and responsive cards. Avoid generic marketing gradients and oversized empty
sections. Output plain HTML, CSS, and JavaScript.
```

OpenUI is a design-time tool. Run it separately, provide a supported model key,
and use its generated output to iterate files in `app/static/`. It is not needed
by the deployed FastAPI service.
