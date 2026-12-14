# AI validation

This is the design of the `ai_validate` and `ai_triage` steps, built and verified on AWS in Phase 5 (results in [poc-plan.md](poc-plan.md)). The rule definitions they run are listed in [data-quality-rules.md](data-quality-rules.md#ai-rules). The code is in `sdk/src/obs_sdk/ai/`.

## What it does and doesn't do

- It checks **whole datasets**: overall data integrity, whether the transformation logic matches its business definition, trends against history, and distribution shifts. It never judges individual rows; row-level problems are the deterministic rules' job.
- **The model never sees raw rows.** Every input is an aggregate computed in Redshift (counts, totals, top values, percentiles) or metadata (SQL, business definitions, column docs). At 10 million rows per run, the inputs stay a few KB per check.
- **Code does the arithmetic; the model judges.** Differences, percent changes, z-scores and ratios are computed in SQL and Python. The model decides whether a difference is a problem and explains why, because LLMs are unreliable at arithmetic but good at reading context.
- **It advises by default.** AI rules default to `warn`. Each rule's severity can be raised to `error` once you trust it, and a FAIL verdict then blocks `publish`.

## Where it runs

```mermaid
flowchart LR
    T2["cleanse_conform"] --> T3A["dbt_build"] --> T3B["validate<br/>(deterministic)"] --> T4["ai_validate"] --> T5["publish"] --> T6["ai_triage<br/>(teardown)"]
```

- `ai_validate` runs after the deterministic checks and before `publish`. On-demand Bedrock calls take a few seconds each and run in parallel, so the step doesn't hold up publishing in any meaningful way, and an `error` rule can still stop bad gold data.
- `ai_triage` is an Airflow teardown task: it runs at the end of every run, including after a failure, and Airflow ignores its outcome when it decides whether the run succeeded or failed.

## The checks

| Rule type | Question | Inputs (all computed or read by the SDK) | Runs | Example it catches |
|---|---|---|---|---|
| `ai_logic_adherence` | Does the transformation logic match the business definition? | The SQL dbt ran for the model (from `run_results.json`, with the run's date replaced by `:order_date`); the `business_definition` of the model's step in the job inventory; the model's and its sources' column docs from the dbt YAML; the columns of the input and output tables | When the SQL, definition, docs, prompt or model changes. Otherwise the earlier answer is reused (`cached = true`) | `avg_order_value` divided by distinct customers while the definition says per order; AVG where the definition says SUM; a join that can duplicate orders |
| `ai_integrity_review` | Is every difference between layers accounted for? | Row counts and amount totals for each layer listed in the rule (staging, silver rows loaded by the run, silver rows the revenue is built from, gold_audit); the differences between consecutive layers, and what's left after subtracting the quarantined rows and amounts; quarantined rows by rule and by source attributes (country, channel) with each value's quarantine rate; the run's deterministic results | Every run | Rows or amounts lost between staging and silver with no quarantined rows to explain them; all quarantined rows from one country's feed, which points to an upstream problem |
| `ai_variance` | Is today's change against history a real problem? | Today's metrics from `gold_audit` and the same metrics for the last N published days in `gold` (`params.history_table`); median, mean, spread, percent change, z-score and same-weekday change, in total and per country; the weekday, weekend, month end and holidays (`params.holidays`) of today and the history dates | Every run, once there are at least 2 earlier days | Volume down 70% on a normal weekday; one country's revenue 100 times its usual value |
| `ai_distribution_drift` | Have values or distributions shifted in a way the rules don't cover? | For each categorical column, each value's share today and its median daily share over the last N days, the change in points, and new or vanished values; for numeric columns, p50, p90, p99 and the mean, overall and per country, today and as the median of the last N days' values, with the ratio. Medians of daily values keep one unusual earlier day (such as a day in the wrong unit) from moving the baseline | Every run, once there are at least 2 earlier days | Amounts 100 times higher for one country (cents instead of units) but still inside `value_range`; a new channel value |

With fewer than 2 earlier days, `ai_variance` and `ai_distribution_drift` record `PASS` with the message "Not evaluated" instead of calling the model.

**Failure triage.** `ai_triage` looks at the whole run: if any step failed or any rule didn't pass (including AI rules and quarantining row rules), it sends the model each step's status, attempts, counts and error, every rule result that didn't pass, the AI checks' summaries, the quarantined rows by country and channel, and the outcome of the pipeline's last 7 runs. The model returns a category (`source_data`, `schema_change`, `transformation_logic`, `infrastructure`, `configuration` or `unknown`), the likely cause, a summary for the dashboard, the facts it relied on and up to three suggested actions. The answer goes to `obs.run_triage`. Triage has no verdict and never changes the run's outcome. A clean run isn't triaged and makes no Bedrock call.

## How one check runs

```mermaid
sequenceDiagram
    participant Step as ai_validate (MWAA)
    participant RS as Redshift
    participant Stats as obs.dq_stats
    participant BR as Bedrock (Converse)
    participant S3 as S3 artifacts bucket

    Step->>RS: Compute the check's aggregates (SQL)
    alt ai_logic_adherence and an answer for the same input hash exists
        Step->>Stats: Read the earlier answer, record it again (cached = true)
    else
        Step->>BR: System prompt + FACTS + DATA + output schema
        BR-->>Step: Verdict, confidence, summary, findings (JSON)
        Step->>Step: Validate against the schema, keep only findings that cite real input keys
        Step->>S3: Save inputs, request and response (transcript)
        Step->>Stats: Record status, verdict, findings, model ID, prompt version, input hash
    end
    Note over Step: FAIL verdict + severity error: fail the step, publish doesn't run
```

The profile queries run one after another; the Bedrock calls run in parallel, up to 4 at a time.

## Model output

Every call uses Bedrock structured outputs (`outputConfig.textFormat` with a JSON schema), so the response must match this schema:

```json
{
  "type": "object",
  "additionalProperties": false,
  "required": ["verdict", "confidence", "summary", "findings"],
  "properties": {
    "verdict": {"type": "string", "enum": ["PASS", "WARN", "FAIL"]},
    "confidence": {"type": "number", "description": "0 to 1"},
    "summary": {"type": "string", "description": "At most two sentences"},
    "findings": {
      "type": "array",
      "items": {
        "type": "object",
        "additionalProperties": false,
        "required": ["issue", "evidence", "explanation", "suggested_action"],
        "properties": {
          "issue": {"type": "string"},
          "evidence": {"type": "array", "items": {"type": "string"}, "description": "Exact FACTS or DATA keys"},
          "explanation": {"type": "string"},
          "suggested_action": {"type": ["string", "null"]}
        }
      }
    }
  }
}
```

Structured outputs require `additionalProperties: false` on every object and don't support `minimum`, `maximum`, `maxLength` or `maxItems`, so the SDK enforces those limits after parsing: confidence is clamped to 0 to 1, the summary is cut to 500 characters, and only the first 10 findings are kept. The answer is also parsed and checked against the schema, because a reply cut off by the token limit isn't valid JSON.

**Verdict and status.** The verdict is stored in `ai_verdict`. The status follows the same convention as deterministic rules: `PASS` → `PASS`, `WARN` → `WARN`, and `FAIL` → `FAIL` for a rule with severity `error` or `WARN` for a rule with severity `warn`. A `FAIL` status blocks the step (see [data-quality-rules.md](data-quality-rules.md#what-happens-when-a-rule-fails)).

## Safeguards

| Risk | Safeguard |
|---|---|
| Made-up findings | Each finding must cite keys of the input facts. The SDK drops cited keys that don't exist and findings with no valid key left. A FAIL verdict with no remaining findings becomes WARN (`details.verdict_downgraded`) |
| Text in the data that reads like instructions (prompt injection) | Values from source data are used in fact keys only if they're simple words (letters, digits, `_`, `-`, up to 40 characters). Any other value gets a placeholder label, and the raw value, truncated, goes in a separate DATA section that the prompt says is data only. The model's output can only produce a result row; it can't trigger any other action |
| Sensitive data sent to the model | Only aggregates are sent, never rows. Only the columns listed in a rule are profiled |
| Unrepeatable results | Prompts are versioned in the repo (`sdk/src/obs_sdk/ai/prompts.py`). Each result records the model ID, prompt version and a SHA-256 hash of the inputs, and the transcript keeps the exact inputs |
| Bedrock errors, throttling, timeouts, invalid output | Adaptive retries (4 attempts), a 180-second read timeout (the first request with a new schema can take about 90 seconds while Bedrock compiles it), and at most 4 calls at a time. If a check still can't complete, it records `ERROR` and the step continues: AI rules fail open |
| Model changes | The model ID is configuration (`obs:bedrockModelId`) and part of the cache key, so changing it re-checks the logic with the new model. The current model doesn't accept `temperature`, so no sampling parameters are sent |

## Records

- **`obs.dq_stats`**: one row per check with the status, `ai_verdict`, `ai_confidence`, `ai_summary`, `ai_findings` (SUPER), `model_id`, `prompt_version`, `input_hash` and `cached`. `details` holds the facts (if under 20 KB), token usage, latency, dropped findings and the transcript's S3 URI.
- **`obs.dq_logs`**: an `ai_transcript` row per check with the S3 console link and URI of the transcript, plus the task's Airflow UI and CloudWatch log links. Transcripts are at `s3://<artifacts bucket>/ai-transcripts/<pipeline_id>/<run_id>/<step_id>/attempt=<n>/<rule_id>.json`; a failed call keeps a transcript with the error.
- **`obs.run_triage`**: one row per triaged run (see [er-diagram.md](er-diagram.md)), with its transcript at `.../ai_triage/attempt=<n>/triage.json`.

## Model, throughput and cost

- **Model.** Claude Sonnet 5.5 through the US cross-Region inference profile `us.anthropic.claude-sonnet-5-5`, called with the Converse API from the deployment region. For a region outside the US, use that geography's profile. The MWAA role may invoke only this profile and the foundation model behind it.
- **Volume.** Up to five calls per run: four checks, plus triage when something didn't pass. `ai_logic_adherence` calls the model only when its inputs change.
- **Why not batch inference.** A batch job needs at least 100 records, and its completion time varies (24-hour default timeout, up to 168 hours, with on-demand traffic taking priority). Five calls a run is well within on-demand quotas. Batch would only make sense if checks from many pipelines were pooled into one scheduled job.
- **Cost.** Tokens per call scale with the size of the summaries, not with the 10 million rows, so the cost per run stays flat as the data grows.

## Testing

- **Unit tests** (`sdk/tests/test_ai_validation.py`) run the profile SQL on DuckDB and use a stubbed Bedrock client: valid answers, invalid JSON, answers that don't match the schema, cut-off answers, Bedrock exceptions, findings that cite unknown keys, the logic cache, error-severity blocking and triage.
- **Pipeline tests** (`tests/test_orders_pipeline.py`) run `ai_validate` after a real cleanse and dbt build on DuckDB and check what is sent to the model.
- **On AWS**, scenarios 3 (triage), 5, 7, 8, 9, 10 and 11 in the plan run end to end with generated data.
