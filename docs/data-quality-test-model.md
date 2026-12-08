# Data Quality Test Model - SolarAfrica D365 F&O Finance Platform

**Catalog:** `solarafrica_finance` · **Pipeline:** `d365_finance_etl` (dev id `12733134-3928-4486-8db8-e5cf82aa7bc7`) · **Implements:** Data Governance Framework §6, Pillar 2 · **Status:** IMPLEMENTED (dev, live since 2026-12-06 - see §12) · **Date:** 2026-12-06

---

## 1. Purpose

The governance framework (§6) enforces data quality **inside** the pipeline through advisory SDP expectations on all 33 datasets, plus three standing SQL alerts (FX staleness, silver/gold freshness, row-count floors). Those controls are row-level and mostly **warn-only** - nothing today *verifies end-to-end, after each run, that the agreed standards actually hold*, and nothing scores the platform.

This model closes that gap. It is a **post-pipeline data quality test suite**:

1. Runs automatically **after every pipeline run** (triggered on completion of the daily refresh job).
2. Tests all 33 datasets (bronze 11, silver 13, gold 9) against the **agreed standards in framework §6** - freshness SLAs, key constraints, referential integrity, domain validity, row-count floors, and cross-layer reconciliation.
3. Records every result in governed UC tables and computes a per-dataset / per-layer / overall **quality score**.
4. **Alerts and blocks** on critical rule breaches: the DQ job run itself FAILS, notifications fire, and the latest run status in `dq_run_summary` marks the platform data untrusted.

### Approved design decisions (2026-12-06)

| Decision | Choice |
| --- | --- |
| Execution mechanism | **Separate job** triggered when the pipeline run completes |
| Coverage | **All 33 datasets** (bronze_raw, silver, gold) |
| On critical failure | **Alert + block**: job run fails, email notification sent, run status recorded as FAILED |

---

## 2. Trigger - how "run after the pipeline run" works

**Verified against the Jobs API 2.2 schema (2026-12-06):** this workspace has **no native "pipeline update completed" trigger**. Available trigger types: `job_completion`, `table_update`, `schedule`/`periodic`, `sql_condition`, `file_arrival`, `model`, `continuous`.

**Chosen mechanism - upstream job completion trigger (recommended):**

- New job `d365_finance_dq_tests` carries a `job_completion` trigger monitoring the existing **`d365_finance_daily_refresh`** job (the job that runs the pipeline as its task).
- Filter: `if_status: SUCCESS` - DQ tests only run when the pipeline update succeeded (a failed pipeline already fires its own failure notifications; re-testing failed data adds noise).
- Each new successful completion of the refresh job starts exactly one DQ run. Manual runs of the DQ job are always possible for ad-hoc validation.

**Known limitation & mitigation:** the trigger fires on the *refresh job's* completions, not on manual pipeline updates started from the pipeline editor. Mitigations:
- Manual DQ runs are one click (job UI / `Run now`) - recommended discipline after any manual pipeline update during development.
- Alternative considered and rejected: a `table_update` trigger on gold tables would fire on *any* write to those tables, decoupled from run boundaries; it risks double-firing and mid-update reads. The `job_completion` trigger is deterministic and matches "after the pipeline run" exactly.
- Phase 2 option: add a `sql_condition` scheduled trigger that runs DQ if `dq_run_summary` lags the freshest `_ingestion_timestamp` by more than 1 hour (catches untested manual updates).

---

## 3. Scope - the 33 datasets

| Layer | Datasets |
| --- | --- |
| `bronze_raw` (11) | `cust_invoice_jour`, `cust_table`, `dimension_attribute_value`, `exchange_rate`, `exchange_rate_api`, `general_journal_account_entry`, `general_journal_entry`, `ledger_journal_trans`, `main_account`, `proj_table`, `proj_trans_posting` |
| `silver` (13) | `dim_currency`, `dim_customer`, `dim_date`, `dim_dimension_attribute`, `dim_main_account`, `dim_project`, `fact_customer_invoices`, `fact_general_ledger`, `fact_ledger_journal`, `fact_project_transactions`, `gl_journal_entries_netted`, `project_costs_enriched`, `revenue_invoices_standardized` |
| `gold` (9) | `accounting_ratios_monthly`, `ar_aging_summary`, `balance_sheet_monthly`, `financial_kpis_monthly`, `income_statement_monthly`, `project_performance_monthly`, `project_profitability_summary`, `revenue_by_customer_monthly`, `trial_balance_monthly` |

`synthetic_data` and `ml_features` are **out of scope** (synthetic fixture / ML layer - framework treats them as non-production).

---

## 4. DQ dimensions and mapping to the agreed standards (framework §6)

| # | Dimension | Agreed standard (framework §6 source) | Enforced by |
| --- | --- | --- | --- |
| 1 | **Completeness** | Row-count floors: `fact_general_ledger` ≥ 1,509, `fact_customer_invoices` ≥ 250 (§6 monitors, 50% of verified baselines); gold KPI tables non-empty (row count > 0); non-null primary keys | Post-pipeline test |
| 2 | **Validity** | Domain values: `exchange_rate_source ∈ (BASE, LiveAPI, D365, DEFAULT)`; `currency_code` 3-char; valid `currency_type`, `decimal_places`; `exchange_rate_to_usd > 0` (§6 silver rules) | In-pipeline expectations **and** post-pipeline test |
| 3 | **Uniqueness** | Primary keys unique across bronze (`INVOICEID`, `JOURNALNUMBER`, `ACCOUNTCURRENCY`, …) and silver surrogate keys (§6 bronze rules) | In-pipeline expectations **and** post-pipeline test |
| 4 | **Referential integrity** | No orphan FKs: silver facts → dims (§6 silver rules) | Post-pipeline test |
| 5 | **Freshness** | Layer SLAs (§6 quality SLA table): bronze ≤ 26h, silver ≤ 28h, gold ≤ 30h (gold proxied via `silver.fact_general_ledger._ingestion_timestamp`, refreshed in the same update) | Post-pipeline test (per run, not just daily at 10:00 like the alerts) |
| 6 | **Consistency / reconciliation** | Implied by §6 curation intent: gold aggregates must reconcile to silver facts; FX provenance hierarchy (LiveAPI → D365 → DEFAULT) intact | Post-pipeline test (new - the strongest check layer) |

In-pipeline SDP expectations remain the **first line of defense** (framework principle 5: quality shifts left). This model is the **second line**: independent, aggregate, framework-mapped verification after every run - including checks expectations cannot express (counts, cross-table reconciliation, freshness deltas).

---

## 5. Rule catalog

Rules are declared as data (a versioned Python catalog in the bundle - see §7), each rule carrying: `rule_id`, `dataset`, `dimension`, `severity`, `check` (aggregate SQL expression), `threshold`, `framework_ref` (the §6 clause it implements). Full catalog below; (new) = rule is new (beyond anything already alerting/expected).

### 5.1 Bronze rules (applied per bronze dataset)

| Rule | Dimension | Severity | Check |
| --- | --- | --- | --- |
| `BR-PK-NULL` | Completeness | CRITICAL | Primary-key column(s) contain zero NULLs (e.g. `INVOICEID`, `JOURNALNUMBER`, `ACCOUNTCURRENCY` per table) |
| `BR-PK-DUP` | Uniqueness | CRITICAL | Zero duplicate primary keys (count − distinct count = 0) |
| `BR-INGEST-NULL` | Completeness | HIGH | `_ingestion_timestamp` has zero NULLs (§6 bronze rule) |
| `BR-FRESH` | Freshness | CRITICAL | `MAX(_ingestion_timestamp)` within **26h** of run time (§6 SLA) |
| `BR-ROW-NONZERO` (new) | Completeness | HIGH | Row count > 0 (dead extract detection) |
| `BR-FX-API-COVERAGE` (new) | Completeness | HIGH | `exchange_rate_api` ≥ 160 rows (LiveAPI snapshot coverage; baseline 166) |
| `BR-FX-POSITIVE` (new) | Validity | HIGH | `exchange_rate_api`: 100% of `EXCHANGERATE > 0` |

### 5.2 Silver rules (applied per silver dataset)

| Rule | Dimension | Severity | Check |
| --- | --- | --- | --- |
| `SV-PK-NULL` | Completeness | CRITICAL | Surrogate/primary key zero NULLs |
| `SV-PK-DUP` | Uniqueness | CRITICAL | Zero duplicate keys |
| `SV-FRESH` | Freshness | CRITICAL | `MAX(_ingestion_timestamp)` within **28h** (§6 SLA) |
| `SV-ORPHAN-CUR` | Referential | CRITICAL | Zero fact rows with `currency_code` not in `dim_currency` (§6 silver rule) |
| `SV-ORPHAN-CUST` | Referential | CRITICAL | `fact_customer_invoices` / `revenue_invoices_standardized`: zero customer keys not in `dim_customer` |
| `SV-ORPHAN-PROJ` | Referential | CRITICAL | `fact_project_transactions` / `project_costs_enriched`: zero project keys not in `dim_project` |
| `SV-ORPHAN-ACCT` | Referential | CRITICAL | `fact_general_ledger` / `fact_ledger_journal`: zero account keys not in `dim_main_account` |
| `SV-ORPHAN-DATE` | Referential | HIGH | Fact date keys exist in `dim_date` |
| `SV-AMT-POSITIVE` | Validity | HIGH | Transaction amounts > 0 where §6 applies (`amount > 0` rule class) |
| `SV-DOMAIN-CURSRC` | Validity | HIGH | `dim_currency.exchange_rate_source ∈ (BASE, LiveAPI, D365, DEFAULT)` (§6) - expect 100% conformance, ≥ 160 LiveAPI-sourced rows |
| `SV-DOMAIN-CUR` | Validity | HIGH | `dim_currency`: `currency_code` 3-char, `currency_type ∈ (Major, Regional)`, `decimal_places ∈ (0,2,3,4)`, `exchange_rate_to_usd > 0`, USD rate = 1.0 (§6) |
| `SV-ROW-FLOOR-GL` | Completeness | CRITICAL | `fact_general_ledger` ≥ 1,509 rows (§6 static floor) |
| `SV-ROW-FLOOR-INV` | Completeness | CRITICAL | `fact_customer_invoices` ≥ 250 rows (§6 static floor) |

### 5.3 Gold rules (applied per gold dataset)

| Rule | Dimension | Severity | Check |
| --- | --- | --- | --- |
| `GD-NONEMPTY` | Completeness | CRITICAL | Row count > 0 (§6 gold rule) |
| `GD-KEY-NULL` | Completeness | CRITICAL | Month/period keys zero NULLs (§6 gold rule) |
| `GD-FRESH` | Freshness | CRITICAL | Silver-proxy freshness within **30h** - gold refreshes in the same update as silver (§6 SLA) |
| `GD-RECON-IS-REV` (new) | Consistency | CRITICAL | `income_statement_monthly` total revenue = Σ\|`trial_balance_monthly.net_balance`\| of Revenue accounts per period within **0.5%** (as built: IS is derived from TB, not invoices - §12) |
| `GD-RECON-KPI-REV` (new) | Consistency | CRITICAL | `financial_kpis_monthly` revenue KPI consistent with `income_statement_monthly` within 0.5% |
| `GD-RECON-TB-BAL` (new) | Consistency | WARN as built (CRITICAL/0.01 at BYOD go-live) | `trial_balance_monthly`: per-period \|Σdebits − Σcredits\| ≤ **1%** of gross flow - synthetic GL is unbalanced by design (13.5% at baseline; §12) |
| `GD-RECON-CUST-REV` (new) | Consistency | HIGH | `revenue_by_customer_monthly` totals = income-statement revenue within 0.5% |
| `GD-RECON-AR` (new) | Consistency | HIGH | `ar_aging_summary` bucket totals reconcile to open AR in `fact_customer_invoices` within 1% |
| `GD-RATIO-BOUNDS` (new) | Validity | HIGH (+ separate WARN `RATIO-ASSETS-POSITIVE`) | `accounting_ratios_monthly`: YoY revenue growth in (−100, +10000)% - HIGH; `total_assets ≥ 0` recorded as WARN until BYOD (synthetic cumulative BS drives 5 periods negative; §12) |
| `GD-KPI-NONNEG` (new) | Validity | HIGH | KPI values where §6 requires presence (revenue, assets, period_key) are non-null and finite |

### 5.4 Severity model

| Severity | Weight | Meaning | On failure |
| --- | --- | --- | --- |
| CRITICAL | 3 | Violates an agreed §6 hard standard (SLA breach, broken key, orphan FK, empty gold table, reconciliation mismatch) | **Job run FAILS** (block) + email + recorded |
| HIGH | 2 | Strong signal of degradation (domain violation, floor breach risk, sanity bounds) | Recorded + scored; email summary includes it; repeated failure across 3 consecutive runs → escalates to CRITICAL (confirmed policy 2026-12-06) |
| WARN | 1 | Advisory only (e.g. minor coverage shortfall) | Recorded + scored only |

**Block semantics (agreed "alert + block"):** the DQ job runs *after* the pipeline, so it cannot prevent the pipeline from completing. "Block" means: (a) the DQ **job run terminates FAILED** - visible in Jobs UI and run history; (b) **email notification fires**; (c) `dq_run_summary.overall_status = FAILED` records that the latest pipeline output must not be trusted until investigated. When real consumers arrive (framework Phase 3), downstream access can gate on this table.

---

## 6. Scoring model

- **Dataset score** = 100 × Σ(weight of passed rules) / Σ(weight of all rules evaluated) for that dataset.
- **Layer score** = mean dataset score across the layer's datasets.
- **Overall pipeline score** = weighted mean of layer scores (bronze 20%, silver 40%, gold 40% - silver/gold weighted for business impact).
- **Target:** overall score ≥ 95 and zero critical failures = platform "trusted" for that run.
- Score is stored per run in `dq_run_summary`, giving a trend over time (per daily run) - the quality metric the framework currently lacks.

---

## 7. Architecture & components

```
d365_finance_daily_refresh (existing job, runs pipeline 12733134)
        │  run completes SUCCESS
        ▼  [job_completion trigger, if_status: SUCCESS]
d365_finance_dq_tests (NEW bundle job resource)
        │
        ▼  task: run_dq_tests (Python file on serverless compute)
   ┌────┴────────────────────────────────────────────┐
   │ 1. Load rule catalog (dq_rules.py, versioned     │
   │    in Git with the bundle)                       │
   │ 2. For each rule: run aggregate SQL check        │
   │    against the target dataset                    │
   │ 3. Write one row per rule to                      │
   │    solarafrica_finance.data_quality.dq_test_results│
   │ 4. Compute scores → dq_run_summary                │
   │ 5. If any CRITICAL failed → raise → run FAILS    │
   └────┬────────────────────────────────────────────┘
        ▼
  Email notification (on_failure → existing destination)
  dq_run_summary.overall_status = FAILED  ← "block" signal
```

### 7.1 Rule catalog - `src/lakeflow_pipeline_etl/data_quality/dq_rules.py`
Declarative: a list of rule dicts (id, dataset, dimension, severity, SQL check, threshold, framework_ref). Adding a rule = editing the catalog + redeploying the bundle (framework principle 3: governance as code). No changes to pipeline datasets - the DQ layer reads them as a consumer, preserving the **single-ownership rule** (framework principle 2).

### 7.2 Runner - `src/lakeflow_pipeline_etl/data_quality/dq_runner.py`
Pure-Spark runner (no pandas round trips): iterates the catalog, executes each check via `spark.sql`, collects the scalar result, and appends results idempotently (MERGE on run_id + rule_id, so retries never duplicate). At the end: computes scores, writes the summary row, and raises an exception if any CRITICAL rule failed (which fails the job run). Env-var switch `DQ_ENFORCE_BLOCKING` (default `true`) allows an observe-only calibration mode if ever needed.

### 7.3 Results storage - new schema `solarafrica_finance.data_quality`
Owned by the DQ job's run identity (not the pipeline) - consistent with single-ownership. Two Delta tables:

**`dq_test_results`** - one row per rule per run:
`run_id` (string, job run id) · `rule_id` · `dataset` · `layer` · `dimension` · `severity` · `status` (PASSED/FAILED/SKIPPED) · `actual_value` (string) · `threshold` (string) · `framework_ref` · `checked_at` (timestamp)

**`dq_run_summary`** - one row per run:
`run_id` · `run_started_at` · `triggered_by` (upstream refresh run id) · `rules_total` · `rules_passed` · `rules_failed` · `critical_failures` · `score_pct` · `layer_scores` (map) · `overall_status` (PASSED / FAILED / OBSERVED)

Schema and tables are created once (idempotent `CREATE SCHEMA/TABLE IF NOT EXISTS` in the runner); tagged with the framework taxonomy (`layer=quality`, `owner_team=data_engineering`, `data_classification=internal`, `refresh_cadence=daily`).

### 7.4 Job resource - `resources/d365_finance_dq_tests.job.yml`
- Task `run_dq_tests`: runs `dq_runner.py` on serverless compute (no cluster to manage).
- Trigger: `job_completion` on `${jobs.d365_finance_daily_refresh.id}`, `if_status: SUCCESS`.
- Notifications: on_failure → the existing email destination used by the refresh job; on_success → none (avoid daily noise; failures and the results tables carry the signal).
- Deployed through the **DAB bundle** (dev + prod targets), so the DQ model travels with the pipeline - same Git flow, same review.

---

## 8. Alerting & notification

| Event | Channel | Mechanism |
| --- | --- | --- |
| Any CRITICAL rule failure (block) | Email, immediate | Job `on_failure` notification - fires at run time, not next morning |
| Critical pass/fail detail | Job run output + results tables | `dq_test_results` rows carry the exact rule, value, and threshold |
| Quality degradation trend | Optional follow-up SQL alert (Phase 2) | Daily alert on `dq_run_summary` when `score_pct < 90` or `overall_status = FAILED` - reuses the existing alert pattern (warehouse, schedule, destination) |

The three existing §6 alerts (FX staleness, refresh staleness, row-count floors) **remain in place** - they act as a safety net if the DQ job itself ever fails to trigger. Overlap is deliberate: independent signals.

---

## 9. Calibration & rollout
1. **Baseline run (manual):** deploy, run the DQ job once against current data. Expect most rules green (expectations already pass; verified baselines 3,018 GL rows / 500 invoices / 166 currencies).
2. **Tune reconciliation thresholds:** confirm the 0.5% / 1% / 0.01 tolerances hold on real data; adjust in the rule catalog if synthetic data legitimately drifts.
3. **Enable blocking:** `DQ_ENFORCE_BLOCKING=true` is the default. Rollout is **baseline-first** (confirmed 2026-12-06): the manual baseline run in step 1 verifies there are no false-positive criticals, and blocking is then active from the first triggered run. If a critical rule proves unstable, demote it to HIGH in the catalog rather than disabling blocking globally.
4. **Recalibrate at BYOD go-live:** all static floors and coverage counts (§6 item 6 caveat) must be recalibrated when real D365 data lands.
5. **Trend review:** layer scores per run give the framework's quarterly audit a data-quality trajectory to cite.

---

## 10. Implementation checklist (after approval)

- [x] 1. Create `src/lakeflow_pipeline_etl/data_quality/dq_rules.py` - full rule catalog (§5) as versioned data
- [x] 2. Create `src/lakeflow_pipeline_etl/data_quality/dq_runner.py` - runner, results writers, scoring, blocking raise
- [x] 3. Add `resources/d365_finance_dq_tests.job.yml` with the `job_completion` trigger and notifications
- [x] 4. `bundle validate --strict -t dev` → deploy dev (job id `387433232204021`, trigger UNPAUSED)
- [x] 5. Manual baseline DQ run → verify `dq_test_results` / `dq_run_summary` populated, scores sane, no false-positive criticals (baseline `dq_20261206_193242`: 203 rules, 0 critical, score 99.4, PASSED)
- [x] 6. Verify trigger: both jobs' trigger states verified UNPAUSED via Jobs API; job-path run `dq_20261206_193915` terminated SUCCESS - first automatic fire expected at the next daily refresh completion
- [x] 7. Tag the new schema/tables per the framework taxonomy; column comments included in table DDL (`layer` governed tag extended with `quality`)
- [x] 8. Reference this model from the governance framework doc §6 - done 2026-12-06 (§6 subsection "Post-pipeline DQ test model")
- [ ] 9. (Phase 2) Score-drop SQL alert on `dq_run_summary`; (Phase 2) `sql_condition` catch-up trigger for untested manual updates

---

## 11. Open items - status
- Silver orphan-FK rule list (`SV-ORPHAN-*`) - **resolved 2026-12-06**: FK columns confirmed against `information_schema` per fact (incl. the per-table currency column name variants); all orphan rules live and passing.
- Gold reconciliation rules (`GD-RECON-*`) - **resolved 2026-12-06**: column-level math confirmed against gold source code; two rules rebuilt accordingly (IS↔TB; TB relative tolerance) - see §12.
- HIGH → CRITICAL auto-escalation after 3 consecutive failures (§5.4) - confirmed as policy 2026-12-06; implemented as per-rule consecutive-failure streaks read from `dq_test_results` history.

---

## 12. Implementation record (2026-12-06)

**Deployed (dev):** job `d365_finance_dq_tests` id **387433232204021** (bundle `lakeflow_pipeline`), `job_completion` trigger on refresh job `229218401349277` (`if_status: SUCCESS`, both triggers UNPAUSED - verified via Jobs API). Catalog + runner: `src/lakeflow_pipeline_etl/data_quality/{dq_rules.py,dq_runner.py}` - outside the pipeline's `transformations/**` glob, so the pipeline never picks them up as source. **203 rules** across 33 datasets.

**Baseline verified:** `dq_20261206_193242` - 203 rules, 200 passed, 0 critical, score 99.4 (bronze 100 / silver 100 / gold 98.5), status PASSED; deployed-path run `dq_20261206_193915` identical, job run TERMINATED SUCCESS. First baseline attempt (`dq_20261206_192832`) caught one false-positive critical (placeholder table, below) - kept in history as escalation-tracking seed.

**As-built deviations from §5 (all evidence-verified against live schemas/data):**

1. **Bronze PK = `RECID`** (D365 surrogate, LONG) on all 10 D365 bronze tables; `exchange_rate_api` PK = `FROMCURRENCYCODE`. (§5.1 listed business keys - RECID is the actual unique record id.)
2. **`GD-RECON-IS-REV` rebuilt as IS↔TB**: `income_statement_monthly` is built *from* `gold.trial_balance_monthly` (Σ\|net_balance\| of Revenue accounts), not from invoices - the original IS↔invoice comparison would false-positive by construction.
3. **`GD-RECON-TB-BAL` → WARN + 1% relative tolerance**: synthetic GL is unbalanced by design (13.5% at baseline). Restore CRITICAL/0.01 at BYOD go-live.
4. **`GD-RATIO-BOUNDS` split**: YoY growth bounds (HIGH, passing); `total_assets ≥ 0` as WARN `RATIO-ASSETS-POSITIVE` (5 synthetic periods have negative cumulative BS assets).
5. **`gl_journal_entries_netted` is a placeholder** (silver source returns an empty DataFrame by design until BYOD line-level journal detail): its ROW-COUNT/FRESH rules are marked SKIPPED (excluded from scoring); FK/domain rules stay armed and engage on the first real rows.
6. **Currency FK column name varies per fact**: `currency` (fact_customer_invoices), `currency_code` (fact_general_ledger, fact_ledger_journal), `transaction_currency` (fact_project_transactions), `invoice_currency` (revenue_invoices_standardized), `currency_id` (project_costs_enriched).
7. **Freshness scope**: `dim_currency` and `dim_date` have no `_ingestion_timestamp` - freshness SKIPPED for those two dims (all other 23 bronze/silver tables measured on their own timestamp; gold via the `fact_general_ledger` proxy, SLA 30h).
8. **`GD-RECON-AR` / `GD-RECON-CUST-REV` tightened to 0.5%** and reconcile against `silver.fact_customer_invoices.invoice_amount` (local currency) - the exact source both gold tables aggregate.
9. **`dq_run_summary` columns**: `triggered_by` dropped (not available from a Python task); `rules_skipped`, `escalated_to_critical`, `enforce_blocking` added.
10. **Governed tags**: `layer` tag allowed values extended with `quality` (now bronze/silver/gold/synthetic/ml/quality); schema + both tables tagged `owner_team=data_engineering`, `data_classification=internal`, `refresh_cadence=daily`, `layer=quality` (verified via `information_schema.schema_tags`/`table_tags`).
11. **Job task mechanics**: DAB uses `spark_python_task` (`python_file_task` is not yet bundle-supported); the serverless exec wrapper does not define `__file__`, so the runner bootstraps `sys.path` from the module frame's `co_filename`.
12. **Escalation** reads per-rule streaks from `dq_test_results` history: a HIGH rule failing 3 consecutive runs (incl. current) blocks as if CRITICAL. WARN rules never escalate.

**Recalibrate at BYOD go-live** (§9): all static floors, the TB balance rule (→ CRITICAL/0.01), the asset-positivity rule (→ HIGH), and the IS↔TB/AR/CUST-REV tolerances.

---

*Companion to `docs/data-governance-framework.md` (§6). Update on material changes (BYOD go-live, new datasets, prod cutover).*
