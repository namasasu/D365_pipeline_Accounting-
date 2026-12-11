# Data Governance Framework - SolarAfrica D365 F&O Finance Platform

**Catalog:** `solarafrica_finance` · **Pipeline:** `d365_finance_etl` (SDP, DAB bundle `lakeflow_pipeline`) · **Status:** DRAFT for review · **Date:** 2026-12-04

---

## 1. Purpose & Scope

This framework defines how the D365 F&O finance data platform is governed: who can access what, how data quality is enforced and monitored, how metadata is catalogued, and how audit/compliance obligations are met.

**In scope** - all schemas in `solarafrica_finance`:

| Schema | Contents | Role |
| --- | --- | --- |
| `bronze_raw` | 11 materialized views (D365 BYOD extracts + `exchange_rate_api`) | Raw ingestion layer |
| `silver` | 13 materialized views (dims, facts, enriched/netted tables) | Conformed analytics layer |
| `gold` | 9 materialized views (KPIs, monthly statements, summaries) | Curated BI layer |
| `synthetic_data` | 10 managed tables | **Non-production test data source** (current source while BYOD credentials are pending) |
| `ml_features` | 4 managed tables (feature store + training dataset) | ML layer |
| `tatendanamasasu514` | Pipeline event log | System-generated |

**Also relevant:** the empty `silver_cleansed` and `gold_curated` schemas were dropped 2026-12-05 (verified empty first); `default` is kept for ad-hoc use.

## 2. Guiding Principles

1. **Least privilege** - access is granted per layer and per role, not per person; nobody but the pipeline touches Bronze writes.
2. **Single ownership** - every table has exactly one owning pipeline (the documented dev/prod constraint); governance never breaks this.
3. **Governance as code** - where possible, controls live in the DAB bundle (tags, expectations, grants) so they redeploy with the pipeline.
4. **Classify before real data arrives** - synthetic data today, but controls must be in place **before** BYOD production data lands.
5. **Quality shifts left** - data quality rules are enforced inside the pipeline (SDP expectations), not just checked after the fact.

## 3. Current State Assessment (verified 2026-12-04)

| Dimension | Finding | Gap |
| --- | --- | --- |
| Inventory | 81 objects across 6 data schemas; all owned by `tatendanamasasu514@gmail.com` | Single-person ownership; no service-principal ownership |
| Catalog tags | 6 catalog-level tags exist: `organization=SolarAfrica`, `project=d365-fo-solarafrica`, `owner_team=data_engineering`, `data_classification=financial_confidential`, `compliance=SOX_GDPR`, `sla_target=06_00_AM_daily` | Tags exist but are **not enforced** by any ABAC policy |
| Schema / table / column tags | None | No layer, PII, or cadence tagging at object level |
| Grants | No explicit grants anywhere (only default `information_schema` visibility) | No consumer access model defined yet |
| Row filters / column masks / ABAC | None | No protection if real customer PII lands |
| Table comments | Bronze/Silver/Gold MVs: 100% commented · `synthetic_data`: 0/10 | Synthetic layer undocumented |
| Column comments | **0 of 1,447 columns** commented (bronze 273, silver 557, gold 437, synthetic 95, ml 85) | Largest metadata gap |
| Pipeline data-quality expectations | ~18 datasets carried `@dp.expect` rules at survey time (survey grep for `dlt.*` undercounted - corrected 2026-12-04) | Gold layer and several bronze/silver datasets lacked rules; now closed - see §10 |
| Monitoring / alerts | 1 alert: FX-rate staleness on `bronze_raw.exchange_rate_api` (> 26h, daily 10:00 Harare) | No freshness/quality alerts for gold or key facts |
| Lineage & audit | Available via UC lineage and system tables but not yet used for review cadence | No audit routine defined |

## 4. Governance Operating Model (RACI)

| Activity | Data Owner (Tatenda) | Data Engineering | Finance Consumers |
| --- | --- | --- | --- |
| Catalog & schema ownership | **A/R** | C | I |
| Pipeline & code changes | A | **R** | I |
| Granting access | **A** | R | - |
| Data-quality rules | A | **R** | C |
| Metadata (comments, glossary) | **A** | R | C |
| Audit review | **A/R** | C | I |

*Sole-person team today; the model scales when more users join via groups, not individual grants.*

## 5. Pillar 1 - Access Control & Permissions

### Policy
- **Layered access model** (once real consumers exist, via groups - never individual users):
  - `finance_bi_consumers`: SELECT on `gold` only.
  - `finance_analysts`: SELECT on `gold` + `silver`.
  - `data_engineers`: SELECT on all layers + pipeline + event logs.
  - Bronze stays write-restricted to the pipeline service principal; read access only for engineers.
- **Use catalog/schema-level grants**, not table-level, so new tables inherit access automatically.

### Enforcement with ABAC (recommended)
- Promote the existing tag vocabulary into **governed tags** on tables (`data_classification`, `owner_team`, plus new `layer`, `contains_pii`, `refresh_cadence` - see §7), then attach **ABAC policies** on the catalog, e.g.:
  - `DENY SELECT ON TABLE solarafrica_finance.*.* WHERE data_classification = 'financial_confidential' TO finance_bi_consumers WHEN contains_pii = 'true'`
  - Grants driven by `layer` tags so access follows the data rather than object names.

### Row & column security
- **Before BYOD real data lands**: column masks on customer contact fields (e.g. in `silver.dim_customer` sourced from `bronze_raw.cust_table`) and any staff/vendor bank-account fields; row filters only if regional segregation is ever required.

### Ownership hardening
- Move table/pipeline ownership to a **service principal** (e.g. `sp-solarafrica-finance`) at prod cutover so daily runs don't depend on a personal account; keep the documented single-pipeline-ownership rule intact.

## 6. Pillar 2 - Data Quality

### In-pipeline rules (SDP expectations) - IMPLEMENTED 2026-12-04 (Phase 1)
The pipeline uses the `pyspark.pipelines` (`dp`) module - `@dp.expect` (advisory), with `@dp.expect_or_fail` / `@dp.expect_or_drop` on a few key constraints. All 33 datasets (bronze 11/11, silver 13/13, gold 9/9) now carry materialized expectations, verified via the `__mv__expectations` system column on each backing table. Design per layer:
- **Bronze**: non-null and uniqueness on primary keys (e.g. `INVOICEID`, `JOURNALNUMBER`, `ACCOUNTCURRENCY`); `_ingestion_timestamp` not null.
- **Silver**: referential integrity of facts → dims (no orphan FKs); `amount > 0` where applicable; valid `currency_code` values; `exchange_rate_source in (BASE, LiveAPI, D365, DEFAULT)`.
- **Gold**: KPI tables non-empty (row count > 0); no NULL in month/period keys.
- Use **expect-or-warn (advisory)** first, promote to quarantine/drop rules after a settling period - avoids breaking the daily refresh on bad synthetic rows.

### Monitors & alerts (extend the existing pattern) - IMPLEMENTED 2026-12-04
- Gold freshness: **implemented with adaptation** - gold tables carry no timestamp column, so the alert reads `silver.fact_general_ledger._ingestion_timestamp` (refreshed in the same pipeline update as gold) > 30h. See §10 item 5.
- Bronze completeness: **implemented with adaptation** - MV time travel is unsupported and MV backing-table version retention is ~24h (both verified), so a trailing 7-day average was infeasible; the alert uses static floors (`fact_general_ledger` < 1,509 rows, `fact_customer_invoices` < 250 rows = 50% of verified baselines). **Recalibrate when real BYOD data lands.** See §10 item 6.
- Pipeline failure notifications already wired to the daily-refresh job.

### Quality SLA per layer
| Layer | Freshness | Expectation failure policy | Action on breach |
| --- | --- | --- | --- |
| bronze_raw | ≤ 26h | warn | investigate same day |
| silver | ≤ 28h | warn → drop after settling | fix source or rule |
| gold | ≤ 30h | warn (drop for key-constraint violations) | alert + review |

### Post-pipeline DQ test model - IMPLEMENTED 2026-12-06

`docs/data-quality-test-model.md` implements this pillar's standards as an automated post-pipeline test suite: a separate job (triggered on successful completion of `d365_finance_daily_refresh`) that tests all 33 datasets against the agreed §6 standards - the SLAs above, PK/uniqueness constraints, fact→dim referential integrity, domain validity, row-count floors, and cross-layer gold↔silver reconciliation - records results and a quality score in governed tables (`solarafrica_finance.data_quality`), and fails the DQ run (alert + block) on any critical breach. Design approved 2026-12-06 (baseline-first rollout; HIGH→CRITICAL escalation after 3 consecutive failures).

**Live since 2026-12-06 (dev):** job `d365_finance_dq_tests` (id 387433232204021) runs 203 rules over the 33 datasets after every successful refresh; results in `solarafrica_finance.data_quality.{dq_test_results,dq_run_summary}` (tagged `layer=quality`). Baseline: 0 critical failures, score 99.4, PASSED. As-built deviations and BYOD recalibration list: see the test-model doc §12.

## 7. Pillar 3 - Metadata & Cataloging

### Tag taxonomy (governed tags at catalog level, applied to schemas/tables)
| Tag | Values | Applied to |
| --- | --- |
| `layer` | bronze / silver / gold / ml / synthetic / quality | all schemas + tables (`quality` = DQ test results, added 2026-12-06) |
| `source_system` | d365_fo / open_er_api / synthetic | bronze tables, ml |
| `contains_pii` | true / false | silver customer & contact tables, bronze cust_table |
| `data_classification` | financial_confidential / internal / public | all (inherit catalog default) |
| `refresh_cadence` | daily / on_demand / static | all tables |
| `owner_team` | data_engineering / finance | all |

Existing catalog tags (`organization`, `project`, `compliance`, `sla_target`) remain and anchor ABAC policies.

### Column & table documentation
- **Phase 1:** document all `silver` (557) and `gold` (437) columns - the business-facing layers - with business meaning, units, and currency semantics. Bronze D365-native columns can inherit D365 F&O field labels.
- **Phase 2:** document `bronze_raw` and `ml_features` columns; comment the 10 `synthetic_data` tables as “synthetic - non-production”.
- Schema comments: add missing descriptions for `silver`, `gold`, `synthetic_data`, `default` (bronze already documented).

### Business glossary
- Create glossary/knowledge pages for key business terms once curated definitions stabilize: *net revenue*, *AR aging bucket*, *project profitability*, *exchange_rate_source hierarchy (LiveAPI → D365 → DEFAULT)*, *netted journal entries*.

## 8. Pillar 4 - Audit & Compliance

### Audit routine (quarterly initially)
- Query `system.access.audit` (Unity Catalog actions) and `system.billing` usage for: who queried/changed what, failed access attempts, and unexpected principals touching `solarafrica_finance`.
- UC lineage (table + job/pipeline lineage system tables) review to confirm the only writers to bronze/silver/gold remain pipeline-associated.

### Retention & lifecycle
- Keep Delta time-travel/VACUUM defaults for bronze (recovery); record a decision on finance record retention (e.g. 7 years for GL/journal data) and enforce via retention clauses once real BYOD data lands.
- Lifecycle: empty `silver_cleansed` / `gold_curated` schemas dropped 2026-12-05; keep `default` for ad-hoc; `synthetic_data` retained explicitly as test fixture with `layer=synthetic` tagging.

### SOX / GDPR / POPIA readiness (pre-BYOD checklist)
1. Column masks on all customer PII fields - **before** first real load.
2. ABAC policy enforcing `data_classification` on denied principals.
3. Audit query pack saved as a query asset for repeatable quarterly review.
4. Provenance: `exchange_rate_source` + `exchange_rate_date` already record FX provenance (done); extend `_ingestion_timestamp`-based lineage documentation.

### POPIA compliance mapping (Protection of Personal Information Act 4 of 2013) - added 2026-12-11

POPIA governs the processing of personal information of natural persons by a responsible party (SolarAfrica). The D365 F&O finance platform receives and processes customer personal information from D365 BYOD (verified PII surface: customer name, city, country, account number, credit terms - see `pii-masks-abac-design.md`). The framework already implements most of what POPIA's eight conditions for lawful processing require; the mapping below records the control-to-condition alignment and the residual gaps. Legal interpretation and sign-off remain with the Data Owner and counsel.

#### Eight conditions for lawful processing (POPIA ss10-25)

| # | POPIA condition | Act section | Platform control | Status |
| --- | --- | --- | --- | --- |
| 1 | Accountability | s19 | Data Owner + RACI (§4); binding policy clauses (OWN domain); decisions recorded in repo docs/Git (OWN-4); quarterly audit review (AUD-1) | In place |
| 2 | Processing limitation (lawful, minimal) | ss10-12, s26 | Only finance-relevant D365 fields are ingested; no email/phone/bank columns land (verified PII surface); all known PII columns masked before real data (CLS-3); `contains_pii` governed tagging | In place for current surface; re-verify at BYOD |
| 3 | Purpose specification | s13 | Purpose documented in §1 (financial reporting and analytics); business glossary defines consumer-facing use (MET-3) | Purpose documented; retention limit pending (LIF-2) |
| 4 | Further processing limitation | s14 | Silver/gold derivations serve the same finance-analytics purpose; a new processing purpose requires a policy amendment (CHG-5) | In place |
| 5 | Information quality | s15 | 203-rule DQ suite over all 33 datasets; SDP expectations in-DDL; freshness SLAs and breach alerts; cross-layer reconciliation (DQ-1 to DQ-5) | Live; strongest mapping |
| 6 | Openness | ss17-18 | Platform-side transparency: full silver/gold column documentation and glossary. Data-subject notification at collection happens in D365, outside this platform | Partial; business responsibility |
| 7 | Security safeguards | s19 | Column masks 6/6 codified in SDP DDL; governed tags (`data_classification`, `contains_pii`); group-based grants model (ACC); audit query pack incl. denied/failed access; pipeline-only bronze writes verified via lineage (AUD-3) | Masks live; consumer grants blocked on SCIM groups (EX-02); SP ownership open (OWN-2) |
| 8 | Data subject participation | ss23-25 | Access and correction requests are served from D365 as system of record; platform lineage + audit trail evidence what was processed and by whom | Process to be documented with the D365 team |

#### Additional POPIA obligations

| Obligation | Act section | Platform position |
| --- | --- | --- |
| Breach notification | ss21-22 | Policy INC-5 (added 2026-12-11): confirmed compromise of personal information escalates to the Data Owner, who notifies the Information Regulator and affected data subjects as soon as reasonably possible; platform preserves audit evidence. Full runbook to be drafted at BYOD go-live |
| Destruction of records | s20 | LIF-2 retention decision (7-year finance retention) must state when customer PII is deleted or de-identified, reconciling POPIA deletion duties with SOX-aligned retention - open item with counsel |
| Register of processing activities + Information Officer | s55 | Business responsibility: SolarAfrica's Information Officer must register the D365 BYOD data flow; this framework and the policy are the evidence base |
| Cross-border transfers | s72 | Azure/Databricks processing region must be recorded; if personal information leaves South Africa, the s72 conditions (data-subject consent, contractual necessity, or adequate protection in the recipient country) must be assessed. Workspace region confirmation is open |
| Prior authorization | s57 | If BYOD lands unique identifiers (e.g. SA identity numbers) or special/children's personal information, prior authorization from the Information Regulator may be required; verify the column list in the first BYOD week (already on the DQ recalibration list) |

Enforcement context: POPIA offences carry fines up to R10 million and/or imprisonment (s85), and the Information Regulator may issue enforcement notices - non-compliance exposure is material.

#### Open POPIA items

1. Confirm the workspace/Azure hosting region and record it for the s72 cross-border assessment (data engineering).
2. Draft the breach-notification runbook with Information Regulator contact details (Data Owner, at BYOD go-live).
3. s55 register entry + Information Officer alignment (Data Owner).
4. Resolve the s20 deletion vs. SOX 7-year retention interplay (Data Owner + counsel).
5. ~~Update the catalog-level tag `compliance=SOX_GDPR` to include POPIA~~ - **done 2026-12-11** (user-approved): catalog tag is now `compliance=SOX_GDPR_POPIA`, verified via `information_schema.catalog_tags`.
6. Scan BYOD columns for unique identifiers / special personal information in the first week of real data (data engineering; part of DQ-5 recalibration).

## 9. Implementation Roadmap

| Phase | Actions | Effort | Depends on |
| --- | --- | --- | --- |
| **P1 - Foundations (now)** | Tag all schemas/tables with the taxonomy above; add silver+gold column comments; add advisory SDP expectations; gold-freshness + bronze-completeness alerts; comment synthetic_data tables | Days | Approval of this doc |
| **P2 - Pre-production hardening** | Column masks + ABAC policies; audit query pack; schema cleanup; glossary pages | Days | P1; before BYOD real data |
| **P3 - Prod cutover** | Service-principal ownership; grants via groups (finance consumers); retention policy; quarterly audit cadence starts | Days | Prod go-live decision |

All Phase-1 controls that live in code (expectations) go through the bundle + normal Git flow; tags/comments applied via UC SQL/API after review.

## 10. Approval Checklist

Tick what you approve for implementation (Phase 1 items unless noted):

- [x] 1. Tag schemas + tables with the 6-tag taxonomy (§7) - **done 2026-12-04**: all 6 schemas + 46/46 tables tagged (276 tag rows verified); `layer`, `source_system`, `refresh_cadence`, `data_classification`, `owner_team`, `contains_pii` (true on customer tables, `open_er_api` on the FX table).
- [x] 2. Column comments for `silver` and `gold` - **done 2026-12-04**: 100% coverage (silver 558/558, gold 445/445 incl. MV system columns), generated from a curated D365/finance dictionary; persisted across the pipeline refresh.
- [x] 3. Comment + tag `synthetic_data` tables as synthetic/non-production - **done**: 10/10 tables commented as SYNTHETIC/non-production and tagged `layer=synthetic`, `source_system=synthetic`, `data_classification=internal`, `refresh_cadence=on_demand`.
- [x] 4. Advisory SDP expectations on bronze/silver/gold (§6) - **done**: expectations materialized on **33/33 datasets** (bronze 11/11, silver 13/13, gold 9/9) verified via `__mv__expectations`; dry run 00678007 COMPLETED; update cf3c89fb COMPLETED. `gold/financial_kpis_monthly` rules added (period_key, fiscal period, revenue, assets present).
- [x] 5. Gold-freshness alert - **done**: alert "D365 pipeline stale - silver and gold refresh overdue" (id 3427004941264714). Design note: gold tables carry no timestamp column, so the alert reads `silver.fact_general_ledger._ingestion_timestamp` (refreshed in the same pipeline update as gold) > 30h. Daily 10:00 Africa/Harare, same warehouse and subscriber as the FX alert.
- [x] 6. Bronze row-count-drop alert - **done with adaptation**: alert "D365 row count drop - key silver facts" (id 3427004941264713) fires when `fact_general_ledger` < 1,509 or `fact_customer_invoices` < 250 (50% of verified baselines 3,018 / 500). MV time travel is unsupported and MV backing-table version retention is ~24h (both verified), so a trailing-7-day average was not implementable - **static floors** are used; recalibrate when real BYOD data lands.
- [x] 7. Missing schema comments - **done**: `silver`, `gold`, `synthetic_data` schemas commented (3/3 verified).
- [x] 8. (Phase 2) Column masks + ABAC policy design doc - **done 2026-12-05**: `docs/pii-masks-abac-design.md` (file id 1770996604566427). Verified PII surface (bronze `cust_table` + silver `dim_customer` only; no email/phone columns exist yet), mask function definitions, governed-tag promotion plan (ABAC needs governed tags - current taxonomy is free-form), MV-mask-support open item, and a 6-step approval-gated cutover runbook. **Applying the masks/ABAC remains gated on approval.**
- [x] 9. (Phase 2) Audit query pack - **done 2026-12-05**: two query assets validated live against `system.access.audit` - "SolAfrica Finance Quarterly Audit - Catalog Actions 90d" (id 1770996604566425) and "SolAfrica Finance Quarterly Audit - Denied or Failed Access 90d" (id 1770996604566426). Baseline: 242 catalog events / 90d, principals = owner + `System-User` + one service principal, 0 denied/failed events.
- [x] 10. (Phase 2) Drop empty schemas `silver_cleansed`, `gold_curated` - **done 2026-12-05** (user-approved): verified empty first (0 tables, 0 views, 0 volumes, 0 functions each), then dropped; `default` kept for ad-hoc use. Catalog now lists 8 schemas.

### Phase 1 implementation notes (2026-12-04)
- Tagging, synthetic-table comments, gold KPI expectations, schema comments, column comments, and both alerts were applied and verified via `information_schema` / alert API reads the same day.
- Expectations beyond §6's minimum were also present across bronze/silver from earlier work; the full pipeline now has advisory `@dp.expect` coverage on every dataset.
- The two new alerts share the FX alert's schedule (daily 10:00 Africa/Harare), warehouse (Serverless Starter), and email destination.

---

*Maintained alongside the pipeline in this repo. Update on material changes (BYOD go-live, new consumers, prod cutover).*
