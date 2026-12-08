# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# DBTITLE 1,Executive Summary
# MAGIC %md
# MAGIC # D365 F&O → Databricks Finance Data Platform
# MAGIC ## Problem Statement & Project Purpose
# MAGIC
# MAGIC > **Status:** Operational on synthetic data. Full chain (unit tests → pipeline refresh → data quality) verified green on 2026-12-07. BYOD production ingestion is the next milestone.
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## Executive Summary
# MAGIC
# MAGIC The organization runs its finance operations in **Microsoft Dynamics 365 Finance & Operations (D365 F&O)**, but the financial data trapped inside that operational system cannot serve the business: extracting it into spreadsheets is manual, slow, unvalidated, and unauditable. This project delivers a **production-grade, fully automated data platform on Databricks** that moves D365 F&O finance data (general ledger, customer invoices, projects, and supporting master data) into a governed Unity Catalog lakehouse, models it into business-ready KPIs, and guarantees its quality — every run, before anyone consumes it.
# MAGIC
# MAGIC The core business commitment: **daily financial actuals, trustworthy and reportable, available to the executive team every morning.** The platform is built end-to-end (33 datasets across bronze/silver/gold, a 17-test CI gate, a 203-rule data-quality suite, and a fully automated orchestration chain) and currently runs on a ~715k-row synthetic replica of the D365 source while production BYOD credentials are being provisioned.

# COMMAND ----------

# DBTITLE 1,Problem Statement
# MAGIC %md
# MAGIC ## 1. Problem Statement
# MAGIC
# MAGIC ### 1.1 The business problem
# MAGIC
# MAGIC Financial truth lives inside an ERP that the business cannot query:
# MAGIC
# MAGIC * **No single source of truth for reporting.** GL journals, customer invoices, project postings, and exchange rates sit in separate D365 entities. Every report is hand-assembled, so two reports rarely agree.
# MAGIC * **Manual extraction is slow and error-prone.** Finance staff export CSVs and stitch them together in Excel. Each report cycle takes hours, is not reproducible, and carries silent transformation errors (wrong FX rate, double-counted reversals, dropped rows).
# MAGIC * **No timeliness guarantee.** Executive briefings need yesterday's actuals; manual processes cannot guarantee a morning cutoff.
# MAGIC * **No data-quality contract.** Nothing validates that journals balance, invoices reference real customers, or FX rates are current — errors surface downstream, in front of decision makers.
# MAGIC * **No auditability or governance.** SOX-relevant financial data flows through personal spreadsheets with no lineage, no access control, and no retention policy.
# MAGIC
# MAGIC ### 1.2 The data problem
# MAGIC
# MAGIC D365 F&O finance data is genuinely hard, independent of the tooling:
# MAGIC
# MAGIC * **Multi-currency:** transactions in ZAR, USD, EUR, GBP — every reported figure depends on picking the *right* exchange rate for the right date; a stale or missing rate silently corrupts every KPI.
# MAGIC * **Reversals and duplicates:** GL entries can be reversed and re-posted; naive aggregation double-counts.
# MAGIC * **Referential integrity gaps:** the ERP permits invoices to outlive customers and postings to orphaned projects; analytics must catch these, not inherit them.
# MAGIC * **Ledger balance invariants:** debits must equal credits per journal — a broken load must never be reported as fact.
# MAGIC * **Freshness decay:** exchange rates age daily; reporting on stale rates is reporting fiction.
# MAGIC
# MAGIC ### 1.3 Why existing approaches fail
# MAGIC
# MAGIC * **Direct ERP reporting** stresses the transactional system and cannot handle history or complex modeling.
# MAGIC * **Spreadsheet pipelines** have no tests, no lineage, no scheduling, and no quality gates.
# MAGIC * **A copy-only warehouse** (dump tables, query raw) reproduces the integrity problems above — garbage in, garbage reported.

# COMMAND ----------

# DBTITLE 1,Purpose & Objectives
# MAGIC %md
# MAGIC ## 2. Purpose of the Project
# MAGIC
# MAGIC **Purpose statement:** provide the business with a governed, automated, quality-guaranteed daily flow of D365 F&O financial data — from raw ERP extracts to executive-ready KPIs — such that any number a leader sees can be trusted, traced, and reproduced.
# MAGIC
# MAGIC ### Objectives
# MAGIC
# MAGIC | # | Objective | How it is met |
# MAGIC |---|-----------|---------------|
# MAGIC | 1 | **One governed source of truth** | Medallion model in Unity Catalog (`solarafrica_finance`): 11 bronze ingestion tables → 13 silver conformed models → 9 gold KPI models, with full lineage |
# MAGIC | 2 | **Morning-report SLA** | Scheduled job chain refreshes daily; freshness SLAs enforced per layer (26h bronze / 28h silver / 30h gold) |
# MAGIC | 3 | **Quality-guaranteed data** | 203-rule declarative DQ suite over all 33 datasets; CRITICAL failure blocks and alerts; weighted score target ≥ 95% |
# MAGIC | 4 | **Code that cannot silently break the data** | 17 pytest unit tests run as a **gate before every refresh** — a failing test stops the pipeline before it touches a single table |
# MAGIC | 5 | **Full automation, correct order** | One job chains tests → pipeline refresh → DQ analysis, with failure propagation and email alerting |
# MAGIC | 6 | **Auditability & governance** | Unity Catalog, catalog-level governance tags (SOX/GDPR classification), git-versioned code, declarative DQ results history |
# MAGIC | 7 | **Reproducible deploys** | Declarative Automation Bundle (dev + prod targets) — infrastructure and code in Git |
# MAGIC | 8 | **Production-realistic testing without production risk** | ~715k-row synthetic D365 replica (plus a deliberately corrupted "messy" set for stress-testing) until BYOD credentials exist |

# COMMAND ----------

# DBTITLE 1,Business Requirements
# MAGIC %md
# MAGIC ## 3. Business Requirements
# MAGIC
# MAGIC ### 3.1 Consumers & use cases
# MAGIC
# MAGIC * **Executive team** — morning briefings on financial performance (revenue, margin, liquidity, AR health).
# MAGIC * **Finance / CFO organization** — trial balance, monthly close analytics, audit trail, SOX/GDPR-compliant handling (`financial_confidential` catalog classification).
# MAGIC * **Project & operations leaders** — project profitability, cost breakdowns by category, WIP and billing health.
# MAGIC * **Credit control** — accounts-receivable aging and overdue exposure by customer.
# MAGIC
# MAGIC ### 3.2 Service levels
# MAGIC
# MAGIC * Daily financial actuals reportable by **06:00** — the reason the catalog is tagged `sla_target = 06_00_AM_daily`.
# MAGIC * Layer freshness SLAs: bronze 26h / silver 28h / gold 30h, measured from source ingestion timestamps.
# MAGIC * Any CRITICAL data-quality failure must alert the owner (email) and mark that refresh untrusted.
# MAGIC
# MAGIC ### 3.3 KPIs the gold layer must answer
# MAGIC
# MAGIC * Monthly financial KPIs (revenue, expenses, margins, liquidity & leverage ratios, month-over-month movement).
# MAGIC * AR aging: current / 0-30 / 31-60 / 61-90 / 90+ buckets per customer.
# MAGIC * Trial balance by account and month (debits = credits, net zero).
# MAGIC * Project performance: revenue vs cost vs margin by project and month.

# COMMAND ----------

# DBTITLE 1,Solution Architecture
# MAGIC %md
# MAGIC ## 4. Solution Architecture (as built)
# MAGIC
# MAGIC ### 4.1 Platform
# MAGIC
# MAGIC * **Databricks Lakehouse**, Unity Catalog–governed, serverless compute, Spark Declarative Pipelines for all transformations.
# MAGIC * **Declarative Automation Bundle** (`lakeflow_pipeline/`) with dev + prod targets; the pipeline is source-linked in dev so code edits are picked up live.
# MAGIC
# MAGIC ### 4.2 The orchestration chain — the heart of the design
# MAGIC
# MAGIC Every scheduled run of `d365_finance_daily_refresh` executes three stages strictly in order:
# MAGIC
# MAGIC ```
# MAGIC run_tests (17 pytest, test-only pipeline update, isolated schema, zero data risk)
# MAGIC      │  any test fails → chain stops, owner emailed, tables untouched
# MAGIC      ▼
# MAGIC refresh_pipeline (full bronze → silver → gold refresh of d365_finance_etl)
# MAGIC      │  refresh fails → chain stops, owner emailed
# MAGIC      ▼
# MAGIC Finance_dq (203-rule DQ suite over the refreshed data → dq_test_results / dq_run_summary)
# MAGIC      │  CRITICAL rule fails → DQ run FAILED, owner emailed
# MAGIC      ▼
# MAGIC Data ready for reporting
# MAGIC ```
# MAGIC
# MAGIC **Tests run first, by design:** broken code is caught *before* it can refresh — the pipeline never writes untested logic into the warehouse. DQ runs last because it judges the *data* the refresh produced.
# MAGIC
# MAGIC ### 4.3 Data flow
# MAGIC
# MAGIC * **Sources:** D365 F&O via **BYOD** (production; disabled until the Azure Key Vault credential scope exists) / **synthetic replica** (today) + **LiveAPI exchange rates** (daily FX, which take precedence over D365's own rates).
# MAGIC * **bronze_raw (11 tables):** raw, append-only ingestion of CustTable, ProjTable, MainAccount, GeneralJournalEntry, GeneralJournalAccountEntry, CustInvoiceJour, CustInvoiceTrans, ProjTransPosting, DimensionAttributeValue, exchange_rate_api — plus `_config.py` as the single switch between synthetic and BYOD sources.
# MAGIC * **silver (13 models):** deduplicated, FK-validated, reversal-netted, currency-converted conformed models (`fact_general_ledger`, `fact_customer_invoices`, `fact_project_transactions`, `dim_customer`, `dim_currency`, `dim_date`, …).
# MAGIC * **gold (9 models):** `financial_kpis_monthly`, `ar_aging_summary`, `trial_balance_monthly`, `project_performance_monthly`, `accounting_ratios_monthly`, …

# COMMAND ----------

# DBTITLE 1,Quality & Governance
# MAGIC %md
# MAGIC ## 5. Quality, Testing & Governance Guarantees
# MAGIC
# MAGIC ### 5.1 Unit-test gate (CI for data code)
# MAGIC * 17 pytest tests across 5 suites (currency conversion, dim_currency, dim_date, expectations, KPIs) run via the pipeline's native test framework on every scheduled run — **mocked inputs, isolated temporary schema; the warehouse is never touched by tests**.
# MAGIC * A failing test marks the gate FAILED and blocks the refresh — verified empirically (a deliberately failing test produces `PIPELINE_TEST_FAILED` and stops the chain).
# MAGIC
# MAGIC ### 5.2 Data-quality suite
# MAGIC * **203 rules** across all 33 datasets: PK duplicate/null checks, FK orphan checks, freshness SLAs, GL balance reconciliation, KPI sanity, ratio invariants.
# MAGIC * Severity model: **CRITICAL** (116 rules — blocking), **HIGH** (84), **WARN** (3). Score = weighted pass rate (bronze 20 / silver 40 / gold 40), target ≥ 95%.
# MAGIC * Every run persists full per-rule history in `solarafrica_finance.data_quality.dq_test_results` + `dq_run_summary` — trend analysis and audit evidence for free.
# MAGIC * `DQ_ENFORCE_BLOCKING=false` switches the suite to observe-only for investigations.
# MAGIC * Current clean-data baseline: **99.68% PASSED**, zero CRITICAL failures, one accepted WARN (negative-equity periods in synthetic data; recalibrate at BYOD).
# MAGIC
# MAGIC ### 5.3 Governance
# MAGIC * Unity Catalog lineage from gold KPI back to the raw D365 entity.
# MAGIC * Catalog tags: `data_classification = financial_confidential`, `compliance = SOX_GDPR`.
# MAGIC * All pipeline/DQ/job code is Git-versioned; deploys go through the bundle (dev/prod).
# MAGIC * Design docs for PII masking and ABAC policy exist (`docs/pii-masks-abac-design.md`).
# MAGIC
# MAGIC ### 5.4 Stress-tested, not just happy-path
# MAGIC * A deliberately corrupted mirror (`synthetic_data_messy`: duplicate keys, orphans, bad amounts/currencies/dates) is used to prove the DQ suite catches real defects — it drives the score from 99.7% down to ~81% with failures in every layer.

# COMMAND ----------

# DBTITLE 1,Current State & Roadmap
# MAGIC %md
# MAGIC ## 6. Current State & Roadmap
# MAGIC
# MAGIC ### 6.1 Where we are (December 2026)
# MAGIC
# MAGIC * ✅ Full medallion pipeline operational on the synthetic D365 replica (~715k rows; 5,000 customers, 2,000 projects, 100,000 invoices, 200,000 project transactions).
# MAGIC * ✅ Automated chain **tests → refresh → DQ** deployed and verified end-to-end (all stages SUCCESS; DQ 99.68% PASSED).
# MAGIC * ✅ DQ suite calibrated: clean baseline 99.68%, messy-data stress behavior documented.
# MAGIC * ✅ Synthetic data is fully regenerable (clean + messy variants) — the current datasets will **not** be deleted during the transition.
# MAGIC
# MAGIC ### 6.2 What's next
# MAGIC
# MAGIC 1. **Activate BYOD ingestion** — create the Azure Key Vault-backed secret scope, flip `USE_SYNTHETIC_DATA = False` in `transformations/bronze/_config.py`; ingest from the real D365 export.
# MAGIC 2. **Recalibrate DQ thresholds** on real data (the assets-positivity rule in particular).
# MAGIC 3. **Executive Power BI dashboards** on the gold layer — the original "06:00 briefing" deliverable.
# MAGIC 4. **PII masking + ABAC** on customer and invoice tables (design already in `docs/pii-masks-abac-design.md`).
# MAGIC 5. **Schedule tuning** — the trigger currently fires every 4 days; set to daily when the BYOD feed lands.
# MAGIC
# MAGIC ### 6.3 Risks & mitigations
# MAGIC
# MAGIC | Risk | Mitigation |
# MAGIC |------|------------|
# MAGIC | BYOD export delay breaks the 06:00 SLA | Freshness SLAs + alerting catch it before consumers do |
# MAGIC | FX rate gaps corrupt converted amounts | Latest-rate join with fallback + dedicated DQ rules + KPI unit tests |
# MAGIC | Bad deploy breaks the warehouse | Test gate blocks refresh; dev/prod bundle separation |
# MAGIC | Silent data decay | 203 DQ rules run on every refresh, results retained forever |

# COMMAND ----------

# DBTITLE 1,Key Decisions
# MAGIC %md
# MAGIC ## 7. Key Decisions & Constraints
# MAGIC
# MAGIC | Decision | Rationale |
# MAGIC |----------|-----------|
# MAGIC | **BYOD as primary extraction** (OData API complementary) | Standard D365 license, no Fabric/Synapse licensing; highest volume, lowest ERP load |
# MAGIC | **Databricks-only orchestration** (Lakeflow Jobs + SDP, no Azure Data Factory) | One platform for ETL, orchestration, testing, and DQ; native task dependency chaining replaces a separate orchestrator |
# MAGIC | **Tests before refresh** in the chain | Failing code must never be the thing that writes to the warehouse |
# MAGIC | **Synthetic data until BYOD credentials exist** | Build, test, and verify the entire platform now; production cutover is a config flip |
# MAGIC | **Declarative DQ rules + results history** | Quality logic reviewable in Git; every verdict auditable per run |
# MAGIC | **Serverless compute** | No cluster management; cost scales with the short daily run |
# MAGIC
# MAGIC ---
# MAGIC
# MAGIC ## 8. Further Reading
# MAGIC
# MAGIC * `lakeflow_pipeline/README.md` — how to deploy and run everything
# MAGIC * `docs/data-quality-test-model.md` — the DQ + testing design
# MAGIC * `docs/pipeline-testing-framework.md` — the unit-test gate
# MAGIC * `docs/data-governance-framework.md` — governance model
# MAGIC * `GOLD_LAYER_DOCUMENTATION.md` / `SILVER_LAYER_DOCUMENTATION.md` — layer-by-layer data contracts
