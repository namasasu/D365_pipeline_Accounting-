# Data Governance Policy - SolarAfrica D365 F&O Finance Platform

**Catalog:** `solarafrica_finance` · **Pipeline:** `d365_finance_etl` (SDP, DAB bundle `lakeflow_pipeline`) · **Status:** DRAFT for review · **Version:** 0.1 · **Date:** 2026-12-10

| Field | Value |
| --- | --- |
| Policy owner | Data Owner (Tatenda, per RACI in `data-governance-framework.md` §4) |
| Approver | Data Owner; Finance sign-off required before BYOD go-live |
| Applies to | All users, service principals, and automated processes touching `solarafrica_finance` |
| Review cadence | Annually, plus mandatory review at milestone events (§9) |
| Classification | Internal |

**Companion documents** (this policy states binding rules; these define how the rules are implemented):

- `docs/data-governance-framework.md` - operating model: pillars, RACI, implementation roadmap
- `docs/data-governance-maturity-framework.md` - maturity model, baseline scores, and the go-live gate this policy references
- `docs/pii-masks-abac-design.md` - PII mask and access-control design + cutover runbook
- `docs/data-quality-test-model.md` - the automated DQ suite this policy mandates
- `docs/pipeline-testing-framework.md` - L0-L5 test strategy behind the change-management rules
- `docs/audit-findings.md` - the audit findings log this policy requires be maintained

---

## 1. Purpose

This policy converts the governance framework into binding, auditable rules. The framework says how the platform is governed; this policy says what every person and process **must** and **must not** do. Every rule is numbered so audit findings, exceptions, and remediation tasks can cite a specific clause.

## 2. Scope

This policy covers:

- All schemas in catalog `solarafrica_finance`: `bronze_raw` (11 MVs), `silver` (13 MVs), `gold` (9 MVs), `synthetic_data` (10 tables), `synthetic_data_messy` (10 tables), `ml_features` (4 tables), `data_quality` (DQ results), and the pipeline event-log schema.
- The SDP pipeline `d365_finance_etl`, its DAB bundle, the daily-refresh jobs, the DQ test job, and all alerts.
- All humans and service principals with any level of access, including the platform owner.

Out of scope: D365 F&O itself (governed by SolarAfrica ERP policy) and anything outside the `solarafrica_finance` catalog.

## 3. Definitions

| Term | Definition |
| --- | --- |
| Data Owner | Accountable individual for the catalog and all policy decisions (see RACI) |
| Data Steward | Person delegated day-to-day responsibility for a data domain (currently the Data Owner acting as sole steward; see OWN-5) |
| Data Engineer | Role that builds and operates the pipeline; Responsible for code, DQ rules, and metadata in the RACI |
| Consumer | Any principal that reads silver/gold data without operating the pipeline |
| PII | Personal data that can identify a natural person (customer name, address/city, credit terms, contact fields) |
| D365 BYOD data | Production finance data exported from D365 F&O; not yet landed, pending credentials |
| Production data | Any data sourced from D365 BYOD; everything currently in the catalog is synthetic or API-derived and therefore non-production |

## 4. Policy Statements

The key words MUST, MUST NOT, SHALL, SHOULD, and MAY are used as defined in RFC 2119. Sections reference evidence as verified on the baseline date (2026-12-09) where a control already exists.

### 4.1 Ownership & Stewardship (OWN)

- **OWN-1.** Every schema and table MUST carry an `owner_team` tag from the governed taxonomy (`data_engineering` or `finance`). *Status: 100% of tables tagged.*
- **OWN-2.** Catalog, pipeline, and table ownership MUST be transferred to a service principal (`sp-solarafrica-finance` or the pipeline SP) before BYOD go-live. Personal-account ownership is a single point of failure and MUST NOT survive past that milestone. *Status: open; Horizon 1 roadmap item.*
- **OWN-3.** Every table MUST be owned by exactly one pipeline at a time. Dev and prod pipelines share hardcoded table names; running both as owners simultaneously is prohibited and MUST be prevented by keeping the dormant pipeline's refresh paused.
- **OWN-4.** Governance decisions (approvals, exceptions, access grants) MUST be recorded in this repo (docs or Git history), never only in chat or memory.
- **OWN-5.** When a second team member joins, the Data Owner MUST name domain stewards and publish a one-page onboarding doc (ownership map, doc locations, access request path) within 30 days.

### 4.2 Data Classification & PII (CLS)

- **CLS-1.** Every schema and table MUST carry the six governed tags: `layer`, `source_system`, `refresh_cadence`, `data_classification`, `owner_team`, `contains_pii`. New objects created outside the pipeline MUST be tagged before first use, and the pipeline MUST apply tags as part of its DDL where supported. *Status: 100% coverage as of 2026-12-09.*
- **CLS-2.** Classification values MUST come from the closed vocabularies in `data-governance-framework.md` §7 (`financial_confidential` / `internal` / `public`; `contains_pii` true/false). Free-form classification tags are prohibited.
- **CLS-3.** Any column that will contain PII when production data lands MUST have a column mask applied BEFORE the first real BYOD load. Currently enforced: 6/6 known PII columns masked (`bronze_raw.cust_table`: NAME, CITY, CREDITMAX; `silver.dim_customer`: customer_name, city, credit_limit), codified in the SDP DDL.
- **CLS-4.** New PII surfaces discovered later (new tables, added columns, email/phone fields) MUST be masked within 5 business days of discovery and logged in `pii-masks-abac-design.md`.
- **CLS-5.** Synthetic and messy-test datasets MUST be classified `internal`, tagged `source_system=synthetic`, and commented as non-production. They MUST NOT be granted to consumers as if they were production data.

### 4.3 Access Control (ACC)

- **ACC-1.** Access MUST be granted to groups, never to individual users. No exception is granted for convenience.
- **ACC-2.** The layer model is fixed: `finance_bi_consumers` = SELECT on `gold` only; `finance_analysts` = SELECT on `gold` + `silver`; `data_engineers` = all layers plus pipeline and event logs. Bronze is read-accessible to engineers only and writable by the pipeline only.
- **ACC-3.** Grants MUST be at catalog or schema level so new tables inherit access; table-level grants are prohibited except for documented one-off exceptions.
- **ACC-4.** Because `DENY SELECT` ABAC is unsupported on this runtime, the enforcement model is grants plus column masks, plus audit review of denied/failed access. No control may rely on a deny policy until the platform supports it (see maturity doc §10).
- **ACC-5.** Mask definitions MUST remain codified in the pipeline DDL so they survive every refresh; manual mask edits outside the bundle are prohibited. (Root cause recorded 2026-12-09: a mask edit once reset column comments; comments and masks now live in the same DDL clause set and MUST stay that way.)
- **ACC-6.** Before any consumer is granted access, an access review MUST be run: verify masks behave for a non-engineer principal, and record the result in the audit findings log.
- **ACC-7.** Joiner/mover/leaver handling while the team is small: any principal change MUST be reflected in grants within 5 business days, verified by the quarterly audit query pack.

### 4.4 Data Quality (DQ)

- **DQ-1.** Every dataset (bronze, silver, gold, currently 33/33) MUST carry in-pipeline SDP expectations, enforced in the same DDL that defines the dataset. A dataset without expectations MUST NOT be merged.
- **DQ-2.** The post-pipeline DQ suite (`d365_finance_dq_tests`, 203 rules) MUST run automatically after every successful refresh of the daily job. Manual DQ checking is not a substitute.
- **DQ-3.** Critical DQ rule failures MUST block and alert; warnings MUST be tracked in `data_quality.dq_run_summary` and trended. HIGH-severity rules escalate to CRITICAL after 3 consecutive failures (per the test-model doc).
- **DQ-4.** Freshness SLAs: bronze ≤ 26h, silver ≤ 28h, gold ≤ 30h, monitored by the staleness alerts (daily 10:00 Africa/Harare). A breach MUST be investigated the same business day.
- **DQ-5.** Row-count floors and thresholds are synthetic-era baselines. At BYOD go-live, floors, thresholds, and rules MUST be recalibrated per the pre-agreed list in `data-quality-test-model.md` §12, within the first week of real data.
- **DQ-6.** No dataset may be excluded from the DQ suite without a logged exception (§7).

### 4.5 Metadata & Cataloging (MET)

- **MET-1.** Silver and gold user-facing columns MUST be 100% commented (status: 100%; 1,003 business columns documented). Comments MUST be declared in the SDP DDL so refreshes cannot drop them.
- **MET-2.** Bronze column documentation follows the recorded decision (framework Horizon 1 item 4): either comment the 279 bronze columns or record D365 F&O field labels as the dictionary of record. Until decided, bronze columns remain undocumented by accepted exception.
- **MET-3.** The business glossary (15 knowledge pages, currently DRAFT) MUST be reviewed and published before BYOD go-live; every consumer-facing term used in gold tables MUST have a glossary page.
- **MET-4.** Schema comments are required on all data schemas; the `default` ad-hoc schema is exempt but MUST be reviewed for deletion at each annual policy review.
- **MET-5.** Metadata completeness itself SHOULD be monitored by an alert once the platform supports it (maturity D4 Level 5 criterion).

### 4.6 Audit & Compliance (AUD)

- **AUD-1.** A quarterly audit review MUST run using the saved audit query pack (Catalog Actions 90d; Denied or Failed Access 90d) against `system.access.audit`. Findings MUST be logged in `docs/audit-findings.md` with severity and remediation notes. *Status: review #1 completed 2026-12-09, PASS with 2 advisory findings.*
- **AUD-2.** Compliance scope per data class: financial tables are in scope for SOX; PII columns are in scope for GDPR and POPIA (Protection of Personal Information Act 4 of 2013) - the condition-to-control mapping is `data-governance-framework.md` §8 (POPIA compliance mapping). The scope statement MUST be reviewed whenever new tables or PII surfaces are added.
- **AUD-3.** The quarterly review also MUST confirm (via UC lineage) that the only writers to bronze/silver/gold remain pipeline-associated principals.
- **AUD-4.** Unexpected principals touching `solarafrica_finance`, or any denied/failed access pattern, MUST be treated as an incident (§4.9).
- **AUD-5.** Non-idempotent create errors that pollute the audit trail (DQ runner, synthetic generator; advisory findings from review #1) SHOULD be eliminated in code; until then they are tolerated with a documented note.

### 4.7 Lifecycle & Retention (LIF)

- **LIF-1.** Empty or decommissioned schemas MUST be verified empty (tables, views, volumes, functions) before dropping, and the verification recorded (precedent: `silver_cleansed`/`gold_curated` dropped 2026-12-05).
- **LIF-2.** Retention positions for finance records (e.g. GL/journal data retained 7 years for SOX-aligned finance practice) MUST be documented and enforced via retention clauses once real BYOD data lands. Until documented, Delta defaults (time travel + VACUUM) apply.
- **LIF-3.** Synthetic datasets are permanent test fixtures: retained, tagged, and excluded from retention aging. `synthetic_data_messy` is additionally the deliberate bad-data fixture for DQ testing and MUST NOT be "cleaned up" without a logged exception.
- **LIF-4.** The FX rate snapshot (`bronze_raw.exchange_rate_api`) is full-refresh with no history; if rate history becomes a business need, an append flow MUST be added rather than ad-hoc copies.
- **LIF-5.** Personal information MUST NOT be retained longer than necessary for the purpose (POPIA s13/s20). When the LIF-2 retention schedule is finalized, it MUST state when customer PII is deleted or de-identified, and reconcile POPIA deletion duties with SOX-aligned finance retention (open item in `data-governance-framework.md` §8).

### 4.8 Change Management (CHG)

- **CHG-1.** All code changes MUST go through the DAB bundle and Git flow. Direct edits to production resources outside the bundle are prohibited.
- **CHG-2.** Every pipeline update MUST be preceded by `bundle validate --strict` and a dry run; full updates follow only after the dry run completes.
- **CHG-3.** Governance controls (tags where supported, masks, expectations, comments) MUST live in code so they redeploy automatically; a manual-only control MUST have an open ticket to codify it.
- **CHG-4.** Unit tests (13/13 SDP pytest) MUST pass before merge; the L3 health-check pack and L4 golden-dataset E2E MUST be built and chained (per `pipeline-testing-framework.md`) before the 12-month maturity target date.
- **CHG-5.** Any change to the go-live gate, RACI, or a MUST-level policy clause requires Data Owner approval recorded in Git (commit or docs edit).

### 4.9 Incident Management (INC)

- **INC-1.** An incident is any of: a freshness alert firing, a critical DQ failure or DQ run failure, an unexpected principal in the audit trail, a mask or grant behaving incorrectly, or a pipeline update failure after dry-run success.
- **INC-2.** Freshness and DQ breaches MUST be investigated the same business day; the staleness alerts and job-failure notifications are the delivery channel (email destination on record).
- **INC-3.** Every incident MUST be logged with cause, resolution, and any policy clause violated; incidents that reveal a policy gap MUST produce a policy or framework amendment at the next review.
- **INC-4.** A mask or access-control malfunction is a security incident: investigate immediately, restrict access if needed, and record in the audit findings log.
- **INC-5.** A confirmed compromise of personal information (POPIA s22) MUST be escalated to the Data Owner immediately; the Data Owner MUST notify the Information Regulator and affected data subjects as soon as reasonably possible. The platform's role is evidence preservation (audit trail, lineage) and the same-day response required by INC-2. The breach-notification runbook (contacts, timeline) is an open BYOD item in `data-governance-framework.md` §8.

### 4.10 External Data Sources (EXT)

- **EXT-1.** Any new external source (pattern established by `open.er-api.com` FX rates) MUST record: source, license/usage basis, refresh cadence, fallback chain, and provenance columns before its first production use.
- **EXT-2.** External-source tables MUST be tagged `source_system` accordingly and carry a staleness alert if consumed downstream.

## 5. BYOD Go-Live Gate

Production data MUST NOT land until the maturity gate in `data-governance-maturity-framework.md` §6 is met: composite maturity ≥ 3.0 and no dimension below 2.5 (current blockers: D1 Stewardship 2.0, D5 Audit 2.0, plus D2 consumer grants). Concretely, go-live requires at minimum:

1. Service-principal ownership (OWN-2)
2. Masks verified on all PII surfaces (CLS-3) and first consumer groups granted with masks verified (ACC-6)
3. Quarterly audit cadence calendarized (AUD-1)
4. DQ baselines recalibrated or a recalibration scheduled within the first week (DQ-5)
5. Glossary pages published (MET-3)

## 6. Compliance & Enforcement

- Compliance is verified by the mechanisms each section already names: the DQ suite (freshness, floors, rules), the audit query pack, the alerts, and the maturity reassessment method (maturity doc §8).
- A violation of a MUST clause MUST be logged as an incident (§4.9) or audit finding. Repeated or knowing violations result in access revocation.
- Until real consumers exist, the primary enforcement audience is the platform team itself; the policy still applies in full.

## 7. Exceptions & Waivers

- Any exception to a MUST clause MUST be: (a) requested in writing, (b) time-boxed or milestone-scoped, (c) approved by the Data Owner, and (d) recorded in this document's exception log below. Undocumented exceptions are violations.
- Standing exceptions at v0.1:
  - **EX-01** Bronze columns undocumented (MET-2): pending the D365-native-names decision. Scope: bronze_raw only.
  - **EX-02** No consumer grants yet (ACC-2): blocked on account-level SCIM groups; workaround documented in `pii-masks-abac-design.md`. Expires at BYOD go-live.
  - **EX-03** Static row-count floors (DQ-5): synthetic-era baselines; recalibration scheduled at go-live.

## 8. Measurement

Policy health is measured by the maturity framework, not by this document. Each dimension score (D1-D6) is the quantitative reading of how well the corresponding clauses above are enforced. Quarterly self-assessment and milestone reassessment are mandatory (maturity doc §2).

## 9. Policy Review & Maintenance

- Review annually, and mandatorily at: BYOD go-live, prod cutover, first external consumer onboarded, and any change to the RACI.
- Amendments follow CHG-5 (Data Owner approval, recorded in Git). The exception log and go-live gate are living sections and may be updated in the same flow.
- This policy is maintained alongside the pipeline in this repo.

## 10. Version History

| Version | Date | Change | Approver |
| --- | --- | --- | --- |
| 0.1 | 2026-12-10 | Initial draft, derived from framework, maturity baseline, and live controls | Pending Data Owner approval |
| 0.2 | 2026-12-11 | POPIA alignment: AUD-2 scope extended, INC-5 breach notification added, LIF-5 retention duty added; framework §8 POPIA mapping added | Pending Data Owner approval |
