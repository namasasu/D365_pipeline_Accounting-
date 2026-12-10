# Data Governance Maturity Framework - SolarAfrica D365 F&O Finance Platform

**Catalog:** `solarafrica_finance` · **Pipeline:** `d365_finance_etl` (SDP, DAB bundle `lakeflow_pipeline`) · **Status:** DRAFT for review · **Baseline date:** 2026-12-09

**Companion documents:**

- `docs/data-governance-framework.md` - defines WHAT is governed (pillars, policies, RACI)
- `docs/pii-masks-abac-design.md` - access-control design and runbook
- `docs/data-quality-test-model.md` - automated DQ suite (live)
- `docs/pipeline-testing-framework.md` - L0-L5 test strategy
- **This document** - measures HOW MATURE the governance is, sets targets, and drives the roadmap

---

## 1. Purpose

This framework measures the maturity of data governance on the D365 F&O finance platform against a 5-level model. It answers three questions:

1. Where are we today, with verifiable evidence?
2. Where do we need to be before BYOD production data lands, and within 12 months?
3. What specific actions close the gaps, in what order?

It is deliberately evidence-based: every score below cites a live query, API read, or artifact that was run on the baseline date. No score rests on self-perception alone.

## 2. Scoring Model

### Levels

| Level | Name | Meaning |
| --- | --- | --- |
| 1 | Initial | Ad hoc, undocumented, person-dependent; governance happens by accident |
| 2 | Managed | Basic controls exist for known risks; partially documented; manual and reactive |
| 3 | Defined | Standards documented, consistently applied, codified in the bundle/pipeline (governance as code) |
| 4 | Measured | Quantified with metrics, monitored continuously, SLAs defined, trends visible over time |
| 5 | Optimizing | Automated remediation, continuous improvement loops, governance metrics drive change |

### Rules

- A dimension scores the **highest level whose criteria are ALL met**. No partial credit.
- A `.5` (e.g. 2.5) is allowed when every criterion of the next level except one is met AND the blocker is external (platform limit, missing credential) with a documented workaround path.
- **Composite score** = mean of the 6 dimension scores. The **weakest-link score** (lowest dimension) is reported alongside it, because a platform is only as governed as its weakest pillar.
- **Reassessment:** quarterly self-assessment, plus mandatory reassessment at milestone events: BYOD go-live, prod cutover, first external consumer onboarded.

## 3. Dimensions

The six dimensions extend the four pillars of `data-governance-framework.md` (access control, data quality, metadata, audit/compliance) with two enablers (stewardship, lifecycle) that determine whether the pillars survive the team growing:

| # | Dimension | Inherited from | Question it answers |
| --- | --- | --- | --- |
| D1 | Organization & Stewardship | RACI section of framework doc | Who is accountable, and does governance survive one person being unavailable? |
| D2 | Access Control & Security | Pillar 1 | Who can see what, and is sensitive data protected by default? |
| D3 | Data Quality | Pillar 2 | Is quality enforced, measured, and blocking bad data from consumers? |
| D4 | Metadata & Cataloging | Pillar 3 | Can a newcomer find, understand, and trust the data? |
| D5 | Audit & Compliance | Pillar 4 | Can we prove what happened, on a routine cadence? |
| D6 | Lifecycle & Operations | Governance-as-code principle | Do controls redeploy with the pipeline and get tested before they ship? |

## 4. Level Rubric per Dimension

### D1 Organization & Stewardship

| Level | Criteria |
| --- | --- |
| 2 | Ownership is identifiable (catalog owner, RACI exists on paper) |
| 3 | RACI has named stewards per domain; ownership runs on a service principal, not a personal account; onboarding doc for new team members exists |
| 4 | Stewardship is reviewed on a cadence; every schema/table has an accountable `owner_team`; single-person dependency is eliminated |
| 5 | Ownership and stewardship tasks are tracked with SLAs and reviewed against workload; governance council operates |

### D2 Access Control & Security

| Level | Criteria |
| --- | --- |
| 2 | Known PII surfaces have basic protection; access model sketched; no consumer grants yet |
| 3 | PII protection codified in pipeline DDL and applied to all known PII surfaces; documented role/group model; at least one real consumer group with enforced grants |
| 4 | Layer-scoped group grants in production; tag-driven policy where the platform supports it; grants reviewed on a cadence; access anomalies surfaced in audit |
| 5 | Access is fully attribute-driven; joiner/mover/leaver process automated; periodic access recertification runs without human initiation |

### D3 Data Quality

| Level | Criteria |
| --- | --- |
| 2 | Some DQ rules exist; checks are manual or partial |
| 3 | Every dataset carries enforced expectations in-pipeline; DQ standards documented per layer; failures alert a human |
| 4 | Automated post-pipeline test suite runs after every refresh; quality scored, stored, trended; critical breaches block; freshness and completeness SLAs with alerts |
| 5 | Quality issues are auto-quarantined or self-healed; rules learned/tuned automatically; quality SLOs published to consumers |

### D4 Metadata & Cataloging

| Level | Criteria |
| --- | --- |
| 2 | Some object documentation; tags free-form or absent |
| 3 | Governed tag taxonomy applied to 100% of tables; column comments complete on serving layers (silver/gold); schema comments present |
| 4 | Business glossary live for consumer-facing terms; bronze/raw layer documented (or formally accepted as source-native); lineage reviewed on a cadence |
| 5 | Glossary linked to dashboards and Genie; metadata completeness itself monitored by an alert; consumers self-serve definitions |

### D5 Audit & Compliance

| Level | Criteria |
| --- | --- |
| 2 | Audit data is retrievable (system tables); one-off audit queries exist |
| 3 | Standing audit query pack runs on a calendarized cadence (quarterly); findings recorded; compliance scope (SOX/GDPR) documented per data class |
| 4 | Access and catalog-action reviews are routine with tracked findings and remediation SLAs; retention positions documented |
| 5 | Audit anomalies trigger alerts automatically; compliance evidence packs generated on demand |

### D6 Lifecycle & Operations

| Level | Criteria |
| --- | --- |
| 2 | Some controls deployed manually; deploys sometimes skip validation |
| 3 | Governance controls live in the DAB bundle/pipeline DDL (tags, masks, expectations) and redeploy automatically; validate + dry-run precede every update; automated unit tests exist |
| 4 | Post-update health-check pack (L3) and golden-dataset E2E (L4) run routinely; DQ suite chained to refresh; change impact visible before merge |
| 5 | Full CI gate (L5): tests, dry run, update, checks, and deploy orchestrated; failed gates block release automatically |

## 5. Baseline Assessment (verified 2026-12-09)

| Dimension | Score | Evidence (live-verified) | What blocks the next level |
| --- | --- | --- | --- |
| D1 Organization & Stewardship | **2.0** | RACI defined in framework doc §4; all 81+ objects owned by one personal account | No service-principal ownership; no named stewards; no onboarding doc |
| D2 Access Control & Security | **2.5** | Masks 6/6 live (verified in `information_schema.column_masks`): `cust_table` (NAME, CITY, CREDITMAX) and `dim_customer` (customer_name, city, credit_limit), codified in SDP DDL; governed tag taxonomy (6 keys); role/group model documented | No consumer grants yet: workspace-local groups exist but account-level groups needed for GRANT (runbook step 4 blocked); `.5` granted because the blocker is external and the masks-plus-grants path is documented |
| D3 Data Quality | **4.0** | 33/33 datasets carry in-pipeline expectations; DQ suite `d365_finance_dq_tests` chained to every refresh: 30 runs to date, latest 2026-12-09: 203 rules, 201 passed, 1 failed (non-critical), 1 skipped, 0 critical, score 99.68, PASSED, blocking enforced; freshness + row-floor alerts live | Baselines are synthetic-era (floors and thresholds must be recalibrated at BYOD go-live); no quarantine/self-healing; severity policy partially promoted |
| D4 Metadata & Cataloging | **3.0** | Governed tags on 100% of tables across 7 tagged schemas, all at the full 6-key taxonomy (bronze 11, silver 13, gold 9, synthetic 10, ml 4, data_quality 2, synthetic_data_messy 10; partial-key gaps closed 2026-12-09); column comments: gold 445/445, silver 100% on all 13 user-facing MVs (dim_customer 12/12 re-documented in DDL 2026-12-09), bronze 0/279; schema comments on silver/gold/synthetic_data | Glossary: 0 knowledge pages (API list returned empty); bronze columns undocumented (decision needed); lineage reviews not routine |
| D5 Audit & Compliance | **2.0** | Audit query pack live and validated: "Quarterly Audit - Catalog Actions 90d" and "Denied or Failed Access 90d"; baseline 242 catalog events, 0 denied/failed | No calendarized cadence yet (pack exists, routine does not); no retention positions; findings log not started |
| D6 Lifecycle & Operations | **3.0** | Governance as code: masks in SDP DDL, tags in bundle-managed taxonomy, DAB validate/dry-run before updates; 13/13 SDP pytest unit tests green; DQ job auto-triggers on refresh; job failure notifications wired | L3 health-check pack and L4 golden E2E not yet built (design exists in pipeline-testing-framework.md); no CI gate (L5); drop-rate alert pending (open decision: 1% threshold) |

**Composite score: 2.75 (between Managed and Defined). Weakest links: D1 and D5 at 2.0.**

### Reading the baseline

The platform's profile is characteristic of a strong engineering-first rollout: D3 (quality) is already at Level 4 because it was built into the pipeline from day one, while D1/D2/D5 (people, access, audit) lag because they depend on artifacts that only matter once real data and real consumers arrive. That is the right order for a pre-BYOD platform; the roadmap below closes the people/audit gaps before go-live so maturity rises with the data, not after it.

## 6. Targets

| Dimension | Baseline (2026-12-09) | Target at BYOD go-live | Target 12 months |
| --- | --- | --- | --- |
| D1 Organization & Stewardship | 2.0 | 3.0 | 4.0 |
| D2 Access Control & Security | 2.5 | 3.0 | 4.0 |
| D3 Data Quality | 4.0 | 4.0 (recalibrated) | 4.5 |
| D4 Metadata & Cataloging | 3.0 | 3.5 | 4.0 |
| D5 Audit & Compliance | 2.0 | 3.0 | 4.0 |
| D6 Lifecycle & Operations | 3.0 | 3.5 | 4.0 |
| **Composite** | **2.75** | **3.3** | **4.1** |

Gate rule: BYOD go-live requires composite >= 3.0 AND no dimension below 2.5 (D1 and D5 are the current blockers).

## 7. Roadmap

### Horizon 1 - before BYOD go-live (blocking items)

1. **D1: Service principal ownership.** Create `sp-solarafrica-finance` (or reuse the pipeline SP `460340c6-...`), transfer pipeline and table ownership per framework doc §5. Eliminates the personal-account dependency.
2. **D5: Calendarize the quarterly audit review.** Review #1 DONE 2026-12-09: both audit queries re-executed over the 90-day window, verdict PASS, findings logged in `docs/audit-findings.md` (2 advisory findings: DQ runner and synthetic generator emit non-idempotent create errors that pollute the audit trail). Remaining for full cadence: a recurring quarterly calendar entry (next review 2027-03-09 or immediately after BYOD go-live).
3. **D4: Glossary seed.** DONE 2026-12-09: 15 knowledge pages created in the General domain (Customer, Customer invoice, Journal entry, Journal line, Main account, Financial dimension, Project, Exchange rate, RECID, Credit limit, AR aging, Trial balance, Financial KPIs monthly, Data quality score, Synthetic D365 dataset). Each carries a definition, business use, synonyms, and related-asset links to the bronze/silver/gold tables it describes. DRAFT state pending review; publishing is the remaining step.
4. **D4: Bronze column decision.** Either comment the 279 bronze columns or formally record that D365-native names are the dictionary of record (pointer doc). Record the decision either way.
5. **D4: Close comment gaps.** DONE 2026-12-09: dim_customer's 12 business columns re-documented with COMMENT clauses embedded in the SDP DDL (applied via selective update edfb28e6, COMPLETED); 6-key taxonomy extended to `synthetic_data_messy` (20 SET TAGS) and `data_quality` (4 SET TAGS). Silver user-facing columns now 100% commented; the only undocumented columns are internal backing-table system columns, by design.
6. **D6: Drop-rate alert.** Resolve the open 1% threshold decision (pipeline-testing-framework.md §5) and add the alert.
7. **D3: Recalibration plan.** Pre-agree which floors, thresholds, and DQ rules get re-baselined the first week real BYOD data lands (list exists in data-quality-test-model.md §12). This converts go-live from a maturity risk into a scheduled task.

### Horizon 2 - first 3 months of real data

1. **D2: Account-level groups + first grants.** Unblocks runbook steps 4-5: `finance_bi_consumers` (gold SELECT) and `finance_analysts` (gold + silver). Note: `DENY SELECT` ABAC is unsupported on this runtime, so the enforcement model is grants + masks, not deny policies.
2. **D2: Access review #1.** Verify masks behave for a non-engineer principal; record in audit log.
3. **D4: Lineage review cadence.** Monthly spot-check of gold lineage against expected sources (UC lineage).
4. **D6: Build L3 health-check pack and L4 golden-dataset E2E** per pipeline-testing-framework.md.
5. **D1: Onboarding doc.** One page: who owns what, where the docs live, how to request access.

### Horizon 3 - 12 months (optimize toward 4.1)

1. **D6: CI gate job (L5)** chaining tests, dry run, update, checks. Makes failed gates block releases automatically.
2. **Governance KPI dashboard**: DQ score trend (already 30 runs of history), alert fire history, audit findings, maturity re-scores.
3. **D5: Access recertification routine** and documented retention positions.
4. **D1: Named stewards** for finance domain once Finance team members are onboarded as consumers.
5. Full annual reassessment against this model, refreshing every evidence line.

## 8. Reassessment Method

Reproduce the baseline with these checks (all used for the 2026-12-09 scores):

- Tags: `solarafrica_finance.information_schema.table_tags` (coverage per schema, distinct keys)
- Comments: `solarafrica_finance.information_schema.columns` (commented / total per schema)
- Masks: `solarafrica_finance.information_schema.column_masks` (row count vs known PII surface)
- DQ: `solarafrica_finance.data_quality.dq_run_summary` (latest run + run count for trend) and `dq_test_results` (layer coverage)
- Glossary: knowledge pages list (API) - currently empty
- Expectations: `__mv__expectations` on each backing table (33/33)
- Unit tests: SDP test-only update result (13/13)

Log each reassessment as a new dated row appended to section 9 below, keeping the baseline row intact.

## 9. Assessment Log

| Date | D1 | D2 | D3 | D4 | D5 | D6 | Composite | Assessor | Notes |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 2026-12-09 | 2.0 | 2.5 | 4.0 | 3.0 | 2.0 | 3.0 | 2.75 | Genie (agent), evidence live-verified | Baseline; weakest links D1/D5 |

## 10. Deviations & Notes

- DQ trend: the last 3 runs all show 201/203 passed, 1 failed (non-critical), 1 skipped, score 99.68 - stable, tracked, not blocking. The single failing rule is a known baseline artifact pending BYOD recalibration (see data-quality-test-model.md §12).
- The glossary check returned an empty page list; if knowledge pages are later added under a domain the account-wide list cannot see, re-verify with a domain-scoped read before relying on it.
- `synthetic_data_messy` carried only 4 of 6 tag keys at baseline (it predates the taxonomy); extended to the full 6 keys on 2026-12-09, same day as the baseline.
- D2's `.5` scoring note: masks meet the Level 3 bar (codified, applied to all known PII); the missing criterion is at least one real consumer group with enforced grants, which is blocked on account-level SCIM groups (external blocker, workaround documented in pii-masks-abac-design.md).
- ABAC `DENY SELECT` is unsupported on this runtime; D2/D5 targets assume a grants + masks + audit model instead of deny policies. Revisit if the platform adds deny-policy support.
- 2026-12-09 (same day as baseline): Horizon 1 item 5 closed. Root cause of the dim_customer comment loss: the 2026-12-05 mask edit replaced the schema DDL without COMMENT clauses, resetting previously applied comments; comments are now declared in the same DDL as the masks so the two cannot diverge again. Verified post-update: 12/12 comments, masks 6/6 intact, owner bypass working, 5,000 rows faithful to bronze source.
- Observation 2026-12-09 (not a governance deviation): the synthetic dataset was regenerated at larger scale before the baseline (5,000 customers, ~100k invoices, ~150k GL rows, ingested 2026-12-09 10:39); DQ suite passes on it (99.68). Historical baselines in older docs (100 customers, 3,018 GL rows) predate this regeneration.
- 2026-12-09 (same day as baseline): Horizon 1 item 3 closed. 15 glossary knowledge pages created as DRAFT in the General (default) domain - no Finance-specific domain exists on the account yet. D4 stays at 3.0 because the Level 4 criterion requires the glossary to be live (published) for consumer-facing terms; publish the pages and/or create a Finance domain at BYOD go-live.
