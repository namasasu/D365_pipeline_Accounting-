# Audit Findings Log - SolarAfrica D365 F&O Finance Platform

**Catalog:** `solarafrica_finance` · **Cadence:** quarterly (next: 2027-03-09) · **Source queries:** "SolAfrica Finance Quarterly Audit - Catalog Actions 90d" (id 1770996604566425) and "SolAfrica Finance Quarterly Audit - Denied or Failed Access 90d" (id 1770996604566426)

This log records the outcome of each quarterly audit review required by `data-governance-framework.md` §8 and tracked as Horizon 1 item 2 in `data-governance-maturity-framework.md`. Append one section per review; never edit past reviews.

---

## Review #1 - 2026-12-09 (window: 2026-09-10 to 2026-12-09)

**Reviewer:** Genie (agent), on behalf of the data owner · **Verdict: PASS** - no unauthorized access, no denied permission attempts, no unexpected principals.

### Catalog actions (90d)

2,213 catalog-scoped events across 18 principal x action groups. All three principals are on the expected list:

| Principal | Role | Notable actions |
| --- | --- | --- |
| tatendanamasasu514@gmail.com | Owner (expected until SP ownership) | createTable 1,148 · createStagingTable 790 · updateTables 105 · createSchema 35 · list* 33 |
| System-User | Background tasks (expected) | listTables / listDroppedTables / listSchemas, 2026-10-29 to 2026-11-19 only |
| 460340c6-0401-4845-b91e-f4fca675ad3a | Pipeline service principal (expected) | listTables / listDroppedTables / listSchemas, 2026-11-26 to 2026-12-03 |

Comparison to the 2026-12-05 baseline (242 events): the 9x increase is explained by the 12-03 bundle restructure (mass table recreation), daily refresh backing-table operations, and the synthetic data regenerations on 12-06 and 12-08. No anomalous growth pattern.

### Denied or failed access (90d)

62 events, up from 0 at the 2026-12-05 baseline. **All 62 are the owner's own failed idempotent create attempts (HTTP 400), every row inspected:**

- 30x createSchema `SCHEMA_ALREADY_EXISTS` on `data_quality`, 2026-12-06 through 2026-12-09 - emitted on nearly every DQ runner execution (the DQ job has run ~30 times since 12-06); the DQ job's schema creation is not idempotent.
- 2x createSchema `SCHEMA_ALREADY_EXISTS` on `synthetic_data_messy`, 2026-12-08.
- 30x createTable `TABLE_ALREADY_EXISTS`: 20 on `synthetic_data` tables (two generator notebook runs, 2026-12-06) and 10 on `synthetic_data_messy` tables (2026-12-08).

No HTTP 403 or permission-denied errors. No principals outside the expected list. The baseline was 0 because the DQ job (live from 12-06) and the notebook re-runs postdate it.

### Findings

| # | Severity | Finding | Recommendation | Owner | Status |
| --- | --- | --- | --- | --- | --- |
| A1-1 | Advisory | DQ runner emitted a failed createSchema on nearly every run (30 events, 12-06 to 12-09) | FIXED 2026-12-09: the serverless spark_python_task driver issues a raw createSchema even for CREATE SCHEMA IF NOT EXISTS, which UC rejects. Replaced in `dq_runner.py` ensure_storage with an information_schema existence pre-check that never issues the call. Verified by run 352517226923835 (dq_20261209_171149, PASSED 99.68): 0 createSchema events of any status in the audit window | Data engineering | Fixed |
| A1-2 | Advisory | Synthetic generator notebook re-runs produce TABLE_ALREADY_EXISTS noise (30 events) | FIXED 2026-12-09: same driver quirk as A1-1 - saveAsTable on an EXISTING table emits a raw createTable that UC rejects, then Spark falls back to a BY-NAME overwrite (which also means the live table keeps its own column order). Fixed in both generator notebooks (`synthetic_data`, `synthetic_data_messy`): information_schema existence pre-check + reorder columns to the table's actual order + insertInto on re-runs (never issues a createTable); CREATE SCHEMA replaced with an existence pre-check; 8 append saveAsTable calls changed to insertInto. Verified by one-time run 890477224794800 (both notebooks, all cells SUCCESS): 0 createTable/createSchema events of any status on the synthetic schemas in the audit window; data verified row-for-row against a deterministic local replication of the generator | Data engineering | Fixed |
| A1-3 | Info | 94 objects still owned by a personal account (D1 maturity gap, tracked separately) | Horizon 1 item 1 (SP ownership) | Data owner | Open |

### Next review: 2027-03-09 (or immediately after BYOD go-live, whichever comes first)
