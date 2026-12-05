# PII Column Masks & ABAC Policy Design

**Catalog:** `solarafrica_finance` · **Status:** DRAFT for approval (Phase 2 deliverable — framework §5, §10 item 8) · **Date:** 2026-12-05

## 1. Purpose

Design-only document: nothing in it has been applied to the catalog. It defines the column masks and ABAC policies to be in place **before the first real BYOD load** (framework principle 4: classify and control before real data arrives). Every numbered step below requires explicit approval before execution.

## 2. Verified PII surface (checked via `information_schema.columns`, 2026-12-05)

| Object | Column | Class | Treatment |
| --- | --- | --- | --- |
| `bronze_raw.cust_table` | `NAME` | direct identifier | mask — full redaction |
| `bronze_raw.cust_table` | `CITY` | quasi-identifier | mask — generalize |
| `bronze_raw.cust_table` | `COUNTRY` | low | no mask (needed for regional analytics) |
| `bronze_raw.cust_table` | `ACCOUNTNUM` | pseudonymous key | no mask (join key; revisit if a DPIA requires) |
| `bronze_raw.cust_table` | `CREDITMAX` | financial confidential | mask for non-privileged readers |
| `silver.dim_customer` | `customer_name` | direct identifier | mask — full redaction |
| `silver.dim_customer` | `city` | quasi-identifier | mask — generalize |
| `silver.dim_customer` | `country` | low | no mask |
| `silver.dim_customer` | `customer_id` | pseudonymous key | no mask |
| `silver.dim_customer` | `credit_limit` | financial confidential | mask for non-privileged readers |

Notes:
- The current schema has **no email / phone / street-address / bank-account columns** (verified 2026-12-05). The real BYOD `CustTable` extract may add them — extend the mask set to any newly landed contact columns **before** the first real load.
- `gold` tables are aggregates and are tagged `contains_pii=false` — no masks needed.
- Phase-1 tagging marks `contains_pii=true` on exactly `bronze_raw.cust_table` and `silver.dim_customer`, consistent with this table.

## 3. Mask implementation (run only after approval)

Mask functions live in `solarafrica_finance.default`; visibility follows account groups (to be created — see §5), with the current owner as fallback so the sole-admin workspace keeps working:

```sql
-- Unmasked for data engineers / the owner; redacted for everyone else.
CREATE OR REPLACE FUNCTION solarafrica_finance.default.mask_name(v STRING)
RETURN CASE WHEN is_account_group_member('data_engineers')
              OR current_user() = 'tatendanamasasu514@gmail.com'
            THEN v ELSE 'REDACTED' END;

CREATE OR REPLACE FUNCTION solarafrica_finance.default.mask_city(v STRING)
RETURN CASE WHEN is_account_group_member('data_engineers')
              OR current_user() = 'tatendanamasasu514@gmail.com'
            THEN v ELSE 'GENERALIZED' END;

CREATE OR REPLACE FUNCTION solarafrica_finance.default.mask_credit(v STRING)
RETURN CASE WHEN is_account_group_member('data_engineers')
              OR is_account_group_member('finance')
              OR current_user() = 'tatendanamasasu514@gmail.com'
            THEN v ELSE NULL END;

ALTER TABLE solarafrica_finance.silver.dim_customer
  ALTER COLUMN customer_name SET MASK solarafrica_finance.default.mask_name;
ALTER TABLE solarafrica_finance.silver.dim_customer
  ALTER COLUMN city SET MASK solarafrica_finance.default.mask_city;
ALTER TABLE solarafrica_finance.silver.dim_customer
  ALTER COLUMN credit_limit SET MASK solarafrica_finance.default.mask_credit;
-- bronze_raw.cust_table: NAME, CITY, CREDITMAX with the same functions.
```

Rollback: `ALTER TABLE ... ALTER COLUMN ... UNSET MASK; DROP FUNCTION ...;`

**Open item — verify before scheduling:** whether `SET MASK` is supported on pipeline-owned **materialized views** (all current silver/gold objects are MVs, not plain tables). If unsupported, fall back to grants + ABAC only until prod cutover, or introduce a serving view for customer-facing PII. Test on a scratch MV in dev first.

## 4. ABAC design

**Constraint (verified 2026-12-04):** ABAC policy filters match **governed tags** only. All 122 governed tags in this workspace are system-namespace (`class.*`, `sap.*`, `ai.*`, `system.*`); the Phase-1 taxonomy tags are **free-form**, so they cannot be referenced in ABAC policies today.

Plan:
1. Create governed tags at catalog level: `data_classification`, `owner_team`, `layer`, `contains_pii`, `refresh_cadence`, `source_system` (value sets per framework §7).
2. Verify in dev how a governed tag coexists with existing same-name free-form assignments; re-apply values if needed and re-verify all 6 schemas + 46 tables still carry the taxonomy.
3. Layer grants as the primary access mechanism: `finance_bi_consumers` → SELECT on `gold`; `finance_analysts` → `gold` + `silver`; `data_engineers` → all layers.
4. ABAC as the PII backstop, e.g. deny `SELECT` on catalog tables `WHERE contains_pii = 'true'` to `finance_bi_consumers` (they see gold only, which is aggregated).

## 5. Pre-BYOD cutover runbook (each step gated on approval)

1. Create account groups `finance_bi_consumers`, `finance_analysts`, `data_engineers` (account-level groups, not individual grants — framework §5).
2. Promote the taxonomy tags to governed; re-verify tag coverage.
3. Verify MV mask support on a scratch object; then create the mask functions and apply `SET MASK` to the tables in §2.
4. Grant SELECT per layer to the groups.
5. Create the ABAC policies; test the DENY path with a test principal.
6. Land the first BYOD extract → run mask verification as a non-privileged principal + the audit pack below; sign off.

## 6. Validation & audit

Audit pack (saved as query assets, both validated live 2026-12-05):
- **SolAfrica Finance Quarterly Audit - Catalog Actions 90d** — per principal × action on the catalog.
- **SolAfrica Finance Quarterly Audit - Denied or Failed Access 90d** — expects zero rows; investigate every hit.

Baseline observed 2026-12-05 (last 90 days): 242 catalog-scoped events; principals seen: the data owner, `System-User` (background tasks), and service principal `460340c6-0401-4845-b91e-f4fca675ad3a`; **0 denied/failed access events**. Re-run quarterly and diff against this baseline.

After masks are applied: confirm `information_schema.columns.column_masks` shows the masks, and verify a non-privileged principal sees redacted values.

---

*Maintained alongside the governance framework in this repo. Nothing applies until approved; update at BYOD go-live.*
