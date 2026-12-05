# PII Column Masks & ABAC Policy Design

**Catalog:** `solarafrica_finance` · **Status:** IMPLEMENTED IN DEV 2026-12-05 (runbook steps 2–3 executed; steps 1, 4, 5 blocked on account-level groups — see §5; step 6 awaits BYOD) · **Date:** 2026-12-05

## 1. Purpose

Originally a design-only document. The runbook was approved and executed on 2026-12-05; the masks in §3 are now **live in dev** (applied via pipeline schema DDL, see §3 and §5). What remains before the first real BYOD load: account-level groups (steps 1/4/5) and step 6 sign-off (framework principle 4: classify and control before real data arrives).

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

**Implementation notes (as executed 2026-12-05):** the functions were created in `solarafrica_finance.default` with the bypass `is_member('data_engineers') OR is_account_group_member('data_engineers') OR current_user() = 'tatendanamasasu514@gmail.com'` (workspace-local `data_engineers` resolves for masks; the account-group check future-proofs the prod cutover — the prod run-as SP must join the account group then). `mask_credit` takes **BIGINT** — `CREDITMAX`/`credit_limit` are BIGINT/LONG (the draft above had STRING; corrected at implementation). Masks are declared in the `schema` DDL of `@dp.materialized_view` in `bronze/cust_table.py` and `silver/dimensions/dim_customer.py` (NAME, CITY, CREDITMAX / customer_name, city, credit_limit) and materialized by pipeline update (dry run `c7e902e8`, update `61c3d0ca`, both COMPLETED). Verified: 6 rows in `information_schema.column_masks`; owner reads return true values; tags and expectations intact after the update.

Rollback: remove the MASK clauses from the schema DDL in both pipeline files and re-run the pipeline, then `DROP FUNCTION`.

**Resolved 2026-12-05 (verified on a scratch MV, then live):** `ALTER TABLE ... SET MASK` is **not supported** on materialized views (`EXPECT_TABLE_NOT_VIEW` — MVs are views for ALTER), and `ALTER VIEW ... SET MASK` does not parse. Masks on MVs must be declared at creation in the schema DDL (`col TYPE MASK func`), i.e. inside the pipeline's `@dp.materialized_view` definitions. This is how the §2 masks were applied.

## 4. ABAC design

**Constraint (verified 2026-12-04):** ABAC policy filters match **governed tags** only. All 122 governed tags in this workspace are system-namespace (`class.*`, `sap.*`, `ai.*`, `system.*`); the Phase-1 taxonomy tags are **free-form**, so they cannot be referenced in ABAC policies today.

Plan:
1. Create governed tags at catalog level: `data_classification`, `owner_team`, `layer`, `contains_pii`, `refresh_cadence`, `source_system` (value sets per framework §7).
2. Verify in dev how a governed tag coexists with existing same-name free-form assignments; re-apply values if needed and re-verify all 6 schemas + 46 tables still carry the taxonomy.
3. Layer grants as the primary access mechanism: `finance_bi_consumers` → SELECT on `gold`; `finance_analysts` → `gold` + `silver`; `data_engineers` → all layers.
4. ~~ABAC as the PII backstop (deny `SELECT` on `contains_pii='true'` tables to `finance_bi_consumers`)~~ — **not implementable today**: attempted 2026-12-05, error `UC_DENY_POLICY_UNSUPPORTED_PRIVILEGE` — DENY policies support only `MANAGE_ACCESS_CONTROL`, not `SELECT`. The PII control point is therefore the column masks (live) plus layer grants (blocked on account groups). Re-evaluate when Databricks expands DENY privileges. The governed tags from step 1 remain in place and usable for future policies.

## 5. Pre-BYOD cutover runbook (each step gated on approval)

1. **Blocked (partially done).** Workspace-local groups created 2026-12-05 via SCIM (`finance_bi_consumers`, `finance_analysts`, `data_engineers`) — but the account SCIM API is unreachable with workspace credentials (404), and UC GRANTs to workspace-local groups fail (`PRINCIPAL_DOES_NOT_EXIST`). An **account admin** must create the three groups at account level (the workspace-local ones can then be deleted). Groups also need members at cutover; the prod pipeline run-as SP must join `data_engineers`.
2. **Done (2026-12-05).** All 6 taxonomy keys promoted to governed tags with allowed values per framework §7; verified 320/320 schema+table assignments unchanged after promotion (backup: `solarafrica_finance.default.tag_backup_20261205`).
3. **Done (2026-12-05).** Mask support verified on a scratch MV (result in §3); 3 mask functions created; 6 column masks live on `bronze_raw.cust_table` + `silver.dim_customer` via the pipeline schema DDL.
4. **Blocked** on step 1 account groups (`finance_bi_consumers`→gold; `finance_analysts`→gold+silver; `data_engineers`→all data schemas).
5. **Blocked**: DENY policies support only `MANAGE_ACCESS_CONTROL` (see §4). Re-evaluate later.
6. **Open** (BYOD credentials pending): extend masks to newly landed contact columns (email/phone/bank — none exist today), update the bronze schema DDL for the real CustTable schema, run mask verification as a non-privileged principal, and run the audit pack; sign off.

## 6. Validation & audit

Audit pack (saved as query assets, both validated live 2026-12-05):
- **SolAfrica Finance Quarterly Audit - Catalog Actions 90d** — per principal × action on the catalog.
- **SolAfrica Finance Quarterly Audit - Denied or Failed Access 90d** — expects zero rows; investigate every hit.

Baseline observed 2026-12-05 (last 90 days): 242 catalog-scoped events; principals seen: the data owner, `System-User` (background tasks), and service principal `460340c6-0401-4845-b91e-f4fca675ad3a`; **0 denied/failed access events**. Re-run quarterly and diff against this baseline.

After masks are applied: `information_schema.column_masks` shows all 6 masks (verified 2026-12-05). Non-privileged verification (redacted values) still requires a test principal — pending with steps 1/6.

---

*Maintained alongside the governance framework in this repo. Dev implementation live as of 2026-12-05; remaining steps tracked in §5; update at BYOD go-live.*
