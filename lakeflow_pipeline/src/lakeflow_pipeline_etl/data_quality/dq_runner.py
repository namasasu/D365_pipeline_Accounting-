"""
DQ Test Runner - D365 F&O Finance Platform
============================================

Executes the rule catalog in dq_rules.py after every pipeline run and writes:
  - solarafrica_finance.data_quality.dq_test_results  (one row per rule per run)
  - solarafrica_finance.data_quality.dq_run_summary    (one row per run + scores)

Blocking semantics (approved design 2026-12-06): if any CRITICAL rule fails -
or a HIGH rule fails for the ESCALATION_CONSECUTIVE_FAILURES-th consecutive
run - the runner raises, so the job run terminates FAILED, the on-failure
email fires, and dq_run_summary.overall_status records the pipeline output as
untrusted. DQ_ENFORCE_BLOCKING=false switches to observe-only mode.

Runs as a python_file_task on serverless compute (job d365_finance_dq_tests).
Pure Spark execution: every check is an aggregate SQL pushdown; only the final
~150 scalar rule results are handled on the driver for scoring.
"""

import inspect
import os
import sys
from datetime import datetime, timezone

# The serverless spark_python_task runs this file through exec(compile(...)),
# which does not define __file__; the module frame's co_filename carries the
# same absolute workspace path, so use it as the fallback for the sys.path
# bootstrap that makes the sibling dq_rules module importable.
_RUNNER_FILE = globals().get("__file__") or inspect.currentframe().f_code.co_filename
sys.path.insert(0, os.path.dirname(os.path.abspath(_RUNNER_FILE)))

from dq_rules import (  # noqa: E402
    CATALOG, RESULTS_TABLE, SUMMARY_TABLE, FRESHNESS_SLA_HOURS,
    GOLD_FRESHNESS_PROXY, GOLD_FRESHNESS_PROXY_FILTER, SEVERITY_WEIGHTS,
    LAYER_WEIGHTS, SCORE_TARGET,
    ESCALATION_CONSECUTIVE_FAILURES, TS_COL, DATASETS, RECON_RULES,
)

from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402
from pyspark.sql.types import (  # noqa: E402
    BooleanType, DoubleType, IntegerType, MapType, StringType, StructField,
    StructType, TimestampType,
)

spark = SparkSession.builder.getOrCreate()

RUN_STARTED_AT = datetime.now(timezone.utc)
RUN_ID = RUN_STARTED_AT.strftime("dq_%Y%m%d_%H%M%S")
ENFORCE_BLOCKING = os.environ.get("DQ_ENFORCE_BLOCKING", "true").strip().lower() != "false"

RESULTS_SCHEMA_SPEC = StructType([
    StructField("run_id", StringType(), False),
    StructField("rule_id", StringType(), False),
    StructField("dataset", StringType(), False),
    StructField("layer", StringType(), False),
    StructField("dimension", StringType(), False),
    StructField("severity", StringType(), False),
    StructField("status", StringType(), False),
    StructField("actual_value", StringType(), True),
    StructField("threshold", StringType(), False),
    StructField("framework_ref", StringType(), True),
    StructField("checked_at", TimestampType(), False),
])

SUMMARY_SCHEMA_SPEC = StructType([
    StructField("run_id", StringType(), False),
    StructField("run_started_at", TimestampType(), False),
    StructField("rules_total", IntegerType(), False),
    StructField("rules_passed", IntegerType(), False),
    StructField("rules_failed", IntegerType(), False),
    StructField("rules_skipped", IntegerType(), False),
    StructField("critical_failures", IntegerType(), False),
    StructField("escalated_to_critical", IntegerType(), False),
    StructField("score_pct", DoubleType(), False),
    StructField("layer_scores", MapType(StringType(), DoubleType()), False),
    StructField("overall_status", StringType(), False),
    StructField("enforce_blocking", BooleanType(), False),
])


def _full(layer, name):
    return f"{CATALOG}.{layer}.{name}"


def _scalar(sql):
    """Execute a query that returns exactly one row/column and return its value."""
    row = spark.sql(sql).collect()
    if not row:
        raise RuntimeError(f"DQ query returned no rows: {sql[:200]}")
    return row[0][0]


def ensure_storage():
    """Idempotently create the results schema and tables (owned by this job, not the pipeline)."""
    # Existence pre-check instead of CREATE SCHEMA IF NOT EXISTS: in the serverless
    # spark_python_task environment the driver still issues a raw createSchema call
    # for the IF NOT EXISTS form, which Unity Catalog fails with SCHEMA_ALREADY_EXISTS
    # on every run (audit finding A1-1, docs/audit-findings.md). Checking first never
    # emits the doomed call. CREATE TABLE IF NOT EXISTS does not have this problem.
    schema_exists = _scalar(
        f"SELECT COUNT(*) FROM {CATALOG}.information_schema.schemata "
        f"WHERE catalog_name = '{CATALOG}' AND schema_name = 'data_quality'")
    if not schema_exists:
        spark.sql(f"CREATE SCHEMA {CATALOG}.data_quality "
                  "COMMENT 'Post-pipeline data-quality test results (docs/data-quality-test-model.md)'")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {RESULTS_TABLE} (
            run_id STRING COMMENT 'DQ run identifier (dq_YYYYmmdd_HHMMSS)',
            rule_id STRING COMMENT 'Unique rule identifier (dataset.RULE)',
            dataset STRING COMMENT 'Fully qualified table the rule checked',
            layer STRING COMMENT 'bronze_raw | silver | gold',
            dimension STRING COMMENT 'completeness | validity | uniqueness | referential | freshness | consistency',
            severity STRING COMMENT 'CRITICAL | HIGH | WARN',
            status STRING COMMENT 'PASSED | FAILED | SKIPPED',
            actual_value STRING COMMENT 'Observed metric value',
            threshold STRING COMMENT 'Pass condition description',
            framework_ref STRING COMMENT 'Governance framework clause implemented',
            checked_at TIMESTAMP COMMENT 'Evaluation time (UTC)'
        )
    """)
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SUMMARY_TABLE} (
            run_id STRING COMMENT 'DQ run identifier',
            run_started_at TIMESTAMP COMMENT 'Run start (UTC)',
            rules_total INT,
            rules_passed INT,
            rules_failed INT,
            rules_skipped INT,
            critical_failures INT COMMENT 'CRITICAL rules failed (incl. escalations)',
            escalated_to_critical INT COMMENT 'HIGH rules escalated after consecutive failures',
            score_pct DOUBLE COMMENT 'Weighted quality score (target >= 95)',
            layer_scores MAP<STRING, DOUBLE> COMMENT 'Per-layer weighted score',
            overall_status STRING COMMENT 'PASSED | FAILED | OBSERVED',
            enforce_blocking BOOLEAN COMMENT 'Whether blocking was armed for this run'
        )
    """)


def vitals(layer, name, pk_cols, ts_col):
    """One aggregate query per table: row count, PK nulls/dups, ts nulls, newest ts."""
    table = _full(layer, name)
    if pk_cols:
        pk_expr = ", ".join(pk_cols)
        null_cond = " OR ".join(f"{c} IS NULL" for c in pk_cols)
        pk_nulls = f"COALESCE(SUM(CASE WHEN {null_cond} THEN 1 ELSE 0 END), 0)"
        pk_dups = (f"GREATEST(COUNT(*) - COUNT(DISTINCT {pk_expr}) - COALESCE("
                   f"SUM(CASE WHEN {null_cond} THEN 1 ELSE 0 END), 0), 0)")
    else:
        pk_nulls, pk_dups = "CAST(0 AS BIGINT)", "CAST(0 AS BIGINT)"
    if ts_col:
        ts_nulls = f"COALESCE(SUM(CASE WHEN {ts_col} IS NULL THEN 1 ELSE 0 END), 0)"
        max_ts = f"MAX({ts_col})"
    else:
        ts_nulls, max_ts = "CAST(0 AS BIGINT)", "CAST(NULL AS TIMESTAMP)"
    row = spark.sql(
        f"SELECT COUNT(*) AS row_count, {pk_nulls} AS pk_nulls, {pk_dups} AS pk_dups, "
        f"{ts_nulls} AS ts_nulls, {max_ts} AS max_ts FROM {table}"
    ).collect()[0]
    return row


def hours_since(ts):
    if ts is None:
        return None
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (RUN_STARTED_AT - ts).total_seconds() / 3600.0


def orphan_count(layer, name, col, dim_table, dim_col):
    return _scalar(
        f"SELECT COUNT(*) FROM {_full(layer, name)} f "
        f"LEFT JOIN {_full(layer, dim_table)} d ON f.{col} = d.{dim_col} "
        f"WHERE f.{col} IS NOT NULL AND d.{dim_col} IS NULL"
    )


def date_fk_count(layer, name, col):
    return _scalar(
        f"SELECT COUNT(*) FROM {_full(layer, name)} f "
        f"LEFT JOIN {_full(layer, 'dim_date')} d ON f.{col} = TO_DATE(d.full_date) "
        f"WHERE f.{col} IS NOT NULL AND d.full_date IS NULL"
    )


def eval_extra(rule, layer, name):
    """Evaluate an explicit scalar rule. Pass conditions: violations==0 (default),
    pass_if_le, or pass_if_ge."""
    value = _scalar(rule["sql"])
    value = float(value) if value is not None else None
    if value is None:
        return False, "NULL", rule.get("threshold", "0 violations")
    if "pass_if_le" in rule:
        return (value <= rule["pass_if_le"], f"{value:.6g}",
                rule.get("threshold", f"≤ {rule['pass_if_le']}"))
    if "pass_if_ge" in rule:
        return (value >= rule["pass_if_ge"], f"{value:.6g}",
                rule.get("threshold", f"≥ {rule['pass_if_ge']}"))
    return value == 0, f"{value:.6g}", rule.get("threshold", "0 violations")


def evaluate_dataset(ds, gold_fresh_hours, results):
    layer, name = ds["layer"], ds["name"]
    dataset_label = f"{layer}.{name}"
    pk_cols = ds.get("pk") or None
    ts_col = ds.get("ts", TS_COL)
    v = vitals(layer, name, pk_cols, ts_col)
    now = RUN_STARTED_AT

    def add(rule_id, dimension, severity, status, actual, threshold, ref):
        results.append(dict(
            run_id=RUN_ID, rule_id=f"{dataset_label}.{rule_id}", dataset=_full(layer, name),
            layer=layer, dimension=dimension, severity=severity, status=status,
            actual_value=None if actual is None else str(actual), threshold=threshold,
            framework_ref=ref, checked_at=now,
        ))

    # --- Vitals (one shared aggregate query) ----------------------------------
    # Placeholder datasets (empty by design until BYOD lands real data) get their
    # existence/freshness rules marked SKIPPED - never silently passed, excluded
    # from scoring - while FK/domain rules stay armed for the first real rows.
    placeholder = ds.get("placeholder", False)
    add("ROW-COUNT", "completeness", "HIGH",
        "SKIPPED" if placeholder else ("PASSED" if v.row_count > 0 else "FAILED"),
        "placeholder - empty until BYOD" if placeholder else v.row_count, "> 0 rows",
        "§6 dead-extract detection")
    if pk_cols:
        add("PK-NULL", "completeness", "CRITICAL",
            "PASSED" if v.pk_nulls == 0 else "FAILED", v.pk_nulls, "0 NULL keys",
            "§6 non-null primary keys")
        add("PK-DUP", "uniqueness", "CRITICAL",
            "PASSED" if v.pk_dups == 0 else "FAILED", v.pk_dups, "0 duplicate keys",
            "§6 primary-key uniqueness")
    if ts_col:
        add("TS-NULL", "completeness", "HIGH",
            "PASSED" if v.ts_nulls == 0 else "FAILED", v.ts_nulls, "0 NULL ingestion timestamps",
            "§6 bronze/silver ingestion rule")

    # --- Freshness (layer SLA) -------------------------------------------------
    if layer == "gold":
        hrs = gold_fresh_hours
        add("GD-FRESH", "freshness", "CRITICAL",
            "PASSED" if (hrs is not None and hrs <= FRESHNESS_SLA_HOURS[layer]) else "FAILED",
            None if hrs is None else round(hrs, 2),
            f"≤ {FRESHNESS_SLA_HOURS[layer]}h via silver proxy (gold has no ts column)",
            "§6 quality SLA per layer")
    elif ts_col and not placeholder:
        hrs = hours_since(v.max_ts)
        add("FRESH", "freshness", "CRITICAL",
            "PASSED" if (hrs is not None and hrs <= FRESHNESS_SLA_HOURS[layer]) else "FAILED",
            None if hrs is None else round(hrs, 2),
            f"≤ {FRESHNESS_SLA_HOURS[layer]}h since MAX({ts_col})",
            "§6 quality SLA per layer")

    # --- Row-count floor -------------------------------------------------------
    if "row_floor" in ds:
        floor, sev = ds["row_floor"]
        add("ROW-FLOOR", "completeness", sev,
            "PASSED" if v.row_count >= floor else "FAILED", v.row_count, f"≥ {floor} rows",
            "§6 row-count floor (verified baseline)")

    # --- Referential integrity (facts → dims) ---------------------------------
    for col, dim_table, dim_col in ds.get("fks", []):
        orphans = orphan_count(layer, name, col, dim_table, dim_col)
        add(f"ORPHAN-{col}", "referential", "CRITICAL",
            "PASSED" if orphans == 0 else "FAILED", orphans,
            f"0 orphan {col} not in {dim_table}.{dim_col}", "§6 referential integrity")
    for col in ds.get("date_fks", []):
        missing = date_fk_count(layer, name, col)
        add(f"DATE-FK-{col}", "referential", "HIGH",
            "PASSED" if missing == 0 else "FAILED", missing,
            f"0 {col} values missing from dim_date", "§6 referential integrity")

    # --- Explicit extra rules --------------------------------------------------
    for rule in ds.get("extras", []):
        passed, actual, threshold = eval_extra(rule, layer, name)
        results.append(dict(
            run_id=RUN_ID, rule_id=f"{dataset_label}.{rule['id']}", dataset=_full(layer, name),
            layer=layer, dimension=rule["dimension"], severity=rule["severity"],
            status="PASSED" if passed else "FAILED", actual_value=actual,
            threshold=threshold, framework_ref=rule["framework_ref"], checked_at=now,
        ))


def evaluate_recon(results):
    for rule in RECON_RULES:
        value = _scalar(rule["sql"])
        value = float(value) if value is not None else None
        passed = value is not None and value <= rule["pass_if_le"]
        results.append(dict(
            run_id=RUN_ID, rule_id=rule["id"], dataset=f"{CATALOG}.{rule['dataset']}",
            layer=rule["layer"], dimension=rule["dimension"], severity=rule["severity"],
            status="PASSED" if passed else "FAILED",
            actual_value=None if value is None else f"{value:.6g}",
            threshold=rule["threshold"], framework_ref=rule["framework_ref"],
            checked_at=RUN_STARTED_AT,
        ))


def write_results(results):
    df = spark.createDataFrame(results, schema=RESULTS_SCHEMA_SPEC)
    df.createOrReplaceTempView("dq_results_src")
    spark.sql(f"""
        MERGE INTO {RESULTS_TABLE} t
        USING dq_results_src s
          ON t.run_id = s.run_id AND t.rule_id = s.rule_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def compute_scores(results):
    """Dataset score = weighted pass rate; layer = mean of datasets; overall = layer weights."""
    by_dataset = {}
    for r in results:
        by_dataset.setdefault(r["dataset"], []).append(r)
    dataset_scores, layer_members = {}, {}
    for dataset, rules in by_dataset.items():
        active = [r for r in rules if r["status"] != "SKIPPED"]
        if not active:
            continue
        total_w = sum(SEVERITY_WEIGHTS.get(r["severity"], 1) for r in active)
        passed_w = sum(SEVERITY_WEIGHTS.get(r["severity"], 1) for r in active if r["status"] == "PASSED")
        score = 100.0 * passed_w / total_w if total_w else 100.0
        dataset_scores[dataset] = score
        layer_members.setdefault(rules[0]["layer"], []).append(score)
    layer_scores = {layer: sum(scores) / len(scores)
                    for layer, scores in layer_members.items() if scores}
    overall = sum(LAYER_WEIGHTS.get(layer, 0) * score for layer, score in layer_scores.items()) \
        / sum(LAYER_WEIGHTS.get(layer, 0) for layer in layer_scores)
    return dataset_scores, layer_scores, overall


def find_escalations(results):
    """HIGH rules failing for the Nth consecutive run (incl. this one) are treated as CRITICAL."""
    failed_high = sorted({r["rule_id"] for r in results
                          if r["severity"] == "HIGH" and r["status"] == "FAILED"})
    if not failed_high:
        return []
    ids = ", ".join(f"'{r}'" for r in failed_high)
    history = spark.sql(
        f"SELECT rule_id, status FROM {RESULTS_TABLE} "
        f"WHERE rule_id IN ({ids}) AND run_id <> '{RUN_ID}' "
        f"ORDER BY checked_at DESC"
    ).collect()
    streaks, broken = {}, set()
    for row in history:  # newest first: count consecutive FAILED from the top
        rid, status = row["rule_id"], row["status"]
        if rid in broken:
            continue
        if status == "FAILED":
            streaks[rid] = streaks.get(rid, 0) + 1
        else:
            broken.add(rid)  # streak ended; ignore older runs for this rule
    need_prior = ESCALATION_CONSECUTIVE_FAILURES - 1
    return [rid for rid, n in streaks.items() if n >= need_prior]


def write_summary(results, critical_failures, escalated, score_pct, layer_scores, overall_status):
    df = spark.createDataFrame([dict(
        run_id=RUN_ID, run_started_at=RUN_STARTED_AT,
        rules_total=len(results),
        rules_passed=sum(1 for r in results if r["status"] == "PASSED"),
        rules_failed=sum(1 for r in results if r["status"] == "FAILED"),
        rules_skipped=sum(1 for r in results if r["status"] == "SKIPPED"),
        critical_failures=critical_failures, escalated_to_critical=len(escalated),
        score_pct=round(score_pct, 2),
        layer_scores={k: round(v, 2) for k, v in layer_scores.items()},
        overall_status=overall_status, enforce_blocking=ENFORCE_BLOCKING,
    )], schema=SUMMARY_SCHEMA_SPEC)
    df.createOrReplaceTempView("dq_summary_src")
    spark.sql(f"""
        MERGE INTO {SUMMARY_TABLE} t
        USING dq_summary_src s
          ON t.run_id = s.run_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def main():
    print(f"[DQ] run_id={RUN_ID} enforce_blocking={ENFORCE_BLOCKING}")
    ensure_storage()

    # Gold freshness proxy: computed once, reused for every gold dataset.
    # Partition-pruned scan - see dq_rules.GOLD_FRESHNESS_PROXY_FILTER
    # (Query Insights 2026-12-06: posting_year filter keeps the scan off the
    # full 36-partition history without changing MAX(_ingestion_timestamp)).
    proxy_layer, proxy_table, proxy_ts = GOLD_FRESHNESS_PROXY
    gold_fresh_hours = hours_since(_scalar(
        f"SELECT MAX({proxy_ts}) FROM {_full(proxy_layer, proxy_table)} "
        f"WHERE {GOLD_FRESHNESS_PROXY_FILTER}"))

    results = []
    for ds in DATASETS:
        evaluate_dataset(ds, gold_fresh_hours, results)
    evaluate_recon(results)

    write_results(results)
    escalated = find_escalations(results)

    _, layer_scores, score_pct = compute_scores(results)
    critical_failures = sum(1 for r in results
                            if r["severity"] == "CRITICAL" and r["status"] == "FAILED") \
        + len(escalated)

    if critical_failures > 0:
        overall_status = "FAILED" if ENFORCE_BLOCKING else "OBSERVED"
    elif score_pct < SCORE_TARGET:
        overall_status = "FAILED" if ENFORCE_BLOCKING else "OBSERVED"
    else:
        overall_status = "PASSED"

    write_summary(results, critical_failures, escalated, score_pct, layer_scores, overall_status)

    # Human-readable run output
    print(f"[DQ] rules={len(results)} "
          f"passed={sum(1 for r in results if r['status'] == 'PASSED')} "
          f"failed={sum(1 for r in results if r['status'] == 'FAILED')} "
          f"critical_failures={critical_failures} score={score_pct:.1f} "
          f"status={overall_status}")
    for layer, score in sorted(layer_scores.items()):
        print(f"[DQ] layer_score {layer}: {score:.1f}")
    failed = [r for r in results if r["status"] == "FAILED"]
    if failed:
        print("[DQ] FAILED RULES:")
        for r in failed:
            print(f"[DQ]   {r['severity']:8s} {r['rule_id']}: "
                  f"actual={r['actual_value']} threshold={r['threshold']}")

    if critical_failures > 0 and ENFORCE_BLOCKING:
        failed_critical = [r["rule_id"] for r in results
                            if r["severity"] == "CRITICAL" and r["status"] == "FAILED"]
        raise RuntimeError(
            f"DQ BLOCKED: {critical_failures} critical failure(s). "
            f"Critical rules: {failed_critical}. Escalated (>= {ESCALATION_CONSECUTIVE_FAILURES} "
            f"consecutive failures): {escalated}. Pipeline output marked untrusted - "
            f"see {RESULTS_TABLE} run_id={RUN_ID}.")
    if critical_failures > 0:
        print(f"[DQ] OBSERVE MODE: {critical_failures} critical failure(s) recorded, not blocking.")
    return results


if __name__ == "__main__":
    main()
