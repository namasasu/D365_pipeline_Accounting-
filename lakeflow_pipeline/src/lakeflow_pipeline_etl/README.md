# lakeflow_pipeline_etl

Source code for the `d365_finance_etl` Spark Declarative Pipeline. See the
bundle-root `README.md` for the project overview and orchestration.

- `transformations/`: all dataset definitions, one file per dataset
  (`bronze/` → `silver/` → `gold/`; `bronze/_config.py` routes the source
  between synthetic data and BYOD).
- `tests/`: pytest suites for the SDP native testing framework
  (`testing.sources` in `resources/d365_finance_etl.pipeline.yml`); run via
  the editor **Run tests** button or the job's `run_tests` gate.
- `data_quality/`: `dq_runner.py` + `dq_rules.py` (203-rule declarative DQ
  catalog) executed by the `d365_finance_dq_tests` job.
- `ci/`: job-task runner scripts, currently `run_pipeline_tests.py` (the
  unit-test gate used by `d365_finance_daily_refresh`).
- `explorations/`: ad-hoc notebooks (synthetic data generators for the clean
  and messy stress-test datasets).

Syntax reference: https://docs.databricks.com/ldp/python-ref.html
