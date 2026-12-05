"""Suite 1 - silver.dim_currency: FX rate source precedence and enrichment.

Logic under test (transformations/silver/dimensions/dim_currency.py):
  - USD base currency      -> rate 1.0, source BASE
  - live API rate present  -> source LiveAPI (takes precedence over D365)
  - D365 only              -> latest rate per currency by VALIDFROM, source D365
  - no rate anywhere       -> rate 1.0, source DEFAULT, null rate date
  - D365 codes are trimmed + uppercased
  - enrichment: names/symbols, is_reporting_currency, Major/Regional type
"""

from datetime import date

from pyspark.pipelines.testing import TestPipeline, test_spark  # noqa: F401

CATALOG = "solarafrica_finance"
test_pipeline = TestPipeline.active()

DIM_CURRENCY = f"{CATALOG}.silver.dim_currency"

EXPECTED_FIELDS = {
    "currency_code",
    "currency_name",
    "currency_symbol",
    "is_reporting_currency",
    "currency_type",
    "decimal_places",
    "exchange_rate_to_usd",
    "exchange_rate_date",
    "exchange_rate_source",
}


def _d365_rates():
    """D365 bronze rows: (FROM, TO, rate, valid_from)."""
    return [
        # ZAR: two dated rates - the later VALIDFROM must win on the D365 path
        ("ZAR", "USD", 19.0, date(2026, 1, 1)),
        ("ZAR", "USD", 18.5, date(2026, 6, 1)),
        # NGN: two dated rates, no API rate - exercises the latest-rate window
        ("NGN", "USD", 1550.0, date(2026, 1, 1)),
        ("NGN", "USD", 1500.0, date(2026, 6, 1)),
        # BWP: single D365 rate, not in the API mock
        ("BWP", "USD", 11.0, date(2026, 6, 1)),
        # lowercase + padded code must normalize to ZWL
        (" zwl ", "USD", 30.0, date(2026, 6, 1)),
        # XXX appears only as a TO currency of a non-USD pair -> no rate anywhere
        ("ZAR", "XXX", 2.0, date(2026, 6, 1)),
        # reverse pair: USD appears as a FROM currency (its rate to USD is not used)
        ("USD", "ZAR", 0.05, date(2026, 6, 1)),
    ]


def _api_rates():
    """Live API bronze rows: (FROM, rate, valid_from)."""
    return [
        # API rate must beat the latest D365 ZAR rate (18.5)
        ("ZAR", 18.75, date(2026, 12, 4)),
        # EUR exists only in the API mock
        ("EUR", 0.92, date(2026, 12, 4)),
    ]


def _run_dim_currency(test_spark, mock_d365_rates, mock_api_rates):
    mock_d365_rates(_d365_rates())
    mock_api_rates(_api_rates())
    status = test_pipeline.run(test_spark, {DIM_CURRENCY})
    assert status.is_success, getattr(status, "error_message", None)
    return test_spark.table(DIM_CURRENCY)


def test_fx_source_precedence(test_spark, mock_d365_rates, mock_api_rates):
    """Rate value + source label follow BASE > LiveAPI > D365 > DEFAULT."""
    out = _run_dim_currency(test_spark, mock_d365_rates, mock_api_rates)
    by_code = {r["currency_code"]: r for r in out.collect()}

    expected = {
        "USD": (1.0, "BASE"),
        "ZAR": (18.75, "LiveAPI"),  # API beats latest D365 rate
        "EUR": (0.92, "LiveAPI"),
        "NGN": (1500.0, "D365"),  # latest of the two dated D365 rates
        "BWP": (11.0, "D365"),
        "ZWL": (30.0, "D365"),  # lowercase + padded D365 code normalized
        "XXX": (1.0, "DEFAULT"),  # currency with no rate in either source
    }
    assert set(by_code) == set(expected), f"unexpected currencies: {sorted(by_code)}"
    for code, (rate, source) in expected.items():
        row = by_code[code]
        assert row["exchange_rate_to_usd"] == rate, (
            f"{code}: rate {row['exchange_rate_to_usd']} != {rate}"
        )
        assert row["exchange_rate_source"] == source, (
            f"{code}: source {row['exchange_rate_source']} != {source}"
        )


def test_rate_date_follows_source(test_spark, mock_d365_rates, mock_api_rates):
    """exchange_rate_date comes from whichever source supplied the rate."""
    out = _run_dim_currency(test_spark, mock_d365_rates, mock_api_rates)
    by_code = {r["currency_code"]: r for r in out.collect()}

    assert by_code["ZAR"]["exchange_rate_date"] == date(2026, 12, 4)  # API date
    assert by_code["NGN"]["exchange_rate_date"] == date(2026, 6, 1)  # latest D365 date
    assert by_code["XXX"]["exchange_rate_date"] is None  # DEFAULT has no date


def test_no_missing_rates(test_spark, mock_d365_rates, mock_api_rates):
    """Every currency row has a positive, non-null rate (DEFAULT fills gaps)."""
    out = _run_dim_currency(test_spark, mock_d365_rates, mock_api_rates)
    assert out.count() == 7
    assert out.filter("exchange_rate_to_usd IS NULL OR exchange_rate_to_usd <= 0").count() == 0


def test_enrichment_columns(test_spark, mock_d365_rates, mock_api_rates):
    """Reporting flag, currency type, decimal places, names, and schema."""
    out = _run_dim_currency(test_spark, mock_d365_rates, mock_api_rates)
    by_code = {r["currency_code"]: r for r in out.collect()}

    assert by_code["USD"]["is_reporting_currency"] is True
    assert (
        out.filter("is_reporting_currency").select("currency_code").collect()
        == out.filter("currency_code = 'USD'").select("currency_code").collect()
    )
    assert by_code["EUR"]["currency_type"] == "Major"
    assert by_code["EUR"]["currency_name"] == "Euro"
    assert by_code["ZAR"]["currency_name"] == "South African Rand"
    assert by_code["NGN"]["decimal_places"] == 0
    assert by_code["ZAR"]["decimal_places"] == 2

    actual_fields = {f.name for f in out.schema.fields}
    assert actual_fields == EXPECTED_FIELDS, f"schema drift: {actual_fields ^ EXPECTED_FIELDS}"
