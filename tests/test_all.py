"""Unit and live TimescaleDB integration tests for ghw-tiger-copilot-pack."""

from __future__ import annotations

import os
from datetime import UTC, datetime

import psycopg
import pytest

from copilot_app.dose_unit_converter import compute_infusion_rate, convert_mg_to_mcg
from pipeline.ingest_financial import (
    ROOT,
    collect_dashboard_metrics,
    generate_tick_series,
    run_all,
    split_sql_statements,
)


def test_convert_mg_to_mcg():
    assert convert_mg_to_mcg(1.5) == 1500.0
    assert convert_mg_to_mcg(0.0) == 0.0
    with pytest.raises(ValueError):
        convert_mg_to_mcg(-1.0)


def test_compute_infusion_rate_and_validation():
    res = compute_infusion_rate(weight_kg=70.0, dose_mcg_kg_min=5.0, concentration_mg_ml=1.6)
    assert res.dose_mg_per_kg_hr == 0.3
    assert res.dose_mg_per_hr == 21.0
    assert res.rate_ml_per_hr == 13.12

    with pytest.raises(ValueError):
        compute_infusion_rate(weight_kg=0, dose_mcg_kg_min=5, concentration_mg_ml=1.6)
    with pytest.raises(ValueError):
        compute_infusion_rate(weight_kg=70, dose_mcg_kg_min=-1, concentration_mg_ml=1.6)
    with pytest.raises(ValueError):
        compute_infusion_rate(weight_kg=70, dose_mcg_kg_min=5, concentration_mg_ml=0)


def test_split_sql_statements_preserves_quotes():
    sql = """
    -- semi; in comment
    CREATE TABLE demo (note TEXT DEFAULT 'a;b');
    SELECT 1;
    """
    stmts = split_sql_statements(sql)
    assert len(stmts) == 2
    assert "'a;b'" in stmts[0]


def test_generate_tick_series_deterministic():
    ts = datetime(2026, 12, 5, 14, 0, tzinfo=UTC)
    ticks_a = generate_tick_series(num_ticks=30, now=ts)
    ticks_b = generate_tick_series(num_ticks=30, now=ts)
    assert ticks_a == ticks_b
    assert len(ticks_a) == 30


def _require_db() -> str:
    url = os.environ.get("DATABASE_URL", "")
    if not url:
        if os.environ.get("REQUIRE_TIMESCALE") == "1":
            pytest.fail("REQUIRE_TIMESCALE=1 set but DATABASE_URL is missing")
        pytest.skip("DATABASE_URL not set; skipping live TimescaleDB tests")
    return url


def test_live_timescaledb_hypertables_caggs_iot_and_candles(tmp_path):
    url = _require_db()
    metrics = run_all(url, live_quotes=False, num_ticks=60)
    names = {h["hypertable_name"] for h in metrics["hypertables"]}
    assert {"sensor_data", "crypto_ticks"}.issubset(names)
    caggs = {c["view_name"] for c in metrics["continuous_aggregates"]}
    assert {"sensor_hourly_summary", "one_min_candle"}.issubset(caggs)
    assert len(metrics["iot_summary"]) == 4
    assert sum(row["total_samples"] for row in metrics["iot_summary"]) >= 1000
    assert len(metrics["candles"]) >= 3

    with psycopg.connect(url) as conn:
        reloaded = collect_dashboard_metrics(conn)
    assert reloaded["candles"][0]["symbol"] in {"BTC/USD", "ETH/USD", "SOL/USD"}
    assert (ROOT / "web/tiger_dashboard.html").exists()
    assert (ROOT / "web/tiger_metrics.json").exists()
