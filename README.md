# GHW Open Source Week: Tiger Data + Copilot Challenge Pack

Public showcase repository built during MLH Global Hack Week: Open Source Week (Dec 4-10, 2026), pairing TimescaleDB (`pg16`) time-series primitives with an open-source Copilot utility.

## Challenge Coverage

1. **Hypertables (`sql/01_hypertables.sql`)**: Partitions `sensor_data` (1-day chunks) and `crypto_ticks` (1-hour chunks) alongside relational metadata (`sensors`, `crypto_assets`).
2. **Continuous Aggregates (`sql/02_continuous_aggregates.sql`)**: Materializes `sensor_hourly_summary` and `one_min_candle` OHLCV buckets with automatic refresh policies.
3. **Simulated IoT Sensor Dataset (`sql/03_simulate_iot_sensors.sql`)**: Seeds 4 clinical/facility sensors and 48 hours of telemetry (`5,760+` rows) queried via continuous aggregates.
4. **Real-Time Financial Ingestion (`pipeline/ingest_financial.py`)**: Anchors live Coinbase public spot prices (zero-key default, with deterministic simulation fallback), writes ticks into `crypto_ticks`, refreshes `one_min_candle`, and exports `web/tiger_dashboard.html`.
5. **Simple Application with Copilot (`copilot_app/`)**: CLI (`dose_unit_converter.py`) and zero-dependency browser calculator (`index.html`) for IV infusion rates and dose-unit conversions.
6. **Live TimescaleDB CI (`.github/workflows/ci.yml`)**: Runs against `timescale/timescaledb-ha:pg16` with `REQUIRE_TIMESCALE=1`.

## Quickstart

```bash
uv venv --python 3.12
uv pip install -e ".[dev]"
ruff check .
pytest -v
```
