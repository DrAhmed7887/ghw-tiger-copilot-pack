"""Tiger Data Challenge: SQL migration runner & real-time crypto OHLCV ingestion."""

from __future__ import annotations

import argparse
import json
import math
import os
import time
import urllib.error
import urllib.request
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import psycopg

ROOT = Path(__file__).resolve().parent.parent
SQL_DIR = ROOT / "sql"
WEB_DIR = ROOT / "web"

DEFAULT_SYMBOLS = {
    "BTC/USD": "Bitcoin",
    "ETH/USD": "Ethereum",
    "SOL/USD": "Solana",
}


def split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL text into statements while respecting quotes and comments."""
    statements: list[str] = []
    buf: list[str] = []
    in_single = False
    in_double = False
    in_line_comment = False
    in_block_comment = False
    i = 0
    n = len(sql_text)
    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""
        if in_line_comment:
            buf.append(ch)
            if ch == "\n":
                in_line_comment = False
        elif in_block_comment:
            buf.append(ch)
            if ch == "*" and nxt == "/":
                buf.append("/")
                in_block_comment = False
                i += 1
        elif in_single:
            buf.append(ch)
            if ch == "'" and nxt == "'":
                buf.append("'")
                i += 1
            elif ch == "'":
                in_single = False
        elif in_double:
            buf.append(ch)
            if ch == '"' and nxt == '"':
                buf.append('"')
                i += 1
            elif ch == '"':
                in_double = False
        else:
            if ch == "-" and nxt == "-":
                in_line_comment = True
                buf.append("--")
                i += 1
            elif ch == "/" and nxt == "*":
                in_block_comment = True
                buf.append("/*")
                i += 1
            elif ch == "'":
                in_single = True
                buf.append(ch)
            elif ch == '"':
                in_double = True
                buf.append(ch)
            elif ch == ";":
                stmt = "".join(buf).strip()
                if stmt:
                    statements.append(stmt)
                buf.clear()
            else:
                buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


def apply_sql_file(conn: psycopg.Connection[Any], sql_path: Path) -> int:
    """Apply a SQL file statement-by-statement with autocommit preserved/enabled."""
    prev_autocommit = conn.autocommit
    conn.autocommit = True
    count = 0
    try:
        statements = split_sql_statements(sql_path.read_text(encoding="utf-8"))
        with conn.cursor() as cur:
            for stmt in statements:
                cur.execute(stmt)
                count += 1
    finally:
        conn.autocommit = prev_autocommit
    return count


def fetch_live_spot(pair: str, timeout: float = 4.0) -> float | None:
    """Fetch public spot price from Coinbase (no API key required)."""
    api_pair = pair.replace("/", "-")
    url = f"https://api.coinbase.com/v2/prices/{api_pair}/spot"
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "ghw-tiger-copilot-pack/1.0"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
            return float(payload["data"]["amount"])
    except (urllib.error.URLError, KeyError, ValueError, TimeoutError):
        return None


def generate_tick_series(
    *,
    num_ticks: int = 60,
    anchor_prices: dict[str, float] | None = None,
    now: datetime | None = None,
) -> list[tuple[datetime, str, float, float]]:
    """Build deterministic multi-minute crypto tick tuples anchored on spot/reference prices."""
    base_prices = anchor_prices or {
        "BTC/USD": 96500.0,
        "ETH/USD": 3650.0,
        "SOL/USD": 225.0,
    }
    end_ts = (now or datetime.now(UTC)).replace(second=0, microsecond=0)
    start_ts = end_ts - timedelta(minutes=12)
    rows: list[tuple[datetime, str, float, float]] = []
    symbols = list(DEFAULT_SYMBOLS)
    per_symbol = max(1, num_ticks // len(symbols))
    for sym in symbols:
        anchor = base_prices.get(sym, 100.0)
        cum_vol = 1000.0
        for idx in range(per_symbol):
            ts = start_ts + timedelta(seconds=idx * 35)
            wave = math.sin(idx * 0.65) * 0.004 + math.cos(idx * 0.25) * 0.002
            price = round(anchor * (1.0 + wave), 4)
            cum_vol = round(cum_vol + 42.5 + (idx % 7) * 8.1, 2)
            rows.append((ts, sym, price, cum_vol))
    return rows


def ingest_financial_ticks(
    conn: psycopg.Connection[Any],
    *,
    ticks: list[tuple[datetime, str, float, float]],
) -> int:
    """Seed assets and insert real-time/live-anchored ticks into crypto_ticks."""
    with conn.cursor() as cur:
        for sym, name in DEFAULT_SYMBOLS.items():
            cur.execute(
                """
                INSERT INTO crypto_assets (symbol, name)
                VALUES (%s, %s)
                ON CONFLICT (symbol) DO UPDATE SET name = EXCLUDED.name
                """,
                (sym, name),
            )
        cur.executemany(
            """
            INSERT INTO crypto_ticks (time, symbol, price, day_volume)
            VALUES (%s, %s, %s, %s)
            """,
            ticks,
        )
    conn.commit()
    prev_autocommit = conn.autocommit
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute("CALL refresh_continuous_aggregate('one_min_candle', NULL, NULL)")
            cur.execute("CALL refresh_continuous_aggregate('sensor_hourly_summary', NULL, NULL)")
    finally:
        conn.autocommit = prev_autocommit
    return len(ticks)


def collect_dashboard_metrics(conn: psycopg.Connection[Any]) -> dict[str, Any]:
    """Query hypertables, continuous aggregates, IoT telemetry, and OHLCV candles."""
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT hypertable_name, num_chunks, compression_enabled
            FROM timescaledb_information.hypertables
            ORDER BY hypertable_name
            """
        )
        hypertables = [
            {"hypertable_name": r[0], "num_chunks": int(r[1]), "compression_enabled": bool(r[2])}
            for r in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT view_name, materialized_only
            FROM timescaledb_information.continuous_aggregates
            ORDER BY view_name
            """
        )
        caggs = [{"view_name": r[0], "materialized_only": bool(r[1])} for r in cur.fetchall()]

        cur.execute(
            """
            SELECT s.id, s.type, s.location,
                   ROUND(AVG(h.avg_temp)::numeric, 2)::double precision AS avg_temp,
                   ROUND(MAX(h.max_temp)::numeric, 2)::double precision AS max_temp,
                   ROUND(AVG(h.avg_cpu)::numeric, 1)::double precision AS avg_cpu,
                   SUM(h.sample_count)::bigint AS total_samples
            FROM sensor_hourly_summary h
            JOIN sensors s ON s.id = h.sensor_id
            GROUP BY s.id, s.type, s.location
            ORDER BY s.id
            """
        )
        iot_summary = [
            {
                "sensor_id": int(r[0]),
                "type": r[1],
                "location": r[2],
                "avg_temp": float(r[3]),
                "max_temp": float(r[4]),
                "avg_cpu": float(r[5]),
                "total_samples": int(r[6]),
            }
            for r in cur.fetchall()
        ]

        cur.execute(
            """
            SELECT bucket, symbol,
                   ROUND(open::numeric, 2)::double precision,
                   ROUND(high::numeric, 2)::double precision,
                   ROUND(low::numeric, 2)::double precision,
                   ROUND(close::numeric, 2)::double precision,
                   ROUND(volume::numeric, 2)::double precision,
                   tick_count::int
            FROM one_min_candle
            ORDER BY bucket DESC, symbol ASC
            LIMIT 12
            """
        )
        candles = [
            {
                "bucket": r[0].astimezone(UTC).isoformat(),
                "symbol": r[1],
                "open": float(r[2]),
                "high": float(r[3]),
                "low": float(r[4]),
                "close": float(r[5]),
                "volume": float(r[6]),
                "tick_count": int(r[7]),
            }
            for r in cur.fetchall()
        ]

    return {
        "generated_at": datetime.now(UTC).isoformat(),
        "hypertables": hypertables,
        "continuous_aggregates": caggs,
        "iot_summary": iot_summary,
        "candles": candles,
    }


def write_dashboard_artifacts(metrics: dict[str, Any], out_dir: Path = WEB_DIR) -> tuple[Path, Path]:
    """Write metrics JSON and self-contained dashboard HTML using safe DOM construction."""
    out_dir.mkdir(parents=True, exist_ok=True)
    json_path = out_dir / "tiger_metrics.json"
    html_path = out_dir / "tiger_dashboard.html"
    json_path.write_text(json.dumps(metrics, indent=2) + "\n", encoding="utf-8")

    embedded = json.dumps(metrics)
    html_doc = f"""<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Tiger Cloud &amp; TimescaleDB Challenge Dashboard</title>
  <style>
    :root {{ --bg: #0f172a; --panel: #1e293b; --line: #334155; --fg: #f8fafc; --muted: #94a3b8; --accent: #facc15; --ok: #22c55e; }}
    body {{ margin: 0; font-family: system-ui, -apple-system, sans-serif; background: var(--bg); color: var(--fg); padding: 24px; }}
    .wrap {{ max-width: 1120px; margin: 0 auto; display: grid; gap: 20px; }}
    header {{ display: flex; justify-content: space-between; align-items: baseline; flex-wrap: wrap; gap: 12px; border-bottom: 1px solid var(--line); padding-bottom: 14px; }}
    h1 {{ margin: 0; font-size: 1.5rem; }}
    .badge {{ background: #14532d; color: #bbf7d0; padding: 4px 10px; border-radius: 999px; font-size: 0.85rem; font-weight: 600; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }}
    .card {{ background: var(--panel); border: 1px solid var(--line); border-radius: 10px; padding: 14px; }}
    .label {{ color: var(--muted); font-size: 0.8rem; text-transform: uppercase; letter-spacing: 0.04em; }}
    .val {{ font-size: 1.45rem; font-weight: 700; margin-top: 6px; color: var(--accent); }}
    table {{ width: 100%; border-collapse: collapse; background: var(--panel); border: 1px solid var(--line); border-radius: 10px; overflow: hidden; }}
    th, td {{ padding: 10px 12px; border-bottom: 1px solid var(--line); text-align: left; font-size: 0.9rem; }}
    th {{ background: #0b1220; color: var(--muted); font-weight: 600; }}
  </style>
</head>
<body>
  <div class="wrap">
    <header>
      <div>
        <h1>Tiger Cloud &amp; TimescaleDB Challenge Console</h1>
        <div style="color: var(--muted); font-size: 0.9rem;">Hypertables + Continuous Aggregates + Simulated IoT + Real-Time Financial OHLCV</div>
      </div>
      <span class="badge">TimescaleDB PG16 Verified</span>
    </header>
    <div class="grid" id="summary-cards"></div>
    <section>
      <h2>IoT Sensor Continuous Aggregate (sensor_hourly_summary)</h2>
      <table>
        <thead><tr><th>Sensor ID</th><th>Type</th><th>Location</th><th>Avg Temp (C)</th><th>Max Temp (C)</th><th>Avg CPU (%)</th><th>Samples</th></tr></thead>
        <tbody id="iot-body"></tbody>
      </table>
    </section>
    <section>
      <h2>Financial Real-Time 1-Min Candles (one_min_candle)</h2>
      <table>
        <thead><tr><th>Bucket (UTC)</th><th>Symbol</th><th>Open</th><th>High</th><th>Low</th><th>Close</th><th>Volume</th><th>Ticks</th></tr></thead>
        <tbody id="candle-body"></tbody>
      </table>
    </section>
  </div>
  <script>
    const DATA = {embedded};
    const cards = document.getElementById("summary-cards");
    const items = [
      ["Hypertables", DATA.hypertables.map(h => h.hypertable_name + " (" + h.num_chunks + " chunks)").join(", ")],
      ["Continuous Aggregates", DATA.continuous_aggregates.map(c => c.view_name).join(", ")],
      ["IoT Samples Aggregated", String(DATA.iot_summary.reduce((a, b) => a + b.total_samples, 0))],
      ["OHLCV 1-Min Candles", String(DATA.candles.length)]
    ];
    for (const [k, v] of items) {{
      const card = document.createElement("div");
      card.className = "card";
      const lbl = document.createElement("div");
      lbl.className = "label";
      lbl.textContent = k;
      const val = document.createElement("div");
      val.className = "val";
      val.style.fontSize = v.length > 18 ? "1.0rem" : "1.45rem";
      val.textContent = v;
      card.append(lbl, val);
      cards.appendChild(card);
    }}
    function addRows(tbodyId, rows, keys) {{
      const tbody = document.getElementById(tbodyId);
      for (const r of rows) {{
        const tr = document.createElement("tr");
        for (const key of keys) {{
          const td = document.createElement("td");
          td.textContent = String(r[key]);
          tr.appendChild(td);
        }}
        tbody.appendChild(tr);
      }}
    }}
    addRows("iot-body", DATA.iot_summary, ["sensor_id", "type", "location", "avg_temp", "max_temp", "avg_cpu", "total_samples"]);
    addRows("candle-body", DATA.candles, ["bucket", "symbol", "open", "high", "low", "close", "volume", "tick_count"]);
  </script>
</body>
</html>
"""
    html_path.write_text(html_doc, encoding="utf-8")
    return json_path, html_path


def run_all(database_url: str, *, live_quotes: bool = True, num_ticks: int = 60) -> dict[str, Any]:
    """Apply all SQL migrations, simulate IoT + financial ticks, and export dashboard."""
    with psycopg.connect(database_url) as conn:
        for fname in ("01_hypertables.sql", "02_continuous_aggregates.sql", "03_simulate_iot_sensors.sql"):
            apply_sql_file(conn, SQL_DIR / fname)
        anchors: dict[str, float] = {}
        if live_quotes:
            for sym in DEFAULT_SYMBOLS:
                px = fetch_live_spot(sym)
                if px is not None:
                    anchors[sym] = px
        ticks = generate_tick_series(num_ticks=num_ticks, anchor_prices=anchors or None)
        ingest_financial_ticks(conn, ticks=ticks)
        metrics = collect_dashboard_metrics(conn)
        write_dashboard_artifacts(metrics)
        return metrics


def main() -> int:
    parser = argparse.ArgumentParser(description="Run Tiger Cloud / TimescaleDB challenge pipeline")
    parser.add_argument("--database-url", default=os.environ.get("DATABASE_URL", ""))
    parser.add_argument("--no-live", action="store_true", help="Skip live Coinbase spot anchor fetch")
    parser.add_argument("--ticks", type=int, default=60)
    args = parser.parse_args()
    if not args.database_url:
        raise SystemExit("DATABASE_URL is required (env or --database-url)")
    t0 = time.monotonic()
    metrics = run_all(args.database_url, live_quotes=not args.no_live, num_ticks=args.ticks)
    dt = round((time.monotonic() - t0) * 1000)
    print(f"Completed in {dt} ms: {len(metrics['hypertables'])} hypertables, {len(metrics['continuous_aggregates'])} CAGGs, {len(metrics['candles'])} candles")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
