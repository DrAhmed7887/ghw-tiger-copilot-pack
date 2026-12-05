-- Tiger Data Challenge 1: Hypertables (IoT sensors + real-time crypto ticks)
CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS sensors (
    id SERIAL PRIMARY KEY,
    type VARCHAR(50) NOT NULL,
    location VARCHAR(50) NOT NULL
);

CREATE TABLE IF NOT EXISTS sensor_data (
    time TIMESTAMPTZ NOT NULL,
    sensor_id INTEGER NOT NULL REFERENCES sensors(id),
    temperature DOUBLE PRECISION NOT NULL,
    cpu DOUBLE PRECISION NOT NULL
);

SELECT create_hypertable(
    'sensor_data',
    by_range('time', INTERVAL '1 day'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_sensor_data_sensor_time
    ON sensor_data (sensor_id, time DESC);

CREATE TABLE IF NOT EXISTS crypto_assets (
    symbol TEXT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS crypto_ticks (
    time TIMESTAMPTZ NOT NULL,
    symbol TEXT NOT NULL REFERENCES crypto_assets(symbol),
    price DOUBLE PRECISION NOT NULL,
    day_volume DOUBLE PRECISION NOT NULL
);

SELECT create_hypertable(
    'crypto_ticks',
    by_range('time', INTERVAL '1 hour'),
    if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS idx_crypto_ticks_symbol_time
    ON crypto_ticks (symbol, time DESC);
