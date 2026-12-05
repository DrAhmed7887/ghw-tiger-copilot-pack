-- Tiger Data Challenge 3: Simulate IoT sensor dataset
INSERT INTO sensors (id, type, location) VALUES
    (1, 'thermostat', 'ward-a'),
    (2, 'cold-chain', 'pharmacy-fridge'),
    (3, 'air-quality', 'icu-bay-2'),
    (4, 'edge-gateway', 'server-rack-1')
ON CONFLICT (id) DO NOTHING;

SELECT setval(pg_get_serial_sequence('sensors', 'id'), COALESCE((SELECT MAX(id) FROM sensors), 1));

INSERT INTO sensor_data (time, sensor_id, temperature, cpu)
SELECT
    ts AS time,
    s.id AS sensor_id,
    ROUND((
        CASE s.id
            WHEN 1 THEN 21.5 + 1.8 * SIN(EXTRACT(EPOCH FROM ts) / 3600.0)
            WHEN 2 THEN 4.2 + 0.6 * COS(EXTRACT(EPOCH FROM ts) / 1800.0)
            WHEN 3 THEN 22.0 + 1.1 * SIN(EXTRACT(EPOCH FROM ts) / 5400.0)
            ELSE 38.0 + 6.5 * ABS(SIN(EXTRACT(EPOCH FROM ts) / 900.0))
        END
    )::numeric, 2)::double precision AS temperature,
    ROUND((20.0 + ((s.id * 13 + EXTRACT(MINUTE FROM ts)::int) % 45))::numeric, 1)::double precision AS cpu
FROM generate_series(
    NOW() - INTERVAL '48 hours',
    NOW() - INTERVAL '1 minute',
    INTERVAL '2 minutes'
) AS ts
CROSS JOIN sensors AS s
WHERE NOT EXISTS (SELECT 1 FROM sensor_data LIMIT 1);
