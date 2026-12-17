SELECT family, stage, toTimeZone(end_timestamp, 'UTC') AS time, latency_us AS value
FROM pipeline_latency_current_values
WHERE end_timestamp >= fromUnixTimestamp64Micro({since_us:Int64})
    AND end_timestamp <= fromUnixTimestamp64Micro({until_us:Int64})
    AND family != 'roundtrip' AND latency_us > 0
ORDER BY end_timestamp
