SELECT stage, entry_type, toTimeZone(timestamp, 'UTC') AS timestamp, entry_count
FROM fill_levels
WHERE timestamp >= fromUnixTimestamp64Micro({since_us:Int64})
    AND timestamp <= fromUnixTimestamp64Micro({until_us:Int64})
ORDER BY timestamp
