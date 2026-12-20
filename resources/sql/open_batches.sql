WITH fromUnixTimestamp64Micro({since_us:Int64}) AS since,
    fromUnixTimestamp64Micro({until_us:Int64}) AS until,
    suspicious_events AS (
        SELECT suspicious_batch_id, stage, status, timestamp, INSTANCE_EXPRESSION AS instance
        FROM suspicious_batch_timestamps
        WHERE timestamp BETWEEN since AND until
            AND stage IN ('data_inspection.inspector', 'data_analysis.detector')
            AND status IN ('in_process', 'finished', 'filtered_out')
    ),
    events AS (
        SELECT batch_id, stage, status, timestamp, INSTANCE_EXPRESSION AS instance
        FROM batch_timestamps
        WHERE timestamp BETWEEN since AND until AND stage = 'data_inspection.inspector'
            AND status IN ('in_process', 'finished', 'filtered_out')
        UNION ALL
        SELECT suspicious_batch_id AS batch_id, stage, status, timestamp, instance
        FROM suspicious_events WHERE stage = 'data_analysis.detector'
        UNION ALL
        SELECT links.batch_id, events.stage, events.status, events.timestamp, events.instance
        FROM suspicious_events AS events
        INNER JOIN (
            SELECT suspicious_batch_id, batch_id FROM suspicious_batches_to_batch
            WHERE suspicious_batch_id IN (
                SELECT suspicious_batch_id FROM suspicious_events WHERE stage = 'data_inspection.inspector'
            )
        ) AS links ON events.suspicious_batch_id = links.suspicious_batch_id
        WHERE events.stage = 'data_inspection.inspector' AND events.status = 'finished'
    ),
    transitions AS (
        SELECT stage, instance, batch_id,
            maxIf(timestamp, status = 'in_process') AS started,
            maxIf(timestamp, status IN ('finished', 'filtered_out')) AS finished
        FROM events GROUP BY stage, instance, batch_id
    )
SELECT stage, instance, count() AS open_batches, toTimeZone(min(started), 'UTC') AS oldest_started_at,
    dateDiff('microsecond', min(started), until) / 1000000.0 AS oldest_age_seconds
FROM transitions
WHERE started >= since AND started > finished
GROUP BY stage, instance ORDER BY stage, oldest_age_seconds DESC
