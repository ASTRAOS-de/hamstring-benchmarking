WITH
    fromUnixTimestamp64Micro({since_us:Int64}) AS since,
    fromUnixTimestamp64Micro({until_us:Int64}) AS until,
    buffered AS (
        SELECT logline_id, min(timestamp) AS buffered_at
        FROM logline_timestamps
        WHERE timestamp BETWEEN since AND until
            AND stage = 'log_collection.batch_handler' AND status = 'batched'
        GROUP BY logline_id
    ),
    dispatched AS (
        SELECT batch_id, min(timestamp) AS dispatched_at
        FROM batch_timestamps
        WHERE timestamp BETWEEN since AND until
            AND stage = 'log_collection.batch_handler' AND status = 'completed'
        GROUP BY batch_id
    )
SELECT 'buffer' AS family, 'wait.collector_batch' AS stage,
    toTimeZone(min(dispatched.dispatched_at), 'UTC') AS time,
    dateDiff('microsecond', buffered.buffered_at, min(dispatched.dispatched_at)) AS value
FROM buffered
INNER JOIN (
    SELECT logline_id, batch_id FROM logline_to_batches
    WHERE logline_id IN (SELECT logline_id FROM buffered)
        AND batch_id IN (SELECT batch_id FROM dispatched)
) AS links ON buffered.logline_id = links.logline_id
INNER JOIN dispatched ON links.batch_id = dispatched.batch_id
WHERE dispatched.dispatched_at >= buffered.buffered_at
GROUP BY buffered.logline_id, buffered.buffered_at
