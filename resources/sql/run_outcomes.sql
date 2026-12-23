WITH
    fromUnixTimestamp64Micro({since_us:Int64}) AS since,
    fromUnixTimestamp64Micro({until_us:Int64}) AS until,
    received AS (
        SELECT message_id, JSONExtractString(message_text, 'uid') AS input_id,
            min(timestamp_in) AS received_at
        FROM server_logs
        WHERE timestamp_in >= since AND timestamp_in <= until
            AND startsWith(input_id, {input_prefix:String})
        GROUP BY message_id, input_id
    ),
    terminal_events AS (
        SELECT links.message_id AS message_id, stamps.timestamp AS event_at,
            stamps.stage AS stage, stamps.status AS status
        FROM logline_timestamps AS stamps
        INNER JOIN server_log_to_logline AS links ON stamps.logline_id = links.logline_id
        WHERE links.timestamp >= since AND links.timestamp <= until
            AND stamps.timestamp >= since AND stamps.timestamp <= until
            AND links.message_id IN (SELECT message_id FROM received)
            AND NOT stamps.is_active
            AND (
                (stamps.stage = 'log_filtering.prefilter' AND stamps.status IN ('benign', 'filtered_out'))
                OR (stamps.stage = 'data_inspection.inspector' AND stamps.status = 'filtered_out')
                OR (stamps.stage = 'data_analysis.detector' AND stamps.status IN ('detected', 'filtered_out'))
            )
        UNION ALL
        SELECT message_id, timestamp AS event_at, stage, status
        FROM server_log_terminal_events
        WHERE timestamp >= since AND timestamp <= until
            AND message_id IN (SELECT message_id FROM received)
            AND ((stage = 'log_collection.collector' AND status = 'failed')
                OR (stage = 'pipeline.alerter' AND status = 'processed'))
    ),
    outcomes AS (
        SELECT message_id, minOrNullIf(event_at, stage != 'pipeline.alerter') AS first_at, max(event_at) AS last_at,
            max(status = 'failed') AS rejected,
            max(stage = 'log_filtering.prefilter' AND status = 'benign') AS allowlisted,
            max(stage = 'data_analysis.detector') AS detector_processed,
            max(stage = 'pipeline.alerter' AND status = 'processed') AS alerted,
            count() AS event_count
        FROM terminal_events
        GROUP BY message_id
    )
SELECT received.input_id AS input_id, toTimeZone(min(received.received_at), 'UTC') AS received_at,
    count() AS receipt_count, toUInt8(0) AS ambiguous,
    toTimeZone(min(outcomes.first_at), 'UTC') AS first_terminal_at,
    toTimeZone(maxOrNullIf(outcomes.last_at, outcomes.event_count > 0), 'UTC') AS last_terminal_at,
    max(outcomes.rejected) AS rejected,
    max(outcomes.allowlisted) AS allowlisted,
    max(outcomes.detector_processed) AS detector_processed,
    max(outcomes.alerted) AS alerted,
    sum(outcomes.event_count) AS terminal_event_count
FROM received
LEFT JOIN outcomes ON received.message_id = outcomes.message_id
GROUP BY received.input_id
