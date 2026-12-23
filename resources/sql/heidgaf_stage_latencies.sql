WITH
    fromUnixTimestamp64Micro({since_us:Int64}) AS since,
    fromUnixTimestamp64Micro({until_us:Int64}) AS until,
    log_stamps AS (
        SELECT * FROM logline_timestamps WHERE timestamp >= since AND timestamp <= until
    ),
    batch_stamps AS (
        SELECT * FROM batch_timestamps WHERE timestamp >= since AND timestamp <= until
        UNION ALL
        SELECT suspicious_batch_id AS batch_id, stage, status, timestamp, message_count, is_active
        FROM suspicious_batch_timestamps WHERE timestamp >= since AND timestamp <= until
    ),
    samples AS (
        SELECT 'server_log' AS family, 'log_storage.logserver' AS stage,
            min(sl.timestamp_in) AS started, min(st.event_timestamp) AS finished
        FROM server_logs AS sl INNER JOIN server_logs_timestamps AS st ON sl.message_id = st.message_id
        WHERE sl.timestamp_in >= since AND st.event_timestamp <= until AND st.event = 'timestamp_out'
        GROUP BY sl.message_id
        UNION ALL
        SELECT 'logline' AS family, stage,
            minIf(timestamp, status = 'in_process') AS started,
            maxIf(timestamp, status IN ('finished', 'batched')) AS finished
        FROM log_stamps
        WHERE stage IN ('log_collection.collector', 'log_collection.batch_handler')
        GROUP BY stage, logline_id
        UNION ALL
        SELECT if(stage = 'data_analysis.detector', 'suspicious_batch', 'batch') AS family, stage,
            minIf(timestamp, status = 'in_process') AS started,
            maxIf(timestamp, status IN ('finished', 'filtered_out')) AS finished
        FROM batch_stamps
        WHERE stage IN ('log_filtering.prefilter', 'data_inspection.inspector', 'data_analysis.detector')
        GROUP BY stage, batch_id
        UNION ALL
        SELECT 'batch', 'data_inspection.inspector', min(parent.timestamp), max(child.timestamp)
        FROM batch_stamps parent
        INNER JOIN suspicious_batches_to_batch linked ON parent.batch_id = linked.batch_id
        INNER JOIN batch_stamps child ON child.batch_id = linked.suspicious_batch_id
        WHERE parent.stage = 'data_inspection.inspector' AND parent.status = 'in_process'
            AND child.stage = 'data_inspection.inspector' AND child.status = 'finished'
        GROUP BY parent.batch_id
        UNION ALL
        SELECT 'transport', multiIf(src.stage = 'log_collection.batch_handler', 'transport.batch_handler_to_prefilter',
            src.stage = 'log_filtering.prefilter', 'transport.prefilter_to_inspector', 'transport.inspector_to_detector'),
            min(src.timestamp), min(dst.timestamp)
        FROM batch_stamps src INNER JOIN batch_stamps dst ON src.batch_id = dst.batch_id
        WHERE dst.status = 'in_process' AND (
            (src.stage = 'log_collection.batch_handler' AND src.status = 'completed' AND dst.stage = 'log_filtering.prefilter')
            OR (src.stage = 'log_filtering.prefilter' AND src.status = 'finished' AND dst.stage = 'data_inspection.inspector')
            OR (src.stage = 'data_inspection.inspector' AND src.status = 'finished' AND dst.stage = 'data_analysis.detector')
        )
        GROUP BY src.stage, src.batch_id
    )
SELECT family, stage, toTimeZone(finished, 'UTC') AS time,
    dateDiff('microsecond', started, finished) AS value
FROM samples
WHERE started >= since AND finished > started AND finished <= until
ORDER BY finished
