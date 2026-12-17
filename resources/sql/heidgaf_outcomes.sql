WITH
    fromUnixTimestamp64Micro({since_us:Int64}) AS since,
    fromUnixTimestamp64Micro({until_us:Int64}) AS until,
    received AS (
        SELECT lower(hex(SHA256(message_text))) AS input_id,
            min(timestamp_in) AS received_at, uniqExact(message_id) AS receipt_count,
            min(parseDateTime64BestEffortOrNull(replaceOne(splitByChar(' ', message_text)[1], 'Z', ''), 6)) AS wire_at
        FROM server_logs
        WHERE timestamp_in >= since AND timestamp_in <= until
        GROUP BY input_id
    ),
    accepted AS (
        SELECT logline_id, lower(hex(SHA256(arrayStringConcat([
            concat(formatDateTime(timestamp, '%Y-%m-%dT%H:%i:%S.%f'), 'Z'),
            status_code, client_ip, JSONExtractString(additional_fields, 'dns_server_ip'),
            JSONExtractString(additional_fields, 'domain_name'), record_type,
            JSONExtractString(additional_fields, 'response_ip'), JSONExtractString(additional_fields, 'size')
        ], ' ')))) AS input_id
        FROM dns_loglines
        WHERE timestamp >= (SELECT min(wire_at) FROM received)
            AND timestamp <= (SELECT max(wire_at) FROM received)
            AND input_id IN (SELECT input_id FROM received)
        GROUP BY input_id, logline_id
    ),
    accepted_counts AS (
        SELECT input_id, count() AS parsed_count FROM accepted GROUP BY input_id
    ),
    rejected_inputs AS (
        SELECT lower(hex(SHA256(message_text))) AS input_id,
            min(timestamp_failed) AS first_at, max(timestamp_failed) AS last_at,
            uniqExact(tuple(timestamp_in, timestamp_failed)) AS failures
        FROM failed_dns_loglines
        WHERE timestamp_failed >= since AND timestamp_failed <= until
            AND input_id IN (SELECT input_id FROM received)
        GROUP BY input_id
    ),
    outcomes AS (
        SELECT accepted.input_id AS input_id, min(stamps.timestamp) AS first_at,
            max(stamps.timestamp) AS last_at,
            max(stamps.stage = 'data_analysis.detector') AS detector_processed,
            count() AS event_count
        FROM logline_timestamps AS stamps
        INNER JOIN accepted ON stamps.logline_id = accepted.logline_id
        WHERE stamps.timestamp >= since AND stamps.timestamp <= until AND NOT stamps.is_active
            AND (
                (stamps.stage IN ('log_filtering.prefilter', 'data_inspection.inspector') AND stamps.status = 'filtered_out')
                OR (stamps.stage = 'data_analysis.detector' AND stamps.status IN ('detected', 'filtered_out'))
            )
        GROUP BY accepted.input_id
    )
SELECT received.input_id AS input_id, toTimeZone(received.received_at, 'UTC') AS received_at,
    received.receipt_count AS receipt_count,
    received.receipt_count != 1 OR coalesce(accepted_counts.parsed_count, 0) > 1 OR coalesce(rejected_inputs.failures, 0) > 1
        OR (coalesce(accepted_counts.parsed_count, 0) > 0 AND coalesce(rejected_inputs.failures, 0) > 0) AS ambiguous,
    toTimeZone(multiIf(ambiguous, NULL, coalesce(rejected_inputs.failures, 0) > 0, rejected_inputs.first_at,
        coalesce(outcomes.event_count, 0) > 0, outcomes.first_at, NULL), 'UTC') AS first_terminal_at,
    toTimeZone(multiIf(ambiguous, NULL, coalesce(rejected_inputs.failures, 0) > 0, rejected_inputs.last_at,
        coalesce(outcomes.event_count, 0) > 0, outcomes.last_at, NULL), 'UTC') AS last_terminal_at,
    (NOT ambiguous AND coalesce(rejected_inputs.failures, 0) > 0) AS rejected,
    toUInt8(0) AS allowlisted,
    (NOT ambiguous AND coalesce(outcomes.detector_processed, 0) > 0) AS detector_processed,
    CAST(NULL, 'Nullable(UInt8)') AS alerted,
    if(ambiguous, 0, coalesce(outcomes.event_count, 0) + coalesce(rejected_inputs.failures, 0)) AS terminal_event_count
FROM received
LEFT JOIN accepted_counts ON received.input_id = accepted_counts.input_id
LEFT JOIN rejected_inputs ON received.input_id = rejected_inputs.input_id
LEFT JOIN outcomes ON received.input_id = outcomes.input_id
