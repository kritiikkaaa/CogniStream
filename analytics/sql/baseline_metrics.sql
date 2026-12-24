-- Day 12 baseline supporting metrics for validated, loaded synthetic events.
-- This query is unexecuted until Docker and ClickHouse runtime evidence exist.
-- It intentionally reports operational context only: no productivity score,
-- flow-state proxy, cognitive-load claim, or interruption attribution.

SELECT
    sumIf(JSONExtractUInt(metadata, 'commit_count'), event_type = 'commit_created')
        AS total_commits,
    round(
        sumIf(ifNull(toFloat64(duration_seconds), 0), event_type = 'coding_session') / 3600,
        2
    ) AS ide_coding_hours,
    countIf(event_type = 'pull_request_opened') AS pull_requests_opened,
    countIf(source = 'slack') AS slack_activity_events,
    countIf(source = 'jira') AS jira_ticket_events,
    count() AS normalized_event_count
FROM cognistream.developer_events;
