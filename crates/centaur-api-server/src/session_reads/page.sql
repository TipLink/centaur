SELECT p.last_event_id,p.thread_key,p.title,p.created_at,p.channel,p.owner,p.last_activity_at,
       p.is_owner,p.is_participant,p.is_mentioned,
       CASE WHEN active THEN execution_id END active_execution_id,
       CASE WHEN active THEN turn_owner END active_turn_owner,
       -- Return the original input only to the app that submitted it. A
       -- promoted steer carries the stored row ID rather than the client ID.
       CASE WHEN active AND p.harness_type='nanocode' THEN (
           SELECT m.client_message_id
           FROM brain b JOIN session_messages m ON m.thread_key=b.thread_key
           WHERE b.thread_key=p.thread_key AND b.request_id=p.execution_id
             AND b.metadata#>>'{caller,ApiClient}'=split_part($2,':',2)
             AND m.metadata->>'api_client_id'=split_part($2,':',2) AND m.role='user'
             AND CASE WHEN b.metadata ? 'steer_target' THEN m.message_id ELSE m.client_message_id END
                 = b.metadata#>>'{public_input,payload,client_user_message_id}'
       ) END active_client_message_id,
       CASE WHEN active AND p.harness_type<>'nanocode' AND EXISTS (
             SELECT FROM session_user_input_requests r WHERE r.thread_key=p.thread_key
               AND r.execution_id=p.execution_id AND r.status='pending') THEN 'waiting_input'
            -- Brain serializes questions per thread. Read only the last
            -- question transition for this running execution, never its answers.
            WHEN p.harness_type='nanocode' AND p.status='running' AND (
                SELECT event#>>'{3,type}'='session.user_input.requested'
                FROM brain b JOIN brain_log l ON l.scope=b.scope AND l.hi>=b.first_seq
                CROSS JOIN LATERAL string_to_table(l.body,E'\n') AS lines(line)
                CROSS JOIN LATERAL (SELECT CASE WHEN line LIKE '%session.user_input.%'
                    THEN line::json END AS event) AS parsed
                WHERE b.thread_key=p.thread_key AND b.request_id=p.execution_id
                  AND event->>2=b.request_id AND event#>>'{3,type}' IN
                      ('session.user_input.requested','session.user_input.resolved')
                ORDER BY (event->>0)::bigint DESC LIMIT 1
            ) THEN 'waiting_input'
            WHEN active OR p.status='failed' THEN p.status
            WHEN p.status IN ('cancelled','interrupted') THEN 'interrupted'
            ELSE 'idle' END AS status,
       -- Only expose fields from the selected execution. Never pass the
       -- raw result, usage metadata, log body or failure text to the client.
       CASE WHEN b.request_id IS NOT NULL THEN jsonb_build_object(
           'model', CASE WHEN jsonb_typeof(b.result#>'{ok,model}')='string'
                         THEN b.result#>'{ok,model}' END,
           'total_tokens', CASE WHEN jsonb_typeof(b.result#>'{ok,usage,total_tokens}')='number'
                                THEN b.result#>'{ok,usage,total_tokens}' END,
           'duration_ms', CASE WHEN NOT p.active AND timing.finish_ms>=timing.start_ms
                               THEN timing.finish_ms-timing.start_ms END
       ) END AS latest_turn,
       coalesce(m.message_count,0) AS message_count,m.participants,
       (SELECT left(body,240) FROM public_messages m
        WHERE m.thread_key=p.thread_key AND body <> ''
        ORDER BY created_at DESC,id DESC LIMIT 1) preview
FROM page p
LEFT JOIN brain b ON p.harness_type='nanocode' AND b.thread_key=p.thread_key
    AND b.request_id=p.execution_id
-- Measure wall time from the turn boundaries, including any queue or input wait.
-- A different execution may own the tail. Missing boundaries mean unknown time.
LEFT JOIN LATERAL (
    SELECT max(ms) FILTER (WHERE seq=b.first_seq) AS start_ms,
           max(ms) FILTER (WHERE seq=b.seq) AS finish_ms
    FROM (
        SELECT boundary.seq,
               substring(line FROM '^\[[0-9]+, *([0-9]+),')::bigint AS ms
        FROM (VALUES (b.first_seq),(b.seq)) AS boundary(seq)
        JOIN brain_log l ON l.scope=b.scope AND boundary.seq BETWEEN l.lo AND l.hi
        CROSS JOIN LATERAL string_to_table(l.body,E'\n') AS lines(line)
        WHERE $3 IS NOT NULL AND NOT p.active
          -- A terminated log ends in an empty field. PostgreSQL can reorder
          -- AND predicates, so guard the cast inside CASE.
          AND CASE WHEN starts_with(line,'['||boundary.seq||',')
                   THEN line::json->>2=b.request_id ELSE false END
    ) times
) timing ON true
LEFT JOIN (
    SELECT thread_key,count(*) AS message_count,
           jsonb_agg(DISTINCT jsonb_build_object(
              'slack_user_id',coalesce(metadata->'slack_user_id',metadata->'user_id'),'principal_id',metadata->'principal_id',
              'slack_display_name',metadata->'slack_display_name','user_name',metadata->'user_name'
           )) FILTER (WHERE role='user') participants
    FROM public_messages GROUP BY thread_key
) m ON m.thread_key=p.thread_key
ORDER BY last_activity_at DESC,p.thread_key DESC
