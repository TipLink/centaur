-- $1 maps canonical principal OIDs to eligible channels. Match the entire
-- Slack key as well as the binding. Native keys use a literal prefix.
scoped AS (
    SELECT s.thread_key, s.title, s.created_at, s.updated_at,
           CASE WHEN NOT starts_with(s.thread_key, $2) THEN $1::jsonb -> s.iron_control_principal END AS channel,
           CASE WHEN starts_with(s.thread_key, $2) THEN
               coalesce(s.metadata->'client_metadata', s.metadata)
               ELSE s.metadata END AS metadata
    FROM sessions s
    WHERE ($3::text IS NULL OR s.thread_key = $3)
      AND ((starts_with(s.thread_key, $2) AND s.thread_key <> $2 AND $4 <> 'all_active')
        OR (s.thread_key ~ '^slack:T[A-Z0-9]+:C[A-Z0-9_]+:[0-9]+\.[0-9]+$'
            AND ($1 -> s.iron_control_principal ->> 'team_id') = split_part(s.thread_key, ':', 2)
            AND ($1 -> s.iron_control_principal ->> 'channel_id') = split_part(s.thread_key, ':', 3)))
), activity AS (
    SELECT s.*, e.execution_id, e.status, e.metadata AS turn_owner,
           e.status IN ('running','queued','waiting_input') AS active,
           greatest(s.updated_at, e.updated_at,
               (SELECT max(created_at) FROM session_messages WHERE thread_key=s.thread_key),
               (SELECT created_at FROM session_events WHERE thread_key=s.thread_key ORDER BY event_id DESC LIMIT 1)
           ) AS last_activity_at,
           CASE WHEN s.metadata ?| ARRAY['slack_user_id','principal_id','user_email','owner_email']
                THEN s.metadata ELSE coalesce(s.metadata->'owner',
                 (SELECT metadata FROM session_messages WHERE thread_key=s.thread_key AND role='user'
                  ORDER BY created_at, message_id LIMIT 1)) END AS owner,
           CASE WHEN s.channel->>'team_id' = $5 THEN $6::text END AS slack_id
    FROM scoped s
    LEFT JOIN LATERAL (
        SELECT execution_id,status,metadata,updated_at FROM session_executions
        WHERE thread_key=s.thread_key
        ORDER BY (status IN ('running','queued','waiting_input')) DESC, created_at DESC, execution_id DESC LIMIT 1
    ) e ON true
), related AS (
    SELECT a.*,
        ((owner->>'slack_user_id'=slack_id AND coalesce(owner->>'slack_team_id',$5)=$5)
          OR owner->>'principal_id'=ANY($7)
          OR (channel IS NULL AND lower(trim(coalesce(owner->>'user_email', owner->>'owner_email', owner->>'email')))=$8)
        ) IS TRUE AS is_owner,
        EXISTS (SELECT FROM session_messages m WHERE m.thread_key=a.thread_key AND role='user'
            AND ((m.metadata->>'slack_user_id'=slack_id AND coalesce(m.metadata->>'slack_team_id',$5)=$5)
                 OR m.metadata->>'principal_id'=ANY($7))) AS is_participant,
        slack_id IS NOT NULL AND EXISTS (
            SELECT FROM public_messages m
            WHERE m.thread_key=a.thread_key AND strpos(m.body,'<@'||slack_id||'>')>0
        ) AS is_mentioned
    FROM activity a
    WHERE ($4 <> 'all_active' OR active OR last_activity_at >= now()-make_interval(hours=>$9))
      AND ($10::timestamptz IS NULL OR (last_activity_at,thread_key)<($10,$11))
), page AS MATERIALIZED (
    SELECT * FROM related
    WHERE $4 <> 'my' OR is_owner OR is_participant OR is_mentioned
    ORDER BY last_activity_at DESC,thread_key DESC LIMIT $12
)
SELECT p.thread_key,p.title,p.created_at,p.channel,p.owner,p.last_activity_at,
       p.is_owner,p.is_participant,p.is_mentioned,
       CASE WHEN active THEN execution_id END active_execution_id,
       CASE WHEN active THEN turn_owner END active_turn_owner,
       CASE WHEN active AND EXISTS (
             SELECT FROM session_user_input_requests r WHERE r.thread_key=p.thread_key
               AND r.execution_id=p.execution_id AND r.status='pending') THEN 'waiting_input'
            WHEN active OR status='failed' THEN status
            WHEN status IN ('cancelled','interrupted') THEN 'interrupted'
            ELSE 'idle' END AS status,
       m.message_count,m.participants,
       (SELECT left(body,240) FROM public_messages m
        WHERE m.thread_key=p.thread_key AND body <> ''
        ORDER BY created_at DESC,id DESC LIMIT 1) preview
FROM page p
CROSS JOIN LATERAL (
    SELECT count(*) AS message_count,
           jsonb_agg(DISTINCT jsonb_build_object(
              'slack_user_id',metadata->'slack_user_id','principal_id',metadata->'principal_id',
              'slack_display_name',metadata->'slack_display_name','user_name',metadata->'user_name'
           )) FILTER (WHERE role='user') participants
    FROM public_messages WHERE thread_key=p.thread_key
) m
ORDER BY last_activity_at DESC,thread_key DESC
