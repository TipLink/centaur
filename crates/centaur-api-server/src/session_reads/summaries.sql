-- Resolve actor hits once with the partial GIN index. Only matching rows
-- need their public text rechecked to distinguish mentions from authorship.
actors AS MATERIALIZED (
    SELECT thread_key,
           bool_or(role='user' AND coalesce(metadata->>'slack_user_id',metadata->>'user_id')=$6
               AND coalesce(metadata->>'slack_team_id',$5)=$5) AS participant,
           bool_or(role='user' AND metadata->>'principal_id'=ANY($7)) AS by_principal,
           bool_or(strpos(public.slack_message_text(parts),'<@'||$6||'>')>0) AS mentioned
    FROM session_messages
    WHERE ($6 IS NOT NULL OR cardinality($7)>0) AND starts_with(thread_key,'slack:')
      AND ($3::text IS NULL OR thread_key=$3)
      AND public.extract_slack_actor_ids(metadata,parts) && array_remove(array_append($7::text[],$6::text),NULL)
      AND (role='user' OR (role='assistant' AND coalesce(metadata->>'phase','final_answer')='final_answer'))
    GROUP BY thread_key
), scoped AS (
    SELECT s.thread_key,s.title,s.harness_type,s.created_at,s.updated_at,s.metadata,
           ($1::jsonb->s.iron_control_principal)->'channel' AS channel
    FROM sessions s
    WHERE s.iron_control_principal=ANY(ARRAY(SELECT jsonb_object_keys($1)))
      AND starts_with(s.thread_key,'slack:') AND ($3 IS NULL OR s.thread_key=$3)
      AND split_part(s.thread_key,':',-2)=($1->s.iron_control_principal)#>>'{channel,channel_id}'
      AND ((s.thread_key ~ '^slack:T[A-Z0-9]+:C[A-Z0-9_]+:[0-9]+\.[0-9]+$'
            AND split_part(s.thread_key,':',2)=($1->s.iron_control_principal)#>>'{channel,team_id}')
        OR (s.thread_key ~ '^slack:C[A-Z0-9]+:[0-9]+\.[0-9]+$' AND (($1->s.iron_control_principal)->>'teamless')::boolean))
    UNION ALL
    SELECT thread_key,title,harness_type,created_at,updated_at,
           -- A verified person's identity is ours, not the client's.
           CASE WHEN metadata ? 'requester_principal_foreign_id' THEN metadata
                ELSE coalesce(metadata->'client_metadata',metadata) END,NULL
    FROM sessions WHERE $4 <> 'all_active'
      -- Give the primary key an index range even with a parameterized prefix.
      AND thread_key >= 'api:' AND thread_key < 'apj'
      AND starts_with(thread_key,$2) AND thread_key<>$2
      AND iron_control_principal = ANY($13)
      AND ($3 IS NULL OR thread_key=$3)
), owners AS MATERIALIZED (
    SELECT s.thread_key,s.channel,s.title,s.created_at,s.updated_at,s.harness_type,
           CASE WHEN s.metadata ?| ARRAY['slack_user_id','user_id','principal_id','user_email','owner_email']
                THEN s.metadata ELSE coalesce(s.metadata->'owner',
                 (SELECT metadata FROM session_messages WHERE thread_key=s.thread_key AND role='user'
                  ORDER BY created_at, message_id LIMIT 1)) END AS owner
    FROM scoped s
), related AS (
    SELECT s.*,
        ((s.channel->>'team_id'=$5 AND coalesce(owner->>'slack_user_id',owner->>'user_id')=$6
            AND coalesce(owner->>'slack_team_id',$5)=$5)
          OR owner->>'principal_id'=ANY($7)
          OR (channel IS NULL AND lower(trim(coalesce(owner->>'user_email',owner->>'owner_email',owner->>'email')))=$8)
        ) IS TRUE AS is_owner,
        (a.by_principal OR (s.channel->>'team_id'=$5 AND a.participant)
          OR (channel IS NULL AND EXISTS (SELECT FROM session_messages m
              WHERE m.thread_key=s.thread_key AND role='user' AND m.metadata->>'principal_id'=ANY($7)))
        ) IS TRUE AS is_participant,
        (s.channel->>'team_id'=$5 AND a.mentioned) IS TRUE AS is_mentioned
    FROM owners s LEFT JOIN actors a USING(thread_key)
), activity AS (
    SELECT s.*,e.execution_id,e.status,e.metadata AS turn_owner,
           e.status IN ('running','queued','waiting_input') AS active,
           coalesce(e.watermark,v.event_id,0) AS last_event_id,
           greatest(s.updated_at,e.updated_at,v.created_at,
               (SELECT max(created_at) FROM session_messages WHERE thread_key=s.thread_key)
           ) AS last_activity_at
    FROM related s
    LEFT JOIN LATERAL (
        (SELECT request_id AS execution_id,status,
               -- Older turns predate public_input. Never return private turn
               -- metadata (including tool credentials) to the API process.
               coalesce(metadata#>'{public_input,payload}',jsonb_build_object(
                   'slack_user_id',coalesce(metadata#>'{caller,Slack,user}',
                       metadata#>'{turn_metadata,slack_user_id}',metadata->'slack_user_id'),
                   'slack_display_name',coalesce(metadata#>'{turn_metadata,slack_display_name}',
                       metadata->'slack_display_name'),
                   'principal_id',metadata->'principal_id')) AS metadata,
               newest.activity AS updated_at,newest.seq * 64 + 63 AS watermark
        FROM brain b CROSS JOIN LATERAL (
            -- The highest sequence can be sealed or held by another turn.
            -- Fall back if that row lacks the latest usable tail.
            SELECT seq,coalesce(
                CASE WHEN tail_last=(SELECT max(tail_last) FROM brain WHERE thread_key=s.thread_key)
                     THEN activity END,
                (SELECT max(activity) FROM brain WHERE thread_key=s.thread_key)
            ) AS activity
            FROM brain WHERE thread_key=s.thread_key
              AND seq=(SELECT max(seq) FROM brain WHERE thread_key=s.thread_key) LIMIT 1
        ) newest
        WHERE s.harness_type='nanocode' AND b.thread_key=s.thread_key
        ORDER BY (status='running') DESC,(status='queued') DESC,first_seq DESC LIMIT 1)
        UNION ALL
        (SELECT execution_id,status,metadata,updated_at,NULL::bigint
         FROM session_executions WHERE s.harness_type<>'nanocode' AND thread_key=s.thread_key
         ORDER BY (status IN ('running','waiting_input')) DESC,(status='queued') DESC,
                  created_at DESC,execution_id DESC LIMIT 1)
    ) e ON true
    LEFT JOIN LATERAL (
        SELECT event_id,created_at FROM session_events
        WHERE s.harness_type<>'nanocode' AND thread_key=s.thread_key
        ORDER BY event_id DESC LIMIT 1
    ) v ON true
    WHERE $4 <> 'my' OR is_owner OR is_participant OR is_mentioned
), page AS MATERIALIZED (
    SELECT * FROM activity
    WHERE ($4 <> 'all_active' OR active OR last_activity_at >= now()-make_interval(hours=>$9))
      AND ($10::timestamptz IS NULL OR (last_activity_at,thread_key)<($10,$11))
    ORDER BY last_activity_at DESC,thread_key DESC LIMIT $12
),
