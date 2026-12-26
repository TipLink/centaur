-- Entries can move from a turn tail to a sealed chunk. A tail may hold
-- events for another execution, so match the envelope's request ID too.
WITH brain_log AS NOT MATERIALIZED (
    SELECT scope,seq AS lo,last AS hi,body FROM nanocode.log_chunks
    UNION ALL
    SELECT scope,tail_first,tail_last,tail FROM nanocode.log_turns WHERE tail IS NOT NULL
), brain AS NOT MATERIALIZED (
    SELECT t.thread_key,l.scope,l.request_id,l.status,l.first_seq,
           coalesce(l.last_seq,l.tail_last,0) AS seq,
           l.metadata::jsonb AS metadata,l.result::jsonb AS result,
           -- Nanocode appends [sequence,unix_ms,request_id,body] lines.
           -- Parse only the timestamp, never the private event body.
           to_timestamp(substring(split_part(rtrim(l.tail,E'\n'),E'\n',-1)
              FROM '^\[[0-9]+, *([0-9]+),')::double precision / 1000) AS activity
    FROM nanocode.thread_sessions t JOIN nanocode.log_turns l ON l.scope=t.session_id
),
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
               max(activity) OVER () AS updated_at,max(seq) OVER () * 64 + 63 AS watermark
        FROM brain WHERE s.harness_type='nanocode' AND thread_key=s.thread_key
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
-- Project only the selected threads. Never decode raw harness output.
stored AS MATERIALIZED (
    SELECT m.thread_key,message_id AS id,m.client_message_id,role,m.metadata,m.created_at,
           m.metadata->>'execution_id' AS execution_id,public.slack_message_text(parts) AS body
    FROM page p JOIN session_messages m USING(thread_key)
    WHERE role='user' OR (role='assistant' AND coalesce(m.metadata->>'phase','final_answer')='final_answer')
), prompts AS (
    -- /execute may have no stored message. Only project public_input, never
    -- prompt, trace_input or the containing turn metadata.
    SELECT b.thread_key,b.request_id,b.first_seq,payload,payload->>'text' AS body,
           coalesce((
             SELECT to_timestamp(substring(line FROM '^\[[0-9]+, *([0-9]+),')::double precision / 1000)
             FROM brain_log l CROSS JOIN LATERAL string_to_table(l.body,E'\n') AS lines(line)
             WHERE l.scope=b.scope AND b.first_seq BETWEEN l.lo AND l.hi
               AND starts_with(line,'['||b.first_seq||',') LIMIT 1
           ),b.activity,p.updated_at) AS created_at
    FROM page p JOIN brain b USING(thread_key)
    CROSS JOIN LATERAL (SELECT b.metadata#>'{public_input,payload}' AS payload) input
    WHERE p.harness_type='nanocode' AND jsonb_typeof(payload->'text')='string'
      AND payload->>'text'<>''
      AND NOT starts_with(payload->>'text','# Requester Context')
      AND NOT starts_with(payload->>'text','Slack requester identity')
), missing AS (
    SELECT a.*,row_number() OVER (PARTITION BY thread_key,body ORDER BY first_seq) AS occurrence
    FROM prompts a WHERE NOT EXISTS (
        SELECT FROM stored s WHERE s.thread_key=a.thread_key AND s.role='user'
          AND (s.execution_id=a.request_id OR a.payload->>'client_user_message_id' IN (s.id,s.client_message_id)))
), answers AS (
    SELECT p.thread_key,'event:'||e.event_id AS id,e.created_at,e.execution_id,e.payload->>'result_text' AS body
    FROM page p JOIN session_executions x USING(thread_key)
    JOIN session_events e ON e.execution_id=x.execution_id AND e.thread_key=x.thread_key
    WHERE p.harness_type<>'nanocode' AND e.event_type='session.execution_completed'
      AND jsonb_typeof(e.payload->'result_text')='string'
    UNION ALL
    SELECT p.thread_key,'brain:'||b.request_id,coalesce(b.activity,p.updated_at),b.request_id,b.result#>>'{ok,message}'
    FROM page p JOIN brain b USING(thread_key)
    WHERE p.harness_type='nanocode' AND b.status='completed' AND jsonb_typeof(b.result#>'{ok,message}')='string'
), unmatched AS (
    -- Match explicit execution IDs first. Slack backfills without an ID
    -- consume one occurrence each, so identical answers on later turns survive.
    SELECT a.*,row_number() OVER (PARTITION BY thread_key,body ORDER BY created_at,id) AS occurrence
    FROM answers a WHERE body<>'' AND NOT EXISTS (
        SELECT FROM stored s WHERE s.thread_key=a.thread_key AND s.role='assistant'
          AND s.execution_id=a.execution_id AND s.body=a.body)
), public_messages AS MATERIALIZED (
    SELECT thread_key,id,role,metadata,created_at,execution_id,body FROM stored WHERE body<>''
    UNION ALL
    SELECT thread_key,'brain-input:'||request_id,'user',payload,created_at,request_id,body
    FROM missing a WHERE occurrence > (
        SELECT count(*) FROM stored s WHERE s.thread_key=a.thread_key AND s.role='user'
          AND s.execution_id IS NULL AND s.body=a.body
          AND NOT EXISTS (SELECT FROM prompts x WHERE x.thread_key=s.thread_key
              AND x.payload->>'client_user_message_id' IN (s.id,s.client_message_id)))
    UNION ALL
    SELECT thread_key,id,'assistant','{}',created_at,execution_id,body
    FROM unmatched a WHERE occurrence > (
        SELECT count(*) FROM stored s WHERE s.thread_key=a.thread_key AND s.role='assistant'
          AND s.execution_id IS NULL AND s.body=a.body)
)
SELECT p.last_event_id,p.thread_key,p.title,p.created_at,p.channel,p.owner,p.last_activity_at,
       p.is_owner,p.is_participant,p.is_mentioned,
       CASE WHEN active THEN execution_id END active_execution_id,
       CASE WHEN active THEN turn_owner END active_turn_owner,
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
       m.message_count,m.participants,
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
CROSS JOIN LATERAL (
    SELECT count(*) AS message_count,
           jsonb_agg(DISTINCT jsonb_build_object(
              'slack_user_id',coalesce(metadata->'slack_user_id',metadata->'user_id'),'principal_id',metadata->'principal_id',
              'slack_display_name',metadata->'slack_display_name','user_name',metadata->'user_name'
           )) FILTER (WHERE role='user') participants
    FROM public_messages WHERE thread_key=p.thread_key
) m
ORDER BY last_activity_at DESC,thread_key DESC
