-- Project only the selected threads. Never decode raw harness output.
public_messages AS MATERIALIZED (
    SELECT x.* FROM page pg CROSS JOIN LATERAL (
    WITH page AS (SELECT pg.*), stored AS MATERIALIZED (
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
      -- Slackbot already appended the user message. Direct API turns can
      -- share the same chat surface prefix without a stored message.
      AND payload->>'source' IS DISTINCT FROM 'slackbotv2'
      AND (
          (NOT starts_with(payload->>'text','# Requester Context')
           AND NOT starts_with(payload->>'text','Slack requester identity'))
          -- A verified private continuation contains the owner's own question,
          -- even if the words happen to start like a Slack context header.
          OR (starts_with(b.thread_key,'api:'||(b.metadata#>>'{caller,ApiClient}')||':p:')
              AND starts_with(payload->>'client_user_message_id','choice_')
              AND b.metadata#>>'{account_approver,input}'=payload->>'client_user_message_id'
              AND b.metadata#>>'{account_approver,principal}'=b.metadata->>'speaker')
      )
), missing AS (
    SELECT a.*,row_number() OVER (PARTITION BY thread_key,body ORDER BY first_seq) AS occurrence
    FROM prompts a WHERE NOT EXISTS (
        SELECT FROM stored s WHERE s.thread_key=a.thread_key AND s.role='user'
          AND (s.execution_id=a.request_id OR a.payload->>'client_user_message_id' IN (s.id,s.client_message_id)))
), answers AS (
    SELECT p.thread_key,'event:'||e.event_id AS id,e.created_at,e.execution_id,e.payload->>'result_text' AS body,NULL::jsonb AS files
    FROM page p JOIN session_executions x USING(thread_key)
    JOIN session_events e ON e.execution_id=x.execution_id AND e.thread_key=x.thread_key
    WHERE p.harness_type<>'nanocode' AND e.event_type='session.execution_completed'
      AND jsonb_typeof(e.payload->'result_text')='string'
    UNION ALL
    SELECT p.thread_key,'brain:'||b.request_id,coalesce(b.activity,p.updated_at),b.request_id,
           coalesce(b.result#>>'{ok,message}',''),nullif(b.metadata->'reply_files','[]'::jsonb)
    FROM page p JOIN brain b USING(thread_key)
    WHERE p.harness_type='nanocode' AND b.status='completed'
      AND (jsonb_typeof(b.result#>'{ok,message}')='string' OR b.metadata->'reply_files'<>'[]'::jsonb)
), unmatched AS (
    -- Match explicit execution IDs first. Slack backfills without an ID
    -- consume one occurrence each, so identical answers on later turns survive.
    SELECT a.*,row_number() OVER (PARTITION BY thread_key,body ORDER BY created_at,id) AS occurrence
    FROM answers a WHERE (body<>'' OR files IS NOT NULL) AND NOT EXISTS (
        SELECT FROM stored s WHERE s.thread_key=a.thread_key AND s.role='assistant'
          AND s.execution_id=a.execution_id AND s.body=a.body AND s.body<>'')
)
    SELECT s.thread_key,s.id,s.role,s.metadata,s.created_at,coalesce(s.execution_id,a.execution_id) AS execution_id,s.body,a.files,s.client_message_id
    FROM (SELECT *, row_number() OVER (PARTITION BY thread_key,role,body,execution_id ORDER BY created_at,id) AS occurrence
          FROM stored WHERE body<>'') s
    LEFT JOIN LATERAL (
        SELECT execution_id,files FROM answers WHERE s.execution_id=execution_id
          AND thread_key=s.thread_key AND body=s.body AND files IS NOT NULL
        UNION ALL
        SELECT execution_id,files FROM unmatched WHERE s.execution_id IS NULL AND thread_key=s.thread_key
          AND body=s.body AND occurrence=s.occurrence AND files IS NOT NULL
    ) a ON s.role='assistant'
    UNION ALL
    SELECT thread_key,'brain-input:'||request_id,'user',payload,created_at,request_id,body,NULL::jsonb,NULL::text
    FROM missing a WHERE occurrence > (
        SELECT count(*) FROM stored s WHERE s.thread_key=a.thread_key AND s.role='user'
          AND s.execution_id IS NULL AND s.body=a.body
          AND NOT EXISTS (SELECT FROM prompts x WHERE x.thread_key=s.thread_key
              AND x.payload->>'client_user_message_id' IN (s.id,s.client_message_id)))
    UNION ALL
    SELECT thread_key,id,'assistant','{}',created_at,execution_id,body,files,NULL::text
    FROM unmatched a WHERE body='' OR occurrence > (
        SELECT count(*) FROM stored s WHERE s.thread_key=a.thread_key AND s.role='assistant'
          AND s.execution_id IS NULL AND s.body=a.body)
    ) x
)
