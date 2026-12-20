-- Project only the selected threads. Never decode raw harness output.
stored AS MATERIALIZED (
    SELECT m.thread_key,message_id AS id,role,m.metadata,m.created_at,
           m.metadata->>'execution_id' AS execution_id,public.slack_message_text(parts) AS body
    FROM page p JOIN session_messages m USING(thread_key)
    WHERE role='user' OR (role='assistant' AND coalesce(m.metadata->>'phase','final_answer')='final_answer')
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
    SELECT * FROM stored WHERE body<>''
    UNION ALL
    SELECT thread_key,id,'assistant','{}',created_at,execution_id,body
    FROM unmatched a WHERE occurrence > (
        SELECT count(*) FROM stored s WHERE s.thread_key=a.thread_key AND s.role='assistant'
          AND s.execution_id IS NULL AND s.body=a.body)
)
