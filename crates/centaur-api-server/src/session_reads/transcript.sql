-- A raw harness line can be arbitrary text. Only completed assistant
-- messages are public. Never use the line itself as a fallback.
stored AS MATERIALIZED (
    SELECT id, role, metadata, created_at, execution_id, body
    FROM public_messages WHERE thread_key=$1 AND body <> ''
), lines AS (
    SELECT event_id, execution_id, created_at,
           CASE WHEN jsonb_typeof(payload)='string' THEN payload #>> '{}'
                WHEN event_type='harness.stdout' AND NOT (payload ?| ARRAY['type','method'])
                    THEN payload->>'line'
                ELSE payload::text END AS line
    FROM session_events
    WHERE thread_key=$1 AND event_type IN ('session.output.line','harness.stdout')
), decoded AS MATERIALIZED (
    SELECT event_id, execution_id, created_at,
           CASE WHEN pg_input_is_valid(line,'jsonb') THEN line::jsonb END AS wire
    FROM lines WHERE line LIKE '%agentMessage%' OR line LIKE '%agent_message%'
), items AS (
    SELECT event_id, execution_id, created_at, coalesce(wire#>'{params,item}',wire->'item') item
    FROM decoded WHERE wire->>'method'='item/completed' OR wire->>'type'='item.completed'
), answers AS (
    SELECT event_id, execution_id, created_at, item->>'text' AS body
    FROM items WHERE item->>'type' IN ('agentMessage','agent_message')
      AND coalesce(item->>'phase','final_answer') IN ('final_answer','answer')
      AND jsonb_typeof(item->'text')='string'
    UNION ALL
    -- The terminal result can outlive the corresponding stdout lines.
    SELECT event_id, execution_id, created_at, payload->>'result_text'
    FROM session_events WHERE thread_key=$1 AND event_type='session.execution_completed'
      AND jsonb_typeof(payload->'result_text')='string'
), replies AS (
    SELECT DISTINCT ON (coalesce(execution_id,event_id::text),body) *
    FROM answers ORDER BY coalesce(execution_id,event_id::text),body,event_id
), messages AS (
    SELECT * FROM stored
    UNION ALL
    SELECT 'event:'||event_id,'assistant','{}',created_at,execution_id,body
    FROM replies r WHERE NOT EXISTS (
        SELECT FROM stored s WHERE s.role='assistant' AND s.body=r.body
          AND (s.execution_id IS NULL OR s.execution_id=r.execution_id))
)
SELECT * FROM messages WHERE body <> ''
  AND ($2::text IS NULL OR (created_at,id)<(SELECT created_at,id FROM messages WHERE id=$2))
ORDER BY created_at DESC,id DESC LIMIT $3
