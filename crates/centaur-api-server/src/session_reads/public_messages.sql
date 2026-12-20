-- Shared by previews, mention matching and history. Slackbot stores its
-- generated requester instructions in a separate text part before the post.
WITH public_messages AS NOT MATERIALIZED (
    SELECT thread_key, message_id AS id, role, metadata, created_at,
           metadata->>'execution_id' AS execution_id,
           (SELECT string_agg(part->>'text', E'\n' ORDER BY pos)
              FROM jsonb_array_elements(parts) WITH ORDINALITY t(part,pos)
             WHERE part->>'type'='text' AND jsonb_typeof(part->'text')='string'
               AND NOT starts_with(part->>'text', '# Requester Context')) AS body
    FROM session_messages
    WHERE role='user' OR (role='assistant' AND coalesce(metadata->>'phase','final_answer')='final_answer')
),
