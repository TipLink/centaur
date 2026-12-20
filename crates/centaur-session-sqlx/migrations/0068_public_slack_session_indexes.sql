CREATE INDEX idx_sessions_slack_principal_updated
    ON public.sessions (iron_control_principal, updated_at DESC)
    WHERE starts_with(thread_key, 'slack:');

-- The ingress puts requester instructions before the public text. Keep the
-- projection identical for history, previews and the mention index.
CREATE FUNCTION public.slack_message_text(parts jsonb) RETURNS text
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT string_agg(part->>'text', E'\n' ORDER BY pos)
    FROM jsonb_array_elements(CASE WHEN jsonb_typeof(parts)='array' THEN parts ELSE '[]' END)
         WITH ORDINALITY t(part,pos)
    WHERE part->>'type'='text' AND jsonb_typeof(part->'text')='string'
      AND NOT starts_with(part->>'text', '# Requester Context')
      AND NOT (pos=1 AND starts_with(part->>'text', 'Slack requester identity'))
$$;

CREATE FUNCTION public.extract_slack_actor_ids(metadata jsonb, parts jsonb) RETURNS text[]
LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT array_remove(ARRAY[coalesce(metadata->>'slack_user_id',metadata->>'user_id'),
                              metadata->>'principal_id'], NULL)
        || ARRAY(SELECT mention[1] FROM regexp_matches(public.slack_message_text(parts),
                                                       '<@([UW][A-Z0-9]+)>', 'g') mention)
$$;

CREATE INDEX idx_session_messages_slack_actors_gin ON public.session_messages
    USING gin (public.extract_slack_actor_ids(metadata, parts))
    WHERE starts_with(thread_key, 'slack:');
