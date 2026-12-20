SELECT p.last_event_id,p.thread_key,p.title,p.created_at,p.channel,p.owner,p.last_activity_at,
       p.is_owner,p.is_participant,p.is_mentioned,
       CASE WHEN active THEN execution_id END active_execution_id,
       CASE WHEN active THEN turn_owner END active_turn_owner,
       CASE WHEN active AND p.harness_type<>'nanocode' AND EXISTS (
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
              'slack_user_id',coalesce(metadata->'slack_user_id',metadata->'user_id'),'principal_id',metadata->'principal_id',
              'slack_display_name',metadata->'slack_display_name','user_name',metadata->'user_name'
           )) FILTER (WHERE role='user') participants
    FROM public_messages WHERE thread_key=p.thread_key
) m
ORDER BY last_activity_at DESC,thread_key DESC
