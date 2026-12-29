-- Only a direct wrapper for this user's own broker credential. No role,
-- fallback, shared app, foreign account or unverified display-name matching.
-- Disabling new OAuth consent need not revoke an existing non-owner-only grant.
WITH eligible AS (
  SELECT oa.slug AS app, ss.id AS wrapper, bc.id AS broker, src.id AS source_id,
         CASE WHEN oa.provider='google' THEN lower(trim(u.email)) END AS email,
         CASE WHEN oa.provider='slack' THEN bc.provider_subject END AS member,
         CASE WHEN oa.provider='slack' THEN bc.scopes ? 'channels:history' END AS history,
         CASE WHEN oa.provider='slack' THEN bc.scopes ? 'chat:write' END AS send,
         CASE WHEN oa.provider='slack' THEN bc.labels->>'slack_team_id' END AS team,
         encode(sha256(convert_to(jsonb_build_array(
           p.id,u.id,lower(trim(u.email)),g.id,ss.id,src.id,oa.id,oa.slug,bc.id,
           bc.provider_subject,bc.provider_email,bc.scopes,bc.labels->>'slack_team_id'
         )::text,'UTF8')),'hex') AS binding,
         count(*) OVER (PARTITION BY oa.slug) AS matches
  FROM principals p
  JOIN users u ON u.id=p.console_user_id AND u.status='active'
  JOIN grants g ON g.principal_id=p.id AND g.role_id IS NULL
  JOIN static_secrets ss ON ss.id=g.static_secret_id
  JOIN broker_credentials bc ON bc.id=ss.broker_credential_id AND bc.created_by_id=u.id
  JOIN oauth_apps oa ON oa.id=bc.oauth_app_id AND NOT oa.shared
  JOIN secret_sources src ON src.static_secret_id=ss.id AND src.source_type='token_broker'
                          AND src.broker_credential_id=bc.id
  WHERE p.id=$1 AND p.kind='user' AND NOT bc.dead AND bc.access_token IS NOT NULL
    AND (bc.expires_at IS NULL OR bc.expires_at > (statement_timestamp() AT TIME ZONE 'UTC'))
    AND (oa.enabled OR NOT oa.owner_only)
    AND nullif(trim(bc.provider_subject),'') IS NOT NULL
    AND NOT EXISTS (SELECT FROM secret_sources s WHERE s.static_secret_id=ss.id AND s.id<>src.id)
    AND EXISTS (SELECT FROM request_rules r WHERE r.static_secret_id=ss.id)
    AND (
      (oa.slug='google-gmail-drafts' AND oa.provider='google'
       AND bc.scopes ? 'https://www.googleapis.com/auth/gmail.compose'
       AND lower(trim(bc.provider_email))=lower(trim(u.email))
       AND (nullif(trim(p.labels->>'google_subject'),'') IS NULL
            OR p.labels->>'google_subject'=bc.provider_subject)
       AND NOT EXISTS (SELECT FROM user_identities ui WHERE ui.user_id=u.id AND ui.provider='google'
                       AND ui.subject IS DISTINCT FROM bc.provider_subject))
      OR (oa.slug='slack' AND oa.provider='slack'
          AND oa.enabled AND NOT oa.owner_only AND NOT oa.always_available
          AND jsonb_array_length(bc.scopes)=5 AND bc.scopes @> '["channels:read","channels:history","groups:read","groups:history","chat:write"]'::jsonb
          AND jsonb_array_length(oa.allowed_scopes)=5 AND oa.allowed_scopes @> bc.scopes
          AND (SELECT count(*)=2
                    AND count(*) FILTER (WHERE r.host='slack.com' AND r.cidr IS NULL
                           AND r.http_methods='["GET"]'::jsonb
                           AND r.paths='["/api/conversations.list","/api/conversations.info","/api/conversations.history"]'::jsonb)=1
                    AND count(*) FILTER (WHERE r.host='slack.com' AND r.cidr IS NULL
                           AND r.http_methods='["POST"]'::jsonb
                           AND r.paths='["/api/chat.postMessage"]'::jsonb)=1
               FROM request_rules r WHERE r.static_secret_id=ss.id)
          AND EXISTS (SELECT FROM user_identities ui
                      WHERE ui.user_id=u.id AND ui.provider='slack'
                        AND ui.subject=bc.provider_subject AND ui.team_id=bc.labels->>'slack_team_id')
          AND NOT EXISTS (SELECT FROM user_identities ui
                      WHERE ui.user_id=u.id AND ui.provider='slack'
                        AND (ui.subject,ui.team_id) IS DISTINCT FROM
                            (bc.provider_subject,bc.labels->>'slack_team_id')))
    )
)
