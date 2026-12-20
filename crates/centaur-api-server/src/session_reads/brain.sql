WITH brain AS NOT MATERIALIZED (
    SELECT t.thread_key,l.request_id,l.status,l.first_seq,
           coalesce(l.last_seq,l.tail_last,0) AS seq,
           l.metadata::jsonb AS metadata,l.result::jsonb AS result,
           -- Nanocode appends [sequence,unix_ms,request_id,body] lines.
           -- Parse only the timestamp, never the private event body.
           to_timestamp(substring(split_part(rtrim(l.tail,E'\n'),E'\n',-1)
              FROM '^\[[0-9]+, *([0-9]+),')::double precision / 1000) AS activity
    FROM nanocode.thread_sessions t JOIN nanocode.log_turns l ON l.scope=t.session_id
),
