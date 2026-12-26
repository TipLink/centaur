WITH brain_log(scope,lo,hi,body) AS (
    SELECT NULL::text,NULL::bigint,NULL::bigint,NULL::text WHERE false
), brain(thread_key,scope,request_id,status,first_seq,seq,tail_last,metadata,result,activity) AS (
    SELECT NULL::text,NULL::text,NULL::text,NULL::text,NULL::bigint,NULL::bigint,NULL::bigint,NULL::jsonb,
           NULL::jsonb,NULL::timestamptz WHERE false
),
