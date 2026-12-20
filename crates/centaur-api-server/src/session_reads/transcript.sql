SELECT * FROM public_messages WHERE
    ($2::text IS NULL OR (created_at,id)<(SELECT created_at,id FROM public_messages WHERE id=$2))
ORDER BY created_at DESC,id DESC LIMIT $3
