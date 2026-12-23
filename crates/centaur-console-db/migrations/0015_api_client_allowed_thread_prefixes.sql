ALTER TABLE public.api_clients
    ADD COLUMN allowed_thread_prefixes text[] NOT NULL DEFAULT '{}';
