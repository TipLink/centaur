ALTER TABLE slack_bot_channels
    ADD COLUMN IF NOT EXISTS is_member BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS ext_shared BOOLEAN NOT NULL DEFAULT true;

ALTER TABLE api_clients
    ADD COLUMN IF NOT EXISTS allow_joined_public_slack_channels BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS excluded_channel_roles TEXT[] NOT NULL DEFAULT ARRAY['compliance']::TEXT[],
    ADD COLUMN IF NOT EXISTS excluded_channel_ids TEXT[] NOT NULL DEFAULT '{}'::TEXT[];
