create table nanocode.reply_files (
    file_id text primary key check (file_id ~ '^att_[0-9a-f]{32}$'),
    thread_key text not null references nanocode.thread_sessions(thread_key) on delete cascade,
    execution_id text not null,
    name text not null check (name <> ''),
    mimetype text not null check (mimetype <> ''),
    alt text,
    size_bytes bigint not null check (size_bytes >= 0),
    sha256 text not null check (sha256 <> ''),
    data bytea not null,
    published_at timestamptz,
    slack_file_id text,
    created_at timestamptz not null default now()
);
create index on nanocode.reply_files (thread_key, execution_id);
create index on nanocode.reply_files (thread_key, published_at) where published_at is not null;

revoke all on nanocode.reply_files from public;
revoke all privileges on nanocode.reply_files from centaur_brain;
grant select, insert, update (published_at, slack_file_id), delete on nanocode.reply_files to centaur_brain;
