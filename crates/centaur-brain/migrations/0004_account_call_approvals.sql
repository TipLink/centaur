-- The trusted adapter supplies the immutable operation, including the resolved
-- account, target, defaults and complete display. Never store OAuth tokens here.
create table nanocode.account_call_approvals (
    approval_id text primary key,
    thread_key text not null references nanocode.thread_sessions(thread_key) on delete cascade,
    execution_id text not null,
    input_id text not null check (input_id <> ''),
    call_id text not null check (call_id <> ''),
    owner_principal text not null check (owner_principal <> ''),
    operation jsonb not null check (jsonb_typeof(operation) = 'object'),
    expires_at timestamptz not null,
    status text not null default 'pending'
        check (status in ('pending','allowed','declined','expired','cancelled')),
    claimed_at timestamptz,
    check (claimed_at is null or status = 'allowed'),
    unique (thread_key, execution_id, input_id, call_id)
);
revoke all on nanocode.account_call_approvals from public;

revoke all privileges on nanocode.account_call_approvals from centaur_brain;
grant select, insert, update (status, claimed_at) on nanocode.account_call_approvals to centaur_brain;
