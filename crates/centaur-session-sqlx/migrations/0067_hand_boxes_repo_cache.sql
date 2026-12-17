-- Track whether each hand pod mounts the deployment's read-only repo cache so
-- principals without full repo-cache access never claim a cache-mounted hand.
alter table hand_boxes
    add column if not exists repo_cache boolean not null default false;

drop index if exists hand_boxes_claim_idx;
create index if not exists hand_boxes_claim_idx
    on hand_boxes (repo_cache, created_at)
    where state = 'ready';
