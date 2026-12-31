//! DB-backed tests for `private_credential_hosts`: shared trace roles with and
//! without a requester, configurable shared roles (Business vs. Compliance),
//! direct grants on non-Slack principals, and personal requester OAuth apps.

use centaur_console_db::private_credential_hosts;
use sqlx::PgPool;

mod common;

use common::database;

async fn insert_user(pool: &PgPool, email: &str) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO users (email, status, created_at, updated_at) \
         VALUES ($1, 'active', now(), now()) RETURNING id",
    )
    .bind(email)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn insert_principal(
    pool: &PgPool,
    foreign_id: Option<&str>,
    name: &str,
    kind: &str,
    console_user_id: Option<i64>,
    by: i64,
) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO principals (foreign_id, name, kind, console_user_id, labels, created_by_id, \
             created_at, updated_at) \
         VALUES ($1, $2, $3, $4, '{}', $5, now(), now()) RETURNING id",
    )
    .bind(foreign_id)
    .bind(name)
    .bind(kind)
    .bind(console_user_id)
    .bind(by)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn insert_role(pool: &PgPool, foreign_id: &str, by: i64) -> i64 {
    sqlx::query_scalar(
        "INSERT INTO roles (foreign_id, name, labels, created_by_id, created_at, updated_at) \
         VALUES ($1, $1, '{}', $2, now(), now()) RETURNING id",
    )
    .bind(foreign_id)
    .bind(by)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn assign_role(pool: &PgPool, principal_id: i64, role_id: i64) {
    sqlx::query(
        "INSERT INTO principal_roles (principal_id, role_id, created_at, updated_at) \
         VALUES ($1, $2, now(), now())",
    )
    .bind(principal_id)
    .bind(role_id)
    .execute(pool)
    .await
    .unwrap();
}

async fn insert_static_secret(pool: &PgPool, name: &str, host: &str, by: i64) -> i64 {
    let secret_id: i64 = sqlx::query_scalar(
        "INSERT INTO static_secrets (name, foreign_id, labels, created_by_id, \
             created_at, updated_at) \
         VALUES ($1, $1, '{}', $2, now(), now()) RETURNING id",
    )
    .bind(name)
    .bind(by)
    .fetch_one(pool)
    .await
    .unwrap();
    sqlx::query(
        "INSERT INTO request_rules (static_secret_id, host, position, created_at, updated_at) \
         VALUES ($1, $2, 0, now(), now())",
    )
    .bind(secret_id)
    .bind(host)
    .execute(pool)
    .await
    .unwrap();
    secret_id
}

async fn grant_static_secret(
    pool: &PgPool,
    principal_id: Option<i64>,
    role_id: Option<i64>,
    static_secret_id: i64,
    by: i64,
) {
    sqlx::query(
        "INSERT INTO grants (principal_id, role_id, static_secret_id, priority, created_by_id, \
             created_at, updated_at) \
         VALUES ($1, $2, $3, 100, $4, now(), now())",
    )
    .bind(principal_id)
    .bind(role_id)
    .bind(static_secret_id)
    .bind(by)
    .execute(pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn private_credential_hosts_respects_shared_roles_no_requester_and_direct_grants() {
    let Some(pool) = database().await else {
        return;
    };
    let u = format!("{:016x}", rand::random::<u64>());
    let admin = insert_user(&pool, &format!("admin-{u}@example.test")).await;
    let role_general_name = format!("general-{u}");
    let role_infra_name = format!("infra-{u}");
    let role_comp_name = format!("compliance-{u}");

    let role_general = insert_role(&pool, &role_general_name, admin).await;
    let role_infra = insert_role(&pool, &role_infra_name, admin).await;
    let role_comp = insert_role(&pool, &role_comp_name, admin).await;

    let sec_general =
        insert_static_secret(&pool, &format!("sec-gen-{u}"), "api.linear.app", admin).await;
    let sec_infra =
        insert_static_secret(&pool, &format!("sec-inf-{u}"), "api.github.com", admin).await;
    let sec_comp =
        insert_static_secret(&pool, &format!("sec-cmp-{u}"), "api.persona.test", admin).await;
    let sec_direct = insert_static_secret(
        &pool,
        &format!("sec-dir-{u}"),
        "private.workflow.test",
        admin,
    )
    .await;

    grant_static_secret(&pool, None, Some(role_general), sec_general, admin).await;
    grant_static_secret(&pool, None, Some(role_infra), sec_infra, admin).await;
    grant_static_secret(&pool, None, Some(role_comp), sec_comp, admin).await;

    // Workflow principal with general + infra + compliance + a direct grant.
    let wf_fid = format!("wf-{u}");
    let workflow = insert_principal(&pool, Some(&wf_fid), &wf_fid, "workflow", None, admin).await;
    assign_role(&pool, workflow, role_general).await;
    assign_role(&pool, workflow, role_infra).await;
    assign_role(&pool, workflow, role_comp).await;
    grant_static_secret(&pool, Some(workflow), None, sec_direct, admin).await;

    // Slack channel principal with general + infra + direct channel grant.
    let ch_fid = format!("ch-{u}");
    let channel =
        insert_principal(&pool, Some(&ch_fid), &ch_fid, "slack_channel", None, admin).await;
    assign_role(&pool, channel, role_general).await;
    assign_role(&pool, channel, role_infra).await;
    grant_static_secret(&pool, Some(channel), None, sec_direct, admin).await;

    let requester_user = insert_user(&pool, &format!("req-{u}@example.test")).await;
    let requester = insert_principal(
        &pool,
        None,
        &format!("user-{u}"),
        "user",
        Some(requester_user),
        admin,
    )
    .await;

    let business_roles = vec![role_general_name.clone(), role_infra_name.clone()];
    let compliance_roles = vec![
        role_general_name.clone(),
        role_infra_name.clone(),
        role_comp_name.clone(),
    ];

    // 1. Without a requester, general + infra MUST count as shared on both workflow and slack_channel.
    //    On workflow, the direct grant must NOT fail with NULL decode — only its host + compliance are private.
    let wf_business_no_req = private_credential_hosts(&pool, workflow, None, None, &business_roles)
        .await
        .unwrap()
        .all;
    assert_eq!(
        wf_business_no_req,
        vec!["api.persona.test", "private.workflow.test"]
    );

    // 2. With Compliance deployment shared roles, compliance becomes shared while direct workflow grant stays private.
    let wf_compliance_no_req =
        private_credential_hosts(&pool, workflow, None, None, &compliance_roles)
            .await
            .unwrap()
            .all;
    assert_eq!(wf_compliance_no_req, vec!["private.workflow.test"]);

    // 3. On slack_channel with NO requester, general + infra + direct channel grant are all shared.
    let ch_no_req = private_credential_hosts(&pool, channel, None, None, &business_roles)
        .await
        .unwrap()
        .all;
    assert!(ch_no_req.is_empty(), "expected empty, got {ch_no_req:?}");

    // 4. On slack_channel WITH a requester (no personal apps), still empty (general + infra shared).
    let ch_with_req =
        private_credential_hosts(&pool, channel, None, Some(requester), &business_roles)
            .await
            .unwrap()
            .all;
    assert!(
        ch_with_req.is_empty(),
        "expected empty, got {ch_with_req:?}"
    );

    // 5. On a user principal, always fail closed to ["*"].
    let user_hosts =
        private_credential_hosts(&pool, requester, None, Some(requester), &business_roles)
            .await
            .unwrap()
            .all;
    assert_eq!(user_hosts, vec!["*"]);

    // 6. A role outside the shared ones is the room's. Only what the requester
    //    connected is theirs, also on a host that the room reaches too.
    assign_role(&pool, channel, role_comp).await;
    for host in ["gmail.googleapis.com", "api.persona.test"] {
        let own = insert_static_secret(&pool, &format!("own-{host}-{u}"), host, admin).await;
        sqlx::query(
            "WITH app AS (INSERT INTO oauth_apps (provider, slug, client_id, always_available,
                     created_by_id, created_at, updated_at)
                 VALUES ('google', $1, $1, true, $2, now(), now()) RETURNING id),
             broker AS (INSERT INTO broker_credentials (token_endpoint, oauth_app_id, created_at, updated_at)
                 SELECT 'https://example.test/token', id, now(), now() FROM app RETURNING id),
             source AS (INSERT INTO secret_sources (static_secret_id, broker_credential_id,
                     source_type, created_at, updated_at)
                 SELECT $3, id, 'token_broker', now(), now() FROM broker)
             UPDATE static_secrets SET broker_credential_id = (SELECT id FROM broker) WHERE id = $3",
        )
        .bind(format!("app-{host}-{u}"))
        .bind(admin)
        .bind(own)
        .execute(&pool)
        .await
        .unwrap();
        let before =
            private_credential_hosts(&pool, channel, None, Some(requester), &business_roles);
        let before = before.await.unwrap();
        assert!(!before.requester.contains(&host.to_owned()));
        assert!(before.all.contains(&"api.persona.test".to_owned()));
        grant_static_secret(&pool, Some(requester), None, own, admin).await;
        let after =
            private_credential_hosts(&pool, channel, None, Some(requester), &business_roles);
        assert!(after.await.unwrap().requester.contains(&host.to_owned()));
    }
    let nobody = private_credential_hosts(&pool, channel, None, None, &business_roles);
    let nobody = nobody.await.unwrap();
    assert_eq!(nobody.all, ["api.persona.test"]);
    assert!(nobody.requester.is_empty());
}
