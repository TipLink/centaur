use centaur_console_db::{oid, public_trace_principal};
use sqlx::postgres::PgPoolOptions;

#[tokio::test]
async fn compliance_names_deny_an_otherwise_public_channel() {
    let Ok(url) = std::env::var("CONSOLE_DB_TEST_DATABASE_URL") else {
        assert!(std::env::var_os("CI").is_none(), "missing Console test DB");
        return;
    };
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    // Use the migrated Console column types without changing shared fixtures.
    sqlx::raw_sql(
        r#"
        CREATE TEMP TABLE principals AS TABLE public.principals WITH NO DATA;
        CREATE TEMP TABLE roles AS TABLE public.roles WITH NO DATA;
        CREATE TEMP TABLE principal_roles AS TABLE public.principal_roles WITH NO DATA;
        CREATE TEMP TABLE slack_bot_channels AS TABLE public.slack_bot_channels WITH NO DATA;
        INSERT INTO principals (id, foreign_id, kind, slack_channel_id, slack_team_id)
          VALUES (1, 'slack-channel-c111', 'slack_channel', 'C111', 'T11');
        INSERT INTO roles (id, foreign_id, name)
          VALUES (1, 'general', 'General'), (2, 'infra', 'Infra');
        INSERT INTO principal_roles (principal_id, role_id) VALUES (1, 1), (1, 2);
        INSERT INTO slack_bot_channels (channel_id, team_id, active, private, archived)
          VALUES ('C111', 'T11', true, false, false);
        "#,
    )
    .execute(&pool)
    .await
    .unwrap();

    for (principal, channel, expected) in [
        (
            "Slack Channel #general",
            "general",
            Some("slack-channel-c111"),
        ),
        ("Slack Channel #Compliance", "general", None),
        ("Slack Channel #general", "compliance", None),
    ] {
        sqlx::query("UPDATE principals SET name = $1")
            .bind(principal)
            .execute(&pool)
            .await
            .unwrap();
        sqlx::query("UPDATE slack_bot_channels SET name = $1")
            .bind(channel)
            .execute(&pool)
            .await
            .unwrap();
        let resolved = public_trace_principal(&pool, &oid("prn", 1), Some("C111"), Some("T11"))
            .await
            .unwrap();
        assert_eq!(resolved.as_deref(), expected, "{principal} / {channel}");
    }
}
