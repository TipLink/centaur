//! centaur-brain: runs agent loops for harness `nanocode` outside sandboxes.

mod account_calls;
mod activity_summary;
mod admission;
mod astra;
mod blocks;
mod codemode;
mod hands;
mod http;
mod images;
mod migrate;
mod otel;
mod projector;
mod prompt;
mod reply_files;
mod server;
mod sessions;
mod translate;
mod user_input;
mod worker;

use centaur_telemetry::{TelemetryConfig, init_telemetry};
use clap::{Parser, Subcommand};
use tokio::sync::mpsc;

#[derive(Parser)]
#[command(about = "Runs Centaur agent loops outside sandboxes")]
struct Cli {
    #[command(subcommand)]
    command: CliCommand,
}

#[derive(Subcommand)]
enum CliCommand {
    /// Serve the brain API for api-rs.
    Serve(ServeArgs),
    /// Apply the brain's schema migrations with the database owner's
    /// credentials, then exit.
    Migrate(MigrateArgs),
}

#[derive(clap::Args)]
struct MigrateArgs {
    /// Postgres DSN of a role that may create schemas and roles.
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    database_url: String,
    /// The brain's own DSN; when set, its password becomes the brain role's
    /// login password.
    #[arg(long, env = "BRAIN_DATABASE_URL", hide_env_values = true)]
    brain_database_url: Option<String>,
}

#[derive(clap::Args)]
struct ServeArgs {
    #[arg(long, env = "BRAIN_LISTEN", default_value = "0.0.0.0:8790")]
    listen: String,
    /// Postgres DSN for durable sessions; in-memory when unset.
    #[arg(long, env = "BRAIN_DATABASE_URL", hide_env_values = true)]
    database_url: Option<String>,
    #[arg(long, env = "BRAIN_DEFAULT_MODEL", default_value = "luna")]
    default_model: String,
    /// Comma-separated backend names. Claude-only mode requires a custom HTTPS proxy.
    #[arg(long, env = "BRAIN_ALLOWED_BACKENDS")]
    allowed_backends: Option<String>,
    #[arg(long, env = "BRAIN_DEFAULT_THINKING", default_value = "low")]
    thinking: String,
    #[arg(long, env = "OPENAI_BASE_URL")]
    openai_base_url: Option<String>,
    #[arg(long, env = "CODEX_AUTH_MODE", value_enum, default_value = "api_key")]
    codex_auth_mode: worker::CodexAuthMode,
    /// Exact subscription model IDs that request Fast on new threads.
    #[arg(
        long, env = "BRAIN_CODEX_FAST_MODELS", value_delimiter = ',',
        value_parser = ["gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol"],
    )]
    codex_fast_models: Vec<String>,
    #[arg(long, env = "ANTHROPIC_BASE_URL")]
    anthropic_base_url: Option<String>,
    #[arg(
        long,
        env = "BRAIN_ANTHROPIC_AUTH_MODE",
        value_enum,
        default_value = "api_key"
    )]
    anthropic_auth_mode: worker::AnthropicAuthMode,
    /// Comma-separated Slack channel IDs, `api:<client_id>:` thread key
    /// prefixes and `wf:<workflow_name>` workflows allowed on signed thread
    /// requests, when set.
    #[arg(long, env = "BRAIN_ALLOWED_SLACK_CHANNELS")]
    allowed_slack_channels: Option<String>,
    #[arg(long, env = "GEMINI_BASE_URL")]
    gemini_base_url: Option<String>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let command = Cli::parse().command;
    let allowed = match &command {
        CliCommand::Serve(args) => {
            let allowed = worker::AllowedBackends::parse(
                args.allowed_backends.as_deref(),
                args.anthropic_base_url.as_deref(),
            )?;
            allowed.check(&worker::parse_model(&args.default_model)?)?;
            allowed
        }
        CliCommand::Migrate(_) => worker::AllowedBackends::ALL,
    };
    let telemetry = init_telemetry(TelemetryConfig::from_env_with_service_name("centaur-brain"))?;
    let args = match command {
        CliCommand::Serve(args) => args,
        CliCommand::Migrate(args) => {
            migrate::run(&args.database_url, args.brain_database_url.as_deref()).await?;
            tracing::info!("brain migrations applied");
            telemetry.shutdown();
            return Ok(());
        }
    };
    if !args.codex_fast_models.is_empty()
        && !matches!(args.codex_auth_mode, worker::CodexAuthMode::AccessToken)
    {
        return Err("BRAIN_CODEX_FAST_MODELS requires CODEX_AUTH_MODE=access_token".into());
    }
    if matches!(args.codex_auth_mode, worker::CodexAuthMode::AccessToken)
        && (std::env::var("HTTPS_PROXY")
            .unwrap_or_default()
            .trim()
            .is_empty()
            || !matches!(
                nanocode_http::connect::Proxy::from_env("chatgpt.com", 443, true),
                Ok(Some(_))
            ))
    {
        return Err("CODEX_AUTH_MODE=access_token requires HTTPS_PROXY for chatgpt.com".into());
    }
    let openai = worker::openai_client(args.openai_base_url.as_deref(), args.codex_auth_mode)?;
    let sessions = sessions::SessionIds::new(args.database_url.as_deref())?;
    let setup = codemode::Setup::from_env()?;
    tracing::info!(executor = %setup.endpoints.executor_url, "Code Mode executor");
    let (commands, receiver) = mpsc::unbounded_channel();
    let mut code_mode =
        codemode::CodeMode::new(setup.endpoints, tokio::runtime::Handle::current())?;
    code_mode.reply_pool = sessions.store.clone();
    code_mode.account_host = sessions.account_calls().map(|store| account_calls::Host {
        store,
        commands: commands.downgrade(),
    });
    let code_mode = std::sync::Arc::new(code_mode);
    let hands = hands::from_env()?;
    match &hands {
        Some(_) => tracing::info!("hand tools are on"),
        None => tracing::info!("hand tools are off"),
    }

    let activity_events = if allowed.codex
        && let Some(config) = activity_summary::from_env(args.openai_base_url.as_deref())
    {
        let worker = activity_summary::BrainActivitySummaryWorker::new(config, commands.clone())?;
        let (activity_tx, activity_rx) = mpsc::channel(activity_summary::ACTIVITY_CHANNEL_CAPACITY);
        tokio::spawn(worker.run(activity_rx));
        Some(activity_tx)
    } else {
        None
    };
    let _worker = worker::spawn(
        worker::Config {
            allowed,
            database_url: args.database_url,
            default_model: args.default_model,
            thinking: args.thinking,
            codex_fast_models: args.codex_fast_models,
            openai,
            anthropic_base_url: args.anthropic_base_url,
            anthropic_auth_mode: args.anthropic_auth_mode,
            gemini_base_url: args.gemini_base_url,
            code_mode: code_mode.clone(),
            hands,
            activity_events,
            tracer: telemetry.tracer("centaur-brain"),
            capture_transcripts: otel::capture_transcripts_from_env(),
            capture_tool_traces: otel::capture_tool_traces_from_env(),
        },
        receiver,
    )?;
    let listener = tokio::net::TcpListener::bind(&args.listen).await?;
    tracing::info!(listen = %args.listen, "centaur-brain listening");
    axum::serve(
        listener,
        server::router(server::AppState {
            allowed,
            code_mode,
            commands,
            sessions,
            allowed_slack_channels: args.allowed_slack_channels,
            verifier: setup.verifier,
            hands_verifier: setup.hands_verifier,
        }),
    )
    .with_graceful_shutdown(async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await?;
    telemetry.shutdown();
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codex_fast_models_require_explicit_subscription_ids() {
        let parse = |models: &str| {
            Cli::try_parse_from([
                "brain",
                "serve",
                "--codex-auth-mode",
                "access_token",
                "--codex-fast-models",
                models,
            ])
        };
        for invalid in [
            "astra",
            "gpt-6.3-astr",
            "claude-fable-5-2",
            "gpt-6.3-astra,*",
        ] {
            assert!(parse(invalid).is_err(), "{invalid}");
        }
        assert!(parse("gpt-6.3-astra,gpt-6.2-sol").is_ok());
    }
}
