//! The only bridge from an account-bound shared input to an approved
//! request. The decision and the operation never enter the ordinary cell.
use super::{
    AccountCalls, Connector, Dispatch, Proposal,
    operation::{Action, Operation},
};
use crate::{
    codemode::{self, CodeMode, Turns},
    user_input::Questions,
    worker::Command,
};
use centaur_codemode_protocol::tools::ToolSpec;
use nanocode::tool_contract::{
    Tool, ToolCallFuture, ToolContext, ToolDefinition, ToolInput, ToolOutput, ToolResult,
};
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;
use tokio::sync::mpsc;

pub const NAME: &str = "request_account_call";
pub fn spec() -> ToolSpec {
    ToolSpec {
        name: NAME,
        description: "Ask the initiating person to approve one exact call to their connected account. Gmail supports reading by draft_id and creating or replacing an unsent draft with to, subject and body. Replacing overwrites the full draft. Slack can list public channels or read public history by channel ID. For another page use next_cursor as cursor, or next_latest as latest for older messages. Each page requires approval. Use only when the person requests their own account. Wait for the result. Never repeat an uncertain call. The final answer is shared with everyone in this chat.",
        input_schema: json!({
            "type":"object","additionalProperties":false,"required":["action"],
            "properties":{
                 "action":{"type":"string","enum":["read_draft","create_draft","replace_draft","slack_channels","slack_history"]},
                 "draft_id":{"type":"string"},"to":{"type":"string"},"subject":{"type":"string"},
                 "body":{"type":"string"},"channel":{"type":"string"},
                 "cursor":{"type":"string"},"latest":{"type":"string"}
            }
        }),
    }
}

#[derive(Clone)]
pub struct Host {
    pub store: AccountCalls,
    pub commands: mpsc::WeakUnboundedSender<Command>,
}

pub struct AccountTool {
    pub mode: Arc<CodeMode>,
    pub host: Host,
    pub log: Arc<dyn Turns>,
    pub questions: Questions,
    pub thread: String,
    pub scope: String,
    pub session: String,
}

struct Approved {
    mode: Arc<CodeMode>,
    grant: Value,
    action: Action,
}

impl Connector for Approved {
    async fn authorize(&self, p: Proposal<'_>) -> Option<Operation> {
        if p.expires_at <= OffsetDateTime::now_utc() {
            return None;
        }
        Operation::propose(&self.grant, self.action.clone())
    }
    async fn execute(&self, _owner: &str, raw: &str, permit: &str) -> Result<Value, ()> {
        // The executor checks the hash and rebuilds the typed request. The
        // proxy rechecks the exact direct grant before attaching credentials.
        self.mode.approved(raw, permit).await
    }
}

impl AccountTool {
    async fn run(&self, action: Action, call: String) -> Option<Dispatch> {
        let running = self.log.running().await.ok()??;
        if running.cancel_requested
            || !running.token.as_ref().is_some_and(|t| {
                t.requester.is_none() && t.as_of.is_none() && t.expires_at > codemode::now_secs()
            })
        {
            return None;
        }
        let binding = running.account_approver?;
        let grant = binding["accounts"]
            .as_array()?
            .iter()
            .find(|g| g["app"] == action.app())?
            .clone();
        let operation = Operation::propose(&grant, action.clone())?;
        let owner = binding["principal"].as_str()?.to_owned();
        let input = binding["input"].as_str()?.to_owned();
        let expires_at = OffsetDateTime::from_unix_timestamp(
            binding["expires_at"]
                .as_i64()?
                .min(running.token?.expires_at),
        )
        .ok()?;
        let commands = self.host.commands.upgrade()?;
        let (_gate, review) = self.questions.approval().await.ok()?;
        let approved = Approved {
            mode: self.mode.clone(),
            grant,
            action,
        };
        let scope = self.scope.clone();
        let thread = self.thread.clone();
        let store = self.host.store.clone();
        let task = self.mode.runtime.spawn(async move {
            let request = Proposal {
                thread: &thread,
                execution: &running.request_id,
                input: &input,
                call: &call,
                owner: &owner,
                operation: &operation,
                expires_at,
            };
            store
                .request(request, &scope, &commands, &approved, review)
                .await
        });
        codemode::AbortOnDrop(task).await.ok()?.ok()
    }
}

impl Tool for AccountTool {
    fn definition(&self) -> ToolDefinition {
        let spec = spec();
        ToolDefinition::function(spec.name, spec.description, spec.input_schema)
    }
    fn supports_parallel_tool_calls(&self) -> bool {
        false
    }
    fn execute<'a, 'b, 'f>(
        &'a self,
        input: ToolInput,
        context: ToolContext<'b>,
    ) -> ToolCallFuture<'f, ToolResult>
    where
        'a: 'f,
        'b: 'f,
        Self: 'f,
    {
        Box::pin(async move {
            if context.session_id() != self.session || context.call_id().is_empty() {
                return Ok(ToolOutput::error(
                    "Only the initiating chat can request an account call.",
                ));
            }
            let Ok(action) = input.decode_json::<Action>() else {
                return Ok(ToolOutput::error(
                    "Invalid personal account operation. No request was sent.",
                ));
            };
            Ok(match self.run(action, context.call_id().to_owned()).await {
                Some(Dispatch::Complete(value)) => ToolOutput::text(value.to_string()),
                Some(Dispatch::Uncertain) => ToolOutput::error(
                    "The account call may have run. Do not retry. Ask the owner to check first.",
                ),
                _ => ToolOutput::error(
                    "The account call was unavailable or not approved. Continue without this account.",
                ),
            })
        })
    }
}
