//! A bounded comparison for explicit, signed evaluation threads on the subscription proxy.
use std::{collections::BTreeMap, sync::Arc};

use centaur_codemode_protocol::tools;
use nanocode::OpenAi;
use serde::{Deserialize, Serialize};
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};

use crate::{
    codemode::CodeMode,
    server,
    worker::{self, CodexAuthMode},
};

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Arm {
    Lite,
    OrdinaryOff,
    OrdinaryOn,
}

/// Bound to the accepted first turn, like model, effort and tier.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Trial {
    pub arm: Arm,
    methods: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    threads: BTreeMap<String, Arm>,
    read_methods: Vec<String>,
}

impl Plan {
    fn parse(raw: &str, channels: &str) -> Result<Self, Error> {
        let mut plan: Self =
            serde_json::from_str(raw).map_err(|_| "invalid evaluation configuration")?;
        let valid_key = |key: &String| {
            let Some((channel, id)) = key
                .strip_prefix("slack:")
                .and_then(|s| s.split_once(":eval-"))
            else {
                return false;
            };
            !channel.contains(':')
                && id.len() == 14
                && id
                    .bytes()
                    .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                && server::in_slack_channel(key, channels)
        };
        if plan.threads.is_empty() || !plan.threads.keys().all(valid_key) {
            return Err("expected exact eval thread keys in allowed Slack channels".into());
        }
        let identifier =
            |s: &str| !s.is_empty() && s.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'_');
        if plan.read_methods.is_empty()
            || !plan.read_methods.iter().all(|s| {
                s.split_once('.')
                    .is_some_and(|(c, f)| c != "hand" && identifier(c) && identifier(f))
            })
        {
            return Err("expected approved connector.function names for evaluation".into());
        }
        plan.read_methods.sort();
        plan.read_methods.dedup();
        Ok(plan)
    }
}

pub struct Experiment {
    plan: Plan,
    off: OpenAi,
    on: OpenAi,
    code_mode: Arc<CodeMode>,
}

impl Experiment {
    pub fn new(
        raw: &str,
        auth: CodexAuthMode,
        channels: Option<&str>,
        code_mode: &CodeMode,
    ) -> Result<Self, Error> {
        if !matches!(auth, CodexAuthMode::AccessToken) {
            return Err("Responses evaluation requires subscription auth".into());
        }
        let plan = Plan::parse(raw, channels.unwrap_or_default())?;
        Ok(Self {
            code_mode: Arc::new(code_mode.restricted(plan.read_methods.clone())),
            plan,
            off: worker::client(None, auth, Arm::OrdinaryOff)?,
            on: worker::client(None, auth, Arm::OrdinaryOn)?,
        })
    }

    pub fn select(&self, key: &str, lite: &OpenAi) -> Option<(Trial, OpenAi, Arc<CodeMode>)> {
        let arm = *self.plan.threads.get(key)?;
        let client = match arm {
            Arm::Lite => lite,
            Arm::OrdinaryOff => &self.off,
            Arm::OrdinaryOn => &self.on,
        };
        Some((
            Trial {
                arm,
                methods: self.plan.read_methods.clone(),
            },
            client.clone(),
            self.code_mode.clone(),
        ))
    }
}

fn definitions() -> Vec<nanocode::oai::ToolDefinition> {
    // Match the SDK's direct-tool order in both the Lite inventory and ordinary requests.
    let mut specs = tools::specs();
    specs.sort_unstable_by_key(|s| s.name);
    specs
        .into_iter()
        .map(|s| nanocode::oai::ToolDefinition::function(s.name, s.description, s.input_schema))
        .collect()
}

// The pinned SDK has no ordinary-format override for native Astra. Accept only
// the stateless HTTPS shape with Centaur's three direct functions. Preserve
// input items as raw JSON, including nested schemas, large numbers and text.
pub(super) fn ordinary(body: &[u8], parallel: bool) -> Result<Vec<u8>, Error> {
    let mut fields: BTreeMap<&str, &RawValue> = serde_json::from_slice(body)?;
    let take = |name: &str| fields.get(name).map(|v| v.get());
    if take("model") != Some(r#""gpt-6.3-astra""#)
        || take("store") != Some("false")
        || take("stream") != Some("true")
        || take("parallel_tool_calls") != Some("true")
        || fields.contains_key("previous_response_id")
        || fields.contains_key("tools")
    {
        return Err("unexpected Astra request".into());
    }
    let mut reasoning: BTreeMap<&str, &RawValue> =
        serde_json::from_str(take("reasoning").ok_or("missing reasoning")?)?;
    if reasoning.remove("context").map(|v| v.get()) != Some(r#""all_turns""#) {
        return Err("unexpected reasoning context".into());
    }
    let input: Vec<&RawValue> = serde_json::from_str(take("input").ok_or("missing input")?)?;
    let (first, rest) = input.split_first().ok_or("empty input")?;
    let functions = definitions();
    let received: Value = serde_json::from_str(first.get())?;
    let inventory = json!({
        "id": received["id"], "type": "additional_tools", "role": "developer",
        "tools": [{"type":"namespace", "name":"functions", "description":"", "tools":functions}]
    });
    if !received["id"].is_string() || received != inventory {
        return Err("unexpected evaluation tools".into());
    }
    #[derive(Deserialize)]
    struct Item {
        #[serde(rename = "type")]
        kind: Option<String>,
    }
    for item in rest {
        if serde_json::from_str::<Item>(item.get())?.kind.as_deref() == Some("additional_tools") {
            return Err("additional tool declarations in history".into());
        }
    }
    let tools = to_raw_value(&functions)?;
    let input = to_raw_value(rest)?;
    let reasoning = to_raw_value(&reasoning)?;
    let parallel = to_raw_value(&parallel)?;
    fields.insert("tools", &tools);
    fields.insert("input", &input);
    fields.insert("reasoning", &reasoning);
    fields.insert("parallel_tool_calls", &parallel);
    Ok(serde_json::to_vec(&fields)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanocode::oai::{
        ContentItem, MessageRole, Model, ModelConfig, ResponseItem, ResponsesTransport,
        responses::{RenderTemplate, RequestProfile, ResponseHistory, ResponsesInput},
    };

    #[test]
    fn selection_requires_an_exact_eval_key_and_explicit_methods() {
        let valid = "slack:C123:eval-0123456789abcd";
        let parse = |thread: &str, arm: &str, methods: Value| {
            Plan::parse(
                &json!({"threads":{(thread):arm},"read_methods":methods}).to_string(),
                "C123,C456",
            )
        };
        let methods = json!(["demo.read", "demo.list", "demo.read"]);
        let plan = parse(valid, "ordinary_on", methods.clone()).unwrap();
        assert_eq!(plan.read_methods, ["demo.list", "demo.read"]);
        assert_eq!(plan.threads.get(valid), Some(&Arm::OrdinaryOn));
        for key in [
            "slack:C123:123456.000123",
            "slack:C123:eval-*",
            "slack:C123:eval-0123456789abcg",
            "slack:C999:eval-0123456789abcd",
            "api:C123:eval-0123456789abcd",
        ] {
            assert!(parse(key, "lite", methods.clone()).is_err());
        }
        assert!(parse(valid, "on", methods).is_err());
        for invalid in [
            json!([]),
            json!(["*"]),
            json!(["demo.*"]),
            json!(["demo.read.more"]),
            json!(["hand.exec"]),
        ] {
            assert!(parse(valid, "ordinary_off", invalid).is_err());
        }
    }

    #[test]
    fn ordinary_changes_only_the_lite_envelope_and_parallel_option() {
        let mut cfg = ModelConfig::for_sim(Model::Astra63);
        cfg.responses_transport = ResponsesTransport::Https;
        cfg.store_responses = false;
        cfg.service_tier = nanocode::ServiceTier::Fast;
        cfg.thinking = nanocode::Thinking::Medium;

        let mut inventory = ResponseItem::additional_tools(definitions());
        inventory.set_id(Some(serde_json::from_str(r#""at_fixture""#).unwrap()));
        let profile = RequestProfile::new("fixture", "fixture", Arc::from([inventory]));
        let template =
            RenderTemplate::resolve(&cfg, cfg.model, cfg.thinking, cfg.service_tier, &profile)
                .unwrap();
        let history = ResponseHistory::new(vec![
            ResponseItem::message(MessageRole::User,[ContentItem::input_text("Read the report")]),
            serde_json::from_value(json!({"type":"function_call","name":"centaur_execute","arguments":"{}","call_id":"call_a"})).unwrap(),
            serde_json::from_value(json!({"type":"function_call_output","call_id":"call_a","output":"additional_tools: parallel_tool_calls"})).unwrap(),
        ]);
        let raw = template
            .render(
                ResponsesInput::history(profile.prefix(), &history, None),
                None,
                1,
            )
            .unwrap();
        let mut expected: Value = serde_json::from_str(&raw).unwrap();
        let inventory = expected["input"].as_array_mut().unwrap().remove(0);
        expected["tools"] = inventory["tools"][0]["tools"].clone();
        expected["reasoning"]
            .as_object_mut()
            .unwrap()
            .remove("context");
        // The SDK sorts direct tools before building its additional_tools item.
        assert_eq!(
            expected["tools"]
                .as_array()
                .unwrap()
                .iter()
                .map(|tool| tool["name"].as_str().unwrap())
                .collect::<Vec<_>>(),
            [tools::LOAD, tools::SEARCH, tools::EXECUTE]
        );
        for parallel in [true, false] {
            expected["parallel_tool_calls"] = json!(parallel);
            let result = ordinary(raw.as_bytes(), parallel).unwrap();
            assert_eq!(serde_json::from_slice::<Value>(&result).unwrap(), expected);
        }
        let mut duplicate = inventory.clone();
        duplicate["tools"][0]["tools"][0] = inventory["tools"][0]["tools"][1].clone();
        let mut changed = inventory.clone();
        changed["tools"][0]["tools"][0]["parameters"] = json!({});
        for (k, v) in [
            ("input", json!([duplicate])),
            ("input", json!([changed])),
            ("store", json!(true)),
            ("model", json!("gpt-6.2-astra")),
            ("previous_response_id", json!("old")),
            ("tools", json!([])),
            ("input", json!([inventory, inventory])),
        ] {
            let mut invalid: Value = serde_json::from_str(&raw).unwrap();
            invalid[k] = v;
            assert!(ordinary(&serde_json::to_vec(&invalid).unwrap(), true).is_err());
        }
    }
}
