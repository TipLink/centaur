//! The subscription proxy's stateless Responses envelope for Astra Fast.
use centaur_codemode_protocol::tools;
use serde::Deserialize;
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};
use std::collections::BTreeMap;
type Error = Box<dyn std::error::Error + Send + Sync>;

fn definitions(with_hand: bool, images: bool) -> Vec<nanocode::oai::ToolDefinition> {
    // Match the SDK's direct-tool order in both the Lite inventory and ordinary requests.
    let mut specs = tools::specs();
    if images {
        for spec in &mut specs {
            crate::images::extend(spec);
        }
        specs.push(crate::images::spec());
    }
    if with_hand {
        specs.push(crate::hands::checkout_spec());
    }
    specs.sort_unstable_by_key(|s| s.name);
    specs
        .into_iter()
        .map(|s| nanocode::oai::ToolDefinition::function(s.name, s.description, s.input_schema))
        .collect()
}

// The pinned SDK has no ordinary-format override for native Astra. Accept only
// the stateless HTTPS shape with the registered direct tools. Preserve
// input items as raw JSON, including nested schemas, large numbers and text.
pub(super) fn ordinary(body: &[u8], images: bool) -> Result<Option<Vec<u8>>, Error> {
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
    let received: Value = serde_json::from_str(first.get())?;
    let has = |name: &str| {
        received["tools"][0]["tools"]
            .as_array()
            .is_some_and(|items| items.iter().any(|tool| tool["name"] == name))
    };
    let with_hand = has(crate::hands::CHECKOUT);
    let saved_images = has(crate::images::GENERATE);
    let functions = definitions(with_hand, saved_images);
    let inventory = json!({
        "id": received["id"], "type": "additional_tools", "role": "developer",
        "tools": [{"type":"namespace", "name":"functions", "description":"", "tools":functions}]
    });
    // Sessions can replay a previous tool schema. Keep their established
    // Lite request intact until the SDK supplies the current inventory.
    if received["id"].is_string() && received != inventory {
        return Ok(None);
    }
    if !received["id"].is_string() {
        return Err("unexpected direct tools".into());
    }
    #[derive(Deserialize)]
    struct Item {
        #[serde(rename = "type")]
        kind: Option<String>,
    }
    for item in rest {
        match serde_json::from_str::<Item>(item.get())?.kind.as_deref() {
            // A remote compaction needs the SDK's original beta headers.
            Some("compaction_trigger") => return Ok(None),
            Some("additional_tools") => {
                return Err("additional tool declarations in history".into());
            }
            _ => {}
        }
    }
    // Nanocode checkpoints retain the original tool list. Only after validating
    // that exact schema, reflect the image capability registered on this thread.
    let functions = if saved_images == images {
        functions
    } else {
        definitions(with_hand, images)
    };
    let tools = to_raw_value(&functions)?;
    let input = to_raw_value(rest)?;
    let reasoning = to_raw_value(&reasoning)?;
    fields.insert("tools", &tools);
    fields.insert("input", &input);
    fields.insert("reasoning", &reasoning);
    Ok(Some(serde_json::to_vec(&fields)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nanocode::oai::{
        ContentItem, MessageRole, Model, ModelConfig, ResponseItem, ResponsesTransport,
        responses::{RenderTemplate, RequestProfile, ResponseHistory, ResponsesInput},
    };
    use std::sync::Arc;

    #[test]
    fn ordinary_preserves_declared_tools_and_parallelism() {
        for with_hand in [false, true] {
            check_wire(with_hand, false);
            check_wire(with_hand, true);
        }
    }
    fn check_wire(with_hand: bool, images: bool) {
        let mut cfg = ModelConfig::for_sim(Model::Astra63);
        cfg.responses_transport = ResponsesTransport::Https;
        cfg.store_responses = false;
        cfg.service_tier = nanocode::ServiceTier::Fast;
        cfg.thinking = nanocode::Thinking::High;

        let mut inventory = ResponseItem::additional_tools(definitions(with_hand, images));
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
        assert_eq!(expected["parallel_tool_calls"], json!(true));
        let result = ordinary(raw.as_bytes(), images).unwrap().unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&result).unwrap(), expected);
        assert_eq!(
            expected["tools"].as_array().unwrap().len(),
            3 + usize::from(with_hand) + usize::from(images)
        );
        // A resumed SDK session can retain the previous release's tool declarations.
        // Only the active brain decides whether pictures are available for this request.
        let mut view = None;
        let mut resumed = expected.clone();
        resumed["tools"] = json!(definitions(with_hand, !images));
        let (body, converted) =
            crate::worker::lite_body(raw.as_bytes(), false, (!images).then_some(&mut view))
                .unwrap()
                .unwrap();
        assert!(converted);
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), resumed);
        let mut duplicate = inventory.clone();
        duplicate["tools"][0]["tools"][0] = inventory["tools"][0]["tools"][1].clone();
        let mut changed = inventory.clone();
        changed["tools"][0]["tools"][0]["parameters"] = json!({});
        for input in [
            json!([changed]),
            json!([duplicate]),
            json!([inventory,{"type":"compaction_trigger"}]),
        ] {
            let mut lite: Value = serde_json::from_str(&raw).unwrap();
            lite["input"] = input;
            let body = serde_json::to_vec(&lite).unwrap();
            assert!(ordinary(&body, !images).unwrap().is_none());
            let (wire, converted) = crate::worker::lite_body(&body, false, None)
                .unwrap()
                .unwrap();
            assert!(!converted);
            lite["parallel_tool_calls"] = json!(false);
            assert_eq!(serde_json::from_slice::<Value>(&wire).unwrap(), lite);
        }
        for (k, v) in [
            ("store", json!(true)),
            ("parallel_tool_calls", json!(false)),
            ("model", json!("gpt-6.2-astra")),
            ("previous_response_id", json!("old")),
            ("tools", json!([])),
            ("input", json!([inventory, inventory])),
        ] {
            let mut invalid: Value = serde_json::from_str(&raw).unwrap();
            invalid[k] = v;
            assert!(ordinary(&serde_json::to_vec(&invalid).unwrap(), images).is_err());
        }
    }
}
