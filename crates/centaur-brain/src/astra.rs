//! The subscription proxy's stateless Responses envelope for Astra Fast.
use centaur_codemode_protocol::tools;
use serde::Deserialize;
use serde_json::{
    Value, json,
    value::{RawValue, to_raw_value},
};
use std::{
    collections::BTreeMap,
    sync::{Arc, LazyLock},
};
type Error = Box<dyn std::error::Error + Send + Sync>;

fn subagent_definitions() -> &'static [nanocode::oai::ToolDefinition] {
    static DEFS: LazyLock<Vec<nanocode::oai::ToolDefinition>> = LazyLock::new(|| {
        struct Collect(Vec<nanocode::oai::ToolDefinition>);
        impl nanocode::backend::ToolCollection for Collect {
            type Error = std::convert::Infallible;
            fn add_shared_tool(
                mut self,
                tool: Arc<dyn nanocode::backend::Tool>,
            ) -> Result<Self, Self::Error> {
                self.0.push(tool.definition());
                Ok(self)
            }
            fn add_shared_tools(
                mut self,
                tools: impl IntoIterator<Item = Arc<dyn nanocode::backend::Tool>>,
            ) -> Result<Self, Self::Error> {
                self.0.extend(tools.into_iter().map(|t| t.definition()));
                Ok(self)
            }
        }
        let (registry, _control, _updates) = nanocode::subagents::channel(1);
        registry.set_parent_resolver(Arc::new(|_| None));
        let model: nanocode::ModelSelection = "gpt-6.3-astra".parse().expect("valid Astra63 model");
        let handle = nanocode::backend::AgentHandle::new(
            "astra",
            model,
            Arc::new(nanocode::backend::CrossHarnessOnly),
        );
        let Ok(Collect(defs)) =
            nanocode::subagents::install_tools(Collect(Vec::new()), handle, Arc::clone(&registry));
        defs
    });
    &DEFS
}

fn definitions(
    with_hand: bool,
    images: bool,
    files: bool,
    credential_selector: bool,
    with_subagents: bool,
    with_user_input: bool,
    with_account: bool,
) -> Vec<nanocode::oai::ToolDefinition> {
    // Match the SDK's direct-tool order and canonicalization in both the Lite
    // inventory and ordinary requests.
    let mut specs = tools::specs_for(credential_selector);
    for spec in &mut specs {
        crate::images::extend(spec, images, images, false, files);
    }
    if images {
        specs.push(crate::images::spec());
    }
    if with_hand {
        specs.push(crate::hands::checkout_spec());
    }
    if with_user_input {
        specs.push(crate::user_input::spec());
    }
    if with_account {
        specs.push(crate::account_calls::spec());
    }
    let mut defs: Vec<nanocode::oai::ToolDefinition> = specs
        .into_iter()
        .map(|s| nanocode::oai::ToolDefinition::function(s.name, s.description, s.input_schema))
        .collect();
    defs.push(nanocode::codex_tools::extensions::definition(
        "update_up_next",
    ));
    if with_subagents {
        defs.extend_from_slice(subagent_definitions());
    }
    defs.sort_unstable_by(|a, b| a.name().cmp(b.name()));
    nanocode::oai::responses::canonicalize_tool_definitions(defs)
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
        || take("parallel_tool_calls") != Some("false")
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
    let declared = received["tools"][0]["tools"].as_array();
    let has = |name: &str| declared.is_some_and(|items| items.iter().any(|t| t["name"] == name));
    let with_hand = has(crate::hands::CHECKOUT);
    let saved_images = has(crate::images::GENERATE);
    let with_subagents = has("spawn_agent");
    let with_user_input = has(crate::user_input::NAME);
    let with_account = has(crate::account_calls::NAME);
    let execute_has = |property: &str| {
        declared.is_some_and(|items| {
            items.iter().any(|t| {
                t["name"] == tools::EXECUTE && t["parameters"]["properties"][property].is_object()
            })
        })
    };
    let credential_selector = execute_has("credentials");
    let files = execute_has("attach");
    let functions = definitions(
        with_hand,
        saved_images,
        files,
        credential_selector,
        with_subagents,
        with_user_input,
        with_account,
    );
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
        definitions(
            with_hand,
            images,
            files,
            credential_selector,
            with_subagents,
            with_user_input,
            with_account,
        )
    };
    let parallel = RawValue::from_string("true".into())?;
    let tools = to_raw_value(&functions)?;
    let input = to_raw_value(rest)?;
    let reasoning = to_raw_value(&reasoning)?;
    fields.insert("parallel_tool_calls", &parallel);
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

    #[test]
    fn ordinary_preserves_declared_tools_and_parallelism() {
        for with_hand in [false, true] {
            for images in [false, true] {
                for credential_selector in [false, true] {
                    for with_subagents in [false, true] {
                        for with_user_input in [false, true] {
                            check_wire(
                                with_hand,
                                images,
                                credential_selector,
                                with_subagents,
                                with_user_input,
                            );
                        }
                    }
                }
            }
        }
    }

    fn check_wire(
        with_hand: bool,
        images: bool,
        credential_selector: bool,
        with_subagents: bool,
        with_user_input: bool,
    ) {
        let mut cfg = ModelConfig::for_sim(Model::Astra63);
        cfg.responses_transport = ResponsesTransport::Https;
        cfg.store_responses = false;
        cfg.service_tier = nanocode::ServiceTier::Fast;
        cfg.thinking = nanocode::Thinking::High;

        let mut inventory = ResponseItem::additional_tools(definitions(
            with_hand,
            images,
            crate::reply_files::enabled(),
            credential_selector,
            with_subagents,
            with_user_input,
            false,
        ));
        inventory.set_id(Some(serde_json::from_str(r#""at_fixture""#).unwrap()));
        let profile = RequestProfile::new("fixture", "fixture", Arc::from([inventory]));
        let template =
            RenderTemplate::resolve(&cfg, cfg.model, cfg.thinking, cfg.service_tier, &profile)
                .unwrap();
        let history = ResponseHistory::new(vec![
            ResponseItem::message(
                MessageRole::User,
                [ContentItem::input_text("Read the report")],
            ),
            serde_json::from_value(json!({
                "type": "function_call",
                "name": "centaur_execute",
                "arguments": "{}",
                "call_id": "call_a"
            }))
            .unwrap(),
            serde_json::from_value(json!({
                "type": "function_call_output",
                "call_id": "call_a",
                "output": "additional_tools: parallel_tool_calls"
            }))
            .unwrap(),
        ]);
        let raw = template
            .render(
                ResponsesInput::history(profile.prefix(), &history, None),
                None,
                1,
            )
            .unwrap();
        let parsed_lite: Value = serde_json::from_str(&raw).unwrap();
        assert_eq!(parsed_lite["parallel_tool_calls"], json!(false));

        let mut expected = parsed_lite;
        let inventory = expected["input"].as_array_mut().unwrap().remove(0);
        expected["tools"] = inventory["tools"][0]["tools"].clone();
        expected["parallel_tool_calls"] = json!(true);
        expected["reasoning"]
            .as_object_mut()
            .unwrap()
            .remove("context");
        let result = ordinary(raw.as_bytes(), images).unwrap().unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&result).unwrap(), expected);
        assert_eq!(
            expected["tools"].as_array().unwrap().len(),
            4 + usize::from(with_hand)
                + usize::from(images)
                + usize::from(with_user_input)
                + if with_subagents { 8 } else { 0 }
        );
        // A resumed SDK session can retain the previous release's tool declarations.
        // Only the active brain decides whether pictures are available for this request.
        let mut view = None;
        let mut resumed = expected.clone();
        resumed["tools"] = json!(definitions(
            with_hand,
            !images,
            crate::reply_files::enabled(),
            credential_selector,
            with_subagents,
            with_user_input,
            false,
        ));
        let body = crate::worker::astra_body(raw.as_bytes(), false, (!images).then_some(&mut view))
            .unwrap()
            .unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&body).unwrap(), resumed);

        let compressed = nanocode_zstd::compress(raw.as_bytes(), 3).unwrap();
        let mut zstd_view = None;
        let converted_zstd =
            crate::worker::astra_body(&compressed, true, images.then_some(&mut zstd_view))
                .unwrap()
                .unwrap();
        let decompressed = nanocode_zstd::StreamingDecoder::default()
            .decompress_reuse(&converted_zstd, Default::default(), None)
            .unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&decompressed).unwrap(),
            expected
        );

        let mut duplicate = inventory.clone();
        duplicate["tools"][0]["tools"][0] = inventory["tools"][0]["tools"][1].clone();
        let mut changed = inventory.clone();
        changed["tools"][0]["tools"][0]["parameters"] = json!({});
        // Simulate a pre-bab08ca22d checkpointed session without `update_up_next`:
        // it must stay on Lite (`Ok(None)`) without rewriting or failing.
        let mut without_up_next = inventory.clone();
        without_up_next["tools"][0]["tools"]
            .as_array_mut()
            .unwrap()
            .retain(|t| t["name"] != "update_up_next");
        for input in [
            json!([changed]),
            json!([duplicate]),
            json!([without_up_next]),
            json!([inventory, {"type": "compaction_trigger"}]),
        ] {
            let mut lite: Value = serde_json::from_str(&raw).unwrap();
            lite["input"] = input;
            let body = serde_json::to_vec(&lite).unwrap();
            assert!(ordinary(&body, !images).unwrap().is_none());
            assert!(
                crate::worker::astra_body(&body, false, None)
                    .unwrap()
                    .is_none()
            );
        }
        for (k, v) in [
            ("store", json!(true)),
            ("parallel_tool_calls", json!(true)),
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

    #[test]
    fn ordinary_accepts_live_nanocode_astra63_request_shape() {
        use nanocode::{
            CodexHarness, ModelSelection, Nanocode, OpenAi, ServiceTier, Thinking, Tools, http,
            oai::{OpenAiAuth, transport::ResponsesTransport},
            tool_contract::{Tool, ToolCallFuture, ToolContext, ToolInput, ToolOutput, ToolResult},
            tools::ToolExposure,
        };
        use std::sync::Mutex;

        struct NoopTool(nanocode::tool_contract::ToolDefinition);
        impl Tool for NoopTool {
            fn definition(&self) -> nanocode::tool_contract::ToolDefinition {
                self.0.clone()
            }
            fn execute<'life0, 'life1, 'async_trait>(
                &'life0 self,
                _input: ToolInput,
                _ctx: ToolContext<'life1>,
            ) -> ToolCallFuture<'async_trait, ToolResult>
            where
                'life0: 'async_trait,
                'life1: 'async_trait,
                Self: 'async_trait,
            {
                Box::pin(async { Ok(ToolOutput::text("ok")) })
            }
        }

        type CapturedRequests = Arc<Mutex<Vec<(bool, Vec<u8>)>>>;
        struct CaptureLayer(CapturedRequests);
        impl http::Layer for CaptureLayer {
            fn send<'a>(
                &'a self,
                request: http::Request,
                next: http::Next<'a>,
            ) -> http::BoxFuture<'a, Result<http::Response, http::Error>> {
                let captured = Arc::clone(&self.0);
                Box::pin(async move {
                    let is_lite = request
                        .headers
                        .get("x-openai-internal-codex-responses-lite")
                        .is_some_and(|v| v.as_bytes() == b"true");
                    let compressed = request
                        .headers
                        .get("content-encoding")
                        .is_some_and(|v| v.as_bytes() == b"zstd");
                    let raw = request.body.collect().await?;
                    let body = if compressed {
                        nanocode_zstd::StreamingDecoder::default()
                            .decompress_reuse(&raw, Default::default(), None)
                            .map_err(|e| http::Error::new(e.to_string()))?
                    } else {
                        raw.to_vec()
                    };
                    captured.lock().unwrap().push((is_lite, body));
                    let mut forwarded = request;
                    forwarded.body = raw.into();
                    next.send(forwarded).await
                })
            }
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let (base, server) = rt.block_on(async {
            use axum::{Router, response::IntoResponse, routing::post};
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let app = Router::new().fallback(post(|| async {
                let sse = concat!(
                    "event: response.output_item.done\n",
                    "data: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"msg_1\",\"type\":\"message\",\"status\":\"completed\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ready\"}]}}\n\n",
                    "event: response.completed\n",
                    "data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"status\":\"completed\",\"output\":[{\"id\":\"msg_1\",\"type\":\"message\",\"status\":\"completed\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"ready\"}]}],\"usage\":{\"input_tokens\":10,\"input_tokens_details\":{\"cached_tokens\":0},\"output_tokens\":2,\"output_tokens_details\":{\"reasoning_tokens\":0},\"total_tokens\":12}}}\n\n",
                );
                ([("content-type", "text/event-stream")], sse).into_response()
            }));
            let handle = tokio::spawn(async move { axum::serve(listener, app).await });
            (base, handle)
        });
        let _server_thread = std::thread::spawn(move || {
            let _ = rt.block_on(server);
        });

        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let captured = Arc::new(Mutex::new(Vec::new()));
                let openai = OpenAi::builder(OpenAiAuth::host_managed_chatgpt())
                    .api_base_url(&base)
                    .http_layer(CaptureLayer(Arc::clone(&captured)))
                    .transport(ResponsesTransport::Https)
                    .websocket_warmup(false)
                    .build()
                    .unwrap();

                let mut tools = Tools::builder()
                    .without_defaults()
                    .exposure(ToolExposure::DirectOnly);
                for mut spec in tools::specs_for(true) {
                    crate::images::extend(
                        &mut spec,
                        true,
                        true,
                        false,
                        crate::reply_files::enabled(),
                    );
                    tools =
                        tools.tool(NoopTool(nanocode::tool_contract::ToolDefinition::function(
                            spec.name,
                            spec.description,
                            std::mem::take(&mut spec.input_schema),
                        )));
                }
                let img = crate::images::spec();
                tools = tools.tool(NoopTool(nanocode::tool_contract::ToolDefinition::function(
                    img.name,
                    img.description,
                    img.input_schema,
                )));
                let checkout = crate::hands::checkout_spec();
                tools = tools.tool(NoopTool(nanocode::tool_contract::ToolDefinition::function(
                    checkout.name,
                    checkout.description,
                    checkout.input_schema,
                )));
                let ask = crate::user_input::spec();
                tools = tools.tool(NoopTool(nanocode::tool_contract::ToolDefinition::function(
                    ask.name,
                    ask.description,
                    ask.input_schema,
                )));
                let model: ModelSelection = "gpt-6.3-astra".parse().unwrap();
                let runtime = Nanocode::builder()
                    .openai(
                        CodexHarness::new(openai)
                            .direct_subagents(true)
                            .configure(|b| {
                                Ok(b.service_tier(ServiceTier::Fast)
                                    .additional_instructions(Arc::<str>::from("test instructions")))
                            }),
                    )
                    .tools(tools.build().unwrap())
                    .without_cua()
                    .runner_management(false)
                    .thinking(Thinking::High)
                    .build_async()
                    .await
                    .unwrap();

                let (agent, _events) = runtime
                    .spawn()
                    .harness_model(model)
                    .thinking(Thinking::High)
                    .build()
                    .await
                    .unwrap();
                agent
                    .prompt("turn one")
                    .await
                    .unwrap()
                    .result()
                    .await
                    .unwrap();
                agent
                    .prompt("turn two")
                    .await
                    .unwrap()
                    .result()
                    .await
                    .unwrap();

                let requests = captured.lock().unwrap().clone();
                assert_eq!(requests.len(), 2);
                let mut converted_tools = Vec::new();
                let mut cache_keys = Vec::new();
                for (is_lite, body) in &requests {
                    assert!(is_lite, "Astra63 SDK request must carry Lite header");
                    let raw_json: Value = serde_json::from_slice(body).unwrap();
                    assert_eq!(raw_json["parallel_tool_calls"], json!(false));
                    assert_eq!(raw_json["service_tier"], json!("priority"));

                    let mut view = None;
                    let rewritten = crate::worker::astra_body(body, false, Some(&mut view))
                        .expect("astra_body must not reject live SDK request")
                        .expect("astra_body must convert live Astra63 Fast request");
                    let ordinary_json: Value = serde_json::from_slice(&rewritten).unwrap();
                    assert_eq!(ordinary_json["parallel_tool_calls"], json!(true));
                    assert!(ordinary_json["reasoning"].get("context").is_none());
                    let tool_names: Vec<&str> = ordinary_json["tools"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|t| t["name"].as_str().unwrap())
                        .collect();
                    assert!(tool_names.contains(&"update_up_next"));
                    assert!(tool_names.contains(&"spawn_agent"));
                    assert!(tool_names.contains(&"centaur_generate_image"));
                    assert!(tool_names.contains(&"centaur_hand_checkout"));
                    assert!(tool_names.contains(&crate::user_input::NAME));
                    converted_tools.push(serde_json::to_vec(&ordinary_json["tools"]).unwrap());
                    cache_keys.push(ordinary_json["prompt_cache_key"].clone());
                }
                // Byte-identical tool declarations and cache key across turns (no KV-cache bust).
                assert_eq!(converted_tools[0], converted_tools[1]);
                assert_eq!(cache_keys[0], cache_keys[1]);
            });
    }
}
