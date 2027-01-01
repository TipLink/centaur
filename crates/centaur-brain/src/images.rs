//! Images stay in the thread as typed content. A single cell can explicitly
//! import a generated PNG or show a file. Neither operation exposes a brain path.
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use base64::{Engine as _, engine::general_purpose::STANDARD};
use centaur_codemode_protocol::tools::{EXECUTE, ToolSpec};
use nanocode::{
    oai::{
        ResponseItem,
        responses::{FunctionOutputBody, FunctionOutputContent},
        transport::host::{
            ConnectedHost, HostConnectRequest, HostConnectionMetadata, HostError, HostFuture,
            HostHttpBody, HostHttpResponse, HostTransport,
        },
    },
    process::{FileHost, ProcessFuture},
    tool_contract::{
        SharedHistory, Tool, ToolCallFuture, ToolContext, ToolDefinition, ToolInput, ToolOutput,
        ToolResult,
    },
};
use nanocode_types_core::{
    ImageDetail,
    tools::{ToolOutputBody, ToolOutputContent},
};
use serde_json::{Value, json};

use crate::codemode;

pub const GENERATE: &str = "centaur_generate_image";
/// Maximum data-URL length for Claude `preview_image` tool outputs (~225 KiB
/// raw JPEG, ~77k estimated tokens in Nanocode's base64 heuristic). Keeps
/// dense 150-dpi document pages legible and stays under the Bedrock gateway's
/// 3,932,160-byte image limit, while staying below Nanocode's 167k compaction
/// threshold for one preview per response up to ~90k tokens of context.
pub const CLAUDE_PREVIEW_MAX_DATA_URL_BYTES: usize = 300 * 1024;
/// Maximum edge length Nanocode's Claude backend resizes images to before
/// sending them.
const CLAUDE_PREVIEW_MAX_DIMENSION: u32 = 1568;
const BASE: &str = "https://chatgpt.com/backend-api/codex";
const PNG: &str = "data:image/png;base64,";

pub fn spec() -> ToolSpec {
    ToolSpec {
        name: GENERATE,
        description: "Generate or edit raster imagery (photos, backgrounds, artwork, physical concepts, avatars) or edit the last images in this thread. Do not use for app/product UI screens, component mockups, or design-system layouts when Figma or a design skill is available—check those first. The result is visible to you. Use its call ID in centaur_execute to work with generated.png.",
        input_schema: json!({
            "type":"object", "additionalProperties":false, "required":["prompt"],
            "properties": {
                "prompt":{"type":"string","minLength":1},
                "transparent_background":{"type":"boolean"},
                "num_last_images_to_include":{"type":"integer","minimum":1,"maximum":5,
                    "description":"Edit the last N images, including previews. Omit to generate a new image."}
            }
        }),
    }
}

pub fn extend(
    spec: &mut ToolSpec,
    generated_images: bool,
    preview_images: bool,
    single_preview_per_response: bool,
    files: bool,
) {
    if spec.name == EXECUTE {
        let props = &mut spec.input_schema["properties"];
        if files {
            props["attach"] = json!({"type":"array","maxItems":centaur_codemode_protocol::wire::MAX_ATTACHMENTS,
                "description":"Replace the reply files with these cell-relative paths. Omit to keep or pass [] to clear.",
                "items":{"type":"object","additionalProperties":false,"required":["path"],
                "properties":{"path":{"type":"string","minLength":1},"alt":{"type":"string"}}}});
        }
        if generated_images {
            props["generated_image"] = json!({"type":"string","minLength":1,
                "description":"Prior centaur_generate_image call ID. Makes the PNG available to connectors at generated.png in this cell only."});
        }
        if preview_images {
            let description = if single_preview_per_response {
                "Show yourself one image from a connector's cell-relative output path, e.g. after tools.hand.pull_file in this cell. Does not post it. Preview one image per response; wait for it before the next."
            } else {
                "Show yourself one image from a connector's cell-relative output path, e.g. after tools.hand.pull_file in this cell. Does not post it."
            };
            props["preview_image"] = json!({"type":"string","minLength":1,
                "description":description});
        }
    }
}

// Nanocode's direct tools currently receive an empty ToolContext history. Use
// only typed image inputs from this thread's current stateless model request.
// No prompt text, local paths or previous request are needed to edit an image.
pub type View = Option<Arc<SharedHistory>>;

pub fn capture(input: &serde_json::value::RawValue) -> View {
    if !input.get().contains("\"input_image\"") {
        return None;
    }
    let raw: Vec<&serde_json::value::RawValue> = serde_json::from_str(input.get()).ok()?;
    let mut items = Vec::new();
    let mut has_image = false;
    for raw in raw {
        let text = raw.get();
        if !text.contains("\"input_image\"")
            && !text.contains("\"function_call\"")
            && !text.contains("\"compaction_trigger\"")
        {
            continue;
        }
        let mut item: Value = serde_json::from_str(text).ok()?;
        let field = match item["type"].as_str()? {
            "compaction_trigger" => return None,
            "function_call" => {
                items.push(serde_json::from_value(json!({
                    "type":"function_call","call_id":item["call_id"],"name":item["name"],"arguments":""
                })).ok()?);
                continue;
            }
            "message" if item["role"] == "user" => "content",
            "function_call_output" => "output",
            _ => continue,
        };
        let Some(parts) = item[field].as_array_mut() else {
            continue;
        };
        parts.retain(|part| part["type"] == "input_image");
        if parts.is_empty() {
            continue;
        }
        // Do not skip an unsupported recent reference and silently edit an older one.
        if parts.iter().any(|part| {
            part["image_url"]
                .as_str()
                .is_none_or(|url| !url.starts_with("data:image/"))
        }) {
            return None;
        }
        for part in parts {
            let url = part["image_url"].take();
            *part = json!({"type":"input_image"});
            part["image_url"] = url;
        }
        item.as_object_mut()?
            .retain(|key, _| matches!(key.as_str(), "type" | "role" | "call_id") || key == field);
        items.push(serde_json::from_value(item).ok()?);
        has_image = true;
    }
    has_image.then(|| Arc::new(SharedHistory::new(Arc::new(items))))
}

pub struct Generate {
    pub execution: codemode::ExecutionLock,
    pub turns: Arc<dyn codemode::Turns>,
    pub backend: Arc<dyn Tool>,
}

impl Tool for Generate {
    fn definition(&self) -> ToolDefinition {
        let s = spec();
        ToolDefinition::function(s.name, s.description, s.input_schema)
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
            let Ok(args) = input.decode_json::<Value>() else {
                return Ok(ToolOutput::error("Expected image generation arguments."));
            };
            if args.get("referenced_image_paths").is_some()
                || args["prompt"].as_str().is_none_or(|s| s.trim().is_empty())
            {
                return Ok(ToolOutput::error(
                    "Supply a prompt. For edits, use recent thread images, not paths.",
                ));
            }
            let saved;
            let context = if let Some(count) = args.get("num_last_images_to_include") {
                if !matches!(count.as_u64(), Some(1..=5)) {
                    return Ok(ToolOutput::error("Specify one to five recent images."));
                }
                if context.history().is_empty() {
                    let Some(view) = self
                        .execution
                        .slot(context.session_id())
                        .lock()
                        .await
                        .clone()
                    else {
                        return Ok(ToolOutput::error(
                            "No recent images available. Supply an image before editing.",
                        ));
                    };
                    saved = view;
                    context.with_shared_history(&saved)
                } else {
                    context
                }
            } else {
                context
            };
            // Check access after any wait for a preceding cell.
            let Ok(Some(turn)) = self.turns.running().await else {
                return Ok(ToolOutput::error(codemode::UNAVAILABLE));
            };
            let Some(token) = turn.token.filter(|t| t.as_of.is_none()) else {
                return Ok(ToolOutput::error(codemode::UNAVAILABLE));
            };
            if token.expires_at <= codemode::now_secs() {
                return Ok(ToolOutput::error(codemode::EXPIRED));
            }
            let id = context.call_id();
            let result = self.backend.execute(input, context).await?;
            // Do not project provider error bodies, file-system hints, or base64 into text.
            if result.success
                && let ToolOutputBody::Content(items) = result.output
            {
                for item in items {
                    if let ToolOutputContent::InputImage { image_url, .. } = item
                        && let Some(png) = image_url.strip_prefix(PNG)
                        && let Some(image) = checked_image(png.to_owned(), true, None).await
                    {
                        return Ok(with_image(
                            format!(
                                "Image ready. Use generated_image={id:?} in centaur_execute for generated.png. Nothing delivered yet."
                            ),
                            image,
                        ));
                    }
                }
            }
            Ok(ToolOutput::error(
                "The image service did not return a usable PNG. No image was delivered.",
            ))
        })
    }
}

// Resolve only the image produced by this exact tool in the current conversation.
// A textual claim or an arbitrary connector result cannot supply the file.
pub fn generated<'a>(history: &'a [ResponseItem], id: &str) -> Option<&'a str> {
    let mut seen = false;
    let mut png = None;
    for item in history {
        match item {
            ResponseItem::FunctionCall { name, call_id, .. } if &**call_id == id => {
                if seen || &**name != GENERATE {
                    return None;
                }
                seen = true;
            }
            ResponseItem::FunctionCallOutput {
                call_id, output, ..
            } if &**call_id == id => {
                if !seen || png.is_some() {
                    return None;
                }
                let FunctionOutputBody::Content(content) = output else {
                    return None;
                };
                let mut images = content.iter().filter_map(|part| match part {
                    FunctionOutputContent::InputImage { image_url, .. } => Some(image_url.as_ref()),
                    _ => None,
                });
                png = Some(images.next()?.strip_prefix(PNG)?);
                if images.next().is_some() {
                    return None;
                }
            }
            _ => {}
        }
    }
    png
}

pub async fn preview(
    text: String,
    preview: Option<String>,
    max_data_url_bytes: Option<usize>,
) -> ToolOutput {
    if let Some(bytes) = preview
        && let Some(image) = checked_image(bytes, false, max_data_url_bytes).await
    {
        return with_image(text, image);
    }
    ToolOutput::text(format!(
        "{text}\nThe cell ran, but the preview was missing or invalid. Do not repeat any actions for a preview."
    ))
}

fn with_image(text: String, image_url: String) -> ToolOutput {
    ToolOutput::content(vec![
        ToolOutputContent::InputText { text },
        ToolOutputContent::InputImage {
            image_url,
            detail: ImageDetail::Original,
        },
    ])
}

async fn checked_image(
    encoded: String,
    require_png: bool,
    max_data_url_bytes: Option<usize>,
) -> Option<String> {
    if let Some(max_bytes) = max_data_url_bytes {
        let encoded = nanocode_executor::spawn_blocking(move || {
            let bytes = STANDARD.decode(&encoded).ok()?;
            let mime = nanocode_image::guess_format(&bytes)?.mime_type();
            (matches!(
                mime,
                "image/png" | "image/jpeg" | "image/webp" | "image/gif"
            ) && (!require_png || mime == "image/png"))
                .then_some(encoded)
        })
        .await
        .ok()
        .flatten()?;
        let (prepared_b64, prepared_mime) =
            nanocode_image::prepare_base64_images(vec![encoded], CLAUDE_PREVIEW_MAX_DIMENSION)
                .await
                .into_iter()
                .next()?
                .ok()?;
        return nanocode_executor::spawn_blocking(move || {
            let url = format!("data:{prepared_mime};base64,{prepared_b64}");
            let final_url = if url.len() > max_bytes {
                nanocode_image::fit_data_url(&url, max_bytes).ok()?
            } else {
                url
            };
            if let Some((_, b64)) = final_url.split_once(";base64,")
                && let Ok(final_bytes) = STANDARD.decode(b64)
                && let Some(final_fmt) = nanocode_image::guess_format(&final_bytes)
                && let Ok(decoder) = nanocode_image::Decoder::new(
                    &final_bytes,
                    final_fmt,
                    nanocode_image::Limits {
                        alloc_bytes_max: nanocode_image::DEFAULT_ALLOC_BYTES_MAX,
                        dimension_max: None,
                    },
                )
            {
                let (w, h) = decoder.dimensions();
                nanocode_image::remember(&final_bytes, w, h);
            }
            Some(final_url)
        })
        .await
        .ok()
        .flatten();
    }
    nanocode_executor::spawn_blocking(move || {
        let bytes = STANDARD.decode(&encoded).ok()?;
        let format = nanocode_image::guess_format(&bytes)?;
        let mime = format.mime_type();
        if !matches!(
            mime,
            "image/png" | "image/jpeg" | "image/webp" | "image/gif"
        ) || (require_png && mime != "image/png")
        {
            return None;
        }
        let image = nanocode_image::Decoder::new(
            &bytes,
            format,
            nanocode_image::Limits {
                alloc_bytes_max: nanocode_image::DEFAULT_ALLOC_BYTES_MAX,
                dimension_max: None,
            },
        )
        .and_then(nanocode_image::Decoder::decode)
        .ok()?
        .image;
        nanocode_image::remember(&bytes, image.width(), image.height());
        Some(format!("data:{mime};base64,{encoded}"))
    })
    .await
    .ok()
    .flatten()
}

pub fn backend(client: nanocode_http::Client) -> Arc<dyn Tool> {
    Arc::new(nanocode::codex_tools::image_generation_tool(
        BASE,
        Arc::new(Images(client)),
        Arc::new(NoFiles),
        PathBuf::new(),
    ))
}

// Only the ordinary Iron Proxy path supplies the subscription identity.
// Do not forward Responses headers, browser sessions, hints or credentials.
struct Images(nanocode_http::Client);
struct Body(nanocode_http::Response);

impl HostHttpBody for Body {
    fn next(&mut self) -> HostFuture<'_, Result<Option<Vec<u8>>, HostError>> {
        Box::pin(async move {
            self.0
                .chunk()
                .await
                .map(|chunk| chunk.map(|bytes| bytes.to_vec()))
                .map_err(|_| HostError::new("image response interrupted"))
        })
    }
}

impl HostTransport for Images {
    fn connect<'a>(
        &'a self,
        _: HostConnectRequest<'a>,
    ) -> HostFuture<'a, Result<ConnectedHost, HostError>> {
        Box::pin(async { Err(HostError::new("image requests require HTTPS")) })
    }

    fn http<'a>(
        &'a self,
        request: HostConnectRequest<'a>,
        body: &'a str,
    ) -> HostFuture<'a, Result<HostHttpResponse, HostError>> {
        Box::pin(async move {
            if !matches!(
                request.endpoint().strip_prefix(BASE),
                Some("/images/generations" | "/images/edits")
            ) || request.sends_bearer_token()
                || request.account_id().is_some()
            {
                return Err(HostError::new("unexpected image request"));
            }
            let response = self
                .0
                .post(request.endpoint())
                .header("content-type", "application/json")
                .body(body.to_owned())
                .send()
                .await
                .map_err(|_| HostError::new("image service unavailable"))?;
            if !response.status().is_success() {
                return Err(HostError::new("image request refused"));
            }
            Ok(HostHttpResponse {
                metadata: HostConnectionMetadata::new(response.status().as_u16()),
                body: Box::new(Body(response)),
            })
        })
    }

    fn sleep<'a>(&'a self, _: &'a str, duration: Duration) -> HostFuture<'a, ()> {
        Box::pin(nanocode_executor::sleep(duration))
    }
}

// The SDK normally reads local paths and saves a copy. The brain has no
// user workspace. Its only input and output are typed session images.
struct NoFiles;
impl FileHost for NoFiles {
    fn read<'a>(&'a self, _: &'a Path) -> ProcessFuture<'a, Result<Option<String>, String>> {
        Box::pin(async { Ok(None) })
    }
    fn write<'a>(&'a self, _: &'a Path, _: &'a str) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("no brain filesystem".into()) })
    }
    fn remove<'a>(&'a self, _: &'a Path) -> ProcessFuture<'a, Result<(), String>> {
        Box::pin(async { Err("no brain filesystem".into()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::value::to_raw_value;

    const SAMPLE: &str = "data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAABAAAAAQCAIAAACQkWg2AAAAFUlEQVR4nGNgYPhPIhrVMKph2GoAAJLb/wFh5Z4RAAAAAElFTkSuQmCC";

    #[tokio::test]
    async fn direct_edit_uses_the_current_thread_pixels_only_while_authorized() {
        use codemode::{Running, TurnToken, tests::Fixed};

        struct Edit;
        struct Reply(Option<Vec<u8>>);
        impl HostHttpBody for Reply {
            fn next(&mut self) -> HostFuture<'_, Result<Option<Vec<u8>>, HostError>> {
                Box::pin(async { Ok(self.0.take()) })
            }
        }
        impl HostTransport for Edit {
            fn connect<'a>(
                &'a self,
                _: HostConnectRequest<'a>,
            ) -> HostFuture<'a, Result<ConnectedHost, HostError>> {
                panic!("no websocket")
            }
            fn sleep<'a>(&'a self, _: &'a str, _: Duration) -> HostFuture<'a, ()> {
                panic!("no retries")
            }
            fn http<'a>(
                &'a self,
                req: HostConnectRequest<'a>,
                body: &'a str,
            ) -> HostFuture<'a, Result<HostHttpResponse, HostError>> {
                Box::pin(async move {
                    assert_eq!(req.endpoint(), format!("{BASE}/images/edits"));
                    let request: Value = serde_json::from_str(body).unwrap();
                    assert_eq!(request["images"][0]["image_url"], SAMPLE);
                    let data = json!({"data":[{"b64_json":SAMPLE.strip_prefix(PNG).unwrap()}]});
                    Ok(HostHttpResponse {
                        metadata: HostConnectionMetadata::new(200),
                        body: Box::new(Reply(Some(data.to_string().into_bytes()))),
                    })
                })
            }
        }
        let view = capture(
            &to_raw_value(&json!([{"type":"message","role":"user","content":[
            {"type":"input_image","image_url":SAMPLE}]}]))
            .unwrap(),
        );
        let token = TurnToken {
            requester: None,
            token: "test".into(),
            expires_at: i64::MAX,
            as_of: None,
        };
        let turns = |token| {
            Arc::new(Fixed(Some(Running {
                speaker: None,
                account_approver: None,
                cancel_requested: false,
                caller: None,
                request_id: "run".into(),
                token,
                bot_token: None,
                hands_token: None,
            })))
        };
        let execution = codemode::ExecutionLock::default();
        *execution.slot("one").lock().await = view;
        let mut tool = Generate {
            backend: Arc::new(nanocode::codex_tools::image_generation_tool(
                BASE,
                Arc::new(Edit),
                Arc::new(NoFiles),
                PathBuf::new(),
            )),
            execution,
            turns: turns(Some(token.clone())),
        };
        async fn edit(tool: &Generate) -> ToolResult {
            let context = ToolContext::new("codex", "one", "call", &[], usize::MAX);
            let args = json!({"prompt":"Change the color","num_last_images_to_include":1});
            tool.execute(ToolInput::Function(to_raw_value(&args).unwrap()), context)
                .await
        }
        assert!(edit(&tool).await.unwrap().success);
        for denied in [
            None,
            Some(TurnToken {
                expires_at: 0,
                ..token.clone()
            }),
            Some(TurnToken {
                as_of: Some("yesterday".into()),
                ..token.clone()
            }),
        ] {
            tool.turns = turns(denied);
            assert!(!edit(&tool).await.unwrap().success);
        }
        tool.turns = turns(Some(token));
        *tool.execution.slot("one").lock().await = None;
        assert!(!edit(&tool).await.unwrap().success);
    }

    #[test]
    fn only_typed_images_are_visible_and_delivery_needs_a_unique_generation_call() {
        let user = json!({"type":"message","role":"user","content":[
            {"type":"input_text","text":"not retained"},
            {"type":"input_image","image_url":SAMPLE}]});
        let call = json!({"type":"function_call","call_id":"a","name":GENERATE,"arguments":"not retained"});
        let result = json!({"type":"function_call_output","call_id":"a","output":[
            {"type":"input_text","text":"not retained"},
            {"type":"input_image","image_url":SAMPLE}]});
        let read = |items: Value| capture(&to_raw_value(&items).unwrap()).unwrap();
        let view = read(json!([user, call, result]));
        assert_eq!(view.items().len(), 3);
        assert!(
            !serde_json::to_string(view.items().as_slice())
                .unwrap()
                .contains("not retained")
        );
        assert_eq!(generated(view.items(), "a"), SAMPLE.strip_prefix(PNG));
        assert_eq!(generated(view.items(), "b"), None);
        for invalid in [
            json!([user]),
            json!([result, call]),
            json!([call, call, result]),
            json!([call, result, result]),
            json!([{"type":"function_call","name":EXECUTE,"call_id":"a"},result]),
        ] {
            assert_eq!(generated(read(invalid).items(), "a"), None);
        }
        for invalid in [
            json!({"file_id":"other"}),
            json!({"image_url":"https://example.invalid/image"}),
        ] {
            let mut last = invalid;
            last["type"] = json!("input_image");
            let input = json!([user,{"type":"message","role":"user","content":[last]}]);
            assert!(capture(&to_raw_value(&input).unwrap()).is_none());
        }
    }

    #[test]
    fn the_request_replaces_the_view_including_for_empty_or_partial_replays() {
        let mut body = json!({"model":"gpt-6.3-astra","store":false,"parallel_tool_calls":false,
            "input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":SAMPLE}]}]});
        let mut view = None;
        let mut compact = body["input"].clone();
        compact
            .as_array_mut()
            .unwrap()
            .push(json!({"type":"compaction_trigger"}));
        assert!(capture(&to_raw_value(&compact).unwrap()).is_none());
        for key in ["previous_response_id", "compaction_trigger", "input"] {
            let bytes = nanocode_zstd::compress(&serde_json::to_vec(&body).unwrap(), 3).unwrap();
            crate::worker::astra_body(&bytes, true, Some(&mut view)).unwrap();
            assert!(view.is_some());
            let mut other = body.clone();
            other[key] = if key == "input" {
                json!([])
            } else {
                json!("previous")
            };
            crate::worker::astra_body(&serde_json::to_vec(&other).unwrap(), false, Some(&mut view))
                .unwrap();
            assert!(view.is_none());
        }
        body["input"] = json!([{"type":"message","role":"user","content":[{"type":"input_text","text":SAMPLE}]}]);
        assert!(capture(&to_raw_value(&body["input"]).unwrap()).is_none());
    }

    #[test]
    fn spec_routes_app_ui_mockups_to_figma_while_allowing_raster_imagery() {
        let s = spec();
        assert_eq!(s.name, GENERATE);
        assert!(s.description.contains("raster imagery"));
        assert!(s.description.contains("app/product UI screens"));
        assert!(s.description.contains("Figma or a design skill"));
    }

    #[tokio::test]
    async fn preview_rejects_truncated_png_and_keeps_the_cell_receipt() {
        let result = preview(
            "posted once".into(),
            Some(STANDARD.encode(b"\x89PNG\r\n\x1a\n")),
            None,
        )
        .await;
        let ToolOutputBody::Text(text) = result.output else {
            panic!("accepted a PNG header")
        };
        assert!(result.success && text.contains("posted once") && text.contains("Do not repeat"));
        assert_eq!(
            checked_image(SAMPLE.strip_prefix(PNG).unwrap().into(), true, None)
                .await
                .as_deref(),
            Some(SAMPLE)
        );
    }

    #[tokio::test]
    async fn claude_preview_exposes_preview_without_generation_and_returns_image() {
        let mut spec = centaur_codemode_protocol::tools::specs().pop().unwrap();
        extend(&mut spec, false, true, true, false);
        let props = &spec.input_schema["properties"];
        assert!(props.get("preview_image").is_some());
        assert!(
            props["preview_image"]["description"]
                .as_str()
                .unwrap_or_default()
                .contains("Preview one image per response; wait for it before the next.")
        );
        assert!(props.get("generated_image").is_none());
        assert!(props.get("attach").is_none());

        let mut astra_spec = centaur_codemode_protocol::tools::specs().pop().unwrap();
        extend(&mut astra_spec, true, true, false, false);
        assert!(
            !astra_spec.input_schema["properties"]["preview_image"]["description"]
                .as_str()
                .unwrap_or_default()
                .contains("Preview one image per response")
        );

        let result = preview(
            "cell ok".into(),
            Some(SAMPLE.strip_prefix(PNG).unwrap().into()),
            Some(CLAUDE_PREVIEW_MAX_DATA_URL_BYTES),
        )
        .await;
        assert!(result.success);
        let ToolOutputBody::Content(items) = result.output else {
            panic!("expected image tool output for Claude preview")
        };
        assert!(matches!(
            items.as_slice(),
            [
                ToolOutputContent::InputText { text },
                ToolOutputContent::InputImage { image_url, .. }
            ] if text == "cell ok" && image_url == SAMPLE
        ));
    }
}
