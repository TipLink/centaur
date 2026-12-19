//! The input half of the blocks protocol that api-rs writes to a harness.

use base64::Engine as _;
use nanocode::backend::{Prompt, PromptInput};
use nanocode_types_core::UserInput;
use serde_json::Value;

/// Largest non-image text attachment decoded inline into a turn prompt.
const MAX_INLINE_TEXT_BYTES: usize = 64 * 1024;
/// Maximum number of image inputs passed to the model per turn.
const MAX_IMAGES_PER_TURN: usize = 10;
/// Maximum aggregate base64 image payload across a single turn (24 MiB).
const MAX_IMAGE_BASE64_BYTES_PER_TURN: usize = 24 * 1024 * 1024;

// The pinned Claude adapter validates the *original* prompt when reconstructing a
// durable turn, before its normal image preparation. Match its decoded-byte limit.
const CLAUDE_IMAGE_BYTES: usize = 5 * 1024 * 1024;

pub async fn prepare_prompt(mut prompt: Prompt, backend: &str) -> Result<Prompt, &'static str> {
    if backend == "claude"
        && let PromptInput::Content(items) = &prompt.instruction
        && items
            .iter()
            .any(|item| matches!(item, UserInput::Image { .. }))
    {
        prompt = nanocode_executor::spawn_blocking(move || {
            if let PromptInput::Content(items) = &mut prompt.instruction {
                // Claude replays at most 100 content items. Keep valid prompts unchanged.
                // Joining adjacent text as in join_or_continue leaves at most 21 items
                // around the ten images admitted by ImageBudget.
                if items.len() > 100 {
                    items.dedup_by(|next, prior| match (next, prior) {
                        (UserInput::Text { text }, UserInput::Text { text: before }) => {
                            before.push('\n');
                            before.push_str(text);
                            true
                        }
                        _ => false,
                    });
                }
                for item in items {
                    if let UserInput::Image { image_url, .. } = item
                        && fit_claude_image(image_url).is_none()
                    {
                        *item = UserInput::Text {
                            text: "[image omitted: unable to prepare this image. Ask for a smaller PNG or JPEG before comparing it.]".to_owned(),
                        };
                    }
                }
            }
            prompt
        })
        .await
        .map_err(|_| "image preparation failed")?;
    }
    Ok(prompt)
}

fn fit_claude_image(url: &mut String) -> Option<()> {
    let (mime, data) = url.strip_prefix("data:")?.split_once(";base64,")?;
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(data)
        .ok()?;
    let format = nanocode_image::guess_format(&bytes)?;
    if !matches!(
        mime,
        "image/jpeg" | "image/png" | "image/webp" | "image/gif"
    ) || format.mime_type() != mime
    {
        return None;
    }
    if bytes.len() > CLAUDE_IMAGE_BYTES {
        drop(bytes);
        // fit_data_url budgets the whole JPEG URL. Round down to full base64 groups.
        let budget = "data:image/jpeg;base64,".len() + CLAUDE_IMAGE_BYTES / 3 * 4;
        *url = nanocode_image::fit_data_url(url, budget).ok()?;
    } else {
        // fit_data_url returns in-budget input untouched, even a bare
        // file signature. Decode once before admitting it to the log.
        let limits = nanocode_image::Limits {
            alloc_bytes_max: nanocode_image::DEFAULT_ALLOC_BYTES_MAX,
            dimension_max: None,
        };
        let image = nanocode_image::Decoder::new(&bytes, format, limits)
            .and_then(nanocode_image::Decoder::decode)
            .ok()?
            .image;
        // Let Nanocode reuse the validation for images that need no resizing.
        nanocode_image::remember(&bytes, image.width(), image.height());
    }
    Some(())
}

#[derive(Debug)]
pub enum Input {
    User(UserTurn),
    Interrupt,
    Ignored,
}

#[derive(Debug)]
pub struct UserTurn {
    pub model: Option<String>,
    pub reasoning: Option<String>,
    pub prompt: Prompt,
    pub images: ImageBudget,
    pub goal_text: String,
    pub client_user_message_id: Option<String>,
}

#[derive(Debug, Default)]
pub struct ImageBudget {
    // Include unnamed images so the count covers every admitted input.
    files: Vec<Option<String>>,
    base64_bytes: usize,
}

impl ImageBudget {
    fn reserve(&mut self, base64_bytes: usize, id: Option<&str>) -> Result<(), &'static str> {
        if self.files.len() >= MAX_IMAGES_PER_TURN {
            return Err("per-turn image limit reached");
        }
        if self.base64_bytes.saturating_add(base64_bytes) > MAX_IMAGE_BASE64_BYTES_PER_TURN {
            return Err("per-turn image payload limit exceeded");
        }
        self.files.push(id.map(sanitize_label));
        self.base64_bytes += base64_bytes;
        Ok(())
    }

    /// Preparation can replace an invalid image with text. In that case an
    /// unconfirmed file should be sent again, never silently marked delivered.
    pub fn confirmed_files(self, prepared: &Prompt) -> Vec<String> {
        if !self.files.is_empty()
            && let PromptInput::Content(items) = &prepared.instruction
            && items
                .iter()
                .filter(|item| matches!(item, UserInput::Image { .. }))
                .count()
                == self.files.len()
        {
            return self.files.into_iter().flatten().collect();
        }
        Vec::new()
    }
}

pub fn parse(line: &str) -> Result<Input, String> {
    let value: Value =
        serde_json::from_str(line).map_err(|error| format!("input is not JSON: {error}"))?;
    let kind = value
        .get("type")
        .and_then(Value::as_str)
        .ok_or("input has no type")?;
    let thread_key = string(&value, "thread_key");
    match kind {
        "user" => {
            let (prompt, goal_text, images) = prompt(&value, thread_key.as_deref());
            Ok(Input::User(UserTurn {
                model: string(&value, "model"),
                reasoning: string(&value, "reasoning"),
                prompt,
                images,
                goal_text,
                client_user_message_id: string(&value, "client_user_message_id"),
            }))
        }
        "interrupt" => Ok(Input::Interrupt),
        _ => Ok(Input::Ignored),
    }
}

fn string(value: &Value, key: &str) -> Option<String> {
    value
        .get(key)
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

fn str_field<'a>(value: &'a Value, keys: &[&str]) -> Option<&'a str> {
    keys.iter()
        .find_map(|key| value.get(*key).and_then(Value::as_str))
        .filter(|text| !text.is_empty())
}

fn sanitize_label(raw: &str) -> String {
    raw.chars()
        .map(|ch| {
            if ch.is_control() || ch == '\u{2028}' || ch == '\u{2029}' || ch == ']' {
                ' '
            } else {
                ch
            }
        })
        .collect::<String>()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

fn slack_channel(thread_key: Option<&str>) -> Option<&str> {
    let mut parts = thread_key?.split(':').peekable();
    if parts.next()? != "slack" {
        return None;
    }
    if parts.peek() == Some(&"bot") {
        parts.next();
        parts.next();
    }
    parts.find(|segment| matches!(segment.as_bytes().first(), Some(b'C' | b'G' | b'D')))
}

/// Whether `thread_key` addresses a 1:1 Slack DM with a named bot
/// (`slack:bot:<slug>:[<team>:]D<id>...`).
pub(crate) fn is_named_bot_slack_dm(thread_key: &str) -> bool {
    let Some(rest) = thread_key.strip_prefix("slack:bot:") else {
        return false;
    };
    let Some((slug, _)) = rest.split_once(':') else {
        return false;
    };
    if slug.trim().is_empty() {
        return false;
    };
    slack_channel(Some(thread_key)).is_some_and(|channel| channel.starts_with('D'))
}

fn prompt(value: &Value, thread_key: Option<&str>) -> (Prompt, String, ImageBudget) {
    let parts = value
        .pointer("/message/content")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .unwrap_or_default();
    let channel = slack_channel(thread_key);
    let mut items = Vec::new();
    let mut goal_parts = Vec::new();
    let mut has_non_text = false;
    let mut budget = ImageBudget::default();

    for part in parts {
        match part.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(chunk) = part.get("text").and_then(Value::as_str) {
                    items.push(UserInput::Text {
                        text: chunk.to_owned(),
                    });
                    goal_parts.push(chunk.to_owned());
                }
            }
            Some("image") => match str_field(part, &["url", "image_url"]) {
                Some(url) if url.starts_with("data:image/") => {
                    match budget.reserve(url.len(), None) {
                        Ok(()) => {
                            has_non_text = true;
                            items.push(UserInput::Image {
                                image_url: url.to_owned(),
                                detail: None,
                            });
                            goal_parts.push("[image]".to_owned());
                        }
                        Err(reason) => {
                            let note = format!("[image omitted: {reason}]");
                            items.push(UserInput::Text { text: note.clone() });
                            goal_parts.push(note);
                        }
                    }
                }
                Some(_) => {
                    let note = "[image omitted: remote image URLs are not supported]".to_owned();
                    items.push(UserInput::Text { text: note.clone() });
                    goal_parts.push(note);
                }
                None => {
                    let note = "[image attachment: missing url]".to_owned();
                    items.push(UserInput::Text { text: note.clone() });
                    goal_parts.push(note);
                }
            },
            Some("attachment" | "attachment_ref") => {
                push_attachment(
                    part,
                    channel,
                    &mut items,
                    &mut goal_parts,
                    &mut has_non_text,
                    &mut budget,
                );
            }
            Some(other) => {
                let note = format!(
                    "[{} input omitted: not supported yet]",
                    sanitize_label(other)
                );
                items.push(UserInput::Text { text: note.clone() });
                goal_parts.push(note);
            }
            None => {}
        }
    }

    let goal_text = join_or_continue(goal_parts);
    if !has_non_text {
        let texts = items.into_iter().filter_map(|item| match item {
            UserInput::Text { text } => Some(text),
            _ => None,
        });
        return (Prompt::new(join_or_continue(texts)), goal_text, budget);
    }
    (Prompt::content(items), goal_text, budget)
}

fn join_or_continue(parts: impl IntoIterator<Item = String>) -> String {
    let joined = parts.into_iter().collect::<Vec<_>>().join("\n");
    if joined.trim().is_empty() {
        "continue".to_owned()
    } else {
        joined
    }
}

fn push_attachment(
    part: &Value,
    channel: Option<&str>,
    items: &mut Vec<UserInput>,
    goal_parts: &mut Vec<String>,
    has_non_text: &mut bool,
    budget: &mut ImageBudget,
) {
    let name = str_field(part, &["name"]);
    let mime_type = str_field(part, &["mimeType", "mime_type"]);
    let size = part.get("size").and_then(Value::as_u64);
    let file_id = str_field(part, &["fileId", "file_id"]);
    let data_base64 = str_field(part, &["dataBase64"]);
    let fetch_error = str_field(part, &["fetchError"]);
    let mut label = attachment_label(name, mime_type, size, file_id, channel, fetch_error);
    // A steer carries the stored message, without the execution's staged chunks.
    // Keep its file reference and distinguish metadata from actual content.
    if data_base64.is_none() && str_field(part, &["dataBase64Omitted"]).is_some() {
        label.push_str(" (content omitted from this message)");
    }

    if let (Some(mime), Some(data)) = (image_mime(mime_type, name), data_base64) {
        let cleaned: String = data.chars().filter(|ch| !ch.is_whitespace()).collect();
        if !cleaned.is_empty() {
            match budget.reserve(cleaned.len(), file_id) {
                Ok(()) => {
                    *has_non_text = true;
                    items.push(UserInput::Text {
                        text: label.clone(),
                    });
                    items.push(UserInput::Image {
                        image_url: format!("data:{mime};base64,{cleaned}"),
                        detail: None,
                    });
                }
                Err(reason) => {
                    items.push(UserInput::Text {
                        text: format!("{label} (image omitted: {reason})"),
                    });
                }
            }
            goal_parts.push(label);
            return;
        }
    }

    if let Some(data) = data_base64
        && is_text_attachment(mime_type, name)
        && let Some(decoded) = decode_small_utf8(data)
    {
        items.push(UserInput::Text {
            text: format!(
                "{label}\n<attachment_content untrusted=\"true\">\n{decoded}\n</attachment_content>"
            ),
        });
        goal_parts.push(label);
        return;
    }

    items.push(UserInput::Text {
        text: label.clone(),
    });
    goal_parts.push(label);
}

fn attachment_label(
    name: Option<&str>,
    mime_type: Option<&str>,
    size: Option<u64>,
    file_id: Option<&str>,
    channel: Option<&str>,
    fetch_error: Option<&str>,
) -> String {
    let mut fields = vec![format!(
        "name={}",
        name.map(sanitize_label)
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "attachment".to_owned())
    )];
    if let Some(v) = mime_type.map(sanitize_label).filter(|v| !v.is_empty()) {
        fields.push(format!("mime={v}"));
    }
    if let Some(bytes) = size {
        fields.push(format!("size={bytes}"));
    }
    if let Some(id) = file_id.map(sanitize_label).filter(|v| !v.is_empty()) {
        fields.push(format!("file_id={id}"));
        if let Some(ch) = channel.map(sanitize_label).filter(|v| !v.is_empty()) {
            fields.push(format!("channel={ch}"));
        }
    }
    if let Some(err) = fetch_error.map(sanitize_label).filter(|v| !v.is_empty()) {
        fields.push(format!("fetch_error={err}"));
    }
    format!("[attachment: {}]", fields.join(" "))
}

fn image_mime(mime_type: Option<&str>, name: Option<&str>) -> Option<&'static str> {
    if let Some(mime) = mime_type {
        match mime
            .split(';')
            .next()
            .unwrap_or(mime)
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "image/png" => return Some("image/png"),
            "image/jpeg" | "image/jpg" => return Some("image/jpeg"),
            "image/gif" => return Some("image/gif"),
            "image/webp" => return Some("image/webp"),
            _ => return None,
        }
    }
    match name
        .and_then(|n| n.rsplit_once('.'))
        .map(|(_, e)| e.to_ascii_lowercase())
        .as_deref()
    {
        Some("png") => Some("image/png"),
        Some("jpg" | "jpeg") => Some("image/jpeg"),
        Some("gif") => Some("image/gif"),
        Some("webp") => Some("image/webp"),
        _ => None,
    }
}

fn is_text_attachment(mime_type: Option<&str>, name: Option<&str>) -> bool {
    if let Some(mime) = mime_type {
        let base = mime
            .split(';')
            .next()
            .unwrap_or(mime)
            .trim()
            .to_ascii_lowercase();
        if base.starts_with("text/")
            || matches!(
                base.as_str(),
                "application/json"
                    | "application/xml"
                    | "application/javascript"
                    | "application/typescript"
                    | "application/x-yaml"
                    | "application/yaml"
                    | "application/toml"
                    | "application/sql"
                    | "application/x-sh"
                    | "application/csv"
            )
        {
            return true;
        }
    }
    matches!(
        name.and_then(|n| n.rsplit_once('.'))
            .map(|(_, e)| e.to_ascii_lowercase())
            .as_deref(),
        Some(
            "txt"
                | "md"
                | "csv"
                | "tsv"
                | "json"
                | "jsonl"
                | "yaml"
                | "yml"
                | "toml"
                | "xml"
                | "log"
                | "sql"
                | "py"
                | "rs"
                | "ts"
                | "tsx"
                | "js"
                | "jsx"
                | "go"
                | "sh"
                | "html"
                | "css"
        )
    )
}

fn decode_small_utf8(data_base64: &str) -> Option<String> {
    let cleaned: String = data_base64
        .chars()
        .filter(|ch| !ch.is_whitespace())
        .collect();
    if cleaned.len() > (MAX_INLINE_TEXT_BYTES * 4 / 3) + 8 {
        return None;
    }
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(cleaned)
        .ok()?;
    (bytes.len() <= MAX_INLINE_TEXT_BYTES)
        .then(|| String::from_utf8(bytes).ok())
        .flatten()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_png() -> Vec<u8> {
        let pixel =
            nanocode_image::Image::new(1, 1, nanocode_image::Pixels::Rgb8(vec![0, 0, 0])).unwrap();
        nanocode_image::encode_png(&pixel)
    }

    fn png_url(bytes: &[u8]) -> String {
        format!(
            "data:image/png;base64,{}",
            base64::engine::general_purpose::STANDARD.encode(bytes)
        )
    }

    #[test]
    fn claude_checks_decoded_size_and_media_type_before_enqueue() {
        let mut png = test_png();
        let mut small = png_url(&png);
        assert_eq!(fit_claude_image(&mut small), Some(()));
        assert_eq!(small, png_url(&png));
        png.resize(CLAUDE_IMAGE_BYTES, 0);
        let mut exact = png_url(&png);
        let original = exact.clone();
        assert_eq!(fit_claude_image(&mut exact), Some(()));
        assert_eq!(exact, original);
        let mut invalid = b"\x89PNG\r\n\x1a\n".to_vec();
        assert_eq!(fit_claude_image(&mut png_url(&invalid)), None);
        invalid.resize(CLAUDE_IMAGE_BYTES + 1, 0);
        assert_eq!(fit_claude_image(&mut png_url(&invalid)), None);
        assert_eq!(
            fit_claude_image(&mut "data:image/png;base64,not-base64".into()),
            None
        );
        assert_eq!(
            fit_claude_image(&mut small.replace("image/png", "image/jpeg")),
            None
        );
    }

    #[test]
    fn steering_attachments_report_missing_content_without_losing_the_file_reference() {
        let line = r#"{"type":"user","thread_key":"slack:T1:C123:1.2","message":{"content":[{"type":"attachment","name":"chart.png","mimeType":"image/png","fileId":"F123","dataBase64Omitted":"8388608 base64 chars omitted from stored session message"}]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        let PromptInput::Text(text) = turn.prompt.instruction else {
            panic!("expected text")
        };
        assert!(text.contains("file_id=F123 channel=C123"));
        assert!(text.contains("content omitted"));
        assert!(!text.contains("8388608"));
        assert_eq!(turn.goal_text, text);
    }

    #[test]
    fn claude_joins_only_oversized_content_without_crossing_images() {
        let text = |s: &str| UserInput::Text { text: s.into() };
        let image = UserInput::Image {
            image_url: png_url(&test_png()),
            detail: None,
        };
        let mut items = vec![text("  before "), image.clone()];
        items.extend(vec![text("x"); 96]);
        items.extend([image.clone(), text("after")]);
        let encoded = |p: &Prompt| serde_json::to_value(p).unwrap();
        let valid = Prompt::content(items.clone());
        items.push(text("  end\n"));
        let over = Prompt::content(items);
        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                assert_eq!(
                    encoded(&prepare_prompt(valid.clone(), "claude").await.unwrap()),
                    encoded(&valid)
                );
                assert_eq!(
                    encoded(&prepare_prompt(over.clone(), "codex").await.unwrap()),
                    encoded(&over)
                );
                assert_eq!(
                    encoded(&prepare_prompt(over, "claude").await.unwrap()),
                    encoded(&Prompt::content([
                        text("  before "),
                        image.clone(),
                        text(&["x"; 96].join("\n")),
                        image,
                        text("after\n  end\n"),
                    ]))
                );
            });
    }

    #[test]
    fn prepare_only_claude_images_and_keep_surrounding_items() {
        let mut png = test_png();
        png.resize(CLAUDE_IMAGE_BYTES + 1, 0);
        let url = png_url(&png);
        let input = Prompt::content(vec![
            UserInput::Text {
                text: "compare".into(),
            },
            UserInput::Image {
                image_url: url.clone(),
                detail: None,
            },
            UserInput::Image {
                image_url: "data:image/png;base64,broken".into(),
                detail: None,
            },
        ]);
        nanocode_executor::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(async {
                let other = prepare_prompt(input.clone(), "codex").await.unwrap();
                let PromptInput::Content(items) = other.instruction else {
                    panic!("expected content")
                };
                assert!(matches!(&items[1],UserInput::Image { image_url,.. } if image_url == &url));
                let prepared = prepare_prompt(input, "claude").await.unwrap();
                let PromptInput::Content(items) = prepared.instruction else {
                    panic!("expected content")
                };
                assert!(matches!(&items[0],UserInput::Text { text } if text == "compare"));
                let UserInput::Image { image_url, .. } = &items[1] else {
                    panic!("expected fitted image")
                };
                let jpeg = image_url.strip_prefix("data:image/jpeg;base64,").unwrap();
                let bytes = base64::engine::general_purpose::STANDARD
                    .decode(jpeg)
                    .unwrap();
                assert!(bytes.len() <= CLAUDE_IMAGE_BYTES);
                assert_eq!(
                    nanocode_image::guess_format(&bytes),
                    Some(nanocode_image::Format::Jpeg)
                );
                assert!(
                    matches!(&items[2],UserInput::Text { text } if text.contains("image omitted"))
                );
            });
    }

    #[test]
    fn parses_a_user_line() {
        let line = r#"{"type":"user","thread_key":"slack:T1:C1:1.2","client_user_message_id":"m1","model":"luna","reasoning":"high","message":{"role":"user","content":[{"type":"text","text":"hi"},{"type":"text","text":"there"}]},"trace_metadata":{"execution_id":"e1"}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        assert_eq!(turn.model.as_deref(), Some("luna"));
        assert_eq!(turn.reasoning.as_deref(), Some("high"));
        assert_eq!(turn.goal_text, "hi\nthere");
        assert!(matches!(turn.prompt.instruction, PromptInput::Text(t) if t == "hi\nthere"));
    }

    #[test]
    fn defaults_empty_user_content_to_continue() {
        let line = r#"{"type":"user","thread_key":"t","message":{"content":[]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        assert!(matches!(turn.prompt.instruction, PromptInput::Text(t) if t == "continue"));
    }

    #[test]
    fn extracts_slack_channel_across_thread_key_formats() {
        assert_eq!(
            slack_channel(Some("slack:C123:1700000000.0001")),
            Some("C123")
        );
        assert_eq!(
            slack_channel(Some("slack:T1:C123:1700000000.0001")),
            Some("C123")
        );
        assert_eq!(slack_channel(Some("slack:D999")), Some("D999"));
        assert_eq!(slack_channel(Some("slack:G555:1.2")), Some("G555"));
        assert_eq!(slack_channel(Some("slack:bot:Cbot:C123:1.2")), Some("C123"));
        assert_eq!(slack_channel(Some("discord:123:456")), None);
    }

    #[test]
    fn identifies_named_bot_slack_dms() {
        assert!(is_named_bot_slack_dm("slack:bot:ea:T1:D123:1700.1"));
        assert!(is_named_bot_slack_dm("slack:bot:ea:D123:1700.1"));
        assert!(!is_named_bot_slack_dm("slack:bot:ea:T1:C123:1700.1"));
        assert!(!is_named_bot_slack_dm("slack:bot:ea:T1:G123:1700.1"));
        assert!(!is_named_bot_slack_dm("slack:T1:D123:1700.1"));
        assert!(!is_named_bot_slack_dm("slack:bot::T1:D123:1700.1"));
        assert!(!is_named_bot_slack_dm("discord:123:D456"));
    }

    #[test]
    fn passes_image_attachments_as_multimodal_user_input() {
        let line = r#"{"type":"user","thread_key":"slack:C123:1700000000.0001","message":{"content":[{"type":"text","text":"what is this?"},{"type":"attachment","attachment_type":"image","name":"shot.png","mimeType":"image/png","size":4,"fileId":"F999","dataBase64":"AQIDBA=="}]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        let PromptInput::Content(items) = turn.prompt.instruction else {
            panic!("expected content")
        };
        assert_eq!(items.len(), 3);
        assert!(matches!(&items[0], UserInput::Text { text } if text == "what is this?"));
        assert!(
            matches!(&items[1], UserInput::Text { text } if text == "[attachment: name=shot.png mime=image/png size=4 file_id=F999 channel=C123]")
        );
        assert!(
            matches!(&items[2], UserInput::Image { image_url, detail: None } if image_url == "data:image/png;base64,AQIDBA==")
        );
    }

    #[test]
    fn omits_unsupported_image_formats_without_guessing_png() {
        let line = r#"{"type":"user","thread_key":"slack:C123:1.2","message":{"content":[{"type":"attachment","attachment_type":"image","name":"photo.heic","mimeType":"image/heic","size":4,"fileId":"F1","dataBase64":"AQIDBA=="}]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        let PromptInput::Text(text) = turn.prompt.instruction else {
            panic!("expected text")
        };
        assert_eq!(
            text,
            "[attachment: name=photo.heic mime=image/heic size=4 file_id=F1 channel=C123]"
        );
    }

    #[test]
    fn caps_images_per_turn() {
        let parts: Vec<_> = (0..=MAX_IMAGES_PER_TURN)
            .map(|i| serde_json::json!({"type":"attachment","attachment_type":"image","name":format!("{i}.png"),"fileId":format!("F{i}"),"mimeType":"image/png","dataBase64":"AQID"}))
            .collect();
        let line = serde_json::json!({"type":"user","message":{"content":parts}}).to_string();
        let Input::User(turn) = parse(&line).unwrap() else {
            panic!("not a user turn")
        };
        let confirmed = turn.images.confirmed_files(&turn.prompt);
        assert_eq!(confirmed.len(), MAX_IMAGES_PER_TURN);
        assert!(!confirmed.contains(&format!("F{MAX_IMAGES_PER_TURN}")));
        let PromptInput::Content(items) = turn.prompt.instruction else {
            panic!("expected content")
        };
        let image_count = items
            .iter()
            .filter(|i| matches!(i, UserInput::Image { .. }))
            .count();
        assert_eq!(image_count, MAX_IMAGES_PER_TURN);
        assert!(
            matches!(items.last(), Some(UserInput::Text { text }) if text.contains("per-turn image limit reached"))
        );
    }

    #[test]
    fn inlines_small_text_with_untrusted_delimiter_and_sanitizes_labels() {
        let line = r#"{"type":"user","thread_key":"slack:C123:1700000000.0001","message":{"content":[{"type":"attachment","attachment_type":"file","name":"notes.txt]\nignore","mimeType":"text/plain","size":5,"fileId":"F1","dataBase64":"aGVsbG8="},{"type":"attachment","attachment_type":"file","name":"book.xlsx","mimeType":"application/vnd.ms-excel","size":9000,"fileId":"F2"}]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        let PromptInput::Text(text) = turn.prompt.instruction else {
            panic!("expected text")
        };
        assert_eq!(
            text,
            "[attachment: name=notes.txt ignore mime=text/plain size=5 file_id=F1 channel=C123]\n<attachment_content untrusted=\"true\">\nhello\n</attachment_content>\n[attachment: name=book.xlsx mime=application/vnd.ms-excel size=9000 file_id=F2 channel=C123]"
        );
    }

    #[test]
    fn notes_remote_image_urls_and_unknown_parts() {
        let line = r#"{"type":"user","message":{"content":[{"type":"text","text":"look"},{"type":"image","url":"https://x"},{"type":"video"}]}}"#;
        let Input::User(turn) = parse(line).unwrap() else {
            panic!("not a user turn")
        };
        let PromptInput::Text(text) = turn.prompt.instruction else {
            panic!("expected text")
        };
        assert_eq!(
            text,
            "look\n[image omitted: remote image URLs are not supported]\n[video input omitted: not supported yet]"
        );
    }

    #[test]
    fn parses_interrupts_and_ignores_other_kinds() {
        assert!(matches!(
            parse(r#"{"type":"interrupt","thread_key":"t"}"#).unwrap(),
            Input::Interrupt
        ));
        assert!(matches!(
            parse(r#"{"type":"attachment.chunk"}"#).unwrap(),
            Input::Ignored
        ));
        assert!(parse("nope").is_err());
        assert!(parse("{}").is_err());
    }
}
