//! The three Code Mode tools an agent sees, and how their results render.
//!
//! api-rs serves them over MCP and the brain registers them as native
//! nanocode tools; both use these definitions and renderers so the model sees
//! the same contract either way.

use serde_json::{Value, json};

pub const SEARCH: &str = "centaur_catalog_search";
pub const LOAD: &str = "centaur_catalog_load";
pub const EXECUTE: &str = "centaur_execute";

/// Default output token budget for rendered Code Mode tool results, matching
/// nanocode's `DEFAULT_MAX_OUTPUT_TOKENS`.
pub const MAX_OUTPUT_TOKENS: usize = 10_000;
const APPROX_BYTES_PER_TOKEN: usize = 4;

/// Guidance for the model, given as MCP server instructions or as developer
/// instructions in the brain.
pub const INSTRUCTIONS: &str = concat!(
    "Centaur Code Mode exposes a dynamic connector catalog through three tools. ",
    "If `[Available connectors]` lists the function and its input signature, call ",
    "`centaur_execute` directly on your first call without calling `centaur_catalog_search`. ",
    "Use `centaur_catalog_search` when `[Available connectors]` is absent, truncated to an ",
    "index, or missing a needed service, including service names, URLs, domains and the ",
    "requested action. Use `centaur_catalog_load` for full TypeScript declarations, JSDoc, ",
    "or return shapes when needed. Write JavaScript for `centaur_execute`: `code` is the ",
    "body of an async function; all connectors return promises; call them as ",
    "`await tools.<connector>.<function>(args)`, run independent calls together with ",
    "`Promise.all` or `Promise.allSettled` in one cell instead of several tool calls, ",
    "and `return` the JSON-serializable value you want back. `console.log` output is ",
    "returned with the result. Large outputs are truncated to ~10,000 tokens, so filter ",
    "and project data in JavaScript before returning. Cells run in interpreted QuickJS ",
    "(no JIT): filter at the source, normalize each row once before comparing, and use ",
    "`Map`/`Set` for exact matches. A cell has no `fetch`, no module ",
    "imports, no file access and no state between calls, and is limited to 10 minutes, ",
    "1000 calls and 8 concurrent calls."
);

/// Extra guidance included on named-bot DM threads where `centaur_execute`
/// can run with either the user's or the bot's credentials.
pub const CREDENTIALS_INSTRUCTIONS: &str = concat!(
    "[Credentials]\n",
    "In this direct message, `centaur_execute` accepts an optional `credentials` argument: ",
    "`\"user\"` (default: the DM user's credentials with the bot's credentials as fallback) ",
    "or `\"bot\"` (the bot's own shared credentials only). Use `credentials: \"bot\"` when ",
    "you need the bot's shared account rather than the user's personal credentials—for ",
    "example when both accounts target the same service (such as Google Calendar) and the ",
    "user's personal credential shadows or lacks access compared to the bot's shared one. ",
    "Cells run with `credentials: \"bot\"` do not attach a checked-out hand (`tools.hand`); ",
    "use default `\"user\"` credentials for hand work."
);

/// One tool: its name, description and JSON Schema for its arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct ToolSpec {
    pub name: &'static str,
    pub description: &'static str,
    pub input_schema: Value,
}

impl ToolSpec {
    /// As an MCP `tools/list` entry.
    #[must_use]
    pub fn mcp(&self) -> Value {
        json!({
            "name": self.name,
            "description": self.description,
            "inputSchema": self.input_schema,
        })
    }
}

/// The search, load and execute tools, in that order.
#[must_use]
pub fn specs() -> Vec<ToolSpec> {
    specs_for(false)
}

/// The search, load and execute tools, optionally exposing the `credentials`
/// selector (`"user"` | `"bot"`) on `centaur_execute`.
#[must_use]
pub fn specs_for(credential_selector: bool) -> Vec<ToolSpec> {
    let mut execute_properties = serde_json::Map::new();
    execute_properties.insert(
        "code".to_owned(),
        json!({
            "type": "string",
            "minLength": 1,
            "description": "Async function body; `return` value is the cell result.",
        }),
    );
    if credential_selector {
        execute_properties.insert(
            "credentials".to_owned(),
            json!({
                "type": "string",
                "enum": ["user", "bot"],
                "description": "Which credential set to use for this cell: \"user\" (default, user's credentials with bot fallback) or \"bot\" (the bot's own shared credentials).",
            }),
        );
    }
    vec![
        ToolSpec {
            name: SEARCH,
            description: concat!(
                "Search Centaur's live connector catalog for functions or input signatures missing ",
                "from `[Available connectors]`, or when `[Available connectors]` is absent or ",
                "truncated to an index. Skip this when the needed signature is already listed and ",
                "call `centaur_execute` directly. Include service names, URLs, domains and the ",
                "requested action as terms. Results include each function's signature."
            ),
            input_schema: json!({
                "type": "object",
                "required": ["query"],
                "additionalProperties": false,
                "properties": {
                    "query": {"type": "string", "minLength": 1},
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "description": "Maximum number of results (default 8).",
                    },
                },
            }),
        },
        ToolSpec {
            name: LOAD,
            description: concat!(
                "Load a connector's full TypeScript declarations, JSDoc and return shapes when ",
                "`[Available connectors]` or a `centaur_catalog_search` signature is insufficient."
            ),
            input_schema: json!({
                "type": "object",
                "required": ["tool"],
                "additionalProperties": false,
                "properties": {
                    "offset": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "To continue a truncated declaration, use the byte offset printed in the previous result.",
                    },
                    "tool": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Connector name only, from `[Available connectors]` (`tools.<name>`) or a search result's `tool` field.",
                    },
                },
            }),
        },
        ToolSpec {
            name: EXECUTE,
            description: concat!(
                "Run one JavaScript cell against Centaur's connectors. `code` is the body of ",
                "an async function: call connectors as `await tools.<connector>.<function>(args)`, ",
                "run independent calls together with `Promise.all` or `Promise.allSettled` in the ",
                "same cell instead of several tool calls, and `return` a JSON-serializable value, ",
                "which becomes the result. `console.log` output is returned too. Large outputs are ",
                "truncated to ~10,000 tokens, so filter and project data in JavaScript before ",
                "returning. Cells run in interpreted QuickJS (no JIT): filter at the source, ",
                "normalize each row once before comparing, and use `Map`/`Set` for exact matches. ",
                "There is no `fetch`, no module imports, no file access and no state ",
                "between cells. A cell is limited to 10 minutes, 1000 calls and 8 concurrent calls."
            ),
            input_schema: json!({
                "type": "object",
                "required": ["code"],
                "additionalProperties": false,
                "properties": execute_properties,
            }),
        },
    ]
}

/// A rendered tool result: the text the model reads, whether it is an error,
/// and the structured value MCP clients may use.
#[derive(Clone, Debug, PartialEq)]
pub struct Rendered {
    pub text: String,
    pub is_error: bool,
    pub structured: Option<Value>,
    /// Requested image from the executor, separate from cell-controlled JSON.
    pub preview: Option<String>,
}

impl Rendered {
    #[must_use]
    pub fn error(text: impl Into<String>) -> Self {
        Self {
            text: text.into(),
            is_error: true,
            preview: None,
            structured: None,
        }
    }
}

/// Truncate `text` from the middle when it exceeds `max_tokens` (~4 bytes per
/// token), matching nanocode's tool-output truncation format.
///
/// Returns `(output, truncated)`.
#[must_use]
pub fn limit_output(text: String, max_tokens: usize) -> (String, bool) {
    let byte_budget = max_tokens.saturating_mul(APPROX_BYTES_PER_TOKEN);
    if text.len() <= byte_budget {
        return (text, false);
    }

    let original_token_count = approx_tokens(text.len());
    let total_lines = text.lines().count();
    let truncated = truncate_middle(&text, byte_budget);
    (
        format!(
            "Warning: truncated output (original token count: {original_token_count})\n\
             Total output lines: {total_lines}\n\n\
             {truncated}"
        ),
        true,
    )
}

fn truncate_middle(text: &str, byte_budget: usize) -> String {
    if text.is_empty() {
        return String::new();
    }
    if byte_budget == 0 {
        return truncation_marker(text.len());
    }
    if text.len() <= byte_budget {
        return text.to_owned();
    }
    let left_budget = byte_budget / 2;
    let right_budget = byte_budget.saturating_sub(left_budget);
    let prefix_end = text.floor_char_boundary(left_budget);
    let suffix_start = text
        .ceil_char_boundary(text.len().saturating_sub(right_budget))
        .max(prefix_end);
    let marker = truncation_marker(suffix_start.saturating_sub(prefix_end));
    format!("{}{marker}{}", &text[..prefix_end], &text[suffix_start..])
}

fn truncation_marker(removed_bytes: usize) -> String {
    format!("…{} tokens truncated…", approx_tokens(removed_bytes))
}

const fn approx_tokens(bytes: usize) -> usize {
    bytes.div_ceil(APPROX_BYTES_PER_TOKEN)
}

/// A search response (`{results, catalog_revision}`), shown as pretty JSON.
#[must_use]
pub fn render_search(body: Value) -> Rendered {
    let raw = serde_json::to_string_pretty(&body).unwrap_or_else(|_| body.to_string());
    let (text, truncated) = limit_output(raw, MAX_OUTPUT_TOKENS);
    Rendered {
        text,
        is_error: false,
        preview: None,
        structured: (!truncated).then_some(body),
    }
}

/// A load response (`{tool, description, brief}`): the description, then the
/// declarations.
#[must_use]
pub fn render_load(body: &Value, offset: usize) -> Rendered {
    let raw = ["description", "brief"]
        .iter()
        .filter_map(|field| body.get(field).and_then(Value::as_str).map(str::trim))
        .filter(|text| !text.is_empty())
        .collect::<Vec<_>>()
        .join("\n\n");
    // Keep the existing budget, but let callers read every declaration in order.
    let Some(rest) = raw.get(offset..) else {
        return Rendered::error("Invalid catalog offset. Use the offset from the previous result.");
    };
    let budget = MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN;
    let text = if rest.len() > budget {
        let end = rest.floor_char_boundary(budget);
        format!(
            "Warning: truncated output (original token count: {})\nContinue with the same tool and offset={}.\n\n{}",
            approx_tokens(raw.len()),
            offset + end,
            &rest[..end]
        )
    } else {
        rest.to_owned()
    };
    Rendered {
        text,
        is_error: false,
        preview: None,
        structured: None,
    }
}

/// The error for a connector a load could not find.
#[must_use]
pub fn render_unknown_tool(tool: &str) -> Rendered {
    Rendered::error(format!(
        "Unknown or unavailable tool {tool}. Use centaur_catalog_search to discover available tools."
    ))
}

const SLOW_CELL_THRESHOLD_MS: u64 = 10_000;

/// A cell response (`{ok, result?, error?, logs, calls?, ms?}`). A failed cell
/// is an error result carrying its message, the failing tool, its stack and the
/// logs. Slow cells append a timing summary as the last line under `logs:`.
pub fn render_exec(mut body: Value) -> Result<Rendered, serde_json::Error> {
    let preview = body
        .as_object_mut()
        .and_then(|obj| obj.remove("preview"))
        .and_then(|v| {
            if let Value::String(data) = v {
                Some(data)
            } else {
                None
            }
        });
    let response: ExecOutcome = serde_json::from_value(body)?;
    let timing = format_slow_cell_timing(&response.ms, &response.calls);
    if response.ok {
        let mut raw = match response.result.as_ref() {
            Some(result) => serde_json::to_string_pretty(result)?,
            None => "null".to_owned(),
        };
        let json_len = raw.len();
        append_logs(&mut raw, &response.logs, timing.as_deref());
        // Try compact JSON before losing evidence to indentation. Bound the
        // second encoding by the space left after logs. On overflow, preserve
        // the original rendering for the normal truncation notice.
        let budget = MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN;
        if raw.len() > budget
            && let Some(result) = response.result.as_ref()
            && (result.is_array() || result.is_object())
            && let Some(space) = budget.checked_sub(raw.len() - json_len)
        {
            let mut buffer = vec![0; space];
            let mut rest = buffer.as_mut_slice();
            if serde_json::to_writer(&mut rest, result).is_ok() {
                let written = space - rest.len();
                if let Ok(text) = str::from_utf8(&buffer[..written]) {
                    raw.replace_range(..json_len, text);
                }
            }
        }
        let (text, truncated) = limit_output(raw, MAX_OUTPUT_TOKENS);
        return Ok(Rendered {
            text,
            is_error: false,
            preview,
            structured: (!truncated).then(|| {
                json!({
                    "result": response.result,
                    "logs": response.logs,
                })
            }),
        });
    }
    let failure = response.error.unwrap_or_default();
    let mut raw = if failure.message.is_empty() {
        "Code Mode cell failed".to_owned()
    } else {
        failure.message
    };
    for extra in [
        failure.tool.map(|tool| format!("tool: {tool}")),
        failure.stack,
    ]
    .into_iter()
    .flatten()
    {
        raw.push_str(&format!("\n\n{extra}"));
    }
    append_logs(&mut raw, &response.logs, timing.as_deref());
    let (text, _) = limit_output(raw, MAX_OUTPUT_TOKENS);
    Ok(Rendered::error(text))
}

fn format_slow_cell_timing(ms: &Value, calls: &Value) -> Option<String> {
    let ms = ms.as_u64().filter(|&ms| ms >= SLOW_CELL_THRESHOLD_MS)?;
    let cell_s = ms as f64 / 1000.0;
    let calls = calls.as_array().map_or(&[][..], Vec::as_slice);
    let noun = if calls.len() == 1 { "call" } else { "calls" };
    if calls.is_empty() {
        return Some(format!("[cell ran {cell_s:.1}s; 0 connector calls]"));
    }
    match calls.iter().filter_map(|call| call["ms"].as_u64()).max() {
        Some(longest_ms) => {
            let longest_s = longest_ms as f64 / 1000.0;
            Some(format!(
                "[cell ran {cell_s:.1}s; {} connector {noun}, longest {longest_s:.1}s including queue and JS time]",
                calls.len()
            ))
        }
        None => Some(format!(
            "[cell ran {cell_s:.1}s; {} connector {noun}]",
            calls.len()
        )),
    }
}

fn append_logs(text: &mut String, logs: &[String], timing: Option<&str>) {
    if logs.is_empty() && timing.is_none() {
        return;
    }
    text.push_str("\n\nlogs:\n");
    if !logs.is_empty() {
        text.push_str(&logs.join("\n"));
    }
    if let Some(note) = timing {
        if !logs.is_empty() {
            text.push('\n');
        }
        text.push_str(note);
    }
}

#[derive(serde::Deserialize)]
struct ExecOutcome {
    ok: bool,
    result: Option<Value>,
    error: Option<ExecFailure>,
    #[serde(default)]
    logs: Vec<String>,
    // Timing only. An unexpected shape must not turn a result into an error.
    #[serde(default)]
    calls: Value,
    #[serde(default)]
    ms: Value,
}

#[derive(Default, serde::Deserialize)]
struct ExecFailure {
    #[serde(default)]
    message: String,
    #[serde(default)]
    stack: Option<String>,
    #[serde(default)]
    tool: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn specs_are_search_load_execute() {
        let names: Vec<_> = specs().iter().map(|spec| spec.name).collect();
        assert_eq!(names, [SEARCH, LOAD, EXECUTE]);
        assert_eq!(specs()[2].mcp()["inputSchema"]["required"], json!(["code"]));
    }

    #[test]
    fn renders_cells() {
        let ok = render_exec(json!({"ok": true, "result": {"a": 1}, "logs": ["hi"]})).unwrap();
        assert!(!ok.is_error);
        assert_eq!(ok.text, "{\n  \"a\": 1\n}\n\nlogs:\nhi");

        let failed = render_exec(json!({
            "ok": false,
            "error": {"message": "boom", "tool": "slack.channels"},
            "logs": [],
        }))
        .unwrap();
        assert!(failed.is_error);
        assert_eq!(failed.text, "boom\n\ntool: slack.channels");
    }

    #[test]
    fn renders_loads() {
        let rendered = render_load(&json!({"description": "Slack", "brief": "declare ..."}), 0);
        assert_eq!(rendered.text, "Slack\n\ndeclare ...");
    }

    #[test]
    fn catalog_offsets_must_be_valid_utf8_boundaries() {
        let body = json!({"brief": "a🦀b"});
        assert_eq!(render_load(&body, 1).text, "🦀b");
        assert!(render_load(&body, 2).is_error);
        assert!(render_load(&body, usize::MAX).is_error);
    }

    #[test]
    fn limit_output_leaves_within_budget_untouched() {
        let exact = "a".repeat(10 * APPROX_BYTES_PER_TOKEN);
        let (out, truncated) = limit_output(exact.clone(), 10);
        assert!(!truncated);
        assert_eq!(out, exact);
    }

    #[test]
    fn limit_output_truncates_middle_with_nanocode_format() {
        let input = format!("HEAD\n{}\nTAIL", "x".repeat(400));
        let (out, truncated) = limit_output(input.clone(), 10);
        assert!(truncated);
        assert!(out.starts_with("Warning: truncated output (original token count: 103)\n"));
        assert!(out.contains("Total output lines: 3\n\n"));
        assert!(out.contains("HEAD\n"));
        assert!(out.contains("…93 tokens truncated…"));
        assert!(out.ends_with("\nTAIL"));
    }

    #[test]
    fn limit_output_respects_utf8_boundaries() {
        let input = "🦀".repeat(50); // 200 bytes
        let (out, truncated) = limit_output(input, 5); // 20-byte budget
        assert!(truncated);
        assert!(out.contains("tokens truncated…"));
        assert!(out.ends_with("🦀🦀"));
    }

    #[test]
    fn compact_result_preserves_complete_rows_and_logs_at_the_byte_limit() {
        let budget = MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN;
        let logs = ["🌿"];
        let rows = vec![json!({"id": "9007199254740993", "minutes": null}); 800];
        let result = json!({"rows": rows, "padding": ""});
        let mut compact = serde_json::to_string(&result).unwrap();
        append_logs(&mut compact, &logs.map(str::to_owned), None);
        let pad = budget.checked_sub(compact.len()).unwrap();
        for delta in [0, 1] {
            let result = json!({"rows": rows, "padding": "a".repeat(pad + delta)});
            let rendered =
                render_exec(json!({"ok": true, "result": result, "logs": logs})).unwrap();
            assert!(!rendered.is_error);
            assert!(rendered.text.ends_with("\n\nlogs:\n🌿"));
            if delta == 0 {
                assert_eq!(rendered.text.len(), budget);
                assert_eq!(
                    rendered.structured,
                    Some(json!({"result": result, "logs": logs}))
                );
                let raw = rendered.text.split_once("\n\nlogs:\n").unwrap().0;
                assert_eq!(serde_json::from_str::<Value>(raw).unwrap(), result);
            } else {
                assert!(rendered.structured.is_none());
                assert!(rendered.text.starts_with("Warning: truncated output"));
            }
        }
    }

    #[test]
    fn render_exec_truncates_huge_output_and_drops_structured() {
        let huge = "a".repeat(MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN + 4_000);
        let rendered = render_exec(json!({
            "ok": true,
            "result": huge,
            "logs": ["tail-log"],
        }))
        .unwrap();
        assert!(!rendered.is_error);
        assert!(rendered.structured.is_none());
        assert!(
            rendered
                .text
                .starts_with("Warning: truncated output (original token count: ")
        );
        assert!(rendered.text.contains("tokens truncated…"));
        assert!(rendered.text.ends_with("tail-log"));
    }

    #[test]
    fn render_exec_truncates_huge_error_output() {
        let huge = "e".repeat(MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN + 4_000);
        let rendered = render_exec(json!({
            "ok": false,
            "error": {"message": huge},
            "logs": ["end-marker"],
        }))
        .unwrap();
        assert!(rendered.is_error);
        assert!(rendered.structured.is_none());
        assert!(
            rendered
                .text
                .starts_with("Warning: truncated output (original token count: ")
        );
        assert!(rendered.text.ends_with("end-marker"));
    }

    #[test]
    fn render_search_and_load_truncate_huge_output() {
        let huge = "s".repeat(MAX_OUTPUT_TOKENS * APPROX_BYTES_PER_TOKEN + 4_000);
        let search = render_search(json!({"results": [huge], "catalog_revision": 1}));
        assert!(search.structured.is_none());
        assert!(
            search
                .text
                .starts_with("Warning: truncated output (original token count: ")
        );

        let load = render_load(&json!({"description": "Desc", "brief": huge}), 0);
        assert!(
            load.text
                .starts_with("Warning: truncated output (original token count: ")
        );
    }

    #[test]
    fn render_exec_appends_timing_under_logs_only_for_slow_cells() {
        let fast = render_exec(json!({
            "ok": true,
            "result": {"a": 1},
            "logs": [],
            "ms": 9_999,
            "calls": [{"tool": "fetch.get", "ok": true, "ms": 200}],
        }))
        .unwrap();
        assert_eq!(fast.text, "{\n  \"a\": 1\n}");

        let slow_no_logs = render_exec(json!({
            "ok": true,
            "result": {"rows": [1, 2]},
            "logs": [],
            "ms": 222_600,
            "calls": [
                {"tool": "fetch.get", "ok": true, "ms": 1_400},
                {"tool": "fineas_metabase.query", "ok": true, "ms": 600},
                {"tool": "fineas_metabase.query", "ok": true, "ms": 400},
            ],
        }))
        .unwrap();
        assert!(!slow_no_logs.is_error);
        let (json_part, logs_part) = slow_no_logs.text.split_once("\n\nlogs:\n").unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(json_part).unwrap(),
            json!({"rows": [1, 2]})
        );
        assert_eq!(
            logs_part,
            "[cell ran 222.6s; 3 connector calls, longest 1.4s including queue and JS time]"
        );
        assert_eq!(
            slow_no_logs.structured,
            Some(json!({"result": {"rows": [1, 2]}, "logs": []}))
        );

        let slow_with_logs = render_exec(json!({
            "ok": true,
            "result": 42,
            "logs": ["first line"],
            "ms": 10_000,
            "calls": [{"tool": "fetch.get", "ok": true, "ms": 500}],
        }))
        .unwrap();
        assert_eq!(
            slow_with_logs.text,
            "42\n\nlogs:\nfirst line\n[cell ran 10.0s; 1 connector call, longest 0.5s including queue and JS time]"
        );

        for (calls, ms) in [
            (json!(1), json!(3)),
            (json!([{"ms": -1}, 7]), json!("slow")),
        ] {
            let odd = render_exec(json!({"ok": true, "result": 42, "calls": calls, "ms": ms}));
            let odd = odd.unwrap();
            assert!(!odd.is_error);
            assert_eq!(odd.text, "42");
        }

        let slow_zero_calls = render_exec(json!({
            "ok": false,
            "error": {"message": "cell timed out"},
            "logs": [],
            "ms": 60_500,
            "calls": [],
        }))
        .unwrap();
        assert!(slow_zero_calls.is_error);
        assert_eq!(
            slow_zero_calls.text,
            "cell timed out\n\nlogs:\n[cell ran 60.5s; 0 connector calls]"
        );
    }

    #[test]
    fn instructions_and_execute_spec_warn_about_interpreted_quickjs() {
        for text in [INSTRUCTIONS, specs()[2].description] {
            assert!(text.contains("QuickJS"), "{text}");
            assert!(text.contains("normalize each row once"), "{text}");
            assert!(text.contains("`Map`/`Set`"), "{text}");
        }
    }
}
