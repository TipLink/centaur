//! HTTP bodies between the brain and the executor.
//!
//! Every request carries the turn token as `Authorization: Bearer <token>`;
//! the executor refuses anything without a valid one. A W3C `traceparent`
//! header, when present, parents the cell's spans.
//!
//! | Route | Body | Result |
//! |---|---|---|
//! | `POST /v1/exec` | [`ExecRequest`] | the cell response: `{ok, result?, error?, logs, calls, ms}` |
//! | `POST /v1/exec/images` | [`ImageCell`] | the cell response with an optional base64 preview |
//! | `POST /v2/exec` | [`ImageCell`] | cell response with optional preview and reply files |
//! | `POST /v1/search` | [`SearchRequest`] | `{results, catalog_revision}` |
//! | `POST /v1/load` | [`LoadRequest`] | `{tool, description, brief}`, or `404` |
//! | `GET /ambient` | — | [`AmbientResponse`]: `{catalog_revision, ambient, truncated}` |
//!
//! `401` means a missing, invalid or expired turn token; `503 {"error":
//! "busy", "retryable": true}` means the executor is at capacity.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Existing brain response budget, including any optional image preview.
pub const MAX_RESPONSE_BYTES: usize = 24 * 1024 * 1024;

pub const EXEC_PATH: &str = "/v1/exec";
/// Use a separate route so an older executor refuses the entire cell before
/// running a connector with a missing image (for example, an upload).
pub const IMAGE_EXEC_PATH: &str = "/v1/exec/images";
pub const EXEC_V2_PATH: &str = "/v2/exec";
pub const MAX_ATTACHMENTS: usize = 8;
pub const SEARCH_PATH: &str = "/v1/search";
pub const LOAD_PATH: &str = "/v1/load";
pub const AMBIENT_PATH: &str = "/ambient";

/// A leased hand attached to one cell.
///
/// The bearer token is redacted from [`fmt::Debug`] and lives only for the
/// duration of the cell.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandTarget {
    pub url: String,
    pub token: String,
}

impl fmt::Debug for HandTarget {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("HandTarget")
            .field("url", &self.url)
            .field("token", &"[redacted]")
            .finish()
    }
}

/// Optional images cross only between the brain and one authenticated cell.
/// Do not derive Debug: generated_png contains the original image.
#[derive(Serialize, Deserialize)]
pub struct ImageCell {
    #[serde(flatten)]
    pub cell: ExecRequest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generated_png: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preview_image: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attach: Option<Vec<AttachSpec>>,
}

#[derive(Serialize, Deserialize)]
pub struct AttachSpec {
    pub path: String,
    pub alt: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub struct AttachedFile {
    pub name: String,
    pub mimetype: String,
    pub size: u64,
    pub alt: Option<String>,
    pub sha256: String,
    pub data_base64: String,
}

/// Run one cell.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecRequest {
    /// The body of an async function.
    pub code: String,
    /// Identifies the cell in logs; the brain uses the model's tool call id.
    pub cell_id: String,
    /// True only for the owning session, never a direct subagent.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root_session: bool,
    /// Optional leased hand exposed as `tools.hand.*` inside the cell.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hand: Option<HandTarget>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SearchRequest {
    pub query: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LoadRequest {
    pub tool: String,
}

/// The visible connector signatures or, when truncated, a function index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AmbientResponse {
    pub catalog_revision: String,
    pub ambient: String,
    pub truncated: bool,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_and_empty_attachments_are_distinct() {
        let mut cell: ImageCell = serde_json::from_str(r#"{"code":"","cell_id":"c"}"#).unwrap();
        assert!(cell.attach.is_none());
        assert!(serde_json::to_value(&cell).unwrap().get("attach").is_none());
        cell.attach = Some(vec![]);
        assert_eq!(
            serde_json::to_value(&cell).unwrap()["attach"],
            serde_json::json!([])
        );
    }

    #[test]
    fn hand_target_debug_redacts_token_and_exec_request_skips_none() {
        let target = HandTarget {
            url: "http://10.0.0.5:7070".to_owned(),
            token: "secret-hand-token".to_owned(),
        };
        let debug = format!("{target:?}");
        assert!(debug.contains("http://10.0.0.5:7070"));
        assert!(!debug.contains("secret-hand-token"));

        let without = ExecRequest {
            code: "return 1".to_owned(),
            cell_id: "c1".to_owned(),
            root_session: false,
            hand: None,
        };
        let json = serde_json::to_string(&without).unwrap();
        assert!(!json.contains("hand"), "{json}");

        let with = ExecRequest {
            code: "return 1".to_owned(),
            cell_id: "c1".to_owned(),
            root_session: false,
            hand: Some(target.clone()),
        };
        let encoded = serde_json::to_string(&with).unwrap();
        let decoded: ExecRequest = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, with);

        let ambient = AmbientResponse {
            catalog_revision: "abcdef0123456789".to_owned(),
            ambient:
                "// tools.demo — Demo\ndeclare module \"tools.demo\"{\nfunction ping(args:{});\n}\n"
                    .to_owned(),
            truncated: false,
        };
        let encoded_ambient = serde_json::to_string(&ambient).unwrap();
        let decoded_ambient: AmbientResponse = serde_json::from_str(&encoded_ambient).unwrap();
        assert_eq!(decoded_ambient, ambient);
    }
}
