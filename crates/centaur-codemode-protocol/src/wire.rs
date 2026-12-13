//! HTTP bodies between the brain and the executor.
//!
//! Every request carries the turn token as `Authorization: Bearer <token>`;
//! the executor refuses anything without a valid one. A W3C `traceparent`
//! header, when present, parents the cell's spans.
//!
//! | Route | Body | Result |
//! |---|---|---|
//! | `POST /v1/exec` | [`ExecRequest`] | the cell response: `{ok, result?, error?, logs, calls, ms}` |
//! | `POST /v1/search` | [`SearchRequest`] | `{results, catalog_revision}` |
//! | `POST /v1/load` | [`LoadRequest`] | `{tool, description, brief}`, or `404` |
//!
//! `401` means a missing, invalid or expired turn token; `503 {"error":
//! "busy", "retryable": true}` means the executor is at capacity.

use std::fmt;

use serde::{Deserialize, Serialize};

pub const EXEC_PATH: &str = "/v1/exec";
pub const SEARCH_PATH: &str = "/v1/search";
pub const LOAD_PATH: &str = "/v1/load";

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

/// A restricted cell uses an object so a string-only executor rejects it
/// instead of running the code without the additional restriction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged, deny_unknown_fields)]
pub enum CellCode {
    Plain(String),
    Restricted {
        source: String,
        methods: Vec<String>,
    },
}

/// Run one cell.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecRequest {
    /// The body of an async function.
    pub code: CellCode,
    /// Identifies the cell in logs; the brain uses the model's tool call id.
    pub cell_id: String,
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn old_executors_refuse_restricted_code() {
        let restricted = CellCode::Restricted {
            source: "return 1".into(),
            methods: vec!["reports.read".into()],
        };
        let encoded = serde_json::to_value(&restricted).unwrap();
        assert!(serde_json::from_value::<String>(encoded.clone()).is_err());
        assert_eq!(
            serde_json::from_value::<CellCode>(encoded).unwrap(),
            restricted
        );
        assert!(serde_json::from_str::<CellCode>(r#"{"source":"return 1"}"#).is_err());
        assert_eq!(
            serde_json::to_string(&CellCode::Plain("return 1".into())).unwrap(),
            r#""return 1""#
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
            code: CellCode::Plain("return 1".to_owned()),
            cell_id: "c1".to_owned(),
            hand: None,
        };
        let json = serde_json::to_string(&without).unwrap();
        assert!(!json.contains("hand"), "{json}");

        let with = ExecRequest {
            code: CellCode::Plain("return 1".to_owned()),
            cell_id: "c1".to_owned(),
            hand: Some(target.clone()),
        };
        let encoded = serde_json::to_string(&with).unwrap();
        let decoded: ExecRequest = serde_json::from_str(&encoded).unwrap();
        assert_eq!(decoded, with);
    }
}
