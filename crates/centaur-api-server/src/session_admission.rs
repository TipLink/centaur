//! Deployment admission rules for the session API.
//!
//! Slack ingress enforces the same settings before it calls api-rs. API
//! clients reach these routes without passing through Slack ingress, so the
//! channel-user allowlist has to hold here too.

use std::collections::{BTreeMap, BTreeSet};

use centaur_console_db::validation::rules::matches;
use serde::Deserialize;
use serde_json::Value;

use crate::{ApiError, api_clients::SlackMirror};

#[derive(Clone, Default)]
pub struct SessionAdmission {
    channels: BTreeMap<String, ChannelRule>,
    zdr_enclave: bool,
    files_disabled: bool,
    pub(crate) slack_mirror: Option<SlackMirror>,
}

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChannelRule {
    team_id: String,
    allowed_user_ids: Vec<String>,
}

impl SessionAdmission {
    pub fn from_env() -> Result<Self, String> {
        Self::from_settings(|name| std::env::var(name).ok())
    }

    pub(crate) fn from_settings(setting: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let policy = setting("API_RS_CHANNEL_USER_POLICY")
            .or_else(|| setting("SLACKBOTV2_CHANNEL_USER_POLICY"));
        let zdr_enclave = flag(&setting, "COMPLIANCE_ZDR_ENCLAVE")?;
        Ok(Self {
            channels: policy
                .as_deref()
                .map(parse_policy)
                .transpose()?
                .unwrap_or_default(),
            zdr_enclave,
            slack_mirror: if zdr_enclave {
                None
            } else {
                SlackMirror::from_settings(&setting)
            },
            files_disabled: flag(&setting, "API_RS_DISABLE_FILES")?
                || flag(&setting, "SLACKBOTV2_DISABLE_FILES")?,
        })
    }

    /// Whether `user` (a verified Slack team and user) may use `channel`. A
    /// caller without a verified Slack user cannot use a listed channel.
    pub(crate) fn channel_allowed(&self, channel: &str, user: Option<(&str, &str)>) -> bool {
        match self.channels.get(channel) {
            Some(rule) => user.is_some_and(|(team, user)| {
                team == rule.team_id && rule.allowed_user_ids.iter().any(|id| id == user)
            }),
            None => !self.zdr_enclave,
        }
    }

    /// An API client's own sessions name no channel to approve.
    pub(crate) fn native_sessions_allowed(&self) -> bool {
        !self.zdr_enclave
    }

    pub(crate) fn check_parts(&self, parts: &[Value]) -> Result<(), ApiError> {
        self.reject_files(parts.iter().any(has_file))
    }

    pub(crate) fn check_input_lines(&self, lines: &[String]) -> Result<(), ApiError> {
        self.reject_files(self.files_disabled && lines.iter().any(|line| line_has_file(line)))
    }

    fn reject_files(&self, found: bool) -> Result<(), ApiError> {
        if self.files_disabled && found {
            return Err(ApiError::Forbidden(
                "files are disabled on this deployment".to_owned(),
            ));
        }
        Ok(())
    }
}

/// A boolean setting, read the way Slack ingress reads it.
fn flag(setting: impl Fn(&str) -> Option<String>, name: &str) -> Result<bool, String> {
    let value = setting(name).unwrap_or_default();
    match value.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "" | "0" | "false" | "no" | "off" => Ok(false),
        _ => Err(format!("{name} must be a boolean")),
    }
}

fn line_has_file(line: &str) -> bool {
    let Ok(line) = serde_json::from_str::<Value>(line) else {
        return false;
    };
    // Message content is text only. Elsewhere a known file block is refused.
    let content = line["message"]["content"].as_array();
    content.into_iter().flatten().any(|block| {
        !block.is_string() && !matches!(block["type"].as_str(), Some("text" | "input_text"))
    }) || has_file(&line)
}

fn has_file(value: &Value) -> bool {
    const FILES: [&str; 6] = ["attachment", "image", "document", "file", "pdf", "media"];
    // The harness also reads a block's fields as an array, its type first.
    const TAGS: [&str; 5] = [
        "attachment",
        "attachment_ref",
        "attachment.chunk",
        "image",
        "localImage",
    ];
    match value {
        Value::Array(items) => {
            let tag = items.first().and_then(Value::as_str);
            tag.is_some_and(|tag| TAGS.contains(&tag)) || items.iter().any(has_file)
        }
        Value::Object(fields) => {
            let kind = fields.get("type").and_then(Value::as_str);
            kind.is_some_and(|kind| {
                let kind = kind.to_ascii_lowercase();
                FILES.iter().any(|file| kind.contains(file))
            }) || fields
                .iter()
                .any(|(key, value)| key != "trace_metadata" && has_file(value))
        }
        _ => false,
    }
}

/// The policy Slack ingress reads, with the same validation.
fn parse_policy(raw: &str) -> Result<BTreeMap<String, ChannelRule>, String> {
    let policy: BTreeMap<String, ChannelRule> =
        serde_json::from_str(raw).map_err(|_| "invalid channel user policy JSON")?;
    for (channel, rule) in &policy {
        let unique: BTreeSet<_> = rule.allowed_user_ids.iter().collect();
        if !matches(r"\A[CG][A-Z0-9]+\z", channel)
            || !matches(r"\AT[A-Z0-9]+\z", &rule.team_id)
            || unique.is_empty()
            || unique.len() != rule.allowed_user_ids.len()
            || unique.iter().any(|id| !matches(r"\A[UW][A-Z0-9]+\z", id))
        {
            return Err("invalid channel user policy rule".to_owned());
        }
    }
    Ok(policy)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    const POLICY: &str = r#"{"C1":{"team_id":"T1","allowed_user_ids":["U1"]}}"#;

    fn admission(values: &[(&str, &str)]) -> Result<SessionAdmission, String> {
        SessionAdmission::from_settings(|name| {
            values
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        })
    }

    #[test]
    fn channel_user_policy_matches_slack_ingress() {
        let shared = ("SLACKBOTV2_CHANNEL_USER_POLICY", POLICY);
        let rules = admission(&[shared]).unwrap();
        assert!(rules.channel_allowed("C1", Some(("T1", "U1"))));
        for user in [None, Some(("T1", "U2")), Some(("T2", "U1"))] {
            assert!(!rules.channel_allowed("C1", user));
        }
        assert!(rules.channel_allowed("C2", None));
        assert!(rules.native_sessions_allowed());

        // The api-rs setting wins when both are present.
        let own = r#"{"C2":{"team_id":"T1","allowed_user_ids":["U1"]}}"#;
        let rules = admission(&[shared, ("API_RS_CHANNEL_USER_POLICY", own)]).unwrap();
        assert!(!rules.channel_allowed("C2", None));
        assert!(rules.channel_allowed("C1", None));

        for bad in [
            "",
            "[]",
            r#"{"D1":{"team_id":"T1","allowed_user_ids":["U1"]}}"#,
            r#"{"C1":{"team_id":"E1","allowed_user_ids":["U1"]}}"#,
            r#"{"C1":{"team_id":"T1","allowed_user_ids":[]}}"#,
            r#"{"C1":{"team_id":"T1","allowed_user_ids":["U1","U1"]}}"#,
            r#"{"C1":{"team_id":"T1","allowed_user_ids":["B1"]}}"#,
            r#"{"C1":{"team_id":"T1","allowed_user_ids":["U1"],"extra":1}}"#,
        ] {
            assert!(admission(&[(shared.0, bad)]).is_err(), "{bad}");
        }
    }

    #[test]
    fn zdr_enclave_denies_everything_the_policy_does_not_list() {
        let zdr = ("COMPLIANCE_ZDR_ENCLAVE", "true");
        for rules in [
            admission(&[zdr]).unwrap(),
            admission(&[zdr, ("API_RS_CHANNEL_USER_POLICY", POLICY)]).unwrap(),
        ] {
            assert!(!rules.channel_allowed("C2", Some(("T1", "U1"))));
            assert!(!rules.channel_allowed("C1", Some(("T1", "U2"))));
            assert!(!rules.channel_allowed("C1", None));
            assert!(!rules.native_sessions_allowed());
        }
        let on = admission(&[(zdr.0, "yes")]).unwrap();
        assert!(!on.native_sessions_allowed());
        assert!(admission(&[(zdr.0, "maybe")]).is_err());
    }

    #[test]
    fn disabled_files_reject_every_inline_file_block() {
        let line = |block: Value| {
            vec![
                json!({"type":"user","message":{"content":[{"type":"text","text":"hi"}, block]}})
                    .to_string(),
            ]
        };
        let text = line(json!({"type":"text","text":"an image of a file"}));
        let plain = vec![json!({"type":"user","message":{"content":"hi"}}).to_string()];
        for name in ["API_RS_DISABLE_FILES", "SLACKBOTV2_DISABLE_FILES"] {
            // Slack ingress accepts the same spellings.
            for (value, disabled) in [
                ("on", true),
                ("YES", true),
                ("1", true),
                ("off", false),
                ("", false),
            ] {
                let rules = admission(&[(name, value)]).unwrap();
                assert_eq!(rules.files_disabled, disabled, "{value}");
            }
            assert!(admission(&[(name, "maybe")]).is_err());
            let rules = admission(&[(name, "true")]).unwrap();
            rules.check_input_lines(&text).unwrap();
            rules.check_input_lines(&plain).unwrap();
            for kind in [
                "attachment",
                "attachment_ref",
                "image",
                "input_image",
                "localImage",
                "document",
                "input_file",
                "video",
            ] {
                let block = json!({"type":kind,"dataBase64":"AQID"});
                assert!(
                    rules.check_input_lines(&line(block.clone())).is_err(),
                    "{kind}"
                );
                SessionAdmission::default()
                    .check_input_lines(&line(block))
                    .unwrap();
            }
            let staged = json!({"type":"attachment.chunk","dataBase64":"AQID"}).to_string();
            assert!(rules.check_input_lines(&[staged]).is_err());
            let raw = json!({"type":"user","input":[{"type":"localImage","path":"/x"}]});
            assert!(rules.check_input_lines(&[raw.to_string()]).is_err());
            assert!(rules.check_parts(&[json!({"type":"image"})]).is_err());
            // The harness also reads a block's fields as a positional array.
            for block in [
                json!(["attachment", "a", "x.pdf", "application/pdf"]),
                json!(["image", null, "data:image/png;base64,AQID"]),
            ] {
                assert!(rules.check_parts(std::slice::from_ref(&block)).is_err());
                let top = json!({"type":"user","content":[block]}).to_string();
                assert!(rules.check_input_lines(&[top]).is_err());
            }
            let chunk = json!(["attachment.chunk", "a", "AQID"]).to_string();
            assert!(rules.check_input_lines(&[chunk]).is_err());
            rules
                .check_parts(&[json!({"type":"text","text":"hi"})])
                .unwrap();
        }
    }
}
