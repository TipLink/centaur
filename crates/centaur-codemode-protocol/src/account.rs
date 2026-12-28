//! Server-owned operations. Neither the endpoint nor the confirmation text
//! comes from the model. The authenticated account is supplied separately.
use base64::{
    Engine,
    engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum Action {
    ReadDraft {
        draft_id: String,
    },
    CreateDraft {
        to: String,
        subject: String,
        body: String,
    },
    ReplaceDraft {
        draft_id: String,
        to: String,
        subject: String,
        body: String,
    },
    SlackChannels {},
    SlackHistory {
        channel: String,
    },
}

impl Action {
    pub fn app(&self) -> &'static str {
        match self {
            Self::ReadDraft { .. } | Self::CreateDraft { .. } | Self::ReplaceDraft { .. } => {
                "google-gmail-drafts"
            }
            Self::SlackChannels {} | Self::SlackHistory { .. } => "slack",
        }
    }
}

// Bind both the stable provider identity and the label shown to the approver.
#[derive(Clone)]
pub struct Operation(Value);

impl Operation {
    pub fn value(&self) -> &Value {
        &self.0
    }

    /// Store the typed parameters alongside their display. No executable
    /// URL, method, raw MIME or bearer crosses the approval boundary.
    pub fn propose(grant: &Value, action: Action) -> Option<Self> {
        let target = Self::target(grant, action.clone())?;
        Some(Self(
            json!({"grant":grant,"action":action,"display":target.value()["display"]}),
        ))
    }

    fn target(grant: &Value, action: Action) -> Option<Self> {
        if grant["app"] != action.app() || !grant["binding"].is_string() {
            return None;
        }
        if matches!(action, Action::SlackHistory { .. }) && grant["history"] != true {
            return None;
        }
        match action {
            Action::SlackChannels {} | Action::SlackHistory { .. } => {
                Self::slack(grant["team"].as_str()?, grant["member"].as_str()?, action)
            }
            _ => Self::gmail(grant["email"].as_str()?, action),
        }
    }

    /// Rebuild the approved operation, including the entire confirmation.
    pub fn resolve(raw: &str, binding: &str) -> Option<Self> {
        let proposal: Value = serde_json::from_str(raw).ok()?;
        let grant = &proposal["grant"];
        let action: Action = serde_json::from_value(proposal["action"].clone()).ok()?;
        if grant["binding"] != binding || Self::propose(grant, action.clone())?.value() != &proposal
        {
            return None;
        }
        Self::target(grant, action)
    }

    pub fn gmail(account: &str, action: Action) -> Option<Self> {
        if !mailbox(account) {
            return None;
        }
        let root = "https://gmail.mtls.googleapis.com/gmail/v1/users/me/drafts";
        let mut details = vec![detail("Account", account)];
        let (label, method, url, payload) = match action {
            Action::ReadDraft { draft_id } if valid_id(&draft_id) => {
                details.push(detail("Draft ID", &draft_id));
                (
                    "Read draft",
                    "GET",
                    format!("{root}/{draft_id}"),
                    Value::Null,
                )
            }
            Action::CreateDraft {
                ref to,
                ref subject,
                ref body,
            }
            | Action::ReplaceDraft {
                ref to,
                ref subject,
                ref body,
                ..
            } => {
                if !mailbox(to) || subject.chars().any(char::is_control) {
                    return None;
                }
                let (label, method, url) = if let Action::ReplaceDraft { ref draft_id, .. } = action
                {
                    if !valid_id(draft_id) {
                        return None;
                    }
                    details.push(detail("Draft ID", draft_id));
                    details.push(detail(
                        "Replacement",
                        "Replaces the entire draft, including previous recipients and attachments.",
                    ));
                    ("Replace unsent draft", "PUT", format!("{root}/{draft_id}"))
                } else {
                    ("Create unsent draft", "POST", root.to_owned())
                };
                details.extend([
                    detail("To", to),
                    detail("Subject", subject),
                    detail("Body", body),
                ]);
                let subject = subject_header(subject);
                let encoded = STANDARD.encode(body.as_bytes());
                let body = encoded
                    .as_bytes()
                    .chunks(76)
                    .map(|line| std::str::from_utf8(line).unwrap())
                    .collect::<Vec<_>>()
                    .join("\r\n");
                let mime = format!(
                    "To: {to}\r\nSubject: {subject}\r\nMIME-Version: 1.0\r\nContent-Type: text/plain; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n{body}"
                );
                (
                    label,
                    method,
                    url,
                    json!({"message":{"raw":URL_SAFE_NO_PAD.encode(mime)}}),
                )
            }
            _ => return None,
        };
        Some(Self(
            json!({"account":account,"method":method,"url":url,"payload":payload,
            "display":{"service":"Gmail","action":label,"effect":if method=="GET" {"read"}else{"write"},"details":details}}),
        ))
    }

    pub fn slack(team: &str, user: &str, action: Action) -> Option<Self> {
        if !slack_id(team, 'T') || !slack_id(user, 'U') {
            return None;
        }
        let mut details = vec![detail("Workspace ID", team), detail("Member ID", user)];
        let (label, path, params) = match action {
            Action::SlackChannels {} => (
                "List public channels",
                "conversations.list",
                json!({"types":"public_channel"}),
            ),
            Action::SlackHistory { channel } if slack_id(&channel, 'C') => {
                // The dispatcher must also check current public membership and
                // channel type. A channel ID alone does not prove visibility.
                details.push(detail("Channel ID", &channel));
                (
                    "Read channel history",
                    "conversations.history",
                    json!({"channel":channel}),
                )
            }
            _ => return None,
        };
        Some(Self(
            json!({"account":{"team":team,"user":user},"method":"GET",
            "url":format!("https://slack.com/api/{path}"),"query":params,
            "display":{"service":"Slack","action":label,"effect":"read","details":details}}),
        ))
    }
}

// Fold between RFC 2047 encoded words, never inside a UTF-8 code point.
// 42 bytes fit the first line including the Subject field name.
fn subject_header(mut text: &str) -> String {
    let mut words = Vec::new();
    while !text.is_empty() {
        let (part, rest) = text.split_at(text.floor_char_boundary(42.min(text.len())));
        words.push(format!("=?UTF-8?B?{}?=", STANDARD.encode(part)));
        text = rest;
    }
    words.join("\r\n ")
}

fn detail(label: &str, value: &str) -> Value {
    json!({"label":label,"value":value})
}
fn valid_id(id: &str) -> bool {
    !id.is_empty()
        && id
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
}
fn slack_id(id: &str, prefix: char) -> bool {
    id.strip_prefix(prefix).is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .bytes()
                .all(|c| c.is_ascii_uppercase() || c.is_ascii_digit())
    })
}
fn mailbox(input: &str) -> bool {
    input.split_once('@').is_some_and(|(local, domain)| {
        !local.is_empty()
            && !domain.is_empty()
            && local
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._+-".contains(&c))
            && domain
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b".-".contains(&c))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn folded_subject_preserves_unicode() {
        let subject = "hello 🌍".repeat(35);
        let decoded = subject_header(&subject)
            .split("\r\n ")
            .map(|word| {
                assert!(word.len() <= 75);
                let bytes = STANDARD
                    .decode(
                        word.strip_prefix("=?UTF-8?B?")
                            .unwrap()
                            .strip_suffix("?=")
                            .unwrap(),
                    )
                    .unwrap();
                String::from_utf8(bytes).unwrap()
            })
            .collect::<String>();
        assert_eq!(decoded, subject);
    }
    #[test]
    fn display_matches_unsigned_draft() {
        for id in [None, Some("draft-1")] {
            let mut input = json!({"action":"create_draft","to":"to@example.org","subject":"Hello","body":"Hello 🌍\nsecond line"});
            if let Some(id) = id {
                input["action"] = json!("replace_draft");
                input["draft_id"] = json!(id)
            }
            let op = Operation::gmail(
                "from@example.org",
                serde_json::from_value(input.clone()).unwrap(),
            )
            .unwrap();
            let v = op.value();
            assert_eq!(v["method"], if id.is_some() { "PUT" } else { "POST" });
            assert_eq!(v["display"]["effect"], "write");
            let mime = String::from_utf8(
                URL_SAFE_NO_PAD
                    .decode(v["payload"]["message"]["raw"].as_str().unwrap())
                    .unwrap(),
            )
            .unwrap();
            let (head, body) = mime.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with("To: to@example.org\r\nSubject: =?UTF-8?B?SGVsbG8=?="));
            assert_eq!(
                STANDARD.decode(body).unwrap(),
                input["body"].as_str().unwrap().as_bytes()
            );
            assert_eq!(
                v["display"]["details"].as_array().unwrap().last().unwrap()["value"],
                input["body"]
            );
        }
    }
    #[test]
    fn rejects_extra_authority() {
        for input in [
            json!({"action":"send"}),
            json!({"action":"slack_channels","url":"elsewhere"}),
            json!({"action":"read_draft","draft_id":"a","account":"other"}),
        ] {
            assert!(serde_json::from_value::<Action>(input).is_err());
        }
        assert!(
            Operation::gmail(
                "x@example.org",
                Action::ReadDraft {
                    draft_id: "../send".into()
                }
            )
            .is_none()
        );
        assert!(
            Operation::gmail(
                "x@example.org",
                Action::CreateDraft {
                    to: "x@example.org\r\nBcc: y@example.org".into(),
                    subject: String::new(),
                    body: String::new()
                }
            )
            .is_none()
        );
        assert!(
            Operation::slack(
                "T1",
                "U1",
                Action::SlackHistory {
                    channel: "D1".into()
                }
            )
            .is_none()
        );
        assert!(Operation::slack("T1", "U1", Action::SlackChannels {}).is_some());
        assert!(
            Operation::slack(
                "T1",
                "U1",
                Action::ReadDraft {
                    draft_id: "d1".into()
                }
            )
            .is_none()
        );
    }
}
