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
    SlackChannels {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    SlackSend {
        channel: String,
        channel_name: String,
        external: bool,
        private: bool,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread_ts: Option<String>,
    },
    SlackHistory {
        channel: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        latest: Option<String>,
    },
}

impl Action {
    pub fn app(&self) -> &'static str {
        match self {
            Self::ReadDraft { .. } | Self::CreateDraft { .. } | Self::ReplaceDraft { .. } => {
                "google-gmail-drafts"
            }
            Self::SlackChannels { .. } | Self::SlackHistory { .. } | Self::SlackSend { .. } => {
                "slack"
            }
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
        if matches!(action, Action::SlackSend { .. }) && grant["send"] != true {
            return None;
        }
        match action {
            Action::SlackChannels { .. }
            | Action::SlackHistory { .. }
            | Action::SlackSend { .. } => {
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

    /// The second decision releases exactly the owner's preview to the chat.
    /// Store only its digest. No Slack operation can be rebuilt from this record.
    pub fn slack_disclosure(&self, preview: &Value) -> Option<Self> {
        use aws_lc_rs::digest::{SHA256, digest};
        let grant = &self.0["grant"];
        if grant["app"] != "slack" || self.0["display"]["service"] != "Slack" {
            return None;
        }
        let hash = URL_SAFE_NO_PAD.encode(digest(&SHA256, preview.to_string().as_bytes()).as_ref());
        Some(Self(json!({"grant":grant,"disclosure":hash})))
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
        if let Action::SlackSend {
            channel,
            channel_name,
            external,
            private,
            text,
            thread_ts,
        } = action
        {
            if !(slack_id(&channel, 'C') || (private && slack_id(&channel, 'G')))
                || (private && !external)
                || channel_name.trim().is_empty()
                || channel_name.chars().any(|c| {
                    c.is_whitespace()
                        || c.is_control()
                        || matches!(c, '#' | '<' | '>' | '|' | '@')
                        || directional(c)
                })
                || text.trim().is_empty()
                || text
                    .chars()
                    .any(|c| (c.is_control() && !matches!(c, '\n' | '\t')) || directional(c))
            {
                return None;
            }
            let literal = text
                .replace('&', "&amp;")
                .replace('<', "&lt;")
                .replace('>', "&gt;");
            // Slack truncates the text field beyond 40,000 characters.
            if literal.chars().count() > 40_000 {
                return None;
            }
            let mut payload = json!({"channel":channel,"text":literal,"parse":"none","mrkdwn":false,"unfurl_links":false,"unfurl_media":false});
            details.push(detail("Channel", &format!("#{channel_name} ({channel})")));
            details.push(detail(
                "Audience",
                if private {
                    "Private Slack Connect · includes external members"
                } else if external {
                    "Public Slack Connect · includes external members"
                } else {
                    "Public channel · internal"
                },
            ));
            if let Some(ts) = thread_ts {
                if !slack_timestamp(&ts) {
                    return None;
                }
                details.push(detail("Reply to Slack timestamp", &ts));
                payload["thread_ts"] = json!(ts);
            }
            details.push(detail("Message", &text));
            return Some(Self(
                json!({"account":{"team":team,"user":user},"method":"POST",
                "url":"https://slack.com/api/chat.postMessage","payload":payload,
                "channel_name":channel_name,"external":external,"private":private,
                "display":{"service":"Slack","action":"Send as you in Slack","effect":"write","details":details}}),
            ));
        }
        details.push(detail(
            "Scope",
            "Joined public channels and Slack Connect, including private Slack Connect only",
        ));
        let (label, path, mut params, cursor) = match action {
            Action::SlackChannels { cursor } => (
                "Preview joined Slack channels privately",
                "conversations.list",
                json!({"types":"public_channel,private_channel"}),
                cursor,
            ),
            Action::SlackHistory {
                channel,
                cursor,
                latest,
            } if slack_id(&channel, 'C') || slack_id(&channel, 'G') => {
                // Check membership again for every page, even with a cursor.
                details.push(detail("Channel ID", &channel));
                let mut params = json!({"channel":channel});
                if let Some(ts) = latest {
                    if cursor.is_some() || !slack_timestamp(&ts) {
                        return None;
                    }
                    details.push(detail("Before (Slack timestamp)", &ts));
                    params["latest"] = Value::String(ts);
                }
                (
                    "Preview Slack history privately",
                    "conversations.history",
                    params,
                    cursor,
                )
            }
            _ => return None,
        };
        if let Some(page) = cursor {
            if page.is_empty()
                || !page.bytes().all(|b| {
                    b.is_ascii_alphanumeric() || matches!(b, b'+' | b'/' | b'=' | b'-' | b'_')
                })
            {
                return None;
            }
            details.push(detail("Page cursor", &page));
            params["cursor"] = Value::String(page);
        }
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
fn directional(c: char) -> bool {
    matches!(c,'\u{061c}'|'\u{200e}'|'\u{200f}'|'\u{202a}'..='\u{202e}'|'\u{2066}'..='\u{2069}')
}
fn slack_timestamp(ts: &str) -> bool {
    ts.split_once('.').is_some_and(|(seconds, fraction)| {
        [seconds, fraction]
            .iter()
            .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    })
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
    fn slack_send_is_a_single_confirmed_message_and_audience() {
        let grant = json!({"app":"slack","binding":"bound","team":"T1","member":"U1","history":true,"send":true});
        let post = json!({"action":"slack_send","channel":"C123","channel_name":"release-partners","external":true,"private":false,
            "text":"Schedule <tomorrow> & confirm\n<!here>","thread_ts":"1234567890.111222"});
        let propose = |grant: &Value, v: Value| {
            serde_json::from_value(v)
                .ok()
                .and_then(|action| Operation::propose(grant, action))
        };
        let mut direct = post.clone();
        direct["private"] = json!(true);
        direct["external"] = json!(false);
        assert!(propose(&grant, direct.clone()).is_none());
        direct["external"] = json!(true);
        direct["channel"] = json!("G123");
        assert!(
            propose(&grant, direct).unwrap().value()["display"]
                .to_string()
                .contains("Private Slack Connect")
        );
        let mut no_send = grant.clone();
        no_send["send"] = json!(false);
        assert!(propose(&no_send, post.clone()).is_none());
        let request = propose(&grant, post.clone()).expect("send with a personal grant");
        let raw = request.value().to_string();
        let approved = Operation::resolve(&raw, "bound").unwrap();
        let op = approved.value();
        assert_eq!(op["method"], "POST");
        assert_eq!(op["url"], "https://slack.com/api/chat.postMessage");
        assert_eq!(
            op["payload"],
            json!({"channel":"C123","text":"Schedule &lt;tomorrow&gt; &amp; confirm\n&lt;!here&gt;",
                 "thread_ts":"1234567890.111222","parse":"none","mrkdwn":false,"unfurl_links":false,"unfurl_media":false})
        );
        let display = &op["display"];
        assert_eq!(display["effect"], "write");
        for part in [
            "Slack Connect",
            "#release-partners",
            "C123",
            "1234567890.111222",
            "U1",
            "T1",
        ] {
            assert!(display.to_string().contains(part));
        }
        assert!(
            display["details"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["value"] == post["text"])
        );
        for (key, value) in [
            ("channel", json!("C9")),
            ("channel_name", json!("other")),
            ("external", json!(false)),
            ("private", json!(true)),
            ("thread_ts", json!("123.1")),
            ("text", json!("different")),
        ] {
            let mut edited = request.value().clone();
            edited["action"][key] = value;
            assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
        }
        for (key, value) in [
            ("channel", json!("D1")),
            ("channel", json!("G1")),
            ("channel", json!("U1")),
            ("channel", json!("C1&other")),
            ("channel_name", json!("")),
            ("external", Value::Null),
            ("private", Value::Null),
            ("text", json!("  ")),
            ("text", json!("unsafe\u{202e}")),
            ("thread_ts", json!("12.3&broadcast=true")),
            ("blocks", json!([])),
            ("as_user", json!(true)),
            ("reply_broadcast", json!(true)),
            ("url", json!("https://example.test")),
            ("text", json!("x".repeat(40_001))),
        ] {
            let mut invalid = post.clone();
            invalid[key] = value;
            assert!(propose(&grant, invalid).is_none(), "{key}");
        }
    }
    #[test]
    fn slack_pages_are_part_of_the_exact_approval() {
        let grant =
            json!({"app":"slack","binding":"bound","history":true,"team":"T1","member":"U1"});
        for (input, key) in [
            (
                json!({"action":"slack_channels","cursor":"c2VlZA=="}),
                "cursor",
            ),
            (
                json!({"action":"slack_history","channel":"C1","cursor":"a+b/c="}),
                "cursor",
            ),
            (
                json!({"action":"slack_history","channel":"C1","latest":"1456729090.143201"}),
                "latest",
            ),
        ] {
            let action = serde_json::from_value(input.clone()).unwrap();
            let proposal = Operation::propose(&grant, action).unwrap();
            let approved = Operation::resolve(&proposal.value().to_string(), "bound").unwrap();
            assert_eq!(approved.value()["query"][key], input[key]);
            assert_eq!(
                approved.value()["display"]["details"]
                    .as_array()
                    .unwrap()
                    .last()
                    .unwrap()["value"],
                input[key]
            );
            let mut edited = proposal.value().clone();
            edited["action"][key] = json!("other");
            assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
        }
        for invalid in [
            json!({"action":"slack_channels","cursor":""}),
            json!({"action":"slack_channels","cursor":"next&types=private_channel"}),
            json!({"action":"slack_history","channel":"C1","cursor":"x","latest":"12.345"}),
            json!({"action":"slack_history","channel":"C1","latest":"1&inclusive=true"}),
            json!({"action":"slack_history","channel":"D1","cursor":"c2VlZA=="}),
        ] {
            assert!(
                serde_json::from_value(invalid)
                    .ok()
                    .and_then(|action| Operation::propose(&grant, action))
                    .is_none()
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
                    channel: "D1".into(),
                    cursor: None,
                    latest: None,
                }
            )
            .is_none()
        );
        assert!(Operation::slack("T1", "U1", Action::SlackChannels { cursor: None }).is_some());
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

    #[test]
    fn disclosure_is_bound_to_the_exact_preview_and_is_not_a_provider_action() {
        let grant =
            json!({"binding":"bound","app":"slack","team":"T1","member":"U1","history":true});
        let read = Operation::propose(&grant, Action::SlackChannels { cursor: None }).unwrap();
        let decision = read
            .slack_disclosure(&json!({"result":"private example"}))
            .unwrap();
        let serialized = decision.value().to_string();
        assert!(!serialized.contains("private example"));
        assert_ne!(
            decision.value(),
            read.slack_disclosure(&json!({"result":"other"}))
                .unwrap()
                .value()
        );
        assert!(Operation::resolve(&serialized, "bound").is_none());
    }
}
