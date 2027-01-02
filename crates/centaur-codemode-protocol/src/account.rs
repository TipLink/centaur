//! Server-owned operations. Neither the endpoint nor the confirmation text
//! comes from the model. The authenticated account is supplied separately.
use crate::email_html;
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
    SendEmail {
        /// An earlier unsent draft that this email replaces and uses up.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        draft_id: Option<String>,
        /// A send-as address of the connected account, such as a group.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from: Option<String>,
        /// The Message-ID of the email this one answers.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        in_reply_to: Option<String>,
        to: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        cc: Vec<String>,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        bcc: Vec<String>,
        subject: String,
        body: String,
    },
    SlackSend {
        /// Without an ID, the executor finds the channel by its exact name.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        channel: Option<String>,
        channel_name: String,
        /// The channel includes people outside the company.
        #[serde(default)]
        external: bool,
        text: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        thread_ts: Option<String>,
    },
    SlackHistory {
        channel_name: String,
        /// What the person wants to know, kept for a choice they make later.
        question: String,
        #[serde(default = "one_day")]
        hours: u32,
        /// Continue a long read with the messages older than this timestamp.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        before: Option<String>,
    },
}

fn one_day() -> u32 {
    24
}

/// A display label is never permission to send. Both the owner view and the
/// final decision decode the same stored action. A new action must choose
/// its confirmation here before it can be used.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum RequiredDecision {
    Allow,
    Send,
}

/// The account grant and the person have already been verified. These are
/// the only ways an action can proceed. A continuation does no provider I/O.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Plan {
    Approve(RequiredDecision),
    ReadPass,
    ContinuePrivately,
    Unavailable,
}

impl Plan {
    pub fn decision(self) -> Option<RequiredDecision> {
        match self {
            Self::Approve(decision) => Some(decision),
            Self::ReadPass | Self::ContinuePrivately | Self::Unavailable => None,
        }
    }
}

/// Classify only the chat. This never proves membership or account ownership.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Chat {
    Personal,
    Shared,
    /// Non-native chats (including Slack DMs) and cases have separate
    /// enrollment rules. None supports personal reads or receives raw results.
    Other,
}

impl Chat {
    pub fn from_thread(thread: &str) -> Self {
        use centaur_session_core::{AppChat, ThreadKey};
        match ThreadKey::parse(thread).ok().and_then(|k| k.app_chat()) {
            Some(AppChat::Personal) => Self::Personal,
            Some(AppChat::Shared) => Self::Shared,
            Some(AppChat::Case) | None => Self::Other,
        }
    }

    /// No private result, including an error, may enter a shared conversation.
    pub fn result(self, value: Value) -> Option<Value> {
        if self == Self::Personal {
            Some(value)
        } else {
            receipt(&value)
        }
    }
}

impl Action {
    pub fn app(&self) -> &'static str {
        match self {
            Self::ReadDraft { .. }
            | Self::CreateDraft { .. }
            | Self::ReplaceDraft { .. }
            | Self::SendEmail { .. } => "google-gmail-drafts",
            Self::SlackHistory { .. } | Self::SlackSend { .. } => "slack",
        }
    }

    /// One decision table for the model tool, stored approvals and executor.
    /// This table only narrows grants. For example, Slack ingress withholds
    /// the Slack account itself, even in a DM.
    pub fn plan(&self, chat: Chat) -> Plan {
        use Plan::{Approve, ContinuePrivately, ReadPass, Unavailable};
        use RequiredDecision::{Allow, Send};
        match (self, chat) {
            (Self::ReadDraft { .. }, Chat::Personal) => Approve(Allow),
            (Self::SlackHistory { .. }, Chat::Personal) => ReadPass,
            (Self::ReadDraft { .. } | Self::SlackHistory { .. }, Chat::Shared) => ContinuePrivately,
            (Self::ReadDraft { .. } | Self::SlackHistory { .. }, Chat::Other) => Unavailable,
            (Self::CreateDraft { .. } | Self::ReplaceDraft { .. }, _) => Approve(Allow),
            (Self::SendEmail { .. } | Self::SlackSend { .. }, _) => Approve(Send),
        }
    }
}

/// What a finished write may tell a chat that other people can read: that it
/// ran, and its ID. Every channel problem gets the same reason, because the
/// difference can reveal a private channel. `None` means an unknown result, so
/// the write may have run.
pub fn receipt(result: &Value) -> Option<Value> {
    let id = |key: &str, valid: fn(&str) -> bool| result[key].as_str().filter(|id| valid(id));
    match result["sent"].as_bool() {
        Some(true) => id("message_id", valid_id)
            .map(|id| json!({"sent":true,"message_id":id}))
            .or_else(|| id("ts", slack_timestamp).map(|ts| json!({"sent":true,"ts":ts}))),
        Some(false) => {
            let reason = match result["reason"].as_str()? {
                "not_found" | "not_allowed" | "ambiguous" => "channel_unavailable",
                reason @ ("external" | "too_long" | "channel_unavailable") => reason,
                _ => "unavailable",
            };
            Some(json!({"sent":false,"reason":reason}))
        }
        None => id("draft_id", valid_id).map(|id| json!({"draft_id":id})),
    }
}

// Bind both the stable provider identity and the label shown to the approver.
#[derive(Clone)]
pub struct Operation(Value);

/// Retain the verified action when reconstructing the provider request.
/// No decision depends on an HTTP verb, URL suffix or display label.
pub struct Resolved {
    pub action: Action,
    target: Operation,
}

impl Resolved {
    pub fn value(&self) -> &Value {
        self.target.value()
    }
}

impl Operation {
    pub fn value(&self) -> &Value {
        &self.0
    }

    /// Store the typed parameters alongside their display. No executable
    /// URL, method, raw MIME or bearer crosses the approval boundary.
    pub fn propose(grant: &Value, action: Action) -> Option<Self> {
        let target = Self::target(grant, action.clone())?;
        Some(Self::proposal(grant, &action, &target))
    }

    fn proposal(grant: &Value, action: &Action, target: &Self) -> Self {
        Self(json!({"grant":grant,"action":action,"display":target.value()["display"]}))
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
            Action::SlackHistory { .. } | Action::SlackSend { .. } => {
                Self::slack(grant["team"].as_str()?, grant["member"].as_str()?, action)
            }
            _ => Self::gmail(grant["email"].as_str()?, action),
        }
    }

    /// Rebuild the approved operation, including the entire confirmation.
    pub fn resolve(raw: &str, binding: &str) -> Option<Resolved> {
        let proposal: Value = serde_json::from_str(raw).ok()?;
        let grant = &proposal["grant"];
        let action: Action = serde_json::from_value(proposal["action"].clone()).ok()?;
        if grant["binding"] != binding {
            return None;
        }
        let target = Self::target(grant, action.clone())?;
        (Self::proposal(grant, &action, &target).value() == &proposal)
            .then_some(Resolved { action, target })
    }

    /// The owner can continue the question in a private chat. No binding or
    /// executable operation crosses over. Gmail still requires a fresh approval.
    pub fn private_choice(&self, now: &str) -> Option<Self> {
        let read = &self.0["action"];
        let choice = match read["action"].as_str()? {
            "slack_history" => json!({"channel_name":read["channel_name"],
                "hours":read["hours"],"question":read["question"],"created_at":now}),
            "read_draft" => {
                let draft = read["draft_id"].as_str()?;
                json!({"question":format!("Read my Gmail draft {draft}."),"created_at":now})
            }
            _ => return None,
        };
        Some(Self(
            json!({"grant":{"app":self.0["grant"]["app"]},"choice":choice}),
        ))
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
                let raw = raw_message(&format!("To: {to}"), subject, body, None);
                (label, method, url, json!({"message":{"raw":raw}}))
            }
            Action::SendEmail {
                draft_id,
                from,
                in_reply_to,
                to,
                cc,
                bcc,
                subject,
                body,
            } => {
                if ![&to]
                    .into_iter()
                    .chain(&from)
                    .chain(&cc)
                    .chain(&bcc)
                    .all(|a| mailbox(a))
                    || !in_reply_to.iter().all(|id| message_id(id))
                    || subject
                        .chars()
                        .any(|c| c.is_control() || directional(c) || invisible(c))
                    || body.trim().is_empty()
                    || body.chars().any(|c| {
                        (c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
                            || directional(c)
                            || invisible(c)
                    })
                {
                    return None;
                }
                let mut recipients = format!("To: {to}");
                if let Some(from) = from {
                    details = vec![detail("From", &from), detail("Gmail account", account)];
                    details.push(detail(
                        "Sender check",
                        "Gmail may send from your own address if this one is not set up under Send mail as.",
                    ));
                    recipients.insert_str(0, &format!("From: {from}\r\n"));
                }
                details.push(detail("To", &to));
                for (label, list) in [("Cc", &cc), ("Bcc", &bcc)] {
                    if !list.is_empty() {
                        details.push(detail(label, &list.join(", ")));
                        recipients.push_str(&format!("\r\n{label}: {}", list.join(",\r\n ")));
                    }
                }
                if let Some(id) = in_reply_to {
                    details.push(detail("In reply to", &id));
                    recipients.push_str(&format!("\r\nIn-Reply-To: {id}\r\nReferences: {id}"));
                }
                let html = email_html::render(&body);
                let raw = raw_message(&recipients, &subject, &body, html.as_deref());
                // The full message travels with the send. An edit to the saved
                // draft in Gmail can never change what the owner approved.
                let (url, payload) = if let Some(draft_id) = draft_id {
                    if !valid_id(&draft_id) {
                        return None;
                    }
                    details.push(detail("Draft ID", &draft_id));
                    details.push(detail(
                        "Replacement",
                        "Sends only the email shown here. Other content in this draft, including attachments, is discarded.",
                    ));
                    (
                        format!("{root}/send"),
                        json!({"id":draft_id,"message":{"raw":raw}}),
                    )
                } else {
                    (
                        "https://gmail.mtls.googleapis.com/gmail/v1/users/me/messages/send"
                            .to_owned(),
                        json!({"raw":raw}),
                    )
                };
                if html.is_some() {
                    details.push(detail(
                        "Formatting",
                        "Bold, lists and links in the body are sent as formatting.",
                    ));
                }
                details.extend([detail("Subject", &subject), detail("Body", &body)]);
                ("Send email", "POST", url, payload)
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
        if let Action::SlackSend {
            channel,
            channel_name,
            external,
            text,
            thread_ts,
        } = action
        {
            if !channel
                .iter()
                .all(|id| slack_id(id, 'C') || slack_id(id, 'G'))
                || !slack_name(&channel_name)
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
            let mut payload = json!({"text":literal,"parse":"none","mrkdwn":false,"unfurl_links":false,"unfurl_media":false});
            // The IDs stay in the approved operation, not on the card.
            let mut details = vec![detail("Channel", &format!("#{channel_name}"))];
            if external {
                details.push(detail("Audience", "Includes people outside your company"));
            }
            if let Some(ts) = thread_ts {
                // A timestamp only means something in a known channel.
                if channel.is_none() || !slack_timestamp(&ts) {
                    return None;
                }
                details.push(detail("Reply", "In a thread"));
                payload["thread_ts"] = json!(ts);
            }
            if let Some(id) = channel {
                payload["channel"] = json!(id);
            }
            details.push(detail("Message", &text));
            return Some(Self(
                json!({"account":{"team":team,"user":user},"method":"POST",
                "url":"https://slack.com/api/chat.postMessage","payload":payload,
                "channel_name":channel_name,"external":external,
                "display":{"service":"Slack","action":"Send as you in Slack","effect":"write","details":details}}),
            ));
        }
        let Action::SlackHistory {
            channel_name,
            question,
            hours,
            before,
        } = action
        else {
            return None;
        };
        if !slack_name(&channel_name)
            || hours == 0
            || before.as_deref().is_some_and(|ts| !slack_timestamp(ts))
            || question.trim().is_empty()
            || question
                .chars()
                .any(|c| (c.is_control() && !matches!(c, '\n' | '\t')) || directional(c))
        {
            return None;
        }
        Some(Self(
            json!({"account":{"team":team,"user":user},"method":"GET",
            "url":"https://slack.com/api/conversations.history","channel_name":channel_name,"hours":hours,"before":before,
            "display":{"service":"Slack"}}),
        ))
    }
}

fn raw_message(headers: &str, subject: &str, body: &str, html: Option<&str>) -> String {
    let subject = subject_header(subject);
    let part = |kind: &str, text: &str| {
        let encoded = STANDARD.encode(text);
        let lines = encoded.as_bytes().chunks(76);
        let lines = lines.map(|line| std::str::from_utf8(line).unwrap());
        format!(
            "Content-Type: text/{kind}; charset=UTF-8\r\nContent-Transfer-Encoding: base64\r\n\r\n{}",
            lines.collect::<Vec<_>>().join("\r\n")
        )
    };
    let plain = part("plain", body);
    // Base64 never contains "=_", so no part can end early.
    let content = html.map_or_else(
        || plain.clone(),
        |html| {
            format!(
                "Content-Type: multipart/alternative; boundary=\"=_body\"\r\n\r\n--=_body\r\n{plain}\r\n--=_body\r\n{}\r\n--=_body--\r\n",
                part("html", html)
            )
        },
    );
    URL_SAFE_NO_PAD.encode(format!(
        "{headers}\r\nSubject: {subject}\r\nMIME-Version: 1.0\r\n{content}"
    ))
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
/// A bare Message-ID, short enough for one header line.
fn message_id(id: &str) -> bool {
    let inner = id.strip_prefix('<').and_then(|id| id.strip_suffix('>'));
    id.len() <= 400
        && inner
            .and_then(|id| id.split_once('@'))
            .is_some_and(|(left, right)| {
                [left, right].iter().all(|part| {
                    !part.is_empty()
                        && part
                            .bytes()
                            .all(|c| c.is_ascii_graphic() && !b"<>@".contains(&c))
                })
            })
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
/// Characters that show nothing and can carry hidden text. Joiners (U+200C, U+200D) and
/// the text and emoji selectors (U+FE0E, U+FE0F) stay allowed, because ordinary scripts
/// and emoji need them. This narrows hidden text; it cannot rule it out.
fn invisible(c: char) -> bool {
    matches!(c,'\u{ad}'|'\u{34f}'|'\u{115f}'|'\u{1160}'|'\u{180b}'..='\u{180f}'|'\u{200b}'
        |'\u{2060}'..='\u{2065}'|'\u{206a}'..='\u{206f}'|'\u{3164}'|'\u{fe00}'..='\u{fe0d}'
        |'\u{feff}'|'\u{ffa0}'|'\u{fff9}'..='\u{fffb}'|'\u{e0000}'..='\u{e0fff}')
}
fn slack_timestamp(ts: &str) -> bool {
    ts.split_once('.').is_some_and(|(seconds, fraction)| {
        [seconds, fraction]
            .iter()
            .all(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
    })
}
fn slack_name(name: &str) -> bool {
    !name.is_empty()
        && !name.chars().any(|c| {
            c.is_whitespace()
                || c.is_control()
                || matches!(c, '#' | '<' | '>' | '|' | '@')
                || directional(c)
                || invisible(c)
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
    fn a_send_as_address_is_shown_and_sent() {
        let grant = json!({"app":"google-gmail-drafts","binding":"bound","email":"me@example.org"});
        let action =
            serde_json::from_value(json!({"action":"send_email","from":"group@example.org",
            "to":"to@example.org","subject":"Hello","body":"Hello"}))
            .unwrap();
        let request = Operation::propose(&grant, action).unwrap();
        let approved = Operation::resolve(&request.value().to_string(), "bound").unwrap();
        let op = approved.value();
        assert_eq!(
            op["display"]["details"].as_array().unwrap()[..4],
            [
                detail("From", "group@example.org"),
                detail("Gmail account", "me@example.org"),
                detail(
                    "Sender check",
                    "Gmail may send from your own address if this one is not set up under Send mail as."
                ),
                detail("To", "to@example.org")
            ]
        );
        let mime = URL_SAFE_NO_PAD
            .decode(op["payload"]["raw"].as_str().unwrap())
            .unwrap();
        assert!(mime.starts_with(b"From: group@example.org\r\nTo: to@example.org\r\nSubject: "));
        for changed in [json!("other@example.org"), Value::Null] {
            let mut edited = request.value().clone();
            edited["action"]["from"] = changed;
            assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
        }
    }
    #[test]
    fn a_formatted_reply_is_shown_and_sent() {
        let grant = json!({"app":"google-gmail-drafts","binding":"bound","email":"me@example.org"});
        let body = "Hi,\n\n- **One** [form](https://example.org/f)";
        let action = serde_json::from_value(json!({"action":"send_email","to":"to@example.org",
            "in_reply_to":"<CA+a=b@mail.example.org>","subject":"Re: Hello","body":body}))
        .unwrap();
        let request = Operation::propose(&grant, action).unwrap();
        let approved = Operation::resolve(&request.value().to_string(), "bound").unwrap();
        let op = approved.value();
        assert_eq!(
            op["display"]["details"].as_array().unwrap()[1..],
            [
                detail("To", "to@example.org"),
                detail("In reply to", "<CA+a=b@mail.example.org>"),
                detail(
                    "Formatting",
                    "Bold, lists and links in the body are sent as formatting."
                ),
                detail("Subject", "Re: Hello"),
                detail("Body", body),
            ]
        );
        let raw = op["payload"]["raw"].as_str().unwrap();
        let mime = String::from_utf8(URL_SAFE_NO_PAD.decode(raw).unwrap()).unwrap();
        assert!(mime.starts_with("To: to@example.org\r\nIn-Reply-To: <CA+a=b@mail.example.org>\r\nReferences: <CA+a=b@mail.example.org>\r\nSubject: "));
        let parts: Vec<_> = mime.split("--=_body").collect();
        assert_eq!(parts.len(), 4);
        assert_eq!(parts[3], "--\r\n");
        for (part, kind, text) in [
            (parts[1], "plain", body.to_owned()),
            (parts[2], "html", email_html::render(body).unwrap()),
        ] {
            let (head, content) = part
                .trim_matches(['\r', '\n'])
                .split_once("\r\n\r\n")
                .unwrap();
            assert!(head.starts_with(&format!("Content-Type: text/{kind}; charset=UTF-8")));
            let content = STANDARD.decode(content.replace("\r\n", "")).unwrap();
            assert_eq!(content, text.as_bytes());
        }
        for (key, changed) in [("in_reply_to", Value::Null), ("body", json!("Hi"))] {
            let mut edited = request.value().clone();
            edited["action"][key] = changed;
            assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
        }
    }
    #[test]
    fn sent_email_is_exactly_what_the_owner_sees() {
        let grant =
            json!({"app":"google-gmail-drafts","binding":"bound","email":"from@example.org"});
        let propose = |v: Value| {
            serde_json::from_value(v)
                .ok()
                .and_then(|action| Operation::propose(&grant, action))
        };
        let email = json!({"action":"send_email","to":"to@example.org","cc":["a@example.org","b@example.org"],
            "bcc":["hidden@example.org"],"subject":"Hello","body":"Hello 🌍 👩\u{200d}💻 ❤\u{fe0f} می\u{200c}خواهم\nsecond line"});
        for draft in [None, Some("draft-1")] {
            let mut input = email.clone();
            if let Some(id) = draft {
                input["draft_id"] = json!(id);
            }
            let request = propose(input.clone()).unwrap();
            let approved = Operation::resolve(&request.value().to_string(), "bound").unwrap();
            let op = approved.value();
            assert_eq!(op["method"], "POST");
            let raw = if draft.is_some() {
                assert!(
                    op["url"]
                        .as_str()
                        .unwrap()
                        .ends_with("/users/me/drafts/send")
                );
                assert_eq!(op["payload"]["id"], "draft-1");
                &op["payload"]["message"]["raw"]
            } else {
                assert!(
                    op["url"]
                        .as_str()
                        .unwrap()
                        .ends_with("/users/me/messages/send")
                );
                &op["payload"]["raw"]
            };
            let mime = URL_SAFE_NO_PAD.decode(raw.as_str().unwrap()).unwrap();
            let mime = String::from_utf8(mime).unwrap();
            let (head, body) = mime.split_once("\r\n\r\n").unwrap();
            assert!(head.starts_with(
                "To: to@example.org\r\nCc: a@example.org,\r\n b@example.org\r\nBcc: hidden@example.org\r\nSubject: "
            ));
            assert_eq!(
                STANDARD.decode(body.replace("\r\n", "")).unwrap(),
                input["body"].as_str().unwrap().as_bytes()
            );
            let shown = op["display"]["details"].as_array().unwrap();
            let value = |label: &str| {
                let row = shown.iter().find(|row| row["label"] == label);
                row.map(|row| row["value"].clone())
            };
            assert_eq!(op["display"]["action"], "Send email");
            assert_eq!(op["display"]["effect"], "write");
            assert_eq!(value("Account"), Some(json!("from@example.org")));
            assert_eq!(value("From"), None);
            assert_eq!(value("Cc"), Some(json!("a@example.org, b@example.org")));
            assert_eq!(value("Bcc"), Some(json!("hidden@example.org")));
            assert_eq!(value("Body"), Some(input["body"].clone()));
            assert_eq!(value("Draft ID"), draft.map(|id| json!(id)));
            for (key, changed) in [
                ("to", json!("other@example.org")),
                ("cc", json!([])),
                ("bcc", json!(["other@example.org"])),
                ("draft_id", json!("draft-2")),
                ("subject", json!("Other")),
                ("body", json!("Other")),
            ] {
                let mut edited = request.value().clone();
                edited["action"][key] = changed;
                assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
            }
        }
        for (key, value) in [
            ("to", json!("to@example.org, other@example.org")),
            ("cc", json!(["a@example.org\r\nBcc: x@example.org"])),
            ("bcc", json!([""])),
            ("subject", json!("a\r\nBcc: x@example.org")),
            ("subject", json!("a\u{202e}b")),
            ("body", json!(" \n")),
            ("body", json!("a\u{202e}b")),
            ("draft_id", json!("../messages/send")),
            ("from", json!("group@example.org\r\nBcc: x@example.org")),
            ("from", json!("group@example.org, other@example.org")),
            ("in_reply_to", json!("a@mail.example.org")),
            ("in_reply_to", json!("<a@b>\r\nBcc: x@example.org")),
            ("in_reply_to", json!("<a@b> <c@d>")),
            ("in_reply_to", json!(format!("<{}@b>", "a".repeat(400)))),
        ] {
            let mut invalid = email.clone();
            invalid[key] = value;
            assert!(propose(invalid).is_none(), "{key}");
        }
        for hidden in [
            '\u{200b}',
            '\u{2060}',
            '\u{2064}',
            '\u{feff}',
            '\u{e0041}',
            '\u{e0100}',
            '\u{ad}',
            '\u{115f}',
            '\u{180e}',
            '\u{206a}',
            '\u{3164}',
            '\u{fe00}',
            '\u{fe0d}',
            '\u{ffa0}',
        ] {
            for key in ["subject", "body"] {
                let mut invalid = email.clone();
                invalid[key] = json!(format!("a{hidden}b"));
                assert!(propose(invalid).is_none(), "{key} {hidden:?}");
            }
        }
    }
    #[test]
    fn slack_send_is_a_single_confirmed_message_and_audience() {
        let grant = json!({"app":"slack","binding":"bound","team":"T1","member":"U1","history":true,"send":true});
        let post = json!({"action":"slack_send","channel":"C123","channel_name":"release-partners","external":true,
            "text":"Schedule <tomorrow> & confirm\n<!here>","thread_ts":"1234567890.111222"});
        let propose = |grant: &Value, v: Value| {
            serde_json::from_value(v)
                .ok()
                .and_then(|action| Operation::propose(grant, action))
        };
        // A name and a text are enough for one card.
        let plain = json!({"action":"slack_send","channel_name":"general","text":"Hello <b>\nAda"});
        let request = propose(&grant, plain.clone()).unwrap();
        let approved = Operation::resolve(&request.value().to_string(), "bound").unwrap();
        assert_eq!(
            approved.value()["display"]["details"],
            json!([
                detail("Channel", "#general"),
                detail("Message", "Hello <b>\nAda")
            ])
        );
        assert!(approved.value()["payload"].get("channel").is_none());
        assert_eq!(approved.value()["external"], false);
        let mut unknown_channel = plain;
        unknown_channel["thread_ts"] = json!("1234567890.111222");
        assert!(propose(&grant, unknown_channel).is_none());
        let mut legacy = post.clone();
        legacy["channel"] = json!("G123");
        assert!(propose(&grant, legacy).is_some());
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
        assert_eq!(
            display["details"],
            json!([
                detail("Channel", "#release-partners"),
                detail("Audience", "Includes people outside your company"),
                detail("Reply", "In a thread"),
                detail("Message", post["text"].as_str().unwrap()),
            ])
        );
        // The card leaves these out, but the approved operation still holds them.
        for part in ["C123", "1234567890.111222", "U1", "T1"] {
            assert!(!display.to_string().contains(part));
            assert!(raw.contains(part));
        }
        // The payload hash covers the whole operation, so another channel is another approval.
        let mut elsewhere = post.clone();
        elsewhere["channel"] = json!("C9");
        let elsewhere = propose(&grant, elsewhere).unwrap();
        assert_eq!(elsewhere.value()["display"], request.value()["display"]);
        assert_ne!(elsewhere.value(), request.value());
        for (key, value) in [
            ("channel_name", json!("other")),
            ("external", json!(false)),
            ("thread_ts", Value::Null),
            ("text", json!("different")),
        ] {
            let mut edited = request.value().clone();
            edited["action"][key] = value;
            assert!(Operation::resolve(&edited.to_string(), "bound").is_none());
        }
        for (key, value) in [
            ("channel", json!("D1")),
            ("channel", json!("U1")),
            ("channel", json!("C1&other")),
            ("channel_name", json!("")),
            ("channel_name", json!("release\u{200b}")),
            ("external", Value::Null),
            ("private", json!(true)),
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
    fn a_slack_read_names_a_channel_a_question_and_hours() {
        let grant =
            json!({"app":"slack","binding":"bound","history":true,"team":"T1","member":"U1"});
        let propose = |grant: &Value, v: Value| {
            serde_json::from_value(v)
                .ok()
                .and_then(|action| Operation::propose(grant, action))
        };
        let read =
            json!({"action":"slack_history","channel_name":"partner-x","question":"What is new?"});
        let proposal = propose(&grant, read.clone()).unwrap();
        let resolved = Operation::resolve(&proposal.value().to_string(), "bound").unwrap();
        assert_eq!(resolved.action.plan(Chat::Personal), Plan::ReadPass);
        assert_eq!(resolved.value()["channel_name"], "partner-x");
        assert_eq!(resolved.value()["hours"], 24);
        assert!(Operation::resolve(&proposal.value().to_string(), "other").is_none());
        // The saved choice keeps the request, and nothing can run from it.
        let choice = proposal.private_choice("2030-01-01T00:00:00Z").unwrap();
        assert_eq!(
            choice.value(),
            &json!({"grant":{"app":"slack"},"choice":{"channel_name":"partner-x","hours":24,
                "question":"What is new?","created_at":"2030-01-01T00:00:00Z"}})
        );
        assert!(Operation::resolve(&choice.value().to_string(), "bound").is_none());
        let mut older = read.clone();
        older["before"] = json!("1767200000.000100");
        let older = propose(&grant, older).unwrap().value().to_string();
        let older = Operation::resolve(&older, "bound").unwrap();
        assert_eq!(older.value()["before"], "1767200000.000100");
        let mut disconnected = grant.clone();
        disconnected["history"] = json!(false);
        assert!(propose(&disconnected, read.clone()).is_none());
        for (key, value) in [
            ("channel_name", json!("#partner-x")),
            ("channel_name", json!("partner\u{200b}-x")),
            ("channel_name", json!("")),
            ("hours", json!(0)),
            ("hours", json!(-1)),
            ("question", json!(" ")),
            ("question", json!("unsafe\u{202e}")),
            ("question", Value::Null),
            ("cursor", json!("next")),
            ("before", json!("1&inclusive=true")),
            ("latest", json!("123.456")),
            ("channel", json!("C1")),
        ] {
            let mut wrong = read.clone();
            wrong[key] = value;
            assert!(propose(&grant, wrong).is_none(), "{key}");
        }
        let send = json!({"action":"slack_send","channel_name":"partner-x","text":"Hello"});
        let mut sender = grant;
        sender["send"] = json!(true);
        let send = propose(&sender, send).unwrap();
        assert!(send.private_choice("2030-01-01T00:00:00Z").is_none());
        let send = Operation::resolve(&send.value().to_string(), "bound").unwrap();
        assert_eq!(
            send.action.plan(Chat::Personal),
            Plan::Approve(RequiredDecision::Send)
        );
    }

    #[test]
    fn account_policy_covers_every_surface_before_and_after_reconstruction() {
        use Plan::{Approve, ContinuePrivately, ReadPass, Unavailable};
        let allow = Approve(RequiredDecision::Allow);
        let send = Approve(RequiredDecision::Send);
        let gmail = json!({"app":"google-gmail-drafts","binding":"bound","email":"me@example.org"});
        let slack = json!({"app":"slack","binding":"bound","team":"T1","member":"U1","history":true,"send":true});
        let email = json!({"draft_id":"d1","to":"to@example.org","subject":"Hello","body":"Hello"});
        for (action, grant, fields, plans) in [
            (
                "read_draft",
                &gmail,
                json!({"draft_id":"d1"}),
                [allow, ContinuePrivately, Unavailable],
            ),
            (
                "create_draft",
                &gmail,
                json!({"to":"to@example.org","subject":"Hello","body":"Hello"}),
                [allow, allow, allow],
            ),
            (
                "replace_draft",
                &gmail,
                email.clone(),
                [allow, allow, allow],
            ),
            ("send_email", &gmail, email, [send, send, send]),
            (
                "slack_send",
                &slack,
                json!({"channel_name":"release","text":"Hello"}),
                [send, send, send],
            ),
            (
                "slack_history",
                &slack,
                json!({"channel_name":"release","question":"What is new?"}),
                [ReadPass, ContinuePrivately, Unavailable],
            ),
        ] {
            let mut input = fields;
            input["action"] = json!(action);
            let parsed: Action = serde_json::from_value(input).unwrap();
            let request = Operation::propose(grant, parsed.clone()).unwrap();
            let approved = Operation::resolve(&request.value().to_string(), "bound").unwrap();
            for (thread, expected) in [
                ("api:client:p:one", plans[0]),
                ("api:client:s:two", plans[1]),
                ("slack:T1:C1:1.1", plans[2]),
                ("slack:T1:D1:1.1", plans[2]),
                ("api:client:case:one", plans[2]),
                ("wf:daily", plans[2]),
                ("unknown", plans[2]),
            ] {
                let chat = Chat::from_thread(thread);
                assert_eq!(parsed.plan(chat), expected, "{action} in {thread}");
                assert_eq!(approved.action.plan(chat), expected, "{action} in {thread}");
            }
        }
    }

    #[test]
    fn a_receipt_says_only_what_a_write_did() {
        let same = |result: Value| (result.clone(), Some(result));
        let refused = |reason: &str| json!({"sent":false,"reason":reason});
        let hidden = Some(refused("channel_unavailable"));
        for (mut result, expected) in [
            same(json!({"draft_id":"r-1"})),
            same(json!({"sent":true,"message_id":"18c5e0"})),
            same(json!({"sent":true,"ts":"123.456"})),
            same(refused("external")),
            same(refused("too_long")),
            same(refused("unavailable")),
            (refused("not_found"), hidden.clone()),
            (refused("not_allowed"), hidden.clone()),
            (refused("ambiguous"), hidden),
            (refused("private text"), Some(refused("unavailable"))),
            // Text in place of an ID, and results of no known write.
            (json!({"draft_id":"private text"}), None),
            (json!({"sent":true,"message_id":"private text"}), None),
            (json!({"sent":true,"ts":"private text"}), None),
            (json!({"sent":true}), None),
            (json!({"sent":false}), None),
            (json!({"read":true}), None),
        ] {
            for key in ["headers", "plain_text", "channel", "messages", "error"] {
                result[key] = json!("private text");
            }
            assert_eq!(receipt(&result), expected, "{result}");
            // The executor and then Brain apply it to the same result.
            assert_eq!(expected.as_ref().and_then(receipt), expected);
        }
        assert_eq!(receipt(&json!("private text")), None);
    }

    #[test]
    fn rejects_extra_authority() {
        for input in [
            json!({"action":"send"}),
            json!({"action":"slack_channels"}),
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
                Action::ReadDraft {
                    draft_id: "d1".into()
                }
            )
            .is_none()
        );
    }

    #[test]
    fn action_required_decision_is_explicit() {
        for (raw, expected) in [
            (
                json!({"action":"read_draft","draft_id":"id"}),
                Some(RequiredDecision::Allow),
            ),
            (
                json!({"action":"create_draft","to":"a","subject":"s","body":"b"}),
                Some(RequiredDecision::Allow),
            ),
            (
                json!({"action":"replace_draft","draft_id":"id","to":"a","subject":"s","body":"b"}),
                Some(RequiredDecision::Allow),
            ),
            (
                json!({"action":"send_email","to":"a","subject":"s","body":"b"}),
                Some(RequiredDecision::Send),
            ),
            (
                json!({"action":"slack_send","channel_name":"room","text":"body"}),
                Some(RequiredDecision::Send),
            ),
            (
                json!({"action":"slack_history","channel_name":"room","question":"what?"}),
                None,
            ),
        ] {
            let action: Action = serde_json::from_value(raw).unwrap();
            assert_eq!(action.plan(Chat::Personal).decision(), expected);
        }
        assert_eq!(json!(RequiredDecision::Allow), "allow");
        assert_eq!(json!(RequiredDecision::Send), "send");
        assert_eq!(
            serde_json::from_value::<RequiredDecision>(json!("allow")).unwrap(),
            RequiredDecision::Allow
        );
        assert_eq!(
            serde_json::from_value::<RequiredDecision>(json!("send")).unwrap(),
            RequiredDecision::Send
        );
        assert!(serde_json::from_value::<RequiredDecision>(json!("decline")).is_err());
    }
}
