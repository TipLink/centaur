//! Who may reach a turn that is already running, with a message or an answer.
//! The API authenticates the speaker. A teammate can only join a room turn.
//! Admission never changes a credential or infers authority from tool history.

use centaur_codemode_protocol::token::TurnClaims;
use centaur_session_core::{ThreadKey, TurnCaller};
use nanocode::{
    durability::{SqlAccess, SqlStatement},
    session_host::{TurnRecord, TurnState},
};
use serde_json::{Map, Value, json};

use crate::{
    codemode::Running,
    user_input::{RefreshedTokens, decode_jwt_claims},
    worker::ThreadLog,
};

pub(crate) enum Sender<'a> {
    Message {
        requester: Option<&'a str>,
        caller: Option<&'a TurnCaller>,
        approver: Option<&'a Value>,
        teammate: bool,
    },
    Answer {
        /// Whether this is the person who was asked.
        asked: bool,
        teammate: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    Continue,
    JoinRoom,
}

/// Existing authority can continue. Anyone else needs authenticated membership
/// and a shared turn whose grants belong only to the room. Once an account action
/// has been approved, its follow-up questions stay with the original respondent.
pub(crate) async fn admit(
    log: &ThreadLog,
    running: &Running,
    sender: Sender<'_>,
) -> Option<Admission> {
    let answer = matches!(&sender, Sender::Answer { .. });
    let (continuing, teammate) = match sender {
        Sender::Answer { asked, teammate } => (asked, teammate),
        Sender::Message {
            requester,
            caller,
            approver,
            teammate,
        } => (
            continues_authority(running, requester, caller, approver, teammate),
            teammate,
        ),
    };
    if continuing {
        return Some(Admission::Continue);
    }
    if !teammate {
        return None;
    }
    let room = room_authority(running)?;
    if answer && approved_account_call(log, &room, &running.request_id).await {
        return None;
    }
    Some(Admission::JoinRoom)
}

/// No alternate token, personal read pass, requester or private primary account.
fn room_authority(running: &Running) -> Option<String> {
    if running.bot_token.is_some()
        || running
            .account_approver
            .as_ref()
            .is_some_and(|a| !a["read_pass"].is_null())
    {
        return None;
    }
    let claims = decode_jwt_claims(&running.token.as_ref()?.token).ok()?;
    (ThreadKey::parse(&claims.thread_key).is_ok_and(|key| key.is_shared_room())
        && room_grant(&claims))
    .then_some(claims.thread_key)
}

fn continues_authority(
    running: &Running,
    requester: Option<&str>,
    caller: Option<&TurnCaller>,
    approver: Option<&Value>,
    teammate: bool,
) -> bool {
    let holder = running.token.as_ref().and_then(|t| t.requester.as_deref());
    if holder.is_some() {
        return holder == requester;
    }
    if caller.is_none() || caller != running.caller.as_ref() {
        return false;
    }
    match caller {
        Some(TurnCaller::Slack { .. }) => true,
        // An API client names only an app. A turn with an approver takes only that
        // person. One without has no account to use, so where there are no teammates
        // the client's word is enough.
        _ => {
            let owner = running.account_approver.as_ref().map(|a| &a["principal"]);
            let approver = approver.map(|a| &a["principal"]);
            let malformed = [owner, approver]
                .into_iter()
                .flatten()
                .any(|id| !id.is_string());
            requester.is_none() && !malformed && (owner == approver || owner.is_none() && !teammate)
        }
    }
}

/// The runtime verifies the room's primary principal before signing. Trace
/// redaction is separate: even a room-owned database can mark every host private.
pub(crate) fn room_grant(claims: &TurnClaims) -> bool {
    claims.requester.is_none() && claims.fallback_principal.is_none()
}

/// An approval is committed before its call can run. Unreadable counts as approved.
async fn approved_account_call(log: &ThreadLog, thread: &str, execution: &str) -> bool {
    let approved = SqlStatement {
        sql: log.host().dialect().pick(&[
            "SELECT approval_id FROM account_call_approvals \
             WHERE thread_key = ?1 AND execution_id = ?2 AND status = 'allowed' LIMIT 1",
            "SELECT approval_id FROM account_call_approvals \
             WHERE thread_key = $1::text AND execution_id = $2::text AND status = 'allowed' LIMIT 1",
        ]),
        params: vec![thread, execution],
    };
    !log.host()
        .run(SqlAccess::Read, "read approved account calls", &[approved])
        .await
        .is_ok_and(|rows| rows.first().is_some_and(Vec::is_empty))
}

/// Whether two tokens act for the same principals, at the same cutoff. The
/// person may differ.
pub(crate) fn same_principals(a: &TurnClaims, b: &TurnClaims) -> bool {
    a.thread_key == b.thread_key
        && a.sub == b.sub
        && a.fallback_principal == b.fallback_principal
        && a.as_of == b.as_of
}

/// The token fields of a running turn that `fresh` may replace: those the turn
/// already has, for the same identity, with no tool it could not already call.
pub(crate) fn renewed_tokens(metadata: &Value, fresh: &RefreshedTokens) -> Map<String, Value> {
    let mut renewed = Map::new();
    let held = |key: &str| decode_jwt_claims(metadata[key]["token"].as_str()?).ok();
    let same_turn = |old: &TurnClaims, new: &TurnClaims| {
        old.execution_id == new.execution_id && same_principals(old, new)
    };
    // The bot and hands tokens name no requester, so the tool token vouches for
    // the whole set.
    let Some(old) = held("tool_token") else {
        return renewed;
    };
    let Some((token, tool)) = &fresh.tool_token else {
        return renewed;
    };
    if old.requester != tool.requester || !same_turn(&old, tool) {
        return renewed;
    }
    let bot = fresh.bot_tool_token.as_ref();
    let hands = fresh.hands_token.as_ref();
    let tokens = [
        Some(("tool_token", json!(token), tool)),
        bot.map(|(token, claims)| ("bot_tool_token", json!(token), claims)),
        hands.map(|(token, claims)| ("hands_token", json!(token), claims)),
    ];
    for (key, token, new) in tokens.into_iter().flatten() {
        if held(key).is_some_and(|old| {
            same_turn(&old, new)
                && old.requester == new.requester
                && new.exp > old.exp
                && new.tools.is_subset_of(&old.tools)
        }) {
            renewed.insert(key.into(), token);
        }
    }
    renewed
}

/// The running turn `execution` as stored. `SessionLog::turn` can return a copy
/// from before `write_tokens`.
pub(crate) async fn running_turn(
    log: &ThreadLog,
    execution: &str,
) -> Result<Option<TurnRecord>, String> {
    let pending = log.pending().await.map_err(|e| e.to_string())?;
    Ok(pending.into_iter().find(|turn| {
        turn.request_id == execution && turn.state == TurnState::Running && !turn.cancel_requested
    }))
}

/// Renew a running turn's tokens from `fresh`. Returns whether they changed.
pub(crate) async fn renew(
    log: &ThreadLog,
    execution: &str,
    fresh: &RefreshedTokens,
) -> Result<bool, String> {
    let Some(turn) = running_turn(log, execution).await? else {
        return Ok(false);
    };
    let metadata = serde_json::from_str(turn.metadata.get()).map_err(|e| e.to_string())?;
    let renewed = renewed_tokens(&metadata, fresh);
    if renewed.is_empty() {
        return Ok(false);
    }
    write_tokens(log, execution, &metadata, renewed).await
}

/// Merge `fields` into a running turn's metadata. When `held_token` is given,
/// the update runs only while `tool_token.token` still matches it, so a stale
/// renewal cannot overwrite a more recent grant.
pub(crate) async fn merge_running_metadata(
    log: &ThreadLog,
    execution: &str,
    fields: Value,
    held_token: Option<&str>,
) -> Result<bool, String> {
    let patch = fields.to_string();
    let update = match held_token {
        Some(held) => SqlStatement {
            sql: log.host().dialect().pick(&[
                "UPDATE log_turns SET metadata = json_patch(metadata, ?3) \
                 WHERE scope = ?1 AND request_id = ?2 AND status = 'running' AND cancel_requested = 0 \
                 AND COALESCE(json_extract(metadata, '$.tool_token.token'), '') = ?4 \
                 RETURNING request_id",
                "UPDATE log_turns SET metadata = (metadata::jsonb || $3::text::jsonb)::text \
                 WHERE scope = $1::text AND request_id = $2::text AND status = 'running' AND cancel_requested = 0 \
                 AND COALESCE(metadata::jsonb #>> '{tool_token,token}', '') = $4::text \
                 RETURNING request_id",
            ]),
            params: vec![log.scope(), execution, &patch, held],
        },
        None => SqlStatement {
            sql: log.host().dialect().pick(&[
                "UPDATE log_turns SET metadata = json_patch(metadata, ?3) \
                 WHERE scope = ?1 AND request_id = ?2 AND status = 'running' AND cancel_requested = 0 \
                 RETURNING request_id",
                "UPDATE log_turns SET metadata = (metadata::jsonb || $3::text::jsonb)::text \
                 WHERE scope = $1::text AND request_id = $2::text AND status = 'running' AND cancel_requested = 0 \
                 RETURNING request_id",
            ]),
            params: vec![log.scope(), execution, &patch],
        },
    };
    let rows = log
        .host()
        .run(SqlAccess::Write, "update running turn metadata", &[update])
        .await
        .map_err(|e| e.to_string())?;
    Ok(rows.first().is_some_and(|rows| !rows.is_empty()))
}

/// Write `tokens` over a running turn's own, unless its tool token changed after
/// `read` did.
/// The write merges, because the turn's other metadata can change meanwhile.
pub(crate) async fn write_tokens(
    log: &ThreadLog,
    execution: &str,
    read: &Value,
    tokens: Map<String, Value>,
) -> Result<bool, String> {
    let held = read["tool_token"]["token"].as_str().unwrap_or_default();
    merge_running_metadata(log, execution, Value::Object(tokens), Some(held)).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        codemode::{TurnToken, Turns as _},
        user_input::tests::{TokenChange, approvals, setup_turn, turn_token},
        worker::tests::run_on_executor,
    };
    const NAMED: TokenChange = |grant, hosts| {
        grant.requester = Some("prn_ada".into());
        *hosts = Some(vec!["gmail.googleapis.com".into()]);
    };
    const ROOM: TokenChange = |_, _| {};

    async fn running(log: &ThreadLog) -> Running {
        log.running().await.unwrap().unwrap()
    }

    /// What Ben may do, as `(message, answer)`, with the turn that `running` reads.
    async fn ben(log: &ThreadLog, teammate: bool) -> (Option<Admission>, Option<Admission>) {
        let running = running(log).await;
        let caller = TurnCaller::Slack {
            team: "T1".into(),
            user: "U2".into(),
        };
        let message = Sender::Message {
            requester: Some("prn_ben"),
            caller: Some(&caller),
            approver: None,
            teammate,
        };
        let answer = Sender::Answer {
            asked: false,
            teammate,
        };
        (
            admit(log, &running, message).await,
            admit(log, &running, answer).await,
        )
    }

    #[test]
    fn only_shared_authority_admits_a_teammate_on_either_client() {
        run_on_executor(async {
            use Admission::{Continue, JoinRoom};
            for chat in ["slack:T1:C1:1.1", "slack:T1:G1:1.1", "api:acl_a:s:room"] {
                for (access, pass, status, expected) in [
                    (
                        ROOM,
                        Value::Null,
                        "pending",
                        (Some(JoinRoom), Some(JoinRoom)),
                    ),
                    // Unknown trace visibility stays private in the executor.
                    // It never adds a personal credential to a room grant.
                    (
                        |_, hosts| *hosts = None,
                        Value::Null,
                        "pending",
                        (Some(JoinRoom), Some(JoinRoom)),
                    ),
                    (ROOM, Value::Null, "allowed", (Some(JoinRoom), None)),
                    (ROOM, json!({"channel": "C1"}), "pending", (None, None)),
                    (ROOM, json!(false), "pending", (None, None)),
                    (NAMED, Value::Null, "pending", (None, None)),
                ] {
                    let turn = json!({
                        "tool_token": turn_token(chat, access),
                        "account_approver": {"principal": "prn_ada", "read_pass": pass},
                    });
                    let (_dir, log, _questions) = setup_turn(turn).await;
                    approvals(&log, chat, &[("exe", status)]).await;
                    assert_eq!(ben(&log, true).await, expected, "{chat} {pass} {status}");
                    assert_eq!(ben(&log, false).await, (None, None));
                    let owner = Sender::Answer {
                        asked: true,
                        teammate: false,
                    };
                    assert_eq!(
                        admit(&log, &running(&log).await, owner).await,
                        Some(Continue)
                    );
                }
            }
            for private in ["slack:T1:D1:1.1", "api:acl_a:p:own", "api:acl_a:case:one"] {
                let turn = json!({"tool_token":turn_token(private, ROOM)});
                let (_dir, log, _questions) = setup_turn(turn).await;
                approvals(&log, private, &[]).await;
                assert_eq!(ben(&log, true).await, (None, None));
            }
        });
    }

    #[test]
    fn a_turn_whose_access_is_unknown_or_personal_stays_closed() {
        run_on_executor(async {
            let key = "slack:T1:C1:1.1";
            let mut turns = vec![
                json!({}),
                json!({"tool_token": {"token": "junk", "expires_at": 1}}),
                json!({"tool_token": turn_token(key, ROOM), "bot_tool_token": turn_token(key, ROOM)}),
            ];
            let closed: [TokenChange; 2] = [
                |grant, _| grant.fallback_principal = Some("prn_bot".into()),
                |grant, hosts| {
                    NAMED(grant, hosts);
                    grant.fallback_principal = Some("prn_bot".into());
                },
            ];
            turns.extend(closed.map(|change| json!({"tool_token": turn_token(key, change)})));
            for turn in turns {
                let (_dir, log, _questions) = setup_turn(turn.clone()).await;
                approvals(&log, key, &[]).await;
                assert_eq!(ben(&log, true).await, (None, None), "{turn}");
            }
            // Approvals that cannot be read close the answer, not the message.
            let turn = json!({"tool_token": turn_token(key, ROOM)});
            let (_dir, log, _questions) = setup_turn(turn).await;
            assert_eq!(ben(&log, true).await, (Some(Admission::JoinRoom), None));
        });
    }

    #[test]
    fn only_the_same_person_needs_no_teammates_word() {
        run_on_executor(async {
            let slack = |user: &str| json!({"Slack": {"team": "T1", "user": user}});
            let app = |id: &str| json!({"ApiClient": id});
            let ada = json!({"principal": "prn_ada"});
            let ben = json!({"principal": "prn_ben"});
            let malformed = json!({"principal": 7});
            let none = Value::Null;
            // The turn's token, caller and approver, then the sender's requester,
            // caller and approver.
            for (token, caller, owner, requester, sender, approver, joins) in [
                (
                    NAMED,
                    slack("U1"),
                    &none,
                    Some("prn_ada"),
                    slack("U1"),
                    &none,
                    true,
                ),
                (
                    NAMED,
                    slack("U1"),
                    &ada,
                    Some("prn_ada"),
                    slack("U1"),
                    &none,
                    true,
                ),
                (
                    NAMED,
                    slack("U1"),
                    &none,
                    Some("prn_ada"),
                    app("acl_a"),
                    &ada,
                    true,
                ),
                (
                    NAMED,
                    slack("U1"),
                    &none,
                    Some("prn_ben"),
                    slack("U1"),
                    &none,
                    false,
                ),
                (NAMED, slack("U1"), &none, None, slack("U1"), &none, false),
                // A 1:1 DM names nobody. Only the turn has an approver.
                (ROOM, slack("U1"), &ada, None, slack("U1"), &none, true),
                // Ada after a teammate joined, though her token still names her.
                (
                    ROOM,
                    slack("U1"),
                    &ada,
                    Some("prn_ada"),
                    slack("U1"),
                    &none,
                    true,
                ),
                // Two people from other companies.
                (ROOM, slack("U8"), &none, None, slack("U9"), &none, false),
                (ROOM, none.clone(), &none, None, none.clone(), &none, false),
                // An app does not tell its people apart, but their proof does.
                (ROOM, app("acl_a"), &none, None, app("acl_a"), &none, true),
                (ROOM, app("acl_a"), &ada, None, app("acl_a"), &ada, true),
                (ROOM, app("acl_a"), &ada, None, app("acl_a"), &ben, false),
                (ROOM, app("acl_a"), &ada, None, app("acl_a"), &none, false),
                // Without an approver there is no account to protect.
                (ROOM, app("acl_a"), &none, None, app("acl_a"), &ben, true),
                (
                    ROOM,
                    app("acl_a"),
                    &none,
                    None,
                    app("acl_a"),
                    &malformed,
                    false,
                ),
                (
                    ROOM,
                    app("acl_a"),
                    &none,
                    Some("prn_ada"),
                    app("acl_a"),
                    &none,
                    false,
                ),
                (ROOM, app("acl_a"), &none, None, app("acl_b"), &none, false),
            ] {
                let mut turn = json!({"tool_token": turn_token("k", token), "caller": caller});
                if !owner.is_null() {
                    turn["account_approver"] = owner.clone();
                }
                let (_dir, log, _questions) = setup_turn(turn.clone()).await;
                let from: Option<TurnCaller> = serde_json::from_value(sender.clone()).unwrap();
                let message = Sender::Message {
                    requester,
                    caller: from.as_ref(),
                    approver: (!approver.is_null()).then_some(approver),
                    teammate: false,
                };
                let admitted = admit(&log, &running(&log).await, message).await;
                assert_eq!(
                    admitted,
                    joins.then_some(Admission::Continue),
                    "{turn} {sender} {approver}"
                );
            }
        });
    }

    #[test]
    fn renewal_cannot_substitute_a_person_for_the_room_or_the_reverse() {
        let key = "slack:T1:C1:1.1";
        for (before, after) in [(ROOM, NAMED), (NAMED, ROOM)] {
            let metadata = json!({"tool_token":turn_token(key, before)});
            let token: TurnToken = serde_json::from_value(turn_token(key, after)).unwrap();
            let mut claims = decode_jwt_claims(&token.token).unwrap();
            claims.exp += 60;
            let fresh = RefreshedTokens {
                tool_token: Some((token, claims)),
                ..Default::default()
            };
            assert!(renewed_tokens(&metadata, &fresh).is_empty());
        }
    }
}
