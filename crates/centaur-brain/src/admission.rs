//! Who may reach a turn that is already running, with a message or an answer.
//! The rule is the same for every chat: api-rs says who is a teammate there,
//! and nothing here looks at the kind of chat.

use centaur_codemode_protocol::token::{ToolPolicy, TurnClaims};
use centaur_session_core::TurnCaller;
use nanocode::{
    durability::{SqlAccess, SqlStatement},
    session_host::{TurnRecord, TurnState},
};
use serde_json::{Map, Value, json};

use crate::{
    codemode::{Running, used_personal_access},
    user_input::{RefreshedTokens, decode_jwt_claims},
    worker::ThreadLog,
};

pub(crate) const REFUSED: &str = "account turns require a separate input";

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
    /// The turn is already theirs, or acts for nobody.
    Join,
    /// A teammate joins a turn that acts for someone else, or that can read its
    /// owner's Slack. The turn must first give up that person's access.
    GiveUpAccessThenJoin,
}

/// Whether `sender` may reach `running`. `None` refuses, as does anything unknown.
pub(crate) async fn admit(
    log: &ThreadLog,
    running: &Running,
    sender: Sender<'_>,
) -> Option<Admission> {
    let (own, teammate, answers) = match sender {
        Sender::Answer { asked, teammate } => (asked, teammate, true),
        Sender::Message {
            requester,
            caller,
            approver,
            teammate,
        } => (
            same_person(running, requester, caller, approver, teammate),
            teammate,
            false,
        ),
    };
    if own {
        return Some(Admission::Join);
    }
    if !teammate || running.bot_token.is_some() {
        return None;
    }
    let claims = decode_jwt_claims(&running.token.as_ref()?.token).ok()?;
    // Whoever approved a call answers for it, so only they may answer for the turn.
    if answers && approved_account_call(log, &claims.thread_key, &running.request_id).await {
        return None;
    }
    if claims.requester.is_none() {
        let pass = running
            .account_approver
            .as_ref()
            .is_some_and(|approver| !approver["read_pass"].is_null());
        return room_only(&claims).then_some(if pass {
            Admission::GiveUpAccessThenJoin
        } else {
            Admission::Join
        });
    }
    let personal = used_personal_access(log, &running.request_id).await;
    (claims.fallback_principal.is_none() && !personal).then_some(Admission::GiveUpAccessThenJoin)
}

fn same_person(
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

/// Whether a token reaches only what belongs to the room. A personal chat's
/// token lists every host.
fn room_only(claims: &TurnClaims) -> bool {
    claims.requester.is_none()
        && claims.fallback_principal.is_none()
        && claims
            .private_hosts
            .as_ref()
            .is_some_and(|hosts| !hosts.iter().any(|host| host.trim() == "*"))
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

/// Whether `new` allows nothing that `ceiling` does not.
pub(crate) fn within_policy(new: &ToolPolicy, ceiling: &ToolPolicy) -> bool {
    match (&new.allowlist, &ceiling.allowlist) {
        (Some(names), _) => names
            .iter()
            .all(|name| !new.allows(name) || ceiling.allows(name)),
        (None, Some(_)) => false,
        (None, None) => ceiling
            .blocklist
            .iter()
            .flatten()
            .all(|name| !new.allows(name)),
    }
}

/// The token fields of a running turn that `fresh` may replace: those the turn
/// already has, for the same identity, with no tool it could not already call.
/// With `give_up_access`, its tool token becomes one that names nobody, and it
/// loses its read pass. `clear_speaker` clears `speaker` in the same write
/// without ever restoring one that is already gone.
pub(crate) fn renewed_tokens(
    metadata: &Value,
    fresh: &RefreshedTokens,
    give_up_access: bool,
    clear_speaker: bool,
) -> Map<String, Value> {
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
    let person = old.requester.as_ref().filter(|_| !give_up_access);
    let Some((token, tool)) = [&fresh.tool_token, &fresh.room_tool_token]
        .into_iter()
        .flatten()
        .find(|(_, new)| new.requester.as_ref() == person && same_turn(&old, new))
    else {
        return renewed;
    };
    let mut token = json!(token);
    if give_up_access {
        if !room_only(tool) || !within_policy(&tool.tools, &old.tools) {
            return renewed;
        }
        // Writing merges, so fields that must go are named.
        token["requester"] = Value::Null;
        renewed.insert("tool_token".into(), token.clone());
        if clear_speaker {
            renewed.insert("speaker".into(), Value::Null);
        }
        let mut approver = metadata["account_approver"].clone();
        if !approver["read_pass"].is_null() {
            approver["read_pass"] = Value::Null;
            renewed.insert("account_approver".into(), approver);
        }
    }
    let bot = fresh.bot_tool_token.as_ref();
    let hands = fresh.hands_token.as_ref();
    let tokens = [
        Some(("tool_token", token, tool)),
        bot.map(|(token, claims)| ("bot_tool_token", json!(token), claims)),
        hands.map(|(token, claims)| ("hands_token", json!(token), claims)),
    ];
    for (key, token, new) in tokens.into_iter().flatten() {
        if held(key).is_some_and(|old| {
            same_turn(&old, new) && new.exp > old.exp && within_policy(&new.tools, &old.tools)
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
    give_up_access: bool,
    clear_speaker: bool,
) -> Result<bool, String> {
    let Some(turn) = running_turn(log, execution).await? else {
        return Ok(false);
    };
    let metadata = serde_json::from_str(turn.metadata.get()).map_err(|e| e.to_string())?;
    let renewed = renewed_tokens(&metadata, fresh, give_up_access, clear_speaker);
    if renewed.is_empty() {
        return Ok(false);
    }
    write_tokens(log, execution, &metadata, renewed).await
}

/// Merge `fields` into a running turn's metadata. When `held_token` is given,
/// the update runs only while `tool_token.token` still matches it, so a
/// person's access never comes back once the turn gave it up.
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
/// `read` did. So a person's access never comes back once the turn gave it up.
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
    use nanocode::{
        backend::Prompt,
        session_host::{LogEntry, Submission},
    };
    use serde_json::value::to_raw_value;

    const NAMED: TokenChange = |grant, hosts| {
        grant.requester = Some("prn_ada".into());
        *hosts = Some(vec!["gmail.googleapis.com".into()]);
    };
    const ROOM: TokenChange = |_, _| {};

    async fn log_event(log: &ThreadLog, turn: &str, event: Value) {
        let event = to_raw_value(&event).unwrap();
        let request_id = Some(turn.to_owned());
        log.append(&[LogEntry { request_id, event }]).await.unwrap();
    }

    fn result(metadata: Value) -> Value {
        json!({"type": "tool.result", "payload":
            {"tool": "centaur_execute", "result": {"success": true, "metadata": metadata}}})
    }

    fn root(event: Value) -> Value {
        json!({"source": "agent", "event": event})
    }

    fn subagent(event: Value) -> Value {
        json!({"source": "subagent", "update": {"type": "event", "event": event}})
    }

    fn fresh(token: &Value) -> RefreshedTokens {
        let token: TurnToken = serde_json::from_value(token.clone()).unwrap();
        let claims = decode_jwt_claims(&token.token).unwrap();
        let mut fresh = RefreshedTokens::default();
        if claims.requester.is_some() {
            fresh.tool_token = Some((token, claims));
        } else {
            fresh.room_tool_token = Some((token, claims));
        }
        fresh
    }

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

    /// One table for every chat, so that Slack and Magnify cannot drift apart.
    #[test]
    fn a_teammate_reaches_a_turn_by_the_same_rule_in_every_chat() {
        let join = Some(Admission::Join);
        let gives_up = Some(Admission::GiveUpAccessThenJoin);
        let shared = json!({"trace_scope": "private", "personal_access": false});
        let personal = json!({"trace_scope": "private", "personal_access": true});
        let started = json!({"type": "tool.call", "payload": {"tool": "centaur_execute"}});
        // What happened in the turn, then who may reach it: while it acts for
        // Ada, and while it acts for nobody.
        type Both = (Option<Admission>, Option<Admission>);
        type Case<'a> = (&'a str, Vec<Value>, Option<&'a str>, Both, Both);
        let table: Vec<Case> = vec![
            (
                "nothing yet",
                vec![],
                None,
                (gives_up, gives_up),
                (join, join),
            ),
            (
                "a call runs",
                vec![root(started)],
                None,
                (gives_up, gives_up),
                (join, join),
            ),
            // Like shared Drive, which only the trace treats as private.
            (
                "shared calls",
                vec![root(result(shared.clone())), subagent(result(shared))],
                None,
                (gives_up, gives_up),
                (join, join),
            ),
            (
                "a personal call",
                vec![root(result(personal.clone()))],
                None,
                (None, None),
                (join, join),
            ),
            (
                "a subagent's personal call",
                vec![subagent(result(personal))],
                None,
                (None, None),
                (join, join),
            ),
            (
                "a call that does not say",
                vec![root(result(json!({"trace_scope": "shared"})))],
                None,
                (None, None),
                (join, join),
            ),
            (
                "a call without metadata",
                vec![root(result(Value::Null))],
                None,
                (None, None),
                (join, join),
            ),
            (
                "an approval waits",
                vec![],
                Some("pending"),
                (gives_up, gives_up),
                (join, join),
            ),
            (
                "an approval declined",
                vec![],
                Some("declined"),
                (gives_up, gives_up),
                (join, join),
            ),
            // Only the answer waits for whoever approved.
            (
                "an approved call",
                vec![],
                Some("allowed"),
                (gives_up, None),
                (join, None),
            ),
        ];
        run_on_executor(async {
            for chat in [
                "slack:T1:C1:1.1",
                "slack:T1:G1:1.1",
                "slack:C1:1.1",
                "api:acl_a:s:room",
            ] {
                for (what, events, approval, for_ada, for_nobody) in &table {
                    for (token, expected) in [(NAMED, for_ada), (ROOM, for_nobody)] {
                        let turn = json!({"tool_token": turn_token(chat, token)});
                        let (_dir, log, _questions) = setup_turn(turn).await;
                        let rows: Vec<_> = approval.iter().map(|status| ("exe", *status)).collect();
                        approvals(&log, chat, &rows).await;
                        for event in events {
                            log_event(&log, "a-subagent-has-its-own-id", event.clone()).await;
                        }
                        assert_eq!(ben(&log, true).await, *expected, "{chat}: {what}");
                        // An outsider, or an api-rs that does not say.
                        assert_eq!(ben(&log, false).await, (None, None), "{chat}: {what}");
                        // Whoever was asked can always answer.
                        let asked = Sender::Answer {
                            asked: true,
                            teammate: false,
                        };
                        assert_eq!(admit(&log, &running(&log).await, asked).await, join);
                    }
                }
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
            let closed: [TokenChange; 4] = [
                |_, hosts| *hosts = None,
                // What a personal chat's own token lists.
                |_, hosts| *hosts = Some(vec!["*".into()]),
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
            assert_eq!(ben(&log, true).await, (Some(Admission::Join), None));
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
                    joins.then_some(Admission::Join),
                    "{turn} {sender} {approver}"
                );
            }
        });
    }

    #[test]
    fn only_calls_since_the_turn_started_count() {
        run_on_executor(async {
            let key = "slack:T1:C1:1.1";
            let turn = json!({"tool_token": turn_token(key, NAMED)});
            let (_dir, log, _questions) = setup_turn(turn).await;
            let personal = || {
                root(result(
                    json!({"trace_scope": "private", "personal_access": true}),
                ))
            };
            log_event(&log, "exe", personal()).await;
            // The next turn waits in line while the first one makes another call.
            let next = Submission {
                request_id: "next".into(),
                prompt: Prompt::new("next"),
                hand: None,
                metadata: to_raw_value(&json!({})).unwrap(),
            };
            log.submit(&next).await.unwrap();
            assert!(
                used_personal_access(&log, "next").await,
                "it has not started"
            );
            log_event(&log, "exe", personal()).await;
            log.finish("exe", TurnState::Completed, &Map::new())
                .await
                .unwrap();
            log.start("next").await.unwrap().unwrap();
            // Only the trace remembers the first turn, as in a cell that calls the hand.
            let hand = json!({"trace_scope": "private", "personal_access": false});
            log_event(&log, "next", root(result(hand))).await;
            assert!(!used_personal_access(&log, "next").await);
            assert!(log.has_private_call().await);
            log_event(&log, "next", personal()).await;
            assert!(used_personal_access(&log, "next").await);
            assert!(used_personal_access(&log, "missing").await);
        });
    }

    #[test]
    fn access_that_a_turn_gave_up_never_comes_back() {
        run_on_executor(async {
            let key = "slack:T1:C1:1.1";
            let mut named = turn_token(key, NAMED);
            let room = turn_token(key, ROOM);
            let approver = json!({"principal": "prn_ada"});
            let turn = json!({"tool_token": named, "account_approver": approver});
            let (_dir, log, _questions) = setup_turn(turn).await;
            let read = async || -> Value {
                let turn = running_turn(&log, "exe").await.unwrap().unwrap();
                serde_json::from_str(turn.metadata.get()).unwrap()
            };
            let before = read().await;

            // Nothing but this turn's own room token is good enough.
            let wrong: [TokenChange; 6] = [
                NAMED,
                |_, hosts| *hosts = None,
                |_, hosts| *hosts = Some(vec!["*".into()]),
                |grant, _| grant.execution_id = "other".into(),
                |grant, _| grant.principal = "prn_other".into(),
                |grant, _| grant.thread_key = "slack:T1:C1:2.2".into(),
            ];
            for change in wrong {
                let token = fresh(&turn_token(key, change));
                assert_eq!(renew(&log, "exe", &token, true, true).await, Ok(false));
            }
            // A renewal never gives up access by itself.
            assert_eq!(
                renew(&log, "exe", &fresh(&room), false, false).await,
                Ok(false)
            );
            assert_eq!(
                running(&log).await.token.unwrap().requester.as_deref(),
                Some("prn_ada")
            );

            // Ada's renewal wins first. A write that read the older token loses.
            let later = |token: &Value, by: i64| {
                let mut fresh = fresh(token);
                for (_, claims) in [&mut fresh.tool_token, &mut fresh.room_tool_token]
                    .into_iter()
                    .flatten()
                {
                    claims.exp += by;
                }
                fresh
            };
            named["token"] = json!(
                turn_token(key, |grant, _| {
                    NAMED(grant, &mut None);
                    grant.tools = ToolPolicy::from_allowlist(vec!["slack".into()]);
                })["token"]
            );
            assert_eq!(
                renew(&log, "exe", &later(&named, 60), false, false).await,
                Ok(true)
            );
            let give_up = renewed_tokens(&before, &fresh(&room), true, true);
            assert_eq!(give_up["tool_token"]["requester"], Value::Null);
            assert_eq!(write_tokens(&log, "exe", &before, give_up).await, Ok(false));
            assert_eq!(
                running(&log).await.token.unwrap().requester.as_deref(),
                Some("prn_ada")
            );

            // Ben's message wins first. Ada's renewal, read before it, loses.
            let slack_only = turn_token(key, |grant, _| {
                grant.tools = ToolPolicy::from_allowlist(vec!["slack".into()]);
            });
            let read_before = read().await;
            assert_eq!(
                renew(&log, "exe", &fresh(&slack_only), true, true).await,
                Ok(true)
            );
            let renewal = renewed_tokens(&read_before, &later(&named, 120), false, false);
            assert!(!renewal.is_empty());
            assert_eq!(
                write_tokens(&log, "exe", &read_before, renewal).await,
                Ok(false)
            );
            assert_eq!(
                renew(&log, "exe", &later(&named, 120), false, false).await,
                Ok(false)
            );

            // From here on, everyone's room token renews the turn, Ada's included.
            let mut hers = later(&named, 120);
            hers.room_tool_token = later(&slack_only, 60).room_tool_token;
            assert_eq!(renew(&log, "exe", &hers, false, false).await, Ok(true));
            let after = running(&log).await;
            let claims = decode_jwt_claims(&after.token.unwrap().token).unwrap();
            assert!(room_only(&claims) && claims.private_hosts == Some(vec![]));
            assert_eq!(ben(&log, true).await.0, Some(Admission::Join));
            // Only Ada can still approve a call to her own account.
            assert_eq!(after.account_approver, Some(approver));
            let stored = read().await;
            assert!(stored["tool_token"]["requester"].is_null());

            // An ending turn takes nothing.
            log.finish("exe", TurnState::Completed, &Map::new())
                .await
                .unwrap();
            assert_eq!(
                renew(&log, "exe", &later(&slack_only, 600), false, false).await,
                Ok(false)
            );
        });
    }
}
