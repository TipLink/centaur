//! Real session log and model protocol. The model and connector are loopback fixtures.
use super::*;
use crate::codemode::tests::{Seen, serve};
use centaur_codemode_protocol::ACCOUNT_CALL_PATH;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an empty ACCOUNT_CALL_TEST_DATABASE_URL on a disposable cluster"]
async fn shared_account_call_parks_and_resumes_only_once() {
    let admin = std::env::var("ACCOUNT_CALL_TEST_DATABASE_URL").unwrap();
    let mut url = url::Url::parse(&admin).unwrap();
    assert_eq!(url.host_str(), Some("127.0.0.1"));
    assert_eq!(url.path(), "/approvals_native");
    url.set_username("centaur_brain").unwrap();
    url.set_password(Some("cutover-test-pw")).unwrap();
    crate::migrate::run(&admin, Some(url.as_ref()))
        .await
        .unwrap();
    let seen = Seen::default();
    let executor = serve(
        vec![(ACCOUNT_CALL_PATH, 200, json!({"draft_id":"saved-draft"}))],
        &seen,
    )
    .await;
    let (model, bodies) = model_server(None).await;
    let brain = brain_with_storage(
        &model,
        &executor,
        None,
        None,
        worker::AllowedBackends::ALL,
        Some(url.to_string()),
    )
    .await;
    let binding = "a".repeat(64);
    for (allow, lost_delivery, sending, slack) in [
        (true, false, false, false),
        (false, false, false, false),
        (true, true, false, false),
        (true, false, true, false),
        (false, false, true, false),
        (true, true, true, false),
        (true, false, true, true),
        (false, false, true, true),
    ] {
        let prior = seen.lock().unwrap().len();
        // A case chat is the other room kind that binds the person who sent the turn.
        let thread = if slack {
            format!("slack:C1:{}", uuid::Uuid::new_v4().simple())
        } else if sending {
            format!("api:acl_test:case:{}:inq_1", uuid::Uuid::new_v4().simple())
        } else {
            format!("api:acl_test:s:{}", uuid::Uuid::new_v4())
        };
        let thread = thread.as_str();
        let root = format!("{}/v1/threads/{thread}", brain.url);
        let request = async |body: Value| {
            let reply = brain
                .client
                .post(format!("{root}/account-approvals"))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .json(&body)
                .send()
                .await
                .unwrap();
            (
                reply.status().as_u16(),
                reply.json::<Value>().await.unwrap(),
            )
        };
        // A shared session may be used by an old client, a pilot and an
        // ordinary room member in succession. The model's tool menu must follow.
        let plain = async |id: &str| {
            let (token, _) = brain.token(thread, now());
            let (status, response) = brain.submit_body(thread, json!({
                "request_id":id, "tool_token":token,
                "input_line":{"type":"user","client_user_message_id":id,"message":{"content":[{"type":"text","text":"decision withdrawn"}]}},
                "metadata":{"api_client_id":"acl_test"}
            })).await;
            assert_eq!(status, 200, "{response}");
            assert!(
                events(&brain, thread, id)
                    .await
                    .contains("The answer is 42.")
            );
            assert!(!offers_tool(
                bodies.lock().unwrap().last().unwrap(),
                crate::account_calls::NAME
            ));
        };
        plain("before").await;
        let owner = "prn_ada";
        // Only here does the token say that nothing in the turn is private.
        let shared = !slack && !sending;
        // A Slack channel's token names its speaker. A shared room's never does.
        let sign_for = |id: &str, requester: Option<&str>| {
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: requester.map(str::to_owned),
                thread_key: thread.into(),
                execution_id: id.into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            brain
                .signer
                .sign_with_private_hosts(&grant, shared.then(Vec::new), now())
                .unwrap()
        };
        let sign = |requester: Option<&str>| sign_for("exe_1", requester);
        let (token, claims) = sign(slack.then_some(owner));
        let valid = claims.exp;
        let mut metadata = json!({"account_approver":{"principal":owner,"expires_at":valid,
             "accounts":[{"app":"google-gmail-drafts","email":"ada@example.test","binding":binding}]}});
        if slack {
            metadata["slack_team_id"] = json!("T1");
            metadata["slack_user_id"] = json!("U1");
        } else {
            metadata["api_client_id"] = json!("acl_test");
        }
        if slack {
            let (status, response) = brain.submit_body(thread, json!({
                "request_id":"exe_toolless",
                "input_line":{"type":"user","client_user_message_id":"toolless","message":{"content":[{"type":"text","text":"decision withdrawn"}]}},
                "metadata":metadata
            })).await;
            assert_eq!(status, 200, "{response}");
            assert!(
                events(&brain, thread, "exe_toolless")
                    .await
                    .contains("The answer is 42.")
            );
        }
        // Someone else's turn can never ask this owner.
        let (status, _) = brain.submit_body(thread, json!({
            "request_id":"exe_other","tool_token":sign(Some("prn_other")).0,
            "input_line":{"type":"user","client_user_message_id":"other","message":{"content":[{"type":"text","text":"approve a test email"}]}},
            "metadata":metadata
        })).await;
        assert_eq!(status, 400);
        let (status,response)=brain.submit_body(thread,json!({
            "request_id":"exe_1","tool_token":token,
            "input_line":{"type":"user","client_user_message_id":"input-1","message":{"content":[{"type":"text","text":if sending {"approve a test email"} else {"approve a test draft"}}]}},
            "metadata":metadata
        })).await;
        assert_eq!(status, 200, "{response}");
        tokio::time::timeout(Duration::from_secs(15), async {
            let mut stream = brain
                .client
                .get(format!("{root}/events?execution_id=exe_1"))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.chunk().await.unwrap() {
                bytes.extend_from_slice(&chunk);
                if String::from_utf8_lossy(&bytes).contains(crate::account_calls::EVENT) {
                    return;
                }
            }
            panic!(
                "no approval before stream ended: {}",
                String::from_utf8_lossy(&bytes)
            );
        })
        .await
        .expect("pending approval during live turn");
        assert_eq!(seen.lock().unwrap().len(), prior);
        // While a decision is pending, only the turn's verified person can add
        // to it, unless the turn is shared. No steer decides or changes the
        // exact approval, which still waits for its owner.
        // Newer than the turn's own, so the turn takes it.
        let renewed = {
            let grant = TurnGrant {
                principal: "prn_channel".into(),
                fallback_principal: None,
                requester: slack.then(|| owner.to_owned()),
                thread_key: thread.into(),
                execution_id: "exe_1".into(),
                tools: ToolPolicy::default(),
                as_of: None,
            };
            brain
                .signer
                .sign_with_private_hosts(&grant, shared.then(Vec::new), now() + 5)
                .unwrap()
                .0
        };
        let running = json!({"execution_id":"exe_1","tool_token":renewed});
        let steer = async |id: &str, approver: Value| {
            let mut metadata = json!({"api_client_id":"acl_test","running_turn_tokens":running});
            if !approver.is_null() {
                metadata["account_approver"] = approver;
            }
            brain
                .submit_body(thread, json!({
                    "request_id":id,"steer":true,"tool_token":sign_for(id, None).0,
                    "input_line":{"type":"user","client_user_message_id":id,"message":{"content":[{"type":"text","text":"keep it short"}]}},
                    "metadata":metadata
                }))
                .await
        };
        for (id, approver) in [
            ("steer-unlinked", Value::Null),
            ("steer-other", json!({"principal":"prn_other"})),
        ] {
            let expected = if shared { 200 } else { 409 };
            assert_eq!(steer(id, approver).await.0, expected);
        }
        let slack_steer = async |id: &str, requester: &str| {
            brain
                .submit_body(thread, json!({
                    "request_id":id,"steer":true,"requester":requester,
                    "tool_token":sign_for(id, Some(requester)).0,
                    "input_line":{"type":"user","client_user_message_id":id,"message":{"content":[{"type":"text","text":"keep it short"}]}},
                    "metadata":{"slack_team_id":"T1","slack_user_id":"U1","running_turn_tokens":running}
                }))
                .await
        };
        let (status, outcome) = if slack {
            assert_eq!(slack_steer("steer-other", "prn_other").await.0, 409);
            slack_steer("steer-own", owner).await
        } else {
            steer("steer-own", json!({"principal":owner})).await
        };
        assert_eq!(status, 200, "{outcome}");
        assert_eq!(outcome["steered"], true);
        // Only the token changed; the turn keeps its account binding.
        let session = brain.sessions.resolve(thread).await.unwrap().session_id;
        let (token, principal): (String, String) = sqlx::query_as(
            "SELECT metadata::jsonb #>> '{tool_token,token}',
                    metadata::jsonb #>> '{account_approver,principal}'
             FROM nanocode.log_turns WHERE scope=$1 AND request_id='exe_1'",
        )
        .bind(session)
        .fetch_one(brain.sessions.store.as_ref().unwrap())
        .await
        .unwrap();
        assert_eq!(
            (token.as_str(), principal.as_str()),
            (renewed.as_str(), owner)
        );
        let (status, list) = request(json!({"viewer":owner})).await;
        assert_eq!(status, 200);
        let row = &list[0];
        let id = row["approval_id"].as_str().unwrap();
        let hash = row["payload_hash"].as_str().unwrap();
        assert_eq!(row["status"], "pending");
        assert_eq!(row["binding"], binding);
        assert!(row["request"].to_string().contains("private body"));
        let (status, other) = request(json!({"viewer":"prn_other"})).await;
        assert_eq!(status, 200);
        assert_eq!(other[0]["approval_id"], id);
        for key in ["request", "payload_hash", "binding"] {
            assert!(other[0].get(key).is_none());
        }
        let signed = brain
            .signer
            .sign_approval(thread, owner, id, &binding, hash, now())
            .unwrap();
        let (required, crossed) = if sending {
            ("send", "allow")
        } else {
            ("allow", "send")
        };
        let answer = |viewer: &str, choice: &str, hash: &str, permit: Option<&str>| {
            json!({
                "viewer":viewer,"decision":{"id":id,"choice":choice,"payload_hash":hash},"permit":permit
            })
        };
        assert_eq!(
            request(answer("prn_other", required, hash, Some(&signed)))
                .await
                .0,
            403
        );
        assert_eq!(
            request(answer(owner, required, "stale", Some(&signed)))
                .await
                .0,
            409
        );
        assert_eq!(request(answer(owner, required, hash, None)).await.0, 403);
        let different_account = brain
            .signer
            .sign_approval(thread, owner, id, &"b".repeat(64), hash, now())
            .unwrap();
        assert_eq!(
            request(answer(owner, required, hash, Some(&different_account)))
                .await
                .0,
            403
        );
        assert_eq!(
            request(json!({"viewer":owner})).await.1[0]["status"],
            "pending"
        );
        // A generic Allow never sends email, even with a valid one-shot ticket.
        assert_eq!(
            request(answer(owner, crossed, hash, Some(&signed))).await.0,
            409
        );
        let (choice, opposite) = if allow {
            (required, "decline")
        } else {
            ("decline", required)
        };
        if lost_delivery {
            // The decision committed but the request ended before the worker
            // was notified. A fresh attestation may wake only this exact call.
            let store = brain.sessions.account_calls().unwrap();
            assert_eq!(
                store
                    .decide_account_call(
                        thread,
                        id,
                        owner,
                        hash,
                        if sending {
                            crate::account_calls::Decision::Send
                        } else {
                            crate::account_calls::Decision::Allow
                        }
                    )
                    .await
                    .unwrap(),
                crate::account_calls::Outcome::Accepted
            );
            let waiting = request(json!({"viewer": owner})).await.1;
            assert_eq!(waiting[0]["status"], "allowed");
            assert!(waiting[0].get("request").is_none());
            assert_eq!(waiting[0]["binding"], binding);
            assert_eq!(waiting[0]["payload_hash"], hash);
            let other = request(json!({"viewer": "prn_other"})).await.1;
            assert!(other[0].get("payload_hash").is_none() && other[0].get("binding").is_none());
            for ticket in [None, Some(different_account.as_str())] {
                assert_eq!(request(answer(owner, choice, hash, ticket)).await.0, 403);
            }
            assert_eq!(seen.lock().unwrap().len(), prior);
        }
        let vote = answer(owner, choice, hash, allow.then_some(signed.as_str()));
        let ((first, replied), (second, _)) = tokio::join!(request(vote.clone()), request(vote));
        assert_eq!((first, second), (200, 200));
        assert_eq!(
            replied[0]["status"],
            if allow { "allowed" } else { "declined" }
        );
        assert!(replied[0].get("request").is_none());
        let log = events(&brain, thread, "exe_1").await;
        assert!(log.contains("The answer is 42."));
        assert_eq!(log.matches(crate::account_calls::EVENT).count(), 2);
        for private in [
            "private body",
            "ada@example.test",
            "friend@example.test",
            "saved-draft",
            "request_account_call",
            hash,
            &binding,
            &signed,
        ] {
            assert!(!log.contains(private), "account data in public replay");
        }
        let (status, done) = request(answer(owner, choice, hash, None)).await;
        assert_eq!(status, 200);
        assert!(done[0].get("binding").is_none() && done[0].get("payload_hash").is_none());
        assert_eq!(request(answer(owner, opposite, hash, None)).await.0, 409);
        let sent = bodies.lock().unwrap().clone();
        let last = sent.last().unwrap().to_string();
        assert_eq!(last.contains("saved-draft"), allow);
        assert!(!last.contains(&signed));
        assert!(!last.contains(&binding));
        assert!(offers_tool(
            sent.last().unwrap(),
            crate::account_calls::NAME
        ));
        plain("after").await;
        let observed = seen.lock().unwrap();
        assert_eq!(observed.len(), prior + usize::from(allow));
        if allow {
            assert_eq!(observed[prior].0, ACCOUNT_CALL_PATH);
            assert!(observed[prior].1 == format!("Bearer {signed}"));
            let raw = observed[prior].2.as_str().unwrap();
            assert!(
                centaur_codemode_protocol::account::Operation::resolve(raw, &binding).is_some()
            );
        }
    }
    owner_only_slack_result(url.as_str(), false).await;
    owner_only_slack_result(url.as_str(), true).await;
}

async fn owner_only_slack_result(storage: &str, sending: bool) {
    let seen = Seen::default();
    let executor = serve(
        vec![(
            ACCOUNT_CALL_PATH,
            200,
            if sending {
                json!({"sent":true,"ts":"private-result-marker"})
            } else {
                json!({
                    "channel":{"id":"C123","name":"partners","external":true,"private":true},
                    "messages":[{"user":"U1","ts":"123.456","text":"private-result-marker"}],
                    "has_more":false
                })
            },
        )],
        &seen,
    )
    .await;
    let (model, bodies) = model_server(None).await;
    let brain = brain_with_storage(
        &model,
        &executor,
        None,
        None,
        worker::AllowedBackends::ALL,
        Some(storage.into()),
    )
    .await;
    let binding = "b".repeat(64);
    let owner = "prn_ada";
    for choice in ["deny_call", "decline", "expire", "share"] {
        if sending && choice == "expire" {
            continue;
        }
        let approved = choice != "deny_call";
        let share = choice == "share";
        let calls_before = seen.lock().unwrap().len();
        let thread = format!("api:acl_test:s:{}", uuid::Uuid::new_v4());
        let thread = thread.as_str();
        let root = format!("{}/v1/threads/{thread}", brain.url);
        let request = async |body: Value| {
            let reply = brain
                .client
                .post(format!("{root}/account-approvals"))
                .header(AUTHORIZATION, brain.auth_header(thread))
                .json(&body)
                .send()
                .await
                .unwrap();
            (
                reply.status().as_u16(),
                reply.json::<Value>().await.unwrap(),
            )
        };
        let (token, valid) = brain.token(thread, now());
        let valid = if choice == "expire" { now() + 4 } else { valid };
        let (status,response)=brain.submit_body(thread,json!({
            "request_id":"exe_read","tool_token":token,
            "input_line":{"type":"user","client_user_message_id":"input-1","message":{"content":[{"type":"text","text":if sending {"approve test post"} else {"preview test channel"}}]}},
            "metadata":{"api_client_id":"acl_test","account_approver":{"principal":owner,"expires_at":valid,
                "accounts":[{"app":"slack","team":"T1","member":"U1","history":true,"send":true,"binding":binding}]}}
        })).await;
        assert_eq!(status, 200, "{response}");
        let mut previous = String::new();
        for disclosure in [false, true] {
            if disclosure && !approved {
                break;
            }
            let allow = if disclosure { share } else { approved };
            // No room notification can be used to discover a private Slack decision.
            let list = tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let (status, rows) = request(json!({"viewer":owner})).await;
                    assert_eq!(status, 200);
                    if rows
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|r| r["status"] == "pending" && r["approval_id"] != previous)
                    {
                        break rows;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("the owner receives the decision");
            let row = list
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["status"] == "pending")
                .unwrap();
            assert_eq!(request(json!({"viewer":owner})).await.1, list);
            let id = row["approval_id"].as_str().unwrap();
            let hash = row["payload_hash"].as_str().unwrap();
            assert_ne!(id, previous);
            previous = id.to_owned();
            let intent = if disclosure {
                "share"
            } else if sending {
                "send"
            } else {
                "preview"
            };
            assert_eq!(row["slack_intent"], intent);
            let card = row["request"].to_string();
            assert_eq!(card.contains("private-result-marker"), disclosure);
            if disclosure {
                if sending {
                    assert!(card.contains("Sent as you"));
                } else {
                    assert!(card.contains("Private Slack Connect") && card.contains("partners"));
                }
                let store = brain.sessions.account_calls().unwrap();
                let rows = store.account_calls_for_viewer(thread, owner).await.unwrap();
                assert!(
                    !serde_json::to_string(&rows)
                        .unwrap()
                        .contains("private-result-marker")
                );
                assert!(
                    !bodies
                        .lock()
                        .unwrap()
                        .last()
                        .unwrap()
                        .to_string()
                        .contains("private-result-marker")
                );
            }
            let other = request(json!({"viewer":"prn_other"})).await.1;
            assert_eq!(other, json!([]), "even the approval state must be private");
            if disclosure && choice == "expire" {
                break;
            }
            let signed = brain
                .signer
                .sign_approval(thread, owner, id, &binding, hash, now())
                .unwrap();
            let required = if intent == "preview" { "allow" } else { intent };
            let vote = |viewer: &str, hash: &str| {
                json!({"viewer":viewer,
                "decision":{"id":id,"choice":if allow {required}else{"decline"},"payload_hash":hash},"permit":signed})
            };
            for wrong in ["allow", "send", "share"]
                .into_iter()
                .filter(|c| *c != required)
            {
                // Even a valid one-shot ticket cannot turn an ordinary Allow into a send or disclosure.
                let mut crossed = vote(owner, hash);
                crossed["decision"]["choice"] = json!(wrong);
                assert_eq!(request(crossed).await.0, 409);
            }
            let mut unsigned = vote(owner, hash);
            if allow {
                unsigned.as_object_mut().unwrap().remove("permit");
                assert_eq!(request(unsigned).await.0, 403);
            }
            assert_eq!(request(vote("prn_other", hash)).await.0, 403);
            assert_eq!(request(vote(owner, "changed")).await.0, 409);
            assert_eq!(request(vote(owner, hash)).await.0, 200);
            assert_eq!(request(vote(owner, hash)).await.0, 200);
        }
        let public = events(&brain, thread, "exe_read").await;
        assert!(public.contains("The answer is 42."));
        if choice == "expire" {
            let rows = request(json!({"viewer":owner})).await.1;
            assert!(
                rows.as_array()
                    .unwrap()
                    .iter()
                    .any(|r| r["status"] == "expired")
            );
        }
        assert_eq!(
            public.matches(crate::account_calls::EVENT).count(),
            0,
            "private {choice} leaked an approval refresh"
        );
        assert!(!public.contains("private-result-marker"));
        assert!(!public.contains("private outbound text"));
        assert!(
            !request(json!({"viewer":owner}))
                .await
                .1
                .to_string()
                .contains("private-result-marker")
        );
        assert_eq!(
            bodies
                .lock()
                .unwrap()
                .last()
                .unwrap()
                .to_string()
                .contains("private-result-marker"),
            share
        );
        assert_eq!(request(json!({"viewer":"prn_other"})).await.1, json!([]));
        assert_eq!(
            seen.lock().unwrap().len(),
            calls_before + usize::from(approved)
        );
    }
}
