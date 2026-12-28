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
    for allow in [true, false] {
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
        let (token, valid) = brain.token(thread, now());
        let (status,response)=brain.submit_body(thread,json!({
            "request_id":"exe_1","tool_token":token,
            "input_line":{"type":"user","client_user_message_id":"input-1","message":{"content":[{"type":"text","text":"approve a test draft"}]}},
            "metadata":{"api_client_id":"acl_test","account_approver":{"principal":owner,"expires_at":valid,
             "accounts":[{"app":"google-gmail-drafts","email":"ada@example.test","binding":binding}]}}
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
        assert_eq!(seen.lock().unwrap().len(), usize::from(!allow));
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
        let answer = |viewer: &str, choice: &str, hash: &str, permit: Option<&str>| {
            json!({
                "viewer":viewer,"decision":{"id":id,"choice":choice,"payload_hash":hash},"permit":permit
            })
        };
        assert_eq!(
            request(answer("prn_other", "allow", hash, Some(&signed)))
                .await
                .0,
            403
        );
        assert_eq!(
            request(answer(owner, "allow", "stale", Some(&signed)))
                .await
                .0,
            409
        );
        assert_eq!(request(answer(owner, "allow", hash, None)).await.0, 403);
        let different_account = brain
            .signer
            .sign_approval(thread, owner, id, &"b".repeat(64), hash, now())
            .unwrap();
        assert_eq!(
            request(answer(owner, "allow", hash, Some(&different_account)))
                .await
                .0,
            403
        );
        assert_eq!(
            request(json!({"viewer":owner})).await.1[0]["status"],
            "pending"
        );
        let (choice, opposite) = if allow {
            ("allow", "decline")
        } else {
            ("decline", "allow")
        };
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
        assert_eq!(request(answer(owner, choice, hash, None)).await.0, 200);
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
        assert_eq!(observed.len(), 1);
        if allow {
            assert_eq!(observed[0].0, ACCOUNT_CALL_PATH);
            assert!(observed[0].1 == format!("Bearer {signed}"));
            let raw = observed[0].2.as_str().unwrap();
            assert!(
                centaur_codemode_protocol::account::Operation::resolve(raw, &binding).is_some()
            );
        }
    }
}
