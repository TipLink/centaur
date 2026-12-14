//! A hand can reuse a channel grant for checkout without receiving the
//! sandbox's more powerful GitHub credential. Only proxy-sync reads the
//! rotating file, after Console resolves grants and host conflicts.
use serde::Deserialize;
use serde_json::{Value, json};
use std::path::PathBuf;

use crate::models::ProxyRecord;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkout {
    channel_id: String,
    repositories: Vec<String>,
    secret_id: String,
    region: String,
    #[serde(skip, default = "token_path")]
    pub(crate) token_path: PathBuf,
}

fn token_path() -> PathBuf {
    "/github-token/token".into()
}

pub(crate) fn is_hand(proxy: &ProxyRecord) -> bool {
    proxy.labels["centaur.ai/workload"] == "hand" || proxy.name.starts_with("hnd_")
}

impl Checkout {
    pub(crate) fn restrict(&self, proxy: &ProxyRecord, secrets: &mut Vec<Value>) {
        self.narrow(proxy, secrets, || {
            std::fs::read_to_string(&self.token_path).ok()
        });
    }

    fn narrow(
        &self,
        proxy: &ProxyRecord,
        secrets: &mut Vec<Value>,
        read_token: impl Fn() -> Option<String>,
    ) {
        let channel = &self.channel_id;
        let assigned = proxy.labels["centaur.ai/workload"] == "hand"
            && proxy.labels["centaur.ai/managed-by"] == "api-rs"
            && proxy.labels["centaur.ai/hand-id"] == proxy.name
            && proxy
                .name
                .strip_prefix("hnd_")
                .is_some_and(|id| id.len() == 12 && id.bytes().all(|b| b.is_ascii_hexdigit()))
            && proxy.principal_id.is_some()
            && proxy.principal_assigned_at.is_some()
            && proxy.requester_principal_id.is_none()
            && proxy.fallback_principal_id.is_none()
            && proxy.principal_field("kind") == "slack_channel"
            && !channel.is_empty()
            && !self.secret_id.is_empty()
            && !self.region.is_empty()
            && proxy.principal_field("slack_channel_id") == channel
            && proxy.principal_field("foreign_id")
                == &format!("slack-channel-{}", channel.to_ascii_lowercase())
            && proxy.principal_field("sandbox_repo_cache") == "all";

        secrets.retain_mut(|entry| {
            let source = &entry["source"];
            let runtime = source["type"] == "aws_sm" && source["secret_id"] == self.secret_id;
            if !runtime && entry["replace"]["proxy_value"] != "GITHUB_TOKEN" {
                return true;
            }
            if !assigned
                || !runtime
                || source["json_key"] != "token"
                || source["region"] != self.region
                || entry.get("inject").is_some()
                || entry["replace"] != json!({
                    "match_headers": ["Authorization"], "proxy_value": "GITHUB_TOKEN", "require": false
                })
            {
                return false;
            }
            let Some(granted) = entry["rules"].as_array() else {
                return false;
            };
            let rules = read_rules(granted, &self.repositories);
            if rules.is_empty() {
                return false;
            }
            let Some(token) = read_token()
                .filter(|s| !s.is_empty() && s.bytes().all(|b| b.is_ascii_graphic()))
            else {
                return false;
            };
            entry["source"] = json!({"type": "control_plane", "value": token});
            entry["rules"] = Value::Array(rules);
            true
        });
    }
}

// Only a whole-host grant covers the corresponding fixed routes. A narrower
// Console policy fails closed instead of treating its path globs as supersets.
fn read_rules(granted: &[Value], repos: &[String]) -> Vec<Value> {
    let mut api = Vec::new();
    let mut refs = Vec::new();
    let mut upload = Vec::new();
    for repo in repos {
        let Some((owner, name)) = repo.split_once('/') else {
            return Vec::new();
        };
        if ![owner, name].iter().all(|part| {
            !matches!(*part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
        }) {
            return Vec::new();
        }
        api.push(format!("/repos/{repo}/commits/*"));
        api.push(format!("/repos/{repo}/contents/*"));
        for suffix in ["", ".git"] {
            refs.push(format!("/{repo}{suffix}/info/refs"));
            upload.push(format!("/{repo}{suffix}/git-upload-pack"));
        }
    }
    let mut rules = Vec::new();
    if !api.is_empty() && granted.contains(&json!({"host": "api.github.com"})) {
        rules.push(json!({"host": "api.github.com", "methods": ["GET"], "paths": api}));
    }
    if !refs.is_empty() && granted.contains(&json!({"host": "github.com"})) {
        rules.push(json!({"host": "github.com", "methods": ["GET"], "paths": refs}));
        rules.push(json!({"host": "github.com", "methods": ["POST"], "paths": upload}));
    }
    rules
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::tests::proxy;
    fn policy() -> Checkout {
        Checkout {
            channel_id: "CEXAMPLE".into(),
            secret_id: "example/runtime".into(),
            region: "us-east-1".into(),
            repositories: vec!["example/project".into()],
            token_path: token_path(),
        }
    }

    fn hand() -> ProxyRecord {
        let mut p = proxy();
        p.name = "hnd_123456789abc".into();
        p.labels = json!({
            "centaur.ai/managed-by": "api-rs", "centaur.ai/workload": "hand",
            "centaur.ai/hand-id": "hnd_123456789abc"
        });
        p.principal = Some(json!({
            "kind": "slack_channel", "slack_channel_id": "CEXAMPLE",
            "foreign_id": "slack-channel-cexample", "sandbox_repo_cache": "all"
        }));
        p
    }

    fn grant() -> Value {
        json!({
            "source": {"type":"aws_sm", "secret_id":"example/runtime","region":"us-east-1","json_key":"token"},
            "replace":{"match_headers":["Authorization"],"proxy_value":"GITHUB_TOKEN","require":false},
            "rules":[{"host":"github.com"},{"host":"api.github.com"},{"host":"api.githubcopilot.com"}]
        })
    }

    #[test]
    fn only_the_bound_channel_can_use_the_projection() {
        for change in [
            (|p: &mut ProxyRecord| p.principal_id = None) as fn(&mut ProxyRecord),
            |p| p.labels["centaur.ai/workload"] = json!("other"),
            |p| p.principal_assigned_at = None,
            |p| {
                p.name = "hnd_invalid".into();
                p.labels["centaur.ai/hand-id"] = json!(p.name);
            },
            |p| p.requester_principal_id = Some(23),
            |p| p.fallback_principal_id = Some(24),
            |p| p.labels["centaur.ai/hand-id"] = json!("hnd_another"),
            |p| p.labels["centaur.ai/managed-by"] = json!("other"),
            |p| p.principal.as_mut().unwrap()["slack_channel_id"] = json!("COTHER"),
            |p| p.principal.as_mut().unwrap()["foreign_id"] = json!("other"),
            |p| p.principal.as_mut().unwrap()["sandbox_repo_cache"] = json!("public"),
            |p| p.principal.as_mut().unwrap()["kind"] = json!("workflow"),
        ] {
            let mut p = hand();
            change(&mut p);
            let mut secrets = vec![grant()];
            policy().narrow(&p, &mut secrets, || panic!("read before authorization"));
            assert!(secrets.is_empty());
        }
    }

    #[test]
    fn no_grant_or_changed_scope_cannot_inherit_checkout_access() {
        let other = json!({"source":{"type":"env","var":"UNRELATED"}});
        for change in [
            (|g: &mut Value| g["rules"] = json!([])) as fn(&mut Value),
            |g| g["rules"] = json!([{"host":"github.com","methods":["GET"],"paths":["/other/*"]}]),
            |g| g["source"]["secret_id"] = json!("other"),
            |g| g["replace"]["match_headers"] = json!(["X-Other"]),
            |g| g["source"]["json_key"] = json!("other"),
            |g| g["inject"] = json!({"header": "Authorization"}),
            |g| g["source"]["region"] = json!("us-west-2"),
            |g| g["source"]["type"] = json!("env"),
        ] {
            let mut entry = grant();
            change(&mut entry);
            let mut secrets = vec![entry, other.clone()];
            policy().narrow(&hand(), &mut secrets, || panic!("not granted"));
            assert_eq!(secrets, vec![other.clone()]);
        }
        let mut unrelated = vec![other.clone()];
        policy().narrow(&hand(), &mut unrelated, || panic!("no GitHub grant"));
        assert_eq!(unrelated, vec![other]);
    }

    #[test]
    fn missing_or_malformed_projection_never_restores_the_runtime_app() {
        for value in [None, Some(""), Some(" "), Some("invalid\nvalue")] {
            let mut secrets = vec![grant()];
            policy().narrow(&hand(), &mut secrets, || value.map(str::to_owned));
            assert!(secrets.is_empty());
        }
        for repos in ["", "example/*", "../project", "example/project/other"] {
            let mut secrets = vec![grant()];
            Checkout {
                repositories: vec![repos.into()],
                ..policy()
            }
            .narrow(&hand(), &mut secrets, || panic!("invalid scope"));
            assert!(secrets.is_empty());
        }
    }

    #[test]
    fn git_only_grant_has_fetch_but_no_push_or_api_routes() {
        let rules = read_rules(&[json!({"host":"github.com"})], &policy().repositories);
        assert_eq!(
            rules,
            vec![
                json!({"host":"github.com","methods":["GET"],"paths":["/example/project/info/refs","/example/project.git/info/refs"]}),
                json!({"host":"github.com","methods":["POST"],"paths":["/example/project/git-upload-pack","/example/project.git/git-upload-pack"]})
            ]
        );
    }
}
