//! Verified human identity on API client requests.
//!
//! An allowlisted API client acts for one signed-in person per request. It
//! forwards the Cloudflare Access JWT it received for them. This module checks
//! that token and returns the verified email. It never provisions a user, and
//! a request that names a person incorrectly is never served as the machine.

use std::{
    collections::BTreeSet,
    sync::{Arc, RwLock},
    time::{Duration, Instant},
};

use axum::http::HeaderMap;
use jsonwebtoken::{
    Algorithm, DecodingKey, Validation, decode, decode_header,
    jwk::{AlgorithmParameters, EllipticCurve, Jwk, JwkSet, KeyAlgorithm, PublicKeyUse},
};
use serde::Deserialize;
use tokio::sync::Mutex;
use url::Url;

use crate::ApiError;

pub(crate) const USER_ASSERTION_HEADER: &str = "x-centaur-user-assertion";
const ACCESS_ASSERTION_HEADER: &str = "cf-access-jwt-assertion";
const CLOCK_SKEW_SECONDS: u64 = 60;
const JWKS_TTL: Duration = Duration::from_secs(600);
/// The least time between key fetches, however many unknown key IDs arrive.
const JWKS_COOLDOWN: Duration = Duration::from_secs(10);

/// The person an API client request acts for.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) struct UserAssertion {
    pub email: String,
    pub expires_at: i64,
}

/// Verifies user assertions. The default is disabled and rejects every one.
#[derive(Clone, Default)]
pub struct UserAssertions(Option<Arc<Verifier>>);

struct Verifier {
    issuer: String,
    audiences: Vec<String>,
    client_ids: BTreeSet<String>,
    settings_access: BTreeSet<String>,
    keys: Keys,
}

enum Keys {
    Static(JwkSet),
    Remote(Box<RemoteKeys>),
}

struct RemoteKeys {
    url: Url,
    http: reqwest::Client,
    cooldown: Duration,
    cached: RwLock<Option<(Instant, JwkSet)>>,
    /// When the last fetch finished. Holding the lock makes fetches single-flight.
    fetched: Mutex<Option<Instant>>,
}

#[derive(Deserialize)]
struct Claims {
    email: String,
    exp: i64,
    iat: Option<i64>,
    #[serde(rename = "nbf")]
    _nbf: Option<i64>,
}

impl UserAssertions {
    pub(crate) fn settings_allowed(&self, client_id: &str, principal: &str) -> bool {
        self.0.as_ref().is_some_and(|v| {
            v.client_ids.contains(client_id)
                && v.settings_access
                    .contains(&format!("{client_id}:{principal}"))
        })
    }

    // Browser consent has a signed Console session, not an API client. Fail
    // closed if the personal settings pilot is absent or is expanded.
    pub(crate) fn sole_settings_owner(&self, principal: &str) -> bool {
        self.0.as_ref().is_some_and(|v| {
            v.settings_access.len() == 1
                && v.client_ids
                    .iter()
                    .any(|id| self.settings_allowed(id, principal))
        })
    }

    pub fn from_env() -> Result<Self, String> {
        Self::from_settings(|name| std::env::var(name).ok())
    }

    pub(crate) fn from_settings(setting: impl Fn(&str) -> Option<String>) -> Result<Self, String> {
        let get = |suffix: &str| {
            setting(&format!("API_CLIENT_USER_ASSERTION_{suffix}"))
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        };
        let list = |suffix: &str| {
            get(suffix)
                .iter()
                .flat_map(|value| value.split(','))
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
                .collect::<Vec<_>>()
        };
        let audiences = list("AUDIENCE");
        let client_ids: BTreeSet<_> = list("ALLOWED_CLIENT_IDS").into_iter().collect();
        let (issuer, jwks_url, jwks_json) = (get("ISSUER"), get("JWKS_URL"), get("JWKS_JSON"));
        if issuer.is_none()
            && audiences.is_empty()
            && client_ids.is_empty()
            && jwks_url.is_none()
            && jwks_json.is_none()
        {
            return Ok(Self::default());
        }
        // A partial configuration would serve a delegated client as a machine.
        let issuer = issuer.ok_or("API_CLIENT_USER_ASSERTION_ISSUER is required")?;
        secure_url(&issuer)?;
        if audiences.is_empty() {
            return Err("API_CLIENT_USER_ASSERTION_AUDIENCE is required".into());
        }
        let keys = match jwks_json {
            Some(json) => Keys::Static(
                serde_json::from_str(&json)
                    .map_err(|_| "API_CLIENT_USER_ASSERTION_JWKS_JSON is not a JWKS")?,
            ),
            None => {
                let default = format!("{}/cdn-cgi/access/certs", issuer.trim_end_matches('/'));
                let url = secure_url(&jwks_url.unwrap_or(default))?;
                Keys::Remote(Box::new(RemoteKeys::new(url, JWKS_COOLDOWN)?))
            }
        };
        Ok(Self(Some(Arc::new(Verifier {
            issuer,
            audiences,
            client_ids,
            settings_access: list("SETTINGS_ACCESS").into_iter().collect(),
            keys,
        }))))
    }

    /// The person this request acts for, or `None` for a client that does not
    /// delegate. A listed client must name one on every request. Cloudflare
    /// Access adds its own header to whatever it proxies, so for an unlisted
    /// client only `X-Centaur-User-Assertion` is an attempt to delegate.
    pub(crate) async fn verify(
        &self,
        headers: &HeaderMap,
        client_id: &str,
    ) -> Result<Option<UserAssertion>, ApiError> {
        let Some(verifier) = self
            .0
            .as_deref()
            .filter(|verifier| verifier.client_ids.contains(client_id))
        else {
            if headers.contains_key(USER_ASSERTION_HEADER) {
                return Err(ApiError::Forbidden(
                    "this API client may not act for a user".to_owned(),
                ));
            }
            return Ok(None);
        };
        let mut token = None;
        for name in [USER_ASSERTION_HEADER, ACCESS_ASSERTION_HEADER] {
            let mut values = headers.get_all(name).iter();
            let value = values.next();
            let conflict = value.is_some() && token.is_some() && value != token;
            if conflict || values.next().is_some() {
                return Err(rejected());
            }
            token = token.or(value);
        }
        let token = token.ok_or_else(|| {
            ApiError::Unauthorized("this API client must send a user assertion".to_owned())
        })?;
        let token = token.to_str().map_err(|_| rejected())?;
        verifier.verify(token).await.map(Some)
    }
}

fn rejected() -> ApiError {
    ApiError::Unauthorized("the user assertion is not valid".to_owned())
}

impl Verifier {
    async fn verify(&self, token: &str) -> Result<UserAssertion, ApiError> {
        let header = decode_header(token).map_err(|_| rejected())?;
        let kid = header
            .kid
            .filter(|kid| !kid.is_empty())
            .ok_or_else(rejected)?;
        if !matches!(header.alg, Algorithm::RS256 | Algorithm::ES256) {
            return Err(rejected());
        }
        let jwk = self
            .keys
            .find(&kid)
            .await?
            .filter(|jwk| key_matches(jwk, header.alg))
            .ok_or_else(rejected)?;
        let key = DecodingKey::from_jwk(&jwk).map_err(|_| rejected())?;
        let mut validation = Validation::new(header.alg);
        validation.leeway = CLOCK_SKEW_SECONDS;
        validation.validate_nbf = true;
        validation.set_issuer(&[&self.issuer]);
        validation.set_audience(&self.audiences);
        validation.set_required_spec_claims(&["exp", "iss", "aud"]);
        let claims = decode::<Claims>(token, &key, &validation)
            .map_err(|_| rejected())?
            .claims;
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if claims
            .iat
            .is_some_and(|iat| iat > now + CLOCK_SKEW_SECONDS as i64)
        {
            return Err(rejected());
        }
        let email = claims.email.trim().to_lowercase();
        if email.is_empty() {
            return Err(rejected());
        }
        Ok(UserAssertion {
            email,
            expires_at: claims.exp,
        })
    }
}

fn key_matches(jwk: &Jwk, alg: Algorithm) -> bool {
    let (kind, expected) = match (&jwk.algorithm, alg) {
        (AlgorithmParameters::RSA(_), Algorithm::RS256) => (true, KeyAlgorithm::RS256),
        (AlgorithmParameters::EllipticCurve(key), Algorithm::ES256) => {
            (key.curve == EllipticCurve::P256, KeyAlgorithm::ES256)
        }
        _ => return false,
    };
    kind && jwk.common.key_algorithm.is_none_or(|alg| alg == expected)
        && jwk
            .common
            .public_key_use
            .as_ref()
            .is_none_or(|usage| *usage == PublicKeyUse::Signature)
}

impl Keys {
    async fn find(&self, kid: &str) -> Result<Option<Jwk>, ApiError> {
        match self {
            Self::Static(keys) => Ok(keys.find(kid).cloned()),
            Self::Remote(keys) => keys.find(kid).await,
        }
    }
}

impl RemoteKeys {
    fn new(url: Url, cooldown: Duration) -> Result<Self, String> {
        Ok(Self {
            url,
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|error| error.to_string())?,
            cooldown,
            cached: RwLock::new(None),
            fetched: Mutex::new(None),
        })
    }

    /// `None` without a fresh key set, `Some(None)` when it lacks `kid`.
    fn cached(&self, kid: &str) -> Option<Option<Jwk>> {
        let cached = self
            .cached
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (at, keys) = cached.as_ref()?;
        (at.elapsed() < JWKS_TTL).then(|| keys.find(kid).cloned())
    }

    async fn find(&self, kid: &str) -> Result<Option<Jwk>, ApiError> {
        if let Some(Some(key)) = self.cached(kid) {
            return Ok(Some(key));
        }
        let mut fetched = self.fetched.lock().await;
        // Another request may have fetched while this one waited.
        let known = self.cached(kid);
        if let Some(Some(key)) = known {
            return Ok(Some(key));
        }
        let unavailable =
            || ApiError::ServiceUnavailable("user assertion keys are unavailable".to_owned());
        if fetched.is_some_and(|at| at.elapsed() < self.cooldown) {
            return known.ok_or_else(unavailable);
        }
        let result = self.fetch().await;
        *fetched = Some(Instant::now());
        let keys = result.map_err(|error| {
            tracing::warn!(%error, "failed to fetch user assertion keys");
            unavailable()
        })?;
        let key = keys.find(kid).cloned();
        *self
            .cached
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some((Instant::now(), keys));
        Ok(key)
    }

    async fn fetch(&self) -> Result<JwkSet, reqwest::Error> {
        self.http
            .get(self.url.clone())
            .send()
            .await?
            .error_for_status()?
            .json()
            .await
    }
}

/// HTTPS, or HTTP to this machine.
fn secure_url(value: &str) -> Result<Url, String> {
    Url::parse(value)
        .ok()
        .filter(|url| {
            url.scheme() == "https"
                || (url.scheme() == "http"
                    && matches!(url.host_str(), Some("localhost" | "127.0.0.1" | "[::1]")))
        })
        .ok_or_else(|| "user assertion URLs must use https".to_owned())
}

#[cfg(test)]
pub(crate) mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::http::HeaderValue;
    use centaur_codemode_protocol::token::testing::jwk_pair;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use serde_json::{Value, json};

    use super::*;

    pub(crate) const ISSUER: &str = "https://team.example.test";
    const CLIENT: &str = "acl_delegated";

    /// One issuer key that signs test assertions.
    pub(crate) struct TestIssuer {
        pub kid: &'static str,
        pub jwk: Value,
        alg: Algorithm,
        key: EncodingKey,
    }

    impl TestIssuer {
        pub(crate) fn new(kid: &'static str, alg: Algorithm) -> Self {
            let rsa = alg == Algorithm::RS256;
            let (pem, jwk) = jwk_pair(kid, rsa);
            let key = if rsa {
                EncodingKey::from_rsa_pem(pem.as_bytes())
            } else {
                EncodingKey::from_ec_pem(pem.as_bytes())
            }
            .unwrap();
            Self { kid, jwk, alg, key }
        }

        pub(crate) fn sign(&self, claims: &Value) -> String {
            let mut header = Header::new(self.alg);
            header.kid = Some(self.kid.to_owned());
            encode(&header, claims, &self.key).unwrap()
        }

        pub(crate) fn token(&self, email: &str) -> String {
            self.sign(&claims(email))
        }

        pub(crate) fn assertions(&self, clients: &str) -> UserAssertions {
            self.assertions_with_settings(clients, "")
        }

        pub(crate) fn assertions_with_settings(
            &self,
            clients: &str,
            access: &str,
        ) -> UserAssertions {
            settings(&[
                ("ISSUER", ISSUER),
                ("AUDIENCE", "aud-other, aud-1"),
                ("SETTINGS_ACCESS", access),
                ("ALLOWED_CLIENT_IDS", clients),
                ("JWKS_JSON", &json!({"keys":[self.jwk]}).to_string()),
            ])
            .unwrap()
        }
    }

    fn now() -> i64 {
        time::OffsetDateTime::now_utc().unix_timestamp()
    }

    fn claims(email: &str) -> Value {
        json!({"iss":ISSUER,"aud":["aud-1"],"email":email,
            "iat":now(),"nbf":now(),"exp":now()+300})
    }

    fn settings(values: &[(&str, &str)]) -> Result<UserAssertions, String> {
        UserAssertions::from_settings(|name| {
            values
                .iter()
                .find(|(key, _)| name == format!("API_CLIENT_USER_ASSERTION_{key}"))
                .map(|(_, value)| (*value).to_owned())
        })
    }

    fn headers(values: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in values {
            headers.append(*name, HeaderValue::from_str(value).unwrap());
        }
        headers
    }

    async fn verify(
        assertions: &UserAssertions,
        token: &str,
    ) -> Result<Option<UserAssertion>, ApiError> {
        assertions
            .verify(&headers(&[(USER_ASSERTION_HEADER, token)]), CLIENT)
            .await
    }

    #[tokio::test]
    async fn rs256_and_es256_assertions_return_the_normalized_email() {
        for alg in [Algorithm::RS256, Algorithm::ES256] {
            let issuer = TestIssuer::new("k1", alg);
            let assertions = issuer.assertions(CLIENT);
            let token = issuer.token(" Ada@Example.TEST ");
            let user = verify(&assertions, &token).await.unwrap().unwrap();
            assert_eq!(user.email, "ada@example.test");
            assert!(user.expires_at > now());

            let with = |key: &str, value: Value| {
                let mut claims = claims("ada@example.test");
                claims[key] = value;
                issuer.sign(&claims)
            };
            // Within the clock skew.
            for (key, value) in [
                ("exp", now() - 30),
                ("nbf", now() + 30),
                ("iat", now() + 30),
            ] {
                verify(&assertions, &with(key, json!(value))).await.unwrap();
            }
            let mut forged = token.clone();
            forged.truncate(token.rfind('.').unwrap() + 1);
            forged.push_str(
                TestIssuer::new("k1", alg)
                    .token("x")
                    .rsplit('.')
                    .next()
                    .unwrap(),
            );
            for (name, token) in [
                ("expired", with("exp", json!(now() - 120))),
                ("not yet valid", with("nbf", json!(now() + 120))),
                ("future issue", with("iat", json!(now() + 120))),
                ("bad iat", with("iat", json!("soon"))),
                ("bad nbf", with("nbf", json!("soon"))),
                ("missing exp", with("exp", Value::Null)),
                ("audience", with("aud", json!("aud-2"))),
                ("missing audience", with("aud", Value::Null)),
                ("issuer", with("iss", json!("https://evil.example.test"))),
                ("missing issuer", with("iss", Value::Null)),
                ("blank email", with("email", json!(" "))),
                ("service token", with("email", Value::Null)),
                ("signature", forged),
                (
                    "other key",
                    TestIssuer::new("k1", alg).token("ada@example.test"),
                ),
                (
                    "unknown kid",
                    TestIssuer::new("k2", alg).token("ada@example.test"),
                ),
                ("malformed", "a.b".to_owned()),
                ("empty", String::new()),
            ] {
                assert!(
                    matches!(
                        verify(&assertions, &token).await,
                        Err(ApiError::Unauthorized(_))
                    ),
                    "{alg:?} {name}"
                );
            }
        }
    }

    #[tokio::test]
    async fn assertions_require_an_allowed_algorithm_and_a_matching_key() {
        let rsa = TestIssuer::new("k1", Algorithm::RS256);
        let ec = TestIssuer::new("k1", Algorithm::ES256);
        // The published key is EC, but the token was signed with RSA, and back.
        for (published, signer) in [(&ec, &rsa), (&rsa, &ec)] {
            let token = signer.token("ada@example.test");
            assert!(verify(&published.assertions(CLIENT), &token).await.is_err());
        }
        let assertions = rsa.assertions(CLIENT);
        let sign = |alg: Algorithm, kid: Option<&str>, key: &EncodingKey| {
            let mut header = Header::new(alg);
            header.kid = kid.map(str::to_owned);
            encode(&header, &claims("ada@example.test"), key).unwrap()
        };
        let public = EncodingKey::from_secret(rsa.jwk["n"].as_str().unwrap().as_bytes()).unwrap();
        for token in [
            sign(Algorithm::HS256, Some("k1"), &public),
            sign(Algorithm::RS384, Some("k1"), &rsa.key),
            sign(Algorithm::PS256, Some("k1"), &rsa.key),
            sign(Algorithm::RS256, None, &rsa.key),
            sign(Algorithm::RS256, Some(""), &rsa.key),
        ] {
            assert!(verify(&assertions, &token).await.is_err(), "{token}");
        }
        for (field, value) in [("alg", "RS512"), ("use", "enc")] {
            let mut issuer = TestIssuer::new("k1", Algorithm::RS256);
            issuer.jwk[field] = json!(value);
            let token = issuer.token("ada@example.test");
            assert!(verify(&issuer.assertions(CLIENT), &token).await.is_err());
        }
    }

    #[tokio::test]
    async fn assertions_fail_closed_for_every_header_and_client_mismatch() {
        let issuer = TestIssuer::new("k1", Algorithm::ES256);
        let assertions = issuer.assertions(&format!("acl_x, {CLIENT}"));
        let ada = issuer.token("ada@example.test");
        let grace = issuer.token("grace@example.test");
        const ACCESS: &str = ACCESS_ASSERTION_HEADER;
        const OURS: &str = USER_ASSERTION_HEADER;

        for sent in [
            vec![(OURS, &*ada)],
            vec![(ACCESS, &*ada)],
            vec![(OURS, &*ada), (ACCESS, &*ada)],
        ] {
            let user = assertions.verify(&headers(&sent), CLIENT).await.unwrap();
            assert_eq!(user.unwrap().email, "ada@example.test");
        }
        for sent in [
            vec![],
            vec![(OURS, &*ada), (ACCESS, &*grace)],
            vec![(OURS, &*ada), (OURS, &*ada)],
            vec![(ACCESS, &*ada), (ACCESS, &*ada)],
            vec![(OURS, ""), (ACCESS, &*ada)],
        ] {
            assert!(
                matches!(
                    assertions.verify(&headers(&sent), CLIENT).await,
                    Err(ApiError::Unauthorized(_))
                ),
                "{sent:?}"
            );
        }
        // Not allowlisted, an empty allowlist, or not configured at all.
        for assertions in [
            issuer.assertions("acl_x"),
            issuer.assertions(""),
            UserAssertions::default(),
        ] {
            for sent in [vec![(OURS, &*ada)], vec![(OURS, &*ada), (ACCESS, &*ada)]] {
                assert!(matches!(
                    assertions.verify(&headers(&sent), CLIENT).await,
                    Err(ApiError::Forbidden(_))
                ));
            }
            // Access adds its header for machine clients too.
            for sent in [vec![], vec![(ACCESS, &*ada)], vec![(ACCESS, "junk")]] {
                let machine = assertions.verify(&headers(&sent), CLIENT).await;
                assert_eq!(machine.unwrap(), None);
            }
        }
    }

    #[test]
    fn partial_or_insecure_settings_are_startup_errors() {
        let full = [
            ("ISSUER", ISSUER),
            ("AUDIENCE", "a"),
            ("ALLOWED_CLIENT_IDS", "acl_a"),
        ];
        assert!(settings(&full).unwrap().0.is_some());
        assert!(settings(&[]).unwrap().0.is_none());
        assert!(
            settings(&[("ISSUER", " "), ("AUDIENCE", "")])
                .unwrap()
                .0
                .is_none()
        );
        for missing in 0..2 {
            let mut partial = full.to_vec();
            partial.remove(missing);
            assert!(settings(&partial).is_err());
        }
        for bad in [
            ("JWKS_JSON", "{"),
            ("JWKS_URL", "http://keys.example.test"),
            ("JWKS_URL", "keys"),
        ] {
            assert!(settings(&[&full[..], &[bad]].concat()).is_err(), "{bad:?}");
        }
        assert!(settings(&[("ISSUER", "http://team.example.test"), full[1], full[2]]).is_err());
    }

    #[tokio::test]
    async fn remote_keys_rotate_once_per_cooldown() {
        let published = Arc::new(RwLock::new(json!({"keys":[]})));
        let fetches = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new().route(
            "/certs",
            axum::routing::get({
                let (published, fetches) = (published.clone(), fetches.clone());
                move || async move {
                    fetches.fetch_add(1, Ordering::SeqCst);
                    axum::Json(published.read().unwrap().clone())
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/certs", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let old = TestIssuer::new("old", Algorithm::ES256);
        let new = TestIssuer::new("new", Algorithm::ES256);
        *published.write().unwrap() = json!({"keys":[old.jwk]});
        let keys = RemoteKeys::new(url.parse().unwrap(), Duration::from_millis(200)).unwrap();

        // Concurrent first requests share one fetch.
        let first = futures_util::future::join_all((0..8).map(|_| keys.find("old"))).await;
        assert!(first.into_iter().all(|key| key.unwrap().is_some()));
        assert_eq!(fetches.load(Ordering::SeqCst), 1);

        *published.write().unwrap() = json!({"keys":[old.jwk, new.jwk]});
        for kid in ["new", "junk-1", "junk-2"] {
            assert!(keys.find(kid).await.unwrap().is_none());
        }
        assert_eq!(fetches.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(220)).await;
        assert!(keys.find("new").await.unwrap().is_some());
        assert!(keys.find("old").await.unwrap().is_some());
        assert_eq!(fetches.load(Ordering::SeqCst), 2);

        // An abandoned fetch does not make the next request wait.
        let cold = RemoteKeys::new(url.parse().unwrap(), Duration::from_secs(30)).unwrap();
        assert!(futures_util::FutureExt::now_or_never(cold.find("old")).is_none());
        assert!(cold.find("old").await.unwrap().is_some());

        // An outage keeps known keys working and never accepts an unknown one.
        server.abort();
        let _ = server.await;
        tokio::time::sleep(Duration::from_millis(220)).await;
        assert!(keys.find("old").await.unwrap().is_some());
        for _ in 0..2 {
            assert!(!matches!(keys.find("junk").await, Ok(Some(_))));
        }
        let cold = RemoteKeys::new(url.parse().unwrap(), Duration::from_secs(30)).unwrap();
        for _ in 0..2 {
            assert!(matches!(
                cold.find("old").await,
                Err(ApiError::ServiceUnavailable(_))
            ));
        }
    }
}
