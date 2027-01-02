//! EdDSA (Ed25519) tokens signed by api-rs:
//!
//! - **Turn tokens** (`aud = "centaur-codemode"`): what a turn may do with Code
//!   Mode, minted after resolving the session's principal and tool policy.
//! - **Brain request tokens** (`aud = "centaur-brain"`): short-lived,
//!   thread-scoped bearer tokens authenticating api-rs calls to
//!   `centaur-brain`'s `/v1/threads/*` routes.
//!
//! Only api-rs holds the private key. Everything else holds only the public
//! key, so they can verify tokens but never mint them.

use std::collections::BTreeSet;
use std::time::{SystemTime, UNIX_EPOCH};

use aws_lc_rs::{
    encoding::AsDer,
    signature::{Ed25519KeyPair, KeyPair},
};
use centaur_session_core::{AppChat, ThreadKey};
use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const ISSUER: &str = "centaur-api";
pub const AUDIENCE: &str = "centaur-codemode";
/// Audience for short-lived bearer tokens api-rs sends to `centaur-brain`'s
/// thread routes. Distinct from [`AUDIENCE`] so neither kind of token can be
/// accepted as the other.
pub const BRAIN_AUDIENCE: &str = "centaur-brain";
/// The audience of the hands token: a distinct credential so the Code Mode
/// turn token cannot authorize hand leases, even though both are forwarded to
/// the brain.
pub const HANDS_AUDIENCE: &str = "centaur-hands";
/// How long a turn token is valid: the longest a turn is expected to run.
/// A steer re-mints it, so a turn that keeps being steered never runs out.
pub const TTL_SECS: i64 = 60 * 60;
/// How long a brain request token is valid. api-rs mints one per HTTP request.
pub const BRAIN_TTL_SECS: i64 = 60;
/// Clock skew tolerated between api-rs and the verifiers.
const LEEWAY_SECS: u64 = 30;

/// The deployment's tool filter for a principal, in the same shape the Code
/// Mode runtime's policy takes. Entries match connector names exactly.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolPolicy {
    /// `None` means every connector not blocklisted.
    #[serde(default)]
    pub allowlist: Option<Vec<String>>,
    #[serde(default)]
    pub blocklist: Option<Vec<String>>,
}

impl ToolPolicy {
    /// Whether `self` allows nothing that `ceiling` does not.
    pub fn is_subset_of(&self, ceiling: &Self) -> bool {
        match (&self.allowlist, &ceiling.allowlist) {
            (Some(names), _) => names
                .iter()
                .all(|name| !self.allows(name) || ceiling.allows(name)),
            (None, Some(_)) => false,
            (None, None) => ceiling
                .blocklist
                .iter()
                .flatten()
                .all(|name| !self.allows(name)),
        }
    }

    /// Read the same four settings from either the sandbox spec or the runner's environment.
    pub fn from_env<S: AsRef<str>>(get: impl Fn(&str) -> Option<S>) -> Self {
        fn names(raw: impl AsRef<str>) -> BTreeSet<String> {
            raw.as_ref()
                .split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .collect()
        }
        let allowlist = get("CENTAUR_CODEMODE_ALLOWLIST").map(names).or_else(|| {
            get("TOOL_ALLOWLIST")
                .map(names)
                .filter(|names| !names.is_empty())
        });
        let blocklist: BTreeSet<_> = [get("TOOL_BLOCKLIST"), get("CENTAUR_CODEMODE_BLOCKLIST")]
            .into_iter()
            .flatten()
            .flat_map(names)
            .collect();
        Self {
            allowlist: allowlist.map(|names| names.into_iter().collect()),
            blocklist: (!blocklist.is_empty()).then(|| blocklist.into_iter().collect()),
        }
    }

    /// An allowlist only, from the CLI's `--tools` or the request's `tools`.
    pub fn from_allowlist(names: Vec<String>) -> Self {
        Self {
            allowlist: Some(names),
            blocklist: None,
        }
    }

    /// Not blocklisted, and allowlisted when there is an allowlist.
    pub fn allows(&self, name: &str) -> bool {
        let listed = |entries: &Option<Vec<String>>| {
            entries
                .as_deref()
                .is_some_and(|entries| entries.iter().any(|entry| entry == name))
        };
        !listed(&self.blocklist) && (self.allowlist.is_none() || listed(&self.allowlist))
    }
}

/// What api-rs grants one turn.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnGrant {
    /// The session's principal (`prn_...`), whose credentials connectors use.
    pub principal: String,
    /// Optional fallback principal (`prn_...`) whose credentials, roles, and
    /// capabilities fill in anything the primary principal does not grant
    /// (primary wins on conflict). Used on named Slack bot DMs so the user's
    /// `user` principal comes first and the bot's principal layers below.
    pub fallback_principal: Option<String>,
    /// The requesting user's principal on a shared-channel turn, whose
    /// always-available OAuth credentials are layered on top.
    pub requester: Option<String>,
    pub thread_key: String,
    pub execution_id: String,
    pub tools: ToolPolicy,
    /// Optional point-in-time cutoff (RFC 3339 UTC timestamp). When set,
    /// connectors only return data available before this timestamp and
    /// connectors without cutoff support are hidden.
    pub as_of: Option<String>,
}

/// The claims of a turn token.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TurnClaims {
    pub iss: String,
    pub aud: String,
    /// The principal.
    pub sub: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_principal: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requester: Option<String>,
    pub thread_key: String,
    pub execution_id: String,
    #[serde(default)]
    pub tools: ToolPolicy,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Normalized lowercase hosts covered by credentials on this turn outside
    /// the shared `general` + `infra` roles (e.g., a requester's personal OAuth
    /// app, a non-general/infra role, or a personal user principal).
    /// `None` = unknown (fail closed); `Some([])` = proven shared-only;
    /// `Some(["*"])` = any call may carry private credentials (fail closed).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub private_hosts: Option<Vec<String>>,
    pub iat: i64,
    pub exp: i64,
}

impl TurnClaims {
    #[must_use]
    pub fn principal(&self) -> &str {
        &self.sub
    }
}

/// The claims of a brain request token: proves api-rs is calling
/// `centaur-brain` for one thread.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrainRequestClaims {
    pub iss: String,
    pub aud: String,
    pub thread_key: String,
    pub iat: i64,
    pub exp: i64,
}

/// The tenancy proxy verifies this audience. A call has a unique tenant
/// subject and no execution_id, so even a previous executor or proxy-sync
/// cannot interpret it as the owner's unrestricted turn grant.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovedCall {
    pub iss: String,
    pub aud: String,
    pub sub: String,
    pub thread_key: String,
    pub owner: String,
    pub binding: String,
    pub payload_hash: String,
    pub iat: i64,
    pub exp: i64,
}

impl ApprovedCall {
    pub fn id(&self) -> &str {
        self.sub.strip_prefix("approval:").unwrap_or_default()
    }
}

/// Lets one personal native chat turn read Slack history as `owner`, without an
/// approval per read. It names what it may read and has no execution_id or
/// payload hash, so it is neither a turn grant nor an approved call. The
/// subject is unique because the tenancy proxy caches a config by subject.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReadPass {
    pub iss: String,
    pub aud: String,
    pub sub: String,
    pub thread_key: String,
    pub owner: String,
    pub binding: String,
    read_only: SlackHistory,
    pub iat: i64,
    pub exp: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SlackHistory {
    SlackHistory,
}

#[derive(Debug, Error)]
pub enum TokenError {
    #[error("invalid token key: {0}")]
    Key(String),
    #[error("token signing failed: {0}")]
    Sign(String),
    #[error("invalid token: {0}")]
    Invalid(String),
}

/// Mints turn tokens. Only api-rs constructs one.
#[derive(Clone)]
pub struct TurnTokenSigner {
    key: EncodingKey,
    /// The public half, so api-rs can verify the tokens it mints without a
    /// second copy of the key pair.
    public: DecodingKey,
}

impl std::fmt::Debug for TurnTokenSigner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TurnTokenSigner(..)")
    }
}

impl TurnTokenSigner {
    /// From a PKCS#8 PEM Ed25519 private key.
    pub fn from_pem(pem: &[u8]) -> Result<Self, TokenError> {
        let key =
            EncodingKey::from_ed_pem(pem).map_err(|error| TokenError::Key(error.to_string()))?;
        let pair = Ed25519KeyPair::from_pkcs8(key.as_bytes())
            .map_err(|error| TokenError::Key(error.to_string()))?;
        let public_der = pair
            .public_key()
            .as_der()
            .map_err(|error| TokenError::Key(error.to_string()))?;
        Ok(Self {
            key,
            public: DecodingKey::from_ed_der(public_der.as_ref()),
        })
    }

    /// A verifier that accepts only tokens this signer minted for `audience`.
    #[must_use]
    pub fn verifier_for(&self, audience: &str) -> TurnTokenVerifier {
        TurnTokenVerifier {
            key: self.public.clone(),
            audience: audience.to_owned(),
        }
    }

    /// Mint a Code Mode turn token for `grant`, valid from `now` (unix
    /// seconds) for [`TTL_SECS`]. Leaves `private_hosts` unset (fail closed).
    pub fn sign(&self, grant: &TurnGrant, now: i64) -> Result<(String, TurnClaims), TokenError> {
        self.sign_for(grant, now, AUDIENCE)
    }

    /// Mint a Code Mode turn token carrying the turn's resolved `private_hosts`
    /// classification for trace authorization.
    pub fn sign_with_private_hosts(
        &self,
        grant: &TurnGrant,
        private_hosts: Option<Vec<String>>,
        now: i64,
    ) -> Result<(String, TurnClaims), TokenError> {
        self.sign_for_with_private_hosts(grant, private_hosts, now, AUDIENCE)
    }

    /// Mint a token for `grant` with an explicit audience. The claims and TTL
    /// are the same as a turn token; only the audience differs.
    pub fn sign_for(
        &self,
        grant: &TurnGrant,
        now: i64,
        audience: &str,
    ) -> Result<(String, TurnClaims), TokenError> {
        self.sign_for_with_private_hosts(grant, None, now, audience)
    }

    pub fn sign_for_with_private_hosts(
        &self,
        grant: &TurnGrant,
        private_hosts: Option<Vec<String>>,
        now: i64,
        audience: &str,
    ) -> Result<(String, TurnClaims), TokenError> {
        let claims = TurnClaims {
            iss: ISSUER.to_owned(),
            aud: audience.to_owned(),
            sub: grant.principal.clone(),
            fallback_principal: grant.fallback_principal.clone(),
            requester: grant.requester.clone(),
            thread_key: grant.thread_key.clone(),
            execution_id: grant.execution_id.clone(),
            tools: grant.tools.clone(),
            as_of: grant.as_of.clone(),
            private_hosts,
            iat: now,
            exp: now + TTL_SECS,
        };
        let token = jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, &self.key)
            .map_err(|error| TokenError::Sign(error.to_string()))?;
        Ok((token, claims))
    }

    /// Only the internal authorization response carries the token. Keep
    /// the payload, account identifiers and credential values out of it.
    pub fn sign_approval(
        &self,
        thread: &str,
        owner: &str,
        id: &str,
        binding: &str,
        payload_hash: &str,
        now: i64,
    ) -> Result<String, TokenError> {
        let grant = ApprovedCall {
            iss: ISSUER.into(),
            aud: AUDIENCE.into(),
            sub: format!("approval:{id}"),
            thread_key: thread.into(),
            owner: owner.into(),
            binding: binding.into(),
            payload_hash: payload_hash.into(),
            iat: now,
            exp: now + BRAIN_TTL_SECS,
        };
        jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &grant, &self.key)
            .map_err(|error| TokenError::Sign(error.to_string()))
    }

    /// Mint a [`ReadPass`] for `owner`'s personal native chat that ends with
    /// their sign-in at `until`, or after [`TTL_SECS`]. `id` must be new for
    /// every pass.
    pub fn sign_read_pass(
        &self,
        thread: &str,
        owner: &str,
        id: &str,
        binding: &str,
        until: i64,
        now: i64,
    ) -> Result<String, TokenError> {
        if !is_personal_app_chat(thread)
            || !is_principal(owner)
            || id.is_empty()
            || !digest(binding)
        {
            return Err(TokenError::Invalid("invalid read pass".into()));
        }
        let pass = ReadPass {
            iss: ISSUER.into(),
            aud: AUDIENCE.into(),
            sub: format!("slack-read:{id}"),
            thread_key: thread.into(),
            owner: owner.into(),
            binding: binding.into(),
            read_only: SlackHistory::SlackHistory,
            iat: now,
            exp: until.min(now.saturating_add(TTL_SECS)),
        };
        jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &pass, &self.key)
            .map_err(|error| TokenError::Sign(error.to_string()))
    }

    /// Mint an unvalidated pre-cutover [`ReadPass`] shape (for example a shared
    /// chat or single-channel pass) to test verification-time rejection.
    #[cfg(any(test, feature = "testing"))]
    #[allow(clippy::too_many_arguments)]
    pub fn sign_legacy_read_pass(
        &self,
        thread: &str,
        owner: &str,
        id: &str,
        binding: &str,
        channel: Option<&str>,
        until: i64,
        now: i64,
    ) -> Result<String, TokenError> {
        // Keep the old wire fixture out of the production claim type.
        let mut claims = serde_json::json!({
            "iss":ISSUER,"aud":AUDIENCE,"sub":format!("slack-read:{id}"),
            "thread_key":thread,"owner":owner,"binding":binding,
            "read_only":SlackHistory::SlackHistory,"iat":now,"exp":until.min(now.saturating_add(TTL_SECS))
        });
        if let Some(name) = channel {
            claims["channel"] = serde_json::json!(name);
        }
        jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, &self.key)
            .map_err(|error| TokenError::Sign(error.to_string()))
    }

    /// Mint a short-lived bearer token authenticating one api-rs request to
    /// `centaur-brain` for `thread_key`, valid from `now` (unix seconds) for
    /// [`BRAIN_TTL_SECS`].
    pub fn sign_brain_request(
        &self,
        thread_key: &str,
        now: i64,
    ) -> Result<(String, BrainRequestClaims), TokenError> {
        let claims = BrainRequestClaims {
            iss: ISSUER.to_owned(),
            aud: BRAIN_AUDIENCE.to_owned(),
            thread_key: thread_key.to_owned(),
            iat: now,
            exp: now + BRAIN_TTL_SECS,
        };
        let token = jsonwebtoken::encode(&Header::new(Algorithm::EdDSA), &claims, &self.key)
            .map_err(|error| TokenError::Sign(error.to_string()))?;
        Ok((token, claims))
    }
}

/// Verifies turn tokens: the brain, the executor and proxy-sync.
#[derive(Clone)]
pub struct TurnTokenVerifier {
    key: DecodingKey,
    audience: String,
}

impl std::fmt::Debug for TurnTokenVerifier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TurnTokenVerifier(..)")
    }
}

impl TurnTokenVerifier {
    /// From an SPKI PEM Ed25519 public key, accepting Code Mode turn tokens.
    pub fn from_pem(pem: &[u8]) -> Result<Self, TokenError> {
        Self::from_pem_for(pem, AUDIENCE)
    }

    /// From an SPKI PEM Ed25519 public key, accepting only tokens minted for
    /// `audience`.
    pub fn from_pem_for(pem: &[u8], audience: &str) -> Result<Self, TokenError> {
        DecodingKey::from_ed_pem(pem)
            .map(|key| Self {
                key,
                audience: audience.to_owned(),
            })
            .map_err(|error| TokenError::Key(error.to_string()))
    }

    /// Verify the signature, issuer, audience and expiry, and return the claims.
    pub fn verify(&self, token: &str) -> Result<TurnClaims, TokenError> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[ISSUER]);
        validation.set_audience(&[self.audience.as_str()]);
        validation.set_required_spec_claims(&["iss", "aud", "exp", "sub"]);
        validation.leeway = LEEWAY_SECS;
        let data = jsonwebtoken::decode::<TurnClaims>(token, &self.key, &validation)
            .map_err(|error| TokenError::Invalid(error.to_string()))?;
        if data.claims.sub.trim().is_empty() {
            return Err(TokenError::Invalid(
                "the token names no principal".to_owned(),
            ));
        }
        Ok(data.claims)
    }

    pub fn verify_approval(&self, token: &str) -> Result<ApprovedCall, TokenError> {
        let invalid = || TokenError::Invalid("invalid account approval".into());
        let grant: ApprovedCall = self.account_claims(token).ok_or_else(invalid)?;
        if grant.id().is_empty()
            || grant.exp != grant.iat.saturating_add(BRAIN_TTL_SECS)
            || !account_scope(&grant.owner, grant.iat, grant.exp)
            || !digest(&grant.payload_hash)
            || !digest(&grant.binding)
        {
            return Err(invalid());
        }
        Ok(grant)
    }

    pub fn verify_read_pass(&self, token: &str) -> Result<ReadPass, TokenError> {
        let invalid = || TokenError::Invalid("invalid read pass".into());
        let pass: ReadPass = self.account_claims(token).ok_or_else(invalid)?;
        if pass
            .sub
            .strip_prefix("slack-read:")
            .is_none_or(str::is_empty)
            || !is_personal_app_chat(&pass.thread_key)
            || pass.exp > pass.iat.saturating_add(TTL_SECS)
            || !account_scope(&pass.owner, pass.iat, pass.exp)
            || !digest(&pass.binding)
        {
            return Err(invalid());
        }
        Ok(pass)
    }

    fn account_claims<T: serde::de::DeserializeOwned>(&self, token: &str) -> Option<T> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[ISSUER]);
        validation.set_audience(&[AUDIENCE]);
        validation.set_required_spec_claims(&["iss", "aud", "exp", "sub"]);
        validation.leeway = 0;
        (self.audience == AUDIENCE)
            .then(|| jsonwebtoken::decode::<T>(token, &self.key, &validation).ok())?
            .map(|data| data.claims)
    }

    /// Verify a brain request token's signature, issuer, audience, issued-at
    /// bound, and expiry, and check that it was minted for `thread_key`.
    pub fn verify_brain_request(
        &self,
        token: &str,
        thread_key: &str,
    ) -> Result<BrainRequestClaims, TokenError> {
        let mut validation = Validation::new(Algorithm::EdDSA);
        validation.set_issuer(&[ISSUER]);
        validation.set_audience(&[BRAIN_AUDIENCE]);
        validation.set_required_spec_claims(&["iss", "aud", "exp"]);
        validation.leeway = LEEWAY_SECS;
        let data = jsonwebtoken::decode::<BrainRequestClaims>(token, &self.key, &validation)
            .map_err(|error| TokenError::Invalid(error.to_string()))?;
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|error| TokenError::Invalid(format!("system clock before epoch: {error}")))?
            .as_secs() as i64;
        if data.claims.iat > now + LEEWAY_SECS as i64 {
            return Err(TokenError::Invalid(
                "the token was issued in the future".to_owned(),
            ));
        }
        if data.claims.thread_key != thread_key {
            return Err(TokenError::Invalid(
                "the token was minted for another thread".to_owned(),
            ));
        }
        Ok(data.claims)
    }
}

fn is_personal_app_chat(thread: &str) -> bool {
    ThreadKey::parse(thread).ok().and_then(|key| key.app_chat()) == Some(AppChat::Personal)
}

fn is_principal(owner: &str) -> bool {
    owner.strip_prefix("prn_").is_some_and(|id| !id.is_empty())
}

/// The checks a call to a person's own account shares with a read pass.
fn account_scope(owner: &str, iat: i64, exp: i64) -> bool {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs() as i64;
    is_principal(owner) && iat <= now + LEEWAY_SECS as i64 && exp > now
}

fn digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The bearer token in an `Authorization` header value.
#[must_use]
pub fn bearer(value: &str) -> Option<&str> {
    value
        .strip_prefix("Bearer ")
        .map(str::trim)
        .filter(|token| !token.is_empty())
}

/// Key pairs for tests.
#[cfg(any(test, feature = "testing"))]
pub mod testing {
    use aws_lc_rs::{
        encoding::AsDer,
        signature::{Ed25519KeyPair, KeyPair},
    };

    fn pem(label: &str, der: &[u8]) -> String {
        use std::fmt::Write as _;
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut encoded = String::new();
        for chunk in der.chunks(3) {
            let n = chunk
                .iter()
                .enumerate()
                .fold(0u32, |n, (i, byte)| n | (u32::from(*byte) << (16 - 8 * i)));
            for i in 0..4 {
                if i <= chunk.len() {
                    encoded.push(ALPHABET[((n >> (18 - 6 * i)) & 63) as usize] as char);
                } else {
                    encoded.push('=');
                }
            }
        }
        let mut out = format!("-----BEGIN {label}-----\n");
        for line in encoded.as_bytes().chunks(64) {
            let _ = writeln!(out, "{}", std::str::from_utf8(line).expect("ascii"));
        }
        let _ = writeln!(out, "-----END {label}-----");
        out
    }

    /// A fresh (private PEM, public PEM) Ed25519 pair.
    #[must_use]
    pub fn pair() -> (String, String) {
        let pkcs8 = Ed25519KeyPair::generate_pkcs8(&aws_lc_rs::rand::SystemRandom::new())
            .expect("generate key");
        let pair = Ed25519KeyPair::from_pkcs8(pkcs8.as_ref()).expect("parse key");
        let spki = pair.public_key().as_der().expect("public key der");
        (
            pem("PRIVATE KEY", pkcs8.as_ref()),
            pem("PUBLIC KEY", spki.as_ref()),
        )
    }

    /// A fresh RS256 or ES256 key: its private PEM and its public JWK.
    #[must_use]
    pub fn jwk_pair(kid: &str, rsa: bool) -> (String, serde_json::Value) {
        use aws_lc_rs::{encoding::Pkcs8V1Der, rsa, signature};
        let url = |bytes: &[u8]| {
            let pem = pem("X", bytes).replace('+', "-").replace('/', "_");
            let lines: Vec<_> = pem.lines().collect();
            lines[1..lines.len() - 1]
                .concat()
                .trim_end_matches('=')
                .to_owned()
        };
        if rsa {
            let pair = rsa::KeyPair::generate(rsa::KeySize::Rsa2048).expect("generate key");
            let der = AsDer::<Pkcs8V1Der>::as_der(&pair).expect("private key der");
            let public = pair.public_key();
            let jwk = serde_json::json!({"kty":"RSA","kid":kid,"alg":"RS256","use":"sig",
                "n":url(public.modulus().big_endian_without_leading_zero()),
                "e":url(public.exponent().big_endian_without_leading_zero())});
            return (pem("PRIVATE KEY", der.as_ref()), jwk);
        }
        let algorithm = &signature::ECDSA_P256_SHA256_FIXED_SIGNING;
        let pair = signature::EcdsaKeyPair::generate(algorithm).expect("generate key");
        let der = pair.to_pkcs8v1().expect("private key der");
        let point = pair.public_key().as_ref();
        let jwk = serde_json::json!({"kty":"EC","crv":"P-256","kid":kid,"alg":"ES256","use":"sig",
            "x":url(&point[1..33]),"y":url(&point[33..])});
        (pem("PRIVATE KEY", der.as_ref()), jwk)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant() -> TurnGrant {
        TurnGrant {
            principal: "prn_channel".to_owned(),
            fallback_principal: None,
            requester: Some("prn_user".to_owned()),
            thread_key: "slack:T1:C1:1.2".to_owned(),
            execution_id: "exe_1".to_owned(),
            tools: ToolPolicy {
                allowlist: Some(vec!["slack".to_owned()]),
                blocklist: None,
            },
            as_of: None,
        }
    }

    fn now() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_secs() as i64
    }

    #[test]
    fn signs_and_verifies_round_trip() {
        let (private, public) = testing::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).expect("signer");
        let verifier = TurnTokenVerifier::from_pem(public.as_bytes()).expect("verifier");
        let (token, claims) = signer.sign(&grant(), now()).expect("sign");
        assert_eq!(verifier.verify(&token).expect("verify"), claims);
        assert_eq!(claims.principal(), "prn_channel");
        assert_eq!(claims.fallback_principal, None);
        assert_eq!(claims.exp - claims.iat, TTL_SECS);

        let mut with_fallback = grant();
        with_fallback.fallback_principal = Some("prn_bot".to_owned());
        with_fallback.as_of = Some("2026-06-01T00:00:00Z".to_owned());
        let (token, claims) = signer.sign(&with_fallback, now()).expect("sign");
        let verified = verifier.verify(&token).expect("verify");
        assert_eq!(verified, claims);
        assert_eq!(verified.fallback_principal.as_deref(), Some("prn_bot"));
        assert_eq!(verified.as_of.as_deref(), Some("2026-06-01T00:00:00Z"));
    }

    #[test]
    fn rejects_another_key_an_expired_token_and_tampering() {
        let (private, _) = testing::pair();
        let (_, other_public) = testing::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).expect("signer");
        let other = TurnTokenVerifier::from_pem(other_public.as_bytes()).expect("verifier");
        let (token, _) = signer.sign(&grant(), now()).expect("sign");
        assert!(other.verify(&token).is_err(), "a token from another key");

        let (private, public) = testing::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).expect("signer");
        let verifier = TurnTokenVerifier::from_pem(public.as_bytes()).expect("verifier");
        let (expired, _) = signer.sign(&grant(), now() - TTL_SECS - 120).expect("sign");
        assert!(verifier.verify(&expired).is_err(), "an expired token");

        let (token, _) = signer.sign(&grant(), now()).expect("sign");
        let mut parts: Vec<String> = token.split('.').map(str::to_owned).collect();
        parts[1] = parts[1].chars().rev().collect();
        assert!(
            verifier.verify(&parts.join(".")).is_err(),
            "a tampered token"
        );
    }

    /// Code Mode and hands tokens share a key but not an audience: each
    /// verifier, derived or loaded from the public key, accepts only its own.
    #[test]
    fn hands_and_code_mode_tokens_need_their_own_verifier() {
        let (private, public) = testing::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).expect("signer");
        let (codemode, codemode_claims) = signer.sign(&grant(), now()).expect("sign");
        let (hands, hands_claims) = signer
            .sign_for(&grant(), now(), HANDS_AUDIENCE)
            .expect("sign hands token");
        assert_eq!(hands_claims.aud, HANDS_AUDIENCE);
        assert_eq!(hands_claims.exp - hands_claims.iat, TTL_SECS);
        let codemode_verifiers = [
            signer.verifier_for(AUDIENCE),
            TurnTokenVerifier::from_pem(public.as_bytes()).expect("verifier"),
        ];
        let hands_verifiers = [
            signer.verifier_for(HANDS_AUDIENCE),
            TurnTokenVerifier::from_pem_for(public.as_bytes(), HANDS_AUDIENCE).expect("verifier"),
        ];
        for verifier in &codemode_verifiers {
            assert_eq!(verifier.verify(&codemode).expect("verify"), codemode_claims);
            assert!(verifier.verify(&hands).is_err());
        }
        for verifier in &hands_verifiers {
            assert_eq!(verifier.verify(&hands).expect("verify"), hands_claims);
            assert!(verifier.verify(&codemode).is_err());
        }
    }

    #[test]
    fn parses_bearer_headers() {
        assert_eq!(bearer("Bearer abc"), Some("abc"));
        assert_eq!(bearer("Bearer "), None);
        assert_eq!(bearer("Basic abc"), None);
    }

    #[test]
    fn brain_request_tokens_round_trip_and_do_not_cross_audiences() {
        let (private, public) = testing::pair();
        let signer = TurnTokenSigner::from_pem(private.as_bytes()).expect("signer");
        let verifier = TurnTokenVerifier::from_pem(public.as_bytes()).expect("verifier");

        let thread = "slack:T1:C1:1.2";
        let (brain_token, claims) = signer.sign_brain_request(thread, now()).expect("sign");
        assert_eq!(
            verifier
                .verify_brain_request(&brain_token, thread)
                .expect("verify"),
            claims
        );
        assert_eq!(claims.exp - claims.iat, BRAIN_TTL_SECS);

        // Wrong thread is rejected.
        assert!(
            verifier
                .verify_brain_request(&brain_token, "slack:T1:C1:other")
                .is_err()
        );
        // Expired token is rejected.
        let (expired, _) = signer
            .sign_brain_request(thread, now() - BRAIN_TTL_SECS - 120)
            .expect("sign");
        assert!(verifier.verify_brain_request(&expired, thread).is_err());
        // Future-dated iat beyond leeway is rejected.
        let (future, _) = signer
            .sign_brain_request(thread, now() + LEEWAY_SECS as i64 + 60)
            .expect("sign");
        assert!(verifier.verify_brain_request(&future, thread).is_err());

        // Cross-audience isolation: a brain request token is never a Code Mode
        // turn token, and a Code Mode turn token is never a brain request token.
        assert!(verifier.verify(&brain_token).is_err());
        let (turn_token, _) = signer.sign(&grant(), now()).expect("sign");
        assert!(verifier.verify_brain_request(&turn_token, thread).is_err());
    }
    #[test]
    fn approved_operations_are_not_turns_or_hand_leases() {
        let (pem, _) = testing::pair();
        let signer = TurnTokenSigner::from_pem(pem.as_bytes()).unwrap();
        let sign = |at| {
            signer
                .sign_approval(
                    "thread",
                    "prn_1",
                    "call",
                    &"a".repeat(64),
                    &"b".repeat(64),
                    at,
                )
                .unwrap()
        };
        let verifier = signer.verifier_for(AUDIENCE);
        let token = sign(now());
        let verified = verifier.verify_approval(&token).unwrap();
        assert_eq!(verified.id(), "call");
        assert!(verifier.verify(&token).is_err());
        assert!(
            verifier
                .verify_approval(&sign(now() - BRAIN_TTL_SECS - 1))
                .is_err()
        );
        assert!(
            verifier
                .verify_approval(&sign(now() + LEEWAY_SECS as i64 + 1_000))
                .is_err()
        );
        assert!(
            verifier
                .verify_approval(&signer.sign(&grant(), now()).unwrap().0)
                .is_err()
        );
        assert!(
            signer
                .verifier_for(HANDS_AUDIENCE)
                .verify_approval(&token)
                .is_err()
        );
        assert!(
            signer
                .verifier_for(BRAIN_AUDIENCE)
                .verify_brain_request(&token, "thread")
                .is_err()
        );
    }

    #[test]
    fn a_read_pass_is_no_other_token_and_ends_with_the_sign_in() {
        let (pem, _) = testing::pair();
        let signer = TurnTokenSigner::from_pem(pem.as_bytes()).unwrap();
        let verifier = signer.verifier_for(AUDIENCE);
        let binding = "a".repeat(64);
        let personal = "api:acl_1:p:chat";
        let sign = |owner: &str, until, at| {
            signer
                .sign_read_pass(personal, owner, "one", &binding, until, at)
                .unwrap()
        };
        let hour = now() + TTL_SECS;
        let token = sign("prn_1", i64::MAX, now());
        let pass = verifier.verify_read_pass(&token).unwrap();
        assert_eq!(pass.exp - pass.iat, TTL_SECS);
        assert_eq!((&*pass.thread_key, &*pass.owner), (personal, "prn_1"));
        let short = sign("prn_1", now() + 90, now());
        let short = verifier.verify_read_pass(&short).unwrap();
        assert!(short.exp <= now() + 90);

        for (thread, owner, id, bound) in [
            ("api:acl_1:s:chat", "prn_1", "one", binding.as_str()),
            (
                "api:acl_1:case:chat:inq_1",
                "prn_1",
                "one",
                binding.as_str(),
            ),
            ("slack:D123:1.2", "prn_1", "one", binding.as_str()),
            ("slack:C123:1.2", "prn_1", "one", binding.as_str()),
            ("wf:acl_1:p:chat", "prn_1", "one", binding.as_str()),
            ("api::p:chat", "prn_1", "one", binding.as_str()),
            ("api:acl_1:p:", "prn_1", "one", binding.as_str()),
            ("thread", "prn_1", "one", binding.as_str()),
            (personal, "someone", "one", binding.as_str()),
            (personal, "prn_", "one", binding.as_str()),
            (personal, "prn_1", "", binding.as_str()),
            (personal, "prn_1", "one", "not-a-digest"),
        ] {
            assert!(
                signer
                    .sign_read_pass(thread, owner, id, bound, hour, now())
                    .is_err(),
                "{thread} {owner} {id}"
            );
        }

        // Not a turn, a send permit, a hand lease or a request to the brain.
        assert!(verifier.verify(&token).is_err());
        assert!(verifier.verify_approval(&token).is_err());
        assert!(signer.verifier_for(HANDS_AUDIENCE).verify(&token).is_err());
        assert!(verifier.verify_brain_request(&token, personal).is_err());
        let hands = signer.verifier_for(HANDS_AUDIENCE);
        assert!(hands.verify_read_pass(&token).is_err());
        // And none of those is a read pass.
        let approval = signer
            .sign_approval(personal, "prn_1", "one", &binding, &binding, now())
            .unwrap();
        let turn = signer.sign(&grant(), now()).unwrap().0;
        let brain = signer.sign_brain_request(personal, now()).unwrap().0;
        for other in [approval, turn, brain] {
            assert!(verifier.verify_read_pass(&other).is_err());
        }

        let legacy = |thread, owner, id, bound, channel| {
            signer
                .sign_legacy_read_pass(thread, owner, id, bound, channel, hour, now())
                .unwrap()
        };
        for bad in [
            sign("prn_1", now(), now()),
            sign("prn_1", i64::MAX, now() - TTL_SECS - 1),
            sign("prn_1", hour * 2, now() + LEEWAY_SECS as i64 + 1_000),
            legacy("api:acl_1:s:chat", "prn_1", "one", &binding, None),
            legacy(
                "api:acl_1:s:chat",
                "prn_1",
                "one",
                &binding,
                Some("partner-x"),
            ),
            legacy(personal, "prn_1", "one", &binding, Some("partner-x")),
            legacy(personal, "prn_1", "one", &binding, Some("")),
            legacy("api:acl_1:case:chat:inq_1", "prn_1", "one", &binding, None),
            legacy("slack:D123:1.2", "prn_1", "one", &binding, None),
            legacy("thread", "prn_1", "one", &binding, None),
            legacy(personal, "someone", "one", &binding, None),
            legacy(personal, "prn_", "one", &binding, None),
            legacy(personal, "prn_1", "", &binding, None),
            legacy(personal, "prn_1", "one", "short", None),
        ] {
            assert!(verifier.verify_read_pass(&bad).is_err());
        }
    }
}
#[cfg(test)]
mod policy_tests {
    use super::*;

    #[test]
    fn dedicated_allowlist_replaces_legacy_and_preserves_explicit_empty() {
        for (dedicated, attio, websearch) in [
            (None, true, false),
            (Some(" websearch,mercator "), false, true),
            (Some(""), false, false),
            (Some(" , "), false, false),
        ] {
            let policy = ToolPolicy::from_env(|key| match key {
                "TOOL_ALLOWLIST" => Some("attio,linear"),
                "CENTAUR_CODEMODE_ALLOWLIST" => dedicated,
                _ => None,
            });
            assert_eq!(policy.allows("attio"), attio);
            assert_eq!(policy.allows("websearch"), websearch);
        }
    }

    #[test]
    fn blocklists_are_additive_with_or_without_an_allowlist() {
        for dedicated in [None, Some("attio,slack,websearch")] {
            let policy = ToolPolicy::from_env(|key| match key {
                "TOOL_ALLOWLIST" => Some(" , "),
                "CENTAUR_CODEMODE_ALLOWLIST" => dedicated,
                "TOOL_BLOCKLIST" => Some("attio"),
                "CENTAUR_CODEMODE_BLOCKLIST" => Some("slack"),
                _ => None,
            });
            assert!(policy.allows("websearch"));
            assert!(!policy.allows("attio"));
            assert!(!policy.allows("slack"));
        }
    }
}
