use std::{
    collections::{BTreeMap, BTreeSet},
    time::{Duration, SystemTime},
};

use async_trait::async_trait;
use centaur_iron_control::{IronControlClient, Principal};
use centaur_sandbox_core::{RepoCacheAccess, ResourceRequirements};
use k8s_openapi::{
    ByteString,
    api::core::v1::{
        Capabilities, Container, ContainerPort, EmptyDirVolumeSource, EnvVar, EnvVarSource,
        HTTPGetAction, HostPathVolumeSource, KeyToPath, LocalObjectReference,
        PersistentVolumeClaimVolumeSource, Pod, PodSecurityContext, PodSpec, Probe,
        ProjectedVolumeSource, SeccompProfile, Secret, SecretKeySelector, SecretProjection,
        SecurityContext, Toleration, Volume, VolumeMount, VolumeProjection,
    },
    apimachinery::pkg::{
        api::resource::Quantity, apis::meta::v1::ObjectMeta, util::intstr::IntOrString,
    },
};
use kube::{
    Api, Client,
    api::{DeleteParams, ListParams, Patch, PatchParams, PostParams},
};
use tokio::time::{Instant, sleep};
use tracing::{info, warn};

use crate::{
    model::{HandBox, pod_name_for_hand, secret_name_for_hand},
    store::{HandsError, HandsResult},
};

const HAND_LABEL: &str = "centaur.ai/workload";
const HAND_LABEL_VALUE: &str = "hand";
const HAND_ID_LABEL: &str = "centaur.ai/hand-id";
const MANAGED_BY_LABEL: &str = "centaur.ai/managed-by";
const MANAGED_BY_VALUE: &str = "api-rs";

/// Cluster Autoscaler treats bare pods and pods with `emptyDir` volumes as
/// unsafe to evict unless this annotation is `"true"`. Warm-pool hands set it
/// while unleased and clear/restore it when leased.
const SAFE_TO_EVICT_ANNOTATION: &str = "cluster-autoscaler.kubernetes.io/safe-to-evict";
/// Karpenter disruption-blocking annotation; held back while a hand is in the
/// warm pool and applied from `pod_annotations` once leased.
const KARPENTER_DO_NOT_DISRUPT_ANNOTATION: &str = "karpenter.sh/do-not-disrupt";

const HAND_PORT: u16 = 7070;
const HAND_HEALTH_PORT: u16 = 7071;
const PROXY_TUNNEL_PORT: u16 = 8080;
const PROXY_HEALTH_PORT: u16 = 9090;
/// Loopback only: the hand container shares the pod's network namespace and is
/// the tunnel's only client. No other pod needs to reach these listeners.
const PROXY_TUNNEL_LISTEN: &str = "127.0.0.1:8080";
/// iron-proxy's plain HTTP and HTTPS listeners default to `:80` and `:443`.
/// The hand only uses the tunnel, so keep both off the network.
const PROXY_HTTP_LISTEN: &str = "127.0.0.1:18080";
const PROXY_HTTPS_LISTEN: &str = "127.0.0.1:18443";
const PROXY_TLS_MODE: &str = "mitm";
const PROXY_TLS_CA_CERT_PATH: &str = "/etc/iron-proxy/ca.crt";
const PROXY_TLS_CA_KEY_PATH: &str = "/etc/iron-proxy/ca.key";
const PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT: &str = "120s";
const PROXY_LOG_LEVEL: &str = "info";
const PROXY_UPSTREAM_DENY_CIDRS_ENV: &str = "IRON_PROXY_UPSTREAM_DENY_CIDRS";
const HAND_TOKEN_FILE: &str = "/var/run/centaur-hand/token";
const HAND_REQUIRE_CA_ENV: &str = "CENTAUR_HAND_REQUIRE_CA";
const HAND_CA_INIT_CONTAINER_NAME: &str = "hand-ca-init";
/// Dedicated non-root UID/GID shared only by `hand-ca-init` and `iron-proxy`
/// when `HandCaMode::EphemeralPod` is active. Keeping it distinct from the
/// `hand` container (`1001:1001`) adds Unix DAC owner isolation (`0600`) on top
/// of mount-namespace separation.
const EPHEMERAL_CA_UID: i64 = 1002;
const EPHEMERAL_CA_GID: i64 = 1002;
const EPHEMERAL_CA_VOLUME_SIZE_LIMIT: &str = "1Mi";
const EPHEMERAL_PROXY_CONFIG_SIZE_LIMIT: &str = "4Mi";

/// Static POSIX shell script executed by `hand-ca-init` to mint an ephemeral
/// per-hand ECDSA P-256 MITM CA inside memory-backed `emptyDir` volumes.
///
/// The script takes zero dynamic inputs so admission policies can pin the exact
/// `command` array verbatim. Private key creation runs under `umask 077` so
/// `/etc/iron-proxy-ca/ca-key.pem` is never world- or group-readable at any
/// point, and only the public certificate is copied to `/etc/centaur-hand/ca.crt`.
pub const HAND_EPHEMERAL_CA_INIT_SCRIPT: &str = "\
set -eu
umask 077
key_file=/etc/iron-proxy-ca/ca-key.pem
cert_file=/etc/iron-proxy-ca/ca-cert.pem
hand_cert=/etc/centaur-hand/ca.crt
for p in \"$key_file\" \"$cert_file\" \"$hand_cert\"; do
  if [ -e \"$p\" ] || [ -L \"$p\" ]; then
    echo \"ephemeral CA target already exists: $p\" >&2
    exit 1
  fi
done
/usr/bin/openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -sha256 \
  -days 7 \
  -subj \"/CN=centaur-hand-ephemeral-ca\" \
  -addext \"basicConstraints=critical,CA:TRUE,pathlen:0\" \
  -addext \"keyUsage=critical,keyCertSign,cRLSign\" \
  -addext \"subjectKeyIdentifier=hash\" \
  -addext \"authorityKeyIdentifier=keyid:always\" \
  -keyout \"$key_file\" \
  -out \"$cert_file\"
chmod 0600 \"$key_file\"
chmod 0444 \"$cert_file\"
cp \"$cert_file\" \"$hand_cert\"
chmod 0444 \"$hand_cert\"
test -s \"$key_file\"
test -s \"$cert_file\"
test -s \"$hand_cert\"
test ! -e /etc/centaur-hand/ca-key.pem
";
const SANDBOX_REPO_CACHE_LABEL: &str = "centaur.sandbox_repo_cache";
const HAND_REPO_CACHE_VOLUME_NAME: &str = "repo-cache";
const HAND_REPO_CACHE_MOUNT_PATH: &str = "/home/agent/github";
/// The sidecar's management API, as for sandbox iron-proxies; the chart's
/// NetworkPolicies open the same port.
const PROXY_MANAGEMENT_PORT: u16 = 9092;

const PROXY_ACK_TIMEOUT: Duration = Duration::from_secs(10);
const PROXY_ACK_POLL_INTERVAL: Duration = Duration::from_millis(200);

/// What the pool can see of a hand's pod right now. Only `Gone` is proof that
/// the hand is unusable; `Unknown` must never destroy anything.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandObservation {
    Pending,
    Ready { pod_ip: String },
    Gone,
    Unknown(String),
}

/// The Kubernetes and iron-control operations the pool needs. Fakes in tests
/// implement this instead of talking to a cluster or the Console database.
#[async_trait]
pub trait HandInfra: Send + Sync {
    /// Register the hand's proxy and create its Secret and pod; returns the
    /// proxy id. The durable row already exists in `creating`, and a failed
    /// create leaves resources [`Self::delete_hand`] finds by the hand's label.
    /// `repo_cache` controls whether the deployment's read-only repo cache is
    /// mounted into the hand container.
    async fn create_hand(&self, id: &str, repo_cache: bool) -> HandsResult<String>;
    /// Resolve the principal's sandbox repo-cache access level from Console.
    async fn principal_repo_cache(&self, principal: &str) -> HandsResult<RepoCacheAccess>;
    async fn observe_hand(&self, id: &str) -> HandObservation;
    /// Assign the lease principal to the hand's proxy, once, and wait until
    /// the proxy reports that principal's configuration applied. No requester
    /// is ever bound: a hand serves its thread's principal for its whole life.
    async fn bind_principal(&self, hand: &HandBox, principal: &str) -> HandsResult<()>;
    async fn read_token(&self, id: &str) -> HandsResult<String>;
    async fn delete_hand(&self, id: &str, proxy_id: Option<&str>) -> HandsResult<()>;
    /// Delete hand pods, Secrets, and proxies that no row owns, once they are
    /// older than `grace`.
    async fn sweep_orphans(&self, live: &BTreeSet<String>, grace: Duration) -> HandsResult<()>;
}

/// Read-only backing volume for the deployment's local repo cache.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandRepoCacheSource {
    HostPath(String),
    PersistentVolumeClaim(String),
}

/// Resolve a principal's repo-cache access level using the same label boundary
/// regular sandboxes enforce. Unknown or absent labels fail closed to `None`.
#[must_use]
pub fn sandbox_repo_cache_access_from_principal(principal: &Principal) -> RepoCacheAccess {
    match principal
        .labels
        .get(SANDBOX_REPO_CACHE_LABEL)
        .map(|value| value.trim().to_ascii_lowercase())
    {
        Some(value) if value == "all" => RepoCacheAccess::All,
        Some(value) if value == "public" => RepoCacheAccess::Public,
        Some(_) | None => RepoCacheAccess::None,
    }
}

/// How a hand pod obtains the iron-proxy MITM CA certificate and private key.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HandCaMode {
    /// Mount pre-created cluster CA Secrets (default; preserves existing
    /// shared-CA deployment behavior unchanged).
    SharedSecret {
        ca_cert_secret_name: String,
        ca_cert_secret_key: String,
        ca_key_secret_name: String,
        ca_key_secret_key: String,
    },
    /// Generate a fresh ephemeral CA inside each hand pod via `hand-ca-init`
    /// into memory-backed `emptyDir` volumes (`medium: Memory`). The private
    /// key never enters a Kubernetes Secret, never touches node disk, and is
    /// never mounted into the `hand` container.
    EphemeralPod,
}

/// Configuration for the Kubernetes hand driver.
#[derive(Clone, Debug)]
pub struct HandK8sConfig {
    pub namespace: String,
    pub image: String,
    pub image_pull_policy: Option<String>,
    pub image_pull_secrets: Vec<String>,
    pub iron_proxy_image: String,
    pub iron_proxy_image_pull_policy: Option<String>,
    pub iron_proxy_resources: Option<ResourceRequirements>,
    /// The unprivileged runner account shared by both containers.
    pub service_account_name: String,
    pub iron_proxy_upstream_deny_cidrs: Vec<String>,
    pub ca: HandCaMode,
    /// proxy-sync base URL the sidecar pulls its configuration from.
    pub control_url: String,
    /// Principal new, unleased hands register their proxy under.
    pub bootstrap_principal: String,
    /// The hand container's resources.
    pub resources: Option<ResourceRequirements>,
    pub extra_env: BTreeMap<String, String>,
    pub node_selector: BTreeMap<String, String>,
    pub tolerations: Vec<Toleration>,
    pub runtime_class_name: Option<String>,
    pub priority_class_name: Option<String>,
    pub pod_annotations: BTreeMap<String, String>,
    /// Optional read-only repo-cache volume mounted only on `repo_cache: all`
    /// hands.
    pub repo_cache: Option<HandRepoCacheSource>,
}

/// Kubernetes-backed hand lifecycle and iron-control proxy binding.
pub struct KubernetesHandInfra {
    client: Client,
    iron_control: IronControlClient,
    config: HandK8sConfig,
    /// For the sidecars' management APIs, in-cluster and never proxied.
    management: reqwest::Client,
}

impl KubernetesHandInfra {
    #[must_use]
    pub fn new(client: Client, iron_control: IronControlClient, config: HandK8sConfig) -> Self {
        let management = reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap_or_default();
        Self {
            client,
            iron_control,
            config,
            management,
        }
    }

    /// One value from a hand's Secret.
    async fn secret_value(&self, id: &str, key: &str) -> HandsResult<String> {
        self.secrets()
            .get(&secret_name_for_hand(id))
            .await
            .map_err(|error| backend("read hand Secret", error))?
            .data
            .as_ref()
            .and_then(|data| data.get(key))
            .map(|value| String::from_utf8_lossy(&value.0).into_owned())
            .filter(|value| !value.is_empty())
            .ok_or_else(|| HandsError::Backend(format!("hand Secret has no {key}")))
    }

    fn pods(&self) -> Api<Pod> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn secrets(&self) -> Api<Secret> {
        Api::namespaced(self.client.clone(), &self.config.namespace)
    }

    fn labels(id: &str) -> BTreeMap<String, String> {
        BTreeMap::from([
            (MANAGED_BY_LABEL.to_owned(), MANAGED_BY_VALUE.to_owned()),
            (HAND_LABEL.to_owned(), HAND_LABEL_VALUE.to_owned()),
            (HAND_ID_LABEL.to_owned(), id.to_owned()),
        ])
    }
}

#[async_trait]
impl HandInfra for KubernetesHandInfra {
    async fn create_hand(&self, id: &str, repo_cache: bool) -> HandsResult<String> {
        if repo_cache && self.config.repo_cache.is_none() {
            return Err(HandsError::Backend(
                "hand repo cache requested but not configured".to_owned(),
            ));
        }
        let labels = Self::labels(id);
        let proxy = self
            .iron_control
            .create_proxy(id, &self.config.bootstrap_principal, None, labels.clone())
            .await
            .map_err(|error| HandsError::Backend(format!("register hand proxy: {error}")))?;
        let proxy_token = proxy.token.clone().ok_or_else(|| {
            HandsError::Backend("iron-control create proxy returned no token".to_owned())
        })?;
        let pod_name = pod_name_for_hand(id);
        let secret_name = secret_name_for_hand(id);
        let management_api_key = format!("mgmt-{}", uuid::Uuid::new_v4().simple());
        let hand_token = format!("hnd_{}", uuid::Uuid::new_v4().simple());

        let data = BTreeMap::from([
            (
                "token".to_owned(),
                ByteString(hand_token.as_bytes().to_vec()),
            ),
            (
                "proxy-token".to_owned(),
                ByteString(proxy_token.as_bytes().to_vec()),
            ),
            (
                "management-api-key".to_owned(),
                ByteString(management_api_key.as_bytes().to_vec()),
            ),
        ]);

        let secret = Secret {
            metadata: ObjectMeta {
                name: Some(secret_name.clone()),
                labels: Some(labels.clone()),
                ..Default::default()
            },
            data: Some(data),
            type_: Some("Opaque".to_owned()),
            ..Default::default()
        };
        if let Err(error) = self.secrets().create(&PostParams::default(), &secret).await {
            return Err(backend("create hand Secret", error));
        }

        let pod = build_hand_pod(&self.config, &pod_name, &secret_name, &labels, repo_cache);
        if let Err(error) = self.pods().create(&PostParams::default(), &pod).await {
            let _ = self
                .secrets()
                .delete(&secret_name, &DeleteParams::default())
                .await;
            return Err(backend("create hand pod", error));
        }
        // The Secret is deleted with the hand, and the orphan sweep removes
        // one whose row is gone, so it needs no owner reference.
        Ok(proxy.id)
    }

    async fn principal_repo_cache(&self, principal: &str) -> HandsResult<RepoCacheAccess> {
        if principal == self.config.bootstrap_principal {
            return Ok(RepoCacheAccess::None);
        }
        let record = self
            .iron_control
            .get_principal(principal)
            .await
            .map_err(|error| HandsError::Backend(format!("lookup hand principal: {error}")))?;
        if record.id == self.config.bootstrap_principal
            || record.foreign_id.as_deref() == Some(self.config.bootstrap_principal.as_str())
        {
            return Ok(RepoCacheAccess::None);
        }
        Ok(sandbox_repo_cache_access_from_principal(&record))
    }

    async fn observe_hand(&self, id: &str) -> HandObservation {
        let pod = match self.pods().get(&pod_name_for_hand(id)).await {
            Ok(pod) => pod,
            Err(error) if is_not_found(&error) => return HandObservation::Gone,
            Err(error) => return HandObservation::Unknown(format!("get hand pod: {error}")),
        };
        if pod.metadata.deletion_timestamp.is_some() {
            return HandObservation::Gone;
        }
        let Some(status) = pod.status else {
            return HandObservation::Pending;
        };
        if status.phase.as_deref().is_some_and(|phase| {
            phase.eq_ignore_ascii_case("failed") || phase.eq_ignore_ascii_case("succeeded")
        }) {
            return HandObservation::Gone;
        }
        // Hand pods never restart a container (`restartPolicy: Never`), so a
        // failed init container or terminated hand/iron-proxy container is
        // permanent: without the CA or proxy the pod is never Ready again, and
        // without the hand nothing serves the brain. Either way the hand is gone.
        if any_init_container_failed(&status) || any_container_terminated(&status) {
            return HandObservation::Gone;
        }
        let ready = status.conditions.as_ref().is_some_and(|conditions| {
            conditions
                .iter()
                .any(|condition| condition.type_ == "Ready" && condition.status == "True")
        });
        let pod_ip = status.pod_ip.filter(|ip| !ip.trim().is_empty());
        match (ready, pod_ip) {
            (true, Some(pod_ip)) => HandObservation::Ready { pod_ip },
            _ => HandObservation::Pending,
        }
    }

    async fn bind_principal(&self, hand: &HandBox, principal: &str) -> HandsResult<()> {
        let proxy_id = hand
            .iron_proxy_id
            .as_deref()
            .ok_or_else(|| HandsError::Backend("hand has no iron-proxy".to_owned()))?;
        let pod_name = pod_name_for_hand(&hand.id);
        let patch = lease_pod_annotation_patch(&self.config.pod_annotations);
        self.pods()
            .patch(&pod_name, &PatchParams::default(), &Patch::Merge(&patch))
            .await
            .map_err(|error| backend("patch hand pod annotations for lease", error))?;
        let labels = Self::labels(&hand.id);
        self.iron_control
            .assign_proxy_principal(proxy_id, principal, None, &labels)
            .await
            .map_err(|error| {
                HandsError::Backend(format!("assign hand proxy principal: {error}"))
            })?;
        self.wait_for_proxy_principal_applied(hand, principal).await
    }

    async fn read_token(&self, id: &str) -> HandsResult<String> {
        self.secret_value(id, "token").await
    }

    async fn delete_hand(&self, id: &str, proxy_id: Option<&str>) -> HandsResult<()> {
        let mut failures = Vec::new();
        // A crash between registering the proxy and recording its id leaves a
        // row that does not know it; find it by the hand's label instead.
        let proxy_ids = match proxy_id {
            Some(proxy_id) => vec![proxy_id.to_owned()],
            None => {
                let labels = BTreeMap::from([(HAND_ID_LABEL.to_owned(), id.to_owned())]);
                match self.iron_control.list_proxies_by_labels(&labels).await {
                    Ok(proxies) => proxies.into_iter().map(|proxy| proxy.id).collect(),
                    Err(error) => {
                        failures.push(format!("list hand proxies: {error}"));
                        Vec::new()
                    }
                }
            }
        };
        for proxy_id in proxy_ids {
            match self.iron_control.delete_proxy(&proxy_id).await {
                Ok(()) => {}
                Err(error) if error.is_not_found() => {}
                Err(error) => failures.push(format!("delete proxy {proxy_id}: {error}")),
            }
        }
        let pod_name = pod_name_for_hand(id);
        match self
            .pods()
            .delete(&pod_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => failures.push(format!("delete pod {pod_name}: {error}")),
        }
        let secret_name = secret_name_for_hand(id);
        match self
            .secrets()
            .delete(&secret_name, &DeleteParams::default())
            .await
        {
            Ok(_) => {}
            Err(error) if is_not_found(&error) => {}
            Err(error) => failures.push(format!("delete Secret {secret_name}: {error}")),
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(HandsError::Backend(failures.join("; ")))
        }
    }

    /// Delete hand pods, Secrets, and proxies that no row owns once they are
    /// older than `grace`. Each kind is swept on its own, by its own labels;
    /// objects already being deleted are left alone.
    async fn sweep_orphans(&self, live: &BTreeSet<String>, grace: Duration) -> HandsResult<()> {
        let now = SystemTime::now();
        let orphan = |metadata: &ObjectMeta| -> Option<(String, String)> {
            let id = metadata.labels.as_ref()?.get(HAND_ID_LABEL)?.clone();
            let name = metadata.name.clone()?;
            (metadata.deletion_timestamp.is_none()
                && !live.contains(&id)
                && old_enough(metadata, now, grace))
            .then_some((id, name))
        };
        let selector = ListParams::default().labels(&format!("{HAND_LABEL}={HAND_LABEL_VALUE}"));

        let pods = self
            .pods()
            .list(&selector)
            .await
            .map_err(|error| backend("list hand pods", error))?;
        for (id, name) in pods.items.iter().filter_map(|pod| orphan(&pod.metadata)) {
            match self.pods().delete(&name, &DeleteParams::default()).await {
                Ok(_) => info!(%id, %name, "deleted orphaned hand pod"),
                Err(error) if is_not_found(&error) => {}
                Err(error) => warn!(%name, %error, "failed to delete orphaned hand pod"),
            }
        }

        let secrets = self
            .secrets()
            .list(&selector)
            .await
            .map_err(|error| backend("list hand Secrets", error))?;
        for (id, name) in secrets
            .items
            .iter()
            .filter_map(|secret| orphan(&secret.metadata))
        {
            match self.secrets().delete(&name, &DeleteParams::default()).await {
                Ok(_) => info!(%id, %name, "deleted orphaned hand Secret"),
                Err(error) if is_not_found(&error) => {}
                Err(error) => warn!(%name, %error, "failed to delete orphaned hand Secret"),
            }
        }

        let proxy_labels = BTreeMap::from([(HAND_LABEL.to_owned(), HAND_LABEL_VALUE.to_owned())]);
        let proxies = match self
            .iron_control
            .list_proxies_by_labels(&proxy_labels)
            .await
        {
            Ok(proxies) => proxies,
            Err(error) => {
                warn!(%error, "failed to list hand proxies for orphan sweep");
                return Ok(());
            }
        };
        for proxy in proxies {
            let Some(id) = proxy.labels.get(HAND_ID_LABEL) else {
                continue;
            };
            let old_enough = proxy
                .created_at
                .is_some_and(|created| older_than(created.assume_utc(), now, grace));
            if live.contains(id) || !old_enough {
                continue;
            }
            match self.iron_control.delete_proxy(&proxy.id).await {
                Ok(()) => info!(%id, proxy_id = %proxy.id, "deleted orphaned hand proxy"),
                Err(error) if error.is_not_found() => {}
                Err(error) => {
                    warn!(%id, proxy_id = %proxy.id, %error, "failed to delete orphaned hand proxy")
                }
            }
        }
        Ok(())
    }
}

fn build_hand_pod(
    config: &HandK8sConfig,
    pod_name: &str,
    secret_name: &str,
    labels: &BTreeMap<String, String>,
    repo_cache: bool,
) -> Pod {
    let annotations = warm_pod_annotations(&config.pod_annotations);
    let repo_cache_source = repo_cache.then_some(config.repo_cache.as_ref()).flatten();
    let mut volumes = vec![secret_volume(
        "hand-token",
        secret_name,
        &[KeyToPath {
            key: "token".to_owned(),
            path: "token".to_owned(),
            ..Default::default()
        }],
    )];
    let init_containers = match &config.ca {
        HandCaMode::SharedSecret {
            ca_cert_secret_name,
            ca_cert_secret_key,
            ca_key_secret_name,
            ca_key_secret_key,
        } => {
            // The CA comes straight from the deployment's CA Secrets:
            // the hand container sees only the certificate, and the
            // key never leaves the proxy container or gets copied.
            volumes.extend([
                secret_volume(
                    "hand-ca",
                    ca_cert_secret_name,
                    &[KeyToPath {
                        key: ca_cert_secret_key.clone(),
                        path: "ca.crt".to_owned(),
                        ..Default::default()
                    }],
                ),
                empty_dir_volume("iron-proxy-config"),
                empty_dir_volume("iron-proxy-certs"),
                Volume {
                    name: "iron-proxy-ca".to_owned(),
                    projected: Some(ProjectedVolumeSource {
                        sources: Some(vec![
                            secret_projection(
                                ca_cert_secret_name,
                                ca_cert_secret_key,
                                "ca-cert.pem",
                            ),
                            secret_projection(ca_key_secret_name, ca_key_secret_key, "ca-key.pem"),
                        ]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            ]);
            None
        }
        HandCaMode::EphemeralPod => {
            // Every volume holding the ephemeral CA key (including
            // `iron-proxy-config`, where iron-proxy's entrypoint copies
            // `ca.key`) is backed strictly by tmpfs (`medium: Memory`).
            volumes.extend([
                memory_empty_dir_volume("hand-ca", EPHEMERAL_CA_VOLUME_SIZE_LIMIT),
                memory_empty_dir_volume("iron-proxy-config", EPHEMERAL_PROXY_CONFIG_SIZE_LIMIT),
                memory_empty_dir_volume("iron-proxy-certs", EPHEMERAL_CA_VOLUME_SIZE_LIMIT),
                memory_empty_dir_volume("iron-proxy-ca", EPHEMERAL_CA_VOLUME_SIZE_LIMIT),
            ]);
            Some(vec![hand_ca_init_container(config)])
        }
    };
    if let Some(source) = repo_cache_source {
        volumes.push(repo_cache_volume(source));
    }
    Pod {
        metadata: ObjectMeta {
            name: Some(pod_name.to_owned()),
            labels: Some(labels.clone()),
            annotations: Some(annotations),
            ..Default::default()
        },
        spec: Some(PodSpec {
            automount_service_account_token: Some(false),
            service_account_name: Some(config.service_account_name.clone()),
            share_process_namespace: Some(false),
            restart_policy: Some("Never".to_owned()),
            image_pull_secrets: (!config.image_pull_secrets.is_empty()).then(|| {
                config
                    .image_pull_secrets
                    .iter()
                    .map(|name| LocalObjectReference { name: name.clone() })
                    .collect()
            }),
            node_selector: (!config.node_selector.is_empty()).then(|| config.node_selector.clone()),
            tolerations: (!config.tolerations.is_empty()).then(|| config.tolerations.clone()),
            runtime_class_name: clean(config.runtime_class_name.as_deref()),
            priority_class_name: clean(config.priority_class_name.as_deref()),
            security_context: Some(PodSecurityContext {
                fs_group: Some(1001),
                fs_group_change_policy: Some("OnRootMismatch".to_owned()),
                ..Default::default()
            }),
            init_containers,
            containers: vec![
                hand_container(config, repo_cache_source.is_some()),
                proxy_container(config, secret_name),
            ],
            volumes: Some(volumes),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn hand_ca_init_container(config: &HandK8sConfig) -> Container {
    Container {
        name: HAND_CA_INIT_CONTAINER_NAME.to_owned(),
        image: Some(config.image.clone()),
        image_pull_policy: config.image_pull_policy.clone(),
        command: Some(vec![
            "/bin/sh".to_owned(),
            "-ec".to_owned(),
            HAND_EPHEMERAL_CA_INIT_SCRIPT.to_owned(),
        ]),
        resources: Some(k8s_openapi::api::core::v1::ResourceRequirements {
            claims: None,
            requests: Some(BTreeMap::from([
                ("cpu".to_owned(), Quantity("50m".to_owned())),
                ("memory".to_owned(), Quantity("64Mi".to_owned())),
            ])),
            limits: Some(BTreeMap::from([
                ("cpu".to_owned(), Quantity("200m".to_owned())),
                ("memory".to_owned(), Quantity("128Mi".to_owned())),
            ])),
        }),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".to_owned()]),
                ..Default::default()
            }),
            read_only_root_filesystem: Some(true),
            run_as_group: Some(EPHEMERAL_CA_GID),
            run_as_non_root: Some(true),
            run_as_user: Some(EPHEMERAL_CA_UID),
            seccomp_profile: Some(SeccompProfile {
                type_: "RuntimeDefault".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        volume_mounts: Some(vec![
            volume_mount("iron-proxy-ca", "/etc/iron-proxy-ca", false),
            volume_mount("hand-ca", "/etc/centaur-hand", false),
        ]),
        ..Default::default()
    }
}

fn hand_container(config: &HandK8sConfig, mount_repo_cache: bool) -> Container {
    let proxy_url = format!("http://127.0.0.1:{PROXY_TUNNEL_PORT}");
    let mut env_vars = BTreeMap::new();
    for (name, value) in [
        ("CENTAUR_HAND_LISTEN", format!("0.0.0.0:{HAND_PORT}")),
        (
            "CENTAUR_HAND_HEALTH_LISTEN",
            format!("0.0.0.0:{HAND_HEALTH_PORT}"),
        ),
        ("CENTAUR_HAND_TOKEN_FILE", HAND_TOKEN_FILE.to_owned()),
        ("CENTAUR_HAND_WORKSPACE", "/home/agent/workspace".to_owned()),
        ("HTTP_PROXY", proxy_url.clone()),
        ("HTTPS_PROXY", proxy_url.clone()),
        ("http_proxy", proxy_url.clone()),
        ("https_proxy", proxy_url),
        ("NO_PROXY", "localhost,127.0.0.1".to_owned()),
        ("no_proxy", "localhost,127.0.0.1".to_owned()),
    ] {
        env_vars.insert(name.to_owned(), env(name, &value));
    }
    for (name, value) in &config.extra_env {
        env_vars.insert(name.clone(), env(name, value));
    }
    if matches!(config.ca, HandCaMode::EphemeralPod) {
        env_vars.insert(
            HAND_REQUIRE_CA_ENV.to_owned(),
            env(HAND_REQUIRE_CA_ENV, "true"),
        );
    }
    let mut volume_mounts = vec![
        volume_mount("hand-token", "/var/run/centaur-hand", true),
        volume_mount("hand-ca", "/etc/centaur-hand", true),
    ];
    if mount_repo_cache {
        volume_mounts.push(volume_mount(
            HAND_REPO_CACHE_VOLUME_NAME,
            HAND_REPO_CACHE_MOUNT_PATH,
            true,
        ));
    }
    Container {
        name: "hand".to_owned(),
        image: Some(config.image.clone()),
        image_pull_policy: config.image_pull_policy.clone(),
        env: Some(env_vars.into_values().collect()),
        ports: Some(vec![
            container_port("hand", HAND_PORT),
            container_port("health", HAND_HEALTH_PORT),
        ]),
        readiness_probe: Some(Probe {
            http_get: Some(HTTPGetAction {
                path: Some("/healthz".to_owned()),
                port: IntOrString::Int(i32::from(HAND_HEALTH_PORT)),
                ..Default::default()
            }),
            period_seconds: Some(2),
            failure_threshold: Some(30),
            ..Default::default()
        }),
        security_context: Some(SecurityContext {
            allow_privilege_escalation: Some(false),
            capabilities: Some(Capabilities {
                drop: Some(vec!["ALL".to_owned()]),
                ..Default::default()
            }),
            run_as_group: Some(1001),
            run_as_non_root: Some(true),
            run_as_user: Some(1001),
            seccomp_profile: Some(SeccompProfile {
                type_: "RuntimeDefault".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        }),
        volume_mounts: Some(volume_mounts),
        resources: config.resources.as_ref().and_then(container_resources),
        ..Default::default()
    }
}

fn proxy_container(config: &HandK8sConfig, secret_name: &str) -> Container {
    let mut env_vars = BTreeMap::new();
    env_vars.insert(
        "IRON_MANAGEMENT_API_KEY".to_owned(),
        secret_env(secret_name, "management-api-key", "IRON_MANAGEMENT_API_KEY"),
    );
    env_vars.insert(
        "IRON_MANAGEMENT_LISTEN".to_owned(),
        env(
            "IRON_MANAGEMENT_LISTEN",
            &format!(":{}", PROXY_MANAGEMENT_PORT),
        ),
    );
    env_vars.insert(
        "IRON_CONTROL_PLANE_URL".to_owned(),
        env("IRON_CONTROL_PLANE_URL", &config.control_url),
    );
    env_vars.insert(
        "IRON_PROXY_TOKEN".to_owned(),
        secret_env(secret_name, "proxy-token", "IRON_PROXY_TOKEN"),
    );
    for (name, value) in [
        ("IRON_PROXY_TUNNEL_LISTEN", PROXY_TUNNEL_LISTEN.to_owned()),
        ("IRON_PROXY_HTTP_LISTEN", PROXY_HTTP_LISTEN.to_owned()),
        ("IRON_PROXY_HTTPS_LISTEN", PROXY_HTTPS_LISTEN.to_owned()),
        (
            "IRON_PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT",
            PROXY_UPSTREAM_RESPONSE_HEADER_TIMEOUT.to_owned(),
        ),
        // The hand resolves names through cluster DNS and reaches the
        // proxy through HTTP(S)_PROXY; the sidecar serves no DNS.
        ("IRON_DNS_ENABLED", "false".to_owned()),
        ("IRON_TLS_MODE", PROXY_TLS_MODE.to_owned()),
        ("IRON_TLS_CA_CERT", PROXY_TLS_CA_CERT_PATH.to_owned()),
        ("IRON_TLS_CA_KEY", PROXY_TLS_CA_KEY_PATH.to_owned()),
        ("IRON_LOG_LEVEL", PROXY_LOG_LEVEL.to_owned()),
    ] {
        env_vars.insert(name.to_owned(), env(name, &value));
    }
    if !config.iron_proxy_upstream_deny_cidrs.is_empty() {
        env_vars.insert(
            PROXY_UPSTREAM_DENY_CIDRS_ENV.to_owned(),
            env(
                PROXY_UPSTREAM_DENY_CIDRS_ENV,
                &config.iron_proxy_upstream_deny_cidrs.join(","),
            ),
        );
    }
    // The hand's proxy only needs its own control credentials and CA.
    // Never import the sandbox proxy's Secret bundles or provider settings.
    Container {
        name: "iron-proxy".to_owned(),
        image: Some(config.iron_proxy_image.clone()),
        image_pull_policy: config.iron_proxy_image_pull_policy.clone(),
        env: Some(env_vars.into_values().collect()),
        resources: config
            .iron_proxy_resources
            .as_ref()
            .and_then(container_resources),
        ports: Some(vec![
            container_port("management", PROXY_MANAGEMENT_PORT),
            container_port("health", PROXY_HEALTH_PORT),
        ]),
        readiness_probe: Some(proxy_health_probe(Some(1), Some(150))),
        liveness_probe: Some(proxy_health_probe(None, None)),
        security_context: Some(match config.ca {
            HandCaMode::SharedSecret { .. } => SecurityContext {
                allow_privilege_escalation: Some(false),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    ..Default::default()
                }),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            HandCaMode::EphemeralPod => SecurityContext {
                allow_privilege_escalation: Some(false),
                capabilities: Some(Capabilities {
                    drop: Some(vec!["ALL".to_owned()]),
                    ..Default::default()
                }),
                run_as_group: Some(EPHEMERAL_CA_GID),
                run_as_non_root: Some(true),
                run_as_user: Some(EPHEMERAL_CA_UID),
                seccomp_profile: Some(SeccompProfile {
                    type_: "RuntimeDefault".to_owned(),
                    ..Default::default()
                }),
                ..Default::default()
            },
        }),
        volume_mounts: Some(vec![
            volume_mount("iron-proxy-config", "/etc/iron-proxy", false),
            volume_mount("iron-proxy-certs", "/certs", false),
            volume_mount("iron-proxy-ca", "/etc/iron-proxy-ca", true),
        ]),
        ..Default::default()
    }
}

fn repo_cache_volume(source: &HandRepoCacheSource) -> Volume {
    match source {
        HandRepoCacheSource::HostPath(path) => Volume {
            name: HAND_REPO_CACHE_VOLUME_NAME.to_owned(),
            host_path: Some(HostPathVolumeSource {
                path: path.clone(),
                ..Default::default()
            }),
            ..Default::default()
        },
        HandRepoCacheSource::PersistentVolumeClaim(claim_name) => Volume {
            name: HAND_REPO_CACHE_VOLUME_NAME.to_owned(),
            persistent_volume_claim: Some(PersistentVolumeClaimVolumeSource {
                claim_name: claim_name.clone(),
                read_only: Some(true),
            }),
            ..Default::default()
        },
    }
}

impl KubernetesHandInfra {
    /// Wait until the hand's sidecar reports the lease principal as its
    /// applied configuration. A hand is bound exactly once, away from the
    /// bootstrap principal, so the proxy reporting `principal` is proof it
    /// synced after the assignment. Each poll also asks it to sync now.
    async fn wait_for_proxy_principal_applied(
        &self,
        hand: &HandBox,
        principal: &str,
    ) -> HandsResult<()> {
        let pod_ip = hand
            .pod_ip
            .as_deref()
            .ok_or_else(|| HandsError::Backend(format!("hand {} has no pod IP", hand.id)))?;
        let host = if pod_ip.contains(':') {
            format!("[{pod_ip}]")
        } else {
            pod_ip.to_owned()
        };
        let base_url = format!("http://{host}:{}", PROXY_MANAGEMENT_PORT);
        let api_key = self.secret_value(&hand.id, "management-api-key").await?;
        let started = Instant::now();
        loop {
            let applied = match self
                .management
                .get(format!("{base_url}/v1/status"))
                .bearer_auth(&api_key)
                .send()
                .await
            {
                Ok(response) if response.status().is_success() => response
                    .json::<ProxyStatus>()
                    .await
                    .is_ok_and(|status| status.synced_once && status.principal_id == principal),
                _ => false,
            };
            if applied {
                info!(
                    hand_id = %hand.id,
                    principal,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "hand iron-proxy applied the lease principal"
                );
                return Ok(());
            }
            if started.elapsed() >= PROXY_ACK_TIMEOUT {
                return Err(HandsError::Backend(format!(
                    "hand {} iron-proxy did not apply the lease principal in time",
                    hand.id
                )));
            }
            let _ = self
                .management
                .post(format!("{base_url}/v1/sync"))
                .bearer_auth(&api_key)
                .send()
                .await;
            sleep(PROXY_ACK_POLL_INTERVAL).await;
        }
    }
}

/// The part of the sidecar's `/v1/status` the binding barrier reads.
#[derive(serde::Deserialize)]
struct ProxyStatus {
    #[serde(default)]
    principal_id: String,
    #[serde(default)]
    synced_once: bool,
}

fn old_enough(metadata: &ObjectMeta, now: SystemTime, grace: Duration) -> bool {
    let Some(created) = &metadata.creation_timestamp else {
        return false;
    };
    now.duration_since(SystemTime::from(created.0))
        .is_ok_and(|age| age >= grace)
}

fn older_than(created: time::OffsetDateTime, now: SystemTime, grace: Duration) -> bool {
    now.duration_since(SystemTime::from(created))
        .is_ok_and(|age| age >= grace)
}

fn is_not_found(error: &kube::Error) -> bool {
    matches!(error, kube::Error::Api(api_error) if api_error.code == 404)
}

fn backend(operation: &str, error: impl std::fmt::Display) -> HandsError {
    HandsError::Backend(format!("{operation}: {error}"))
}

fn clean(value: Option<&str>) -> Option<String> {
    value
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
}

fn env(name: &str, value: &str) -> EnvVar {
    EnvVar {
        name: name.to_owned(),
        value: Some(value.to_owned()),
        ..Default::default()
    }
}

fn secret_env(secret_name: &str, key: &str, name: &str) -> EnvVar {
    EnvVar {
        name: name.to_owned(),
        value_from: Some(EnvVarSource {
            secret_key_ref: Some(SecretKeySelector {
                name: secret_name.to_owned(),
                key: key.to_owned(),
                optional: Some(false),
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn container_port(name: &str, port: u16) -> ContainerPort {
    ContainerPort {
        name: Some(name.to_owned()),
        container_port: i32::from(port),
        ..Default::default()
    }
}

fn proxy_health_probe(period_seconds: Option<i32>, failure_threshold: Option<i32>) -> Probe {
    Probe {
        http_get: Some(HTTPGetAction {
            path: Some("/healthz".to_owned()),
            port: IntOrString::Int(i32::from(PROXY_HEALTH_PORT)),
            ..Default::default()
        }),
        period_seconds,
        failure_threshold,
        ..Default::default()
    }
}

fn container_resources(
    resources: &ResourceRequirements,
) -> Option<k8s_openapi::api::core::v1::ResourceRequirements> {
    (!resources.is_empty()).then(|| k8s_openapi::api::core::v1::ResourceRequirements {
        claims: None,
        limits: (!resources.limits.is_empty()).then(|| {
            resources
                .limits
                .iter()
                .map(|(name, quantity)| (name.clone(), Quantity(quantity.clone())))
                .collect()
        }),
        requests: (!resources.requests.is_empty()).then(|| {
            resources
                .requests
                .iter()
                .map(|(name, quantity)| (name.clone(), Quantity(quantity.clone())))
                .collect()
        }),
    })
}

fn volume_mount(name: &str, mount_path: &str, read_only: bool) -> VolumeMount {
    VolumeMount {
        name: name.to_owned(),
        mount_path: mount_path.to_owned(),
        read_only: read_only.then_some(true),
        ..Default::default()
    }
}

fn empty_dir_volume(name: &str) -> Volume {
    Volume {
        name: name.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource::default()),
        ..Default::default()
    }
}

fn memory_empty_dir_volume(name: &str, size_limit: &str) -> Volume {
    Volume {
        name: name.to_owned(),
        empty_dir: Some(EmptyDirVolumeSource {
            medium: Some("Memory".to_owned()),
            size_limit: Some(Quantity(size_limit.to_owned())),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn secret_volume(name: &str, secret_name: &str, items: &[KeyToPath]) -> Volume {
    Volume {
        name: name.to_owned(),
        secret: Some(k8s_openapi::api::core::v1::SecretVolumeSource {
            secret_name: Some(secret_name.to_owned()),
            items: Some(items.to_vec()),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn secret_projection(secret_name: &str, key: &str, path: &str) -> VolumeProjection {
    VolumeProjection {
        secret: Some(SecretProjection {
            name: secret_name.to_owned(),
            items: Some(vec![KeyToPath {
                key: key.to_owned(),
                path: path.to_owned(),
                ..Default::default()
            }]),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// Annotations for an unleased warm-pool hand pod: keeps non-autoscaler
/// operator annotations, omits `karpenter.sh/do-not-disrupt`, and marks the
/// pod `cluster-autoscaler.kubernetes.io/safe-to-evict: "true"` so autoscalers
/// can consolidate idle warm-pool nodes.
fn warm_pod_annotations(configured: &BTreeMap<String, String>) -> BTreeMap<String, String> {
    let mut annotations = configured.clone();
    annotations.remove(KARPENTER_DO_NOT_DISRUPT_ANNOTATION);
    annotations.insert(SAFE_TO_EVICT_ANNOTATION.to_owned(), "true".to_owned());
    annotations
}

/// Merge patch applied to a hand pod when it transitions from the warm pool to
/// a lease: removes `safe-to-evict: "true"` (or restores the operator's
/// configured value) and applies `karpenter.sh/do-not-disrupt` if configured.
fn lease_pod_annotation_patch(configured: &BTreeMap<String, String>) -> serde_json::Value {
    let mut annotations = serde_json::Map::new();
    match configured.get(SAFE_TO_EVICT_ANNOTATION) {
        Some(value) => {
            annotations.insert(
                SAFE_TO_EVICT_ANNOTATION.to_owned(),
                serde_json::Value::String(value.clone()),
            );
        }
        None => {
            annotations.insert(SAFE_TO_EVICT_ANNOTATION.to_owned(), serde_json::Value::Null);
        }
    }
    if let Some(value) = configured.get(KARPENTER_DO_NOT_DISRUPT_ANNOTATION) {
        annotations.insert(
            KARPENTER_DO_NOT_DISRUPT_ANNOTATION.to_owned(),
            serde_json::Value::String(value.clone()),
        );
    }
    serde_json::json!({
        "metadata": {
            "annotations": annotations,
        }
    })
}

/// Whether any init container of the pod terminated with a non-zero exit code.
fn any_init_container_failed(status: &k8s_openapi::api::core::v1::PodStatus) -> bool {
    status
        .init_container_statuses
        .as_ref()
        .is_some_and(|statuses| {
            statuses.iter().any(|container| {
                container.state.as_ref().is_some_and(|state| {
                    state
                        .terminated
                        .as_ref()
                        .is_some_and(|terminated| terminated.exit_code != 0)
                })
            })
        })
}

/// Whether any container of the pod has terminated.
fn any_container_terminated(status: &k8s_openapi::api::core::v1::PodStatus) -> bool {
    status.container_statuses.as_ref().is_some_and(|statuses| {
        statuses.iter().any(|container| {
            container
                .state
                .as_ref()
                .is_some_and(|state| state.terminated.is_some())
        })
    })
}

#[cfg(test)]
mod tests {

    #[test]
    fn a_terminated_sidecar_makes_the_hand_gone() {
        use k8s_openapi::api::core::v1::{
            ContainerState, ContainerStateRunning, ContainerStateTerminated, ContainerStatus,
            PodStatus,
        };
        let container = |name: &str, terminated: bool| ContainerStatus {
            name: name.to_owned(),
            state: Some(ContainerState {
                running: (!terminated).then(ContainerStateRunning::default),
                terminated: terminated.then(|| ContainerStateTerminated {
                    exit_code: 137,
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let status = |statuses| PodStatus {
            container_statuses: Some(statuses),
            ..Default::default()
        };
        assert!(!any_container_terminated(&status(vec![
            container("hand", false),
            container("iron-proxy", false),
        ])));
        assert!(any_container_terminated(&status(vec![
            container("hand", false),
            container("iron-proxy", true),
        ])));
        assert!(any_container_terminated(&status(vec![
            container("hand", true),
            container("iron-proxy", false),
        ])));
    }
    use super::*;
    use crate::model::new_hand_id;

    #[test]
    fn hand_ids_become_dns_label_safe_pod_names() {
        let id = new_hand_id();
        let pod = pod_name_for_hand(&id);
        assert!(id.starts_with("hnd_"));
        assert!(pod.starts_with("hand-hnd-"));
        assert!(!pod.contains('_'));
        assert!(pod.len() <= 63);
        assert_eq!(secret_name_for_hand(&id), format!("{pod}-secret"));
    }

    #[test]
    fn pod_name_keeps_spaces_out_of_label_values() {
        let id = new_hand_id();
        let labels = KubernetesHandInfra::labels(&id);
        assert_eq!(labels.get(HAND_ID_LABEL), Some(&id));
    }

    #[test]
    fn warm_pool_hands_are_safe_to_evict_and_leased_hands_restore_protection() {
        let empty = BTreeMap::new();
        let warm_default = warm_pod_annotations(&empty);
        assert_eq!(
            warm_default
                .get(SAFE_TO_EVICT_ANNOTATION)
                .map(String::as_str),
            Some("true")
        );
        assert!(!warm_default.contains_key(KARPENTER_DO_NOT_DISRUPT_ANNOTATION));
        assert_eq!(
            lease_pod_annotation_patch(&empty),
            serde_json::json!({
                "metadata": {
                    "annotations": {
                        "cluster-autoscaler.kubernetes.io/safe-to-evict": null
                    }
                }
            })
        );

        let configured = BTreeMap::from([
            ("example.com/custom".to_owned(), "keep".to_owned()),
            (SAFE_TO_EVICT_ANNOTATION.to_owned(), "false".to_owned()),
            (
                KARPENTER_DO_NOT_DISRUPT_ANNOTATION.to_owned(),
                "true".to_owned(),
            ),
        ]);
        let warm_configured = warm_pod_annotations(&configured);
        assert_eq!(
            warm_configured
                .get("example.com/custom")
                .map(String::as_str),
            Some("keep")
        );
        assert_eq!(
            warm_configured
                .get(SAFE_TO_EVICT_ANNOTATION)
                .map(String::as_str),
            Some("true")
        );
        assert!(!warm_configured.contains_key(KARPENTER_DO_NOT_DISRUPT_ANNOTATION));
        assert_eq!(
            lease_pod_annotation_patch(&configured),
            serde_json::json!({
                "metadata": {
                    "annotations": {
                        "cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
                        "karpenter.sh/do-not-disrupt": "true"
                    }
                }
            })
        );
    }

    fn test_config(repo_cache: Option<HandRepoCacheSource>) -> HandK8sConfig {
        HandK8sConfig {
            namespace: "centaur".to_owned(),
            image: "centaur-hand:test".to_owned(),
            image_pull_policy: Some("IfNotPresent".to_owned()),
            image_pull_secrets: Vec::new(),
            iron_proxy_image: "iron-proxy:test".to_owned(),
            iron_proxy_image_pull_policy: Some("IfNotPresent".to_owned()),
            iron_proxy_resources: None,
            service_account_name: "centaur-runner".to_owned(),
            iron_proxy_upstream_deny_cidrs: Vec::new(),
            ca: HandCaMode::SharedSecret {
                ca_cert_secret_name: "ca-cert".to_owned(),
                ca_cert_secret_key: "ca.crt".to_owned(),
                ca_key_secret_name: "ca-key".to_owned(),
                ca_key_secret_key: "ca.key".to_owned(),
            },
            control_url: "http://proxy-sync:8080".to_owned(),
            bootstrap_principal: "prn_bootstrap".to_owned(),
            resources: None,
            extra_env: BTreeMap::new(),
            node_selector: BTreeMap::new(),
            tolerations: Vec::new(),
            runtime_class_name: None,
            priority_class_name: None,
            pod_annotations: BTreeMap::new(),
            repo_cache,
        }
    }

    fn test_principal(repo_cache_label: Option<&str>) -> Principal {
        let mut labels = BTreeMap::new();
        if let Some(value) = repo_cache_label {
            labels.insert(SANDBOX_REPO_CACHE_LABEL.to_owned(), value.to_owned());
        }
        Principal {
            id: "prn_test".to_owned(),
            kind: "slack_channel".to_owned(),
            slack_user_id: None,
            slack_team_id: None,
            console_user_id: None,
            foreign_id: Some("slack:channel:C1".to_owned()),
            name: "test".to_owned(),
            labels,
            sandbox_observability_enabled: true,
        }
    }

    #[test]
    fn principal_repo_cache_access_fails_closed() {
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(Some("all"))),
            RepoCacheAccess::All
        );
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(Some(" ALL "))),
            RepoCacheAccess::All
        );
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(Some("public"))),
            RepoCacheAccess::Public
        );
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(Some("none"))),
            RepoCacheAccess::None
        );
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(Some("bogus"))),
            RepoCacheAccess::None
        );
        assert_eq!(
            sandbox_repo_cache_access_from_principal(&test_principal(None)),
            RepoCacheAccess::None
        );
    }

    #[test]
    fn hand_pod_mounts_readonly_hostpath_repo_cache_only_when_requested() {
        let config = test_config(Some(HandRepoCacheSource::HostPath(
            "/var/lib/centaur/repos".to_owned(),
        )));
        let labels = KubernetesHandInfra::labels("hnd_cached");

        let cached_pod = build_hand_pod(&config, "hand-hnd-cached", "hand-secret", &labels, true);
        let spec = cached_pod.spec.expect("pod spec");
        assert_eq!(spec.service_account_name.as_deref(), Some("centaur-runner"));
        assert_eq!(spec.automount_service_account_token, Some(false));
        let hand = spec
            .containers
            .iter()
            .find(|c| c.name == "hand")
            .expect("hand container");
        let proxy = spec
            .containers
            .iter()
            .find(|c| c.name == "iron-proxy")
            .expect("proxy container");
        assert!(proxy.env_from.is_none(), "hand proxy inherits zero envFrom");
        assert!(
            !proxy
                .volume_mounts
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|m| m.name == HAND_REPO_CACHE_VOLUME_NAME),
            "hand proxy must never mount repo-cache"
        );
        let mount = hand
            .volume_mounts
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|m| m.name == HAND_REPO_CACHE_VOLUME_NAME)
            .expect("hand mounts repo-cache");
        assert_eq!(mount.mount_path, HAND_REPO_CACHE_MOUNT_PATH);
        assert_eq!(mount.read_only, Some(true));
        let volume = spec
            .volumes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|v| v.name == HAND_REPO_CACHE_VOLUME_NAME)
            .expect("pod defines repo-cache volume");
        assert_eq!(
            volume.host_path.as_ref().map(|h| h.path.as_str()),
            Some("/var/lib/centaur/repos")
        );

        let uncached_pod =
            build_hand_pod(&config, "hand-hnd-uncached", "hand-secret", &labels, false);
        let uncached_spec = uncached_pod.spec.expect("uncached pod spec");
        let uncached_hand = uncached_spec
            .containers
            .iter()
            .find(|c| c.name == "hand")
            .expect("hand container");
        assert!(
            !uncached_hand
                .volume_mounts
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|m| m.name == HAND_REPO_CACHE_VOLUME_NAME
                    || m.mount_path == HAND_REPO_CACHE_MOUNT_PATH),
            "cache-less hand must never mount repo-cache"
        );
        assert!(
            !uncached_spec
                .volumes
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|v| v.name == HAND_REPO_CACHE_VOLUME_NAME),
            "cache-less hand pod must never define repo-cache volume"
        );
    }

    #[test]
    fn hand_pod_mounts_readonly_pvc_repo_cache_when_configured() {
        let config = test_config(Some(HandRepoCacheSource::PersistentVolumeClaim(
            "centaur-repo-cache".to_owned(),
        )));
        let labels = KubernetesHandInfra::labels("hnd_pvc");

        let pod = build_hand_pod(&config, "hand-hnd-pvc", "hand-secret", &labels, true);
        let spec = pod.spec.expect("pod spec");
        let volume = spec
            .volumes
            .as_deref()
            .unwrap_or_default()
            .iter()
            .find(|v| v.name == HAND_REPO_CACHE_VOLUME_NAME)
            .expect("pod defines repo-cache PVC volume");
        let pvc = volume
            .persistent_volume_claim
            .as_ref()
            .expect("PVC volume source");
        assert_eq!(pvc.claim_name, "centaur-repo-cache");
        assert_eq!(pvc.read_only, Some(true));
    }

    #[test]
    fn shared_secret_ca_mode_preserves_default_pod_spec() {
        let config = test_config(None);
        let labels = KubernetesHandInfra::labels("hnd_default");
        let pod = build_hand_pod(&config, "hand-hnd-default", "hand-secret", &labels, false);
        let spec = pod.spec.expect("pod spec");

        assert!(
            spec.init_containers.is_none(),
            "Default SharedSecret mode must not add initContainers"
        );
        let volumes = spec.volumes.as_deref().unwrap_or_default();
        assert_eq!(volumes.len(), 5);

        let hand_ca = volumes
            .iter()
            .find(|v| v.name == "hand-ca")
            .expect("hand-ca volume");
        assert_eq!(
            hand_ca
                .secret
                .as_ref()
                .and_then(|s| s.secret_name.as_deref()),
            Some("ca-cert")
        );
        assert!(hand_ca.empty_dir.is_none());

        let proxy_ca = volumes
            .iter()
            .find(|v| v.name == "iron-proxy-ca")
            .expect("iron-proxy-ca volume");
        assert!(proxy_ca.projected.is_some());
        assert!(proxy_ca.empty_dir.is_none());

        for name in ["iron-proxy-config", "iron-proxy-certs"] {
            let vol = volumes.iter().find(|v| v.name == name).expect(name);
            let empty = vol.empty_dir.as_ref().expect("emptyDir");
            assert!(empty.medium.is_none());
            assert!(empty.size_limit.is_none());
        }

        let hand = spec
            .containers
            .iter()
            .find(|c| c.name == "hand")
            .expect("hand");
        assert!(
            !hand
                .env
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|e| e.name == HAND_REQUIRE_CA_ENV),
            "Default SharedSecret mode must not set CENTAUR_HAND_REQUIRE_CA"
        );

        let proxy = spec
            .containers
            .iter()
            .find(|c| c.name == "iron-proxy")
            .expect("iron-proxy");
        let proxy_sc = proxy.security_context.as_ref().expect("proxy sc");
        assert!(proxy_sc.run_as_user.is_none());
        assert!(proxy_sc.run_as_group.is_none());
        assert!(proxy_sc.run_as_non_root.is_none());
    }

    #[test]
    fn ephemeral_pod_ca_mode_isolates_key_in_memory_and_strips_ca_secrets() {
        let mut config = test_config(None);
        config.ca = HandCaMode::EphemeralPod;
        let labels = KubernetesHandInfra::labels("hnd_ephemeral");
        let pod = build_hand_pod(&config, "hand-hnd-ephemeral", "hand-secret", &labels, false);
        let spec = pod.spec.as_ref().expect("pod spec");

        // Init container generates the CA with restricted non-root securityContext
        // and mounts ONLY iron-proxy-ca and hand-ca (never hand-token).
        let init_containers = spec
            .init_containers
            .as_deref()
            .expect("ephemeral CA requires hand-ca-init initContainer");
        assert_eq!(init_containers.len(), 1);
        let init = &init_containers[0];
        assert_eq!(init.name, HAND_CA_INIT_CONTAINER_NAME);
        assert_eq!(init.image.as_deref(), Some("centaur-hand:test"));
        assert_eq!(init.image_pull_policy.as_deref(), Some("IfNotPresent"));
        assert_eq!(
            init.command.as_deref(),
            Some(
                [
                    "/bin/sh".to_owned(),
                    "-ec".to_owned(),
                    HAND_EPHEMERAL_CA_INIT_SCRIPT.to_owned(),
                ]
                .as_slice()
            )
        );
        let init_sc = init.security_context.as_ref().expect("init sc");
        assert_eq!(init_sc.allow_privilege_escalation, Some(false));
        assert_eq!(init_sc.read_only_root_filesystem, Some(true));
        assert_eq!(init_sc.run_as_non_root, Some(true));
        assert_eq!(init_sc.run_as_user, Some(EPHEMERAL_CA_UID));
        assert_eq!(init_sc.run_as_group, Some(EPHEMERAL_CA_GID));
        assert_eq!(
            init_sc
                .capabilities
                .as_ref()
                .and_then(|c| c.drop.as_deref()),
            Some(["ALL".to_owned()].as_slice())
        );
        assert_eq!(
            init_sc.seccomp_profile.as_ref().map(|s| s.type_.as_str()),
            Some("RuntimeDefault")
        );
        let init_mounts: Vec<(&str, &str, Option<bool>)> = init
            .volume_mounts
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|m| (m.name.as_str(), m.mount_path.as_str(), m.read_only))
            .collect();
        assert_eq!(
            init_mounts,
            vec![
                ("iron-proxy-ca", "/etc/iron-proxy-ca", None),
                ("hand-ca", "/etc/centaur-hand", None),
            ]
        );

        // Volumes: ONLY hand-token is a Secret; all four CA/proxy volumes are
        // memory-backed emptyDir with explicit sizeLimit; zero CA Secret refs.
        let volumes = spec.volumes.as_deref().unwrap_or_default();
        assert_eq!(volumes.len(), 5);
        for vol in volumes {
            if vol.name == "hand-token" {
                assert_eq!(
                    vol.secret.as_ref().and_then(|s| s.secret_name.as_deref()),
                    Some("hand-secret")
                );
            } else {
                assert!(
                    vol.secret.is_none() && vol.projected.is_none(),
                    "volume {} must not reference any Secret in ephemeral CA mode",
                    vol.name
                );
                let empty = vol
                    .empty_dir
                    .as_ref()
                    .unwrap_or_else(|| panic!("volume {} must be emptyDir", vol.name));
                assert_eq!(empty.medium.as_deref(), Some("Memory"));
                assert!(empty.size_limit.is_some());
            }
        }

        // Hand container mounts ONLY hand-token (ro) and hand-ca (ro); never
        // mounts iron-proxy-ca or iron-proxy-config; requires CA fail-closed.
        let hand = spec
            .containers
            .iter()
            .find(|c| c.name == "hand")
            .expect("hand");
        let hand_sc = hand.security_context.as_ref().expect("hand sc");
        assert_eq!(hand_sc.run_as_user, Some(1001));
        assert_ne!(hand_sc.run_as_user, Some(EPHEMERAL_CA_UID));
        let hand_mounts: Vec<(&str, &str, Option<bool>)> = hand
            .volume_mounts
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|m| (m.name.as_str(), m.mount_path.as_str(), m.read_only))
            .collect();
        assert_eq!(
            hand_mounts,
            vec![
                ("hand-token", "/var/run/centaur-hand", Some(true)),
                ("hand-ca", "/etc/centaur-hand", Some(true)),
            ]
        );
        assert!(
            hand.env
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|e| e.name == HAND_REQUIRE_CA_ENV && e.value.as_deref() == Some("true"))
        );

        // iron-proxy container runs as the dedicated ephemeral CA UID (1002),
        // mounts iron-proxy-ca read-only, and never mounts hand-ca or hand-token.
        let proxy = spec
            .containers
            .iter()
            .find(|c| c.name == "iron-proxy")
            .expect("iron-proxy");
        let proxy_sc = proxy.security_context.as_ref().expect("proxy sc");
        assert_eq!(proxy_sc.run_as_non_root, Some(true));
        assert_eq!(proxy_sc.run_as_user, Some(EPHEMERAL_CA_UID));
        assert_eq!(proxy_sc.run_as_group, Some(EPHEMERAL_CA_GID));
        let proxy_mounts: Vec<(&str, &str, Option<bool>)> = proxy
            .volume_mounts
            .as_deref()
            .unwrap_or_default()
            .iter()
            .map(|m| (m.name.as_str(), m.mount_path.as_str(), m.read_only))
            .collect();
        assert_eq!(
            proxy_mounts,
            vec![
                ("iron-proxy-config", "/etc/iron-proxy", None),
                ("iron-proxy-certs", "/certs", None),
                ("iron-proxy-ca", "/etc/iron-proxy-ca", Some(true)),
            ]
        );

        // Serialized pod JSON contains zero references to shared CA secret names.
        let serialized = serde_json::to_string(&pod).expect("serialize pod");
        assert!(!serialized.contains("ca-cert\""));
        assert!(!serialized.contains("ca-key\""));
        assert!(!serialized.contains("centaur-firewall-ca"));
    }

    #[test]
    fn failed_init_container_makes_hand_gone_while_succeeded_init_does_not() {
        use k8s_openapi::api::core::v1::{
            ContainerState, ContainerStateTerminated, ContainerStatus, PodStatus,
        };
        let init_status = |exit_code: i32| PodStatus {
            init_container_statuses: Some(vec![ContainerStatus {
                name: HAND_CA_INIT_CONTAINER_NAME.to_owned(),
                state: Some(ContainerState {
                    terminated: Some(ContainerStateTerminated {
                        exit_code,
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert!(!any_init_container_failed(&init_status(0)));
        assert!(any_init_container_failed(&init_status(1)));
    }
}
