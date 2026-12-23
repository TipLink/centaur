//! Warm pool, lease store, and Kubernetes driver for Centaur hands.
//!
//! A hand is a single-use pod with a `hand` container and a per-hand
//! `iron-proxy` sidecar. The pool keeps a few unbound hands ready and leases
//! one to a thread, binding its proxy once to the thread's principal. The
//! thread keeps the hand across turns while it is used; an unused lease
//! expires and the hand is deleted, never reused. The proxy acknowledges
//! the principal without inheriting its credentials.

mod k8s;
mod model;
mod pool;
mod store;

pub use k8s::{
    HAND_EPHEMERAL_CA_INIT_SCRIPT, HandCaMode, HandInfra, HandK8sConfig, HandRepoCacheSource,
    KubernetesHandInfra, sandbox_repo_cache_access_from_principal,
};
pub use model::{HandLease, LeaseExpiry, LeaseRequest};
pub use pool::{HandPool, HandPoolConfig};
pub use store::{HandsError, PgHandStore};
