# linux/amd64 validation of the Dockerfile.rust services. One bake invocation
# shares a BuildKit daemon backed by Blacksmith's sticky disk (/var/lib/buildkit),
# so the rust-builder stage and its --mount=type=cache mounts (sccache, cargo,
# apt) persist across runs while each target keeps its own provenance record.
variable "RUST_BUILD_PROFILE" { default = "debug" }

target "rust" {
  name       = service
  matrix     = { service = ["api-rs", "company-context", "proxy-sync", "codemode", "token-broker", "brain", "hand"] }
  context    = "_core"
  dockerfile = "Dockerfile.rust"
  target     = service
  platforms  = ["linux/amd64"]
  args       = { RUST_BUILD_PROFILE = RUST_BUILD_PROFILE }
  output     = ["type=cacheonly"]
  cache-from = [
    "type=registry,ref=ghcr.io/tiplink/centaur/centaur-${service}:buildcache-linux-amd64",
  ]
}
