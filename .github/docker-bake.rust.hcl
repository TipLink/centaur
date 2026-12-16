# linux/amd64 validation of the Dockerfile.rust services. One bake invocation
# shares a BuildKit daemon, so the rust-builder stage compiles once for every
# selected service while each target keeps its own provenance record.
variable "RUST_BUILD_PROFILE" { default = "debug" }
# Only push runs export layers. See .github/selective-publication.md.
variable "EXPORT_CACHE" { default = "false" }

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
    "type=gha,scope=validate-centaur-${service}-linux-amd64",
  ]
  cache-to = EXPORT_CACHE == "true" ? ["type=gha,mode=min,scope=validate-centaur-${service}-linux-amd64"] : []
}
