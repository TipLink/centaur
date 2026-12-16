# Per-platform release publication of the Dockerfile.rust services. One bake
# invocation shares a BuildKit daemon per architecture, so the rust-builder
# stage compiles once for every selected service while each target keeps its
# own OCI image, labels, provenance, SBOM, and buildcache.
variable "REGISTRY" { default = "ghcr.io" }
variable "IMAGE_NAMESPACE" { default = "tiplink/centaur" }
variable "IMAGE_SOURCE" { default = "https://github.com/paradigmxyz/centaur" }
variable "RUST_BUILD_PROFILE" { default = "release" }
variable "PLATFORM" {}
variable "PLATFORM_SLUG" {}
variable "CORE_REVISION" {}
variable "PATCH_SHA256" {}
variable "SOURCE_TREE" {}
variable "PUBLICATION_REVISION" {}

target "rust" {
  name       = service
  matrix     = { service = ["api-rs", "company-context", "proxy-sync", "codemode", "token-broker", "brain", "hand"] }
  context    = "_core"
  dockerfile = "Dockerfile.rust"
  target     = service
  platforms  = [PLATFORM]
  args       = { RUST_BUILD_PROFILE = RUST_BUILD_PROFILE }
  labels = {
    "org.opencontainers.image.title"    = "centaur-${service}"
    "org.opencontainers.image.source"   = IMAGE_SOURCE
    "org.opencontainers.image.revision" = CORE_REVISION
    "io.centaur.patch-series.sha256"    = PATCH_SHA256
    "io.centaur.source-tree"            = SOURCE_TREE
    "io.centaur.publication-revision"   = PUBLICATION_REVISION
  }
  output = [
    "type=image,name=${REGISTRY}/${IMAGE_NAMESPACE}/centaur-${service},push-by-digest=true,name-canonical=true,push=true",
  ]
  attest = [
    "type=provenance,mode=max",
    "type=sbom",
  ]
  cache-from = [
    "type=registry,ref=${REGISTRY}/${IMAGE_NAMESPACE}/centaur-${service}:buildcache-${PLATFORM_SLUG}",
    "type=gha,scope=centaur-${service}-${PLATFORM_SLUG}",
  ]
  cache-to = [
    "type=registry,ref=${REGISTRY}/${IMAGE_NAMESPACE}/centaur-${service}:buildcache-${PLATFORM_SLUG},mode=max",
    "type=gha,mode=max,scope=centaur-${service}-${PLATFORM_SLUG}",
  ]
}
