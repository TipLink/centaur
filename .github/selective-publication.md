# Testing selective image publication

To preview a release, fetch the candidate and the previous signed publication head
into the publisher checkout. Run the planner from the checkout containing the
selector. It reads previous image indexes and BuildKit provenance from public
registries. The two arguments are full commit SHAs.

```sh
python3 .github/scripts/plan-reviewed-images.py --previous "$PREVIOUS" --current "$CANDIDATE"
```

The JSON lists the services and architectures to build and the exact index and
ARM child digests to reuse. With no previous release, every service is built.
Infra retains the original workload digest of each reused image.

The image validation workflow’s release-policy job runs the disposable registry
test on release/aws-core PRs. It builds Code Mode and agent fixture images for both architectures,
runs the mixed release and deliberately changes shared inputs. Re-run that job
to repeat the test without publishing packages.

A reviewed publication uses the existing signed-head tag or dispatch workflow
(either on the PR branch or on `release/aws-core`/`main` with an already-merged
or ancestor `reviewed_commit`).
Use the full_rebuild dispatch option to refresh unversioned network downloads
within RUN commands. After publication, lock the images in infra using the
successful run URL and exact signed publisher head.

The AWS descriptor covers api-rs, company-context, proxy-sync, codemode,
token-broker, brain, hand, slackbotv2, sandbox (the agent image), iron-proxy, and
chart-renderer. Publication also builds linearbot, discordbot, githubbot, and
teamsbot. An upstream revision change requires a full build of all 15 images.

The first seven components use their named stages in the root `Dockerfile.rust`.
The api-rs stage serves the Console web bundle. The agent uses the `sandbox`
stage of `services/sandbox/Dockerfile`. Each remaining image uses the final
stage of its service Dockerfile. Publication builds every image for linux/amd64
and linux/arm64. Validation builds linux/amd64 on PRs, and adds linux/arm64 for
Code Mode and agent on pushes to main and release/aws-core. An arm64-only failure
therefore first appears after merge, and still blocks publication. Validation
builds the selected linux/amd64 Rust services together using
`.github/docker-bake.rust.hcl`, and publication builds the selected Rust
services together per platform using `.github/docker-bake.publish-rust.hcl`,
so their shared workspace compiles once per architecture. PRs read
the layer cache and only pushes write it. Changes to `Dockerfile.rust`
invalidate all seven named stages. BuildKit also tracks each target's source
inputs, including `connectors/` for Code Mode and agent.

The descriptor records the runnable ARM child digest. The AWS lock generator
resolves the reviewed multi-platform index and checks each platform's config
labels for the official source and revision, patch manifest hash, result tree,
and original publication commit. The initial tag-absence gate requires a
registry `MANIFEST_UNKNOWN` response for every image, including Code Mode.
