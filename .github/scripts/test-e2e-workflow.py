"""Guard the public E2E workflow, its publisher caller, and its stack.sh wrapper."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

REPO = Path(__file__).resolve().parents[2]
E2E, PUBLISH, VALIDATE = (
    (REPO / f".github/workflows/{name}.yml").read_text() for name in ("e2e", "publish-images", "validate-images"))
WRAPPER = ".github/scripts/run-reviewed-e2e.sh"
TAG = "reviewed-" + "a" * 40
ROOT = 'cd "$(dirname "$0")/.."'
IMAGE = "ghcr.io/paradigmxyz/centaur/centaur-"
FIXTURE = f"""{ROOT}
printf '%s\\n' "$PWD" "{IMAGE}api-rs" "{IMAGE}agent" "$@"
exit "${{FIXTURE_EXIT:-0}}"
"""


class Workflow(unittest.TestCase):
    def test_triggers_and_inputs(self):
        triggers = E2E.split("\non:\n")[1].split("\npermissions:\n")[0]
        inputs = """    inputs:
      image_tag:
        type: string
        default: ""
      image_namespace:
        type: string
        default: tiplink/centaur
      checkout_ref:
        type: string
        default: ""
      informational:
        type: boolean
        default: false
"""
        self.assertEqual(re.sub(r" +description: .*\n", "", triggers),
                         f"  workflow_call:\n{inputs}  workflow_dispatch:\n{inputs}")

    def test_read_only_without_secrets(self):
        # test-workflow-permissions.py checks the permissions block and action pins.
        self.assertEqual(len(re.findall(r"^ *permissions:", E2E, re.M)), 1)
        self.assertNotRegex(E2E, r"secrets[.:\[]|github\.token|GITHUB_TOKEN")
        self.assertIn("          persist-credentials: false\n", E2E)

    def test_job_guard_and_limits(self):
        self.assertEqual(re.findall(r"^  ([\w-]+):$", E2E.split("\njobs:\n")[1], re.M), ["e2e"])
        self.assertIn("""    if: >-
      github.repository == 'TipLink/centaur' &&
      (github.event_name == 'workflow_dispatch' ||
      (github.event_name == 'push' && startsWith(github.ref, 'refs/tags/reviewed-images-publish-')))
    runs-on: blacksmith-4vcpu-ubuntu-2404
    timeout-minutes: 45
    continue-on-error: ${{ inputs.informational }}
""", E2E)

    def test_steps_run_the_wrapper_within_the_job_timeout(self):
        self.assertIn(f"""      - name: Deploy the e2e stack
        timeout-minutes: 20
        run: bash {WRAPPER} up

      - name: Run e2e scenarios
        timeout-minutes: 20
        run: bash {WRAPPER} test ${{E2E_TESTS:+"$E2E_TESTS"}}

      - name: Dump diagnostics
        if: ${{{{ failure() }}}}
        timeout-minutes: 3
        run: bash {WRAPPER} logs
""", E2E)

    def test_expressions_stay_out_of_scripts(self):
        self.assertEqual({line.split(":")[0].strip() for line in E2E.splitlines() if "${{" in line}, {
            "name", "continue-on-error", "if", "ref", "CHECKOUT_REF", "CENTAUR_E2E_IMAGE_TAG",
            "CENTAUR_E2E_IMAGE_NAMESPACE", "CENTAUR_E2E_AUTH_MODE", "CENTAUR_E2E_LOG_DIR", "E2E_TESTS"})

    def test_checkout_requires_an_exact_commit(self):
        self.assertIn("      CHECKOUT_REF: ${{ inputs.checkout_ref || github.sha }}\n", E2E)
        self.assertIn("      CENTAUR_E2E_IMAGE_TAG: ${{ inputs.image_tag || "
                      "format('reviewed-{0}', inputs.checkout_ref || github.sha) }}\n", E2E)
        before, checkout = E2E.split("      - uses: actions/checkout@")
        self.assertIn("          ref: ${{ env.CHECKOUT_REF }}\n", checkout)
        validate = before.split("        run: |\n")[1]
        for ref in ("a1" * 20, "", "main", "a" * 39, "a" * 41, "A" * 40, "a" * 40 + "\n"):
            with self.subTest(ref=ref):
                result = subprocess.run(["bash", "-ec", validate], env={**os.environ, "CHECKOUT_REF": ref},
                                        capture_output=True)
                self.assertEqual(result.returncode == 0, ref == "a1" * 20)

    def test_publisher_calls_it_informationally(self):
        self.assertIn("      run_e2e:\n        description: Run informational kind E2E scenarios against published "
                      "reviewed images\n        type: boolean\n        default: true\n", PUBLISH)
        namespace = re.search(r"^  IMAGE_NAMESPACE: (\S+)$", PUBLISH, re.M)[1]
        job = re.sub(r" +#.*\n", "", PUBLISH.split("\n  e2e:\n")[1])
        self.assertEqual(job, f"""    name: E2E (informational)
    needs: [release-gate, merge]
    if: ${{{{ !cancelled() && needs.merge.result == 'success' && (github.event_name != 'workflow_dispatch' || inputs.run_e2e) }}}}
    permissions:
      contents: read
    uses: ./.github/workflows/e2e.yml
    with:
      image_tag: reviewed-${{{{ needs.release-gate.outputs.reviewed_commit }}}}
      image_namespace: {namespace}
      checkout_ref: ${{{{ needs.release-gate.outputs.reviewed_commit }}}}
      informational: true
""")
        self.assertNotRegex(PUBLISH, r"needs:.*\be2e\b")

    def test_policy_job_runs_these_checks(self):
        for name in ("test-e2e-workflow", "test-workflow-permissions"):
            self.assertIn(f"        run: python3 .github/scripts/{name}.py\n", VALIDATE)


class Wrapper(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.repo = Path(temporary.name).resolve() / "repo with space"
        self.scratch = self.repo.parent / "scratch"
        self.scratch.mkdir()
        (self.repo / WRAPPER).parent.mkdir(parents=True)
        shutil.copy2(REPO / WRAPPER, self.repo / WRAPPER)
        self.stack = self.repo / "e2e/stack.sh"
        self.stack.parent.mkdir()
        self.stack.write_text(FIXTURE)

    def files(self):
        return {path: path.read_bytes() for path in self.repo.rglob("*") if path.is_file()}

    def run_wrapper(self, *args, tag=TAG, namespace="", **env):
        before = self.files()
        result = subprocess.run(
            ["bash", str(self.repo / WRAPPER), *args], cwd=self.scratch, capture_output=True, text=True,
            env={**os.environ, "TMPDIR": str(self.scratch), "CENTAUR_E2E_IMAGE_TAG": tag,
                 "CENTAUR_E2E_IMAGE_NAMESPACE": namespace, **env})
        self.assertEqual(self.files(), before, "the wrapper changed the working tree")
        self.assertEqual(list(self.scratch.iterdir()), [], "the wrapper left temporary files")
        return result

    def test_rewrites_and_forwards_arguments(self):
        for namespace in ("", "tiplink/centaur", "paradigmxyz/centaur"):
            with self.subTest(namespace=namespace):
                result = self.run_wrapper("test", "a b.ts", "*", namespace=namespace)
                image = f"ghcr.io/{namespace or 'tiplink/centaur'}/centaur-"
                self.assertEqual(result.stdout.splitlines(), [
                    str(self.repo), image + "api-rs", image + "agent", "test", "a b.ts", "*"], result.stderr)

    def test_propagates_failure(self):
        self.assertEqual(self.run_wrapper("test", FIXTURE_EXIT="17").returncode, 17)

    def test_rejects_invalid_images(self):
        self.assertEqual(self.run_wrapper("logs", tag="").returncode, 0)
        for tag in ("", "-x", ".x", "a b", "a/b", "a:b", "a,b=c", "$(id)", "a\n", "a" * 129):
            with self.subTest(tag=tag):
                self.assertEqual(self.run_wrapper("up", tag=tag).returncode, 2)
        for namespace in ("other/centaur", "tiplink/other", "tiplink/centaur/x", "TipLink/centaur", "tiplink/centaur\n"):
            with self.subTest(namespace=namespace):
                self.assertEqual(self.run_wrapper("up", namespace=namespace).returncode, 2)

    def test_fails_closed_when_stack_drifts(self):
        for anchor in (ROOT, IMAGE):
            for drifted in (FIXTURE.replace(anchor, "", 1), FIXTURE + f"# {anchor}\n"):
                with self.subTest(drifted=drifted):
                    self.stack.write_text(drifted)
                    result = self.run_wrapper("up")
                    self.assertEqual((result.returncode, result.stdout), (1, ""))
                    self.assertIn("e2e/stack.sh: expected", result.stderr)

    def test_rewrites_the_real_stack(self):
        # Print the rewritten copy instead of running it.
        stack = 'cat "$0"; exit\n' + (REPO / "e2e/stack.sh").read_text()
        self.stack.write_text(stack)
        self.assertEqual(self.run_wrapper("up").stdout, stack.replace(ROOT, 'cd "$CENTAUR_E2E_REPO_ROOT"')
                         .replace(IMAGE, "ghcr.io/tiplink/centaur/centaur-"))


if __name__ == "__main__":
    unittest.main()
