from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ENTRYPOINT = Path(__file__).parent / "entrypoint.sh"
AGENT_ONLY = {
    "configure-codex-models",
    "compose-system-prompt",
    "codex login --with-api-key",
    "gh auth setup-git",
}
SHARED = {"install-tool-shims", "install-tool-shims --refresh-skills", "repo-cache-watch"}
HELPERS = (
    "codex",
    "compose-system-prompt",
    "configure-codex-models",
    "gh",
    "install-tool-shims",
    "repo-cache-watch",
)


class EntrypointTest(unittest.TestCase):
    def _boot(self, extra_env: dict[str, str]) -> tuple[set[str], Path]:
        """Run the real entrypoint with stub helpers; return their calls and the home."""
        tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(tempdir.cleanup)
        root = Path(tempdir.name).resolve()
        home = root / "home"
        tools = root / "tools"
        bin_dir = root / "bin"
        codex_config = home / "harness" / "codex" / "config.toml"
        claude_settings = home / "harness" / "claude" / "settings.json"
        for directory in (tools, bin_dir, codex_config.parent, claude_settings.parent):
            directory.mkdir(parents=True)
        codex_config.write_text('model = "test"\n')
        claude_settings.write_text("{}\n")
        calls = root / "calls"
        for name in HELPERS:
            stub = bin_dir / name
            stub.write_text(f'#!/bin/sh\necho "{name} $*" >> "$CALLS"\n')
            stub.chmod(0o755)

        # The watcher runs in the background, so wait for its call.
        command = 'until grep -q repo-cache-watch "$CALLS"; do sleep 0.05; done; pwd'
        result = subprocess.run(
            ["bash", str(ENTRYPOINT), "sh", "-c", command],
            check=False,
            capture_output=True,
            text=True,
            timeout=30,
            env={
                "CALLS": str(calls),
                "GITHUB_TOKEN": "GITHUB_TOKEN",
                "HOME": str(home),
                "OPENAI_API_KEY": "OPENAI_API_KEY",
                "PATH": f"{bin_dir}:{os.environ['PATH']}",
                "TOOL_DIRS": str(tools),
                **extra_env,
            },
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(result.stdout.strip(), str(home / "workspace"))
        self.assertTrue((home / ".ready").is_file())
        self.assertTrue((home / ".claude" / "settings.json").is_file())
        adc = home / ".config" / "gcloud" / "application_default_credentials.json"
        self.assertTrue(adc.is_file())

        seen = set()
        for line in calls.read_text().splitlines():
            name = line.split()[0]
            takes_paths = name in {"configure-codex-models", "compose-system-prompt"}
            seen.add(name if takes_paths else line.strip())
        return seen, home

    def test_agent_sandbox_runs_every_setup_step(self) -> None:
        for env in ({}, {"CENTAUR_WORKLOAD": "agent"}):
            with self.subTest(env=env):
                seen, home = self._boot(env)
                self.assertEqual(seen, AGENT_ONLY | SHARED)
                self.assertTrue((home / ".codex" / "config.toml").is_file())

    def test_workflow_host_skips_agent_only_setup(self) -> None:
        seen, home = self._boot({"CENTAUR_WORKLOAD": "workflow-host"})
        self.assertEqual(seen, SHARED)
        self.assertFalse((home / ".codex" / "config.toml").exists())


if __name__ == "__main__":
    unittest.main()
