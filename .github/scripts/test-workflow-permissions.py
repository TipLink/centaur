"""Guard the publisher workflows independently of the upstream runtime tree."""
from pathlib import Path
import re
import unittest


class WorkflowPermissions(unittest.TestCase):
    def test_read_only_and_pinned(self):
        for name in ("console-ci", "e2e", "validate-agent-plugin"):
            workflow = (Path(__file__).parents[1] / "workflows" / f"{name}.yml").read_text()
            self.assertIn("\npermissions:\n  contents: read\n\n", workflow)
            for action in re.findall(r"uses:\s+(\S+)", workflow):
                self.assertRegex(action, r"@[a-f0-9]{40}$")


if __name__ == "__main__":
    unittest.main()
