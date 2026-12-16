import os
import subprocess
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml

CHART = Path(__file__).resolve().parents[1]
WORKFLOW = CHART.parents[1] / ".github/workflows/chart.yml"
PUBLISH = yaml.safe_load(WORKFLOW.read_text())["jobs"]["publish"]
STEPS = PUBLISH["steps"]
REGISTRY = "123456789012.dkr.ecr.us-east-2.amazonaws.com"
ROLE = "arn:aws:iam::123456789012:role/ci/example-publisher"

MOCKS = """
aws() {
    echo "$REGISTRY" >&2
    case "$2" in
        describe-images)
            [[ $CASE == existing ]] && return 0
            [[ $CASE != denied ]] && echo ImageNotFoundException >&2
            return 1 ;;
        get-login-password)
            [[ $CASE != password ]] && echo example-token ;;
        *) return 1 ;;
    esac
}
helm() {
    case "$1" in
        registry)
            echo "$REGISTRY" >&2
            cat >/dev/null
            [[ $CASE != login ]] ;;
        push)
            echo "$3"
            echo "$REGISTRY" >&2
            [[ $3 == "oci://$REGISTRY/charts" && -f $2 && $CASE != upload ]] ;;
        *) command helm "$@" ;;
    esac
}
"""


class Publish(unittest.TestCase):
    def test_settings(self):
        self.assertNotIn("vars.CHART_", WORKFLOW.read_text())
        self.assertNotIn("env", PUBLISH)
        auth = next(step["with"] for step in STEPS if "configure-aws-credentials@" in step.get("uses", ""))
        self.assertIs(auth["mask-aws-account-id"], True)
        self.assertEqual(auth["role-to-assume"], "${{ secrets.CHART_PUBLISH_ROLE_ARN }}")
        for step in STEPS:
            if step.get("id") in ("chart", "push"):
                self.assertEqual(step["env"]["REGISTRY"], "${{ secrets.CHART_REGISTRY }}")

    def test_target(self):
        read = next(step["run"] for step in STEPS if step.get("id") == "chart")
        for host, role in [(REGISTRY, ROLE), ("", ROLE), (REGISTRY + ".example.org", ROLE),
                           (REGISTRY, ""), (REGISTRY, ROLE.replace("123456789012", "999999999999"))]:
            with self.subTest(host=host, role=role), TemporaryDirectory() as tmp:
                output = Path(tmp) / "output"
                env = {
                    "PATH": os.environ["PATH"], "REGISTRY": host, "ROLE_ARN": role,
                    "CHART_DIR": str(CHART), "GITHUB_OUTPUT": str(output),
                }
                proc = subprocess.run(["bash", "-eo", "pipefail", "-c", read], env=env,
                                      text=True, capture_output=True, cwd=tmp, check=False)
                self.assertNotIn(REGISTRY, proc.stdout + proc.stderr)
                self.assertNotIn("arn:aws:iam:", proc.stdout + proc.stderr)
                if (host, role) != (REGISTRY, ROLE):
                    self.assertNotEqual(proc.returncode, 0)
                    self.assertFalse(output.exists())
                    continue
                self.assertEqual(proc.returncode, 0, proc.stderr)
                self.assertIn("::add-mask::123456789012", proc.stdout)
                self.assertIn("::add-mask::us-east-2", proc.stdout)
                self.assertIn("::add-mask::example-publisher", proc.stdout)
                self.assertEqual(output.read_text().splitlines(),
                                 [f"version={self.version}", "name=walshadow", "region=us-east-2"])

    version = yaml.safe_load((CHART / "Chart.yaml").read_text())["version"]

    def test_publish(self):
        push = STEPS[-1]["run"]
        for case in ("new", "existing", "denied", "password", "login", "upload"):
            with self.subTest(case=case), TemporaryDirectory() as tmp:
                summary = Path(tmp) / "summary"
                summary.touch()
                env = {
                    "PATH": os.environ["PATH"], "CASE": case, "REGISTRY": REGISTRY,
                    "NAME": "walshadow", "VERSION": self.version,
                    "CHART_DIR": str(CHART), "GITHUB_STEP_SUMMARY": str(summary),
                }
                proc = subprocess.run(["bash", "-eo", "pipefail", "-c", MOCKS + push], env=env,
                                      text=True, capture_output=True, cwd=tmp, check=False)
                self.assertEqual(proc.returncode == 0, case in ("new", "existing"), proc.stderr)
                combined = proc.stdout + proc.stderr + summary.read_text()
                self.assertNotIn("123456789012", combined)
                self.assertNotIn("example-token", combined)
                self.assertEqual(summary.read_text(),
                                 f"Published walshadow {self.version} to ECR\n" if case == "new" else "")


if __name__ == "__main__":
    unittest.main()
