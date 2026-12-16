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
curl() {
    echo "request-token" >&2
    [[ $* == *"--header @-"* && $* == *"audience=sts.amazonaws.com"* ]] || return 1
    [[ $(cat) == 'Authorization: Bearer request-token' ]] || return 1
    [[ $CASE != oidc ]] || return 1
    if [[ $CASE == empty ]]; then echo '{}'; else echo '{"value":"oidc-token"}'; fi
}
aws() {
    echo "$REGISTRY" >&2
    [[ -z ${AWS_ACCESS_KEY_ID:-} && -z ${AWS_SECRET_ACCESS_KEY:-} && -z ${AWS_SESSION_TOKEN:-} ]] || return 1
    [[ $(stat -c %a "$AWS_WEB_IDENTITY_TOKEN_FILE") == 600 ]] || return 1
    [[ $(cat "$AWS_WEB_IDENTITY_TOKEN_FILE") == oidc-token ]] || return 1
    [[ $AWS_ROLE_SESSION_NAME == GitHubActions-42 && $AWS_ROLE_ARN == "arn:aws:iam::123456789012:role/ci/example-publisher" ]] || return 1
    case "$2" in
        get-caller-identity)
            echo "assumedRoleId role-identifier:session" >&2
            [[ $* == "sts get-caller-identity --query Arn --output text" && $CASE != sts ]] || return 1
            local account=123456789012 role=example-publisher
            if [[ $CASE == account ]]; then account=999999999999; fi
            if [[ $CASE == role ]]; then role=someone-else; fi
            echo "arn:aws:sts::$account:assumed-role/$role/$AWS_ROLE_SESSION_NAME" ;;
        describe-images)
            touch ecr-called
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
            [[ $(cat) == example-token ]] || return 1
            echo '{"auths":{}}' > "$HELM_REGISTRY_CONFIG"
            [[ $CASE != login ]] ;;
        push)
            echo "$3"
            echo "$REGISTRY" >&2
            [[ -s $HELM_REGISTRY_CONFIG ]] || return 1
            [[ $3 == "oci://$REGISTRY/charts" && -f $2 && $CASE != upload ]] ;;
        *) command helm "$@" ;;
    esac
}
"""


class Publish(unittest.TestCase):
    def test_settings(self):
        self.assertNotIn("vars.CHART_", WORKFLOW.read_text())
        self.assertNotIn("env", PUBLISH)
        for workflow, prefix, source in (("chart", "CHART", "chart"), ("docker", "IMAGE", "target")):
            text = WORKFLOW.with_name(workflow + ".yml").read_text()
            self.assertNotIn("configure-aws-credentials@", text)
            publish = yaml.safe_load(text)["jobs"]["publish"]
            self.assertEqual(publish["permissions"]["id-token"], "write")
            step = publish["steps"][-1]
            self.assertTrue(step["run"].startswith('source "$GITHUB_WORKSPACE/ci/ecr-identity.sh"\n'))
            self.assertEqual(step["env"]["AWS_ROLE_ARN"], "${{ secrets." + prefix + "_PUBLISH_ROLE_ARN }}")
            self.assertEqual(step["env"]["PUBLISH_ACCOUNT"], "${{ steps." + source + ".outputs.account }}")
            self.assertNotIn("DOCKER_CONFIG", step["env"])
            self.assertEqual(step["env"]["AWS_REGION"], "${{ steps." + source + ".outputs.region }}")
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
                                 [f"version={self.version}", "name=walshadow", "region=us-east-2", "account=123456789012"])

    version = yaml.safe_load((CHART / "Chart.yaml").read_text())["version"]

    def publish_env(self, tmp, case):
        return {
            "PATH": os.environ["PATH"], "CASE": case, "REGISTRY": REGISTRY,
            "NAME": "walshadow", "VERSION": self.version,
            "GITHUB_WORKSPACE": str(CHART.parents[1]), "RUNNER_TEMP": tmp, "GITHUB_RUN_ID": "42",
            "AWS_ROLE_ARN": ROLE, "PUBLISH_ACCOUNT": "123456789012",
            "AWS_REGION": "us-east-2", "AWS_ACCESS_KEY_ID": "old", "AWS_SECRET_ACCESS_KEY": "old",
            "AWS_SESSION_TOKEN": "old", "ACTIONS_ID_TOKEN_REQUEST_TOKEN": "request-token",
            "ACTIONS_ID_TOKEN_REQUEST_URL": "https://example.invalid/id?job=test",
            "CHART_DIR": str(CHART), "GITHUB_STEP_SUMMARY": str(Path(tmp) / "summary"),
        }

    def test_registry_login_removed_when_the_publisher_exits(self):
        workflow = yaml.safe_load(WORKFLOW.with_name("docker.yml").read_text())
        step = workflow["jobs"]["publish"]["steps"][-1]
        for case in ("success", "sign"):
            with self.subTest(case=case), TemporaryDirectory() as tmp:
                env = self.publish_env(tmp, case)
                env["DOCKER_CONFIG"] = str(Path(tmp) / "docker")
                script = """
docker() {
    mkdir -p "$DOCKER_CONFIG"
    cat > "$DOCKER_CONFIG/config.json"
}
cosign() {
    grep -qx example-token "$DOCKER_CONFIG/config.json"
    touch signed
    [[ $CASE != sign ]]
}
"""
                script += step["run"].splitlines()[0] + """
aws ecr get-login-password | docker login
cosign sign
"""
                result = subprocess.run(["bash", "-eo", "pipefail", "-c", MOCKS + script], env=env,
                                        text=True, capture_output=True, cwd=tmp, check=False)
                self.assertEqual(result.returncode == 0, case == "success", result.stderr)
                self.assertTrue((Path(tmp) / "signed").exists())
                self.assertFalse(list(Path(tmp).rglob("config.json")))
                self.assertFalse(list(Path(tmp).glob("ecr.*")))

    def test_publish(self):
        push = STEPS[-1]["run"]
        auth_errors = ("oidc", "empty", "sts", "account", "role")
        for case in ("new", "existing", "denied", "password", "login", "upload", *auth_errors):
            with self.subTest(case=case), TemporaryDirectory() as tmp:
                summary = Path(tmp) / "summary"
                summary.touch()
                env = self.publish_env(tmp, case)
                proc = subprocess.run(["bash", "-eo", "pipefail", "-c", MOCKS + push], env=env,
                                      text=True, capture_output=True, cwd=tmp, check=False)
                self.assertEqual(proc.returncode == 0, case in ("new", "existing"), proc.stderr)
                combined = proc.stdout + proc.stderr + summary.read_text()
                for private in ("123456789012", "example-token", "request-token", "oidc-token",
                                "role-identifier", "example-publisher", "us-east-2", "arn:aws:"):
                    self.assertNotIn(private, combined)
                self.assertEqual((Path(tmp) / "ecr-called").exists(), case not in auth_errors)
                self.assertFalse(list(Path(tmp).glob("ecr.*")))
                self.assertFalse(list(Path(tmp).rglob("helm-registry.json")))
                self.assertEqual(summary.read_text(),
                                 f"Published walshadow {self.version} to ECR\n" if case == "new" else "")


if __name__ == "__main__":
    unittest.main()
