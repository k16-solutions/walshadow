import json
import subprocess
import tempfile
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[1]
FIXTURES = ROOT / "fixtures"
NAMESPACE = "walshadow-tenant-api-staging"


def render(shared, inventory, *extra):
    with tempfile.TemporaryDirectory() as directory:
        inputs = Path(directory)
        args = ["helm", "template", "tenant-api", "chart", "-n", NAMESPACE, "-f", "fixtures/release.yaml"]
        for name, data in [("shared", shared), ("inventory", inventory)]:
            file = inputs / name
            file.write_text(json.dumps(data))
            args.extend(["--set-file", f"{name}={file}"])
        return subprocess.run([*args, *extra], cwd=ROOT, text=True, capture_output=True)


class Deployment(unittest.TestCase):
    def setUp(self):
        self.shared = json.loads((FIXTURES / "tenant-api.json").read_text())
        self.inventory = json.loads((FIXTURES / "inventory.json").read_text())

    def test_scope_and_secret_delivery(self):
        result = render(self.shared, self.inventory)
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = list(yaml.safe_load_all(result.stdout))
        resources = {(d["kind"], d["metadata"].get("namespace"), d["metadata"]["name"]): d for d in docs}
        self.assertEqual(len(resources), len(docs))
        settings = resources["ConfigMap", NAMESPACE, "tenant-api"]["data"]
        self.assertEqual(json.loads(settings["tenant-api.json"]), self.shared)
        self.assertEqual(json.loads(settings["inventory.json"]), self.inventory)
        self.assertEqual([d["rules"] for d in docs if d["kind"] == "ClusterRole"], [
            [{"apiGroups": ["authentication.k8s.io"], "resources": ["tokenreviews"], "verbs": ["create"]}]
        ])
        expected = {}
        refs = {self.shared["snowflake"]["provisioner_secret_name"]}
        for key, release in self.shared["clusters"].items():
            cluster = self.inventory["clusters"][key]
            expected[release["namespace"]] = [{
                "apiGroups": ["external-secrets.io"],
                "resources": ["externalsecrets"],
                "resourceNames": [cluster["external_secret"]],
                "verbs": ["get", "patch"],
            }]
            refs.update((cluster["registry_secret_name"], cluster["preflight_secret_name"]))
        self.assertEqual({d["metadata"]["namespace"]: d["rules"] for d in docs if d["kind"] == "Role"}, expected)
        for doc in docs:
            if doc["kind"] in ("RoleBinding", "ClusterRoleBinding"):
                self.assertEqual(doc["subjects"], [{"kind": "ServiceAccount", "name": "tenant-api", "namespace": NAMESPACE}])
                ref = doc["roleRef"]
                self.assertIn((ref["kind"], doc["metadata"].get("namespace"), ref["name"]), resources)
        policy = resources["ValidatingAdmissionPolicy", None, NAMESPACE]["spec"]
        self.assertEqual(policy["failurePolicy"], "Fail")
        self.assertIn("object.spec == oldObject.spec", [v["expression"] for v in policy["validations"]])
        self.assertEqual(resources["ValidatingAdmissionPolicyBinding", None, NAMESPACE]["spec"]["validationActions"], ["Deny"])
        store = resources["SecretStore", NAMESPACE, "tenant-api"]["spec"]["provider"]["aws"]
        self.assertEqual(store["auth"]["jwt"]["serviceAccountRef"]["name"], "tenant-api-reader")
        provision = resources["ExternalSecret", NAMESPACE, "tenant-api-credentials"]["spec"]
        self.assertNotIn("dataFrom", provision)
        self.assertEqual({entry["remoteRef"]["key"] for entry in provision["data"]}, refs)
        self.assertTrue(all("/tenant/" not in ref for ref in refs))
        self.assertNotIn("Secret", [d["kind"] for d in docs])
        deployment = resources["Deployment", NAMESPACE, "tenant-api"]["spec"]
        self.assertEqual(deployment["replicas"], 1)
        self.assertEqual(deployment["strategy"]["type"], "Recreate")
        pod = deployment["template"]["spec"]
        self.assertEqual(pod["serviceAccountName"], "tenant-api")
        self.assertTrue(pod["securityContext"]["runAsNonRoot"])
        container, = pod["containers"]
        self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
        self.assertFalse(container["securityContext"]["allowPrivilegeEscalation"])
        self.assertTrue(all("subPath" not in m for m in container["volumeMounts"]))
        credentials = next(v for v in pod["volumes"] if v["name"] == "credentials")
        self.assertIn({"configMap": {
            "name": "postgres-roots", "items": [{"key": "ca.crt", "path": "postgres-ca.crt"}],
        }}, credentials["projected"]["sources"])
        self.assertEqual(resources["PersistentVolumeClaim", NAMESPACE, "tenant-api-journal"]["spec"]["accessModes"], ["ReadWriteOncePod"])
        self.assertEqual(resources["Service", NAMESPACE, "tenant-api"]["spec"]["type"], "ClusterIP")

    def test_egress_and_optional_prometheus_credentials(self):
        self.inventory["clusters"]["west"]["port"] = 5433
        result = render(self.shared, self.inventory, "--set", "prometheusCaConfigMap=metrics-ca,prometheusTokenSecret=metrics-reader")
        self.assertEqual(result.returncode, 0, result.stderr)
        docs = list(yaml.safe_load_all(result.stdout))
        policy, = (d["spec"] for d in docs if d["kind"] == "NetworkPolicy")
        self.assertEqual(set(policy["policyTypes"]), {"Ingress", "Egress"})
        dns, api, source, https, metrics = policy["egress"]
        self.assertEqual(dns["to"], [{
            "namespaceSelector": {"matchLabels": {"kubernetes.io/metadata.name": "kube-system"}},
            "podSelector": {"matchLabels": {"k8s-app": "kube-dns"}},
        }])
        self.assertEqual({(p["protocol"], p["port"]) for p in dns["ports"]}, {("UDP", 53), ("TCP", 53)})
        for rule, expected, ports in [
            (api, ["192.0.2.1/32"], {443, 6443}),
            (source, ["192.0.2.16/28"], {5432, 5433}),
            (https, ["198.51.100.0/24"], {443}),
            (metrics, ["203.0.113.42/32"], {443}),
        ]:
            self.assertEqual(rule["to"], [{"ipBlock": {"cidr": cidr}} for cidr in expected])
            self.assertEqual({(p["protocol"], p["port"]) for p in rule["ports"]}, {("TCP", p) for p in ports})
        pod, = (d["spec"]["template"]["spec"] for d in docs if d["kind"] == "Deployment")
        sources, = (v["projected"]["sources"] for v in pod["volumes"] if v["name"] == "credentials")
        self.assertIn({"configMap": {"name": "metrics-ca", "items": [
            {"key": "ca.crt", "path": "prometheus-ca.crt"},
        ]}}, sources)
        self.assertIn({"secret": {"name": "metrics-reader", "items": [
            {"key": "token", "path": "prometheus-token"},
        ]}}, sources)

    def test_egress_binds_each_cluster_to_its_own_networks(self):
        self.inventory["clusters"]["west"]["port"] = 5433
        ranges = {"east": ["192.0.2.16/32", "192.0.2.17/32"], "west": ["192.0.2.18/32"]}
        result = render(self.shared, self.inventory, "--set-json", f"networkPolicy.sourceCIDRs={json.dumps(ranges)}")
        self.assertEqual(result.returncode, 0, result.stderr)
        policy, = (d["spec"] for d in yaml.safe_load_all(result.stdout) if d["kind"] == "NetworkPolicy")
        self.assertEqual({
            (peer["ipBlock"]["cidr"], port["protocol"], port["port"])
            for rule in policy["egress"][2:-2]
            for peer in rule["to"]
            for port in rule["ports"]
        }, {("192.0.2.16/32", "TCP", 5432), ("192.0.2.17/32", "TCP", 5432), ("192.0.2.18/32", "TCP", 5433)})
        for invalid in [
            {"east": ranges["east"]}, {**ranges, "unused": ranges["west"]},
            {**ranges, "east": []}, {**ranges, "west": ["0.0.0.0/0"]}, {**ranges, "east": ["::/0"]},
        ]:
            with self.subTest(catalog=invalid):
                result = render(self.shared, self.inventory, "--set-json", f"networkPolicy.sourceCIDRs={json.dumps(invalid)}")
                self.assertNotEqual(result.returncode, 0)
                self.assertIn("sourceCIDRs", result.stderr)
                self.assertEqual(result.stdout, "")

    def test_empty_inventory_never_allows_all_source_ports(self):
        self.shared["clusters"] = {}
        self.inventory["clusters"] = {}
        result = render(self.shared, self.inventory)
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("at least one source cluster", result.stderr)
        self.assertEqual(result.stdout, "")

    def test_egress_rejects_missing_or_unrestricted_ranges(self):
        for field in ("apiServerCIDRs", "sourceCIDRs", "httpsCIDRs", "prometheusCIDRs"):
            for value in ("[]", '["0.0.0.0/0"]', '["::/0"]'):
                with self.subTest(field=field, value=value):
                    result = render(self.shared, self.inventory, "--set-json", f"networkPolicy.{field}={value}")
                    self.assertNotEqual(result.returncode, 0)
                    self.assertIn(field, result.stderr)

    def test_reject_unsafe_inputs(self):
        for extra in [
            ["-n", "default"],
            ["--set", "roleArn=arn:aws:iam::123456789012:role/ws-api-secrets-staging"],
            ["--set", "roleArn=arn:aws:iam::999999999999:role/other"],
            ["--set", "image=example.invalid/api:latest"],
        ]:
            with self.subTest(extra=extra):
                self.assertNotEqual(render(self.shared, self.inventory, *extra).returncode, 0)
        for key, field, value in [
            ("", "environment", "production"),
            ("", "clusters", {}),
            ("", "tiers", {}),
            ("", "prometheus_url", "https://user:DO-NOT-RENDER@example.invalid"),
            ("east", "host", "-----BEGIN PRIVATE KEY-----DO-NOT-RENDER"),
            ("east", "password", "DO-NOT-RENDER"),
            ("east", "external_secret", "ws-east-walshadow-source"),
            ("east", "registry_schema", "public.tenant"),
            ("east", "registry_schema", "MixedCase"),
            ("east", "registry_schema", "pg_registry"),
            ("east", "registry_schema", "1schema"),
            ("east", "registry_schema", "a" * 64),
            ("east", "registry_secret_name", "walshadow/staging/ws-east/tenant/acme"),
            ("east", "registry_secret_name", "walshadow/staging/ws-west/api/registry-east"),
            ("east", "preflight_secret_name", "walshadow/staging/ws-east/source/postgres"),
            ("east", "preflight_secret_name", "walshadow/production/ws-east/api/preflight"),
        ]:
            with self.subTest(field=field):
                inv = json.loads(json.dumps(self.inventory))
                target = inv["clusters"][key] if key else inv
                target[field] = value
                result = render(self.shared, inv)
                self.assertNotEqual(result.returncode, 0)
                self.assertNotIn("DO-NOT-RENDER", result.stdout + result.stderr)
        self.shared["clusters"]["west"]["namespace"] = "ws-east"
        self.inventory["clusters"]["west"]["external_secret"] = "ws-east-walshadow-keys"
        self.assertNotEqual(render(self.shared, self.inventory).returncode, 0)

    def test_tenant_key_must_be_dedicated_and_local(self):
        arn = self.shared.pop("tenant_key_arn")
        self.assertNotEqual(render(self.shared, self.inventory).returncode, 0)
        for key in [
            None, 42, "", self.shared["stage"]["kms_key_arn"],
            arn.replace("us-east-2", "us-east-1"),
            arn.replace("123456789012", "999999999999"),
            arn.replace("key/", "alias/"), arn + "/extra",
        ]:
            with self.subTest(key=key):
                self.shared["tenant_key_arn"] = key
                self.assertNotEqual(render(self.shared, self.inventory).returncode, 0)
        self.shared["tenant_key_arn"] = arn.split("/")[0] + "/mrk-" + "a" * 32
        self.assertEqual(render(self.shared, self.inventory).returncode, 0)


if __name__ == "__main__":
    unittest.main()
