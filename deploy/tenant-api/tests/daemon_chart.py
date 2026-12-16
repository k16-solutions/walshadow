import json
import os
import re
import subprocess
import tomllib
import unittest
from pathlib import Path

import yaml

from chart import FIXTURES, render


class DaemonContract(unittest.TestCase):
    def test_sql_registry_key_mount_and_scrape_labels(self):
        chart = Path(os.environ["DAEMON_CHART"])
        shared = json.loads((FIXTURES / "tenant-api.json").read_text())
        inventory = json.loads((FIXTURES / "inventory.json").read_text())
        inventory["clusters"]["west"]["registry_schema"] = "order"
        api = render(shared, inventory)
        self.assertEqual(api.returncode, 0, api.stderr)
        roles = {d["metadata"]["namespace"]: d["rules"] for d in yaml.safe_load_all(api.stdout) if d["kind"] == "Role"}
        for name, cluster in inventory["clusters"].items():
            with self.subTest(cluster=name):
                placement = shared["clusters"][name]
                release = placement["release"]
                namespace = placement["namespace"]
                schema = cluster.get("registry_schema", "walshadow")
                args = [
                    "helm", "template", release, chart, "-n", namespace,
                    "-f", chart / "ci/sql-registry-values.yaml",
                    "--set", f"source.host={cluster['host']},source.dbname={cluster['admin_database']}",
                    "--set", f"source.pgMajor={cluster['pg_major']},image.tag=sha-0000000-pg{cluster['pg_major']}",
                    "--set", f"tenantRegistry.schema={schema},tenantRegistry.capacity={cluster['capacity']}",
                    "--set", f"secrets.external.environment={shared['environment']},metrics.podMonitor.enabled=true",
                ]
                docs = list(yaml.safe_load_all(subprocess.check_output(args, text=True)))
                sts, = [d for d in docs if d["kind"] == "StatefulSet"]
                fullname = sts["metadata"]["name"]
                by_name = {(d["kind"], d["metadata"]["name"]): d["spec"] for d in docs if "spec" in d}
                key_secret = fullname + "-keys"
                self.assertEqual(roles[namespace], [{
                    "apiGroups": ["external-secrets.io"], "resources": ["externalsecrets"],
                    "resourceNames": [key_secret], "verbs": ["get", "patch"],
                }])
                external = by_name["ExternalSecret", key_secret]
                source, = external["dataFrom"]
                pattern = source["find"]["name"]["regexp"]
                rewrite, = source["rewrite"]
                prefix = f"walshadow/{shared['environment']}/{release}/tenant/"
                self.assertEqual(source["find"]["path"], prefix)
                for client in cluster["clients"].values():
                    tenant = client["tenant"]
                    key = prefix + tenant + "/snowflake-key"
                    self.assertRegex(key, pattern)
                    self.assertNotRegex(prefix + tenant, pattern)
                    rule = rewrite["regexp"]
                    self.assertEqual(re.sub(rule["source"], rule["target"].replace("${1}", r"\1"), key), tenant + ".p8")
                pod = sts["spec"]["template"]["spec"]
                volume, = [v for v in pod["volumes"] if v["name"] == "secrets"]
                secret, = volume["projected"]["sources"]
                self.assertEqual(secret["secret"]["name"], external.get("target", {}).get("name", key_secret))
                mount, = [v for v in pod["containers"][0]["volumeMounts"] if v["name"] == "secrets"]
                self.assertTrue(mount["readOnly"])
                self.assertNotIn("subPath", mount)
                self.assertEqual(mount["mountPath"], "/run/secrets/walshadow")
                config, = [tomllib.loads(d["data"]["walshadow.toml"]) for d in docs if d["kind"] == "ConfigMap" and d["metadata"]["name"] == fullname]
                self.assertEqual(config["snowflake_policy"]["credential_dir"], mount["mountPath"])
                self.assertEqual(config["tenants"]["registry"], "sql")
                self.assertEqual(config["tenants"]["registry_schema"], schema)
                self.assertEqual(config["source"]["dbname"], cluster["admin_database"])
                endpoint, = by_name["PodMonitor", fullname]["podMetricsEndpoints"]
                self.assertIn({"targetLabel": "walshadow_release", "replacement": release}, endpoint["relabelings"])


if __name__ == "__main__":
    unittest.main()
