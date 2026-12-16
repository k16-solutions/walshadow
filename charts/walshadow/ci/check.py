import json
import os
from pathlib import Path
import subprocess
import tarfile
from tempfile import TemporaryDirectory
import tomllib
import unittest

import yaml


CHART = Path(__file__).resolve().parents[1]
FIXTURES = CHART / "ci"
MONITORING = Path(os.environ.get("MONITORING_DIR", CHART.parents[1] / "monitoring"))


def render(name, overrides=None, *, chart=CHART, reject=False, upgrade=False, files=None):
    args = ["helm", "template", "walshadow", chart, "--namespace", "walshadow",
            "-f", FIXTURES / f"{name}-values.yaml", "-f", "-"]
    if upgrade:
        args.append("--is-upgrade")
    for key, path in (files or {}).items():
        args.extend(["--set-file", f"{key}={path}"])
    result = subprocess.run(args, input=json.dumps(overrides or {}), text=True, capture_output=True)
    if reject:
        if result.returncode == 0:
            raise AssertionError(f"Helm accepted invalid {name} values: {overrides}")
        return
    if result.returncode:
        raise AssertionError(result.stderr)
    docs = [doc for doc in yaml.safe_load_all(result.stdout) if doc]
    return {(doc["kind"], doc["metadata"]["name"]): doc for doc in docs}


def config(docs):
    return docs["ConfigMap", "walshadow"]["data"]


def stateful(docs):
    return docs["StatefulSet", "walshadow"]["spec"]


def check_rules(docs):
    spec = docs["PrometheusRule", "walshadow"]["spec"]
    subprocess.run(["promtool", "check", "rules", "/dev/stdin"],
                   input=yaml.safe_dump(spec), text=True, check=True)
    return spec


class Chart(unittest.TestCase):
    def test_image_digest(self):
        legacy = stateful(render("legacy"))["template"]["spec"]
        self.assertEqual(legacy["containers"][0]["image"], "walshadow:pg18")
        digest = "sha256:" + "a" * 64
        docs = render("legacy", {"image": {"digest": digest}, "reloader": {"enabled": True}})
        pod = stateful(docs)["template"]["spec"]
        hook = docs["Pod", "walshadow-check"]["spec"]
        images = [c["image"] for c in pod["initContainers"] + pod["containers"] + hook["containers"]]
        self.assertEqual(images, [f"walshadow:pg18@{digest}"] * 4)
        for bad in (digest[:-1], digest.upper(), "latest"):
            render("legacy", {"image": {"digest": bad}}, reject=True)
        render("sql-registry", {"image": {"tag": "pg17", "digest": digest}}, reject=True)

    def test_static(self):
        docs = render("snowflake-tenants")
        spec = stateful(docs)
        self.assertEqual(spec["replicas"], 1)
        self.assertEqual(spec["persistentVolumeClaimRetentionPolicy"],
                         {"whenDeleted": "Retain", "whenScaled": "Retain"})
        claim = spec["volumeClaimTemplates"][0]["spec"]
        self.assertEqual(claim["accessModes"], ["ReadWriteOncePod"])
        self.assertEqual(claim["storageClassName"], "walshadow-gp3")
        pod = spec["template"]["spec"]
        self.assertFalse(pod["automountServiceAccountToken"])
        self.assertEqual(pod["terminationGracePeriodSeconds"], 900)
        self.assertEqual(pod["securityContext"]["fsGroup"], 70)
        self.assertEqual(pod["nodeSelector"]["karpenter.sh/nodepool"], "walshadow")
        for container in pod["containers"] + pod["initContainers"]:
            self.assertTrue(container["securityContext"]["readOnlyRootFilesystem"])
            self.assertEqual(container["resources"]["requests"], container["resources"]["limits"])
        daemon = pod["containers"][0]
        self.assertNotIn("--temporary-slot", daemon["args"])
        self.assertEqual(daemon["startupProbe"]["tcpSocket"]["port"], "metrics")
        self.assertEqual(daemon["livenessProbe"]["httpGet"]["path"], "/healthz")
        self.assertEqual(daemon["readinessProbe"]["httpGet"]["path"], "/readyz")
        mounts = {m["name"]: m for m in daemon["volumeMounts"]}
        for name in ("source-login", "secrets", "config-live"):
            self.assertTrue(mounts[name]["readOnly"])
            self.assertNotIn("subPath", mounts[name])
        volumes = {v["name"]: v for v in pod["volumes"]}
        self.assertEqual(volumes["source-login"]["secret"]["defaultMode"], 0o440)
        self.assertEqual(volumes["secrets"]["projected"]["defaultMode"], 0o440)
        self.assertEqual(volumes["shm"]["emptyDir"]["medium"], "Memory")
        root = tomllib.loads(config(docs)["walshadow.toml"])
        login = Path(root["source"]["credentials_file"])
        self.assertEqual(str(login.parent), mounts["source-login"]["mountPath"])
        keys = Path(root["snowflake_policy"]["credential_dir"])
        self.assertEqual(str(keys), mounts["secrets"]["mountPath"])
        self.assertFalse(login.is_relative_to(keys))
        self.assertEqual(root["tenants"]["registry"], "config")
        self.assertEqual(root["source"]["sslmode"], "verify-full")
        self.assertEqual(root["source"]["replica_host"], "standby.example.internal")
        self.assertEqual(root["memory"]["resident_payload_max"], 536870912)
        policy = docs["NetworkPolicy", "walshadow"]["spec"]
        self.assertEqual(policy["podSelector"], spec["selector"])
        self.assertEqual(policy["ingress"][0]["ports"], [{"protocol": "TCP", "port": "metrics"}])
        self.assertEqual([e["ports"][0]["port"] for e in policy["egress"]], [53, 5432, 443])
        self.assertTrue(all(e["to"] for e in policy["egress"]))
        self.assertEqual(docs["PodDisruptionBudget", "walshadow"]["spec"]["maxUnavailable"], 1)

    def test_dedicated_node_toleration(self):
        for name, kind in (("snowflake-tenants", "StatefulSet"),
                           ("sql-registry", "StatefulSet"), ("trial", "Job")):
            with self.subTest(name=name):
                pod = render(name)[kind, "walshadow"]["spec"]["template"]["spec"]
                self.assertEqual(pod["tolerations"], [{
                    "key": "walshadow.example.org/dedicated", "operator": "Exists", "effect": "NoSchedule",
                }])

    def test_copy_concurrency(self):
        root = tomllib.loads(config(render("snowflake-tenants"))["walshadow.toml"])
        self.assertNotIn("copy_concurrency", root["bootstrap"])
        docs = render("snowflake-tenants", {"tenantRegistry": {"copyConcurrency": 3}})
        self.assertEqual(tomllib.loads(config(docs)["walshadow.toml"])["bootstrap"]["copy_concurrency"], 3)
        render("snowflake-tenants", {"tenantRegistry": {"copyConcurrency": 0}}, reject=True)
        render("trial", {"tenantRegistry": {"copyConcurrency": 2}}, reject=True)

    def test_sql(self):
        docs = render("sql-registry")
        root = tomllib.loads(config(docs)["walshadow.toml"])
        self.assertEqual(root, tomllib.loads((FIXTURES / "sql-registry.toml").read_text()))
        source = docs["ExternalSecret", "walshadow-source"]["spec"]
        self.assertEqual(source["refreshInterval"], "5m")
        self.assertEqual(source["data"][0]["remoteRef"]["key"], "walshadow/staging/walshadow/source/postgres")
        keys = docs["ExternalSecret", "walshadow-keys"]["spec"]
        self.assertEqual(keys["refreshInterval"], "5m")
        self.assertEqual(keys["target"], {"creationPolicy": "Owner", "deletionPolicy": "Merge"})
        discovery, = keys["dataFrom"]
        self.assertEqual(discovery["find"]["path"], "walshadow/staging/walshadow/tenant/")
        self.assertRegex("walshadow/staging/walshadow/tenant/acme/snowflake-key",
                         discovery["find"]["name"]["regexp"])
        self.assertNotRegex("walshadow/staging/walshadow/tenant/acme",
                            discovery["find"]["name"]["regexp"])
        store = docs["SecretStore", "walshadow"]["spec"]
        self.assertEqual(store["provider"]["aws"]["auth"]["jwt"]["serviceAccountRef"]["name"],
                         "walshadow-secrets")
        self.assertNotEqual(docs["ServiceAccount", "walshadow-secrets"]["metadata"]["annotations"],
                            docs["ServiceAccount", "walshadow"]["metadata"]["annotations"])

    def test_monitoring(self):
        docs = render("monitoring")
        pod = stateful(docs)["template"]["spec"]
        daemon, reload = pod["containers"]
        self.assertEqual(reload["image"], daemon["image"])
        self.assertEqual(reload["securityContext"], daemon["securityContext"])
        self.assertEqual(reload["command"], ["walshadow-reload"])
        self.assertEqual(reload["resources"]["requests"], reload["resources"]["limits"])
        self.assertEqual({m["name"] for m in reload["volumeMounts"]}, {"config-live", "control"})
        self.assertTrue(all(m["readOnly"] for m in reload["volumeMounts"]))
        ports = docs["NetworkPolicy", "walshadow"]["spec"]["ingress"][0]["ports"]
        self.assertEqual([p["port"] for p in ports], ["metrics", "reload-metrics"])
        monitor = docs["PodMonitor", "walshadow"]["spec"]
        self.assertEqual(monitor["selector"], stateful(docs)["selector"])
        endpoints = monitor["podMetricsEndpoints"]
        self.assertEqual([e["port"] for e in endpoints], ["metrics", "reload-metrics"])
        for endpoint, job in zip(endpoints, ["walshadow", "walshadow-reloader"]):
            self.assertEqual({r["targetLabel"]: r["replacement"] for r in endpoint["relabelings"]},
                             {"job": job, "cluster": "source-example", "walshadow_release": "walshadow"})
        rules = check_rules(docs)
        expression = rules["groups"][0]["rules"][0]["expr"]
        self.assertIn("increase(walshadow_config_reload_failures_total", expression)
        self.assertNotIn("walshadow_config_reload_success", expression)
        summary = rules["groups"][0]["rules"][0]["annotations"]["summary"]
        self.assertIn("{{ $labels.cluster }}", summary)
        dashboard = docs["ConfigMap", "walshadow-dashboards"]
        self.assertEqual(dashboard["metadata"]["labels"]["grafana_dashboard"], "1")
        self.assertEqual(json.loads(dashboard["data"]["example.json"])["uid"], "reloads")

    def test_package_without_monitoring(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        out = root / "out"
        script = FIXTURES / "package.sh"
        subprocess.run(["bash", script, out], cwd=root, check=True)
        package, = out.glob("walshadow-*.tgz")
        with tarfile.open(package) as archive:
            self.assertIn("walshadow/Chart.yaml", archive.getnames())
            self.assertFalse(any(p.startswith("walshadow/monitoring/") for p in archive.getnames()))
        bundle = root / "monitoring"
        explicit = subprocess.run(["bash", script, bundle, out], cwd=root, capture_output=True)
        self.assertNotEqual(explicit.returncode, 0)
        bundle.mkdir()
        (bundle / "rules.yaml").write_text("groups: []\n")
        partial = subprocess.run(["bash", script, out], cwd=root, capture_output=True)
        self.assertNotEqual(partial.returncode, 0)

    def test_monitoring_files(self):
        directory = MONITORING
        if not directory.exists() and "MONITORING_DIR" not in os.environ:
            directory = Path(self.enterContext(TemporaryDirectory()))
            metrics = yaml.safe_load((FIXTURES / "monitoring-values.yaml").read_text())["metrics"]
            (directory / "rules.yaml").write_text(metrics["rules"]["file"])
            (directory / "postgres-exporter.yaml").write_text("walshadow_pg_expected_slot: {}\n")
            (directory / "dashboards").mkdir()
            for name, dashboard in metrics["dashboards"]["files"].items():
                (directory / "dashboards" / f"{name}.json").write_text(dashboard)
        output = Path(self.enterContext(TemporaryDirectory()))
        if directory.name == "monitoring":
            subprocess.run(["bash", FIXTURES / "package.sh", output], cwd=directory.parent, check=True)
        else:
            subprocess.run(["bash", FIXTURES / "package.sh", directory, output], check=True)
        package, = output.glob("walshadow-*.tgz")
        with tarfile.open(package) as archive:
            archive.extractall(output, filter="data")
        chart = output / "walshadow"
        original = directory
        directory = chart / "monitoring"
        for path in [original / "rules.yaml", original / "postgres-exporter.yaml",
                     *(original / "dashboards").glob("*.json")]:
            self.assertEqual((directory / path.relative_to(original)).read_bytes(), path.read_bytes())
        queries = yaml.safe_load((directory / "postgres-exporter.yaml").read_text())
        self.assertIn("walshadow_pg_expected_slot", queries)
        rules = directory / "rules.yaml"
        dashboards = sorted((directory / "dashboards").glob("*.json"))
        self.assertTrue(dashboards)
        files = {f"metrics.dashboards.files.{path.stem}": path for path in dashboards}
        files["metrics.rules.file"] = rules
        docs = render("snowflake-tenants", {"metrics": {
            "rules": {"enabled": True},
            "dashboards": {"enabled": True},
        }}, chart=chart, files=files)
        self.assertEqual(check_rules(docs), yaml.safe_load(rules.read_text()))
        for path in dashboards:
            data = docs["ConfigMap", "walshadow-dashboards"]["data"]
            self.assertEqual(json.loads(data[path.name]), json.loads(path.read_text()))

    def test_trial(self):
        docs = render("trial")
        self.assertNotIn(("StatefulSet", "walshadow"), docs)
        self.assertNotIn(("ConfigMap", "walshadow-live"), docs)
        self.assertTrue(docs["ConfigMap", "walshadow"]["immutable"])
        job = docs["Job", "walshadow"]["spec"]
        self.assertEqual(job["backoffLimit"], 0)
        self.assertEqual(job["activeDeadlineSeconds"], 900)
        pod = job["template"]["spec"]
        self.assertEqual(pod["restartPolicy"], "Never")
        self.assertEqual(pod["activeDeadlineSeconds"], 900)
        prepare = pod["initContainers"][0]["command"][-1]
        self.assertIn("walshadow-preflight --require-standby", prepare)
        self.assertIn("walshadow-stream validate", prepare)
        args = pod["containers"][0]["args"]
        for arg in ("--temporary-slot", "--slot=walshadow_trial_a1", "--bootstrap-mode=direct",
                    "--bootstrap-max-rate-kib=8192"):
            self.assertEqual(args.count(arg), 1)
        root = tomllib.loads(config(docs)["walshadow.toml"])
        self.assertEqual(root["source"]["replica_user"], "|replica")
        self.assertEqual(root["bootstrap"]["copy_concurrency"], 1)
        for ident, source, dest in (("demo_1", "client1", "WALSHADOW_CLIENT1"),
                                    ("demo-2", "client-2", "WALSHADOW_CLIENT_2")):
            tenant = tomllib.loads(config(docs)[f"60-tenant-{ident}.toml"])["tenant"][ident]
            self.assertEqual(tenant["dbname"], source)
            self.assertIs(tenant["stream"]["replicate_all"], False)
            self.assertEqual(tenant["table"], {"public": {"orders": {"replicate": True}}})
            sf = tenant["snowflake"]
            self.assertNotIn("user", sf)
            self.assertEqual(sf["database"], dest + "_DB")
            self.assertEqual(sf["role"], dest + "_ACCESS")
            self.assertEqual(sf["stage"]["name"], dest + "_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE")
            self.assertEqual(sf["stage"]["prefix"], "experiment/demo/" + source)
            self.assertEqual(sf["stage"]["run_prefix"], "trial_a1")
            self.assertIs(sf["primary_role_only"], True)
            self.assertEqual(sf["internal_schema"], "WALSHADOW_RUN_A1_INTERNAL")
            self.assertEqual(sf["schema_mapping"], {"public": "WALSHADOW_RUN_A1_PUBLIC"})
            self.assertEqual(sf["auth"]["private_key_file"], f"/run/secrets/walshadow/{ident}.p8")

    def test_trial_backup_budget(self):
        for estimate in (None, 0, -1, 1.5, 2**64):
            with self.subTest(estimate=estimate):
                render("trial", {"trial": {"estimatedBackupMiB": estimate}}, reject=True)
        for rate, seconds in ((32, 64), (8192, 900), (1048576, 86400)):
            limit = rate * seconds // 1024
            for size in (limit - 1, limit, limit + 1):
                with self.subTest(rate=rate, seconds=seconds, size=size):
                    trial = {"bootstrapMaxRateKiB": rate, "deadlineSeconds": seconds,
                             "estimatedBackupMiB": size}
                    render("trial", {"trial": trial}, reject=size >= limit)
        render("trial", {"trial": {"bootstrapMaxRateKiB": 32, "deadlineSeconds": 33,
                                  "estimatedBackupMiB": 1}})

    def test_trial_prefix(self):
        trial = {"stage": {"prefix": "test_02/region-a"}}
        render("trial", {"trial": trial}, reject=True)
        trial["verifiedDestinations"] = {
            ident: {"stageUrl": f"s3://walshadow-example-stage/test_02/region-a/{database}/"}
            for ident, database in (("demo_1", "client1"), ("demo-2", "client-2"))
        }
        docs = render("trial", {"trial": trial})
        tenant = tomllib.loads(config(docs)["60-tenant-demo_1.toml"])["tenant"]["demo_1"]
        self.assertEqual(tenant["snowflake"]["stage"]["prefix"], "test_02/region-a/client1")

    def test_trial_binding(self):
        for key, value in [
            ("dbname", "Client1"), ("database", "WALSHADOW_DEMO_1_DB"),
            ("database", "WALSHADOW_PROD_DB"), ("role", "WALSHADOW_CLIENT_2_ACCESS"),
            ("stageName", "WALSHADOW_CLIENT_2_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE"),
            ("stageUrl", "s3://walshadow-example-stage/experiment/demo/client-2/"),
        ]:
            with self.subTest(key=key, value=value):
                render("trial", {"trial": {"verifiedDestinations": {"demo_1": {key: value}}}},
                       reject=True)
        for source in ("prod", "Production", "data-prod", "client-2", "CLIENT_2"):
            name = "WALSHADOW_" + source.replace("-", "_").upper()
            binding = {
                "dbname": source, "database": name + "_DB", "role": name + "_ACCESS",
                "stageName": name + "_DB.WALSHADOW_INTERNAL.WALSHADOW_STAGE",
                "stageUrl": f"s3://walshadow-example-stage/experiment/demo/{source}/",
            }
            with self.subTest(source=source):
                render("trial", {"trial": {
                    "tenants": {"demo_1": {"dbname": source}},
                    "verifiedDestinations": {"demo_1": binding},
                }}, reject=True)
        for override in [
            {"verifiedDestinations": None}, {"verifiedDestinations": {"demo_1": None}},
            {"tenants": {"demo_1": {"dbname": "client3"}}},
            {"stage": {"bucket": "another-bucket"}}, {"stage": {"prefix": "experiment/prod"}},
        ]:
            with self.subTest(override=override):
                render("trial", {"trial": override}, reject=True)

    def test_upgrade_preserves_probe_handlers(self):
        handlers = {"tcpSocket", "httpGet", "exec", "grpc"}
        raw = {"liveness": {"tcpSocket": {}},
               "readiness": {"tcpSocket": None, "httpGet": {"port": 9484, "path": "/health"}}}
        pod = stateful(render("legacy", {"probes": raw}, upgrade=True))["template"]["spec"]
        daemon = pod["containers"][0]
        self.assertEqual(daemon["livenessProbe"]["tcpSocket"], {"port": "metrics"})
        self.assertEqual(daemon["readinessProbe"]["httpGet"], raw["readiness"]["httpGet"])
        self.assertNotIn("tcpSocket", daemon["readinessProbe"])
        legacy = {"liveness": {"tcpSocket": {"port": "metrics"}},
                  "readiness": {"tcpSocket": {"port": 9484}}}
        if old := os.environ.get("PREVIOUS_CHART"):
            old_pod = stateful(render("legacy", {"probes": legacy}, chart=old))["template"]["spec"]
            legacy = {key: old_pod["containers"][0][key + "Probe"] for key in legacy}
        for probes in (legacy, {
            "startup": {"httpGet": {"path": "/boot", "port": 9484}},
            "liveness": {"exec": {"command": ["true"]}}, "readiness": {"grpc": {"port": 9484}},
        }):
            docs = render("legacy", {"probes": probes}, upgrade=True)
            daemon = stateful(docs)["template"]["spec"]["containers"][0]
            for name, expected in probes.items():
                actual = daemon[name + "Probe"]
                self.assertEqual(set(actual) & handlers, set(expected) & handlers)
                self.assertEqual({key: actual[key] for key in expected}, expected)
        render("legacy", {"probes": {"readiness": {
            "tcpSocket": {"port": 9484}, "httpGet": {"path": "/readyz", "port": 9484},
        }}}, reject=True, upgrade=True)

    @unittest.skipUnless(os.environ.get("WALSHADOW_STREAM"), "set WALSHADOW_STREAM to run chart init")
    def test_live_restart(self):
        docs = render("legacy")
        command = stateful(docs)["template"]["spec"]["initContainers"][0]["command"]
        with TemporaryDirectory() as folder:
            root = Path(folder)
            chart, live, work = (root / name for name in ("walshadow-chart", "walshadow-live", "walshadow"))
            for path in (chart, live, work):
                path.mkdir()
            for name, body in config(docs).items():
                (chart / name).write_text(body)
            script = command[-1].replace("/etc/walshadow", f"{root}/walshadow")
            script = script.replace("/var/lib/walshadow", f"{root}/data")
            script = script.replace("walshadow-stream validate", '"$WALSHADOW_STREAM" validate')
            projected = live / "40-live.toml"
            loaded = work / "walshadow.d/40-live.toml"
            projected.write_text("invalid = [")
            result = subprocess.run([*command[:-1], script], capture_output=True)
            self.assertNotEqual(result.returncode, 0)
            initial = "[stream]\npaused = true\n"
            projected.write_text(initial)
            subprocess.run([*command[:-1], script], check=True)
            self.assertEqual(loaded.read_text(), initial)
            self.assertTrue(loaded.resolve().is_relative_to(root / "data"))
            self.assertEqual((work / "walshadow.live").resolve(), projected)
            self.assertEqual((work / "startup.toml").read_bytes(), (chart / "walshadow.toml").read_bytes())
            scope = "20-scope.toml"
            (work / "walshadow.d" / scope).write_text("[ch]\nport = 9000\n")
            (work / "walshadow.d/50-api.toml").write_text("[stream]\npaused = false\n")
            startup = work / "startup.d"
            self.assertEqual(list(startup.iterdir()), [startup / scope])
            self.assertEqual((startup / scope).read_bytes(), (chart / scope).read_bytes())
            projected.write_text("invalid = [")
            loaded.unlink()
            subprocess.run([*command[:-1], script], check=True)
            self.assertEqual(loaded.read_text(), initial)

            base = chart / "walshadow.toml"
            base.write_text(base.read_text().replace("[ch]", "[ch]\nport = 70000"))
            self.assertIn("port = 70000", base.read_text())
            rejected = subprocess.run([*command[:-1], script], capture_output=True)
            self.assertNotEqual(rejected.returncode, 0)
            self.assertEqual(loaded.read_text(), initial)
            replacement = "[ch]\nport = 9000\n"
            projected.write_text(replacement)
            subprocess.run([*command[:-1], script], check=True)
            self.assertEqual(loaded.read_text(), replacement)
            self.assertEqual(loaded.resolve(), root / "data/live/40-live.toml")
            projected.write_text("invalid = [")
            subprocess.run([*command[:-1], script], check=True)
            self.assertEqual(loaded.read_text(), replacement)

    def test_rollout(self):
        before = stateful(render("legacy"))
        template = before["template"]
        self.assertIn("--retention-bytes=0", template["spec"]["containers"][0]["args"])
        after = render("legacy", {"liveConfig": "[stream]\nreplicate_all = false\n"})
        self.assertEqual(template, stateful(after)["template"])
        changed = stateful(render("legacy", {"config": "[source]\nhost = 'new'\n"}))["template"]
        self.assertNotEqual(template["metadata"], changed["metadata"])
        if old := os.environ.get("PREVIOUS_CHART"):
            original = stateful(render("legacy", chart=old))
            for key in ("selector", "serviceName", "volumeClaimTemplates", "podManagementPolicy"):
                self.assertEqual(original[key], before[key], key)
            if template["metadata"]["annotations"]["checksum/config"] != (
                    original["template"]["metadata"]["annotations"]["checksum/config"]):
                print("::warning::The rendered restart config changed. Allow time for a drain and recovery.")

    def test_rejections(self):
        render("trial", reject=True, upgrade=True)
        render("trial", {"reloader": {"enabled": True}}, reject=True)
        render("monitoring", {"reloader": {"port": 9484}}, reject=True)
        for rule in ("", "groups: []", "groups: [{rules: [{alert: MissingRunbook}]}]"):
            render("monitoring", {"metrics": {"rules": {"file": rule}}}, reject=True)
        render("monitoring", {"metrics": {"dashboards": {"files": {"bad": "{"}}}}, reject=True)
        render("legacy", {"metrics": {"dashboards": {"enabled": True}}}, reject=True)
        render("legacy", {"daemon": {"extraArgs": ["--temporary-slot"]}}, reject=True)
        render("legacy", {"extraFragments": {"40-live.toml": ""}}, reject=True)
        for invalid in ({"environment": "other"}, {"region": "cn-north-1"},
                        {"roleArn": ""}, {"roleArn": "arn:aws:iam::123456789012:role//bad"}):
            render("sql-registry", {"secrets": {"external": invalid}}, reject=True)
        render("snowflake-tenants", {"tenantRegistry": {"mode": "sql"}}, reject=True)
        for override in [
            {"source": {"pgMajor": 17}}, {"source": {"replicaUser": "user"}},
            {"source": {"slot": "Bad Slot"}}, {"tenantRegistry": {"mode": "sql"}},
            {"tenantRegistry": {"maxLagBytes": 0}}, {"daemon": {"bootstrapMode": "off"}},
            {"trial": {"bootstrapMaxRateKiB": 0}}, {"trial": {"accountUrl": "https://example.com"}},
            {"trial": {"stateMaxBytes": 0}}, {"trial": {"stage": {"prefix": "a/../b"}}},
            {"trial": {"runId": "a.b"}},
            {"trial": {"tenants": {"demo_1": {"database": "PROD"}}}},
            {"trial": {"tenants": {"demo_1": {"tables": [{"schema": "other", "name": "t"}]}}}},
            {"trial": {"tenants": {"demo_1": {"tables": []}}}},
            {"liveConfig": "[source]"}, {"env": [{"name": "WALSHADOW_PG_URL"}]},
            {"secrets": {"sourceSecretName": ""}}, {"networkPolicy": {"sourceCIDRs": []}},
            {"networkPolicy": {"httpsCIDRs": ["0.0.0.0/0"]}},
            {"persistence": {"retentionPolicy": {"whenDeleted": "Delete"}}},
            {"tenantRegistry": {"capacity": 3}, "trial": {"tenants": {
                "demo_2": {"dbname": "client3", "tables": [{"schema": "public", "name": "t"}]},
            }}},
        ]:
            with self.subTest(override=override):
                render("trial", override, reject=True)

    @unittest.skipUnless(os.environ.get("WALSHADOW_STREAM"), "set WALSHADOW_STREAM to validate rendered TOML")
    def test_validate(self):
        for name in ("legacy", "snowflake-tenants", "sql-registry", "trial", "monitoring"):
            with self.subTest(name=name), TemporaryDirectory() as folder:
                docs = render(name)
                root = Path(folder) / "walshadow.toml"
                fragments = root.with_suffix(".d")
                fragments.mkdir()
                for (kind, _), doc in docs.items():
                    if kind == "ConfigMap":
                        for filename, body in doc["data"].items():
                            if not filename.endswith(".toml"):
                                continue
                            path = root if filename == root.name else fragments / filename
                            path.write_text(body)
                if name == "trial":
                    (fragments / "65-users.toml").write_text(
                        'tenant.demo-2.snowflake.user = "SERVICE_2"\n'
                        'tenant.demo_1.snowflake.user = "SERVICE_1"\n'
                    )
                subprocess.run([os.environ["WALSHADOW_STREAM"], "validate", "--config", root], check=True)


if __name__ == "__main__":
    unittest.main()
