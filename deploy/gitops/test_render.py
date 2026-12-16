import base64
import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import tomllib
import yaml
from inventory import Invalid, load, validate
from render import API, check_storage, daemon_values, helm, verify_images

HERE = Path(__file__).resolve().parent
FIXTURES = HERE / "fixtures"
TERRAFORM = HERE.parent / "terraform"
API_NS = "walshadow-tenant-api-staging"
CALLER = "system:serviceaccount:product:backend"


def run(root, *command, check=True):
    return subprocess.run(
        [
            sys.executable,
            HERE / "render.py",
            *command,
            "--inventory-dir",
            root / "inventory",
            "--generated-dir",
            root / "generated",
        ],
        text=True,
        capture_output=True,
        check=check,
    )


def resources(text):
    return {
        (doc["kind"], doc["metadata"].get("namespace"), doc["metadata"]["name"]): doc
        for doc in yaml.safe_load_all(text)
    }


def daemon_manifests(text):
    releases = {}
    for raw in text.removeprefix("---\n").split("\n---\n"):
        metadata = yaml.safe_load(raw)["metadata"]
        if metadata.get("labels", {}).get("app.kubernetes.io/name") == "walshadow":
            release = metadata["labels"]["app.kubernetes.io/instance"]
            releases.setdefault(release, []).append(raw)
    return releases


class Inventory(unittest.TestCase):
    def test_release_variants_cover_the_deployed_majors(self):
        root = HERE.parents[1]
        jobs = yaml.safe_load((root / ".github/workflows/docker.yml").read_text())["jobs"]
        chart = load(root / "charts/walshadow/values.schema.json")
        majors = chart["properties"]["source"]["properties"]["pgMajor"]["enum"]
        for job in ("image", "publish"):
            variants = jobs[job]["strategy"]["matrix"]["variant"]
            self.assertEqual(
                {entry["name"]: entry["build"] for entry in variants},
                {**{f"pg{major}": major for major in majors}, "tenant-api": "tenant-api"},
            )

    def test_release_canary_includes_its_prerelease_suffix(self):
        data = load(FIXTURES / "inventory/staging.json")
        cluster = data["clusters"]["west"]
        cluster.update(pg_major=19, revision="0.1.7-k16.1")
        tag = "0.1.7-k16.1-pg19"
        data["daemon"]["digests"][tag] = "sha256:" + "9" * 64
        validate(data, "staging")
        self.assertEqual(daemon_values(data, "west", cluster)["image"]["tag"], tag)

    def test_require_digest_for_each_deployed_tag(self):
        data = load(FIXTURES / "inventory/staging.json")
        pins = data["daemon"].pop("digests")
        with self.assertRaisesRegex(Invalid, "digests"):
            validate(data, "staging")
        for invalid in (
            None,
            {},
            {"sha-0000000-pg17": "sha256:" + "1" * 64},
            {**pins, "sha-0000000-pg18": "sha256:" + "A" * 64},
            {**pins, "sha-0000000-pg18": "sha256:" + "8" * 63},
            {**pins, "sha-0000000-pg18": None},
            {**pins, "latest": "sha256:" + "1" * 64},
        ):
            with self.subTest(invalid=invalid), self.assertRaisesRegex(Invalid, "digest"):
                data["daemon"]["digests"] = invalid
                validate(data, "staging")

    def test_canary_revision_defaults_and_validation(self):
        data = load(FIXTURES / "inventory/staging.json")
        east = data["clusters"]["east"]
        west = data["clusters"]["west"]
        west["revision"] = "sha-9999999"
        with self.assertRaisesRegex(Invalid, "digest"):
            validate(data, "staging")
        data["daemon"]["digests"]["sha-9999999-pg17"] = "sha256:" + "9" * 64
        validate(data, "staging")
        for key, cluster, revision in [
            ("east", east, data["daemon"]["revision"]),
            ("west", west, "sha-9999999"),
        ]:
            image = daemon_values(data, key, cluster)["image"]
            self.assertEqual(image["tag"], f"{revision}-pg{cluster['pg_major']}")
            self.assertEqual(image["digest"], data["daemon"]["digests"][image["tag"]])
        for bad in ("", "latest", "1.2.3-", "1.2.3-rc..2", "1.2.3+build", "v1:DO-NOT-PRINT", None):
            west["revision"] = bad
            with self.subTest(bad=bad), self.assertRaisesRegex(Invalid, "revision"):
                validate(data, "staging")

    def test_helm_reports_only_literal_fail_messages(self):
        safe = "Use distinct API and External Secrets roles from the KMS account"
        template = "Error: execution error at (tenant-api/templates/workload.yaml:1:4): "
        for line, expected in [
            (template + safe, safe),
            (template + safe + " DO-NOT-PRINT", "values.schema.json"),
            ("Error: cannot parse DO-NOT-PRINT", "values.schema.json"),
        ]:
            result = subprocess.CompletedProcess([], 1, "DO-NOT-PRINT", line + "\nDO-NOT-PRINT")
            with self.subTest(line=line), patch("render.subprocess.run", return_value=result):
                with self.assertRaises(Invalid) as error:
                    helm(API, "tenant-api", API_NS, {}, [], False)
                self.assertIn(expected, str(error.exception))
                self.assertNotIn("DO-NOT-PRINT", str(error.exception))

    def test_refuse_unsafe_placements(self):
        fixture = load(FIXTURES / "inventory/staging.json")
        for field, value in [
            ("environment", "production"),
            ("west.environment", "production"),
            ("west.release", "../alpha"),
            ("west.namespace", API_NS),
            ("west.service_account", "alpha-daemon"),
            ("west.service_account", "alpha-walshadow-secrets"),
            ("west.service_account", "beta-walshadow-secrets"),
            ("west.service_account", "default"),
            ("west.admin_database", "support"),
            ("west.registry_schema", "walshadow.tenant"),
            ("west.registry_schema", "pg_walshadow"),
            ("west.port", True),
            ("west.port", 65536),
            ("west.pg_major", 15),
            ("west.pg_major", 20),
            ("west.slot", "invalid-slot"),
            ("west.source_secret_name", "walshadow/staging/alpha/source/postgres"),
            ("west.source_secret_name", "walshadow/staging/beta/source"),
            ("west.registry_secret_name", "walshadow/staging/alpha/api/registry"),
            ("west.preflight_secret_name", "walshadow/staging/beta/api/registry"),
            ("west.max_tables", 0),
            ("west.capacity", 501),
            ("west.tenant_limit", 0),
            ("west.clients", {"finance": {"tenant": "support"}}),
            ("west.clients", {"support": {"tenant": "acme"}}),
            ("west.clients", {"postgres": {"tenant": "support"}}),
            ("west.clients", {"support": {}}),
            ("west.clients", {"support": {"tenant": "default"}}),
            ("west.clients", {}),
            ("west.clients", None),
            ("clusters", {}),
            ("callers", {}),
            ("tiers", {}),
            ("prometheus_url", "https://user:secret@example.invalid"),
        ]:
            with self.subTest(field=field), self.assertRaises(Invalid):
                data = copy.deepcopy(fixture)
                if field.startswith("west."):
                    data["clusters"]["west"][field.split(".")[1]] = value
                else:
                    data[field] = value
                validate(data, "staging")

    def test_collisions_and_limits(self):
        fixture = load(FIXTURES / "inventory/staging.json")
        for release in ("alpha", "alpha-walshadow", "tenant-api"):
            with self.subTest(release=release), self.assertRaisesRegex(Invalid, "release|identity"):
                data = copy.deepcopy(fixture)
                west = data["clusters"]["west"]
                west["release"] = release
                for key in ("source_secret_name", "registry_secret_name", "preflight_secret_name"):
                    west[key] = west[key].replace("beta", release)
                validate(data, "staging")
        for limit in ("capacity", "tenant_limit"):
            with self.subTest(limit=limit), self.assertRaisesRegex(Invalid, "exceed"):
                data = copy.deepcopy(fixture)
                east = data["clusters"]["east"]
                east[limit] = 1
                east["clients"]["billing"] = {"tenant": "billing"}
                validate(data, "staging")
        east, west = fixture["clusters"]["east"], fixture["clusters"]["west"]
        west["host"] = east["host"]
        validate(fixture, "staging")
        west["port"] = east["port"]
        with self.assertRaisesRegex(Invalid, "host and port"):
            validate(fixture, "staging")

    def test_secondary_keys_are_public_and_unique(self):
        data = load(FIXTURES / "inventory/staging.json")
        east = data["clusters"]["east"]["clients"]["finance"]
        west = data["clusters"]["west"]["clients"]["support"]
        for key in ("not-base64", "U0VDUkVU"):
            with self.subTest(key=key), self.assertRaises(Invalid):
                east["secondary_public_key"] = key
                validate(data, "staging")
        header = bytes.fromhex("30820122300d06092a864886f70d01010105000382010f003082010a0282010100")
        public = base64.b64encode(header + b"\xcd" * 256 + bytes.fromhex("0203010001")).decode()
        east["secondary_public_key"] = public
        validate(data, "staging")
        west["secondary_public_key"] = public
        with self.assertRaisesRegex(Invalid, "Shared secondary"):
            validate(data, "staging")


class Contract(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory()
        cls.addClassCleanup(tmp.cleanup)
        root = Path(tmp.name)
        module = root / "terraform"
        module.mkdir()
        for path in [
            *TERRAFORM.glob("*.tf"),
            TERRAFORM / ".terraform.lock.hcl",
            FIXTURES / "staging.tftest.hcl",
        ]:
            shutil.copy(path, module)
        subprocess.run(
            ["terraform", "init", "-backend=false", "-input=false", "-lockfile=readonly", "-no-color"],
            cwd=module,
            check=True,
            stdout=subprocess.DEVNULL,
        )
        cls.two, cls.three = root / "two", root / "three"
        cls.roles = {}
        inventory = load(FIXTURES / "inventory/staging.json")
        for deployment in (cls.two, cls.three):
            if deployment == cls.three:
                inventory["clusters"].update(load(FIXTURES / "third.json"))
            (deployment / "inventory").mkdir(parents=True)
            (deployment / "inventory/staging.json").write_text(json.dumps(inventory))
            variables = deployment / "clusters.tfvars.json"
            variables.write_text(run(deployment, "tfvars", "staging").stdout)
            plan = subprocess.run(
                ["terraform", "test", "-json", "-verbose", f"-var-file={variables}"],
                cwd=module,
                env={**os.environ, "TMPDIR": "."},
                text=True,
                capture_output=True,
                check=True,
            )
            (changes,) = [
                line["test_plan"]
                for line in map(json.loads, plan.stdout.splitlines())
                if line["type"] == "test_plan"
            ]
            shared = changes["output_changes"]["shared"]["after"]
            cls.roles[deployment] = {
                resource["change"]["after"]["arn"]: resource["change"]["after"]
                for resource in changes["resource_changes"]
                if resource["type"] == "aws_iam_role" and resource["name"] in ("secrets", "runtime")
            }
            for options in ([], ["--check"]):
                subprocess.run(
                    [TERRAFORM / "values.sh", *options, "staging", deployment / "generated"],
                    input=json.dumps(shared),
                    text=True,
                    check=True,
                )
            run(deployment, "check")
            (deployment / "manifests.yaml").write_text(run(deployment, "render", "staging").stdout)

    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = shutil.copytree(self.two, Path(temp.name) / "input")
        self.inventory = self.root / "inventory/staging.json"
        self.generated = self.root / "generated/staging"

    def test_check_storage_classes_before_emitting_either_release(self):
        inventory = load(self.inventory)
        inventory["api"]["storageClass"] = "journal"
        self.inventory.write_text(json.dumps(inventory))
        daemon = inventory["daemon"]["storage_class"]
        path = self.root / "storage.json"
        option = ["--storage-classes", str(path)]
        expected = run(self.root, "render", "staging").stdout
        classes = [
            {
                "apiVersion": "storage.k8s.io/v1",
                "kind": "StorageClass",
                "metadata": {"name": name},
                "provisioner": "ebs.csi.aws.com",
                "allowVolumeExpansion": True,
                "reclaimPolicy": "Retain",
                "parameters": {"type": "gp3", "encrypted": "true"},
            }
            for name in (daemon, "journal")
        ]
        classes[1]["provisioner"] = "ebs.csi.eks.amazonaws.com"
        classes[0]["parameters"] = {"Type": "gp3", "Encrypted": "true"}
        catalog = {"apiVersion": "v1", "kind": "List", "items": classes}
        path.write_text(json.dumps(catalog))
        self.assertEqual(run(self.root, "render", "staging", *option).stdout, expected)
        run(self.root, "check", "staging", *option)
        for doc in yaml.safe_load_all(expected):
            if doc["kind"] == "PersistentVolumeClaim":
                doc["spec"]["accessModes"] = ["ReadWriteOnce"]
                with self.assertRaisesRegex(Invalid, "ReadWriteOncePod"):
                    check_storage([doc], catalog)
        for index, change in [
            (0, {"parameters": {"type": "gp3", "encrypted": "false"}}),
            (1, {"parameters": {"type": "gp3"}}),
            (0, {"parameters": {"type": "gp3", "Encrypted": "false", "encrypted": "true"}}),
            (1, {"parameters": {"type": "gp3", "Type": "gp2", "encrypted": "true"}}),
            (1, {"parameters": {"type": "gp2", "encrypted": "true"}}),
            (0, {"allowVolumeExpansion": False}),
            (0, {"reclaimPolicy": "Delete"}),
            (1, {"provisioner": "DO-NOT-PRINT"}),
            (1, {"metadata": {"name": "missing"}}),
            (0, {"metadata": {"name": "journal"}}),
        ]:
            with self.subTest(index=index, change=change):
                items = copy.deepcopy(classes)
                items[index].update(change)
                path.write_text(json.dumps({"apiVersion": "v1", "kind": "List", "items": items}))
                self.rejected("render", "staging", *option)
        self.rejected("check", "staging", *option)
        self.rejected("check", *option)
        self.rejected("tfvars", "staging", *option)

    def test_reject_substituted_images_before_verification(self):
        inventory = load(self.inventory)
        docs = resources((self.root / "manifests.yaml").read_text())
        for key, group in (
            (("Deployment", API_NS, "tenant-api"), "containers"),
            (("StatefulSet", "walshadow", "alpha-walshadow"), "initContainers"),
            (("StatefulSet", "walshadow", "beta-walshadow"), "containers"),
        ):
            with self.subTest(key=key, group=group), patch("render.subprocess.run") as cosign:
                changed = copy.deepcopy(docs)
                changed[key]["spec"]["template"]["spec"][group][0]["image"] = "DO-NOT-PRINT"
                with self.assertRaisesRegex(Invalid, "^Unexpected workload image$"):
                    verify_images(changed, inventory)
                cosign.assert_not_called()
        with patch("render.subprocess.run") as cosign:
            changed = copy.deepcopy(docs)
            changed["Deployment", API_NS, "tenant-api"]["spec"]["template"]["spec"]["ephemeralContainers"] = [
                {"name": "debug", "image": "DO-NOT-PRINT"}
            ]
            with self.assertRaisesRegex(Invalid, "^Unexpected workload image$"):
                verify_images(changed, inventory)
            cosign.assert_not_called()
        for kind in (
            "CronJob",
            "DaemonSet",
            "Deployment",
            "Job",
            "Pod",
            "PodTemplate",
            "ReplicaSet",
            "ReplicationController",
            "StatefulSet",
        ):
            with self.subTest(kind=kind), patch("render.subprocess.run") as cosign:
                changed = copy.deepcopy(docs)
                changed[kind, "walshadow", "extra"] = {
                    "kind": kind,
                    "metadata": {"namespace": "walshadow", "name": "extra"},
                }
                with self.assertRaisesRegex(Invalid, "^Unexpected workload set$"):
                    verify_images(changed, inventory)
                cosign.assert_not_called()

    def test_apply_requires_approval_and_signed_workloads(self):
        path = self.root / "storage.json"
        storage = {
            "apiVersion": "storage.k8s.io/v1",
            "kind": "StorageClass",
            "metadata": {"name": "encrypted-gp3"},
            "provisioner": "ebs.csi.aws.com",
            "allowVolumeExpansion": True,
            "reclaimPolicy": "Retain",
            "parameters": {"type": "gp3", "encrypted": "true"},
        }
        catalog = {"apiVersion": "v1", "kind": "List", "items": [storage]}
        path.write_text(json.dumps(catalog))
        approved = self.root / "manifests.yaml"
        args = (
            "apply",
            "staging",
            "--context",
            "demo",
            "--approved-render",
            approved,
        )
        trace = self.root / "trace"
        applied = self.root / "applied"
        kubectl_body = (
            'echo "$*" >> "$trace"\n'
            'if [ "$3" = "get" ]; then\n'
            '  if [ -n "$storage_err" ]; then echo "$storage_err" >&2; fi\n'
            '  if [ "$storage_status" -ne 0 ]; then exit "$storage_status"; fi\n'
            '  cat "$storage_file"\n'
            "  exit 0\n"
            "fi\n"
            'cat > "$applied"\n'
            'if [ -n "$apply_err" ]; then echo "$apply_err" >&2; fi\n'
            'exit "$apply_status"'
        )
        for command, body in {
            "cosign": 'echo "$*" >> "$trace"\necho DO-NOT-PRINT >&2\ncase "$*" in *"$reject"*) exit 1;; esac',
            "kubectl": kubectl_body,
        }.items():
            tool = self.root / command
            tool.write_text("#!/bin/sh\nset -eu\n" + body + "\n")
            tool.chmod(0o700)
        env = {
            "PATH": f"{self.root}:{os.environ['PATH']}",
            "trace": str(trace),
            "applied": str(applied),
            "storage_file": str(path),
            "storage_err": "",
            "storage_status": "0",
            "apply_err": "DO-NOT-PRINT",
            "apply_status": "0",
            "reject": "unused",
        }
        with patch.dict(os.environ, env):
            original = approved.read_bytes()
            approved.write_bytes(original + b"\n")
            self.rejected(*args)
            approved.write_bytes(original)
            self.rejected(*args[:-2])
            self.rejected(*args[:-1], self.root / "missing.yaml")
            self.rejected("render", "staging", *args[2:])
            self.rejected(*args, "--storage-classes", path)
            self.rejected(*args[:2], *args[4:])
            self.assertFalse(trace.exists())
            for variant in ("pg17", "pg18", "tenant-api"):
                with (
                    self.subTest(variant=variant),
                    patch.dict(os.environ, reject="walshadow.variant=" + variant),
                ):
                    self.rejected(*args)
                    self.assertFalse(applied.exists())
            with patch.dict(os.environ, storage_status="1", storage_err="storageclass lookup denied"):
                result = run(self.root, *args, check=False)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
                self.assertIn("storageclass lookup denied", result.stderr)
                self.assertIn("kubectl get storageclasses failed", result.stderr)
                self.assertNotIn("Traceback", result.stderr)
                self.assertFalse(applied.exists())
            path.write_text("not-json")
            self.rejected(*args)
            self.assertFalse(applied.exists())
            insecure = copy.deepcopy(catalog)
            insecure["items"][0]["parameters"]["encrypted"] = "false"
            path.write_text(json.dumps(insecure))
            self.rejected(*args)
            self.assertFalse(applied.exists())
            path.write_text(json.dumps(catalog))
            trace.write_text("")
            result = run(self.root, *args)
            self.assertNotIn("DO-NOT-PRINT", result.stderr)
            self.assertEqual(applied.read_bytes(), original)
            *verified, get_storage, command = trace.read_text().splitlines()
            self.assertEqual(get_storage, "--context demo get storageclasses -o json")
            self.assertEqual(command, "--context demo apply -f -")
            self.assertEqual(len(verified), 3)
            identity = (
                "https://github.com/k16-solutions/walshadow/.github/workflows/docker.yml@refs/heads/main"
            )
            for line in verified:
                self.assertIn("--certificate-oidc-issuer https://token.actions.githubusercontent.com", line)
                self.assertIn(f"--certificate-identity {identity} ", line)
                self.assertNotIn("--certificate-identity-regexp", line)
                self.assertNotIn("--insecure", line)
            expected = {
                "pg17": "example.invalid/walshadow@sha256:" + "7" * 64,
                "pg18": "example.invalid/walshadow@sha256:" + "8" * 64,
                "tenant-api": load(self.inventory)["api"]["image"],
            }
            for variant, image in expected.items():
                (line,) = [item for item in verified if item.endswith(" " + image)]
                self.assertIn(f"-a walshadow.variant={variant} ", line)
                if variant != "tenant-api":
                    self.assertIn(f"-a walshadow.tag=sha-0000000-{variant} ", line)
            with patch.dict(os.environ, apply_status="1", apply_err="Error from server: StatefulSet invalid"):
                result = run(self.root, *args, check=False)
                self.assertEqual(result.returncode, 1)
                self.assertEqual(result.stdout, "")
                self.assertIn("Error from server: StatefulSet invalid", result.stderr)
                self.assertIn("kubectl apply failed, check for partially applied resources", result.stderr)
                self.assertNotIn("Traceback", result.stderr)

    def test_private_rollout_review(self):
        previous = self.root / "manifests.yaml"
        option = ("--previous-render", previous)
        original = load(self.inventory)
        run(self.root, "check", "staging", *option)
        for case, expected in (
            ("canary", ["Review daemon restarts (1)"]),
            ("digest", ["Review daemon restarts (1)"]),
            ("slot", ["Review daemon restarts (1)", "Review continuity and possible resync"]),
            ("placement", ["Review tenant API restart", "Review continuity and possible resync"]),
            ("reader", ["Review continuity and possible resync"]),
            ("storage", ["Review persistent storage migration"]),
            ("monitor", []),
        ):
            with self.subTest(case=case):
                data = copy.deepcopy(original)
                east, west = data["clusters"]["east"], data["clusters"]["west"]
                if case == "canary":
                    east["revision"] = "sha-7777777"
                    data["daemon"]["digests"]["sha-7777777-pg18"] = "sha256:" + "a" * 64
                elif case == "digest":
                    data["daemon"]["digests"]["sha-0000000-pg18"] = "sha256:" + "b" * 64
                elif case == "slot":
                    east["slot"] = "private_slot_canary"
                elif case == "placement":
                    west["clients"]["finance"] = east["clients"].pop("finance")
                elif case == "reader":
                    data["api"]["secretReaderRoleArn"] += "-rotated"
                elif case == "storage":
                    west["volume_size"] = "719Gi"
                else:
                    data["daemon"]["monitor_release"] = "new-monitor"
                self.inventory.write_text(json.dumps(data))
                result = run(self.root, "check", "staging", *option, check=False)
                self.assertEqual(result.returncode, 3 if expected else 0, result.stderr)
                self.assertEqual(result.stderr.splitlines(), expected)
                if expected:
                    self.assertEqual(result.stdout, "")

    def test_only_compare_complete_matching_renders(self):
        previous = self.root / "manifests.yaml"
        option = ("--previous-render", previous)
        for command in (("check",), ("render", "staging"), ("tfvars", "staging")):
            self.rejected(*command, *option)

        def invalid(text):
            previous.write_text(text)
            result = run(self.root, "check", "staging", *option, check=False)
            self.assertEqual(result.returncode, 1, result.stderr)
            self.assertEqual(result.stdout, "")
            self.assertNotIn("DO-NOT-PRINT", result.stderr)
            self.assertNotIn("Traceback", result.stderr)

        text = previous.read_text()
        documents = list(yaml.safe_load_all(text))
        no_daemons = [doc for doc in documents if doc["kind"] != "StatefulSet"]
        for malformed in (
            "",
            "DO-NOT-PRINT: [",
            "kind: ConfigMap\nmetadata: DO-NOT-PRINT",
            yaml.safe_dump_all(no_daemons),
            yaml.safe_dump_all(documents + documents),
            text.replace("\nspec:", "\nspec: DO-NOT-PRINT\nspec:", 1),
        ):
            with self.subTest(size=len(malformed)):
                invalid(malformed)
        for secret in documents:
            if secret["kind"] in ("ExternalSecret", "SecretStore", "ServiceAccount"):
                with self.subTest(missing=secret["metadata"]["name"]):
                    invalid(yaml.safe_dump_all(d for d in documents if d is not secret))
        api = next(doc for doc in documents if doc["kind"] == "ConfigMap" and "inventory.json" in doc["data"])
        inventory = json.loads(api["data"]["inventory.json"])
        inventory["environment"] = "production"
        api["data"]["inventory.json"] = json.dumps(inventory)
        invalid(yaml.safe_dump_all(documents))

    def test_review_changed_credential_references_without_printing_values(self):
        previous = self.root / "manifests.yaml"
        original = resources(previous.read_text())
        for key in original:
            if key[0] not in ("ExternalSecret", "SecretStore", "ServiceAccount"):
                continue
            with self.subTest(changed=key):
                docs = copy.deepcopy(original)
                doc = docs[key]
                if key[0] == "ServiceAccount":
                    doc["metadata"]["annotations"]["eks.amazonaws.com/role-arn"] = "DO-NOT-PRINT"
                elif key[0] == "SecretStore":
                    doc["spec"]["provider"]["aws"]["region"] = "DO-NOT-PRINT"
                elif "dataFrom" in doc["spec"]:
                    doc["spec"]["dataFrom"][0]["find"]["path"] = "DO-NOT-PRINT"
                else:
                    doc["spec"]["data"][0]["remoteRef"]["key"] = "DO-NOT-PRINT"
                previous.write_text(yaml.safe_dump_all(docs.values()))
                result = run(self.root, "check", "staging", "--previous-render", previous, check=False)
                self.assertEqual(result.returncode, 3, result.stderr)
                self.assertEqual(result.stdout, "")
                self.assertEqual(result.stderr, "Review continuity and possible resync\n")

    def test_third_cluster_preserves_existing_releases(self):
        old = daemon_manifests((self.two / "manifests.yaml").read_text())
        grown = daemon_manifests((self.three / "manifests.yaml").read_text())
        self.assertEqual(set(old), {"alpha", "beta"})
        self.assertEqual(set(grown), {"alpha", "beta", "walshadow-north"})
        for name, docs in old.items():
            self.assertEqual(grown[name], docs)
        inputs = load(self.three / "inventory/staging.json")
        expected = {
            k: {field: cluster[field] for field in ("environment", "release", "namespace", "service_account")}
            for k, cluster in inputs["clusters"].items()
        }
        self.assertEqual(load(self.three / "clusters.tfvars.json"), {"clusters": expected})

    def test_canary_changes_one_daemon_and_keeps_terraform_and_api_stable(self):
        before = resources((self.root / "manifests.yaml").read_text())
        data = load(self.inventory)
        data["clusters"]["west"]["revision"] = "sha-7777777"
        digest = "sha256:" + "a" * 64
        data["daemon"]["digests"]["sha-7777777-pg17"] = digest
        self.inventory.write_text(json.dumps(data))
        self.assertEqual(
            run(self.root, "tfvars", "staging").stdout, (self.root / "clusters.tfvars.json").read_text()
        )
        after = resources(run(self.root, "render", "staging").stdout)
        self.assertEqual(before.keys(), after.keys())
        changed = [key for key in before if before[key] != after[key]]
        self.assertEqual(len(changed), 1)
        (key,) = changed
        self.assertEqual(key[0], "StatefulSet")
        self.assertEqual(after[key]["metadata"]["labels"]["app.kubernetes.io/instance"], "beta")
        pod = after[key]["spec"]["template"]["spec"]
        for group in ("initContainers", "containers"):
            self.assertEqual(pod[group][0]["image"], f"example.invalid/walshadow:sha-7777777-pg17@{digest}")

    def test_adding_tenant_changes_only_api(self):
        before = (self.root / "manifests.yaml").read_text()
        original = (self.root / "clusters.tfvars.json").read_text()
        data = load(self.inventory)
        data["clusters"]["east"]["clients"]["billing"] = {"tenant": "billing"}
        data["callers"][CALLER]["tenants"].append("billing")
        self.inventory.write_text(json.dumps(data))
        self.assertEqual(run(self.root, "tfvars", "staging").stdout, original)
        after = run(self.root, "render", "staging").stdout
        self.assertEqual(daemon_manifests(before), daemon_manifests(after))
        api = resources(after)["ConfigMap", API_NS, "tenant-api"]
        projected = json.loads(api["data"]["inventory.json"])
        self.assertEqual(projected["clusters"]["east"]["clients"]["billing"], {"tenant": "billing"})

    def test_deterministic_across_inventory_order(self):
        data = load(self.inventory)
        data["clusters"] = dict(reversed(data["clusters"].items()))
        self.inventory.write_text(json.dumps(data, indent=4))
        self.assertEqual(
            run(self.root, "render", "staging").stdout, (self.root / "manifests.yaml").read_text()
        )
        self.assertEqual(
            run(self.root, "tfvars", "staging").stdout, (self.root / "clusters.tfvars.json").read_text()
        )

    def test_iam_trust_matches_rendered_service_accounts(self):
        for deployment, roles in self.roles.items():
            docs = resources((deployment / "manifests.yaml").read_text())
            service_accounts = {
                doc["metadata"]["annotations"][
                    "eks.amazonaws.com/role-arn"
                ]: f"system:serviceaccount:{ns}:{name}"
                for (kind, ns, name), doc in docs.items()
                if kind == "ServiceAccount" and ns != API_NS
            }
            self.assertEqual(service_accounts.keys(), roles.keys())
            self.assertEqual(len(roles), 2 * len(load(deployment / "clusters.tfvars.json")["clusters"]))
            for arn, role in roles.items():
                self.assertEqual(arn.split("/")[-1], role["name"])
                (statement,) = json.loads(role["assume_role_policy"])["Statement"]
                trust = statement["Condition"]["StringEquals"]
                self.assertEqual([v for k, v in trust.items() if k.endswith(":sub")], [service_accounts[arn]])

    def test_rendered_config_boots_the_tenant_api(self):
        for deployment in (self.two, self.three):
            with self.subTest(deployment=deployment.name):
                docs = resources((deployment / "manifests.yaml").read_text())
                data = docs["ConfigMap", API_NS, "tenant-api"]["data"]
                config = self.root / deployment.name
                config.mkdir()
                for name in ("inventory.json", "tenant-api.json"):
                    (config / name).write_text(data[name])
                subprocess.run(
                    ["cargo", "test", "--locked", "--test", "boot"],
                    cwd=HERE.parent / "tenant-api",
                    env={**os.environ, "WALSHADOW_TEST_API_CONFIG": str(config)},
                    check=True,
                )

    def test_api_and_daemons_share_the_terraform_bindings(self):
        source = load(self.three / "inventory/staging.json")
        generated = self.three / "generated/staging"
        docs = resources((self.three / "manifests.yaml").read_text())
        kinds = [kind for kind, _, _ in docs]
        self.assertEqual(kinds.count("StatefulSet"), 3)
        self.assertEqual(kinds.count("Deployment"), 1)
        self.assertFalse({"Pod", "Secret", "Job"} & set(kinds))
        api = docs["ConfigMap", API_NS, "tenant-api"]["data"]
        self.assertEqual(json.loads(api["tenant-api.json"]), load(generated / "tenant-api.json"))
        inv = json.loads(api["inventory.json"])
        for field in ("environment", "prometheus_url", "tiers", "callers"):
            self.assertEqual(inv[field], source[field])
        self.assertEqual(inv["clusters"].keys(), source["clusters"].keys())
        egress = docs["NetworkPolicy", API_NS, "tenant-api"]["spec"]["egress"]
        expected = {
            (cidr, "TCP", cluster["port"])
            for cluster in source["clusters"].values()
            for cidr in cluster["source_cidrs"]
        }
        actual = {
            (peer["ipBlock"]["cidr"], port["protocol"], port["port"])
            for rule in egress[2:-2]
            for peer in rule["to"]
            for port in rule["ports"]
        }
        self.assertEqual(actual, expected)
        self.assertEqual(egress[-1]["ports"], [{"protocol": "TCP", "port": 443}])
        self.assertNotIn("networkPolicy", inv)
        credentials = docs["ExternalSecret", API_NS, "tenant-api-credentials"]["spec"]
        refs = {item["secretKey"]: item["remoteRef"]["key"] for item in credentials["data"]}
        irsa = "eks.amazonaws.com/role-arn"
        for account, role in (("tenant-api", "roleArn"), ("tenant-api-reader", "secretReaderRoleArn")):
            sa = docs["ServiceAccount", API_NS, account]
            self.assertEqual(sa["metadata"]["annotations"][irsa], source["api"][role])
        for key, cluster in source["clusters"].items():
            with self.subTest(cluster=key):
                release, ns = cluster["release"], cluster["namespace"]
                (stateful,) = [
                    doc
                    for (kind, namespace, _), doc in docs.items()
                    if kind == "StatefulSet"
                    and namespace == ns
                    and doc["metadata"]["labels"]["app.kubernetes.io/instance"] == release
                ]
                name = stateful["metadata"]["name"]
                daemon = source["daemon"]
                self.assertEqual(stateful["spec"]["replicas"], 1)
                pod = stateful["spec"]["template"]["spec"]
                self.assertEqual(pod["serviceAccountName"], cluster["service_account"])
                self.assertFalse(pod["automountServiceAccountToken"])
                self.assertEqual(pod["nodeSelector"], daemon["node_selector"])
                self.assertEqual(pod["tolerations"], daemon["tolerations"])
                tag = f"{daemon['revision']}-pg{cluster['pg_major']}"
                image = f"{daemon['repository']}:{tag}@{daemon['digests'][tag]}"
                self.assertEqual(pod["containers"][0]["image"], image)
                self.assertEqual(pod["initContainers"][0]["image"], image)
                (claim,) = stateful["spec"]["volumeClaimTemplates"]
                self.assertEqual(claim["spec"]["storageClassName"], daemon["storage_class"])
                self.assertEqual(claim["spec"]["resources"]["requests"]["storage"], cluster["volume_size"])
                root = docs["ConfigMap", ns, name]["data"]
                self.assertEqual(set(root), {"walshadow.toml"})
                config = tomllib.loads(root["walshadow.toml"])
                self.assertEqual(
                    config["source"],
                    {
                        "host": cluster["host"],
                        "port": cluster["port"],
                        "dbname": cluster["admin_database"],
                        "slot": cluster["slot"],
                        "sslmode": "verify-full",
                        "credentials_file": "/run/secrets/walshadow-source/source.json",
                    },
                )
                self.assertEqual(config["tenants"]["registry"], "sql")
                for field in ("registry_schema", "capacity", "max_lag_bytes"):
                    self.assertEqual(config["tenants"][field], cluster[field])
                self.assertNotIn("tenant", config)
                self.assertEqual(
                    inv["clusters"][key],
                    {
                        **{
                            field: cluster[field]
                            for field in (
                                "host",
                                "port",
                                "admin_database",
                                "registry_schema",
                                "pg_major",
                                "registry_secret_name",
                                "preflight_secret_name",
                                "capacity",
                                "tenant_limit",
                                "max_tables",
                                "clients",
                            )
                        },
                        "external_secret": name + "-keys",
                    },
                )
                for purpose in ("registry", "preflight"):
                    self.assertEqual(refs[f"{key}-{purpose}.json"], cluster[f"{purpose}_secret_name"])
                binding = load(generated / f"helm/{release}.json")
                runtime = docs["ServiceAccount", ns, cluster["service_account"]]
                self.assertEqual(runtime["metadata"]["annotations"], binding["serviceAccount"]["annotations"])
                reader = docs["ServiceAccount", ns, name + "-secrets"]
                external = binding["secrets"]["external"]
                self.assertEqual(reader["metadata"]["annotations"][irsa], external["roleArn"])
                store = docs["SecretStore", ns, name]["spec"]["provider"]["aws"]
                self.assertEqual(store["region"], external["region"])
                self.assertEqual(store["auth"]["jwt"]["serviceAccountRef"]["name"], name + "-secrets")
                login = docs["ExternalSecret", ns, name + "-source"]["spec"]
                keys = docs["ExternalSecret", ns, name + "-keys"]["spec"]
                self.assertEqual(
                    login["data"],
                    [{"secretKey": "source.json", "remoteRef": {"key": cluster["source_secret_name"]}}],
                )
                (discovery,) = keys["dataFrom"]
                prefix = f"walshadow/staging/{release}/tenant/"
                self.assertEqual(discovery["find"]["path"], prefix)
                for client in cluster["clients"].values():
                    secret_name = prefix + client["tenant"] + "/snowflake-key"
                    self.assertRegex(secret_name, discovery["find"]["name"]["regexp"])
                volumes = {item["name"]: item for item in pod["volumes"]}
                self.assertEqual(volumes["source-login"]["secret"]["secretName"], name + "-source")
                self.assertEqual(
                    volumes["secrets"]["projected"]["sources"], [{"secret": {"name": name + "-keys"}}]
                )
                role = docs["Role", ns, f"{API_NS}-{release}"]
                self.assertEqual(role["rules"][0]["resourceNames"], [name + "-keys"])
                monitor = docs["PodMonitor", ns, name]
                self.assertEqual(monitor["metadata"]["labels"]["release"], daemon["monitor_release"])
                (endpoint,) = monitor["spec"]["podMetricsEndpoints"]
                labels = {label["targetLabel"]: label["replacement"] for label in endpoint["relabelings"]}
                self.assertEqual(labels, {"cluster": key, "walshadow_release": release, "job": "walshadow"})
                policy = docs["NetworkPolicy", ns, name]["spec"]
                self.assertEqual(policy["egress"][1]["ports"][0]["port"], cluster["port"])
                self.assertEqual(
                    [ip["ipBlock"]["cidr"] for ip in policy["egress"][1]["to"]], cluster["source_cidrs"]
                )

    def rejected(self, *args):
        result = run(self.root, *args, check=False)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertNotIn("DO-NOT-PRINT", result.stderr)
        self.assertNotIn("Traceback", result.stderr)

    def test_unknown_or_duplicate_fields_never_reach_output(self):
        original = self.inventory.read_text()
        for path, value in [
            ("clusters/east/password", "DO-NOT-PRINT"),
            ("clusters/west/clients/support/private_key", "DO-NOT-PRINT"),
            ("clusters/west/source_secret_name", "DO-NOT-PRINT"),
            ("api/shared", "DO-NOT-PRINT"),
            ("api/image", "DO-NOT-PRINT"),
            ("daemon/digests/sha-0000000-pg18", "DO-NOT-PRINT"),
            ("api/secretReaderRoleArn", None),
            ("api/networkPolicy/httpsCIDRs", ["0.0.0.0/0"]),
            ("api/networkPolicy/prometheusPort", 0),
            ("api/networkPolicy/sourceCIDRs", ["192.0.2.32/32"]),
            ("daemon/env", [{"name": "PGPASSWORD", "value": "DO-NOT-PRINT"}]),
            ("daemon/node_selector", {"password": "DO-NOT-PRINT"}),
            (
                "daemon/tolerations",
                [
                    {
                        "key": "-----BEGIN PRIVATE KEY-----DO-NOT-PRINT",
                        "operator": "Exists",
                        "effect": "NoSchedule",
                    }
                ],
            ),
            ("prometheus_url", "https://user:DO-NOT-PRINT@example.invalid"),
            ("prometheus_url", 42),
        ]:
            with self.subTest(path=path):
                data = json.loads(original)
                target = data
                *parents, name = path.split("/")
                for key in parents:
                    target = target[key]
                target[name] = value
                self.inventory.write_text(json.dumps(data))
                self.rejected("render", "staging")
        self.inventory.write_text('{"clusters":"DO-NOT-PRINT",' + original[1:])
        self.rejected("tfvars", "staging")

    def test_tiers_cannot_exchange_warehouses(self):
        path = self.generated / "tenant-api.json"
        shared = load(path)
        tiers = shared["snowflake"]["warehouses"]
        tiers["large"], tiers["standard"] = tiers["standard"], tiers["large"]
        path.write_text(json.dumps(shared))
        self.rejected("check")

    def test_only_empty_unconfigured_environments_can_skip_rendering(self):
        environment = self.root / "generated/production"
        environment.mkdir()
        marker = environment / ".unconfigured"
        marker.touch()
        run(self.root, "check")
        self.rejected("render", "production")
        (environment / "tenant-api.json").write_text("{}")
        self.rejected("check")
        (environment / "tenant-api.json").unlink()
        (self.generated / ".unconfigured").touch()
        self.rejected("check")
        for command in ("check", "render"):
            with self.subTest(command=command):
                self.rejected(command, "staging")
        run(self.root, "tfvars", "staging")

    def test_wrong_missing_and_stale_terraform_values(self):
        self.rejected("render", "production")
        helm = self.generated / "helm"
        alpha = helm / "alpha.json"
        stale = helm / "old.json"
        shutil.copy(alpha, stale)
        self.rejected("check")
        alpha.unlink()
        stale.unlink()
        self.rejected("render", "staging")
        shutil.copy(helm / "beta.json", alpha)
        self.rejected("render", "staging")
        for file, path, value in [
            ("helm/alpha.json", "serviceAccount/name", "default"),
            ("helm/alpha.json", "secrets/external/environment", "production"),
            (
                "helm/alpha.json",
                "secrets/external/roleArn",
                "arn:aws:iam::111111111111:role/ws-eso-stage-beta",
            ),
            ("helm/alpha.json", "automountServiceAccountToken", True),
            ("helm/alpha.json", "config", "DO-NOT-PRINT"),
            ("tenant-api.json", "clusters/east/release", "beta"),
            ("tenant-api.json", "clusters/east/namespace", "wrong"),
            ("tenant-api.json", "clusters/east/prefix", "staged/parquet/beta"),
            ("tenant-api.json", "environment", "production"),
            ("tenant-api.json", "snowflake/password", "DO-NOT-PRINT"),
            ("tenant-api.json", "snowflake/account", "postgres://DO-NOT-PRINT@example.invalid"),
            (
                "tenant-api.json",
                "snowflake/provisioner_secret_name",
                "walshadow/staging/alpha/source/postgres",
            ),
            ("tenant-api.json", "snowflake/provisioner_role", "ACCOUNTADMIN"),
            ("tenant-api.json", "snowflake/warehouses/standard", {"password": "DO-NOT-PRINT"}),
            ("tenant-api.json", "snowflake/warehouses", {}),
            ("tenant-api.json", "stage/bucket", "DO-NOT-PRINT"),
            ("tenant-api.json", "stage/region", "us-east-1"),
            ("tenant-api.json", "clusters", {}),
        ]:
            with self.subTest(path=path):
                source = self.two / "generated/staging" / file
                data = load(source)
                target = data
                *parents, name = path.split("/")
                for key in parents:
                    target = target[key]
                target[name] = value
                (self.generated / file).write_text(json.dumps(data))
                self.rejected("render", "staging")
                shutil.copy(source, self.generated / file)
        (self.generated / "tenant-api.json").unlink()
        self.rejected("check")

    def test_helm_must_preserve_service_account_names(self):
        data = load(self.inventory)
        overlay = self.generated / "helm/alpha.json"
        identity = load(overlay)
        for name in ("null", "true", "0123"):
            with self.subTest(name=name):
                data["clusters"]["east"]["service_account"] = name
                identity["serviceAccount"]["name"] = name
                self.inventory.write_text(json.dumps(data))
                overlay.write_text(json.dumps(identity))
                self.rejected("render", "staging")


if __name__ == "__main__":
    unittest.main()
