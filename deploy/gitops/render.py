import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import yaml
from inventory import (
    API_CLUSTER,
    ENVIRONMENTS,
    IDENTITY,
    Invalid,
    fullname,
    load,
    project,
    require,
    validate,
    validate_shared,
)

HERE = Path(__file__).resolve().parent
DAEMON = HERE.parents[1] / "charts/walshadow"
API = HERE.parent / "tenant-api/chart"
IRSA = "eks.amazonaws.com/role-arn"


def helm(chart, release, namespace, values, files, lint):
    args = ["--namespace", namespace, "-f", "-", *files]
    commands = [["template", release, chart, "--skip-tests"]]
    if lint:
        commands.insert(0, ["lint", "--strict", chart])
    for command in commands:
        result = subprocess.run(
            ["helm", *command, *args],
            input=json.dumps(values, sort_keys=True),
            text=True,
            capture_output=True,
            check=False,
        )
        if result.returncode:
            detail = f"check {chart}/values.schema.json and templates"
            match = re.search(r"execution error at \([^\n]+\): ([^\n]+)", result.stderr)
            if match:
                message = match[1].strip()
                literal = "fail " + json.dumps(message, ensure_ascii=False)
                if any(
                    literal in path.read_text() for path in (chart / "templates").rglob("*") if path.is_file()
                ):
                    detail = message
            raise Invalid(f"Helm {command[0]} failed for {release}, {detail}")
    return list(yaml.safe_load_all(result.stdout))


def daemon_values(inventory, name, cluster):
    daemon = inventory["daemon"]
    return {
        "image": {
            "repository": daemon["repository"],
            "tag": f"{cluster.get('revision', daemon['revision'])}-pg{cluster['pg_major']}",
        },
        "source": {
            "host": cluster["host"],
            "port": cluster["port"],
            "dbname": cluster["admin_database"],
            "pgMajor": cluster["pg_major"],
            "slot": cluster["slot"],
        },
        "tenantRegistry": {
            "mode": "sql",
            "schema": cluster["registry_schema"],
            "capacity": cluster["capacity"],
            "maxLagBytes": str(cluster["max_lag_bytes"]),
        },
        "persistence": {"storageClassName": daemon["storage_class"], "size": cluster["volume_size"]},
        "nodeSelector": daemon["node_selector"],
        "tolerations": daemon["tolerations"],
        "networkPolicy": {
            "enabled": True,
            "monitoringNamespace": inventory["api"]["monitoringNamespace"],
            "sourceCIDRs": cluster["source_cidrs"],
            "sourcePort": cluster["port"],
            "httpsCIDRs": daemon["https_cidrs"],
        },
        "metrics": {
            "cluster": name,
            "podMonitor": {"enabled": True, "labels": {"release": daemon["monitor_release"]}},
        },
    }


def check_overlay(overlay, api, cluster, region):
    env, release = cluster["environment"], cluster["release"]
    prefix = api["roleArn"].split("role/")[0] + "role/"
    runtime = f"ws-{env}-{release}"
    reader = f"ws-eso-{'stage' if env == 'staging' else 'prod'}-{release}"
    require(
        api["secretReaderRoleArn"].split("/")[-1] not in (runtime, reader),
        "Use a dedicated API secret reader role",
    )
    require(
        overlay
        == {
            "automountServiceAccountToken": False,
            "serviceAccount": {
                "create": True,
                "name": cluster["service_account"],
                "annotations": {IRSA: prefix + runtime},
            },
            "secrets": {
                "external": {
                    "enabled": True,
                    "environment": env,
                    "region": region,
                    "roleArn": prefix + reader,
                },
            },
        },
        f"Terraform Helm overlay disagrees with the identity or region for {release}",
    )


def render(inventory, generated, lint):
    require(not (generated / ".unconfigured").exists(), "Remove .unconfigured before rendering overlays")
    env = inventory["environment"]
    clusters = inventory["clusters"]
    shared_file = generated / "tenant-api.json"
    shared = load(shared_file)
    validate_shared(shared, inventory)
    overlays = generated / "helm"
    require(
        set(overlays.glob("*.json")) == {overlays / (c["release"] + ".json") for c in clusters.values()},
        "Missing or stale Terraform Helm overlay",
    )
    public = project(inventory, "environment prometheus_url tiers callers")
    public["clusters"] = {}
    manifests = []
    for name, cluster in sorted(clusters.items()):
        release, namespace = cluster["release"], cluster["namespace"]
        file = overlays / f"{release}.json"
        check_overlay(load(file), inventory["api"], cluster, shared["stage"]["region"])
        docs = helm(DAEMON, release, namespace, daemon_values(inventory, name, cluster), ["-f", file], lint)
        for doc in docs:
            meta = doc["metadata"]
            require(
                meta.setdefault("namespace", namespace) == namespace
                and meta["labels"]["app.kubernetes.io/instance"] == release
                and isinstance(meta["name"], str),
                f"Helm changed a Kubernetes identity for {release}, use unambiguous string labels",
            )
        manifests.extend(docs)
        public["clusters"][name] = {
            **project(cluster, API_CLUSTER),
            "external_secret": fullname(release) + "-keys",
        }
    egress = {
        "prometheusPort": urlsplit(inventory["prometheus_url"]).port or 443,
        **inventory["api"]["networkPolicy"],
        "sourceCIDRs": sorted({cidr for cluster in clusters.values() for cidr in cluster["source_cidrs"]}),
    }
    with tempfile.TemporaryDirectory() as tmp:
        file = Path(tmp) / "inventory.json"
        file.write_text(json.dumps(public, sort_keys=True))
        manifests.extend(
            helm(
                API,
                "tenant-api",
                f"walshadow-tenant-api-{env}",
                {**inventory["api"], "networkPolicy": egress},
                ["--set-file", f"inventory={file}", "--set-file", f"shared={shared_file}"],
                lint,
            )
        )
    seen = set()
    for doc in manifests:
        meta = doc["metadata"]
        identity = (doc["kind"], meta.get("namespace"), meta["name"])
        require(doc["kind"] != "Secret", "Supply Secret references only")
        require(identity not in seen, "Colliding Kubernetes resources")
        seen.add(identity)
    return manifests


def check_storage(manifests, catalog):
    require(
        catalog["apiVersion"] == "v1" and catalog["kind"] == "List",
        "Supply kubectl get storageclasses -o json",
    )
    classes = {}
    for item in catalog["items"]:
        require(
            item["apiVersion"] == "storage.k8s.io/v1" and item["kind"] == "StorageClass",
            "Expected a list of StorageClass resources",
        )
        name = item["metadata"]["name"]
        require(name not in classes, "Duplicate StorageClass")
        classes[name] = item
    for doc in manifests:
        if doc["kind"] == "StatefulSet":
            claims = doc["spec"]["volumeClaimTemplates"]
        elif doc["kind"] == "PersistentVolumeClaim":
            claims = [doc]
        else:
            continue
        for claim in claims:
            spec = claim["spec"]
            require(spec["accessModes"] == ["ReadWriteOncePod"], "Require ReadWriteOncePod for durable state")
            storage_class = classes.get(spec["storageClassName"])
            require(storage_class is not None, "StorageClass missing in the target cluster")
            require(
                storage_class.get("provisioner") in ("ebs.csi.aws.com", "ebs.csi.eks.amazonaws.com")
                and storage_class.get("allowVolumeExpansion") is True
                and storage_class.get("reclaimPolicy") == "Retain",
                "Use an expandable EBS CSI StorageClass with reclaimPolicy Retain",
            )
            params = storage_class.get("parameters")
            require(isinstance(params, dict), "Supply EBS volume parameters")
            options = {key.lower(): value for key, value in params.items()}
            require(len(options) == len(params), "Use unique StorageClass parameters ignoring case")
            require(
                options.get("type") == "gp3" and options.get("encrypted") == "true",
                "Set StorageClass type to gp3 and encrypted to true",
            )


def main():
    parser = argparse.ArgumentParser(
        description="Project a Git inventory into Terraform cluster variables or namespaced Helm manifests."
    )
    parser.add_argument(
        "command",
        choices=("tfvars", "render", "check"),
        help="tfvars and render write to stdout. check lints and renders configured environments",
    )
    parser.add_argument("environment", choices=ENVIRONMENTS, nargs="?")
    parser.add_argument(
        "--inventory-dir",
        type=Path,
        default=HERE / "inventory",
        help="directory containing <environment>.json (default deploy/gitops/inventory)",
    )
    parser.add_argument(
        "--generated-dir",
        type=Path,
        default=HERE.parent / "values",
        help="Terraform overlays root (default deploy/values)",
    )
    parser.add_argument(
        "--storage-classes",
        type=Path,
        help="verify rendered claims against kubectl get storageclasses -o json before emitting output",
    )
    args = parser.parse_args()
    if args.storage_classes and (not args.environment or args.command == "tfvars"):
        parser.error("--storage-classes requires check or render with one environment")
    if args.environment:
        environments = [args.environment]
    elif args.command == "check":
        found = {p.stem for p in args.inventory_dir.glob("*.json")}
        if args.generated_dir.exists():
            for path in args.generated_dir.iterdir():
                if not path.is_dir():
                    continue
                marker = path / ".unconfigured"
                if marker.is_file():
                    require(
                        path.name in ENVIRONMENTS
                        and path.name not in found
                        and set(path.iterdir()) == {marker},
                        "Remove .unconfigured when supplying inventory or Terraform overlays",
                    )
                else:
                    found.add(path.name)
        require(found.issubset(ENVIRONMENTS), "Unexpected environment in inventory or generated directory")
        environments = sorted(found)
        if not environments:
            print("No deployment inventories or Terraform overlays configured")
    else:
        parser.error("select staging or production")

    for env in environments:
        inventory = load(args.inventory_dir / f"{env}.json")
        validate(inventory, env)
        clusters = inventory["clusters"]
        if args.command == "tfvars":
            variables = {"clusters": {k: project(v, IDENTITY) for k, v in clusters.items()}}
            print(json.dumps(variables, indent=2, sort_keys=True))
            return
        manifests = render(inventory, args.generated_dir / env, args.command == "check")
        if args.storage_classes:
            check_storage(manifests, load(args.storage_classes))
        if args.command == "render":
            print(yaml.safe_dump_all(manifests, explicit_start=True, width=120), end="")
        else:
            print(f"{env} passed Helm lint and render for {len(clusters)} daemons and one tenant API")


if __name__ == "__main__":
    try:
        main()
    except Invalid as error:
        sys.exit(str(error))
    except FileNotFoundError as error:
        sys.exit(f"Missing executable {error.filename}")
    except (KeyError, TypeError, ValueError, yaml.YAMLError):
        sys.exit("Invalid inventory or generated configuration, check JSON fields and types")
