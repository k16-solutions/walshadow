import argparse
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path
from urllib.parse import urlsplit

import tomllib
import yaml
from inventory import (
    API_CLUSTER,
    ENVIRONMENTS,
    IDENTITY,
    Invalid,
    daemon_tag,
    fullname,
    load,
    project,
    require,
    unique_object,
    validate,
    validate_shared,
)

HERE = Path(__file__).resolve().parent
DAEMON = HERE.parents[1] / "charts/walshadow"
API = HERE.parent / "tenant-api/chart"
IRSA = "eks.amazonaws.com/role-arn"
WORKFLOW_IDENTITY = "https://github.com/k16-solutions/walshadow/.github/workflows/docker.yml@refs/heads/main"
WORKLOAD_KINDS = {
    "CronJob",
    "DaemonSet",
    "Deployment",
    "Job",
    "Pod",
    "PodTemplate",
    "ReplicaSet",
    "ReplicationController",
    "StatefulSet",
}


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
    tag = daemon_tag(daemon, cluster)
    return {
        "image": {
            "repository": daemon["repository"],
            "tag": tag,
            "digest": daemon["digests"][tag],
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
        "sourceCIDRs": {name: cluster["source_cidrs"] for name, cluster in clusters.items()},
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
    return index_manifests(manifests)


def index_manifests(manifests):
    indexed = {}
    for doc in manifests:
        meta = doc["metadata"]
        identity = (doc["kind"], meta.get("namespace"), meta["name"])
        require(doc["kind"] != "Secret", "Supply Secret references only")
        require(identity not in indexed, "Colliding Kubernetes resources")
        indexed[identity] = doc
    return indexed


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


class RenderLoader(yaml.SafeLoader):
    def construct_mapping(self, node, deep=False):
        mapping = super().construct_mapping(node, deep)
        require(len(mapping) == len(node.value), "Duplicate key in previous render")
        return mapping


def rollout(resources, env):
    namespace = f"walshadow-tenant-api-{env}"
    config = resources["ConfigMap", namespace, "tenant-api"]["data"]
    inventory = json.loads(config["inventory.json"], object_pairs_hook=unique_object)
    shared = json.loads(config["tenant-api.json"], object_pairs_hook=unique_object)
    require(inventory["environment"] == shared["environment"] == env, "Compare renders for one environment")
    clusters = inventory["clusters"]
    require(
        isinstance(clusters, dict) and clusters and clusters.keys() == shared["clusters"].keys(),
        "Incomplete cluster inventory",
    )
    api = resources["Deployment", namespace, "tenant-api"]["spec"]["template"]
    journal = resources["PersistentVolumeClaim", namespace, "tenant-api-journal"]["spec"]
    credentials = {
        ("SecretStore", namespace, "tenant-api"),
        ("ExternalSecret", namespace, "tenant-api-credentials"),
    }
    daemons, claims, bindings = {}, {}, {}
    for name, placement in shared["clusters"].items():
        ns, release = placement["namespace"], fullname(placement["release"])
        spec = resources["StatefulSet", ns, release]["spec"]
        daemons[ns, release] = spec["template"]
        claims[ns, release] = spec["volumeClaimTemplates"], spec["persistentVolumeClaimRetentionPolicy"]
        root = resources["ConfigMap", ns, release]["data"]["walshadow.toml"]
        credentials.add(("SecretStore", ns, release))
        credentials.add(("ExternalSecret", ns, release + "-source"))
        credentials.add(("ExternalSecret", ns, release + "-keys"))
        daemon = tomllib.loads(root)
        cluster = clusters[name]
        bindings[name] = (
            daemon["source"],
            project(daemon["tenants"], "registry registry_schema"),
            project(cluster, "pg_major registry_secret_name preflight_secret_name external_secret"),
            {db: client["tenant"] for db, client in cluster["clients"].items()},
        )
    require(
        len(daemons) == len(clusters) == sum(kind == "StatefulSet" for kind, _, _ in resources),
        "Expected one StatefulSet per source",
    )
    references = {key: resources[key]["spec"] for key in credentials}
    for (ns, name), template in {**daemons, (namespace, "tenant-api"): api}.items():
        store = references["SecretStore", ns, name]
        reader = store["provider"]["aws"]["auth"]["jwt"]["serviceAccountRef"]["name"]
        for account in (reader, template["spec"]["serviceAccountName"]):
            key = ("ServiceAccount", ns, account)
            references[key] = resources[key]["metadata"]["annotations"]
    return api, daemons, (journal, claims), (shared, bindings, inventory["tiers"], references)


def review_changes(previous, resources, env):
    try:
        with previous.open() as stream:
            baseline = index_manifests(yaml.load_all(stream, Loader=RenderLoader))
        old_api, old_daemons, old_claims, old_bindings = rollout(baseline, env)
    except (OSError, AttributeError, KeyError, TypeError, ValueError, yaml.YAMLError) as error:
        raise Invalid("Supply a complete previous render from the same environment") from error
    api, daemons, claims, bindings = rollout(resources, env)
    restarts = sum(daemons[key] != old_daemons[key] for key in daemons.keys() & old_daemons.keys())
    actions = []
    if restarts:
        actions.append(f"Review daemon restarts ({restarts})")
    if api != old_api:
        actions.append("Review tenant API restart")
    if claims != old_claims:
        actions.append("Review persistent storage migration")
    if bindings != old_bindings:
        actions.append("Review continuity and possible resync")
    if actions:
        print(*actions, sep="\n", file=sys.stderr)
        sys.exit(3)


def verify_images(resources, inventory):
    api_ns = "walshadow-tenant-api-" + inventory["environment"]
    api = inventory["api"]["image"]
    targets = {("Deployment", api_ns, "tenant-api"): (api, api, "tenant-api", None)}
    daemon = inventory["daemon"]
    for cluster in inventory["clusters"].values():
        tag = daemon_tag(daemon, cluster)
        digest = daemon["digests"][tag]
        repo = daemon["repository"]
        key = ("StatefulSet", cluster["namespace"], fullname(cluster["release"]))
        targets[key] = (f"{repo}:{tag}@{digest}", f"{repo}@{digest}", f"pg{cluster['pg_major']}", tag)
    require(
        {key for key in resources if key[0] in WORKLOAD_KINDS} == targets.keys(),
        "Unexpected workload set",
    )
    images = set()
    for key, (expected, reference, variant, tag) in targets.items():
        pod = resources[key]["spec"]["template"]["spec"]
        containers = pod["containers"] + pod.get("initContainers", []) + pod.get("ephemeralContainers", [])
        require({c["image"] for c in containers} == {expected}, "Unexpected workload image")
        images.add((reference, variant, tag))
    for reference, variant, tag in sorted(images):
        command = [
            "cosign",
            "verify",
            "--certificate-identity",
            WORKFLOW_IDENTITY,
            "--certificate-oidc-issuer",
            "https://token.actions.githubusercontent.com",
            "-a",
            f"walshadow.variant={variant}",
        ]
        if tag:
            command.extend(["-a", f"walshadow.tag={tag}"])
        result = subprocess.run([*command, "--", reference], capture_output=True, check=False)
        require(result.returncode == 0, f"Image signature verification failed for {variant}")


def cluster_storage_classes(context):
    result = subprocess.run(
        ["kubectl", "--context", context, "get", "storageclasses", "-o", "json"],
        capture_output=True,
        check=False,
    )
    if result.returncode:
        detail = result.stderr.decode("utf-8", "replace").strip()
        if detail:
            print(detail, file=sys.stderr)
        raise Invalid("kubectl get storageclasses failed")
    try:
        return json.loads(result.stdout.decode("utf-8"), object_pairs_hook=unique_object)
    except (UnicodeDecodeError, ValueError) as error:
        raise Invalid("kubectl get storageclasses returned invalid JSON") from error


def main():
    parser = argparse.ArgumentParser(
        description="Project a Git inventory into Terraform cluster variables or namespaced Helm manifests."
    )
    parser.add_argument(
        "command",
        choices=("tfvars", "render", "check", "apply"),
        help="tfvars and render write to stdout. check lints releases. apply verifies and installs a reviewed render",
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
        help="verify rendered claims against kubectl get storageclasses -o json for check or render",
    )
    parser.add_argument(
        "--previous-render",
        type=Path,
        help="compare with the last approved render and exit 3 when rollout review is needed",
    )
    parser.add_argument("--context", help="target kubectl context for apply")
    parser.add_argument("--approved-render", type=Path, help="exact reviewed render to install")
    args = parser.parse_args()
    if args.command == "apply":
        if not (args.context and args.approved_render):
            parser.error("apply requires --context and --approved-render")
    elif args.context is not None or args.approved_render:
        parser.error("--context and --approved-render require apply")
    if args.previous_render and (not args.environment or args.command != "check"):
        parser.error("--previous-render requires check with one environment")
    if args.storage_classes and (not args.environment or args.command not in ("check", "render")):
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
        indexed = render(inventory, args.generated_dir / env, args.command == "check")
        if args.storage_classes:
            check_storage(indexed.values(), load(args.storage_classes))
        if args.previous_render:
            review_changes(args.previous_render, indexed, env)
        if args.command == "check":
            print(f"{env} passed Helm lint and render for {len(clusters)} daemons and one tenant API")
            continue
        manifest = yaml.safe_dump_all(indexed.values(), explicit_start=True, width=120)
        if args.command == "render":
            print(manifest, end="")
            return
        try:
            approved = args.approved_render.read_bytes()
        except OSError as error:
            raise Invalid("Cannot read approved render") from error
        require(approved == manifest.encode(), "Rendered resources differ from the approved release")
        verify_images(indexed, inventory)
        check_storage(indexed.values(), cluster_storage_classes(args.context))
        result = subprocess.run(
            ["kubectl", "--context", args.context, "apply", "-f", "-"],
            input=approved,
            capture_output=True,
            check=False,
        )
        if result.returncode:
            detail = result.stderr.decode("utf-8", "replace").strip()
            if detail:
                print(detail, file=sys.stderr)
            raise Invalid("kubectl apply failed, check for partially applied resources")
        print(f"Applied verified {env} release")


if __name__ == "__main__":
    try:
        main()
    except Invalid as error:
        sys.exit(str(error))
    except FileNotFoundError as error:
        sys.exit(f"Missing executable {error.filename}")
    except (KeyError, TypeError, ValueError, yaml.YAMLError):
        sys.exit("Invalid inventory or generated configuration, check JSON fields and types")
