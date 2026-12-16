import base64
import binascii
import ipaddress
import json
import re
import subprocess
from urllib.parse import urlsplit

ENVIRONMENTS = ("staging", "production")
IDENTITY = "environment release namespace service_account"
SOURCE = "slot source_secret_name source_cidrs volume_size max_lag_bytes"
API_CLUSTER = (
    "host port admin_database registry_schema pg_major registry_secret_name "
    "preflight_secret_name capacity tenant_limit max_tables clients"
)
LABEL = r"[a-z0-9](?:[-a-z0-9]{0,61}[a-z0-9])?"
LABEL_VALUE = r"[a-zA-Z0-9](?:[-.a-zA-Z0-9_]{0,61}[a-zA-Z0-9])?"
PLACEMENT_KEY = rf"{LABEL}(?:\.{LABEL})+/{LABEL_VALUE}"
SEGMENT = r"[a-zA-Z0-9_-]+"
REVISION = r"sha-[0-9a-f]{7,40}|[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?"
ACTIONS = {"read", "create", "update", "detach", "attach", "offboard"}


class Invalid(Exception):
    pass


def require(condition, message):
    if not condition:
        raise Invalid(message)


def unique_object(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "Duplicate JSON key")
    return result


def load(path):
    try:
        return json.loads(path.read_text(), object_pairs_hook=unique_object)
    except (OSError, ValueError) as error:
        raise Invalid(f"Cannot read valid JSON from {path}") from error


def fields(obj, name, required, optional=""):
    require(isinstance(obj, dict), f"Expected {name} object")
    missing = set(required.split()) - obj.keys()
    require(not missing, f"Missing {name} fields {', '.join(sorted(missing))}")
    unknown = obj.keys() - (required + " " + optional).split()
    require(not unknown, f"Unexpected {name} field, supply only public configuration")


def project(obj, names):
    return {name: obj[name] for name in names.split()}


def matches(pattern, value):
    return isinstance(value, str) and re.fullmatch(pattern, value)


def positive(value, maximum=2**53 - 1):
    return type(value) is int and 1 <= value <= maximum


def cidrs(values):
    require(isinstance(values, list) and values, "Supply explicit network policy CIDRs")
    for value in values:
        require(
            isinstance(value, str) and "/" in value and ipaddress.ip_network(value).prefixlen,
            "Use specific source and HTTPS CIDRs",
        )


def public_key(value):
    require(isinstance(value, str), "Expected a public key")
    try:
        der = base64.b64decode(value, validate=True)
    except (binascii.Error, ValueError) as error:
        raise Invalid("Expected base64 public key") from error
    rsa = subprocess.run(
        ["openssl", "rsa", "-pubin", "-inform", "DER", "-modulus", "-pubout", "-outform", "DER"],
        input=der,
        capture_output=True,
        check=False,
    )
    modulus, _, spki = rsa.stdout.partition(b"\n")
    require(
        rsa.returncode == 0
        and re.fullmatch(rb"Modulus=[0-9A-F]{511,}", modulus)
        and base64.b64encode(spki).decode() == value,
        "Use an X.509 RSA public key of at least 2048 bits",
    )


def fullname(release):
    name = release if "walshadow" in release else f"{release}-walshadow"
    return name[:52].removesuffix("-")


def daemon_tag(daemon, cluster):
    return f"{cluster.get('revision', daemon['revision'])}-pg{cluster['pg_major']}"


def validate_source(cluster, environment):
    fields(cluster, "cluster", f"{IDENTITY} {SOURCE} {API_CLUSTER}", "revision")
    if "revision" in cluster:
        require(matches(REVISION, cluster["revision"]), "Invalid cluster image revision")
    require(cluster["environment"] == environment, "Cluster environment mismatch")
    release = cluster["release"]
    require(
        all(matches(LABEL, cluster[k]) for k in ("release", "namespace", "service_account"))
        and len(release) <= 50
        and cluster["service_account"] != "default"
        and cluster["namespace"] != f"walshadow-tenant-api-{environment}",
        "Use a dedicated daemon namespace and service account, and a release of at most 50 characters",
    )
    host = cluster["host"]
    require(
        isinstance(host, str)
        and len(host) <= 253
        and all(matches(LABEL, part) for part in host.split("."))
        and positive(cluster["port"], 65535)
        and type(cluster["pg_major"]) is int
        and 16 <= cluster["pg_major"] <= 19
        and matches(r"[a-zA-Z0-9_]{1,63}", cluster["admin_database"])
        and matches(r"[a-z_][a-z0-9_]{0,62}", cluster["registry_schema"])
        and not cluster["registry_schema"].startswith("pg_")
        and matches(r"[a-z0-9_]{1,63}", cluster["slot"]),
        "Invalid source endpoint, PostgreSQL major, admin database, registry schema or slot",
    )
    prefix = f"walshadow/{environment}/{release}"
    require(cluster["source_secret_name"] == prefix + "/source/postgres", "Wrong daemon source secret")
    refs = [cluster["registry_secret_name"], cluster["preflight_secret_name"]]
    require(
        all(
            matches(rf"{prefix}/api/{SEGMENT}(?:/{SEGMENT})*", ref)
            and "/tenant/" not in ref
            and "/source/" not in ref
            for ref in refs
        )
        and refs[0] != refs[1],
        "Use separate registry and preflight secrets under this release's API prefix",
    )
    cidrs(cluster["source_cidrs"])
    require(matches(r"[1-9][0-9]*[GMTP]i", cluster["volume_size"]), "Invalid daemon volume size")
    require(
        positive(cluster["capacity"], 500)
        and positive(cluster["tenant_limit"])
        and positive(cluster["max_tables"])
        and positive(cluster["max_lag_bytes"], 10**18 - 1),
        "Set positive capacity (at most 500), tenant, table and lag limits",
    )
    require(isinstance(cluster["clients"], dict), "Expected a database placement map")
    require(
        len(cluster["clients"]) <= min(cluster["capacity"], cluster["tenant_limit"]),
        "Database placements exceed capacity or tenant limit",
    )


def validate_grants(inventory, tenants):
    tiers = inventory["tiers"]
    require(isinstance(tiers, dict) and tiers, "Supply at least one tier")
    for name, tier in tiers.items():
        fields(tier, "tier", "ack_after max_bytes")
        require(
            matches(r"[a-z][a-z0-9_]{0,31}", name)
            and tier["ack_after"] in ("apply", "outbox")
            and positive(tier["max_bytes"]),
            "Invalid tier name, acknowledgement mode or state size",
        )
    callers = inventory["callers"]
    require(isinstance(callers, dict) and callers, "Supply at least one API caller")
    for name, grant in callers.items():
        fields(grant, "caller", "actions tenants tiers")
        require(
            matches(rf"system:serviceaccount:{LABEL}:{LABEL}", name)
            and all(isinstance(items, list) for items in grant.values())
            and "read" in grant["actions"]
            and set(grant["actions"]) <= ACTIONS
            and grant["tenants"]
            and set(grant["tenants"]) <= tenants
            and set(grant["tiers"]) <= tiers.keys(),
            "Grant a service account known actions, placed tenants and configured tiers",
        )


def validate_shared(shared, inventory):
    env = inventory["environment"]
    fields(shared, "shared output", "environment tenant_key_arn stage snowflake clusters")
    require(shared["environment"] == env, "Terraform environment mismatch")
    stage = shared["stage"]
    fields(stage, "stage", "bucket root_prefix region kms_key_arn")
    require(
        matches(LABEL, stage["bucket"]) and matches(rf"{SEGMENT}(?:/{SEGMENT})*", stage["root_prefix"]),
        "Invalid Terraform stage bucket or prefix",
    )
    require(
        shared["clusters"]
        == {
            name: {
                "namespace": cluster["namespace"],
                "release": cluster["release"],
                "prefix": f"{stage['root_prefix']}/{cluster['release']}",
            }
            for name, cluster in inventory["clusters"].items()
        },
        "Terraform cluster IDs, releases, namespaces or stage prefixes differ from inventory",
    )
    sf = shared["snowflake"]
    fields(
        sf,
        "Snowflake",
        "account organization network_policy provisioner_role provisioner_secret_name storage_integration warehouses",
    )
    secret = sf["provisioner_secret_name"]
    require(
        matches(rf"walshadow/{env}/{SEGMENT}(?:/{SEGMENT})*", secret)
        and not {"source", "tenant"}.intersection(secret.split("/")),
        "Use a dedicated provisioner secret for this environment",
    )
    require(
        all(matches(r"[a-zA-Z][a-zA-Z0-9_]*", sf[field]) for field in ("organization", "account"))
        and len(sf["organization"]) + len(sf["account"]) <= 62
        and sf["warehouses"]
        == {tier: f"WALSHADOW_{env.upper()}_{tier.upper()}_WH" for tier in inventory["tiers"]}
        and all(
            matches(r"[A-Z][A-Z0-9_]{0,254}", value)
            for value in (
                sf["network_policy"],
                sf["storage_integration"],
                sf["provisioner_role"],
            )
        )
        and sf["provisioner_role"]
        not in ("ACCOUNTADMIN", "SECURITYADMIN", "ORGADMIN", "USERADMIN", "SYSADMIN", "PUBLIC"),
        "Invalid Snowflake account, dedicated provisioner role, policy, integration or tier warehouses",
    )


def validate(inventory, environment):
    fields(inventory, "inventory", "environment prometheus_url api daemon clusters tiers callers")
    require(inventory["environment"] == environment, "Inventory environment mismatch")
    require(
        matches(r"https://[^@?#\s]+", inventory["prometheus_url"]),
        "Use a credential-free HTTPS Prometheus URL",
    )
    url = urlsplit(inventory["prometheus_url"])
    require(
        url.hostname and (url.port is None or url.port > 0),
        "Use a credential-free HTTPS Prometheus URL",
    )
    api = inventory["api"]
    fields(
        api,
        "API",
        "image roleArn secretReaderRoleArn storageClass tlsSecret tlsCaConfigMap monitoringNamespace networkPolicy",
        "sourceCaConfigMap prometheusCaConfigMap prometheusTokenSecret storageSize",
    )
    policy = api["networkPolicy"]
    fields(policy, "API egress", "apiServerCIDRs httpsCIDRs prometheusCIDRs", "prometheusPort")
    for key in ("apiServerCIDRs", "httpsCIDRs", "prometheusCIDRs"):
        cidrs(policy[key])
    if "prometheusPort" in policy:
        require(positive(policy["prometheusPort"], 65535), "Invalid Prometheus egress port")
    require(
        all(isinstance(value, str) for key, value in api.items() if key != "networkPolicy")
        and matches(
            rf"arn:aws:iam::[0-9]{{12}}:role/(?:{SEGMENT}/)*walshadow-{environment}-tenant-api",
            api["roleArn"],
        )
        and api["roleArn"].split("/")[-1] != api["secretReaderRoleArn"].split("/")[-1],
        "Use the environment's tenant API role and a distinct secrets reader",
    )
    daemon = inventory["daemon"]
    fields(
        daemon,
        "daemon",
        "repository revision digests storage_class node_selector tolerations https_cidrs monitor_release",
    )
    require(
        matches(REVISION, daemon["revision"])
        and matches(LABEL, daemon["storage_class"])
        and matches(LABEL, daemon["monitor_release"]),
        "Supply an image revision, storage class and monitoring release",
    )
    digests = daemon["digests"]
    require(
        isinstance(digests, dict)
        and all(
            matches(rf"(?:{REVISION})-pg1[6-9]", tag) and matches(r"sha256:[0-9a-f]{64}", digest)
            for tag, digest in digests.items()
        ),
        "Supply SHA-256 digests keyed by daemon image tag",
    )
    cidrs(daemon["https_cidrs"])
    selector = daemon["node_selector"]
    require(
        isinstance(selector, dict)
        and selector
        and all(
            matches(PLACEMENT_KEY, key) and matches(LABEL_VALUE, value) for key, value in selector.items()
        ),
        "Use qualified Kubernetes node selector keys and label values",
    )
    require(isinstance(daemon["tolerations"], list), "Expected tolerations list")
    for item in daemon["tolerations"]:
        fields(item, "toleration", "key operator effect", "value")
        require(
            matches(rf"(?:{PLACEMENT_KEY}|{LABEL_VALUE})", item["key"])
            and (
                item["operator"] == "Exists"
                and "value" not in item
                or item["operator"] == "Equal"
                and matches(LABEL_VALUE, item.get("value"))
            )
            and item["effect"] in ("NoSchedule", "PreferNoSchedule", "NoExecute"),
            "Invalid daemon toleration",
        )
    clusters = inventory["clusters"]
    require(isinstance(clusters, dict) and clusters, "Supply at least one cluster")
    releases = {"tenant-api"}
    accounts, sources, tenants, databases, keys = set(), set(), set(), set(), set()
    for name, cluster in clusters.items():
        require(matches(r"[a-z0-9][a-z0-9_-]{0,62}", name), "Invalid source cluster ID")
        validate_source(cluster, environment)
        require(daemon_tag(daemon, cluster) in digests, "Missing digest for a deployed daemon tag")
        release = cluster["release"]
        require(release not in releases, "Duplicate Helm release")
        releases.add(release)
        for account in (cluster["service_account"], fullname(release) + "-secrets"):
            identity = (cluster["namespace"], account)
            require(identity not in accounts, "Shared runtime or secret reader identity")
            accounts.add(identity)
        source = (cluster["host"], cluster["port"])
        require(source not in sources, "Multiple releases for one source host and port")
        sources.add(source)
        for db, client in cluster["clients"].items():
            fields(client, "client", "tenant", "secondary_public_key")
            require(
                matches(r"[a-zA-Z0-9_-]{1,63}", db)
                and db not in databases
                and db not in ("postgres", "template0", "template1", cluster["admin_database"]),
                "Ambiguous or reserved client database",
            )
            databases.add(db)
            tenant = client["tenant"]
            require(
                matches(r"[a-z0-9_-]{1,63}", tenant) and tenant != "default" and tenant not in tenants,
                "Invalid or ambiguous tenant placement",
            )
            tenants.add(tenant)
            if "secondary_public_key" in client:
                key = client["secondary_public_key"]
                public_key(key)
                require(key not in keys, "Shared secondary public key")
                keys.add(key)
    validate_grants(inventory, tenants)
