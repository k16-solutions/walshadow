import re
import sys

import yaml

release = sys.argv[1]
name = sys.argv[2] if len(sys.argv) > 2 else f"{release}-walshadow"
reader = f"{release}-walshadow-secrets"
prefix = f"walshadow/staging/{release}"
role = "arn:aws:iam::111111111111:role"
resources = {
    (r["kind"], r["metadata"]["name"]): r for r in yaml.safe_load_all(sys.stdin) if r
}

for account, path in (
    (f"{release}-daemon", f"ws-staging-{release}"),
    (reader, f"ws-eso-stage-{release}"),
):
    sa = resources["ServiceAccount", account]
    assert sa["automountServiceAccountToken"] is False
    assert sa["metadata"]["annotations"]["eks.amazonaws.com/role-arn"] == f"{role}/{path}"

aws = resources["SecretStore", name]["spec"]["provider"]["aws"]
assert aws["service"] == "SecretsManager"
assert aws["region"] == "us-east-2"
assert aws["auth"]["jwt"]["serviceAccountRef"]["name"] == reader
source = resources["ExternalSecret", f"{name}-source"]["spec"]
keys = resources["ExternalSecret", f"{name}-keys"]["spec"]
for spec in (source, keys):
    assert spec["refreshInterval"] == "5m"
    assert spec["secretStoreRef"] == {"kind": "SecretStore", "name": name}
assert keys["target"] == {"creationPolicy": "Owner", "deletionPolicy": "Merge"}
assert source["data"] == [{"secretKey": "source.json", "remoteRef": {"key": f"{prefix}/source/postgres"}}]
discovery, = keys["dataFrom"]
assert discovery["find"] == {
    "path": f"{prefix}/tenant/",
    "name": {"regexp": f"^{prefix}/tenant/[a-z0-9_-]{{1,63}}/snowflake-key$"},
}
rewrite, = discovery["rewrite"]
assert rewrite["regexp"] == {
    "source": f"^{prefix}/tenant/([a-z0-9_-]{{1,63}})/snowflake-key$",
    "target": "${1}.p8",
}

pattern = discovery["find"]["name"]["regexp"]
key = f"{prefix}/tenant/acme_1/snowflake-key"
assert re.fullmatch(pattern, key)
assert re.sub(rewrite["regexp"]["source"], rewrite["regexp"]["target"].replace("${1}", r"\1"), key) == "acme_1.p8"
for invalid in (
    f"{prefix}/tenant/acme_1",
    f"{prefix}/tenant/acme_1/backup/snowflake-key",
    f"{prefix}/tenant/acme_1/snowflake-key-old",
    f"{prefix}/source/postgres",
    "walshadow/staging/other/tenant/acme_1/snowflake-key",
):
    assert not re.search(pattern, invalid)

pod = resources["StatefulSet", name]["spec"]["template"]["spec"]
assert pod["serviceAccountName"] == f"{release}-daemon"
volumes = {v["name"]: v for v in pod["volumes"]}
assert volumes["source-login"]["secret"] == {
    "secretName": f"{name}-source",
    "defaultMode": 0o440,
    "items": [{"key": "source.json", "path": "source.json"}],
}
assert volumes["secrets"]["projected"] == {
    "defaultMode": 0o440,
    "sources": [{"secret": {"name": f"{name}-keys"}}],
}
mounts = {v["name"]: v for v in pod["containers"][0]["volumeMounts"]}
for volume, path in (("source-login", "walshadow-source"), ("secrets", "walshadow")):
    assert mounts[volume] == {
        "name": volume,
        "mountPath": f"/run/secrets/{path}",
        "readOnly": True,
    }
