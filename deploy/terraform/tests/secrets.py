import sys

import yaml

release = sys.argv[1]
name = f"{release}-walshadow"
prefix = f"walshadow/staging/{release}"
role = "arn:aws:iam::111111111111:role"
resources = {
    (r["kind"], r["metadata"]["name"]): r for r in yaml.safe_load_all(sys.stdin) if r
}

for account, path in (
    (f"{release}-daemon", f"ws-staging-{release}"),
    (f"{name}-secrets", f"ws-eso-stage-{release}"),
):
    sa = resources["ServiceAccount", account]
    assert sa["automountServiceAccountToken"] is False
    assert sa["metadata"]["annotations"]["eks.amazonaws.com/role-arn"] == f"{role}/{path}"

aws = resources["SecretStore", name]["spec"]["provider"]["aws"]
assert aws["service"] == "SecretsManager"
assert aws["region"] == "us-east-2"
assert aws["auth"]["jwt"]["serviceAccountRef"]["name"] == f"{name}-secrets"
source = resources["ExternalSecret", f"{name}-source"]["spec"]
keys = resources["ExternalSecret", f"{name}-keys"]["spec"]
for spec in (source, keys):
    assert spec["refreshInterval"] == "5m"
    assert spec["secretStoreRef"] == {"kind": "SecretStore", "name": name}
assert keys["target"] == {"creationPolicy": "Owner", "deletionPolicy": "Merge"}
assert source["data"] == [{"secretKey": "source.json", "remoteRef": {"key": f"{prefix}/source"}}]
discovery, = keys["dataFrom"]
assert discovery["find"] == {
    "path": f"{prefix}/tenant/",
    "name": {"regexp": f"^{prefix}/tenant/[a-z0-9_-]{{1,63}}$"},
}
rewrite, = discovery["rewrite"]
assert rewrite["regexp"] == {
    "source": f"^{prefix}/tenant/([a-z0-9_-]{{1,63}})$",
    "target": "${1}.p8",
}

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
