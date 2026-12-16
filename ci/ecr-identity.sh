#!/usr/bin/env bash
set -euo pipefail

umask 077
session_dir=$(mktemp -d "${RUNNER_TEMP:?}/ecr.XXXXXXXX")
trap 'rm -rf -- "$session_dir"' EXIT
export HOME=$session_dir AWS_WEB_IDENTITY_TOKEN_FILE=$session_dir/token
export DOCKER_CONFIG=$session_dir/.docker HELM_REGISTRY_CONFIG=$session_dir/helm-registry.json
export AWS_ROLE_SESSION_NAME="GitHubActions-${GITHUB_RUN_ID:?}"
export AWS_EC2_METADATA_DISABLED=true AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null
unset AWS_PROFILE AWS_DEFAULT_PROFILE AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN

if ! { printf 'Authorization: Bearer %s\n' "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:?}" |
  curl --silent --fail --header @- --get --data-urlencode audience=sts.amazonaws.com \
    "${ACTIONS_ID_TOKEN_REQUEST_URL:?}" |
  jq -jer '.value | strings | select(length > 0)' >"$AWS_WEB_IDENTITY_TOKEN_FILE"; } 2>/dev/null; then
  echo "Could not request an ECR publishing identity" >&2
  exit 1
fi

expected="arn:aws:sts::${PUBLISH_ACCOUNT:?}:assumed-role/${AWS_ROLE_ARN##*/}/$AWS_ROLE_SESSION_NAME"
if ! caller=$(aws sts get-caller-identity --query Arn --output text 2>/dev/null) || [[ $caller != "$expected" ]]; then
  echo "Could not verify the ECR publishing role" >&2
  exit 1
fi
