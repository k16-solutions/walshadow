#!/usr/bin/env bash
set -euo pipefail

if [[ ! $IMAGE_REGISTRY =~ ^([0-9]{12})\.dkr\.ecr\.([a-z]{2}(-[a-z]+)+-[0-9]+)\.amazonaws\.com$ ]]; then
  echo "Set IMAGE_REGISTRY to a private ECR registry host" >&2
  exit 1
fi
account=${BASH_REMATCH[1]}
region=${BASH_REMATCH[2]}

if [[ ! $IMAGE_REPOSITORY =~ ^[a-z0-9]+([._/-][a-z0-9]+)*$ || ${#IMAGE_REPOSITORY} -lt 2 || ${#IMAGE_REPOSITORY} -gt 256 ]]; then
  echo "Set IMAGE_REPOSITORY to an ECR repository name without registry or tag" >&2
  exit 1
fi
if [[ ! $IMAGE_PUBLISH_ROLE_ARN =~ ^arn:aws:iam::${account}:role/[a-zA-Z0-9+=,.@_/-]+$ ]]; then
  echo "Set IMAGE_PUBLISH_ROLE_ARN to an IAM role ARN in the registry account" >&2
  exit 1
fi

printf '::add-mask::%s\n' "$account" "$region" "${IMAGE_PUBLISH_ROLE_ARN##*/}"
{
  echo "account=$account"
  echo "region=$region"
} >> "$GITHUB_OUTPUT"
