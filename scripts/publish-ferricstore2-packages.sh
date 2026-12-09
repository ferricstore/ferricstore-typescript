#!/usr/bin/env bash
# Publishes the packages scripts/build-ferricstore2-packages.mjs built under
# ./packages: each platform package, then, once npm lists them all,
# @ferricstore/ferricstore2, which depends on them. A version npm already has
# is skipped when its integrity matches, so a failed run can be retried.
#
# Usage: scripts/publish-ferricstore2-packages.sh <version>   (run from the directory holding packages/)
set -euo pipefail

VERSION="${1:?usage: publish-ferricstore2-packages.sh <version>}"

publish() {
  local dir="$1"
  local name
  name="$(jq -r '.name' "${dir}/package.json")"
  local pack_json tarball local_integrity registry_output registry_status
  pack_json="$(cd "${dir}" && npm pack --json)"
  tarball="${dir}/$(jq -r '.[0].filename' <<<"${pack_json}")"
  local_integrity="$(jq -r '.[0].integrity' <<<"${pack_json}")"
  set +e
  registry_output="$(npm view "${name}@${VERSION}" dist.integrity --json 2>&1)"
  registry_status=$?
  set -e
  if [ "${registry_status}" -eq 0 ]; then
    if [ "$(jq -r 'if type == "string" then . else empty end' <<<"${registry_output}")" != "${local_integrity}" ]; then
      echo "npm ${name}@${VERSION} already exists with different package integrity."
      exit 1
    fi
    echo "npm ${name}@${VERSION} is already published with matching integrity; skipping upload."
  elif grep -q "E404" <<<"${registry_output}"; then
    npm publish "${tarball}" --provenance --access public
  else
    echo "Unable to determine whether npm ${name}@${VERSION} already exists."
    echo "${registry_output}"
    exit "${registry_status}"
  fi
}

# The platform packages first: the package depending on them goes last, once
# npm lists every one of them. Before that, an install could skip a platform
# package and get no binary.
for dir in packages/ferricstore2-*; do publish "${dir}"; done
if ! node "$(dirname "$0")/wait-for-ferricstore2-platforms.mjs" "${VERSION}"; then
  echo "::error::@ferricstore/ferricstore2@${VERSION} is not published; run the workflow again once npm lists the platform packages."
  exit 1
fi
publish packages/ferricstore2
