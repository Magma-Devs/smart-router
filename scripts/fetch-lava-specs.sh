#!/usr/bin/env bash
# Stage one lava-specs commit for the router image to bundle (MAG-5601).
#
# Usage: scripts/fetch-lava-specs.sh [REF] [OUT_DIR]
#
#   REF      a branch, tag or commit of the lava-specs repository. Default: main.
#   OUT_DIR  where the specs go, emptied first. Default: lava-specs.
#
# REF is resolved to one commit, once, so every image a build makes carries
# the same specs: a lava-specs merge during the build can't split the
# architectures. OUT_DIR gets every top-level .json file of that commit,
# compatibility.json among them, and SPEC_COMMIT naming the commit. The
# router reads SPEC_COMMIT (smartrouter_spec_source_info).
#
# The commit is printed on stdout, and written to $GITHUB_OUTPUT as `commit`
# when that is set. LAVA_SPECS_REPO overrides the repository
# (https://github.com/Magma-Devs/lava-specs).
#
# Until MAG-2673's spec versioning lands, the image builds pass main; then
# they pass the tag the release names.
set -euo pipefail

repo="${LAVA_SPECS_REPO:-https://github.com/Magma-Devs/lava-specs}"
ref="${1:-main}"
out="${2:-lava-specs}"
owner_repo="${repo#https://github.com/}"

if [[ "$ref" =~ ^[0-9a-f]{40}$ ]]; then
  commit="$ref"
else
  # A branch or a tag. An annotated tag resolves to the commit it points at:
  # the peeled ^{} line.
  refs="$(git ls-remote "$repo" "refs/heads/$ref" "refs/tags/$ref" "refs/tags/$ref^{}")"
  commit="$(printf '%s\n' "$refs" | awk '$2 ~ /\^\{\}$/ { print $1; exit }')"
  if [[ -z "$commit" ]]; then
    commit="$(printf '%s\n' "$refs" | awk 'NF { print $1; exit }')"
  fi
fi
if [[ ! "$commit" =~ ^[0-9a-f]{40}$ ]]; then
  echo "fetch-lava-specs: '$ref' names no commit in $repo" >&2
  exit 1
fi

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
# codeload serves the archive outside GitHub's metered API, as the router's
# own spec fetcher does.
curl -fsSL --retry 3 -o "$work/specs.tar.gz" "https://codeload.github.com/${owner_repo}/tar.gz/${commit}"
mkdir "$work/archive"
tar -xzf "$work/specs.tar.gz" -C "$work/archive"
top="$(find "$work/archive" -mindepth 1 -maxdepth 1 -type d | head -n 1)"

rm -rf "$out"
mkdir -p "$out"
find "$top" -mindepth 1 -maxdepth 1 -type f -name '*.json' -exec cp {} "$out/" \;
count="$(find "$out" -maxdepth 1 -type f -name '*.json' | wc -l | tr -d ' ')"
if [[ "$count" -eq 0 ]]; then
  echo "fetch-lava-specs: ${owner_repo}@${commit} has no top-level .json file" >&2
  exit 1
fi
printf '%s\n' "$commit" >"$out/SPEC_COMMIT"

echo "fetch-lava-specs: ${count} .json files of ${owner_repo}@${commit} in ${out}" >&2
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  echo "commit=$commit" >>"$GITHUB_OUTPUT"
fi
echo "$commit"
