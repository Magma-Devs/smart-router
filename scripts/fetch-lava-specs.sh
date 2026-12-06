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
# With LAVA_SPECS_BEFORE set (a date git reads, such as an ISO 8601 time), a
# branch or tag REF resolves to the last commit on its first-parent line made
# at or before that time, so every attempt of one build resolves the same
# commit whatever merged since (release.yml passes its run's creation time).
#
# The staged specs are then loaded with cmd/specvalidate, which reads them as
# the router reads its bundle: a file that doesn't decode fails here, not every
# router booted from the image (the router refuses a bundle with a broken
# file). Its findings, errors sections the router would refuse at boot, are
# printed and do not fail the build: those chains run on the router's own
# rules. This needs Go, as every build that bundles the specs has.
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
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

if [[ "$ref" =~ ^[0-9a-f]{40}$ ]]; then
  commit="$ref"
elif [[ -n "${LAVA_SPECS_BEFORE:-}" ]]; then
  # A clone of the ref's commits only, no trees or files: enough to walk its
  # history by date.
  git clone --quiet --bare --filter=tree:0 --single-branch --branch "$ref" "$repo" "$work/history.git"
  commit="$(git -C "$work/history.git" rev-list -1 --first-parent --before="$LAVA_SPECS_BEFORE" HEAD)"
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
  echo "fetch-lava-specs: '$ref' names no commit in $repo${LAVA_SPECS_BEFORE:+ at or before $LAVA_SPECS_BEFORE} (a commit is its full 40-character id)" >&2
  exit 1
fi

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

# Built, then run: `go run` reports every non-zero exit as 1, and the
# validator's 2 (a file it can't read or decode) is the one that fails.
(cd "$root" && go build -buildvcs=false -o "$work/specvalidate" ./cmd/specvalidate)
status=0
"$work/specvalidate" "$out" >&2 || status=$?
if [[ "$status" -ge 2 ]]; then
  echo "fetch-lava-specs: ${owner_repo}@${commit} has a spec file the router can't load; an image bundling it would not boot" >&2
  exit 1
fi
if [[ "$status" -eq 1 ]]; then
  echo "fetch-lava-specs: the findings above are errors sections the router will refuse at boot; those chains run on its own rules" >&2
fi

echo "fetch-lava-specs: ${count} .json files of ${owner_repo}@${commit} in ${out}" >&2
if [[ -n "${GITHUB_OUTPUT:-}" ]]; then
  echo "commit=$commit" >>"$GITHUB_OUTPUT"
fi
echo "$commit"
