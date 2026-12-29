#!/usr/bin/env bash
# Refuses to release unless the tag names Cargo.toml's version and the checked-out
# (tagged) commit is on main with a successful CI run of its own.
# Usage: check-release.sh <tag>. Needs origin/main fetched with history, and gh
# authenticated with permission to read the repository's workflow runs.
set -euo pipefail

tag=$1
refuse() {
  echo "::error::Refusing to publish $tag: $1"
  exit 1
}

version=$(cargo metadata --no-deps --format-version 1 | jq -r '.packages[0].version')
[ "$tag" = "v$version" ] || refuse "Cargo.toml has version $version, so the tag must be v$version"

commit=$(git rev-parse HEAD)
git merge-base --is-ancestor "$commit" origin/main || refuse "commit $commit is not on main"

# The run CI made when the commit was pushed to main; a pull request run does not count.
ci=$(gh run list --workflow ci.yml --branch main --event push --commit "$commit" \
  --limit 1 --json status,conclusion --jq '.[] | "\(.status) \(.conclusion)"')
[ -n "$ci" ] || refuse "CI has not run on main for commit $commit"
[ "$ci" = "completed success" ] || refuse "CI on main for commit $commit is not green: $ci"

echo "$tag: commit $commit is on main and its CI passed"
