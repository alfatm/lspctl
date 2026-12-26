#!/usr/bin/env bash
# published-commit.sh CRATE VERSION — the commit that this version on crates.io was packed from, or nothing when there is
# no such version.
set -euo pipefail

name=$1
version=$2
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

address=https://static.crates.io/crates/$name/$name-$version.crate
status=$(curl --silent --show-error --output "$work/crate" --write-out '%{http_code}' "$address")
case $status in
200) ;;
# The store answers 403 for what it does not hold.
403 | 404) exit 0 ;;
*)
    echo "published-commit: $address answered $status" >&2
    exit 1
    ;;
esac
tar --extract --gzip --to-stdout --file "$work/crate" "$name-$version/.cargo_vcs_info.json" | jq --raw-output .git.sha1
