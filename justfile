# The recipes of the fork that scia embeds (branch `scia`). The release scripts of the original are not used here.

[private]
default:
    @just --list

lint:
    cargo deny --log-level error check --hide-inclusion-graph
    cargo fmt --check
    shellcheck scripts/published-commit.sh
    cargo clippy --locked --all-features --all-targets -- -D warnings

fix:
    cargo clippy --fix --allow-dirty --allow-staged --all-features --all-targets
    cargo fmt

test:
    cargo test --locked --all-features

verify: lint test
    cargo publish --locked --dry-run

# to crates.io as scia-lspctl, then a tag, so that the commit scia pins is never lost
publish: verify
    #!/usr/bin/env bash
    set -euo pipefail
    fail() { echo "publish: $*" >&2; exit 1; }
    head=$(git rev-parse HEAD)
    require_head() {
        local changes now
        changes=$(git status --porcelain)
        [[ -z "$changes" ]] || fail "the worktree has changes"
        now=$(git rev-parse HEAD)
        [[ "$now" == "$head" ]] || fail "HEAD moved from $head to $now"
    }
    require_head
    git fetch --quiet origin scia
    version=$(cargo metadata --locked --no-deps --format-version 1 | jq -r '.packages[0].version')
    tag=scia-lspctl-v$version
    published=$(scripts/published-commit.sh scia-lspctl "$version")
    if [[ -z "$published" ]]; then
        [[ "$head" == "$(git rev-parse origin/scia)" ]] || fail "HEAD is not origin/scia; push it first"
        read -rp "Publish scia-lspctl $version ($head) for good? Type the version: " answer
        [[ "$answer" == "$version" ]] || fail "not published"
        require_head
        cargo publish --locked
    elif [[ "$published" != "$head" ]]; then
        fail "$version is on crates.io already, from $published; raise the version, or check out that commit to tag it"
    fi
    tagged=$(git ls-remote origin "refs/tags/$tag" | cut -f 1)
    if [[ -z "$tagged" ]]; then
        git push origin "$head:refs/tags/$tag"
    elif [[ "$tagged" != "$head" ]]; then
        fail "the tag $tag is on $tagged, and the crate is from $head"
    fi
    echo "published scia-lspctl $version from $head"
