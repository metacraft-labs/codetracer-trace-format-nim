#!/usr/bin/env bash
# codetracer-on-its-branches.sh REVISION [REMOTE] -- exit 0 only when REVISION
# is a commit on codetracer's own `agents`, `dev` or `stable`.
#
# That a commit can be fetched from GitHub does not show it: GitHub also serves
# commits of a repository's forks by their hash. So this fetches the history of
# the three branches, without a credential, and asks whether REVISION is an
# ancestor of one of them. When the history cannot be fetched, the answer is no.
#
# REMOTE is for tests/test_downstream_lane.sh; the workflow never passes it.
set -euo pipefail

rev="${1:-}"
remote="${2:-https://github.com/metacraft-labs/codetracer}"
branches=(agents dev stable)

err() {
	echo "::error::$*" >&2
	exit 1
}
[[ "$rev" =~ ^[0-9a-f]{40}$ ]] || err "'$rev' is not a 40-hex codetracer commit"

repo="$(mktemp -d)"
trap 'rm -rf "$repo"' EXIT
# No git setting of the job's or the host's but the certificate file, and an
# empty home, so no credential of theirs; no fetch of a missing commit on demand.
for v in "${!GIT_@}"; do [ "$v" = GIT_SSL_CAINFO ] || unset "$v"; done
unset SSH_ASKPASS NETRC
export HOME="$repo" GIT_CONFIG_GLOBAL=/dev/null GIT_CONFIG_NOSYSTEM=1 GIT_TERMINAL_PROMPT=0 GIT_NO_LAZY_FETCH=1
git init -q --bare "$repo"
refspecs=()
for b in "${branches[@]}"; do refspecs+=("+refs/heads/$b:refs/heads/$b"); done
timeout 300 git -C "$repo" -c credential.helper= fetch -q --no-tags --filter=tree:0 "$remote" "${refspecs[@]}" ||
	err "could not fetch codetracer's branches (${branches[*]}), so $rev cannot be shown to be on one of them"

for b in "${branches[@]}"; do
	if git -C "$repo" merge-base --is-ancestor "$rev" "refs/heads/$b" 2>/dev/null; then
		echo "codetracer revision $rev is on codetracer's $b"
		exit 0
	fi
done
err "codetracer revision $rev is on none of codetracer's branches ${branches[*]}"
