#!/usr/bin/env bash
# tests/test_downstream_private_output.sh -- a consumer that reads a private
# repository, or one not known to be public, is reported by name, result,
# exit status and duration only.
#
# A stand-in consumer prints a compiler warning that quotes its source, an
# `::error::` annotation and a test summary, all carrying a marker, on both
# streams. The SHIPPED driver (ci/downstream/run-consumers.sh, with
# ci/lib/build-quietly.sh) runs it through a stand-in `nix` that only enters
# the "dev shell" by running the command it is given, so everything else the
# driver does runs unchanged. Each case checks:
#   * the exit status is the right one;
#   * the marker is in none of what a job publishes: the step's stdout and
#     stderr, the step summary, output and environment files, and every file
#     under the log folder (the upload is its public/ part);
#   * the marker IS in a file of the helper's, in a folder only this user can
#     read (so the output was kept, not lost): the run and job's folder under
#     the home, and nothing under RUNNER_TEMP;
# for a private consumer that passes, one that fails, one whose run is killed
# in the middle, one whose visibility is unknown, and one on a runner without
# a writable home, whose output is kept under RUNNER_TEMP instead. So the
# workflow itself is read too: it uploads the public/ folder alone, caches
# nothing and names RUNNER_TEMP nowhere. A PUBLIC consumer keeps
# its full log: there the marker must show, which proves the cases above do
# not pass by hiding everything.
#
# Run: bash tests/test_downstream_private_output.sh   (bash, coreutils; no
# network, no Nix). TFN_TEST_DRIVER=<file> runs the cases against another
# driver script.
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd -P)"
DRIVER="${TFN_TEST_DRIVER:-$ROOT/ci/downstream/run-consumers.sh}"
HELPER="$ROOT/ci/lib/build-quietly.sh"
EXPECTED_ASSERTIONS=62

pass=0 failn=0
ok() {
	echo "  ok   $1"
	pass=$((pass + 1))
}
fail() {
	echo "  FAIL $1"
	[ -z "${2:-}" ] || printf '%s\n' "$2" | head -c 1500 | sed 's/^/       /'
	failn=$((failn + 1))
}

tmp="$(mktemp -d)" || exit 1
cleanup() {
	[ -z "${group:-}" ] || kill -KILL -- "-$group" 2>/dev/null
	rm -rf "$tmp"
}
trap cleanup EXIT
marker=PLANTED-PRIVATE-LINE-5c1e

# The layout the driver's swap guard accepts, with a COPY of this checkout
# that already has a ct-print, so its build is the stand-in's no-op.
mkdir -p "$tmp/self/ci" "$tmp/bin" "$tmp/ws/codetracer" "$tmp/ws/codetracer-polkavm-recorder" "$tmp/ws/codetracer-trace-format"
cp -R "$ROOT/ci/downstream" "$ROOT/ci/lib" "$tmp/self/ci/"
cp "$DRIVER" "$tmp/self/ci/downstream/run-consumers.sh"
[ -f "$HELPER" ] || cp /dev/null "$tmp/self/ci/lib/build-quietly.sh"
: >"$tmp/self/ct-print"
chmod +x "$tmp/self/ct-print"
ln -s "$tmp/self" "$tmp/ws/codetracer-trace-format-nim"

# `nix develop <ref> --command CMD...` runs CMD; `nimble buildCtPrint` is a no-op.
cat >"$tmp/bin/nix" <<'SH'
#!/usr/bin/env bash
case "$*" in *buildCtPrint*) exit 0 ;; esac
if [ -n "${FAKE_LOG:-}" ]; then
	stat -c %a "$TFN_DOWNSTREAM_LOG_DIR/.withheld-notes" >"$FAKE_LOG.mode"
	cat "$FAKE_LOG"
	exit "${FAKE_RC:-0}"
fi
while [ "$#" -gt 0 ] && [ "$1" != --command ]; do shift; done
shift
exec "$@"
SH
# The polkavm consumer's command, `cargo test --locked`.
cat >"$tmp/bin/cargo" <<SH
#!/usr/bin/env bash
echo "src/private.rs:12:9: warning: unused variable: \\\`$marker\\\`"
echo "   12 |     let $marker = 1;" >&2
echo "::error file=src/private.rs,line=12::$marker"
echo "test result: ok. 2 passed; 0 failed; 0 ignored; $marker"
for f in "\${GITHUB_STEP_SUMMARY:-}" "\${GITHUB_OUTPUT:-}" "\${GITHUB_ENV:-}" "\${GITHUB_PATH:-}" "\${GITHUB_STATE:-}"; do
	[ -z "\$f" ] || echo "$marker" >>"\$f"
done
if [ "\${FAKE_MODE:-}" = hang ]; then
	: >"$tmp/started"
	sleep 30
fi
exit "\${FAKE_RC:-0}"
SH
chmod +x "$tmp/bin/nix" "$tmp/bin/cargo"

# The step's environment, as a workflow sets it. HOME is a stand-in too, so
# nothing is written to, or removed from, the real one.
home="$tmp/home"
kept_dir="$home/.local/state/codetracer-build-output/41-2-consumers"
fresh_step() {
	rm -rf "$tmp/runner-temp" "$tmp/logs" "$tmp/started" "$tmp/home" "$tmp/files"
	mkdir -p "$tmp/runner-temp" "$tmp/home" "$tmp/files"
	step_env=(env PATH="$tmp/bin:$PATH" HOME="$home" GITHUB_ACTIONS=true RUNNER_TEMP="$tmp/runner-temp"
		GITHUB_RUN_ID=41 GITHUB_RUN_ATTEMPT=2 GITHUB_JOB=consumers
		GITHUB_STEP_SUMMARY="$tmp/files/summary" GITHUB_OUTPUT="$tmp/files/output" GITHUB_ENV="$tmp/files/env"
		GITHUB_PATH="$tmp/files/path" GITHUB_STATE="$tmp/files/state" TFN_DOWNSTREAM_LOG_DIR="$tmp/logs")
}
# run_driver: one consumer run as a workflow step would; sets rc.
run_driver() { # [$1 = consumer]
	fresh_step
	rc=0
	"${step_env[@]}" bash "$tmp/self/ci/downstream/run-consumers.sh" --ct-dir "$tmp/ws/codetracer" \
		"${1:-codetracer-polkavm-recorder}" >"$tmp/stdout" 2>"$tmp/stderr" || rc=$?
}

# published: the marker is in nothing a job publishes.
published() {
	grep -rl "$marker" "$tmp/stdout" "$tmp/stderr" "$tmp/files" "$tmp/logs" 2>/dev/null
}
# kept: the marker is in one file, mode 600, in the run and job's folder,
# mode 700, and nothing is under RUNNER_TEMP.
kept() {
	local f
	f="$(grep -rl "$marker" "$kept_dir" 2>/dev/null)"
	[ -f "$f" ] && [ "$(stat -c %a "$kept_dir" "$f" | tr '\n' ' ')" = "700 600 " ] &&
		[ -z "$(ls -A "$tmp/runner-temp")" ]
}
private_env=(TFN_DOWNSTREAM_RESOLVED=success
	"TFN_DOWNSTREAM_PLANNED=codetracer-trace-format
codetracer-polkavm-recorder"
	"TFN_DOWNSTREAM_PRIVATE=codetracer-polkavm-recorder=0123456789abcdef0123456789abcdef01234567")
public_env=(TFN_DOWNSTREAM_RESOLVED=success
	"TFN_DOWNSTREAM_PLANNED=codetracer-trace-format
codetracer-polkavm-recorder"
	"TFN_DOWNSTREAM_PRIVATE=codetracer-native-recorder=0123456789abcdef0123456789abcdef01234567")

echo "== a private consumer that passes"
export "${private_env[@]}" FAKE_RC=0 FAKE_MODE=
run_driver
[ "$rc" -eq 0 ] && ok "exit 0" || fail "exit 0, got $rc" "$(cat "$tmp/stdout" "$tmp/stderr")"
leak="$(published)"
[ -z "$leak" ] && ok "the marker is in nothing published" || fail "the marker is in nothing published: $leak" "$(cat "$tmp/stdout")"
kept && ok "the marker is kept in a folder only this user can read" || fail "the marker is kept, folder 700, file 600" "$(ls -laR "$home/.local" "$tmp/runner-temp" 2>&1)"
grep -qE '^codetracer-polkavm-recorder: pass \(exit 0, [0-9]+ s\)$' "$tmp/stdout" && ok "one line: name, pass, exit status, duration" || fail "the helper's line" "$(cat "$tmp/stdout")"
grep -q 'CONSUMER codetracer-polkavm-recorder: PASS tests=2' "$tmp/stdout" && ok "counted from the kept output (tests=2)" || fail "counted (tests=2)" "$(cat "$tmp/stdout")"

echo "== a private consumer that fails"
export FAKE_RC=7
run_driver
[ "$rc" -eq 1 ] && ok "exit 1" || fail "exit 1, got $rc" "$(cat "$tmp/stdout" "$tmp/stderr")"
leak="$(published)"
[ -z "$leak" ] && ok "the marker is in nothing published" || fail "the marker is in nothing published: $leak" "$(cat "$tmp/stdout")"
kept && ok "the marker is kept in a folder only this user can read" || fail "the marker is kept, mode 700"
grep -qE '^codetracer-polkavm-recorder: fail \(exit 7, [0-9]+ s\)$' "$tmp/stdout" && ok "one line: name, fail, exit 7, duration" || fail "the helper's line" "$(cat "$tmp/stdout")"
grep -q 'CONSUMER codetracer-polkavm-recorder: FAIL (exit 7) tests=2' "$tmp/stdout" && ok "the CONSUMER line names exit 7" || fail "the CONSUMER line names exit 7" "$(cat "$tmp/stdout")"

echo "== a private consumer whose run is killed in the middle"
export FAKE_RC=0 FAKE_MODE=hang
fresh_step
"${step_env[@]}" setsid bash "$tmp/self/ci/downstream/run-consumers.sh" --ct-dir "$tmp/ws/codetracer" \
	codetracer-polkavm-recorder >"$tmp/stdout" 2>"$tmp/stderr" &
group=$!
for _ in $(seq 100); do [ -e "$tmp/started" ] && break; sleep 0.1; done
[ -e "$tmp/started" ] && ok "the consumer was running when it was killed" || fail "the consumer started"
kill -TERM -- "-$group" 2>/dev/null
rc=0
wait "$group" || rc=$?
group=
[ "$rc" -ne 0 ] && ok "a killed run does not exit 0 (exit $rc)" || fail "a killed run exits non-zero, got $rc"
leak="$(published)"
[ -z "$leak" ] && ok "the marker is in nothing published" || fail "the marker is in nothing published: $leak" "$(cat "$tmp/stdout")"
kept && ok "the marker is kept in a folder only this user can read" || fail "the marker is kept, mode 700"

echo "== a private consumer on a runner without a writable home"
export FAKE_MODE=
: >"$tmp/no-home"
home="$tmp/no-home"
for want in 0 7; do
	export FAKE_RC="$want"
	run_driver
	[ "$rc" -eq $((want != 0)) ] && grep -qE "^codetracer-polkavm-recorder: (pass|fail) \\(exit $want, [0-9]+ s\\)\$" "$tmp/stdout" &&
		ok "exit $want is reported" || fail "exit $want is reported, got $rc" "$(cat "$tmp/stdout" "$tmp/stderr")"
	leak="$(published)"
	[ -z "$leak" ] && ok "the marker is in nothing published" || fail "the marker is in nothing published: $leak" "$(cat "$tmp/stdout")"
	f="$(grep -rl "$marker" "$tmp/runner-temp")"
	[ -f "$f" ] && [ "$(stat -c %a "$(dirname "$f")")" = 700 ] && [ "$(dirname "$(dirname "$f")")" = "$tmp/runner-temp" ] &&
		ok "the marker is kept in a new folder under RUNNER_TEMP only this user can read" ||
		fail "the marker is kept under RUNNER_TEMP, mode 700" "$(ls -laR "$tmp/runner-temp")"
done
home="$tmp/home"

echo "== a consumer whose visibility is unknown is private"
export FAKE_MODE= FAKE_RC=0
unset TFN_DOWNSTREAM_RESOLVED TFN_DOWNSTREAM_PLANNED TFN_DOWNSTREAM_PRIVATE
run_driver
leak="$(published)"
[ "$rc" -eq 0 ] && [ -z "$leak" ] && kept && ok "no resolver answer: withheld, exit 0" || fail "no resolver answer: withheld, exit 0 (rc $rc): $leak" "$(cat "$tmp/stdout")"
export TFN_DOWNSTREAM_RESOLVED=success "TFN_DOWNSTREAM_PLANNED=codetracer-trace-format" "${public_env[2]}"
run_driver
leak="$(published)"
[ "$rc" -eq 0 ] && [ -z "$leak" ] && kept && ok "a repository the resolver did not plan: withheld" || fail "a repository the resolver did not plan: withheld (rc $rc): $leak" "$(cat "$tmp/stdout")"
export TFN_DOWNSTREAM_RESOLVED=failure "${public_env[1]}" "${public_env[2]}"
run_driver
leak="$(published)"
[ "$rc" -eq 0 ] && [ -z "$leak" ] && kept && ok "a resolver that did not succeed: withheld" || fail "a resolver that did not succeed: withheld: $leak" "$(cat "$tmp/stdout")"

rev=0123456789abcdef0123456789abcdef01234567
export "${public_env[@]}"
# The malformed ones follow a good line, so skipping them would not do.
for answer in "" "  " "other=$rev"$'\n'"metacraft-labs/codetracer-polkavm-recorder=$rev" "other=$rev"$'\n'"Codetracer-Polkavm-Recorder=$rev" \
	"other=$rev"$'\n'"codetracer-polkavm-recorder" "other=$rev codetracer-polkavm-recorder=$rev" $'codetracer-polkavm-recorder='"$rev"$'\r'; do
	export TFN_DOWNSTREAM_PRIVATE="$answer"
	run_driver
	leak="$(published)"
	[ "$rc" -eq 0 ] && [ -z "$leak" ] && kept && ok "withheld on the private answer $(printf %q "$answer")" ||
		fail "withheld on the private answer $(printf %q "$answer") (rc $rc): $leak" "$(cat "$tmp/stdout")"
done

echo "== every consumer's own count format, withheld; the native recorder with a public-looking answer"
for d in codetracer-native-recorder/tests codetracer-native-backend codetracer-visual-replay nim-stackable-hooks codetracer-ruby-recorder codetracer-python-recorder; do
	mkdir -p "$tmp/ws/$d"
done
echo "$marker" >"$tmp/ws/codetracer-native-recorder/tests/gate-expected-failures.tsv"
export FAKE_LOG="$tmp/fake-log"
while IFS='|' read -r consumer want lines; do
	export TFN_DOWNSTREAM_RESOLVED=success TFN_DOWNSTREAM_PRIVATE="other=$rev" TFN_DOWNSTREAM_PLANNED=
	[ "$consumer" != codetracer-native-recorder ] ||
		TFN_DOWNSTREAM_PLANNED="$(printf '%s\n' codetracer-native-recorder codetracer-native-backend codetracer-visual-replay codetracer-trace-format nim-stackable-hooks)"
	[ "$consumer" != codetracer-readers ] || TFN_DOWNSTREAM_RESOLVED=
	printf "$lines\n%s\n" "$marker" >"$FAKE_LOG"
	run_driver "$consumer"
	leak="$(published)"
	[ "$rc" -eq 0 ] && [ -z "$leak" ] && kept && ok "$consumer: withheld and kept" ||
		fail "$consumer: withheld and kept (rc $rc): $leak" "$(cat "$tmp/stdout" "$tmp/stderr")"
	grep -qE "CONSUMER $consumer: PASS tests=$want( |\$)" "$tmp/stdout" && [ "$(cat "$FAKE_LOG.mode")" = 700 ] && [ ! -e "$tmp/logs/.withheld-notes" ] &&
		ok "$consumer: tests=$want; the driver's notes were in a 0700 folder, now gone" ||
		fail "$consumer: tests=$want, notes 0700 and gone" "$(cat "$tmp/stdout" "$FAKE_LOG.mode"; ls -la "$tmp/logs")"
done <<'CASES'
codetracer-readers|5|NIM-LANE-COUNTS: lane=a case-ok=3 case-fail=0\nNIM-LANE-COUNTS: lane=b case-ok=2 case-fail=0
codetracer-native-recorder|4|planned 5    total 5    pass 4    xfail 1
codetracer-ruby-recorder|9|test result: ok. 2 passed; 0 failed\n7 runs, 9 assertions, 0 failures
codetracer-python-recorder|11|Summary [ 0.5s] 5 tests run: 5 passed, 0 skipped\n=== 6 passed, 1 skipped in 2s ===
codetracer-polkavm-recorder|5|test result: ok. 2 passed; 0 failed\ntest result: ok. 3 passed; 0 failed
CASES
unset FAKE_LOG

echo "== the prefetch of the private recorder's flake inputs"
mkdir -p "$tmp/ws/codetracer/ci"
cat >"$tmp/ws/codetracer/ci/prefetch-ci-flake-inputs.sh" <<SH
case "\$*" in *codetracer-native-recorder*) echo "$marker"; echo "$marker" >&2; exit "\$FAKE_RC" ;; esac
echo "public: \$*"
SH
awk '/^      - name: Fetch every flake input/ { s = 1; next } s && /^      - / { exit } s && r { sub(/^            /, ""); print } s && /^          run: \|/ { r = 1 }' \
	"$ROOT/.github/workflows/downstream-consumers.yml" >"$tmp/prefetch.sh"
for want in 0 7; do
	fresh_step
	rc=0
	(cd "$tmp/self" && "${step_env[@]}" FAKE_RC="$want" CT_DIR="$tmp/ws/codetracer" GITHUB_WORKSPACE="$tmp/self" bash "$tmp/prefetch.sh") >"$tmp/stdout" 2>"$tmp/stderr" || rc=$?
	leak="$(published)"
	[ "$rc" -eq "$want" ] && [ -z "$leak" ] && kept && grep -q '^public: .*codetracer-ruby-recorder:default' "$tmp/stdout" &&
		ok "exit $want: withheld and kept, the public ones in the open" ||
		fail "exit $want: withheld and kept (rc $rc): $leak" "$(cat "$tmp/stdout" "$tmp/stderr")"
done

echo "== a public consumer keeps its full log"
export "${public_env[@]}"
run_driver
[ "$rc" -eq 0 ] && ok "exit 0" || fail "exit 0, got $rc" "$(cat "$tmp/stdout" "$tmp/stderr")"
grep -q "$marker" "$tmp/stdout" && ok "its output is in the job log" || fail "its output is in the job log" "$(cat "$tmp/stdout")"
grep -q "$marker" "$tmp/logs/public/codetracer-polkavm-recorder.log" 2>/dev/null && ok "its log is in the upload folder" || fail "its log is in the upload folder" "$(ls -laR "$tmp/logs" 2>&1)"
[ "$(find "$tmp/logs/public" -type f 2>/dev/null | sed 's#.*/##' | sort | tr '\n' ' ')" = "codetracer-polkavm-recorder.log ct-print.log summary.txt " ] &&
	ok "the upload folder holds exactly the consumer's log, ct-print's and the summary" ||
	fail "the upload folder's files" "$(find "$tmp/logs" 2>&1)"

echo "== the workflow publishes the public/ folder and nothing above it"
workflow="$(grep -vE '^[[:space:]]*#' "$ROOT/.github/workflows/downstream-consumers.yml")"
uploads="$(grep -cE 'uses:.*(upload|cache|pages)' <<<"$workflow")"
[ "$uploads" -eq 1 ] && grep -qE 'uses: actions/upload-artifact@' <<<"$workflow" &&
	ok "one upload, no cache" || fail "one upload, no cache" "$(grep -nE 'uses:' <<<"$workflow")"
paths="$(sed -nE 's/^[[:space:]]*path:[[:space:]]*//p' <<<"$workflow")"
[ "$paths" = '${{ github.workspace }}/build/downstream-logs/public/' ] &&
	ok "the upload is the public/ folder alone" || fail "the upload is the public/ folder alone" "$paths"
! grep -niE "runner[^a-z]+temp|codetracer-build-output|local/state|downstream-logs/?(private|[^p/]|\$)|baseline" <<<"$workflow" &&
	ok "no step names RUNNER_TEMP or the kept output" || fail "no step names RUNNER_TEMP or the kept output"
# The binary caches are read only: no step names a cache to upload to, or a
# token for one.
attic="$(grep -i attic <<<"$workflow" | grep -vE '^ +(substituters: \$\{\{ vars\.ATTIC_SUBSTITUTER|trusted-public-keys: \$\{\{ vars\.ATTIC_TRUSTED_PUBLIC_KEY) \}\}$')"
[ -z "$attic" ] && ok "no step names a cache to upload to or its token" || fail "no step names a cache to upload to or its token" "$attic"
# Our own actions follow @dev or come from a checkout; any other one is named by
# its full commit, with the version in a comment.
loose="$(grep -E '(^|[[:space:]"{,-])uses"?:' <<<"$workflow" |
	grep -vE '^ +(- )?uses: (\./[^ ]+|metacraft-labs/[^ @]+@dev|[^ @]+@[0-9a-f]{40} # v[0-9]+(\.[0-9]+)+)$')"
[ -z "$loose" ] && ok "every outside action is pinned by commit" || fail "every outside action is pinned by commit" "$loose"
# A new step has to be read for what it prints before it is added here.
names="$(sed -nE 's/^      - (name: )?//; t p; d; :p; s/^(uses: [^@]*)@.*/\1/; p' <<<"$workflow")"
[ "$names" = "$(
	cat <<'NAMES'
uses: actions/checkout
Read the codetracer pin
Refuse a revision that is on none of codetracer's branches
Plan the workspace layout
Mint installation token for cross-repo sibling access
Checkout the commit under test (the workspace root)
Clone codetracer at the pinned revision
Refuse a codetracer revision that lacks what this lane runs
Resolve every sibling from codetracer's locks and homes
Setup dev env + clone the private siblings
Stage codetracer's provisioning action at the revision under test
Realise codetracer's ci dev shell
Mint the token for the sibling clones and the fetches after them
Clone the public siblings from codetracer's locks
Confirm the commit under test is still the sibling
Fetch every flake input later steps evaluate, while the token is valid
Fetch the native backend's Cargo dependencies, while the token is valid
Allow direnv in the freshly cloned siblings
Install repro for the native recorder's cross-repo rows
codetracer-readers
codetracer-native-recorder
codetracer-ruby-recorder
codetracer-python-recorder
codetracer-polkavm-recorder
Upload the consumer logs
NAMES
)" ] && [ "$(sed -n '/^jobs:/,$p' <<<"$workflow" | sed -nE 's/^  ([^ ].*):.*/\1/p' | tr '\n' ' ')" = "resolve consumers " ] &&
	[ "$(grep -cE '^[[:space:]]*(- )?(run|uses):' <<<"$workflow")" -eq $(($(wc -l <<<"$names") + 3)) ] &&
	ok "the jobs and steps are the known ones" || fail "the steps are the known ones" "$names"

echo "== the App key: one job, no pull request, tokens for named repositories"
# job_text NAME, step_text TEXT NAME: the workflow's lines of one job or step.
job_text() { awk -v j="  $1:" '/^jobs:/ { i = 1; next } i && /^  [^ ]/ { p = ($0 == j) } i && p { print }' <<<"$workflow"; }
step_text() { awk -v n="      - name: $2" '/^      - / { p = ($0 == n) } p { print }' <<<"$1"; }
consumers="$(job_text consumers)"
secrets_all="$(grep -ciE 'secrets|private-key|app-id' <<<"$workflow")"
[ "$secrets_all" -gt 0 ] && [ "$secrets_all" -eq "$(grep -ciE 'secrets|private-key|app-id' <<<"$consumers")" ] &&
	ok "no job but consumers names a secret" || fail "no job but consumers names a secret" "$(grep -niE 'secrets|private-key|app-id' <<<"$workflow")"
want="    if: github.ref == 'refs/heads/agents' && (github.event_name == 'push' || github.event_name == 'workflow_dispatch')"
[ "$(grep -E '^    if:' <<<"$consumers")" = "$want" ] && ! grep -qE '^ *(pull_request_target|workflow_run|workflow_call|issue_comment|merge_group):' <<<"$workflow" &&
	ok "consumers runs on a push to agents or by hand from agents, and on nothing else" || fail "consumers runs on a push to agents or by hand from agents, and on nothing else" "$(grep -E '^    if:' <<<"$consumers")"
# The two token steps ask for the same. The step that fetches the flake inputs
# is the only other one that gets the key, for the one private input.
[ "$(sed -n '/^on:/,/^  pull_request:/p' <<<"$workflow")" = "$(printf 'on:\n  push:\n    branches: [agents]\n  pull_request:')" ] &&
	[ "$(grep -A1 -E '^ *permissions:' <<<"$workflow")" = "$(printf 'permissions:\n  contents: read')" ] &&
	ok "a push trigger for agents alone; the workflow's own token reads contents" || fail "a push trigger for agents alone; the workflow's own token reads contents"
stray="$(grep -E '(ci|clone)_token' <<<"$workflow" | grep -vE '^ +(id: (ci|clone)_token|gh-token: \$\{\{ steps\.(ci|clone)_token\.outputs\.token \}\})$')"
[ -z "$stray" ] && ok "a token is handed over as gh-token and nowhere else" || fail "a token is handed over as gh-token and nowhere else" "$stray"
wanted_mint="$(
	cat <<'MINT'
        uses: actions/create-github-app-token@
        with:
          app-id: ${{ secrets.CI_TOKEN_PROVIDER_APP_ID || vars.CI_TOKEN_PROVIDER_APP_ID }}
          private-key: ${{ secrets.CI_TOKEN_PROVIDER_PRIVATE_KEY }}
          owner: metacraft-labs
          repositories: |
            codetracer-native-backend
            codetracer-native-recorder
            codetracer-rr
            codetracer-visual-replay
            isonim-zgui
            lldb-sys.rs
          permission-contents: read
MINT
)"
bad=""
for name in "Mint installation token for cross-repo sibling access" "Mint the token for the sibling clones and the fetches after them"; do
	got="$(step_text "$consumers" "$name" | sed -E '1d; /^        id: (ci|clone)_token$/d; /^$/d; s/(token@).*/\1/')"
	[ "$got" = "$wanted_mint" ] || bad+="$name:"$'\n'"$got"$'\n'
done
got="$(step_text "$consumers" "Fetch every flake input later steps evaluate, while the token is valid" | sed -n '/^        uses:/,/^          run:/p')"
wanted_fetch="$(
	cat <<'FETCH'
        uses: metacraft-labs/metacraft-github-actions/refresh-build-auth@dev
        with:
          app-id: ${{ secrets.CI_TOKEN_PROVIDER_APP_ID || vars.CI_TOKEN_PROVIDER_APP_ID }}
          private-key: ${{ secrets.CI_TOKEN_PROVIDER_PRIVATE_KEY }}
          repositories: |
            codetracer-rr
          run: |
FETCH
)"
[ "$got" = "$wanted_fetch" ] || bad+="the flake inputs:"$'\n'"$got"$'\n'
[ -z "$bad" ] && [ "$secrets_all" -eq 6 ] && [ "$(grep -c 'create-github-app-token@' <<<"$workflow")" -eq 2 ] &&
	ok "the key goes to two token steps and the flake inputs alone, each for the named repositories, contents: read" ||
	fail "the key goes to two token steps and the flake inputs alone, each for the named repositories, contents: read" "$bad$(grep -niE 'secrets|private-key|app-id' <<<"$workflow")"
missing=""
for n in $(sed -nE 's/^ALWAYS_PRIVATE=\((.*)\)$/\1/p' "$ROOT/ci/downstream/run-consumers.sh"); do
	grep -qx " *$n" <<<"$wanted_mint" || missing+=" $n"
done
[ -z "$missing" ] && grep -q '^ALWAYS_PRIVATE=(..*)$' "$ROOT/ci/downstream/run-consumers.sh" &&
	ok "every repository the driver holds to be private is named" || fail "every repository the driver holds to be private is named" "$missing"
clone="$(step_text "$consumers" "Clone the public siblings from codetracer's locks")"
order="$(sed -nE 's/^      - (name: )?//p' <<<"$consumers" | grep -B2 -x "Clone the public siblings from codetracer's locks" | tr '\n' '|')"
grep -qxF '          gh-token: ${{ steps.clone_token.outputs.token }}' <<<"$clone" &&
	grep -qxF '        id: clone_token' <<<"$(step_text "$consumers" "Mint the token for the sibling clones and the fetches after them")" &&
	grep -qF "if ! grep -q '^  gh-token:'" <<<"$consumers" &&
	[ "$order" = "Realise codetracer's ci dev shell|Mint the token for the sibling clones and the fetches after them|Clone the public siblings from codetracer's locks|" ] &&
	ok "the provisioning action gets the token minted right before it, after the dev shell" ||
	fail "the provisioning action gets the token minted right before it, after the dev shell" "$clone"

echo "== the fetch of the native backend's Cargo dependencies"
fetch_step="$(step_text "$consumers" "Fetch the native backend's Cargo dependencies, while the token is valid")"
sed -n '/^          run: |$/,$p' <<<"$fetch_step" | sed '1d; s/^            //' | sed 's#\${{ steps.plan.outputs.ct-dir }}#'"$tmp/ws/codetracer"'#' >"$tmp/fetch.sh"
cat >"$tmp/bin/cargo" <<SH
#!/usr/bin/env bash
[ "\$*" = fetch ] || exit 9
echo changed >>Cargo.lock
echo "$marker"
echo "$marker" >&2
exit "\$FAKE_RC"
SH
for want in 0 7; do
	fresh_step
	echo locked >"$tmp/ws/codetracer-native-backend/Cargo.lock"
	rc=0
	(cd "$tmp/self" && "${step_env[@]}" FAKE_RC="$want" bash -eo pipefail "$tmp/fetch.sh") >"$tmp/stdout" 2>"$tmp/stderr" || rc=$?
	leak="$(published)"
	[ "$rc" -eq "$want" ] && [ -z "$leak" ] && kept && [ "$(cat "$tmp/ws/codetracer-native-backend/Cargo.lock")" = locked ] &&
		grep -qxF '          gh-token: ${{ steps.clone_token.outputs.token }}' <<<"$fetch_step" &&
		ok "exit $want: withheld and kept, with the second token, the lock as it was" ||
		fail "exit $want: withheld and kept, with the second token, the lock as it was (rc $rc): $leak" "$(cat "$tmp/stdout" "$tmp/stderr")"
done
steps="$(grep -cE 'run: bash ci/downstream/run-consumers\.sh ' <<<"$workflow")"
answers="$(grep -cF -e 'TFN_DOWNSTREAM_RESOLVED: ${{ steps.resolve.outcome }}' \
	-e 'TFN_DOWNSTREAM_PLANNED: ${{ steps.plan.outputs.siblings }}' \
	-e 'TFN_DOWNSTREAM_PRIVATE: ${{ steps.resolve.outputs.private }}' <<<"$workflow")"
[ "$steps" -gt 0 ] && [ "$answers" -eq $((3 * steps)) ] &&
	ok "each of the $steps consumer steps gets the resolver's answer" || fail "$steps consumer steps, $answers of the resolver's answers"

echo
total=$((pass + failn))
if [ "$total" -ne "$EXPECTED_ASSERTIONS" ]; then
	echo "test_downstream_private_output: made $total assertions, expected $EXPECTED_ASSERTIONS -- a case was added, removed or cut short"
	exit 1
fi
if [ "$failn" -ne 0 ]; then
	echo "test_downstream_private_output: $failn of $total assertions FAILED"
	exit 1
fi
echo "test_downstream_private_output: all $total assertions passed"
