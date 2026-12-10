#!/usr/bin/env bash
# run-consumers.sh -- run this repository's consumers against THIS checkout.
#
# WHY THIS EXISTS
#   codetracer and most recorders build against codetracer-trace-format-nim,
#   either as a sibling checkout or as a pinned flake input. Without this lane
#   a breaking change here is first seen when a consumer's own CI next runs and
#   moves its pin (codetracer-specs Testing/Cross-Repo-CI-Integration.md,
#   "Downstream Breakage Responsibility" and "trace-format-nim downstream
#   lane"). This script runs each consumer's own trace-reading or
#   trace-writing tests, in the consumer's own dev shell, with this checkout
#   as the `codetracer-trace-format-nim` they read.
#
# LAYOUT
#   Every consumer is a sibling of codetracer, and this checkout must be the
#   `codetracer-trace-format-nim` beside them:
#
#     <parent>/
#       codetracer/                    <-- --ct-dir, at the pinned revision
#       codetracer-trace-format-nim/   <-- THIS checkout (the swap guard below)
#       codetracer-trace-format/       <-- the Rust adapter crate the Rust
#                                          recorders path-depend on
#       codetracer-native-recorder/    <-- and every other consumer and the
#       codetracer-native-backend/         siblings it needs (codetracer-visual-replay,
#       codetracer-visual-replay/          nim-stackable-hooks), at the revision
#       ...                                codetracer's locks pin
#
#   .github/workflows/downstream.yml builds exactly this layout in CI.
#
# THE CONSUMERS, AND WHY EACH RUNS WHAT IT RUNS
#   codetracer-readers
#     codetracer's Nim reader suites. codetracer's config.nims puts
#     <parent>/codetracer-trace-format-nim/src on the Nim path, so a suite
#     that reaches the reader, the writer or the CTFS container compiles THIS
#     checkout. ci/downstream/ct-reader-suites.sh compiles every file of the
#     lanes where those suites live and runs the ones that compile this
#     library (it says why it selects by what a file compiles):
#       ct-trace-units        src/ct/trace (ctfs_sources: the reader `ct` opens
#                             recordings with)
#       ct-test-incremental   src/ct_test/incremental (the CTFS trace, seekable
#                             reader and namespace store; one suite compares
#                             against ct-print)
#       mcr-enrichment-units  src/ct/online_sharing (MCR enrichment reads the
#                             container's members)
#       ct-cli-units          src/ct outside trace/ (`ct print`, the streamed
#                             event assembler over this reader)
#     all through codetracer's own lane runner (ci/lib/run-nim-test-lane.sh),
#     which fails a file that ran zero cases.
#   codetracer-native-recorder
#     the Nim recorder imports the writer directly
#     (ct_recorder/nim.cfg: --path:../../codetracer-trace-format-nim/src).
#     Its ct_recorder and ct_trace_store packages are the trace writer and the
#     CTFS store, run through its own exhaustive runner
#     (scripts/run-all-nim-tests.sh), after `just build-ct-mcr`, which that
#     runner requires (it refuses to start without the licensing library and
#     the ct-mcr binary one ct_recorder suite executes) and which links this
#     writer into the recorder binary too.
#   codetracer-ruby-recorder / codetracer-python-recorder /
#   codetracer-polkavm-recorder
#     Rust recorders: they link codetracer-trace-format's
#     codetracer_trace_writer_nim crate, whose build.rs compiles THIS
#     repository's writer (CODETRACER_TRACE_FORMAT_NIM_DIR, set explicitly
#     below; the PREBUILT override is unset so a store-built writer cannot be
#     linked instead). Each runs its Rust tests and its suite that records
#     programs and decodes the traces with ct-print, which is built from THIS
#     checkout and put first (CT_PRINT, PATH).
#
# USAGE
#   ci/downstream/run-consumers.sh --ct-dir DIR CONSUMER... | all
#   ci/downstream/run-consumers.sh --list
#
# Prints one `CONSUMER <name>: PASS|FAIL ... passed=N failed=N skipped=N` line
# per consumer, a `CONSUMERS: N ran, N passed, N failed` line, and, as its last
# line, the counter line CI logs are audited for, over every test the
# consumers ran:
#
#   TEST-COUNTS: executed=N passed=N failed=N skipped=N
#
# `executed` is passed + failed; a skipped test is counted in `skipped` only.
# The line is printed on failure as well as on success. A usage error and a
# dry run print none, because they ran no check. Exits
#   0  every named consumer passed and ran at least one test;
#   1  a consumer failed, or ran zero tests, or ct-print could not be built;
#   2  usage error: unknown consumer, missing sibling, or a layout in which
#      <parent>/codetracer-trace-format-nim is not this checkout.
# Nothing is ever skipped: a consumer that cannot run is an error, by name.
#
# HOW TESTS ARE COUNTED
#   From the summaries each consumer's runners print into its log (tally_*
#   below): cargo test's `test result:` lines (an ignored test is skipped),
#   nextest's `Summary` (exec failed and timed out are failed), pytest's
#   session summary (xpassed is passed, error is failed, xfailed is skipped),
#   minitest's `N runs, ...` line, codetracer's `NIM-LANE-COUNTS:` lines, and
#   the native recorder runner's `planned ... total ... pass ...` summary (a
#   row that is neither pass, fail nor timeout, such as a ledgered expected
#   failure, is skipped, and so is a pass that printed a SKIP sentinel). Then,
#   per consumer, so that the line never reads failed=0 for a red lane:
#     * a consumer that exited non-zero with no failed test in its log (it did
#       not build, crashed, or stopped before a runner's summary) is one
#       failed check;
#     * a consumer that exited 0 but ran no test is one failed check;
#     * a failed test in the log of a consumer that exited 0 is one its own
#       ledger excused (codetracer's Nim lanes pass a file whose [FAILED]
#       cases its known-failure ledger names), so the lane did not hold it:
#       it is counted as skipped, not failed.
#   A ct-print that does not build stops the run before any consumer: that
#   build is the one check executed, and it failed.
#
# Environment:
#   TFN_DOWNSTREAM_LOG_DIR   where the per-consumer logs go
#                            (default: <this checkout>/build/downstream-logs)
#   TFN_DOWNSTREAM_DRY_RUN=1 check the layout and print the plan, run nothing
#                            (tests/test_downstream_lane.sh uses it)
set -uo pipefail

SELF="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd -P)"

CONSUMERS=(
	codetracer-readers
	codetracer-native-recorder
	codetracer-ruby-recorder
	codetracer-python-recorder
	codetracer-polkavm-recorder
)

# codetracer's lanes (ci/lib/test-lane-files.sh) holding its reader suites.
CT_LANES=(ct-trace-units ct-test-incremental mcr-enrichment-units ct-cli-units)

# The siblings each consumer reads beside codetracer, besides this checkout.
consumer_needs() {
	case "$1" in
	codetracer-readers) echo "codetracer" ;;
	codetracer-native-recorder) echo "codetracer-native-recorder codetracer-native-backend codetracer-visual-replay codetracer-trace-format nim-stackable-hooks" ;;
	codetracer-ruby-recorder) echo "codetracer-ruby-recorder codetracer-trace-format" ;;
	codetracer-python-recorder) echo "codetracer-python-recorder codetracer-trace-format" ;;
	codetracer-polkavm-recorder) echo "codetracer-polkavm-recorder codetracer-trace-format" ;;
	*) return 1 ;;
	esac
}

usage() {
	echo "usage: $0 --ct-dir DIR CONSUMER...|all    (consumers: ${CONSUMERS[*]})" >&2
	echo "       $0 --list" >&2
	exit 2
}
die() {
	echo "run-consumers: $*" >&2
	exit 2
}

ct_dir="" wanted=()
while [ "$#" -gt 0 ]; do
	case "$1" in
	--ct-dir)
		[ "$#" -ge 2 ] || usage
		ct_dir="$2"
		shift 2
		;;
	--list)
		printf '%s\n' "${CONSUMERS[@]}"
		exit 0
		;;
	-h | --help) usage ;;
	all)
		wanted+=("${CONSUMERS[@]}")
		shift
		;;
	-*) die "unknown option '$1'" ;;
	*)
		wanted+=("$1")
		shift
		;;
	esac
done
[ -n "$ct_dir" ] || usage
[ "${#wanted[@]}" -gt 0 ] || usage

for c in "${wanted[@]}"; do
	consumer_needs "$c" >/dev/null || die "unknown consumer '$c' (known: ${CONSUMERS[*]})"
done

[ -d "$ct_dir" ] || die "--ct-dir '$ct_dir' is not a directory"
ct_dir="$(cd "$ct_dir" && pwd -P)"
parent="$(dirname "$ct_dir")"

# THE SWAP GUARD. Every consumer finds the library at
# <parent>/codetracer-trace-format-nim. If that is anything but this checkout,
# the run would test some other revision and report it as this one.
sibling="$parent/codetracer-trace-format-nim"
[ -e "$sibling" ] || die "$sibling does not exist; this checkout must sit there, beside codetracer"
if [ "$(cd "$sibling" && pwd -P)" != "$SELF" ]; then
	die "$sibling is not this checkout ($SELF); the consumers would read another codetracer-trace-format-nim"
fi

missing=()
for c in "${wanted[@]}"; do
	for n in $(consumer_needs "$c"); do
		[ -d "$parent/$n" ] || missing+=("$n (for $c)")
	done
done
[ "${#missing[@]}" -eq 0 ] || die "missing sibling(s) beside codetracer: ${missing[*]}"

log_dir="${TFN_DOWNSTREAM_LOG_DIR:-$SELF/build/downstream-logs}"
mkdir -p "$log_dir"

echo "codetracer-trace-format-nim under test: $SELF @ $(git -C "$SELF" rev-parse HEAD 2>/dev/null || echo unknown)"
for c in "${wanted[@]}"; do
	for n in $(consumer_needs "$c"); do
		echo "  $c reads $n @ $(git -C "$parent/$n" rev-parse HEAD 2>/dev/null || echo unknown)"
	done
done
if [ "${TFN_DOWNSTREAM_DRY_RUN:-0}" = 1 ]; then
	echo "run-consumers: dry run, nothing executed"
	exit 0
fi

# The environment every consumer runs under, applied INSIDE its dev shell so
# the shell cannot replace it: this checkout's writer for the Rust adapter
# crate, no prebuilt writer, and this checkout's ct-print first.
consumer_env=(
	env -u CODETRACER_TRACE_WRITER_NIM_PREBUILT
	"CODETRACER_TRACE_FORMAT_NIM_DIR=$SELF"
	"CODETRACER_TRACE_FORMAT_NIM_SRC=$SELF/src"
	"CT_PRINT=$SELF/ct-print"
	"TFN_SELF=$SELF"
)

# nix develop <flake> --command <consumer_env> bash -c SCRIPT, with PATH
# prefixed by this checkout inside the shell.
in_shell() { # $1 = directory to cd into, $2 = flake ref (relative to $1), $3 = script
	(cd "$1" && nix develop "$2" --command "${consumer_env[@]}" bash -c "export PATH=\"\$TFN_SELF:\$PATH\"; set -euo pipefail; $3")
}

# ct-print, built once from THIS checkout in its own dev shell, with the
# flags its own nimble task owns.
build_ct_print() {
	echo "== building ct-print from $SELF"
	(cd "$SELF" && nix develop . --command nimble buildCtPrint -y) || return 1
	[ -x "$SELF/ct-print" ] || {
		echo "run-consumers: nimble buildCtPrint left no $SELF/ct-print" >&2
		return 1
	}
}

# Count what a log shows was run, per framework. Each consumer names the
# runners whose summaries it prints (tally_consumer); every tally_* prints
# `<passed> <failed> <skipped>` over those summaries, `0 0 0` when there are
# none. Terminal colours are dropped first, so a runner told to colour its
# output through a pipe is still read.
ESC=$'\033'
plain() { sed "s/${ESC}\[[0-9;]*[A-Za-z]//g" "$1"; }
# num(line, word): the N of the first `N <word>` in line; kv(line, key): the N
# of ` <key>=N`.
TALLY_AWK='
function num(l, w) { return match(l, "[0-9]+ " w) ? substr(l, RSTART) + 0 : 0 }
function kv(l, k) { return match(l, "[ :]" k "=[0-9]+") ? substr(l, RSTART + length(k) + 2) + 0 : 0 }
'
tally_cargo() { # libtest, once per test binary: `test result: ok. N passed; N failed; N ignored; ...`
	plain "$1" | awk "$TALLY_AWK"'
		/test result: [A-Za-z]+\. [0-9]+ passed/ {
			sub(/.*test result: /, "")
			p += num($0, "passed"); f += num($0, "failed"); s += num($0, "ignored")
		}
		END { print p + 0, f + 0, s + 0 }'
}
tally_nextest() { # `Summary [ T] N tests run: N passed (...), N failed, N exec failed, N timed out, N skipped`
	plain "$1" | awk "$TALLY_AWK"'
		/Summary \[[^]]*\] +[0-9]+(\/[0-9]+)? tests? run: / {
			sub(/.* tests? run: /, "")
			p += num($0, "passed"); s += num($0, "skipped")
			f += num($0, "failed") + num($0, "exec failed") + num($0, "timed out")
		}
		END { print p + 0, f + 0, s + 0 }'
}
tally_pytest() { # the session summary, the last such line: `== N failed, N passed, N skipped, N xfailed, N xpassed, N errors in Ts ==`
	plain "$1" | awk "$TALLY_AWK"'
		/^=* *[0-9]+ [a-z]+(, [0-9]+ [a-z]+)* in [0-9.]+s( \([0-9:]+\))? *=*$/ { last = $0 }
		END {
			print num(last, "passed") + num(last, "xpassed"), num(last, "failed") + num(last, "errors?"),
				num(last, "skipped") + num(last, "xfailed")
		}'
}
tally_minitest() { # `N runs, N assertions, N failures, N errors, N skips`, once per run
	plain "$1" | awk "$TALLY_AWK"'
		/^[0-9]+ runs, [0-9]+ assertions, [0-9]+ failures, [0-9]+ errors, [0-9]+ skips/ {
			bad = num($0, "failures") + num($0, "errors"); sk = num($0, "skips"); ok = num($0, "runs") - bad - sk
			p += (ok > 0 ? ok : 0); f += bad; s += sk
		}
		END { print p + 0, f + 0, s + 0 }'
}
# codetracer's run-nim-test-lane.sh, once per call: `NIM-LANE-COUNTS: lane=L
# files=N files-failed=N case-ok=N case-failed=N case-skipped=N
# files-platform-skipped=N`. A file that failed may print no [FAILED] case (it
# crashed, or did not compile), so a call counts at least one failure per
# failed file; a file skipped for its platform is skipped.
tally_ct_lanes() {
	plain "$1" | awk "$TALLY_AWK"'
		/^NIM-LANE-COUNTS:/ {
			cf = kv($0, "case-failed"); ff = kv($0, "files-failed")
			p += kv($0, "case-ok"); f += (cf > ff ? cf : ff)
			s += kv($0, "case-skipped") + kv($0, "files-platform-skipped")
		}
		END { print p + 0, f + 0, s + 0 }'
}
# The native recorder's scripts/run-all-nim-tests.sh: one row per planned
# step, summed as `planned N  total N  pass N  fail N  timeout N ...`. A row
# counted in `total` but in none of pass, fail and timeout (a ledgered
# expected failure) is skipped, and so is a pass the runner lists under
# `--- passed, but printed a SKIP sentinel (N of M) ---`.
tally_native() {
	plain "$1" | awk "$TALLY_AWK"'
		/^planned +[0-9]+ +total +[0-9]+ +pass +[0-9]+/ {
			for (i = 1; i < NF; i++) if ($(i + 1) ~ /^[0-9]+$/) v[$i] += $(i + 1)
		}
		/^--- passed, but printed a SKIP sentinel \([0-9]+ of [0-9]+\) ---/ { sentinel += num($0, "of") }
		END {
			other = v["total"] - v["pass"] - v["fail"] - v["timeout"]
			if (other < 0) other = 0
			if (sentinel > v["pass"]) sentinel = v["pass"]
			print v["pass"] - sentinel, v["fail"] + v["timeout"], other + sentinel
		}'
}
sum_tallies() { printf '%s\n' "$@" | awk '{p += $1; f += $2; s += $3} END {print p + 0, f + 0, s + 0}'; }

run_consumer() { # $1 = consumer, $2 = log file; returns the consumer's status
	local c="$1"
	case "$c" in
	codetracer-readers)
		# One nimcache for the compile and the runs, so the selection reads
		# what the compile wrote; every lane runs even when an earlier one
		# fails, and the consumer fails if any did.
		in_shell "$ct_dir" '.?submodules=1#ci' "export CT_NIM_CACHE_ROOT='$log_dir/ct-nimcache'; bash '$SELF/ci/downstream/ct-reader-suites.sh' ${CT_LANES[*]}"
		;;
	codetracer-native-recorder)
		# The recorder's own expected-failure ledger plus this lane's rows for
		# tests that are red at the pinned recorder for a reason in the
		# recorder (ci/downstream/native-recorder-expected-failures.tsv); each
		# row stays held to its failure signature.
		local baseline="$log_dir/native-recorder-baseline.tsv"
		cat "$parent/$c/tests/gate-expected-failures.tsv" "$SELF/ci/downstream/native-recorder-expected-failures.tsv" >"$baseline" || return 2
		in_shell "$parent/$c" . "just build-ct-mcr; scripts/run-all-nim-tests.sh --baseline '$baseline' ct_recorder ct_trace_store"
		;;
	codetracer-ruby-recorder)
		in_shell "$parent/$c" . "just build-extension; just cargo-test; ruby -Itest -e 'Dir[\"test/test_*.rb\"].each { |f| require File.expand_path(f) }'"
		;;
	codetracer-python-recorder)
		in_shell "$parent/$c" . "just dev; just cargo-test; uv run --group dev --group test --group web pytest codetracer-python-recorder/tests/python"
		;;
	codetracer-polkavm-recorder)
		in_shell "$parent/$c" . "cargo test --locked"
		;;
	esac
}

tally_consumer() { # $1 = consumer, $2 = log file: `<passed> <failed> <skipped>` over its runners
	case "$1" in
	codetracer-readers) tally_ct_lanes "$2" ;;
	codetracer-native-recorder) tally_native "$2" ;;
	codetracer-ruby-recorder) sum_tallies "$(tally_cargo "$2")" "$(tally_minitest "$2")" ;;
	codetracer-python-recorder) sum_tallies "$(tally_nextest "$2")" "$(tally_pytest "$2")" ;;
	codetracer-polkavm-recorder) tally_cargo "$2" ;;
	esac
}

if ! build_ct_print >"$log_dir/ct-print.log" 2>&1; then
	cat "$log_dir/ct-print.log"
	echo "CONSUMER ct-print: FAIL (could not build ct-print from this checkout; see above)"
	echo "CONSUMERS: none of ${#wanted[@]} ran (ct-print could not be built)"
	echo "TEST-COUNTS: executed=1 passed=0 failed=1 skipped=0"
	exit 1
fi

consumers_passed=0 consumers_failed=0 passed=0 failed=0 skipped=0 results=()
for c in "${wanted[@]}"; do
	log="$log_dir/$c.log"
	echo "== $c (log: $log)"
	run_consumer "$c" "$log" 2>&1 | tee "$log"
	status="${PIPESTATUS[0]}"
	read -r p f s < <(tally_consumer "$c" "$log")
	p="${p:-0}" f="${f:-0}" s="${s:-0}" note=""
	if [ "$status" -eq 0 ] && [ "$f" -gt 0 ]; then
		note=" ($f failed test$([ "$f" -eq 1 ] || echo s) its own ledger excused, counted as skipped)"
		s=$((s + f)) f=0
	fi
	if [ "$status" -eq 0 ] && [ "$p" -gt 0 ]; then
		verdict="PASS"
	elif [ "$status" -eq 0 ]; then
		verdict="FAIL (exit 0, but no test ran: counted as one failed check)"
		f=1
	elif [ "$f" -eq 0 ]; then
		verdict="FAIL (exit $status, but no failed test in its log: counted as one failed check)"
		f=1
	else
		verdict="FAIL (exit $status)"
	fi
	if [ "$verdict" = PASS ]; then
		consumers_passed=$((consumers_passed + 1))
	else
		consumers_failed=$((consumers_failed + 1))
	fi
	passed=$((passed + p)) failed=$((failed + f)) skipped=$((skipped + s))
	results+=("CONSUMER $c: $verdict passed=$p failed=$f skipped=$s$note")
done

printf '%s\n' "${results[@]}"
echo "CONSUMERS: ${#wanted[@]} ran, $consumers_passed passed, $consumers_failed failed"
echo "TEST-COUNTS: executed=$((passed + failed)) passed=$passed failed=$failed skipped=$skipped"
[ "$failed" -eq 0 ]
