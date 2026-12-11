#!/usr/bin/env bash
# This flake must stay readable by the oldest Nix that evaluates it as a
# consumer's input, and its lock must not bring back spectrum-os.org.
#
# Consumers reach this flake with an older Nix than the fleet's. Reprobuild's
# develop mode substitutes this checkout for the consumer's
# `codetracer-trace-format-nim` input (codetracer's dev shell does), and the
# Nix it provisions for that is its stdlib's `package nix`: nixpkgs
# `nixVersions.nix_2_28` (2.28.5). Because the input is substituted, that Nix
# locks this flake's inputs again instead of reusing the consumer's lock.
#
# It happened: the override
# `codetracer-toolchains.inputs.nixos-modules.inputs.microvm.inputs.spectrum.follows = ""`
# reads under Nix 2.34 and fails under 2.28.5 with "cannot find flake
# 'flake:nixos-modules' in the flake registries", so every nested `repro exec`
# inside codetracer's dev shell failed. Reprobuild made the same mistake
# first and removed it in its commit 630863ad0a.
#
# Checks:
#   1. Nix 2.28.5 reads the committed lock without updating it.
#   2. Nix 2.28.5 locks a consumer that takes this checkout as an input: the
#      path that failed.
#   3. No node of flake.lock is spectrum or comes from spectrum-os.org, which
#      stopped answering on 2026-11-19 and breaks `nix flake archive`.
#
# Each check is one case of the closing `TEST-COUNTS:` line, which CI logs are
# audited for. Failing to provision the floor Nix runs no case.
#
# The floor is reprobuild's stdlib selector (CanonicalNixpkgsRev in
# libs/repro_dsl_stdlib/src/repro_dsl_stdlib/nixpkgs_pin.nim and the
# `nixPackage` in packages/nix.nim). Move the three values below when
# reprobuild moves it. Not offline: the first run substitutes that Nix and the
# inputs; later runs hit the store.
set -euo pipefail

CASES=3

floor_nixpkgs_rev=addf7cf5f383a3101ecfba091b98d0a1263dc9b8
floor_nixpkgs_nar_hash='sha256-hM20uyap1a0M9d344I692r+ik4gTMyj60cQWO+hAYP8='
floor_nix_attr=nixVersions.nix_2_28

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
features=(--extra-experimental-features 'nix-command flakes')

nixpkgs_ref="github:NixOS/nixpkgs/${floor_nixpkgs_rev}?narHash=${floor_nixpkgs_nar_hash}"
if ! old_nix_out="$(nix "${features[@]}" build --no-link --print-out-paths "${nixpkgs_ref}#${floor_nix_attr}")"; then
  echo "FAIL: could not build ${floor_nix_attr} at nixpkgs ${floor_nixpkgs_rev}" >&2
  echo "TEST-COUNTS: executed=0 passed=0 failed=0 skipped=${CASES}"
  exit 1
fi
old_nix=""
while IFS= read -r out_path; do # the package has several outputs (man, dev, ...)
  if [[ -x "${out_path}/bin/nix" ]]; then
    old_nix="${out_path}/bin/nix"
    break
  fi
done <<<"${old_nix_out}"
if [[ -z "${old_nix}" ]]; then
  echo "FAIL: no output of ${floor_nix_attr} has bin/nix" >&2
  echo "TEST-COUNTS: executed=0 passed=0 failed=0 skipped=${CASES}"
  exit 1
fi
version="$("${old_nix}" --version)"

scratch="$(mktemp -d)"
trap 'rm -rf "${scratch}"' EXIT

failed=0

# 1. The committed lock is complete: nothing is re-resolved.
if ! out="$("${old_nix}" "${features[@]}" flake lock --no-update-lock-file "${repo_root}" 2>&1)"; then
  printf '%s\n' "${out}" >&2
  echo "FAIL: ${version} cannot read flake.lock without updating it" >&2
  failed=$((failed + 1))
fi

# 2. A consumer that takes this checkout as an input, as develop mode does.
# `git+file` takes the working tree, so uncommitted edits are what is tested.
mkdir -p "${scratch}/consumer"
cat >"${scratch}/consumer/flake.nix" <<EOF
{
  inputs.trace-format-nim.url = "git+file://${repo_root}";
  outputs = { trace-format-nim, ... }: {
    inputNames = builtins.attrNames trace-format-nim.inputs;
  };
}
EOF
if ! out="$(cd "${scratch}/consumer" && "${old_nix}" "${features[@]}" eval --no-write-lock-file --json .#inputNames 2>&1)"; then
  printf '%s\n' "${out}" >&2
  echo "FAIL: ${version} cannot lock a consumer that takes this checkout as an input" >&2
  failed=$((failed + 1))
fi

# 3. No spectrum node in the lock.
if ! python3 - "${repo_root}/flake.lock" <<'PY'; then
import json, sys
nodes = json.load(open(sys.argv[1]))["nodes"]
bad = []
for name, node in nodes.items():
    refs = [node.get("original", {}), node.get("locked", {})]
    text = json.dumps(refs)
    if name == "spectrum" or name.startswith("spectrum_") or "spectrum-os.org" in text:
        bad.append(name)
if bad:
    print("flake.lock has spectrum node(s): " + ", ".join(bad), file=sys.stderr)
    sys.exit(1)
PY
  echo "FAIL: flake.lock locks spectrum, which nix flake archive fetches from spectrum-os.org" >&2
  failed=$((failed + 1))
fi

echo "TEST-COUNTS: executed=${CASES} passed=$((CASES - failed)) failed=${failed} skipped=0"
if ((failed != 0)); then
  echo "  Express input overrides in a form ${version} reads (no override two or more inputs deep);" >&2
  echo "  drop spectrum by pinning a devops-modules that drops it (devops-modules ff5e572)." >&2
  exit 1
fi
echo "ok: ${version} reads flake.lock and locks a consumer of this checkout; no spectrum node"
