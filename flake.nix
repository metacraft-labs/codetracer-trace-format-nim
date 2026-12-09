{
  description = "CTFS (CodeTracer File System) container format — Nim implementation";

  inputs = {
    standard-hooks-src = {
      url = "github:metacraft-labs/devops-modules/c8ef41d446e211892fe9775182b43d5d517554ac";
      flake = false;
    };
    # The toolchain source shared by the CodeTracer trace-format repositories,
    # so the Nim and Rust implementations of the format are built with one
    # pinned compiler set rather than two.
    # `/agents`, like codetracer's pin of this repository: the toolchains'
    # fixes land there before they are promoted to `dev`. No input override
    # reaches into it. microvm's spectrum-os.org input, which `nix flake
    # archive` would fetch, is already dropped by the devops-modules it locks
    # (devops-modules ff5e572), and an override two or more inputs deep
    # (`inputs.nixos-modules.inputs.microvm.inputs.spectrum.follows`) cannot
    # be read by Nix 2.28.5, which consumers evaluate this flake with
    # (tests/test_flake_evaluates_with_oldest_nix.sh).
    codetracer-toolchains.url = "github:metacraft-labs/nix-codetracer-toolchains/agents";
    nixpkgs.follows = "codetracer-toolchains/nixpkgs";

    flake-parts = {
      url = "github:hercules-ci/flake-parts";
      inputs.nixpkgs-lib.follows = "nixpkgs";
    };
    pre-commit-hooks.url = "github:cachix/git-hooks.nix";

    # The Nim packages `codetracer_trace_format.nimble` declares as
    # `requires`, plus `unittest2` (a transitive `requires` of stew).  They
    # are provided as sources here and seeded into a project-local
    # `NIMBLE_DIR` by the dev shell, so `nimble test` resolves its
    # dependencies without reaching for the network on a clean machine.
    nim-stew = {
      url = "github:status-im/nim-stew";
      flake = false;
    };
    nim-results = {
      url = "github:arnetheduck/nim-results";
      flake = false;
    };
    nim-unittest2 = {
      url = "github:status-im/nim-unittest2";
      flake = false;
    };
    # nimble reads `<NIMBLE_DIR>/packages_official.json` to resolve package
    # names.  Seeding it from the pinned index keeps a first `nimble test`
    # on a fresh checkout offline.
    nim-packages-index = {
      url = "github:nim-lang/packages";
      flake = false;
    };
  };

  outputs =
    inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      perSystem =
        { pkgs, system, ... }:
        let
          toolchainsPkgs = inputs.codetracer-toolchains.packages.${system};

          nim = toolchainsPkgs.nim-2_2;
          nimbleSource = pkgs.applyPatches {
            name = "trace-nim-nimble-supported-github-auth-source";
            src = toolchainsPkgs.nimble.src;
            patches = [ ./nix/nimble-github-api-auth.patch ];
          };
          nimble = toolchainsPkgs.nimble.overrideAttrs (_: {
            src = nimbleSource;
          });

          nimbleRuntimeMetadata = nimble.overrideAttrs (
            old:
            let
              compilerWrappers = builtins.filter (p: p ? nim) old.nativeBuildInputs;
              metadataCompiler =
                assert builtins.length compilerWrappers == 1;
                (builtins.head compilerWrappers).nim;
            in
            {
              pname = "trace-nim-runtime-metadata";
              buildPhase = ''
                runHook preBuild
                cp ${./nix/construct-runtime-metadata.nim} construct_runtime_metadata.nim
                nim c -d:ssl -d:zippyNoSimd -d:nimcore \
                  --define:git_revision_override=v0.20.1 \
                  --path:${metadataCompiler}/nim \
                  --path:src --path:vendor/zippy/src --path:vendor/sat/src \
                  --path:vendor/checksums/src --out:construct-runtime-metadata \
                  construct_runtime_metadata.nim
                runHook postBuild
              '';
              installPhase = ''
                runHook preInstall
                install -Dm755 construct-runtime-metadata $out/bin/construct-runtime-metadata
                runHook postInstall
              '';
              postInstall = ''
                wrapProgram $out/bin/construct-runtime-metadata --suffix PATH : ${nim}/bin
              '';
            }
          );

          # `--path:` arguments that make the .nimble's `requires` importable
          # from a bare `nim c` (the package build below, and the FFI static
          # lib the Rust sibling's build.rs compiles).
          nimDepPaths = [
            "${inputs.nim-stew}"
            "${inputs.nim-results}"
            "${inputs.nim-unittest2}"
          ];

          # One tracked variant selects this manifest, rather than baking
          # ambient shell exports into a reusable provider graph.
          reproToolPaths = pkgs.writeText "trace-format-nim-tool-paths.json" (
            builtins.toJSON {
              schema = 1;
              paths = {
                CT_NIM_STEW_SRC = "${inputs.nim-stew}";
                CT_NIM_RESULTS_SRC = "${inputs.nim-results}";
                CT_NIM_UNITTEST2_SRC = "${inputs.nim-unittest2}";
                CT_ZSTD_INCLUDE_DIR = "${pkgs.zstd.dev}/include";
                CT_ZSTD_LIB_DIR = "${pkgs.zstd.out}/lib";
                CT_PCRE_LIB_DIR = "${pkgs.pcre.out}/lib";
                CT_MINIO_BIN = "${pkgs.minio}/bin/minio";
                CT_PYTHON3_BIN = "${pkgs.python3}/bin/python3";
              };
            }
          );

          # A ready-made `NIMBLE_DIR` payload.  nimble accepts any
          # `pkgs2/<name>-<version>-<40 hex chars>` directory that carries the
          # package's `.nimble`; the checksum component is not verified when
          # the package is already present, so a stable placeholder is used
          # (the real pin is the flake input's revision).
          nimbleSeed = pkgs.runCommand "codetracer-trace-format-nim-nimble-seed" { } ''
            mkdir -p $out/pkgs2

            seed() {
              local src="$1" name="$2" digits="$3"
              local ver
              ver=$(sed -n 's/^version[[:space:]]*=[[:space:]]*"\([^"]*\)".*/\1/p' \
                      "$src/$name.nimble" | head -n1)
              if [ -z "$ver" ]; then ver=0.0.1; fi
              local dst="$out/pkgs2/$name-$ver-$digits"
              cp -r "$src" "$dst"
              chmod -R u+w "$dst"
            }

            seed ${inputs.nim-stew}      stew      0000000000000000000000000000000000000001
            seed ${inputs.nim-results}   results   0000000000000000000000000000000000000002
            seed ${inputs.nim-unittest2} unittest2 0000000000000000000000000000000000000003

            cp ${inputs.nim-packages-index}/packages.json $out/packages_official.json
          '';

          standardHooks = import (inputs.standard-hooks-src + "/git-hooks/standard-hooks.nix") {
            inherit pkgs;
            lib = pkgs.lib;
            src = inputs.standard-hooks-src;
          };
          # The flake check's `lint` hook carries its own tools. The check runs
          # in the Nix build sandbox, where nothing puts `just`, `nim`, the Nim
          # dependencies or `nixfmt` on PATH, so a bare `just lint` entry
          # failed to start at all ("No such file or directory"). The
          # dependencies are the dev shell's `NIMBLE_DIR` seed, read in place:
          # `nim check` only reads `pkgs2/`. The installed git hook keeps
          # running `just lint` from the committed `.pre-commit-config.yaml`
          # with the dev shell's tools. `tests/test_flake_check_lint_hook.sh`.
          lintHook = pkgs.writeShellApplication {
            name = "trace-format-nim-lint";
            runtimeInputs = [
              pkgs.just
              pkgs.bash
              pkgs.coreutils
              nim
              pkgs.nixfmt-rfc-style
            ];
            text = ''
              export NIMBLE_DIR=${nimbleSeed}
              exec just lint
            '';
          };

          preCommit = inputs.pre-commit-hooks.lib.${system}.run {
            src = ./.;
            package = pkgs.prek;
            default_stages = [
              "pre-commit"
              "pre-push"
            ];
            hooks = standardHooks // {
              lint = {
                enable = true;
                name = "Lint";
                entry = pkgs.lib.getExe lintHook;
                language = "system";
                pass_filenames = false;
                stages = [ "pre-commit" ];
              };
            };
          };

        in
        {
          checks.pre-commit-check = preCommit;

          devShells.default = pkgs.mkShell {
            packages = [
              # Nim toolchain (the .nimble requires nim >= 2.2.0).
              nim
              nimble

              # The C back-end `nim c` shells out to.
              pkgs.gcc
              pkgs.bash # Declared non-SIP monitored launch shell.

              # `codetracer_ctfs` links libzstd; several tests resolve its
              # include/lib dirs through pkg-config.
              pkgs.pkg-config
              pkgs.zstd
              pkgs.zstd.dev

              # `tests/test_path_filter.nim` uses `std/re`, which dlopens
              # libpcre at run time.
              pkgs.pcre

              # `tests/test_managed_sender_ci_routes.nim` uploads through the
              # codetracer-ci sender into a real MinIO, with codetracer-ci's
              # upload routes played by a Python stand-in
              # (`tests/support/ci_upload_standin.py`, standard library only).
              # Without them the test fails; it has no SKIP arm.
              pkgs.minio
              pkgs.python3

              # Build automation, formatters and hook runner.
              pkgs.just
              pkgs.nixfmt-rfc-style
              pkgs.prek
              pkgs.pre-commit
              pkgs.python3
              pkgs.git
            ]
            ++ preCommit.enabledPackages;

            PKG_CONFIG_PATH = "${pkgs.zstd.dev}/lib/pkgconfig";
            CT_NIM_STEW_SRC = "${inputs.nim-stew}";
            CT_NIM_RESULTS_SRC = "${inputs.nim-results}";
            CT_NIM_UNITTEST2_SRC = "${inputs.nim-unittest2}";
            CT_ZSTD_INCLUDE_DIR = "${pkgs.zstd.dev}/include";
            CT_ZSTD_LIB_DIR = "${pkgs.zstd.out}/lib";

            # Consumed by `repro.nim`'s `test_path_filter` edge, which links
            # pcre directly instead of relying on a run-time library search.
            CT_PCRE_LIB_DIR = "${pkgs.pcre.out}/lib";

            # The same two binaries `reproToolPaths` gives `repro.nim`'s
            # `test_managed_sender_ci_routes` edge, which hands them to the test as
            # `MINIO_BIN` / `PYTHON3_BIN`: a test action's PATH holds only the
            # provisioned tools, not this shell's packages. CI validates these
            # exports as store paths.
            CT_MINIO_BIN = "${pkgs.minio}/bin/minio";
            CT_PYTHON3_BIN = "${pkgs.python3}/bin/python3";

            # EVERYTHING THIS HOOK WRITES IS ANCHORED TO THIS REPOSITORY, never
            # to the directory the shell happens to be entered from.
            # A git-hooks installer writes its pre-commit hook into whatever
            # git repository encloses `$PWD`: entered from a sibling checkout (`nix develop
            # ../codetracer-trace-format-nim`, or a captured `print-dev-env`
            # sourced elsewhere) it planted this repo's `just lint` hook in
            # that sibling and blocked its commits. So it runs only when the
            # enclosing repository is this one, recognised by files only this
            # repository has at its top level; elsewhere it is skipped and
            # nothing is written. `tests/test_dev_shell_writes_nothing_elsewhere.sh`.
            shellHook = ''
              source ${./scripts/select-repro-tool-paths.sh} ${reproToolPaths} || exit $?
              ct_tfn_root="$(git rev-parse --show-toplevel 2>/dev/null || true)"
              if [ -n "$ct_tfn_root" ] \
                && [ -f "$ct_tfn_root/codetracer_trace_format.nimble" ] \
                && [ -f "$ct_tfn_root/src/codetracer_trace_writer_ffi.nim" ] \
                && [ "$(${pkgs.coreutils}/bin/sha256sum "$ct_tfn_root/flake.nix" | ${pkgs.coreutils}/bin/cut -d' ' -f1)" = "${builtins.hashFile "sha256" ./flake.nix}" ]; then
                # The committed `.pre-commit-config.yaml` is the hook, run by the
                # flake's pre-commit: the flake provides the tools, the committed
                # config provides the rules. git-hooks.nix's own installer refuses
                # to replace a committed config and then installs nothing.
                ( cd "$ct_tfn_root" && bash ${./scripts/install-git-hooks.sh} ${pkgs.lib.getExe pkgs.pre-commit} ) || exit $?
                # A clone where git-hooks.nix's own installer once ran keeps its RELATIVE
                # core.hooksPath `.git/hooks`, in the config every worktree shares. A linked
                # worktree cannot resolve it (there `.git` is a file), so git silently runs
                # no hooks there. Point it at the common hooks directory instead.
                if [ "$(git -C "$ct_tfn_root" config --local --get core.hooksPath 2>/dev/null)" = .git/hooks ]; then
                  git -C "$ct_tfn_root" config --local core.hooksPath "$(git -C "$ct_tfn_root" rev-parse --path-format=absolute --git-common-dir)/hooks"
                fi
                # `pre-commit install` (and git-hooks.nix's installer, where it once ran)
                # moves each Reprobuild hook dispatcher aside to `<hook>.legacy` and puts
                # its shim in the slot, so the managed hook (for pre-push, the publication
                # gate) runs only by accident. Put the dispatcher back and chain the shim as
                # `<hook>.repro-local`, which the dispatcher runs: the layout
                # `repro hooks ensure --vcs` produces.
                _hooks="$(git -C "$ct_tfn_root" rev-parse --path-format=absolute --git-path hooks 2>/dev/null || true)"
                for _legacy in "$_hooks"/*.legacy; do
                  [ -f "$_legacy" ] && grep -q 'reprobuild hook dispatcher' "$_legacy" || continue
                  _slot="''${_legacy%.legacy}"
                  if [ -f "$_slot" ] && grep -q 'reprobuild hook dispatcher' "$_slot"; then
                    rm -f "$_legacy"
                  elif [ ! -e "$_slot" ] || grep -Eq '^# File generated by (pre-commit|prek)' "$_slot"; then
                    if [ -f "$_slot.repro-local" ] && ! grep -Eq '^# File generated by (pre-commit|prek)' "$_slot.repro-local"; then
                      echo "git-hooks: $_slot.repro-local is your own hook; run 'repro hooks ensure --vcs' to reconcile." >&2
                      continue
                    fi
                    if [ -e "$_slot" ]; then mv -f "$_slot" "$_slot.repro-local"; fi
                    mv -f "$_legacy" "$_slot"
                  else
                    echo "git-hooks: $_slot is not a pre-commit shim; run 'repro hooks ensure --vcs' to reconcile." >&2
                  fi
                done
                unset _hooks _legacy _slot
              else
                ct_tfn_root=""
              fi

              # Seed a writable NIMBLE_DIR from the pinned sources above.
              # nimble needs to write (nimbledata2.json), so the store copy is
              # materialised once rather than used in place: into this
              # repository's `.nimble/` when the shell is entered from inside
              # it, into the user cache otherwise. Honour an NIMBLE_DIR the
              # caller already set (CI may point at a shared cache).
              if [ -z "''${NIMBLE_DIR:-}" ]; then
                if [ -n "$ct_tfn_root" ]; then
                  export NIMBLE_DIR="$ct_tfn_root/.nimble"
                else
                  export NIMBLE_DIR="''${XDG_CACHE_HOME:-$HOME/.cache}/codetracer-trace-format-nim/nimble"
                fi
              fi
              if [ ! -d "$NIMBLE_DIR/pkgs2" ]; then
                mkdir -p "$NIMBLE_DIR"
                cp -r ${nimbleSeed}/. "$NIMBLE_DIR/"
                chmod -R u+w "$NIMBLE_DIR"
              fi

              # `std/re` dlopens libpcre; the dev shell is the only thing that
              # knows where it lives.
              export LD_LIBRARY_PATH="${pkgs.pcre.out}/lib''${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
              export DYLD_FALLBACK_LIBRARY_PATH="${pkgs.pcre.out}/lib''${DYLD_FALLBACK_LIBRARY_PATH:+:$DYLD_FALLBACK_LIBRARY_PATH}"
            '';
          };

          # The C FFI of the trace writer, as the static archive
          # `nimble buildStaticLib` produces plus its headers: what a
          # recorder written in another language (the Go wasm recorder's cgo
          # writer, for one) links to emit `.ct` containers.  `lib/` and
          # `include/` mirror the source-tree locations the sibling-checkout
          # builds read.  Consumers also link libzstd.
          # Same selected constructors used by the guarded owning shell.
          # The schema-1 tool-path manifest this repo's own shell selects
          # through the `toolPathsFile` variant. A consumer whose repro build
          # evaluates this recipe (codetracer's `build-once`) selects the same
          # file, so the paths are stated once, here, by the recipe's owner.
          packages.repro-tool-paths = reproToolPaths;
          packages.ci-nimble = nimble;
          packages.ci-nimble-source = nimbleSource;
          packages.ci-nimble-runtime-metadata = nimbleRuntimeMetadata;
          packages.ci-checkout-git = pkgs.git;
          packages.ci-checkout-python = pkgs.python3;

          packages.trace-writer-ffi = pkgs.stdenv.mkDerivation {
            pname = "codetracer-trace-writer-ffi";
            version = "0.1.0";
            src = ./.;

            nativeBuildInputs = [ nim ];
            buildInputs = [ pkgs.zstd ];

            # build_ffi.nims holds the flags; every producer of the archive
            # runs it, so this one cannot drift from the others.
            buildPhase = ''
              runHook preBuild
              export HOME=$TMPDIR
              nim e --hints:off build_ffi.nims --nimcache:$TMPDIR/nimcache \
                --out:$PWD/libcodetracer_trace_writer.a -- --hints:off \
                ${pkgs.lib.concatMapStringsSep " " (p: "--path:${p}") nimDepPaths}
              runHook postBuild
            '';

            installPhase = ''
              runHook preInstall
              mkdir -p $out/lib $out/include
              cp libcodetracer_trace_writer.a $out/lib/
              cp include/*.h $out/include/
              runHook postInstall
            '';

            # An archive that does not define the entry points the headers
            # declare links nothing; fail the build rather than the consumer.
            doInstallCheck = true;
            installCheckPhase = ''
              # The symbol table goes to a file first: `nm | grep -q` under
              # stdenv's pipefail fails whenever grep exits at its match while
              # nm still has output to write (nm dies of SIGPIPE), which makes
              # the check depend on where in the archive the symbol sits.
              # nm's stderr is kept.  Its exit status already aborts the phase
              # under `set -e`, so `2>/dev/null` did not make a failing nm
              # survivable -- it made it mute: the phase died after printing
              # nothing at all, neither nm's error nor this check's own
              # message.  Measured on aarch64-darwin by pointing nm at a
              # missing path with and without the redirect.
              ${pkgs.stdenv.cc.bintools.bintools}/bin/nm -g --defined-only \
                  $out/lib/libcodetracer_trace_writer.a > defined-symbols.txt

              # Reduce nm's `<address> <type> <name>` lines to bare names, less
              # the leading underscore Mach-O prefixes every C symbol with and
              # ELF prefixes none with.  `_` is itself a word character, so
              # `grep -w trace_writer_new` cannot match `_trace_writer_new`:
              # the word-boundary form of this check could never pass on
              # darwin, whatever the archive held.  Comparing whole names
              # rather than substrings keeps the check able to refuse -- the
              # internal `_ffiImpl_trace_writer_new__*` wrapper is present
              # either way and must not be mistaken for the exported symbol.
              awk '{ print $NF }' defined-symbols.txt | sed 's/^_//' \
                  | sort -u > defined-names.txt

              for sym in trace_writer_new trace_writer_free trace_writer_last_error trace_writer_build_config; do
                if ! grep -qxF "$sym" defined-names.txt; then
                  echo "libcodetracer_trace_writer.a does not define $sym" >&2
                  exit 1
                fi
              done
            '';
          };

          # `ct-print` — the `.ct` container inspector every recorder in the
          # CodeTracer subtree shells out to, and the repo's shipping
          # artifact.  Built with a bare `nim c` against the pinned dependency
          # sources so the derivation needs no network.
          packages.default = pkgs.stdenv.mkDerivation {
            pname = "codetracer-ct-print";
            version = "0.1.0";
            src = ./.;

            nativeBuildInputs = [
              nim
              pkgs.pkg-config
            ];
            buildInputs = [
              pkgs.zstd
              pkgs.pcre
            ];

            buildPhase = ''
              runHook preBuild
              export HOME=$TMPDIR
              nim c -d:release --mm:arc --hints:off \
                --nimcache:$TMPDIR/nimcache \
                -p:src ${pkgs.lib.concatMapStringsSep " " (p: "--path:${p}") nimDepPaths} \
                -o:ct-print src/codetracer_ct_print.nim
              runHook postBuild
            '';

            installPhase = ''
              runHook preInstall
              mkdir -p $out/bin
              cp ct-print $out/bin/ct-print
              runHook postInstall
            '';

            meta = {
              description = "CodeTracer .ct container inspector";
              mainProgram = "ct-print";
            };
          };
        };
    };
}
