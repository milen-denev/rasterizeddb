#!/usr/bin/env bash
# Builds the release server (or gateway) with profile-guided optimisation
# (PGO) and, on Linux, BOLT on top. Each stage trains on pgo_train's workload
# against the real binary (see pgo_train/src/main.rs).
#
#   1. build pgo_train (plain release)
#   2. build the binary instrumented, run the workload, merge the profiles
#   3. build the binary again using the merged profile
#   4. Linux only: instrument that binary with llvm-bolt, run the workload
#      again, and rewrite the binary's layout from what it recorded
#
# The gateway: PGO_PACKAGE/PGO_BIN name it, and PGO_SHARD names a server
# binary already built (the optimised one). pgo_train then starts that server
# as a one-shard cluster and runs the workload through the gateway.
#
# usage: pgo-build.sh <target triple> [--no-bolt]
#
# The result is target/<triple>/release/$PGO_BIN[.exe], where a plain
# `cargo build --release --target <triple>` would leave it.
#
# PGO_PROFILE names a directory holding the pgo_train and merged.profdata an
# earlier run left in its work directory (target/pgo-<triple>-<binary>): stages
# 1 and 2 are then skipped, which is more than half the time. A profile
# matches functions by name and by a hash of their control flow, so one from a
# slightly older commit still serves every function that did not change; the
# rest are compiled as without PGO. It must come from the same rustc. BOLT's
# own profile follows the binary's layout, so stage 4 always trains.
#
# The profiling flags go in through `--config target.<triple>.rustflags`, which
# cargo appends to the per-target flags in .cargo/config.toml (stack size,
# target-cpu). RUSTFLAGS would replace them.
#
# Needs: rustup's llvm-tools component (llvm-profdata matching rustc's LLVM);
# for BOLT, llvm-bolt on PATH or in $LLVM_BOLT.
set -euo pipefail

# On a GitHub Linux runner the build gets a memory group of its own, 2.5 GB
# short of the machine. The 1.3.0 server's compile jumps to all 16 GB of a
# runner within a minute, and BOLT's pass over it peaks at 36 GB. Without a
# limit that pushes the runner's own agent out of memory too, and GitHub ends
# a job whose agent is silent ("the hosted runner lost communication").
# Inside the group only the build swaps.
if [ "${GITHUB_ACTIONS:-}" = true ] && [ "$(uname -s)" = Linux ]; then
  group=/sys/fs/cgroup/release-build
  limit_mb=$(( $(awk '/^MemTotal/ {print $2}' /proc/meminfo) / 1024 - 2560 ))
  if sudo mkdir -p "$group" && echo "${limit_mb}M" | sudo tee "$group/memory.max" >/dev/null \
    && echo $$ | sudo tee "$group/cgroup.procs" >/dev/null; then
    echo "the build may use ${limit_mb} MB of memory, and swap beyond that"
  else
    echo "::warning::no memory group: the build may starve the runner"
  fi
fi

TARGET="${1:?usage: pgo-build.sh <target triple> [--no-bolt]}"
BOLT=1
if [ "${2:-}" = "--no-bolt" ]; then BOLT=0; fi
EXE=""
case "$TARGET" in
  *windows*) EXE=".exe"; BOLT=0 ;;  # BOLT rewrites ELF binaries only
  # The static musl binaries (Alpine image): PGO only, as BOLT's
  # instrumentation is untested here on a static-pie executable.
  *linux-musl*) BOLT=0 ;;
  *linux*) ;;
  *) BOLT=0 ;;
esac

# rustc on Windows wants a Windows path in -Cprofile-*.
native_path() {
  if command -v cygpath >/dev/null 2>&1; then cygpath -m "$1"; else printf '%s' "$1"; fi
}

# Which binary: the GPL server (rasterizeddb_core's binary) unless the caller
# names another, as the enterprise build does (PGO_PACKAGE=rasterizeddb_server,
# PGO_BIN=rasterizeddb_core_enterprise). PGO_FEATURES: extra cargo features,
# comma-separated, on top of the package's defaults; `all` for every feature.
PGO_PACKAGE="${PGO_PACKAGE:-rasterizeddb_core}"
PGO_BIN="${PGO_BIN:-rasterizeddb_core}"
PGO_FEATURES="${PGO_FEATURES:-}"
# Set: PGO_BIN is a gateway, trained in front of this server binary.
PGO_SHARD="${PGO_SHARD:-}"
if [ -n "$PGO_SHARD" ] && [ ! -f "$PGO_SHARD" ]; then
  echo "::error::PGO_SHARD: no server binary at $PGO_SHARD"
  exit 1
fi
FEATURE_ARGS=()
if [ "$PGO_FEATURES" = all ]; then
  FEATURE_ARGS=(--all-features)
elif [ -n "$PGO_FEATURES" ]; then
  FEATURE_ARGS=(--features "$PGO_FEATURES")
fi

WORK="$PWD/target/pgo-$TARGET-$PGO_BIN"
BIN="target/$TARGET/release/$PGO_BIN$EXE"
rm -rf "$WORK"
mkdir -p "$WORK/profiles"

HOST="$(rustc -vV | sed -n 's/^host: //p')"
SYSROOT="$(rustc --print sysroot)"
if command -v cygpath >/dev/null 2>&1; then SYSROOT="$(cygpath -u "$SYSROOT")"; fi
PROFDATA="$SYSROOT/lib/rustlib/$HOST/bin/llvm-profdata$EXE"
if [ ! -f "$PROFDATA" ]; then
  echo "::error::llvm-profdata not found at $PROFDATA; run: rustup component add llvm-tools"
  exit 1
fi

# A call on ARM64 reaches 128 MB. The instrumented server has more code than
# that since 1.3.0, and GNU ld, which puts its bridges after every 127 MB by
# itself, then misses by a little ("relocation truncated to fit:
# R_AARCH64_CALL26"). Closer ones; a smaller program gets none either way.
BRIDGES=""
case "$TARGET" in
  aarch64-*linux*) BRIDGES=',"-Clink-arg=-Wl,--stub-group-size=50000000"' ;;
esac

build_bin() {
  cargo build --locked --release --target "$TARGET" -p "$PGO_PACKAGE" --bin "$PGO_BIN" \
    ${FEATURE_ARGS[@]+"${FEATURE_ARGS[@]}"} \
    --config "target.$TARGET.rustflags=[$1$BRIDGES]"
}

# One training run against the binary $1 (instrumented one way or another).
train() {
  if [ -n "$PGO_SHARD" ]; then
    "$TRAIN" --gateway "$1" "$PGO_SHARD"
  else
    "$TRAIN" "$1"
  fi
}

PGO_PROFILE="${PGO_PROFILE:-}"
TRAIN="$WORK/pgo_train$EXE"
if [ -n "$PGO_PROFILE" ]; then
  cp "$PGO_PROFILE/pgo_train$EXE" "$TRAIN"
  chmod +x "$TRAIN"
  cp "$PGO_PROFILE/merged.profdata" "$WORK/merged.profdata"
  echo "1/4 and 2/4: skipped, the profile in $PGO_PROFILE serves"
  "$PROFDATA" show "$WORK/merged.profdata" | tail -n 4
else
echo "::group::1/4 training driver"
cargo build --locked --release --target "$TARGET" -p pgo_train
cp "target/$TARGET/release/pgo_train$EXE" "$TRAIN"
echo "::endgroup::"

echo "::group::2/4 instrumented $PGO_BIN and training run"
flags="\"-Cprofile-generate=$(native_path "$WORK/profiles")\""
# On Windows ARM64, Microsoft's link.exe pads the profile names section and
# llvm-profdata then rejects every profile ("symbol name is empty"; LLVM issue
# 243922, rust-lang/rust#150123). The instrumented build links with rust-lld
# instead. The profile matches functions by name and IR hash, not by layout,
# so the optimised build in stage 3 still links with link.exe.
if [ "$TARGET" = "aarch64-pc-windows-msvc" ]; then flags="$flags,\"-Clinker=rust-lld\""; fi
build_bin "$flags"
train "$BIN"
count="$(find "$WORK/profiles" -name '*.profraw' | wc -l)"
if [ "$count" -eq 0 ]; then
  echo "::error::the training run wrote no profiles: $PGO_BIN did not exit cleanly"
  exit 1
fi
"$PROFDATA" merge -o "$WORK/merged.profdata" "$WORK/profiles"
echo "merged $count profile(s)"
"$PROFDATA" show "$WORK/merged.profdata" | tail -n 4
echo "::endgroup::"
fi

echo "::group::3/4 optimised $PGO_BIN"
flags="\"-Cprofile-use=$(native_path "$WORK/merged.profdata")\""
# BOLT needs the relocations kept to move functions around.
if [ "$BOLT" = 1 ]; then flags="$flags,\"-Clink-arg=-Wl,--emit-relocs\""; fi
build_bin "$flags"
echo "::endgroup::"

if [ "$BOLT" = 1 ]; then
  echo "::group::4/4 BOLT"
  LLVM_BOLT="${LLVM_BOLT:-$(command -v llvm-bolt || command -v llvm-bolt-20 || true)}"
  if [ -z "$LLVM_BOLT" ]; then
    echo "::error::llvm-bolt not found; install bolt-20 or pass --no-bolt"
    exit 1
  fi
  # QuickJS's interpreter loop (JS_CallInternal) jumps through a table of
  # label addresses, which BOLT cannot relocate: it stops with "unable to get
  # new address". Both passes leave that one function where the linker put it.
  BOLT_SKIP='--skip-funcs=JS_CallInternal.*'
  "$LLVM_BOLT" "$BIN" -instrument -o "$WORK/bin.instrumented" \
    --instrumentation-file="$WORK/bolt.fdata" "$BOLT_SKIP"
  train "$WORK/bin.instrumented"
  if [ ! -s "$WORK/bolt.fdata" ]; then
    echo "::error::the BOLT training run wrote no profile"
    exit 1
  fi
  "$LLVM_BOLT" "$BIN" -o "$WORK/bin.bolt" -data="$WORK/bolt.fdata" \
    -reorder-blocks=ext-tsp -reorder-functions=cdsort -split-functions \
    -split-all-cold -split-eh -dyno-stats "$BOLT_SKIP"
  cp "$WORK/bin.bolt" "$BIN"
  echo "::endgroup::"
else
  echo "4/4 BOLT: skipped for $TARGET"
fi

ls -l "$BIN"
