#!/usr/bin/env bash
# Fresh exact public root+HTTP v3 lock, real nested installed package tests.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."; root="$PWD"; compiler="${WANG_GATE_COMPILER:-wang}"; pin="${1:-}"
[[ "$pin" =~ ^[0-9a-f]{40}$ ]] || { echo 'usage: RunInstalledRows.sh <reviewed exact public Flink source>' >&2; exit 2; }
scratch=$(mktemp -d /tmp/wang-flink-installed.XXXXXX); trap 'rm -rf -- "$scratch"' EXIT HUP INT TERM
mkdir -p "$scratch/app/tests/nested"; cd "$scratch/app"; export WANG_HOME="$scratch/home"
git -C "$root" show "$pin:tests/Rows.test.wang" | sed 's@import "../src/Lib.wang" as Flink;@import Flink;@' > tests/nested/Rows.test.wang
printf 'fn main() {}\n' > Main.wang
cat > wang.toml <<'MANIFEST'
[package]
name = "flink-installed-rows"
version = "0.1.0"
entry = "Main.wang"
[dependencies]
Flink = { git = "https://github.com/neko233-com/wang-flink", branch = "main" }
WangHttp = { git = "https://github.com/neko233-com/wang-http", branch = "main" }
MANIFEST
"$compiler" get . --install Flink --commit "$pin" --install WangHttp --commit efa2511f6d8a63b89f3a1be14b043e4e487c2206 --reachable
python3 -B -c 'import sys,tomllib; d=tomllib.load(open("wang.lock","rb")); r={p["name"]:p for p in d["packages"]}; assert d["version"]==3 and set(r)=={"Flink","WangHttp"} and r["Flink"]["commit"]==sys.argv[1] and r["WangHttp"]["commit"]=="efa2511f6d8a63b89f3a1be14b043e4e487c2206"; print("exact cold flink+http v3 lock")' "$pin"
before=$(shasum -a256 wang.lock|cut -d' ' -f1); export GIT_ALLOW_PROTOCOL=none
"$compiler" test tests/nested --list --json
"$compiler" test tests/nested --strict -j 1
"$compiler" test tests/nested/Rows.test.wang --strict --native -j 1
[[ "$before" == $(shasum -a256 wang.lock|cut -d' ' -f1) ]]; echo "OFFLINE_LOCK_SHA256 $before"
